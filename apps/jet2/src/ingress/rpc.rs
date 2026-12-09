//! JSON-RPC on `/api/v1/send-via-tip` and every path but the plain API's, framed as
//! jsonrpsee (jet's JSON-RPC server) frames it: `getVersion`, and `sendTransaction` through
//! the one submission sequence.

use {
    super::{
        IngressHandler,
        http::{Base58Signature, ClientIds, LoggedRequestId, header_text, send_json},
        refusal::{Refusal, RefusalKind},
        submit::{EncodedText, Input, Rejection, Submission, SubmitError},
    },
    crate::{
        jsonrpc::{self, INVALID_REQUEST, METHOD_NOT_FOUND, PARSE_ERROR},
        metrics::{self, Endpoint, RequestResult},
    },
    jet_http::{Request, ResponseWriter, Sent},
    serde::{Deserialize, de},
    serde_json::value::RawValue,
    solana_signature::Signature,
    solana_transaction_status_client_types::UiTransactionEncoding,
    std::{borrow::Cow, fmt},
    tracing::{debug, warn},
    yellowstone_jet::{
        http_tx_handler::SIMULATION_PERFORMED_HEADER, metrics::jet as jet_metrics,
        payload::JetRpcSendTransactionConfig,
    },
};

/// What jsonrpsee, jet's JSON-RPC server, answers a request that is not `POST`.
pub(super) const JSONRPC_METHOD_NOT_ALLOWED: &[u8] =
    b"Used HTTP Method is not allowed. POST is required\n";

/// What jsonrpsee answers a `POST` whose `content-type` is not one of
/// [`JSONRPC_CONTENT_TYPES`] (HTTP 415).
pub(super) const JSONRPC_UNSUPPORTED_CONTENT_TYPE: &[u8] =
    b"Supplied content type is not allowed. Content-Type: application/json is required\n";

/// The `content-type` values jsonrpsee takes as JSON, compared without regard to case
/// (jsonrpsee-server's `is_json`).
pub(super) const JSONRPC_CONTENT_TYPES: [&str; 6] = [
    "application/json",
    "application/json; charset=utf-8",
    "application/json;charset=utf-8",
    "application/json-rpc",
    "application/json-rpc;charset=utf-8",
    "application/json-rpc; charset=utf-8",
];

/// How far into the body jsonrpsee looks for the `{` or `[` that opens a call; a body
/// without one there is answered `400` with a parse error (jsonrpsee-core's `read_body`).
pub(super) const JSONRPC_OPENING_SCAN_BYTES: usize = 128;

/// Which JSON-RPC endpoint a request came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RpcRoute {
    /// Any path but the two below: jet's solana-like JSON-RPC.
    Solana,
    /// `/api/v1/send-via-tip`: paid by a tip, so the subscription id is not read.
    SendViaTip,
}

impl RpcRoute {
    /// The endpoint label for [`metrics::ingress_request`].
    ///
    /// # Returns
    ///
    /// [`Endpoint::JsonRpc`] or [`Endpoint::SendViaTip`].
    const fn endpoint(self) -> Endpoint {
        match self {
            Self::Solana => Endpoint::JsonRpc,
            Self::SendViaTip => Endpoint::SendViaTip,
        }
    }

    /// Whether `x-subscription-id` is read, as jet's `HttpTxMiddleware`.
    ///
    /// # Returns
    ///
    /// `false` on [`RpcRoute::SendViaTip`].
    const fn reads_subscription_id(self) -> bool {
        matches!(self, Self::Solana)
    }
}

impl IngressHandler<'_> {
    /// Answers a JSON-RPC request on `/api/v1/send-via-tip` or any path other than the plain
    /// API's, framed as jsonrpsee (jet's JSON-RPC server) frames it.
    ///
    /// # Arguments
    ///
    /// * `route` - Which JSON-RPC endpoint the path names.
    /// * `request` - The HTTP request.
    /// * `response` - Where the answer goes.
    ///
    /// # Returns
    ///
    /// The answer: `405` for a method other than `POST`, `415` for a `content-type` that is
    /// not JSON, `400` for a body that does not open a JSON-RPC call, an empty `200` for a
    /// notification, `503` for a busy request link, `200` with the JSON-RPC result or error
    /// otherwise.
    pub(super) fn json_rpc<'r>(
        &mut self,
        route: RpcRoute,
        request: &Request<'_>,
        response: ResponseWriter<'r>,
    ) -> Sent<'r> {
        if request.method() != "POST" {
            return response
                .header("content-type", "text/plain")
                .send(405, JSONRPC_METHOD_NOT_ALLOWED);
        }
        if !is_json_content_type(request.header("content-type")) {
            return response
                .header("content-type", "text/plain")
                .send(415, JSONRPC_UNSUPPORTED_CONTENT_TYPE);
        }
        let body = request.body();
        if !opens_json_rpc_call(body) {
            return send_json(self.response, response, 400, |json| {
                jsonrpc::write_error(json, None, PARSE_ERROR, "Parse error");
            });
        }
        let envelope = Envelope::parse(body);
        let call = match jsonrpc::parse_request(body) {
            Ok(call) if envelope.is_call() => call,
            Ok(_) if envelope.is_notification() => {
                // jsonrpsee acknowledges a notification without running it.
                return response
                    .header("content-type", jsonrpc::CONTENT_TYPE)
                    .send(200, b"");
            }
            Ok(_) | Err(jsonrpc::RequestError::Invalid) => {
                // jsonrpsee's `prepare_error`: a request object with an `id` but not valid
                // is an invalid request; anything else does not parse.
                let id = envelope.request_id();
                let (code, message) = match id {
                    Some(_) => (INVALID_REQUEST, "Invalid request"),
                    None => (PARSE_ERROR, "Parse error"),
                };
                return send_json(self.response, response, 200, |json| {
                    jsonrpc::write_error(json, id, code, message);
                });
            }
            Err(jsonrpc::RequestError::Batch) => {
                return send_json(self.response, response, 200, |json| {
                    jsonrpc::write_error(json, None, INVALID_REQUEST, "Invalid request");
                });
            }
        };
        match call.method {
            "getVersion" => {
                debug!("get_version rpc request received");
                let version_json = self.version_json.as_str();
                send_json(self.response, response, 200, |json| {
                    jsonrpc::write_result_raw(json, call.id, version_json);
                })
            }
            "sendTransaction" => {
                let outcome = self.send_transaction(route, request, call.params);
                match outcome {
                    Ok(signature) => {
                        metrics::ingress_request(route.endpoint(), RequestResult::Ok);
                        let signature = Base58Signature::new(&signature);
                        send_json(self.response, response, 200, |json| {
                            jsonrpc::write_result_str(json, call.id, signature.as_str());
                        })
                    }
                    Err(refusal) => {
                        metrics::ingress_request(route.endpoint(), refusal.kind.result());
                        let status = refusal.kind.json_rpc_status();
                        send_json(self.response, response, status, |json| {
                            jsonrpc::write_error(
                                json,
                                call.id,
                                refusal.kind.code(),
                                refusal.message.as_str(),
                            );
                        })
                    }
                }
            }
            _ => send_json(self.response, response, 200, |json| {
                jsonrpc::write_error(json, call.id, METHOD_NOT_FOUND, "Method not found");
            }),
        }
    }

    /// JSON-RPC `sendTransaction`, as jet's `RpcServerImpl::send_transaction`.
    ///
    /// # Arguments
    ///
    /// * `route` - [`RpcRoute::SendViaTip`] requires a tip and ignores `x-subscription-id`.
    /// * `request` - The HTTP request, for its headers.
    /// * `params` - The JSON-RPC parameters: `[data]` or `[data, config]`.
    ///
    /// # Returns
    ///
    /// The transaction's signature once it is on the request link.
    ///
    /// # Errors
    ///
    /// A [`Refusal`] for bad parameters or an unsupported encoding, then for whatever
    /// [`super::submit::Submitter::submit`] refuses, worded as [`SubmitError`] displays.
    fn send_transaction(
        &mut self,
        route: RpcRoute,
        request: &Request<'_>,
        params: Option<&RawValue>,
    ) -> Result<Signature, Refusal> {
        debug!("send_transaction rpc request received");
        let SendTransactionParams { data, config } = SendTransactionParams::parse(params)?;
        let config = config.unwrap_or_default();
        let encoding = config
            .config
            .encoding
            .unwrap_or(UiTransactionEncoding::Base58)
            .into_binary_encoding()
            .ok_or_else(|| {
                Refusal::new(
                    RefusalKind::InvalidParams,
                    format_args!("unsupported encoding"),
                )
            })?;
        let ids = ClientIds::read(request, route.reads_subscription_id());
        // A client that simulated already skips preflight, as jet.
        let skip_preflight = config.config.skip_preflight || simulation_performed(request);
        self.submitter
            .submit(Submission {
                input: Input::Text(EncodedText {
                    text: &data,
                    encoding,
                }),
                require_tip: route == RpcRoute::SendViaTip,
                preflight_requested: !skip_preflight,
                policies: &config.forwarding_policies,
                ids,
            })
            .map_err(|rejection| {
                let refusal =
                    Refusal::new(rejection.error.kind(), format_args!("{}", rejection.error));
                self.record_handler_error(&rejection, refusal.message.as_str(), ids);
                refusal
            })
    }

    /// Counts and logs a refused `sendTransaction` as jet's `check_tip` and
    /// `TransactionHandler::handle_versioned_transaction` do: the refusals they return are
    /// counted in `incr_versioned_txn_handler_error`, and the handler's own also logged
    /// with the signature (`[REDACTED]` unless `log_invalid_txn`).
    ///
    /// # Arguments
    ///
    /// * `rejection` - Why, and the signature if the transaction parsed.
    /// * `message` - The client's message, logged.
    /// * `ids` - The client's ids, for the request id.
    fn record_handler_error(&self, rejection: &Rejection, message: &str, ids: ClientIds) {
        let Some(handler_error) = HandlerError::of(&rejection.error) else {
            return;
        };
        jet_metrics::incr_versioned_txn_handler_error(handler_error.name);
        if !handler_error.logged {
            return;
        }
        let signature: &dyn fmt::Display = match (self.log_invalid_txn, &rejection.signature) {
            (true, Some(signature)) => signature,
            (false, Some(_)) => &"[REDACTED]",
            (_, None) => &"unknown",
        };
        warn!(
            signature = %signature,
            x_request_id = %LoggedRequestId(ids.x_request_id),
            error = message,
            "send_transaction failed"
        );
    }
}

/// How jet's JSON-RPC path counts a refusal in `incr_versioned_txn_handler_error`, and
/// whether it logs it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct HandlerError {
    /// The metric label: jet's `TransactionHandlerError` variant, or its tip check's name.
    name: &'static str,
    /// jet logs it with the signature (the handler's refusals, not the tip check's).
    logged: bool,
}

impl HandlerError {
    /// How jet counts `error`, if it does.
    ///
    /// # Arguments
    ///
    /// * `error` - Why the transaction was refused.
    ///
    /// # Returns
    ///
    /// The label and whether it is logged; [`None`] for the refusals jet makes before its
    /// handler runs (decoding, parsing) or never makes (too many policies, busy).
    const fn of(error: &SubmitError) -> Option<Self> {
        let (name, logged) = match error {
            SubmitError::TipDisabled => ("TipDisabled", false),
            SubmitError::MissingTip { .. } => ("MissingTip", false),
            SubmitError::PreflightNotSupported => ("PreflightNotSupported", true),
            // jet's handler refuses a transaction failing sanitize or over its size limit as
            // `InvalidTransaction`.
            SubmitError::SanitizeFailed | SubmitError::OversizedLegacyOrV0 { .. } => {
                ("InvalidTransaction", true)
            }
            SubmitError::Decode(_)
            | SubmitError::TooLarge { .. }
            | SubmitError::Malformed
            | SubmitError::TooManyPolicies(_)
            | SubmitError::Busy => return None,
        };
        Some(Self { name, logged })
    }
}

/// Whether a `content-type` header names JSON, as jsonrpsee requires of a JSON-RPC call.
///
/// # Arguments
///
/// * `content_type` - The `content-type` header, if any.
///
/// # Returns
///
/// `true` for one of [`JSONRPC_CONTENT_TYPES`], in any case.
pub(super) fn is_json_content_type(content_type: Option<&[u8]>) -> bool {
    content_type
        .and_then(header_text)
        .is_some_and(|content_type| {
            JSONRPC_CONTENT_TYPES
                .iter()
                .any(|json| content_type.eq_ignore_ascii_case(json))
        })
}

/// Whether a body opens a JSON-RPC call the way jsonrpsee requires: its first byte that is
/// not ASCII whitespace, within the first [`JSONRPC_OPENING_SCAN_BYTES`], is `{` or `[`.
///
/// # Arguments
///
/// * `body` - The HTTP body.
///
/// # Returns
///
/// `false` for an empty or blank body, or one that opens with anything else.
pub(super) fn opens_json_rpc_call(body: &[u8]) -> bool {
    body.iter()
        .take(JSONRPC_OPENING_SCAN_BYTES)
        .find(|byte| !byte.is_ascii_whitespace())
        .is_some_and(|&byte| byte == b'{' || byte == b'[')
}

/// The members of a request object jsonrpsee checks and [`jsonrpc::parse_request`] does not:
/// the version, and whether the object has an `id` jsonrpsee takes (`"id": null` is a call;
/// no `id`, or one that is not `null`, an unsigned integer or a string, makes it a
/// notification, which jsonrpsee does not run).
#[derive(Debug, Default, Deserialize)]
struct Envelope<'r> {
    /// `jsonrpc`: jsonrpsee runs only `"2.0"`.
    #[serde(borrow, default)]
    jsonrpc: Option<Cow<'r, str>>,
    /// `id` as raw JSON (`null` included), [`None`] when the member is absent.
    #[serde(borrow, default, deserialize_with = "present_raw")]
    id: Option<&'r RawValue>,
}

impl<'r> Envelope<'r> {
    /// Reads the version and `id` of a request body.
    ///
    /// # Arguments
    ///
    /// * `body` - The HTTP body.
    ///
    /// # Returns
    ///
    /// What the body holds; an empty envelope (neither a call nor a notification, no id)
    /// when it is not a JSON object with a string `jsonrpc`.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// let envelope = Envelope::parse(br#"{"jsonrpc":"2.0","method":"getVersion"}"#);
    /// assert!(envelope.is_notification());
    /// ```
    fn parse(body: &'r [u8]) -> Self {
        serde_json::from_slice(body).unwrap_or_default()
    }

    /// The `id` if jsonrpsee reads it as one (its `Id`: `null`, a `u64` or a string).
    ///
    /// # Returns
    ///
    /// The raw id, or [`None`] when absent or of another kind.
    fn request_id(&self) -> Option<&'r RawValue> {
        self.id.filter(|id| {
            let id = id.get();
            id == "null" || id.starts_with('"') || id.parse::<u64>().is_ok()
        })
    }

    /// Whether jsonrpsee takes it as a call: version `2.0` and an id it reads.
    ///
    /// # Returns
    ///
    /// `true` for a call.
    fn is_call(&self) -> bool {
        self.jsonrpc.as_deref() == Some("2.0") && self.request_id().is_some()
    }

    /// Whether jsonrpsee takes it as a notification: version `2.0` and no id it reads.
    ///
    /// # Returns
    ///
    /// `true` for a notification.
    fn is_notification(&self) -> bool {
        self.jsonrpc.as_deref() == Some("2.0") && self.request_id().is_none()
    }
}

/// Reads a member that is present as its raw JSON, so `null` is told apart from absent
/// (serde reads a `null` [`Option`] as [`None`]).
///
/// # Arguments
///
/// * `deserializer` - The member's value.
///
/// # Returns
///
/// The raw value, always [`Some`]; an absent member gets the field's default instead.
///
/// # Errors
///
/// The deserializer's error if the value is not JSON.
fn present_raw<'de, D: de::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<&'de RawValue>, D::Error> {
    <&RawValue>::deserialize(deserializer).map(Some)
}

/// Whether the client says it simulated the transaction already (`simulation-performed:
/// true` or `1`), which skips preflight as jet does.
///
/// # Arguments
///
/// * `request` - The HTTP request.
///
/// # Returns
///
/// `true` for `true` (any case) or `1`.
fn simulation_performed(request: &Request<'_>) -> bool {
    request
        .header(SIMULATION_PERFORMED_HEADER)
        .and_then(header_text)
        .is_some_and(|value| value.eq_ignore_ascii_case("true") || value == "1")
}

/// The parameters of JSON-RPC `sendTransaction`, read as jsonrpsee reads jet's
/// `sendTransaction(data, config)`: by position, `[data]` or `[data, config]` with further
/// elements ignored, or by name, `{"data": .., "config": ..}`.
///
/// # Examples
///
/// ```ignore
/// let SendTransactionParams { data, config } = SendTransactionParams::parse(call.params)?;
/// ```
#[derive(Debug)]
struct SendTransactionParams {
    /// The encoded transaction.
    data: String,
    /// The options, `null` or absent read as [`None`].
    config: Option<JetRpcSendTransactionConfig>,
}

/// [`SendTransactionParams`] given by name, as jsonrpsee's generated `ParamsObject`.
#[derive(Debug, Deserialize)]
struct NamedSendTransactionParams {
    /// The encoded transaction.
    data: String,
    /// The options; absent or `null` is [`None`].
    config: Option<JetRpcSendTransactionConfig>,
}

impl SendTransactionParams {
    /// Parses the raw parameters.
    ///
    /// # Arguments
    ///
    /// * `params` - The request's `params`, if any.
    ///
    /// # Returns
    ///
    /// The parameters.
    ///
    /// # Errors
    ///
    /// [`RefusalKind::InvalidParams`] (`Invalid params`, as jsonrpsee) when they are absent,
    /// neither an array nor an object, or the data or config does not parse.
    fn parse(params: Option<&RawValue>) -> Result<Self, Refusal> {
        let invalid = || Refusal::new(RefusalKind::InvalidParams, format_args!("Invalid params"));
        let params = params.ok_or_else(invalid)?.get();
        // jsonrpsee reads parameters that open with `{` by name, anything else by position.
        let parsed = if params.starts_with('{') {
            serde_json::from_str::<NamedSendTransactionParams>(params)
                .map(|NamedSendTransactionParams { data, config }| Self { data, config })
        } else {
            serde_json::from_str(params)
        };
        parsed.map_err(|_| invalid())
    }
}

impl<'de> Deserialize<'de> for SendTransactionParams {
    fn deserialize<D: de::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        /// Reads the parameter array.
        struct ParamsVisitor;

        impl<'de> de::Visitor<'de> for ParamsVisitor {
            type Value = SendTransactionParams;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("[data] or [data, config]")
            }

            fn visit_seq<A: de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let data = seq
                    .next_element()?
                    .ok_or_else(|| de::Error::invalid_length(0, &self))?;
                let config = seq
                    .next_element::<Option<JetRpcSendTransactionConfig>>()?
                    .flatten();
                // jsonrpsee reads the parameters it knows and ignores the rest; serde_json
                // refuses an array that is not read to its end.
                while seq.next_element::<de::IgnoredAny>()?.is_some() {}
                Ok(SendTransactionParams { data, config })
            }
        }

        deserializer.deserialize_seq(ParamsVisitor)
    }
}

#[cfg(test)]
mod tests {
    use {super::*, crate::messages::TooManyPolicies};

    #[test]
    fn handler_errors_are_counted_as_jets_handler_and_tip_check_count_them() {
        let counted = |error: SubmitError| HandlerError::of(&error).map(|h| (h.name, h.logged));
        assert_eq!(
            counted(SubmitError::TipDisabled),
            Some(("TipDisabled", false))
        );
        assert_eq!(
            counted(SubmitError::MissingTip { min_lamports: 1 }),
            Some(("MissingTip", false))
        );
        assert_eq!(
            counted(SubmitError::PreflightNotSupported),
            Some(("PreflightNotSupported", true))
        );
        assert_eq!(
            counted(SubmitError::SanitizeFailed),
            Some(("InvalidTransaction", true))
        );
        assert_eq!(
            counted(SubmitError::OversizedLegacyOrV0 { size: 1233 }),
            Some(("InvalidTransaction", true))
        );
        for error in [
            SubmitError::TooLarge { size: 4097 },
            SubmitError::Malformed,
            SubmitError::TooManyPolicies(TooManyPolicies { count: 17 }),
            SubmitError::Busy,
        ] {
            assert_eq!(counted(error), None);
        }
    }

    #[test]
    fn json_content_types_match_jsonrpsee() {
        for content_type in JSONRPC_CONTENT_TYPES {
            assert!(is_json_content_type(Some(content_type.as_bytes())));
        }
        assert!(is_json_content_type(Some(b"Application/JSON")));
        assert!(!is_json_content_type(None));
        assert!(!is_json_content_type(Some(b"")));
        assert!(!is_json_content_type(Some(
            b"application/json;charset=latin1"
        )));
        assert!(!is_json_content_type(Some(b"application/jsonx")));
        assert!(!is_json_content_type(Some(
            "application/json\u{e9}".as_bytes()
        )));
    }

    #[test]
    fn a_call_opens_with_a_brace_or_bracket_within_the_scan() {
        assert!(opens_json_rpc_call(b"{"));
        assert!(opens_json_rpc_call(b" \t\r\n\x0c["));
        assert!(!opens_json_rpc_call(b""));
        assert!(!opens_json_rpc_call(b"   "));
        assert!(!opens_json_rpc_call(b"x{"));
        let mut body = vec![b' '; JSONRPC_OPENING_SCAN_BYTES - 1];
        body.push(b'{');
        assert!(opens_json_rpc_call(&body));
        body.insert(0, b' ');
        assert!(!opens_json_rpc_call(&body));
    }

    #[test]
    fn envelope_tells_calls_notifications_and_null_ids_apart() {
        let call = Envelope::parse(br#"{"jsonrpc":"2.0","id":null,"method":"m"}"#);
        assert!(call.is_call() && !call.is_notification());
        assert_eq!(call.request_id().map(RawValue::get), Some("null"));

        let notification = Envelope::parse(br#"{"jsonrpc":"2.0","method":"m"}"#);
        assert!(notification.is_notification() && !notification.is_call());

        let string_id = Envelope::parse(br#"{"jsonrpc":"2.0","id":"x","method":"m"}"#);
        assert!(string_id.is_call());

        // jsonrpsee reads other ids as no id: a notification.
        for id in ["-1", "1.5", "{}", "[]", "true"] {
            let body = format!(r#"{{"jsonrpc":"2.0","id":{id},"method":"m"}}"#);
            let envelope = Envelope::parse(body.as_bytes());
            assert!(envelope.is_notification(), "{id}");
            assert!(envelope.request_id().is_none());
        }

        let old = Envelope::parse(br#"{"jsonrpc":"1.0","id":1}"#);
        assert!(!old.is_call() && !old.is_notification());
        assert_eq!(old.request_id().map(RawValue::get), Some("1"));

        // Not an object, or a version that is not a string: neither, with no id.
        for body in [&b"{"[..], b"[]", br#"{"jsonrpc":2,"id":1}"#] {
            let envelope = Envelope::parse(body);
            assert!(!envelope.is_call() && !envelope.is_notification());
            assert!(envelope.id.is_none());
        }
    }
}
