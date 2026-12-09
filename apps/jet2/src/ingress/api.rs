//! jet's plain HTTP transaction API, `POST /api/v1/transactions`: a raw or encoded body,
//! options in the query and the forwarding-policies header, `text/plain` answers, each
//! transaction through the one submission sequence.

use {
    super::{
        IngressHandler, MALFORMED_TRANSACTION,
        http::{Base58Signature, ClientIds, LoggedRequestId, header_text, send_plain},
        refusal::{Message, Refusal, RefusalKind, too_many_policies},
        submit::{EncodedText, Input, Submission, SubmitError},
    },
    crate::{
        messages::MAX_FORWARDING_POLICIES,
        metrics::{self, Endpoint, RequestResult},
    },
    base64::{Engine as _, prelude::BASE64_STANDARD},
    jet_http::{Request, ResponseWriter, Sent},
    solana_pubkey::Pubkey,
    solana_transaction_status_client_types::TransactionBinaryEncoding,
    std::{fmt, str::FromStr, time::Instant},
    tracing::{debug, warn},
    yellowstone_jet::metrics::jet as jet_metrics,
};

/// jet's plain HTTP transaction API.
pub(super) const API_TRANSACTIONS_PATH: &str = "/api/v1/transactions";

/// The header carrying the plain API's forwarding policies: base58 keys, comma separated.
pub(super) const FORWARDING_POLICIES_HEADER: &str = "solana-forwardingpolicies";

impl IngressHandler<'_> {
    /// Answers `/api/v1/transactions`, as jet's `HttpTransactionHandler::handle_request`.
    ///
    /// # Arguments
    ///
    /// * `request` - The HTTP request.
    /// * `response` - Where the answer goes.
    ///
    /// # Returns
    ///
    /// The `text/plain` answer: `200` (empty, or the signature), `400` with jet's message,
    /// `405` for a method other than `POST`, `503` when the request link is full.
    pub(super) fn api_transactions<'r>(
        &mut self,
        request: &Request<'_>,
        response: ResponseWriter<'r>,
    ) -> Sent<'r> {
        let start = Instant::now();
        if request.method() != "POST" {
            return api_client_error(response, "unknown", 405, "method not allowed, use POST");
        }
        let ids = ClientIds::read(request, true);
        let params =
            match ApiParams::parse(request.query(), request.header(FORWARDING_POLICIES_HEADER)) {
                Ok(params) => params,
                Err(refusal) => {
                    return api_client_error(response, "unknown", 400, refusal.message.as_str());
                }
            };
        let is_raw = request
            .header("content-type")
            .and_then(header_text)
            .is_some_and(|content_type| content_type.starts_with("application/octet-stream"));
        if is_raw && params.encoding_explicit {
            return api_client_error(
                response,
                "raw",
                400,
                "encoding parameter cannot be used with application/octet-stream content type",
            );
        }
        let encoding_label = if is_raw {
            "raw"
        } else {
            params.encoding_label()
        };
        let body = request.body();
        if body.is_empty() {
            return api_client_error(response, encoding_label, 400, "empty transaction body");
        }

        let input = if is_raw {
            Input::Wire(body)
        } else {
            let Ok(text) = std::str::from_utf8(body) else {
                return api_client_error(
                    response,
                    encoding_label,
                    400,
                    "request body must be valid UTF-8",
                );
            };
            let data = text.trim();
            if data.is_empty() {
                return api_client_error(response, encoding_label, 400, "empty transaction body");
            }
            Input::Text(EncodedText {
                text: data,
                encoding: params.encoding,
            })
        };
        let result = self
            .submitter
            .submit(Submission {
                input,
                require_tip: false,
                preflight_requested: false,
                policies: params.policies.as_slice(),
                ids,
            })
            .map_err(|rejection| api_refusal(&rejection.error, is_raw));

        match result {
            Ok(signature) => {
                let elapsed = start.elapsed();
                jet_metrics::http_tx_requests_inc("success", encoding_label);
                jet_metrics::http_tx_request_duration(elapsed);
                metrics::ingress_request(Endpoint::ApiTransactions, RequestResult::Ok);
                debug!(
                    %signature,
                    encoding = encoding_label,
                    elapsed_ms = elapsed.as_millis(),
                    "HTTP transaction submitted"
                );
                match params.response {
                    ResponseMode::Signature => {
                        send_plain(response, 200, Base58Signature::new(&signature).as_str())
                    }
                    ResponseMode::None => response.send(200, b""),
                }
            }
            Err(refusal) => {
                jet_metrics::http_tx_requests_inc("error", encoding_label);
                metrics::ingress_request(Endpoint::ApiTransactions, refusal.kind.result());
                if refusal.kind != RefusalKind::Busy {
                    self.log_refused_body(&refusal, body, is_raw, encoding_label, ids);
                }
                send_plain(
                    response,
                    refusal.kind.api_status(),
                    refusal.message.as_str(),
                )
            }
        }
    }

    /// Logs a refused plain-API transaction as jet does: its body when `log_invalid_txn` is
    /// set (base64 for raw bytes), `[REDACTED]` otherwise. Allocates for raw bodies, as jet.
    ///
    /// # Arguments
    ///
    /// * `refusal` - Why it was refused.
    /// * `body` - The request body.
    /// * `is_raw` - The body is wire bytes, not text.
    /// * `encoding_label` - `raw`, `base58` or `base64`.
    /// * `ids` - The client's ids, for the request id.
    fn log_refused_body(
        &self,
        refusal: &Refusal,
        body: &[u8],
        is_raw: bool,
        encoding_label: &str,
        ids: ClientIds,
    ) {
        let encoded: String;
        let text: &str = if !self.log_invalid_txn {
            "[REDACTED]"
        } else if is_raw {
            encoded = format!("[RAW DATA ENCODED] -- {}", BASE64_STANDARD.encode(body));
            &encoded
        } else {
            std::str::from_utf8(body).unwrap_or("[INVALID UTF-8]")
        };
        warn!(
            error = refusal.message.as_str(),
            x_request_id = %LoggedRequestId(ids.x_request_id),
            encoding = encoding_label,
            body = text,
            "HTTP transaction submission failed"
        );
    }
}

/// Words a refused submission as jet's plain API does: as JSON-RPC does, except that jet
/// prints what its JSON-RPC decoder refuses as a jsonrpsee error object, and words a raw
/// body that is not a transaction its own way.
///
/// # Arguments
///
/// * `error` - Why the submission was refused.
/// * `is_raw` - The body was wire bytes, not text.
///
/// # Returns
///
/// The refusal to answer.
fn api_refusal(error: &SubmitError, is_raw: bool) -> Refusal {
    match error {
        SubmitError::Malformed if is_raw => Refusal::new(
            RefusalKind::InvalidParams,
            format_args!(
                "invalid parameters: failed to deserialize transaction: {MALFORMED_TRANSACTION}"
            ),
        ),
        SubmitError::Decode(_) | SubmitError::Malformed => {
            invalid_parameters_error_object(format_args!("{error}"))
        }
        _ => Refusal::new(error.kind(), format_args!("{error}")),
    }
}

/// How jet's plain API prints an error from its JSON-RPC decoder: `invalid parameters: `,
/// then jsonrpsee's `ErrorObject`, whose `Display` is its `Debug`.
///
/// # Arguments
///
/// * `message` - The decoder's message.
///
/// # Returns
///
/// A [`RefusalKind::InvalidParams`].
fn invalid_parameters_error_object(message: fmt::Arguments<'_>) -> Refusal {
    let message = Message::new(message);
    Refusal::new(
        RefusalKind::InvalidParams,
        format_args!(
            "invalid parameters: ErrorObject {{ code: InvalidParams, message: {:?}, data: None }}",
            message.as_str()
        ),
    )
}

/// What the plain API answers on success.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ResponseMode {
    /// An empty `200`.
    None,
    /// `200` with the base58 signature.
    Signature,
}

/// The plain API's options, from the query and the forwarding-policies header.
#[derive(Debug)]
struct ApiParams {
    /// The text body's encoding; base58 unless the query says otherwise.
    encoding: TransactionBinaryEncoding,
    /// The query named an encoding, which a raw body may not have.
    encoding_explicit: bool,
    /// What to answer on success.
    response: ResponseMode,
    /// The forwarding policies.
    policies: Policies,
}

impl ApiParams {
    /// Parses the options as jet's `RequestParams::parse`. `max_retries` is not read: jet
    /// accepts any value and never uses it.
    ///
    /// # Arguments
    ///
    /// * `query` - The request's query string, if any.
    /// * `policies_header` - The `solana-forwardingpolicies` header, if any.
    ///
    /// # Returns
    ///
    /// The options.
    ///
    /// # Errors
    ///
    /// A [`RefusalKind::InvalidParams`] with jet's message for an unknown `encoding` or
    /// `response`, a header that is not visible ASCII, or too many policies.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// let params = ApiParams::parse(request.query(), request.header(FORWARDING_POLICIES_HEADER))?;
    /// submit(params.encoding, params.policies.as_slice());
    /// ```
    fn parse(query: Option<&str>, policies_header: Option<&[u8]>) -> Result<Self, Refusal> {
        let mut params = Self {
            encoding: TransactionBinaryEncoding::Base58,
            encoding_explicit: false,
            response: ResponseMode::None,
            policies: Policies::EMPTY,
        };
        // `form_urlencoded` borrows unless a value is percent-encoded.
        for (key, value) in form_urlencoded::parse(query.unwrap_or_default().as_bytes()) {
            match key.as_ref() {
                "encoding" => {
                    params.encoding_explicit = true;
                    params.encoding = match value.as_ref() {
                        "base64" => TransactionBinaryEncoding::Base64,
                        "base58" => TransactionBinaryEncoding::Base58,
                        other => {
                            warn!(encoding = other, "unsupported encoding in HTTP tx request");
                            return Err(Refusal::new(
                                RefusalKind::InvalidParams,
                                format_args!("unsupported encoding: must be 'base64' or 'base58'"),
                            ));
                        }
                    };
                }
                "response" => {
                    params.response = match value.as_ref() {
                        "signature" => ResponseMode::Signature,
                        "none" => ResponseMode::None,
                        _ => {
                            return Err(Refusal::new(
                                RefusalKind::InvalidParams,
                                format_args!(
                                    "unsupported response mode: must be 'signature' or 'none'"
                                ),
                            ));
                        }
                    };
                }
                _ => {}
            }
        }
        if let Some(header) = policies_header {
            let text = header_text(header).ok_or_else(|| {
                Refusal::new(
                    RefusalKind::InvalidParams,
                    format_args!("invalid solana-forwardingpolicies header: must be valid UTF-8"),
                )
            })?;
            params.policies = Policies::parse(text)?;
        }
        Ok(params)
    }

    /// The encoding's label for jet's `http_tx_requests` metric.
    ///
    /// # Returns
    ///
    /// `base58` or `base64`.
    const fn encoding_label(&self) -> &'static str {
        match self.encoding {
            TransactionBinaryEncoding::Base58 => "base58",
            TransactionBinaryEncoding::Base64 => "base64",
        }
    }
}

/// Up to [`MAX_FORWARDING_POLICIES`] forwarding policies, kept on the stack.
#[derive(Debug)]
struct Policies {
    keys: [Pubkey; MAX_FORWARDING_POLICIES],
    /// How many of `keys` are set, from the start.
    count: usize,
}

impl Policies {
    /// No policy.
    const EMPTY: Self = Self {
        keys: [Pubkey::new_from_array([0; 32]); MAX_FORWARDING_POLICIES],
        count: 0,
    };

    /// Parses a comma-separated list of base58 keys as jet's `parse_forwarding_policies`:
    /// entries are trimmed, and empty or invalid ones skipped.
    ///
    /// # Arguments
    ///
    /// * `text` - The header value.
    ///
    /// # Returns
    ///
    /// The valid keys, in order.
    ///
    /// # Errors
    ///
    /// [`RefusalKind::InvalidParams`] when more than [`MAX_FORWARDING_POLICIES`] keys are
    /// valid.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// let policies = Policies::parse("11111111111111111111111111111111, invalid")?;
    /// assert_eq!(policies.as_slice().len(), 1);
    /// ```
    fn parse(text: &str) -> Result<Self, Refusal> {
        let mut policies = Self::EMPTY;
        let mut valid = 0;
        for key in text
            .split(',')
            .map(str::trim)
            .filter(|key| !key.is_empty())
            .filter_map(|key| Pubkey::from_str(key).ok())
        {
            if let Some(entry) = policies.keys.get_mut(valid) {
                *entry = key;
            }
            // Counted past the capacity too, so the error says how many were sent.
            valid += 1;
        }
        if valid > MAX_FORWARDING_POLICIES {
            return Err(too_many_policies(valid));
        }
        policies.count = valid;
        Ok(policies)
    }

    /// The policies, in the order given.
    ///
    /// # Returns
    ///
    /// The first `count` keys.
    fn as_slice(&self) -> &[Pubkey] {
        &self.keys[..self.count]
    }
}

/// Answers a plain-API client error before the transaction is looked at, counting it as
/// jet does.
///
/// # Arguments
///
/// * `response` - Where the answer goes.
/// * `encoding_label` - jet's metric label: `unknown`, `raw`, `base58` or `base64`.
/// * `status` - `400` or `405`.
/// * `message` - jet's message.
///
/// # Returns
///
/// The `text/plain` answer.
fn api_client_error<'r>(
    response: ResponseWriter<'r>,
    encoding_label: &str,
    status: u16,
    message: &str,
) -> Sent<'r> {
    jet_metrics::http_tx_requests_inc("error", encoding_label);
    metrics::ingress_request(Endpoint::ApiTransactions, RequestResult::ClientError);
    send_plain(response, status, message)
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::decode::{DECODE_BUFFER_BYTES, decode_transaction},
    };

    #[test]
    fn plain_api_words_decoding_and_parsing_as_jet_and_the_rest_as_json_rpc() {
        let decode = decode_transaction(
            "!!!",
            TransactionBinaryEncoding::Base64,
            &mut [0; DECODE_BUFFER_BYTES],
        )
        .unwrap_err();
        let decode_text = decode.to_string();
        let refusal = api_refusal(&SubmitError::Decode(decode), false);
        assert_eq!(refusal.kind, RefusalKind::InvalidParams);
        assert_eq!(
            refusal.message.as_str(),
            format!(
                "invalid parameters: ErrorObject {{ code: InvalidParams, message: \
                 {decode_text:?}, data: None }}"
            )
        );

        let refusal = api_refusal(&SubmitError::Malformed, false);
        assert_eq!(
            refusal.message.as_str(),
            "invalid parameters: ErrorObject { code: InvalidParams, message: \"failed to \
             deserialize solana_transaction::versioned::VersionedTransaction: malformed \
             transaction\", data: None }"
        );
        let refusal = api_refusal(&SubmitError::Malformed, true);
        assert_eq!(
            refusal.message.as_str(),
            "invalid parameters: failed to deserialize transaction: malformed transaction"
        );

        for is_raw in [false, true] {
            let refusal = api_refusal(&SubmitError::SanitizeFailed, is_raw);
            assert_eq!(refusal.kind, RefusalKind::InvalidTransaction);
            assert_eq!(
                refusal.message.as_str(),
                "invalid transaction: sanitize failed"
            );
            let refusal = api_refusal(&SubmitError::Busy, is_raw);
            assert_eq!(refusal.kind, RefusalKind::Busy);
        }
    }

    #[test]
    fn api_params_default_to_base58_no_response_and_no_policies() {
        for query in [None, Some(""), Some("max_retries=3&other=1")] {
            let params = ApiParams::parse(query, None).unwrap();
            assert_eq!(params.encoding, TransactionBinaryEncoding::Base58);
            assert!(!params.encoding_explicit);
            assert_eq!(params.response, ResponseMode::None);
            assert!(params.policies.as_slice().is_empty());
        }
        let params = ApiParams::parse(Some("encoding=base58"), None).unwrap();
        assert!(params.encoding_explicit);
        assert_eq!(params.encoding_label(), "base58");
        let params = ApiParams::parse(Some("encoding=base%364"), None).unwrap();
        assert_eq!(params.encoding, TransactionBinaryEncoding::Base64);
        assert_eq!(params.encoding_label(), "base64");
    }

    #[test]
    fn policies_skip_empty_and_invalid_entries() {
        let key = Pubkey::new_unique();
        let policies = Policies::parse(&format!(" ,invalid, {key} ,,")).unwrap();
        assert_eq!(policies.as_slice(), [key]);
        assert!(Policies::parse("").unwrap().as_slice().is_empty());
    }
}
