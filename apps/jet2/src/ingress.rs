//! The transaction HTTP thread: jet's transaction endpoints served by a [`jet_http`] server,
//! each accepted transaction handed to the sender thread through the request link.
//!
//! ```no_run
//! use {
//!     jet2::{
//!         carve::{Carver, Footprint, REGION_ALIGN},
//!         ingress::{IngressDeps, IngressHandler, RESPONSE_BYTES},
//!         link::slot_link::{self, SlotLinkLayout},
//!         messages::{REQUEST_SLOT_SIZE, TxMeta},
//!     },
//!     jet_http::{Config, Server, ServerLayout, ServerMemory},
//!     std::{net::TcpListener, sync::Arc},
//!     yellowstone_jet::tip::MinTipLamports,
//! };
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! // The request link to the sender thread, carved once at startup.
//! let link = SlotLinkLayout { slot_count: 1024, slot_size: REQUEST_SLOT_SIZE };
//! let mut footprint = Footprint::default();
//! link.add_to::<TxMeta>(&mut footprint);
//! let mut slab = vec![0u8; footprint.total() + REGION_ALIGN];
//! let offset = slab.as_ptr().align_offset(REGION_ALIGN);
//! let mut carver = Carver::new(&mut slab[offset..offset + footprint.total()]);
//! let (requests, _sender_end) = slot_link::format::<TxMeta>(&mut carver, &link)?;
//!
//! // The handler's response scratch, also reserved once.
//! let mut response = vec![0u8; RESPONSE_BYTES];
//! let handler = IngressHandler::new(
//!     IngressDeps {
//!         requests,
//!         tip_accounts: None,
//!         min_tip_lamports: Arc::new(MinTipLamports::new(0)),
//!         fail_on_preflight: true,
//!         log_invalid_txn: false,
//!     },
//!     &mut response,
//! );
//!
//! let layout = ServerLayout::default();
//! let size = layout.footprint()?;
//! let mut server_slab = vec![0u8; size + ServerLayout::ALIGN];
//! let offset = server_slab.as_ptr().align_offset(ServerLayout::ALIGN);
//! let memory = ServerMemory::format(&mut server_slab[offset..offset + size], &layout)?;
//! let listener = TcpListener::bind("127.0.0.1:8000")?;
//! Server::new(listener, Config::default(), memory, handler)?.run()?;
//! # Ok(())
//! # }
//! ```
//!
//! # Routes
//!
//! | Request | Answer |
//! |---|---|
//! | `POST /api/v1/transactions` | jet's plain HTTP API: `text/plain`, see [`IngressHandler`] |
//! | `POST /api/v1/send-via-tip` | JSON-RPC; `sendTransaction` must tip an allowed address |
//! | `POST` on any other path | JSON-RPC: `getVersion`, `sendTransaction` |
//! | Any other method | `405` |
//!
//! # Contract
//!
//! - **A full request link refuses the transaction, it never waits:** JSON-RPC answers HTTP
//!   `503` with error [`SERVER_BUSY`], the plain API `503 server busy, retry`. The client
//!   retries later.
//! - **Answers match jet's:** the same validation, in the same order, with the same messages
//!   and codes; client mistakes are [`INVALID_PARAMS`] or `400`.
//! - **Transactions are at most `PACKET_DATA_SIZE` on the wire,** jet's limit, checked with
//!   jet's messages. A request slot holds [`MAX_TRANSACTION_BYTES`], asserted at compile
//!   time to be no less, so every transaction jet accepts fits.
//! - **JSON-RPC framing is jsonrpsee's:** a `content-type` other than JSON is `415`, a body
//!   that does not open with `{` or `[` is `400`, and a notification (no `id`) is answered
//!   with an empty `200` and not run, so its transaction is not sent.
//! - **At most [`MAX_FORWARDING_POLICIES`] forwarding policies** per transaction; more is a
//!   client error.
//! - **Nothing is allocated per request by this module itself.** Responses are written into
//!   the [`RESPONSE_BYTES`] buffer given to [`IngressHandler::new`], messages and signatures
//!   into stack buffers. The jet code reused here allocates as it does in jet: parsing the
//!   `sendTransaction` parameters, decoding and deserializing the transaction, and the error
//!   logs.

use {
    crate::{
        jsonrpc::{
            self, INTERNAL_ERROR, INVALID_PARAMS, INVALID_REQUEST, JsonBuf, METHOD_NOT_FOUND,
            PARSE_ERROR, SERVER_BUSY,
        },
        link::slot_link::LinkProducer,
        messages::{
            self, MAX_FORWARDING_POLICIES, MAX_TRANSACTION_BYTES, REQUEST_SLOT_SIZE,
            RequestTooLarge, TxMeta,
        },
        metrics::{self, Endpoint, RequestResult},
    },
    base64::{Engine as _, prelude::BASE64_STANDARD},
    jet_http::{Handler, Request, ResponseWriter, Sent},
    serde::{Deserialize, de},
    serde_json::value::RawValue,
    solana_pubkey::Pubkey,
    solana_signature::Signature,
    solana_transaction::versioned::VersionedTransaction,
    solana_transaction_status_client_types::{TransactionBinaryEncoding, UiTransactionEncoding},
    std::{borrow::Cow, fmt, str::FromStr, sync::Arc, time::Instant},
    tracing::{debug, warn},
    uuid::Uuid,
    yellowstone_jet::{
        http_tx_handler::{SEND_VIA_TIP_PATH, SIMULATION_PERFORMED_HEADER},
        metrics::jet as jet_metrics,
        payload::JetRpcSendTransactionConfig,
        solana::{decode_and_deserialize, get_durable_nonce},
        tip::{MinTipLamports, TipAccounts},
        transaction_handler::TransactionHandler,
    },
    yellowstone_jet_tpu_client::core::PACKET_DATA_SIZE,
};

// Every transaction jet's checks accept fits a request slot.
const _: () = assert!(MAX_TRANSACTION_BYTES >= PACKET_DATA_SIZE);

/// Bytes of response scratch [`IngressHandler::new`] needs: room for any JSON-RPC answer.
pub const RESPONSE_BYTES: usize = 64 * 1024;

/// jet's plain HTTP transaction API.
const API_TRANSACTIONS_PATH: &str = "/api/v1/transactions";

/// The header carrying the plain API's forwarding policies: base58 keys, comma separated.
const FORWARDING_POLICIES_HEADER: &str = "solana-forwardingpolicies";

/// What jsonrpsee, jet's JSON-RPC server, answers a request that is not `POST`.
const JSONRPC_METHOD_NOT_ALLOWED: &[u8] = b"Used HTTP Method is not allowed. POST is required\n";

/// What jsonrpsee answers a `POST` whose `content-type` is not one of
/// [`JSONRPC_CONTENT_TYPES`] (HTTP 415).
const JSONRPC_UNSUPPORTED_CONTENT_TYPE: &[u8] =
    b"Supplied content type is not allowed. Content-Type: application/json is required\n";

/// The `content-type` values jsonrpsee takes as JSON, compared without regard to case
/// (jsonrpsee-server's `is_json`).
const JSONRPC_CONTENT_TYPES: [&str; 6] = [
    "application/json",
    "application/json; charset=utf-8",
    "application/json;charset=utf-8",
    "application/json-rpc",
    "application/json-rpc;charset=utf-8",
    "application/json-rpc; charset=utf-8",
];

/// How far into the body jsonrpsee looks for the `{` or `[` that opens a call; a body
/// without one there is answered `400` with a parse error (jsonrpsee-core's `read_body`).
const JSONRPC_OPENING_SCAN_BYTES: usize = 128;

/// The message of a busy answer, on both APIs.
const BUSY_MESSAGE: &str = "server busy, retry";

/// Longest error message kept; a longer one is cut. jet's longest, a decode error the plain
/// API wraps as `invalid parameters: ErrorObject { .. }`, is about 250 bytes.
const MESSAGE_BYTES: usize = 1024;

/// Characters of a base58 signature at most: 64 bytes encode to at most 88 digits.
const SIGNATURE_BASE58_BYTES: usize = 88;

/// What the transaction HTTP thread needs from the rest of jet2.
pub struct IngressDeps<'a> {
    /// The producing end of the request link to the sender thread.
    pub requests: LinkProducer<'a, TxMeta>,
    /// Addresses a `/api/v1/send-via-tip` transaction may tip; [`None`] refuses every
    /// transaction sent there.
    pub tip_accounts: Option<TipAccounts>,
    /// The smallest tip `/api/v1/send-via-tip` accepts, shared with the admin thread.
    pub min_tip_lamports: Arc<MinTipLamports>,
    /// Refuse JSON-RPC transactions that ask for preflight (jet's `fail_on_preflight`).
    pub fail_on_preflight: bool,
    /// Log the signature or body of a refused transaction instead of `[REDACTED]`.
    pub log_invalid_txn: bool,
}

/// The [`Handler`] of the transaction HTTP thread: validates transactions exactly as jet
/// does and publishes each accepted one on the request link.
///
/// The plain API, `POST /api/v1/transactions`, takes the transaction as the body:
///
/// - `content-type: application/octet-stream`: the wire bytes, at most
///   [`MAX_TRANSACTION_BYTES`] (what a request slot holds);
/// - otherwise, text in the query's `encoding` (`base58`, the default, or `base64`).
///
/// The query's `response=signature` answers `200` with the base58 signature, `response=none`
/// (the default) with an empty `200`. Forwarding policies come from the
/// `solana-forwardingpolicies` header. Refusals are `400` with jet's message.
///
/// # Examples
///
/// ```ignore
/// let mut response = vec![0u8; RESPONSE_BYTES];
/// let handler = IngressHandler::new(deps, &mut response);
/// Server::new(listener, Config::default(), memory, handler)?.run()?;
/// ```
pub struct IngressHandler<'a> {
    requests: LinkProducer<'a, TxMeta>,
    tip_accounts: Option<TipAccounts>,
    min_tip_lamports: Arc<MinTipLamports>,
    fail_on_preflight: bool,
    log_invalid_txn: bool,
    /// The `getVersion` result, serialized once at startup.
    version_json: String,
    /// Where JSON-RPC answers are written before they are sent.
    response: &'a mut [u8],
}

impl<'a> IngressHandler<'a> {
    /// Builds the transaction HTTP thread's handler; give it to [`jet_http::Server::new`].
    ///
    /// # Arguments
    ///
    /// * `deps` - The request link and jet's settings.
    /// * `response` - Response scratch, at least [`RESPONSE_BYTES`] bytes, reserved at
    ///   startup.
    ///
    /// # Returns
    ///
    /// The handler, with jet's `getVersion` answer already serialized.
    ///
    /// # Panics
    ///
    /// Panics if `response` is shorter than [`RESPONSE_BYTES`], or if the request link's
    /// slots are smaller than [`REQUEST_SLOT_SIZE`].
    pub fn new(deps: IngressDeps<'a>, response: &'a mut [u8]) -> Self {
        assert!(
            response.len() >= RESPONSE_BYTES,
            "response scratch is {} bytes, needs {RESPONSE_BYTES}",
            response.len()
        );
        // Checked here rather than by `messages::write_request` on the first transaction.
        assert!(
            deps.requests.slot_size() >= REQUEST_SLOT_SIZE as usize,
            "request slots are {} bytes, need {REQUEST_SLOT_SIZE}",
            deps.requests.slot_size()
        );
        let version_json = serde_json::to_string(&TransactionHandler::get_version())
            .expect("a struct of strings serializes");
        Self {
            requests: deps.requests,
            tip_accounts: deps.tip_accounts,
            min_tip_lamports: deps.min_tip_lamports,
            fail_on_preflight: deps.fail_on_preflight,
            log_invalid_txn: deps.log_invalid_txn,
            version_json,
            response,
        }
    }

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
    fn json_rpc<'r>(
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
    /// A [`Refusal`]: bad parameters, an unsupported encoding or undecodable data, a missing
    /// tip, then whatever [`IngressHandler::handle_versioned_transaction`] refuses.
    fn send_transaction(
        &mut self,
        route: RpcRoute,
        request: &Request<'_>,
        params: Option<&RawValue>,
    ) -> Result<Signature, Refusal> {
        debug!("send_transaction rpc request received");
        let SendTransactionParams { data, config } = SendTransactionParams::parse(params)?;
        let mut config = config.unwrap_or_default();
        if simulation_performed(request) {
            config.config.skip_preflight = true;
        }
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
        // jet's decoder: it counts its own failures and answers with its own message.
        let (_, transaction) = decode_and_deserialize::<VersionedTransaction>(data, encoding)
            .map_err(|error| {
                Refusal::new(
                    RefusalKind::InvalidParams,
                    format_args!("{}", error.message()),
                )
            })?;
        if route == RpcRoute::SendViaTip {
            self.check_tip(&transaction)?;
        }
        let ids = ClientIds::read(request, route.reads_subscription_id());
        self.handle_versioned_transaction(
            &transaction,
            config.config.skip_preflight,
            &config.forwarding_policies,
            ids,
        )
        .inspect_err(|refusal| {
            let Some(name) = refusal.kind.handler_error_name() else {
                return;
            };
            jet_metrics::incr_versioned_txn_handler_error(name);
            let signature: &dyn fmt::Display =
                match (self.log_invalid_txn, transaction.signatures.first()) {
                    (true, Some(signature)) => signature,
                    (false, Some(_)) => &"[REDACTED]",
                    (_, None) => &"unknown",
                };
            warn!(
                signature = %signature,
                x_request_id = %LoggedRequestId(ids.x_request_id),
                error = refusal.message.as_str(),
                "send_transaction failed"
            );
        })
    }

    /// Checks that a `/api/v1/send-via-tip` transaction tips an allowed address, as jet's
    /// `RpcServerImpl::check_tip`.
    ///
    /// # Arguments
    ///
    /// * `transaction` - The decoded transaction.
    ///
    /// # Errors
    ///
    /// [`RefusalKind::InvalidParams`] when no tipping address is configured, or when no
    /// instruction transfers at least [`MinTipLamports::get`] (and at least one) lamports to
    /// one.
    fn check_tip(&self, transaction: &VersionedTransaction) -> Result<(), Refusal> {
        let Some(tip_accounts) = &self.tip_accounts else {
            jet_metrics::incr_versioned_txn_handler_error("TipDisabled");
            return Err(Refusal::new(
                RefusalKind::InvalidParams,
                format_args!("send-via-tip is disabled: no tipping address is configured"),
            ));
        };
        // Read once so the check and the message use the same value.
        let min_tip_lamports = self.min_tip_lamports.get();
        if tip_accounts
            .find_tip(transaction, min_tip_lamports)
            .is_none()
        {
            jet_metrics::incr_versioned_txn_handler_error("MissingTip");
            return Err(Refusal::new(
                RefusalKind::InvalidParams,
                format_args!(
                    "transaction must transfer at least {} lamports to an allowed tipping address",
                    min_tip_lamports.max(1)
                ),
            ));
        }
        Ok(())
    }

    /// Validates a decoded JSON-RPC transaction and publishes it, as jet's
    /// `TransactionHandler::handle_versioned_transaction`: the wire bytes sent on are the
    /// transaction serialized again.
    ///
    /// # Arguments
    ///
    /// * `transaction` - The decoded transaction.
    /// * `skip_preflight` - The client skipped preflight (or said it simulated already).
    /// * `policies` - Its forwarding policies.
    /// * `ids` - The client's request and subscription ids.
    ///
    /// # Returns
    ///
    /// The transaction's signature once it is on the request link.
    ///
    /// # Errors
    ///
    /// [`RefusalKind::PreflightNotSupported`], [`RefusalKind::InvalidTransaction`] (fails
    /// `sanitize`, or serializes past `PACKET_DATA_SIZE`), [`RefusalKind::SerializationFailed`],
    /// and what [`IngressHandler::publish`] refuses.
    fn handle_versioned_transaction(
        &mut self,
        transaction: &VersionedTransaction,
        skip_preflight: bool,
        policies: &[Pubkey],
        ids: ClientIds,
    ) -> Result<Signature, Refusal> {
        if !skip_preflight && self.fail_on_preflight {
            return Err(Refusal::new(
                RefusalKind::PreflightNotSupported,
                format_args!("preflight check is not supported"),
            ));
        }
        transaction.sanitize().map_err(|error| {
            Refusal::new(
                RefusalKind::InvalidTransaction,
                format_args!("invalid transaction: {error}"),
            )
        })?;
        let mut wire = [0u8; PACKET_DATA_SIZE];
        let wire_len = serialize_transaction(transaction, &mut wire)?;
        self.publish(transaction, &wire[..wire_len], policies, ids)
    }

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
    fn api_transactions<'r>(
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

        let result = if is_raw {
            self.submit_raw(body, params.policies.as_slice(), ids)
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
            self.submit_encoded(data, params.encoding, params.policies.as_slice(), ids)
        };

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

    /// Validates a plain-API raw body and publishes it unchanged, as jet's
    /// `TransactionHandler::handle_raw_transaction`.
    ///
    /// # Arguments
    ///
    /// * `body` - The wire transaction.
    /// * `policies` - Its forwarding policies.
    /// * `ids` - The client's request and subscription ids.
    ///
    /// # Returns
    ///
    /// The transaction's signature once it is on the request link.
    ///
    /// # Errors
    ///
    /// [`RefusalKind::InvalidTransaction`] for a body over `PACKET_DATA_SIZE` or a transaction
    /// failing `sanitize`, [`RefusalKind::InvalidParams`] when it does not deserialize, and
    /// what [`IngressHandler::publish`] refuses.
    fn submit_raw(
        &mut self,
        body: &[u8],
        policies: &[Pubkey],
        ids: ClientIds,
    ) -> Result<Signature, Refusal> {
        if body.len() > PACKET_DATA_SIZE {
            return Err(transaction_too_large(body.len() as u64, PACKET_DATA_SIZE));
        }
        let transaction: VersionedTransaction = wincode::deserialize(body).map_err(|error| {
            Refusal::new(
                RefusalKind::InvalidParams,
                format_args!("invalid parameters: failed to deserialize transaction: {error}"),
            )
        })?;
        sanitize(&transaction)?;
        self.publish(&transaction, body, policies, ids)
    }

    /// Decodes and validates a plain-API text body and publishes the decoded bytes, as jet's
    /// `TransactionHandler::handle_transaction` with preflight skipped.
    ///
    /// # Arguments
    ///
    /// * `data` - The encoded transaction, trimmed and not empty.
    /// * `encoding` - Its encoding.
    /// * `policies` - Its forwarding policies.
    /// * `ids` - The client's request and subscription ids.
    ///
    /// # Returns
    ///
    /// The transaction's signature once it is on the request link.
    ///
    /// # Errors
    ///
    /// [`RefusalKind::InvalidParams`] when jet's decoder refuses `data` (its error printed as
    /// jet prints it), [`RefusalKind::InvalidTransaction`] when `sanitize` fails, and what
    /// [`IngressHandler::publish`] refuses.
    fn submit_encoded(
        &mut self,
        data: &str,
        encoding: TransactionBinaryEncoding,
        policies: &[Pubkey],
        ids: ClientIds,
    ) -> Result<Signature, Refusal> {
        // jet's decoder takes the text by value: the one allocation it forces.
        let (wire, transaction) =
            decode_and_deserialize::<VersionedTransaction>(data.to_owned(), encoding).map_err(
                |error| {
                    Refusal::new(
                        RefusalKind::InvalidParams,
                        format_args!("invalid parameters: {error}"),
                    )
                },
            )?;
        sanitize(&transaction)?;
        self.publish(&transaction, &wire, policies, ids)
    }

    /// Hands a validated transaction to the sender thread: claims a request slot, writes the
    /// wire bytes and policies into it, and publishes its [`TxMeta`].
    ///
    /// # Arguments
    ///
    /// * `transaction` - The transaction, already through `sanitize`.
    /// * `wire` - Its wire bytes.
    /// * `policies` - Its forwarding policies.
    /// * `ids` - The client's request and subscription ids.
    ///
    /// # Returns
    ///
    /// The transaction's signature.
    ///
    /// # Errors
    ///
    /// [`RefusalKind::InvalidParams`] for more than [`MAX_FORWARDING_POLICIES`] policies,
    /// checked before claiming a slot;
    /// [`RefusalKind::Busy`] when every request slot is in flight (the sender has not caught
    /// up; retrying later helps).
    fn publish(
        &mut self,
        transaction: &VersionedTransaction,
        wire: &[u8],
        policies: &[Pubkey],
        ids: ClientIds,
    ) -> Result<Signature, Refusal> {
        // `wire` passed jet's `PACKET_DATA_SIZE` check, and a slot holds that much (asserted
        // at compile time), so `write_request` cannot refuse it.
        if policies.len() > MAX_FORWARDING_POLICIES {
            return Err(too_many_policies(policies.len()));
        }
        // `sanitize` passed, so the transaction has at least one signature (every message
        // version needs a writable signing fee payer) and no more signatures than static keys.
        let signature = transaction.signatures[0];
        let meta = TxMeta {
            signature,
            signer: transaction.message.static_account_keys()[0],
            recent_blockhash: *transaction.message.recent_blockhash(),
            durable_nonce: get_durable_nonce(transaction).is_some(),
            x_request_id: ids.x_request_id,
            x_subscription_id: ids.x_subscription_id,
            // At most `MAX_FORWARDING_POLICIES` (16), checked above.
            policy_count: policies.len() as u8,
        };
        let Some(mut slot) = self.requests.claim() else {
            return Err(Refusal::new(
                RefusalKind::Busy,
                format_args!("{BUSY_MESSAGE}"),
            ));
        };
        // Both sizes are checked above.
        let len = messages::write_request(slot.buf_mut(), wire, policies)
            .expect("wire and policies checked to fit a request slot");
        slot.publish(len, meta);
        Ok(signature)
    }
}

impl Handler for IngressHandler<'_> {
    fn handle<'r>(&mut self, request: &Request<'_>, response: ResponseWriter<'r>) -> Sent<'r> {
        match request.path() {
            API_TRANSACTIONS_PATH => self.api_transactions(request, response),
            SEND_VIA_TIP_PATH => self.json_rpc(RpcRoute::SendViaTip, request, response),
            _ => self.json_rpc(RpcRoute::Solana, request, response),
        }
    }
}

/// Which JSON-RPC endpoint a request came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RpcRoute {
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

/// The client's ids, from its headers: each is kept only if it is a valid UUID.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ClientIds {
    /// `x-request-id`.
    x_request_id: Option<Uuid>,
    /// `x-subscription-id`.
    x_subscription_id: Option<Uuid>,
}

impl ClientIds {
    /// Reads the ids as jet's `HttpTxMiddleware`.
    ///
    /// # Arguments
    ///
    /// * `request` - The HTTP request.
    /// * `read_subscription_id` - `false` leaves `x_subscription_id` empty whatever the
    ///   header says.
    ///
    /// # Returns
    ///
    /// The ids found.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// let ids = ClientIds::read(request, route.reads_subscription_id());
    /// ```
    fn read(request: &Request<'_>, read_subscription_id: bool) -> Self {
        let uuid = |name| {
            request
                .header(name)
                .and_then(header_text)
                .and_then(|text| Uuid::try_parse(text).ok())
        };
        Self {
            x_request_id: uuid("x-request-id"),
            x_subscription_id: if read_subscription_id {
                uuid("x-subscription-id")
            } else {
                None
            },
        }
    }
}

/// An `x-request-id` as jet logs it: the UUID, or `unknown`.
struct LoggedRequestId(Option<Uuid>);

impl fmt::Display for LoggedRequestId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Some(request_id) => fmt::Display::fmt(&request_id, formatter),
            None => formatter.write_str("unknown"),
        }
    }
}

/// A header value as text, as `hyper`'s `HeaderValue::to_str`: only visible ASCII and tabs.
///
/// # Arguments
///
/// * `value` - The raw header value.
///
/// # Returns
///
/// The value, or `None` if a byte is outside visible ASCII and tab.
fn header_text(value: &[u8]) -> Option<&str> {
    if value
        .iter()
        .all(|&byte| byte == b'\t' || (0x20..0x7f).contains(&byte))
    {
        // Visible ASCII is valid UTF-8.
        std::str::from_utf8(value).ok()
    } else {
        None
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
fn is_json_content_type(content_type: Option<&[u8]>) -> bool {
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
fn opens_json_rpc_call(body: &[u8]) -> bool {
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

/// Why a transaction request was refused. The first four are jet's
/// `TransactionHandlerError` variants.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RefusalKind {
    /// Bad parameters or undecodable data, a missing tip, too many policies.
    InvalidParams,
    /// The transaction fails `sanitize` or is too large.
    InvalidTransaction,
    /// The client asked for preflight, which is not supported.
    PreflightNotSupported,
    /// The transaction could not be serialized again: our side.
    SerializationFailed,
    /// The request link is full: the sender has not caught up.
    Busy,
}

impl RefusalKind {
    /// The JSON-RPC error code, as jet's `TransactionHandlerError` mapping.
    ///
    /// # Returns
    ///
    /// [`INTERNAL_ERROR`] for [`RefusalKind::SerializationFailed`], [`SERVER_BUSY`] for
    /// [`RefusalKind::Busy`], [`INVALID_PARAMS`] for the client's mistakes.
    const fn code(self) -> i64 {
        match self {
            Self::SerializationFailed => INTERNAL_ERROR,
            Self::Busy => SERVER_BUSY,
            Self::InvalidParams | Self::InvalidTransaction | Self::PreflightNotSupported => {
                INVALID_PARAMS
            }
        }
    }

    /// The HTTP status of a JSON-RPC refusal.
    ///
    /// # Returns
    ///
    /// `503` when busy; `200` otherwise, the error being in the JSON-RPC body.
    const fn json_rpc_status(self) -> u16 {
        match self {
            Self::Busy => 503,
            _ => 200,
        }
    }

    /// The HTTP status of a plain-API refusal.
    ///
    /// # Returns
    ///
    /// `503` when busy; `400` otherwise, as jet answers every refusal.
    const fn api_status(self) -> u16 {
        match self {
            Self::Busy => 503,
            _ => 400,
        }
    }

    /// The result for [`metrics::ingress_request`].
    ///
    /// # Returns
    ///
    /// [`RequestResult::Busy`], [`RequestResult::ServerError`] for a serialization failure,
    /// [`RequestResult::ClientError`] otherwise.
    const fn result(self) -> RequestResult {
        match self {
            Self::Busy => RequestResult::Busy,
            Self::SerializationFailed => RequestResult::ServerError,
            Self::InvalidParams | Self::InvalidTransaction | Self::PreflightNotSupported => {
                RequestResult::ClientError
            }
        }
    }

    /// The label jet counts in `incr_versioned_txn_handler_error` (and logs) when
    /// `handle_versioned_transaction` refuses a JSON-RPC transaction.
    ///
    /// # Returns
    ///
    /// The variant name, or `None` for the kinds that function never returned in jet.
    const fn handler_error_name(self) -> Option<&'static str> {
        match self {
            Self::InvalidTransaction => Some("InvalidTransaction"),
            Self::PreflightNotSupported => Some("PreflightNotSupported"),
            Self::SerializationFailed => Some("SerializationFailed"),
            Self::InvalidParams | Self::Busy => None,
        }
    }
}

/// A refused transaction request: its kind and jet's message for it.
#[derive(Debug)]
struct Refusal {
    kind: RefusalKind,
    message: Message,
}

impl Refusal {
    /// Builds a refusal, formatting its message on the stack.
    ///
    /// # Arguments
    ///
    /// * `kind` - Why.
    /// * `message` - The text the client gets.
    ///
    /// # Returns
    ///
    /// The refusal.
    fn new(kind: RefusalKind, message: fmt::Arguments<'_>) -> Self {
        Self {
            kind,
            message: Message::new(message),
        }
    }
}

/// jet's refusal of a transaction larger than it accepts.
///
/// # Arguments
///
/// * `size` - The transaction's size in bytes.
/// * `limit` - The most accepted: `PACKET_DATA_SIZE`.
///
/// # Returns
///
/// A [`RefusalKind::InvalidTransaction`].
fn transaction_too_large(size: u64, limit: usize) -> Refusal {
    Refusal::new(
        RefusalKind::InvalidTransaction,
        format_args!(
            "invalid transaction: transaction size {size} exceeds maximum allowed size of \
             {limit} bytes"
        ),
    )
}

/// The refusal of more than [`MAX_FORWARDING_POLICIES`] policies.
///
/// # Arguments
///
/// * `count` - How many were sent.
///
/// # Returns
///
/// A [`RefusalKind::InvalidParams`].
fn too_many_policies(count: usize) -> Refusal {
    Refusal::new(
        RefusalKind::InvalidParams,
        format_args!("invalid parameters: {}", RequestTooLarge::Policies(count)),
    )
}

/// Runs `sanitize`, with jet's refusal.
///
/// # Arguments
///
/// * `transaction` - The decoded transaction.
///
/// # Errors
///
/// [`RefusalKind::InvalidTransaction`] with the sanitize error.
fn sanitize(transaction: &VersionedTransaction) -> Result<(), Refusal> {
    transaction.sanitize().map_err(|error| {
        Refusal::new(
            RefusalKind::InvalidTransaction,
            format_args!("invalid transaction: {error}"),
        )
    })
}

/// Serializes a transaction into a packet-sized stack buffer, as jet's
/// `wincode::serialize` then size check.
///
/// # Arguments
///
/// * `transaction` - The transaction.
/// * `wire` - Where its bytes go.
///
/// # Returns
///
/// How many bytes were written; the wire transaction is `&wire[..written]`.
///
/// # Errors
///
/// [`RefusalKind::SerializationFailed`] if wincode fails, [`RefusalKind::InvalidTransaction`]
/// if it is larger than `PACKET_DATA_SIZE`.
fn serialize_transaction(
    transaction: &VersionedTransaction,
    wire: &mut [u8; PACKET_DATA_SIZE],
) -> Result<usize, Refusal> {
    let serialization_failed = |error: wincode::WriteError| {
        Refusal::new(
            RefusalKind::SerializationFailed,
            format_args!("failed to serialize transaction: {error}"),
        )
    };
    let size = wincode::serialized_size(transaction).map_err(serialization_failed)?;
    if size > PACKET_DATA_SIZE as u64 {
        return Err(transaction_too_large(size, PACKET_DATA_SIZE));
    }
    // At most `PACKET_DATA_SIZE`, checked above.
    let size = size as usize;
    wincode::serialize_into(&mut wire[..size], transaction).map_err(serialization_failed)?;
    Ok(size)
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

/// Sends a `text/plain` answer, the content type jet's plain API uses.
///
/// # Arguments
///
/// * `response` - Where the answer goes.
/// * `status` - The HTTP status.
/// * `text` - The body.
///
/// # Returns
///
/// The [`Sent`] to return from the handler.
fn send_plain<'r>(response: ResponseWriter<'r>, status: u16, text: &str) -> Sent<'r> {
    response
        .header("content-type", "text/plain")
        .send(status, text.as_bytes())
}

/// Writes a JSON-RPC answer into the response scratch and sends it.
///
/// # Arguments
///
/// * `scratch` - The handler's response scratch.
/// * `response` - Where the answer goes.
/// * `status` - The HTTP status.
/// * `write` - Writes the answer.
///
/// # Returns
///
/// The [`Sent`] to return from the handler; a fixed `500` if the answer did not fit.
fn send_json<'r>(
    scratch: &mut [u8],
    response: ResponseWriter<'r>,
    status: u16,
    write: impl FnOnce(&mut JsonBuf<'_>),
) -> Sent<'r> {
    let mut json = JsonBuf::new(scratch);
    write(&mut json);
    jsonrpc::send(response, status, &json)
}

/// A base58 signature, encoded on the stack.
///
/// # Examples
///
/// ```ignore
/// let text = Base58Signature::new(&signature);
/// response.send(200, text.as_str().as_bytes())
/// ```
struct Base58Signature {
    bytes: [u8; SIGNATURE_BASE58_BYTES],
    len: usize,
}

impl Base58Signature {
    /// Encodes `signature`.
    ///
    /// # Arguments
    ///
    /// * `signature` - The signature.
    ///
    /// # Returns
    ///
    /// Its base58 text.
    fn new(signature: &Signature) -> Self {
        let mut bytes = [0; SIGNATURE_BASE58_BYTES];
        let len = bs58::encode(signature.as_ref())
            .onto(&mut bytes[..])
            .expect("64 bytes encode to at most 88 base58 digits");
        Self { bytes, len }
    }

    /// The text.
    ///
    /// # Returns
    ///
    /// The base58 digits.
    fn as_str(&self) -> &str {
        std::str::from_utf8(&self.bytes[..self.len]).expect("the base58 alphabet is ASCII")
    }
}

/// An error message formatted on the stack, cut at [`MESSAGE_BYTES`] on a character boundary.
///
/// # Examples
///
/// ```ignore
/// let message = Message::new(format_args!("invalid transaction: {error}"));
/// jsonrpc::write_error(json, id, INVALID_PARAMS, message.as_str());
/// ```
struct Message {
    bytes: [u8; MESSAGE_BYTES],
    /// Bytes of `bytes` written, from the start; always on a character boundary.
    len: usize,
}

impl Message {
    /// Formats a message.
    ///
    /// # Arguments
    ///
    /// * `text` - The message.
    ///
    /// # Returns
    ///
    /// The message, cut if longer than [`MESSAGE_BYTES`].
    fn new(text: fmt::Arguments<'_>) -> Self {
        let mut message = Self {
            bytes: [0; MESSAGE_BYTES],
            len: 0,
        };
        // `write_str` below never fails: what does not fit is dropped.
        let _ = fmt::Write::write_fmt(&mut message, text);
        message
    }

    /// The message.
    ///
    /// # Returns
    ///
    /// The text written.
    fn as_str(&self) -> &str {
        std::str::from_utf8(&self.bytes[..self.len]).expect("cut on a character boundary")
    }
}

impl fmt::Debug for Message {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self.as_str(), formatter)
    }
}

impl fmt::Write for Message {
    /// Appends as much of `text` as fits, ending on a character boundary.
    fn write_str(&mut self, text: &str) -> fmt::Result {
        let mut take = text.len().min(MESSAGE_BYTES - self.len);
        while !text.is_char_boundary(take) {
            take -= 1;
        }
        self.bytes[self.len..self.len + take].copy_from_slice(&text.as_bytes()[..take]);
        self.len += take;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{
            carve::{Carver, Footprint, REGION_ALIGN},
            link::slot_link::{self, LinkConsumer, SlotLinkLayout},
            messages::REQUEST_SLOT_SIZE,
        },
        jet_http::{Config, Server, ServerLayout, ServerMemory},
        solana_hash::Hash,
        solana_keypair::Keypair,
        solana_message::{VersionedMessage, v0},
        solana_signer::Signer,
        solana_system_interface::instruction::{advance_nonce_account, transfer},
        std::{
            io::{BufRead, BufReader, Read, Write},
            net::{SocketAddr, TcpListener, TcpStream},
            thread,
            time::Duration,
        },
    };

    const MIN_TIP_LAMPORTS: u64 = 1_000_000;

    /// How an [`IngressHandler`] under test is set up.
    struct Setup {
        slot_count: u32,
        tip_accounts: Option<TipAccounts>,
        min_tip_lamports: Arc<MinTipLamports>,
        fail_on_preflight: bool,
    }

    impl Default for Setup {
        fn default() -> Self {
            Self {
                slot_count: 4,
                tip_accounts: None,
                min_tip_lamports: Arc::new(MinTipLamports::new(MIN_TIP_LAMPORTS)),
                fail_on_preflight: true,
            }
        }
    }

    /// A parsed HTTP answer.
    #[derive(Debug)]
    struct Reply {
        status: u16,
        content_type: Option<String>,
        body: Vec<u8>,
    }

    impl Reply {
        fn text(&self) -> &str {
            std::str::from_utf8(&self.body).unwrap()
        }

        fn json(&self) -> serde_json::Value {
            serde_json::from_slice(&self.body).unwrap()
        }
    }

    /// A transaction the sender would pop: its descriptor, wire bytes and policies.
    struct Popped {
        meta: TxMeta,
        wire: Vec<u8>,
        policies: Vec<Pubkey>,
    }

    /// The sender's end of the request link, as a test sees it.
    struct Sender {
        requests: LinkConsumer<'static, TxMeta>,
    }

    impl Sender {
        /// Pops and releases the next request, if any.
        fn pop(&mut self) -> Option<Popped> {
            let received = self.requests.pop()?;
            let popped = Popped {
                meta: received.meta,
                wire: self.requests.payload(&received).to_vec(),
                policies: messages::read_policies(
                    self.requests.slot_bytes(received.slot),
                    received.meta.policy_count,
                )
                .collect(),
            };
            self.requests.release(received.slot);
            Some(popped)
        }
    }

    /// Serves an [`IngressHandler`] on a free port, with a request link of
    /// `setup.slot_count` slots, while `check` runs.
    fn with_ingress(setup: Setup, check: impl FnOnce(SocketAddr, &mut Sender)) {
        let link = SlotLinkLayout {
            slot_count: setup.slot_count,
            slot_size: REQUEST_SLOT_SIZE,
        };
        let mut footprint = Footprint::default();
        link.add_to::<TxMeta>(&mut footprint);
        let link_len = footprint.total();
        let link_slab = vec![0u8; link_len + REGION_ALIGN].leak();
        let offset = link_slab.as_ptr().align_offset(REGION_ALIGN);
        let mut carver = Carver::new(&mut link_slab[offset..offset + link_len]);
        let (requests, consumer) = slot_link::format::<TxMeta>(&mut carver, &link).unwrap();

        let mut response = vec![0u8; RESPONSE_BYTES];
        let handler = IngressHandler::new(
            IngressDeps {
                requests,
                tip_accounts: setup.tip_accounts,
                min_tip_lamports: setup.min_tip_lamports,
                fail_on_preflight: setup.fail_on_preflight,
                log_invalid_txn: true,
            },
            &mut response,
        );

        let layout = ServerLayout {
            max_connections: 4,
            connection_scratch_bytes: 32 * 1024,
        };
        let size = layout.footprint().unwrap();
        let mut server_slab = vec![0u8; size + ServerLayout::ALIGN];
        let offset = server_slab.as_ptr().align_offset(ServerLayout::ALIGN);
        let memory =
            ServerMemory::format(&mut server_slab[offset..offset + size], &layout).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = Server::new(listener, Config::default(), memory, handler).unwrap();
        let shutdown = server.shutdown_handle();
        let mut sender = Sender { requests: consumer };
        thread::scope(|scope| {
            let serving = scope.spawn(move || server.run());
            check(address, &mut sender);
            shutdown.shutdown();
            serving.join().unwrap().unwrap();
        });
    }

    /// Sends one request on a new connection and reads the answer.
    fn call(
        address: SocketAddr,
        method: &str,
        target: &str,
        headers: &[(&str, &[u8])],
        body: &[u8],
    ) -> Reply {
        let mut stream = TcpStream::connect(address).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let mut bytes =
            format!("{method} {target} HTTP/1.1\r\nhost: x\r\nconnection: close\r\n").into_bytes();
        for (name, value) in headers {
            bytes.extend_from_slice(name.as_bytes());
            bytes.extend_from_slice(b": ");
            bytes.extend_from_slice(value);
            bytes.extend_from_slice(b"\r\n");
        }
        bytes.extend_from_slice(format!("content-length: {}\r\n\r\n", body.len()).as_bytes());
        bytes.extend_from_slice(body);
        stream.write_all(&bytes).unwrap();

        let mut reader = BufReader::new(stream);
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        let status = line.split_whitespace().nth(1).unwrap().parse().unwrap();
        let mut content_type = None;
        loop {
            line.clear();
            reader.read_line(&mut line).unwrap();
            let header = line.trim_end();
            if header.is_empty() {
                break;
            }
            if let Some((name, value)) = header.split_once(':')
                && name.eq_ignore_ascii_case("content-type")
            {
                content_type = Some(value.trim().to_owned());
            }
        }
        // `connection: close`, so the body runs to the end of the stream.
        let mut body = Vec::new();
        reader.read_to_end(&mut body).unwrap();
        Reply {
            status,
            content_type,
            body,
        }
    }

    /// A JSON-RPC call on `path` with id 1.
    fn rpc(
        address: SocketAddr,
        path: &str,
        headers: &[(&str, &[u8])],
        method: &str,
        params: serde_json::Value,
    ) -> Reply {
        let body =
            serde_json::json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
        post_json(address, path, headers, body.to_string().as_bytes())
    }

    /// A `POST` of `body` on `path` with `content-type: application/json`.
    fn post_json(address: SocketAddr, path: &str, headers: &[(&str, &[u8])], body: &[u8]) -> Reply {
        let mut with_json = vec![JSON];
        with_json.extend_from_slice(headers);
        call(address, "POST", path, &with_json, body)
    }

    const JSON: (&str, &[u8]) = ("content-type", b"application/json");

    /// `sendTransaction` with base64 data and preflight skipped.
    fn send_base64(
        address: SocketAddr,
        path: &str,
        headers: &[(&str, &[u8])],
        transaction: &VersionedTransaction,
    ) -> Reply {
        rpc(
            address,
            path,
            headers,
            "sendTransaction",
            serde_json::json!([base64(transaction), {"encoding": "base64", "skipPreflight": true}]),
        )
    }

    fn transfer_transaction(destination: &Pubkey, lamports: u64) -> VersionedTransaction {
        let payer = Keypair::new();
        let message = v0::Message::try_compile(
            &payer.pubkey(),
            &[transfer(&payer.pubkey(), destination, lamports)],
            &[],
            Hash::new_unique(),
        )
        .unwrap();
        VersionedTransaction::try_new(VersionedMessage::V0(message), &[&payer]).unwrap()
    }

    fn any_transaction() -> VersionedTransaction {
        transfer_transaction(&Pubkey::new_unique(), 1)
    }

    fn wire(transaction: &VersionedTransaction) -> Vec<u8> {
        wincode::serialize(transaction).unwrap()
    }

    fn base64(transaction: &VersionedTransaction) -> String {
        BASE64_STANDARD.encode(wire(transaction))
    }

    fn base58(transaction: &VersionedTransaction) -> String {
        bs58::encode(wire(transaction)).into_string()
    }

    /// The JSON-RPC error's code and message.
    fn rpc_error(reply: &Reply) -> (i64, String) {
        let value = reply.json();
        (
            value["error"]["code"].as_i64().unwrap(),
            value["error"]["message"].as_str().unwrap().to_owned(),
        )
    }

    fn policy_header(policies: &[Pubkey]) -> Vec<u8> {
        policies
            .iter()
            .map(Pubkey::to_string)
            .collect::<Vec<_>>()
            .join(",")
            .into_bytes()
    }

    // ---- JSON-RPC sendTransaction ----

    #[test]
    fn send_transaction_lands_in_the_link_with_its_descriptor_and_policies() {
        with_ingress(Setup::default(), |address, sender| {
            let transaction = any_transaction();
            let policies = [Pubkey::new_unique(), Pubkey::new_unique()];
            let request_id = Uuid::new_v4();
            let subscription_id = Uuid::new_v4();
            let reply = rpc(
                address,
                "/",
                &[
                    ("x-request-id", request_id.to_string().as_bytes()),
                    ("x-subscription-id", subscription_id.to_string().as_bytes()),
                ],
                "sendTransaction",
                serde_json::json!([
                    base64(&transaction),
                    {
                        "encoding": "base64",
                        "skipPreflight": true,
                        "forwardingPolicies": [policies[0].to_string(), "invalid", policies[1].to_string()],
                    }
                ]),
            );
            assert_eq!(reply.status, 200);
            assert_eq!(reply.content_type.as_deref(), Some(jsonrpc::CONTENT_TYPE));
            let value = reply.json();
            assert_eq!(value["result"], transaction.signatures[0].to_string());
            assert_eq!(value["id"], 1);

            let popped = sender.pop().expect("published");
            assert_eq!(
                popped.meta,
                TxMeta {
                    signature: transaction.signatures[0],
                    signer: transaction.message.static_account_keys()[0],
                    recent_blockhash: *transaction.message.recent_blockhash(),
                    durable_nonce: false,
                    x_request_id: Some(request_id),
                    x_subscription_id: Some(subscription_id),
                    policy_count: 2,
                }
            );
            assert_eq!(popped.wire, wire(&transaction));
            assert_eq!(popped.policies, policies);
            assert!(sender.pop().is_none());
        });
    }

    #[test]
    fn send_transaction_defaults_to_base58_and_ignores_extra_params() {
        let setup = Setup {
            fail_on_preflight: false,
            ..Setup::default()
        };
        with_ingress(setup, |address, sender| {
            let transaction = any_transaction();
            let reply = rpc(
                address,
                "/",
                &[],
                "sendTransaction",
                serde_json::json!([base58(&transaction), null, "extra"]),
            );
            assert_eq!(
                reply.json()["result"],
                transaction.signatures[0].to_string()
            );
            let popped = sender.pop().unwrap();
            assert_eq!(popped.meta.policy_count, 0);
            assert_eq!(popped.meta.x_request_id, None);
        });
    }

    #[test]
    fn durable_nonce_transactions_are_marked() {
        with_ingress(Setup::default(), |address, sender| {
            let payer = Keypair::new();
            let nonce = Pubkey::new_unique();
            let message = v0::Message::try_compile(
                &payer.pubkey(),
                &[
                    advance_nonce_account(&nonce, &payer.pubkey()),
                    transfer(&payer.pubkey(), &Pubkey::new_unique(), 1),
                ],
                &[],
                Hash::new_unique(),
            )
            .unwrap();
            let transaction =
                VersionedTransaction::try_new(VersionedMessage::V0(message), &[&payer]).unwrap();
            let reply = send_base64(address, "/", &[], &transaction);
            assert_eq!(reply.status, 200);
            assert!(sender.pop().unwrap().meta.durable_nonce);
        });
    }

    #[test]
    fn preflight_is_refused_unless_skipped_or_simulated() {
        with_ingress(Setup::default(), |address, sender| {
            let transaction = any_transaction();
            let params = serde_json::json!([base64(&transaction), {"encoding": "base64"}]);
            let reply = rpc(address, "/", &[], "sendTransaction", params.clone());
            assert_eq!(reply.status, 200);
            assert_eq!(
                rpc_error(&reply),
                (
                    INVALID_PARAMS,
                    "preflight check is not supported".to_owned()
                )
            );
            assert!(sender.pop().is_none());

            for value in [&b"true"[..], b"TRUE", b"1"] {
                let reply = rpc(
                    address,
                    "/",
                    &[(SIMULATION_PERFORMED_HEADER, value)],
                    "sendTransaction",
                    params.clone(),
                );
                assert_eq!(
                    reply.json()["result"],
                    transaction.signatures[0].to_string()
                );
                assert!(sender.pop().is_some());
            }

            let reply = rpc(
                address,
                "/",
                &[(SIMULATION_PERFORMED_HEADER, b"false")],
                "sendTransaction",
                params,
            );
            assert_eq!(rpc_error(&reply).1, "preflight check is not supported");
        });
    }

    #[test]
    fn preflight_is_accepted_when_not_failing_on_it() {
        let setup = Setup {
            fail_on_preflight: false,
            ..Setup::default()
        };
        with_ingress(setup, |address, sender| {
            let transaction = any_transaction();
            let reply = rpc(
                address,
                "/",
                &[],
                "sendTransaction",
                serde_json::json!([base64(&transaction), {"encoding": "base64"}]),
            );
            assert_eq!(
                reply.json()["result"],
                transaction.signatures[0].to_string()
            );
            assert!(sender.pop().is_some());
        });
    }

    #[test]
    fn a_full_link_answers_busy_until_the_sender_catches_up() {
        let setup = Setup {
            slot_count: 1,
            ..Setup::default()
        };
        with_ingress(setup, |address, sender| {
            let first = any_transaction();
            assert_eq!(send_base64(address, "/", &[], &first).status, 200);

            let second = any_transaction();
            let busy = send_base64(address, "/", &[], &second);
            assert_eq!(busy.status, 503);
            assert_eq!(rpc_error(&busy), (SERVER_BUSY, BUSY_MESSAGE.to_owned()));
            assert_eq!(busy.json()["id"], 1);

            assert_eq!(sender.pop().unwrap().meta.signature, first.signatures[0]);
            assert_eq!(send_base64(address, "/", &[], &second).status, 200);
            assert_eq!(sender.pop().unwrap().meta.signature, second.signatures[0]);
        });
    }

    #[test]
    fn bad_params_are_invalid_params() {
        with_ingress(Setup::default(), |address, sender| {
            let invalid = (INVALID_PARAMS, "Invalid params".to_owned());
            let missing = post_json(
                address,
                "/",
                &[],
                br#"{"jsonrpc":"2.0","id":1,"method":"sendTransaction"}"#,
            );
            assert_eq!(rpc_error(&missing), invalid);
            for params in [
                serde_json::Value::Null,
                serde_json::json!("x"),
                serde_json::json!([]),
                serde_json::json!([null]),
                serde_json::json!([1]),
                serde_json::json!(["x", {"encoding": "nope"}]),
                serde_json::json!(["x", 5]),
                // By name: `data` is required, `config` must parse.
                serde_json::json!({}),
                serde_json::json!({"config": {"skipPreflight": true}}),
                serde_json::json!({"data": "x", "config": {"encoding": "nope"}}),
            ] {
                let reply = rpc(address, "/", &[], "sendTransaction", params);
                assert_eq!(rpc_error(&reply), invalid);
            }
            assert!(sender.pop().is_none());
        });
    }

    #[test]
    fn undecodable_data_gets_jets_decoder_message() {
        with_ingress(Setup::default(), |address, sender| {
            let unsupported = rpc(
                address,
                "/",
                &[],
                "sendTransaction",
                serde_json::json!(["x", {"encoding": "json"}]),
            );
            assert_eq!(
                rpc_error(&unsupported),
                (INVALID_PARAMS, "unsupported encoding".to_owned())
            );

            let bad_base64 = rpc(
                address,
                "/",
                &[],
                "sendTransaction",
                serde_json::json!(["!!!", {"encoding": "base64"}]),
            );
            let (code, message) = rpc_error(&bad_base64);
            assert_eq!(code, INVALID_PARAMS);
            assert!(message.starts_with("invalid base64 encoding"), "{message}");

            // One byte past a packet, once decoded.
            let too_large = BASE64_STANDARD.encode([0u8; PACKET_DATA_SIZE + 1]);
            let reply = rpc(
                address,
                "/",
                &[],
                "sendTransaction",
                serde_json::json!([too_large, {"encoding": "base64"}]),
            );
            let (_, message) = rpc_error(&reply);
            assert!(message.starts_with("decoded "), "{message}");
            assert!(message.contains("too large"), "{message}");
            assert!(sender.pop().is_none());
        });
    }

    #[test]
    fn unsanitary_transactions_are_invalid() {
        with_ingress(Setup::default(), |address, sender| {
            let mut transaction = any_transaction();
            transaction.signatures.clear();
            let reply = send_base64(address, "/", &[], &transaction);
            let (code, message) = rpc_error(&reply);
            assert_eq!(code, INVALID_PARAMS);
            assert!(message.starts_with("invalid transaction: "), "{message}");
            assert!(sender.pop().is_none());
        });
    }

    #[test]
    fn transactions_larger_than_a_legacy_packet_are_accepted() {
        with_ingress(Setup::default(), |address, sender| {
            // 40 transfers to distinct accounts: over a legacy packet's 1232 bytes, under
            // jet's 4096.
            let payer = Keypair::new();
            let transfers: Vec<_> = (0..40)
                .map(|_| transfer(&payer.pubkey(), &Pubkey::new_unique(), 1))
                .collect();
            let message =
                v0::Message::try_compile(&payer.pubkey(), &transfers, &[], Hash::new_unique())
                    .unwrap();
            let transaction =
                VersionedTransaction::try_new(VersionedMessage::V0(message), &[&payer]).unwrap();
            let size = wire(&transaction).len();
            assert!(size > 1232 && size <= PACKET_DATA_SIZE, "{size}");

            let reply = send_base64(address, "/", &[], &transaction);
            assert_eq!(
                reply.json()["result"],
                transaction.signatures[0].to_string()
            );
            assert_eq!(sender.pop().unwrap().wire, wire(&transaction));
        });
    }

    #[test]
    fn sixteen_policies_are_accepted_and_seventeen_refused() {
        with_ingress(Setup::default(), |address, sender| {
            let transaction = any_transaction();
            let send = |count: usize| {
                let policies: Vec<String> = (0..count)
                    .map(|_| Pubkey::new_unique().to_string())
                    .collect();
                rpc(
                    address,
                    "/",
                    &[],
                    "sendTransaction",
                    serde_json::json!([
                        base64(&transaction),
                        {"encoding": "base64", "skipPreflight": true, "forwardingPolicies": policies}
                    ]),
                )
            };
            assert_eq!(send(MAX_FORWARDING_POLICIES).status, 200);
            assert_eq!(
                usize::from(sender.pop().unwrap().meta.policy_count),
                MAX_FORWARDING_POLICIES
            );
            let reply = send(MAX_FORWARDING_POLICIES + 1);
            assert_eq!(
                rpc_error(&reply),
                (
                    INVALID_PARAMS,
                    "invalid parameters: 17 forwarding policies; the most is 16".to_owned()
                )
            );
            assert!(sender.pop().is_none());
        });
    }

    // ---- JSON-RPC other methods and framing ----

    #[test]
    fn get_version_answers_jets_version() {
        with_ingress(Setup::default(), |address, _| {
            let reply = rpc(address, "/", &[], "getVersion", serde_json::Value::Null);
            assert_eq!(reply.status, 200);
            assert_eq!(
                reply.json()["result"],
                serde_json::to_value(TransactionHandler::get_version()).unwrap()
            );
        });
    }

    #[test]
    fn unknown_methods_bad_json_and_batches_are_refused() {
        with_ingress(Setup::default(), |address, _| {
            let unknown = rpc(address, "/", &[], "getSlot", serde_json::json!([]));
            assert_eq!(
                rpc_error(&unknown),
                (METHOD_NOT_FOUND, "Method not found".to_owned())
            );
            assert_eq!(unknown.json()["id"], 1);

            let garbage = post_json(address, "/", &[], b"{");
            assert_eq!(garbage.status, 200);
            assert_eq!(
                rpc_error(&garbage),
                (jsonrpc::PARSE_ERROR, "Parse error".to_owned())
            );
            assert!(garbage.json()["id"].is_null());

            let batch = post_json(address, "/", &[], b"[]");
            assert_eq!(
                rpc_error(&batch),
                (jsonrpc::INVALID_REQUEST, "Invalid request".to_owned())
            );
        });
    }

    #[test]
    fn json_rpc_refuses_methods_other_than_post() {
        with_ingress(Setup::default(), |address, _| {
            for path in ["/", SEND_VIA_TIP_PATH] {
                let reply = call(address, "GET", path, &[], b"");
                assert_eq!(reply.status, 405);
                assert_eq!(reply.body, JSONRPC_METHOD_NOT_ALLOWED);
            }
        });
    }

    #[test]
    fn send_transaction_takes_params_by_name() {
        with_ingress(Setup::default(), |address, sender| {
            let transaction = any_transaction();
            let policy = Pubkey::new_unique();
            let reply = rpc(
                address,
                "/",
                &[],
                "sendTransaction",
                serde_json::json!({
                    "data": base64(&transaction),
                    "config": {
                        "encoding": "base64",
                        "skipPreflight": true,
                        "forwardingPolicies": [policy.to_string()],
                    },
                    "ignored": 1,
                }),
            );
            assert_eq!(
                reply.json()["result"],
                transaction.signatures[0].to_string()
            );
            let popped = sender.pop().unwrap();
            assert_eq!(popped.wire, wire(&transaction));
            assert_eq!(popped.policies, [policy]);

            // No config: base58, and preflight asked for, so refused.
            let reply = rpc(
                address,
                "/",
                &[],
                "sendTransaction",
                serde_json::json!({"data": base58(&transaction), "config": null}),
            );
            assert_eq!(
                rpc_error(&reply),
                (
                    INVALID_PARAMS,
                    "preflight check is not supported".to_owned()
                )
            );
            assert!(sender.pop().is_none());
        });
    }

    #[test]
    fn json_rpc_requires_a_json_content_type() {
        with_ingress(Setup::default(), |address, sender| {
            let transaction = any_transaction();
            let body = serde_json::json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "sendTransaction",
                "params": [base64(&transaction), {"encoding": "base64", "skipPreflight": true}],
            })
            .to_string();
            for path in ["/", SEND_VIA_TIP_PATH] {
                for headers in [
                    &[][..],
                    &[("content-type", &b"text/plain"[..])][..],
                    &[("content-type", &b"application/json; charset=latin1"[..])][..],
                ] {
                    let reply = call(address, "POST", path, headers, body.as_bytes());
                    assert_eq!(reply.status, 415, "{path} {headers:?}");
                    assert_eq!(reply.body, JSONRPC_UNSUPPORTED_CONTENT_TYPE);
                    assert_eq!(reply.content_type.as_deref(), Some("text/plain"));
                }
            }
            assert!(sender.pop().is_none());

            for content_type in JSONRPC_CONTENT_TYPES {
                let upper = content_type.to_ascii_uppercase();
                let reply = call(
                    address,
                    "POST",
                    "/",
                    &[("content-type", upper.as_bytes())],
                    body.as_bytes(),
                );
                assert_eq!(reply.status, 200, "{upper}");
                assert!(sender.pop().is_some());
            }
        });
    }

    #[test]
    fn json_rpc_bodies_that_do_not_open_a_call_are_400() {
        with_ingress(Setup::default(), |address, _| {
            let parse_error = (PARSE_ERROR, "Parse error".to_owned());
            let mut late_brace = vec![b' '; JSONRPC_OPENING_SCAN_BYTES];
            late_brace.extend_from_slice(b"{}");
            for body in [&b""[..], b" \r\n\t", b"getVersion", b"\"x\"", &late_brace] {
                let reply = post_json(address, "/", &[], body);
                assert_eq!(reply.status, 400, "{body:?}");
                assert_eq!(rpc_error(&reply), parse_error);
                assert!(reply.json()["id"].is_null());
            }

            // The brace as the last byte looked at still opens a call.
            let mut last_brace = vec![b' '; JSONRPC_OPENING_SCAN_BYTES - 1];
            last_brace.extend_from_slice(br#"{"jsonrpc":"2.0","id":3,"method":"getVersion"}"#);
            let reply = post_json(address, "/", &[], &last_brace);
            assert_eq!(reply.status, 200);
            assert_eq!(reply.json()["id"], 3);
        });
    }

    #[test]
    fn notifications_are_acknowledged_and_not_run() {
        with_ingress(Setup::default(), |address, sender| {
            let transaction = any_transaction();
            let params = serde_json::json!([
                base64(&transaction),
                {"encoding": "base64", "skipPreflight": true}
            ]);
            let notification = serde_json::json!({
                "jsonrpc": "2.0",
                "method": "sendTransaction",
                "params": params,
            });
            let reply = post_json(address, "/", &[], notification.to_string().as_bytes());
            assert_eq!(reply.status, 200);
            assert!(reply.body.is_empty());
            assert!(sender.pop().is_none());

            // jsonrpsee reads an id that is not null, a u64 or a string as none.
            let mut negative_id = notification.clone();
            negative_id["id"] = (-1).into();
            let reply = post_json(address, "/", &[], negative_id.to_string().as_bytes());
            assert_eq!((reply.status, reply.body.len()), (200, 0));
            assert!(sender.pop().is_none());

            // `"id": null` is a call.
            let call = serde_json::json!({
                "jsonrpc": "2.0",
                "id": null,
                "method": "sendTransaction",
                "params": params,
            });
            let reply = post_json(address, "/", &[], call.to_string().as_bytes());
            let value = reply.json();
            assert_eq!(value["result"], transaction.signatures[0].to_string());
            assert!(value["id"].is_null());
            assert!(sender.pop().is_some());
        });
    }

    #[test]
    fn requests_that_are_not_json_rpc_2_are_invalid() {
        with_ingress(Setup::default(), |address, sender| {
            let transaction = any_transaction();
            let params = serde_json::json!([
                base64(&transaction),
                {"encoding": "base64", "skipPreflight": true}
            ]);
            for version in [None, Some("1.0"), Some("2")] {
                let mut request = serde_json::json!({
                    "id": "a",
                    "method": "sendTransaction",
                    "params": params,
                });
                if let Some(version) = version {
                    request["jsonrpc"] = version.into();
                }
                let reply = post_json(address, "/", &[], request.to_string().as_bytes());
                assert_eq!(reply.status, 200);
                assert_eq!(
                    rpc_error(&reply),
                    (INVALID_REQUEST, "Invalid request".to_owned()),
                    "{version:?}"
                );
                assert_eq!(reply.json()["id"], "a");
            }
            assert!(sender.pop().is_none());

            // A request object without a method: invalid with its id, a parse error without.
            let reply = post_json(address, "/", &[], br#"{"jsonrpc":"2.0","id":9}"#);
            assert_eq!(
                rpc_error(&reply),
                (INVALID_REQUEST, "Invalid request".to_owned())
            );
            assert_eq!(reply.json()["id"], 9);
            let reply = post_json(address, "/", &[], br#"{"jsonrpc":"2.0"}"#);
            assert_eq!(rpc_error(&reply), (PARSE_ERROR, "Parse error".to_owned()));
        });
    }

    // ---- send-via-tip ----

    #[test]
    fn send_via_tip_accepts_a_tip_and_ignores_the_subscription_id() {
        let tip = Pubkey::new_unique();
        let setup = Setup {
            tip_accounts: Some(TipAccounts::parse(&tip.to_string()).unwrap()),
            ..Setup::default()
        };
        with_ingress(setup, |address, sender| {
            let transaction = transfer_transaction(&tip, MIN_TIP_LAMPORTS);
            let request_id = Uuid::new_v4();
            let reply = send_base64(
                address,
                SEND_VIA_TIP_PATH,
                &[
                    ("x-request-id", request_id.to_string().as_bytes()),
                    ("x-subscription-id", Uuid::new_v4().to_string().as_bytes()),
                ],
                &transaction,
            );
            assert_eq!(
                reply.json()["result"],
                transaction.signatures[0].to_string()
            );
            let meta = sender.pop().unwrap().meta;
            assert_eq!(meta.x_request_id, Some(request_id));
            assert_eq!(meta.x_subscription_id, None);
        });
    }

    #[test]
    fn send_via_tip_refuses_missing_or_small_tips_and_follows_the_minimum() {
        let tip = Pubkey::new_unique();
        let min_tip_lamports = Arc::new(MinTipLamports::new(MIN_TIP_LAMPORTS));
        let setup = Setup {
            tip_accounts: Some(TipAccounts::parse(&tip.to_string()).unwrap()),
            min_tip_lamports: Arc::clone(&min_tip_lamports),
            ..Setup::default()
        };
        with_ingress(setup, |address, sender| {
            let missing = (
                INVALID_PARAMS,
                "transaction must transfer at least 1000000 lamports to an allowed tipping address"
                    .to_owned(),
            );
            let elsewhere = transfer_transaction(&Pubkey::new_unique(), MIN_TIP_LAMPORTS);
            let reply = send_base64(address, SEND_VIA_TIP_PATH, &[], &elsewhere);
            assert_eq!(rpc_error(&reply), missing);

            let small = transfer_transaction(&tip, MIN_TIP_LAMPORTS - 1);
            let reply = send_base64(address, SEND_VIA_TIP_PATH, &[], &small);
            assert_eq!(rpc_error(&reply), missing);
            assert!(sender.pop().is_none());

            min_tip_lamports.set(MIN_TIP_LAMPORTS - 1);
            let reply = send_base64(address, SEND_VIA_TIP_PATH, &[], &small);
            assert_eq!(reply.status, 200);
            assert!(sender.pop().is_some());

            // A zero minimum still needs one lamport.
            min_tip_lamports.set(0);
            let zero = transfer_transaction(&tip, 0);
            let reply = send_base64(address, SEND_VIA_TIP_PATH, &[], &zero);
            assert_eq!(
                rpc_error(&reply).1,
                "transaction must transfer at least 1 lamports to an allowed tipping address"
            );
        });
    }

    #[test]
    fn send_via_tip_without_tipping_addresses_refuses_everything() {
        with_ingress(Setup::default(), |address, sender| {
            let reply = send_base64(address, SEND_VIA_TIP_PATH, &[], &any_transaction());
            assert_eq!(
                rpc_error(&reply),
                (
                    INVALID_PARAMS,
                    "send-via-tip is disabled: no tipping address is configured".to_owned()
                )
            );
            assert!(sender.pop().is_none());
            // The root path needs no tip.
            assert_eq!(
                send_base64(address, "/", &[], &any_transaction()).status,
                200
            );
        });
    }

    // ---- plain API ----

    const OCTET_STREAM: (&str, &[u8]) = ("content-type", b"application/octet-stream");

    #[test]
    fn api_raw_body_is_published_unchanged_with_header_policies() {
        with_ingress(Setup::default(), |address, sender| {
            let transaction = any_transaction();
            let policies = [Pubkey::new_unique(), Pubkey::new_unique()];
            let mut header = policy_header(&policies[..1]);
            header.extend_from_slice(b", invalid,, ");
            header.extend_from_slice(policies[1].to_string().as_bytes());
            let request_id = Uuid::new_v4();
            let subscription_id = Uuid::new_v4();
            let reply = call(
                address,
                "POST",
                API_TRANSACTIONS_PATH,
                &[
                    OCTET_STREAM,
                    (FORWARDING_POLICIES_HEADER, &header),
                    ("x-request-id", request_id.to_string().as_bytes()),
                    ("x-subscription-id", subscription_id.to_string().as_bytes()),
                ],
                &wire(&transaction),
            );
            assert_eq!(reply.status, 200);
            assert!(reply.body.is_empty());
            let popped = sender.pop().unwrap();
            assert_eq!(popped.wire, wire(&transaction));
            assert_eq!(popped.policies, policies);
            assert_eq!(popped.meta.signature, transaction.signatures[0]);
            assert_eq!(popped.meta.x_request_id, Some(request_id));
            assert_eq!(popped.meta.x_subscription_id, Some(subscription_id));
        });
    }

    #[test]
    fn api_text_bodies_decode_in_the_query_encoding_and_answer_the_signature() {
        with_ingress(Setup::default(), |address, sender| {
            let transaction = any_transaction();
            let body = format!("  {}\n", base58(&transaction));
            let reply = call(
                address,
                "POST",
                "/api/v1/transactions?response=signature&max_retries=abc",
                &[],
                body.as_bytes(),
            );
            assert_eq!(reply.status, 200);
            assert_eq!(reply.content_type.as_deref(), Some("text/plain"));
            assert_eq!(reply.text(), transaction.signatures[0].to_string());
            assert_eq!(sender.pop().unwrap().wire, wire(&transaction));

            let reply = call(
                address,
                "POST",
                "/api/v1/transactions?encoding=base64&response=none",
                &[],
                base64(&transaction).as_bytes(),
            );
            assert_eq!(reply.status, 200);
            assert!(reply.body.is_empty());
            assert_eq!(sender.pop().unwrap().wire, wire(&transaction));
        });
    }

    /// One plain-API request refused before the transaction is decoded.
    struct RefusedCase<'c> {
        method: &'c str,
        target: &'c str,
        headers: &'c [(&'c str, &'c [u8])],
        body: &'c [u8],
        status: u16,
        message: &'c str,
    }

    #[test]
    fn api_refuses_bad_requests_with_jets_messages() {
        with_ingress(Setup::default(), |address, sender| {
            let transaction = wire(&any_transaction());
            let post = |target, headers, body, message| RefusedCase {
                method: "POST",
                target,
                headers,
                body,
                status: 400,
                message,
            };
            let cases = [
                RefusedCase {
                    method: "GET",
                    target: API_TRANSACTIONS_PATH,
                    headers: &[],
                    body: b"",
                    status: 405,
                    message: "method not allowed, use POST",
                },
                post(
                    "/api/v1/transactions?encoding=json",
                    &[],
                    b"x",
                    "unsupported encoding: must be 'base64' or 'base58'",
                ),
                post(
                    "/api/v1/transactions?response=full",
                    &[],
                    b"x",
                    "unsupported response mode: must be 'signature' or 'none'",
                ),
                post(
                    "/api/v1/transactions?encoding=base58",
                    &[OCTET_STREAM],
                    &transaction,
                    "encoding parameter cannot be used with application/octet-stream content type",
                ),
                post(API_TRANSACTIONS_PATH, &[], b"", "empty transaction body"),
                post(
                    API_TRANSACTIONS_PATH,
                    &[OCTET_STREAM],
                    b"",
                    "empty transaction body",
                ),
                post(
                    API_TRANSACTIONS_PATH,
                    &[],
                    b" \r\n\t",
                    "empty transaction body",
                ),
                post(
                    API_TRANSACTIONS_PATH,
                    &[],
                    b"\xff\xfe",
                    "request body must be valid UTF-8",
                ),
            ];
            for case in cases {
                let reply = call(address, case.method, case.target, case.headers, case.body);
                assert_eq!(
                    (reply.status, reply.text()),
                    (case.status, case.message),
                    "{}",
                    case.target
                );
                assert_eq!(reply.content_type.as_deref(), Some("text/plain"));
            }
            assert!(sender.pop().is_none());
        });
    }

    #[test]
    fn api_raw_size_is_checked_before_deserializing() {
        with_ingress(Setup::default(), |address, sender| {
            let too_large = call(
                address,
                "POST",
                API_TRANSACTIONS_PATH,
                &[OCTET_STREAM],
                &[0u8; PACKET_DATA_SIZE + 1],
            );
            assert_eq!(too_large.status, 400);
            assert_eq!(
                too_large.text(),
                format!(
                    "invalid transaction: transaction size {} exceeds maximum allowed size of \
                     {PACKET_DATA_SIZE} bytes",
                    PACKET_DATA_SIZE + 1
                )
            );

            // Exactly jet's limit passes the size check and fails to deserialize.
            let garbage = call(
                address,
                "POST",
                API_TRANSACTIONS_PATH,
                &[OCTET_STREAM],
                &[0xffu8; PACKET_DATA_SIZE],
            );
            assert_eq!(garbage.status, 400);
            assert!(
                garbage
                    .text()
                    .starts_with("invalid parameters: failed to deserialize transaction: "),
                "{}",
                garbage.text()
            );
            assert!(sender.pop().is_none());
        });
    }

    #[test]
    fn api_raw_body_of_exactly_the_limit_is_accepted() {
        with_ingress(Setup::default(), |address, sender| {
            // wincode reads the transaction and leaves trailing bytes, which jet forwards as
            // part of the body: pad a valid transaction to the limit. One past is refused by
            // jet's own check, tested with the other raw sizes.
            let mut body = wire(&any_transaction());
            body.resize(MAX_TRANSACTION_BYTES, 0);
            let post = |body: &[u8]| {
                call(
                    address,
                    "POST",
                    API_TRANSACTIONS_PATH,
                    &[OCTET_STREAM],
                    body,
                )
            };
            assert_eq!(post(&body).status, 200);
            assert_eq!(sender.pop().unwrap().wire, body);
        });
    }

    #[test]
    fn api_decode_and_sanitize_errors_are_400() {
        with_ingress(Setup::default(), |address, sender| {
            let reply = call(
                address,
                "POST",
                "/api/v1/transactions?encoding=base64",
                &[],
                b"!!!",
            );
            assert_eq!(reply.status, 400);
            // jet prints its decoder's error object as it is.
            assert!(
                reply
                    .text()
                    .starts_with("invalid parameters: ErrorObject {"),
                "{}",
                reply.text()
            );
            assert!(reply.text().contains("invalid base64 encoding"));

            let mut unsigned = any_transaction();
            unsigned.signatures.clear();
            let reply = call(
                address,
                "POST",
                API_TRANSACTIONS_PATH,
                &[OCTET_STREAM],
                &wire(&unsigned),
            );
            assert_eq!(reply.status, 400);
            assert!(
                reply.text().starts_with("invalid transaction: "),
                "{}",
                reply.text()
            );
            assert!(sender.pop().is_none());
        });
    }

    #[test]
    fn api_policy_header_must_be_visible_ascii_and_at_most_sixteen() {
        with_ingress(Setup::default(), |address, sender| {
            let transaction = wire(&any_transaction());
            let reply = call(
                address,
                "POST",
                API_TRANSACTIONS_PATH,
                &[OCTET_STREAM, (FORWARDING_POLICIES_HEADER, b"\xc3\xa9")],
                &transaction,
            );
            assert_eq!(reply.status, 400);
            assert_eq!(
                reply.text(),
                "invalid solana-forwardingpolicies header: must be valid UTF-8"
            );

            let policies: Vec<Pubkey> = (0..=MAX_FORWARDING_POLICIES)
                .map(|_| Pubkey::new_unique())
                .collect();
            let reply = call(
                address,
                "POST",
                API_TRANSACTIONS_PATH,
                &[
                    OCTET_STREAM,
                    (FORWARDING_POLICIES_HEADER, &policy_header(&policies)),
                ],
                &transaction,
            );
            assert_eq!(reply.status, 400);
            assert_eq!(
                reply.text(),
                "invalid parameters: 17 forwarding policies; the most is 16"
            );
            assert!(sender.pop().is_none());

            let sixteen = &policies[..MAX_FORWARDING_POLICIES];
            let reply = call(
                address,
                "POST",
                API_TRANSACTIONS_PATH,
                &[
                    OCTET_STREAM,
                    (FORWARDING_POLICIES_HEADER, &policy_header(sixteen)),
                ],
                &transaction,
            );
            assert_eq!(reply.status, 200);
            assert_eq!(sender.pop().unwrap().policies, sixteen);
        });
    }

    #[test]
    fn api_answers_busy_when_the_link_is_full() {
        let setup = Setup {
            slot_count: 1,
            ..Setup::default()
        };
        with_ingress(setup, |address, sender| {
            let post = |transaction: &VersionedTransaction| {
                call(
                    address,
                    "POST",
                    API_TRANSACTIONS_PATH,
                    &[OCTET_STREAM],
                    &wire(transaction),
                )
            };
            assert_eq!(post(&any_transaction()).status, 200);
            let busy = post(&any_transaction());
            assert_eq!((busy.status, busy.text()), (503, BUSY_MESSAGE));
            assert!(sender.pop().is_some());
            assert_eq!(post(&any_transaction()).status, 200);
        });
    }

    // ---- pure helpers ----

    #[test]
    fn message_keeps_what_fits_and_cuts_on_a_character_boundary() {
        let exact = "a".repeat(MESSAGE_BYTES);
        assert_eq!(Message::new(format_args!("{exact}")).as_str(), exact);

        let longer = format!("{exact}b");
        assert_eq!(Message::new(format_args!("{longer}")).as_str(), exact);

        // A two-byte character straddling the end is dropped whole.
        let straddling = format!("{}é", "a".repeat(MESSAGE_BYTES - 1));
        let message = Message::new(format_args!("{straddling}"));
        assert_eq!(message.as_str(), &straddling[..MESSAGE_BYTES - 1]);
    }

    #[test]
    fn header_text_accepts_only_visible_ascii_and_tabs() {
        assert_eq!(header_text(b"a b\t~"), Some("a b\t~"));
        assert_eq!(header_text(b""), Some(""));
        assert_eq!(header_text(b"\x7f"), None);
        assert_eq!(header_text(b"\x1f"), None);
        assert_eq!(header_text("é".as_bytes()), None);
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

    #[test]
    fn refusal_kinds_map_to_jets_codes_and_statuses() {
        assert_eq!(RefusalKind::SerializationFailed.code(), INTERNAL_ERROR);
        assert_eq!(
            RefusalKind::SerializationFailed.result(),
            RequestResult::ServerError
        );
        assert_eq!(RefusalKind::Busy.code(), SERVER_BUSY);
        assert_eq!(RefusalKind::Busy.json_rpc_status(), 503);
        assert_eq!(RefusalKind::Busy.api_status(), 503);
        assert_eq!(RefusalKind::Busy.handler_error_name(), None);
        assert_eq!(RefusalKind::InvalidParams.handler_error_name(), None);
        for kind in [
            RefusalKind::InvalidParams,
            RefusalKind::InvalidTransaction,
            RefusalKind::PreflightNotSupported,
        ] {
            assert_eq!(kind.code(), INVALID_PARAMS);
            assert_eq!(kind.json_rpc_status(), 200);
            assert_eq!(kind.api_status(), 400);
            assert_eq!(kind.result(), RequestResult::ClientError);
        }
    }

    #[test]
    fn serialize_transaction_matches_wincode() {
        let transaction = any_transaction();
        let mut buffer = [0u8; PACKET_DATA_SIZE];
        let len = serialize_transaction(&transaction, &mut buffer).unwrap();
        assert_eq!(&buffer[..len], wire(&transaction));
    }

    #[test]
    fn base58_signature_matches_display() {
        let signature = any_transaction().signatures[0];
        assert_eq!(
            Base58Signature::new(&signature).as_str(),
            signature.to_string()
        );
        let zero = Signature::from([0u8; 64]);
        assert_eq!(Base58Signature::new(&zero).as_str(), zero.to_string());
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

    #[test]
    fn logged_request_id_is_the_uuid_or_unknown() {
        let request_id = Uuid::new_v4();
        assert_eq!(
            LoggedRequestId(Some(request_id)).to_string(),
            request_id.to_string()
        );
        assert_eq!(LoggedRequestId(None).to_string(), "unknown");
    }

    #[test]
    #[should_panic(expected = "request slots are 1024 bytes")]
    fn request_slots_smaller_than_a_request_panic() {
        let link = SlotLinkLayout {
            slot_count: 1,
            slot_size: 1024,
        };
        let mut footprint = Footprint::default();
        link.add_to::<TxMeta>(&mut footprint);
        let len = footprint.total();
        let slab = vec![0u8; len + REGION_ALIGN].leak();
        let offset = slab.as_ptr().align_offset(REGION_ALIGN);
        let mut carver = Carver::new(&mut slab[offset..offset + len]);
        let (requests, _consumer) = slot_link::format::<TxMeta>(&mut carver, &link).unwrap();
        let mut response = vec![0u8; RESPONSE_BYTES];
        let _ = IngressHandler::new(
            IngressDeps {
                requests,
                tip_accounts: None,
                min_tip_lamports: Arc::new(MinTipLamports::new(0)),
                fail_on_preflight: true,
                log_invalid_txn: false,
            },
            &mut response,
        );
    }

    #[test]
    #[should_panic(expected = "response scratch is 10 bytes")]
    fn a_short_response_scratch_panics() {
        let link = SlotLinkLayout {
            slot_count: 1,
            slot_size: REQUEST_SLOT_SIZE,
        };
        let mut footprint = Footprint::default();
        link.add_to::<TxMeta>(&mut footprint);
        let len = footprint.total();
        let slab = vec![0u8; len + REGION_ALIGN].leak();
        let offset = slab.as_ptr().align_offset(REGION_ALIGN);
        let mut carver = Carver::new(&mut slab[offset..offset + len]);
        let (requests, _consumer) = slot_link::format::<TxMeta>(&mut carver, &link).unwrap();
        let mut response = [0u8; 10];
        let _ = IngressHandler::new(
            IngressDeps {
                requests,
                tip_accounts: None,
                min_tip_lamports: Arc::new(MinTipLamports::new(0)),
                fail_on_preflight: true,
                log_invalid_txn: false,
            },
            &mut response,
        );
    }
}
