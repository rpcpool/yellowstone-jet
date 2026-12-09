//! The admin thread: a [`jet_http`] server answering jet's admin API, so the `jet admin`
//! CLI works against jet2 unchanged.
//!
//! ```ignore
//! let memory = ServerMemory::format(region, &admin::SERVER_PARAMS)?;
//! let handler = AdminHandler::new(
//!     AdminDeps {
//!         identities,            // LinkProducer<IdentityChange>, to the sender thread
//!         initial_identity: identity.pubkey(),
//!         allowed_identity: config.identity.expected,
//!         cluster_tpu_info,
//!         min_tip_lamports,
//!         activity,
//!     },
//!     response,                  // admin::RESPONSE_BYTES, placed by the plan
//! );
//! let server = Server::new(listener, admin::server_config(), memory, handler)?;
//! server.run()?;
//! ```
//!
//! # What it answers
//!
//! It answers as jet's admin server (jsonrpsee behind jet's `/health` and `/metrics`
//! middleware) does:
//!
//! | Request | Answer |
//! |---|---|
//! | any method, exactly `/health` | `200 ok`, or `503` with the reason (jet's `HealthService`) |
//! | any method, exactly `/metrics` | `200`, jet's registry in Prometheus text format |
//! | not `POST` | `405`, jsonrpsee's text |
//! | `POST` without a JSON content type | `415`, jsonrpsee's text |
//! | `POST`, a body not starting with `{` or `[` | `400`, a JSON-RPC parse error |
//! | `POST`, a request object | JSON-RPC: `getLatestSlot`, `getIdentity`, `setIdentity`, `setIdentityFromBytes`, `resetIdentity`, `getMinTipLamports`, `setMinTipLamports` |
//! | `POST`, a notification (no valid id) | `200`, body `null`; the method is not run |
//!
//! A path with a query (`/health?x`) is not `/health`: it is a JSON-RPC request, as in jet.
//!
//! # Contract
//!
//! - **An identity change is a seed written into a slot of the identity link,** straight
//!   from the keypair; the sender reads it in place and releases the slot wiped. When
//!   every slot is taken (the sender has not taken the earlier changes yet) the call is
//!   refused with
//!   [`SERVER_BUSY`] and HTTP 503, and the identity stays what
//!   it was. Otherwise `getIdentity` and `/health` see the new identity at once, before
//!   the sender applies it.
//! - **Parameters are read as jsonrpsee reads them:** by position (extra trailing values
//!   ignored) or by name (`keypair_file` or `keypairFile`, ...). A parameter that does not
//!   parse is answered [`INVALID_PARAMS`] `Invalid params`, with the parser's error as
//!   `data`.
//! - **Batches are refused** with jsonrpsee's "batches disabled" error (`-32005`); jet
//!   answers them.
//! - **Every request is wiped from the server's receive buffer once answered**
//!   ([`ResponseWriter::wipe_request`]): `setIdentityFromBytes` carries the keypair as
//!   text, and so can a notification, a malformed body or one with the wrong content type,
//!   none of which reach the method. Admin traffic is rare, so zeroing a few hundred bytes
//!   per request costs nothing that matters. Copies outside that buffer are the code's
//!   own to wipe (see [`IdentityChange`]).
//! - **Error messages longer than 1024 bytes are cut** (a long keypair path, say).
//! - **`/metrics` must fit [`SERVER_PARAMS`]'s send buffer** (2 MiB); a bigger page is answered
//!   `500` by [`jet_http`].
//! - **Allocation:** the handler allocates only inside the jet code it calls (reading a
//!   keypair, generating one, the Prometheus text, an unhealthy status) and for a string
//!   parameter with a JSON escape in it.

use {
    crate::{
        jsonrpc::{
            self, INVALID_PARAMS, INVALID_REQUEST, JsonBuf, METHOD_NOT_FOUND, PARSE_ERROR,
            SERVER_BUSY,
        },
        link::slot_link::LinkProducer,
        messages::{IDENTITY_SEED_BYTES, IdentityChange},
    },
    jet_http::{Config, Handler, Request, ResponseWriter, Sent, ServerParams},
    serde::{
        Deserialize, Deserializer,
        de::{IgnoredAny, SeqAccess, Visitor},
    },
    serde_json::value::RawValue,
    solana_pubkey::Pubkey,
    std::{borrow::Cow, fmt, sync::Arc, time::Instant},
    tracing::info,
    yellowstone_jet::{
        cluster_tpu_info::ClusterTpuInfoProvider, rpc::admin::TpuActivityTracker,
        tip::MinTipLamports,
    },
    yellowstone_jet_tpu_client::identity::HardenedKeypair,
    zeroize::Zeroize,
};

/// Bytes of the JSON-RPC response buffer the plan places for [`AdminHandler::new`].
pub const RESPONSE_BYTES: usize = 4096;

/// The admin server's params (jet-http's [`ServerParams`]): few connections (a scraper and
/// the CLI), buffers big enough for `/metrics`: 4 MiB each, half to receive and half (2 MiB)
/// to send.
pub const SERVER_PARAMS: ServerParams = ServerParams {
    max_connections: 16,
    connection_scratch_bytes: 4 << 20,
};

/// The admin path, answered by jet's `HealthService`.
const HEALTH_PATH: &str = "/health";

/// The Prometheus path.
const METRICS_PATH: &str = "/metrics";

/// What jsonrpsee answers a request that is not a `POST` (`response::method_not_allowed`).
const METHOD_NOT_ALLOWED: &str = "Used HTTP Method is not allowed. POST is required\n";

/// What jsonrpsee answers a `POST` without a JSON content type
/// (`response::unsupported_content_type`).
const UNSUPPORTED_CONTENT_TYPE: &str =
    "Supplied content type is not allowed. Content-Type: application/json is required\n";

/// The content type of jsonrpsee's text answers.
const TEXT_CONTENT_TYPE: &str = "text/plain";

/// The content types jsonrpsee takes as JSON (`transport::http::is_json`), matched without
/// regard to case.
const JSON_CONTENT_TYPES: [&str; 6] = [
    "application/json",
    "application/json; charset=utf-8",
    "application/json;charset=utf-8",
    "application/json-rpc",
    "application/json-rpc;charset=utf-8",
    "application/json-rpc; charset=utf-8",
];

/// How many leading bytes jsonrpsee looks at for the first non-whitespace one (`read_body`).
const BODY_SNIFF_BYTES: usize = 128;

/// jsonrpsee's code for a batch when batches are disabled.
const BATCHES_NOT_SUPPORTED: i64 = -32005;

/// jsonrpsee's message for [`BATCHES_NOT_SUPPORTED`].
const BATCHES_NOT_SUPPORTED_MESSAGE: &str = "Batched requests are not supported by this server";

/// jsonrpsee's message for [`PARSE_ERROR`].
const PARSE_ERROR_MESSAGE: &str = "Parse error";

/// jsonrpsee's message for [`INVALID_REQUEST`].
const INVALID_REQUEST_MESSAGE: &str = "Invalid request";

/// jsonrpsee's message for [`INVALID_PARAMS`] when a parameter does not parse.
const INVALID_PARAMS_MESSAGE: &str = "Invalid params";

/// jsonrpsee's `data` when a positional parameter is missing.
const NO_MORE_PARAMS: &str = "No more params";

/// The message of a [`SERVER_BUSY`] answer.
const BUSY_MESSAGE: &str = "server busy, retry";

/// Bytes of a [`StackText`]: the longest error message or health reason kept.
const MESSAGE_BYTES: usize = 1024;

/// Bytes of a Solana keypair: the secret seed, then the public key.
const KEYPAIR_BYTES: usize = 64;

/// The longest base58 text of a 32-byte public key.
const PUBKEY_BASE58_BYTES: usize = 44;

/// The admin server's request limits: 8 KiB heads, 64 KiB bodies (a keypair as JSON is
/// under 300 bytes, a keypair path under 4 KiB). Both fit [`SERVER_PARAMS`]'s receive buffer.
///
/// # Returns
///
/// The [`Config`] to hand [`jet_http::Server::new`] with [`SERVER_PARAMS`].
pub fn server_config() -> Config {
    Config {
        max_head_bytes: 8 * 1024,
        max_body_bytes: 64 * 1024,
        ..Config::default()
    }
}

/// What the admin thread needs from the rest of jet2.
pub struct AdminDeps<'a> {
    /// Where identity changes go, to the sender thread.
    pub identities: LinkProducer<'a, IdentityChange>,
    /// The identity the sender starts with: what `getIdentity` answers until a change.
    pub initial_identity: Pubkey,
    /// The only identity `setIdentity`/`setIdentityFromBytes` accept, and the one `/health`
    /// expects; `None` accepts any.
    pub allowed_identity: Option<Pubkey>,
    /// Answers `getLatestSlot`.
    pub cluster_tpu_info: Arc<dyn ClusterTpuInfoProvider>,
    /// The minimum tip, shared with the ingress thread's `/api/v1/send-via-tip`.
    pub min_tip_lamports: Arc<MinTipLamports>,
    /// The sender's successes and failures, for `/health`'s stall check.
    pub activity: Arc<TpuActivityTracker>,
}

/// The admin thread's [`Handler`]: jet's admin JSON-RPC, `/health` and `/metrics`.
///
/// # Examples
///
/// ```ignore
/// let handler = AdminHandler::new(deps, response);
/// let server = Server::new(listener, admin::server_config(), memory, handler)?;
/// server.run()?;
/// ```
pub struct AdminHandler<'a> {
    /// The admin state the JSON-RPC methods read and change.
    admin: Admin<'a>,
    /// Where JSON-RPC responses are written, [`RESPONSE_BYTES`] long.
    response: &'a mut [u8],
}

impl<'a> AdminHandler<'a> {
    /// Builds the handler from its dependencies and its response buffer.
    ///
    /// # Arguments
    ///
    /// * `deps` - The link to the sender, the identities and the shared state.
    /// * `response` - At least [`RESPONSE_BYTES`] bytes, placed by the plan; a JSON-RPC
    ///   response longer than that is answered `500 response too large`.
    ///
    /// # Returns
    ///
    /// The handler, to hand [`jet_http::Server::new`].
    ///
    /// # Panics
    ///
    /// Panics if `response` is shorter than [`RESPONSE_BYTES`].
    pub fn new(deps: AdminDeps<'a>, response: &'a mut [u8]) -> Self {
        assert!(
            response.len() >= RESPONSE_BYTES,
            "admin response buffer is {} bytes; it needs {RESPONSE_BYTES}",
            response.len()
        );
        Self {
            admin: Admin {
                identities: deps.identities,
                current_identity: deps.initial_identity,
                allowed_identity: deps.allowed_identity,
                cluster_tpu_info: deps.cluster_tpu_info,
                min_tip_lamports: deps.min_tip_lamports,
                activity: deps.activity,
            },
            response,
        }
    }

    /// Answers `/health` as jet's `HealthService::health_check` does: no content type, as
    /// jet sends none.
    ///
    /// # Arguments
    ///
    /// * `response` - The handler's writer.
    ///
    /// # Returns
    ///
    /// The [`Sent`] to return from the handler.
    fn health<'r>(&self, response: ResponseWriter<'r>) -> Sent<'r> {
        let health = evaluate_health(
            self.admin.current_identity,
            self.admin.allowed_identity,
            &self.admin.activity,
            Instant::now(),
            yellowstone_jet::metrics::jet::get_health_status,
        );
        // jet sets the stall gauge only once the identity check passed.
        match health {
            Health::IdentityMismatch => response.send(503, b"identity mismatch"),
            Health::Stalled => {
                yellowstone_jet::metrics::jet::set_stalled_tpu_activity(true);
                response.send(503, b"tpu sender has stalled")
            }
            Health::Ok => {
                yellowstone_jet::metrics::jet::set_stalled_tpu_activity(false);
                response.send(200, b"ok")
            }
            Health::Unhealthy(error) => {
                yellowstone_jet::metrics::jet::set_stalled_tpu_activity(false);
                let reason = StackText::format(format_args!("{error}"));
                response.send(503, reason.as_str().as_bytes())
            }
        }
    }

    /// Answers a `POST` with a JSON content type, as jsonrpsee's `call_with_service` does.
    ///
    /// # Arguments
    ///
    /// * `body` - The HTTP body.
    /// * `response` - The handler's writer.
    ///
    /// # Returns
    ///
    /// The [`Sent`] to return from the handler.
    fn json_rpc<'r>(&mut self, body: &[u8], response: ResponseWriter<'r>) -> Sent<'r> {
        let mut json = JsonBuf::new(self.response);
        // jsonrpsee's `read_body` decides on the first non-whitespace byte among the first
        // `BODY_SNIFF_BYTES`: `{` is one request, `[` a batch, anything else (an empty body
        // too) is malformed and answered 400.
        let first_byte = body
            .iter()
            .take(BODY_SNIFF_BYTES)
            .find(|byte| !byte.is_ascii_whitespace());
        let status = match first_byte {
            Some(b'{') => self.admin.answer(body, &mut json),
            Some(b'[') => {
                jsonrpc::write_error(
                    &mut json,
                    None,
                    BATCHES_NOT_SUPPORTED,
                    BATCHES_NOT_SUPPORTED_MESSAGE,
                );
                200
            }
            _ => {
                jsonrpc::write_error(&mut json, None, PARSE_ERROR, PARSE_ERROR_MESSAGE);
                400
            }
        };
        jsonrpc::send(response, status, &json)
    }
}

impl Handler for AdminHandler<'_> {
    fn handle<'r>(&mut self, request: &Request<'_>, response: ResponseWriter<'r>) -> Sent<'r> {
        // Any request may carry a keypair, whether or not it reaches `setIdentityFromBytes`.
        let response = response.wipe_request();
        // jet matches `/health` and `/metrics` with `Uri == &str`, on any method, in
        // middleware in front of jsonrpsee: the path exactly, and no query (an empty one
        // compares equal to none).
        let without_query = request.query().is_none_or(str::is_empty);
        match request.path() {
            HEALTH_PATH if without_query => self.health(response),
            METRICS_PATH if without_query => {
                // No content type: jet sends none.
                response.send(200, yellowstone_jet::metrics::collect_to_text().as_bytes())
            }
            _ if request.method() != "POST" => response
                .header("content-type", TEXT_CONTENT_TYPE)
                .send(405, METHOD_NOT_ALLOWED.as_bytes()),
            _ if !is_json(request.header("content-type")) => response
                .header("content-type", TEXT_CONTENT_TYPE)
                .send(415, UNSUPPORTED_CONTENT_TYPE.as_bytes()),
            _ => self.json_rpc(request.body(), response),
        }
    }
}

/// Whether a content type is one jsonrpsee takes as JSON.
///
/// # Arguments
///
/// * `content_type` - The request's `content-type` value, if any.
///
/// # Returns
///
/// `true` if it is one of [`JSON_CONTENT_TYPES`], ignoring case.
fn is_json(content_type: Option<&[u8]>) -> bool {
    content_type.is_some_and(|value| {
        JSON_CONTENT_TYPES
            .iter()
            .any(|json| value.eq_ignore_ascii_case(json.as_bytes()))
    })
}

/// The admin state: what jet's `RpcServerImpl` holds, with the identity updater replaced
/// by a link to the sender and the identity last published on it.
struct Admin<'a> {
    /// Where identity changes go.
    identities: LinkProducer<'a, IdentityChange>,
    /// The identity last published on `identities` (or the initial one).
    current_identity: Pubkey,
    /// See [`AdminDeps::allowed_identity`].
    allowed_identity: Option<Pubkey>,
    /// Answers `getLatestSlot`.
    cluster_tpu_info: Arc<dyn ClusterTpuInfoProvider>,
    /// See [`AdminDeps::min_tip_lamports`].
    min_tip_lamports: Arc<MinTipLamports>,
    /// See [`AdminDeps::activity`].
    activity: Arc<TpuActivityTracker>,
}

impl Admin<'_> {
    /// Answers one JSON object, as jsonrpsee's `handle_rpc_call` does for a single request.
    ///
    /// # Arguments
    ///
    /// * `body` - The HTTP body, starting with `{` after whitespace.
    /// * `json` - The empty response buffer.
    ///
    /// # Returns
    ///
    /// The HTTP status: 503 for [`SERVER_BUSY`], 200 otherwise.
    fn answer(&mut self, body: &[u8], json: &mut JsonBuf<'_>) -> u16 {
        match Incoming::parse(body) {
            Incoming::Call(call) => match self.call(&call.method.0, Params::new(call.params)) {
                Ok(reply) => {
                    write_reply(json, call.id, reply);
                    200
                }
                Err(error) => {
                    error.write(json, call.id);
                    // A busy server is the only error that is not answered 200, as jsonrpsee
                    // answers every JSON-RPC error.
                    if error.code == SERVER_BUSY { 503 } else { 200 }
                }
            },
            // jsonrpsee does not run a notification, and acknowledges it with the body `null`
            // (an empty `MethodResponse::notification`, answered as JSON `null`).
            Incoming::Notification => {
                json.push(b"null");
                200
            }
            Incoming::InvalidRequest(id) => {
                jsonrpc::write_error(json, Some(id), INVALID_REQUEST, INVALID_REQUEST_MESSAGE);
                200
            }
            Incoming::ParseError => {
                jsonrpc::write_error(json, None, PARSE_ERROR, PARSE_ERROR_MESSAGE);
                200
            }
        }
    }

    /// Runs one JSON-RPC method.
    ///
    /// # Arguments
    ///
    /// * `method` - The method name.
    /// * `params` - Its parameters; methods without parameters ignore them, as jsonrpsee's
    ///   generated code does.
    ///
    /// # Returns
    ///
    /// The result to answer with.
    ///
    /// # Errors
    ///
    /// [`METHOD_NOT_FOUND`] for an unknown method, [`INVALID_PARAMS`] for parameters the
    /// method refuses, [`SERVER_BUSY`] when every identity slot is taken.
    fn call(&mut self, method: &str, params: Params<'_>) -> Result<Reply, RpcError> {
        match method {
            "getLatestSlot" => Ok(Reply::Number(self.cluster_tpu_info.latest_seen_slot())),
            "getIdentity" => Ok(Reply::Pubkey(self.current_identity)),
            "setIdentity" => self.set_identity(params),
            "setIdentityFromBytes" => self.set_identity_from_bytes(params),
            "resetIdentity" => self.reset_identity(),
            "getMinTipLamports" => Ok(Reply::Number(self.min_tip_lamports.get())),
            "setMinTipLamports" => self.set_min_tip_lamports(params),
            _ => Err(RpcError::new(
                METHOD_NOT_FOUND,
                format_args!("Method not found"),
            )),
        }
    }

    /// `setIdentity(keypair_file, require_tower)`: reads a keypair file, as jet does.
    ///
    /// # Arguments
    ///
    /// * `params` - `[keypair_file, require_tower]`, or the same by name.
    ///
    /// # Returns
    ///
    /// [`Reply::Null`].
    ///
    /// # Errors
    ///
    /// [`INVALID_PARAMS`] for bad parameters, `require_tower`, an unreadable file or a
    /// refused identity; [`SERVER_BUSY`] when every identity slot is taken.
    fn set_identity(&mut self, params: Params<'_>) -> Result<Reply, RpcError> {
        let (keypair_file, require_tower) = if params.is_object() {
            let named: SetIdentityNamed<'_> = params.parse()?;
            (named.keypair_file, named.require_tower)
        } else {
            let mut sequence = params.sequence();
            (sequence.next::<Text<'_>>()?, sequence.next::<bool>()?)
        };
        if require_tower {
            return Err(RpcError::new(
                INVALID_PARAMS,
                format_args!("set_identity with require_tower is not supported"),
            ));
        }
        let keypair_file = &*keypair_file.0;
        let keypair = HardenedKeypair::read_from_file(keypair_file).map_err(|error| {
            RpcError::new(
                INVALID_PARAMS,
                format_args!("Failed to read identity keypair from {keypair_file}: {error}"),
            )
        })?;
        self.set_keypair(&keypair)
    }

    /// `setIdentityFromBytes(identity_keypair, require_tower)`: a keypair as 64 bytes.
    ///
    /// # Arguments
    ///
    /// * `params` - `[[byte, ...], require_tower]`, or the same by name.
    ///
    /// # Returns
    ///
    /// [`Reply::Null`].
    ///
    /// # Errors
    ///
    /// [`INVALID_PARAMS`] for bad parameters, `require_tower`, a keypair of the wrong
    /// length or whose halves do not match, or a refused identity; [`SERVER_BUSY`] when
    /// every identity slot is taken.
    fn set_identity_from_bytes(&mut self, params: Params<'_>) -> Result<Reply, RpcError> {
        let (keypair_bytes, require_tower) = if params.is_object() {
            let named: SetIdentityFromBytesNamed = params.parse()?;
            (named.identity_keypair, named.require_tower)
        } else {
            let mut sequence = params.sequence();
            (sequence.next::<KeypairBytes>()?, sequence.next::<bool>()?)
        };
        if require_tower {
            return Err(RpcError::new(
                INVALID_PARAMS,
                format_args!("set_identity_from_bytes with require_tower is not supported"),
            ));
        }
        let keypair = HardenedKeypair::try_from(keypair_bytes.as_slice()).map_err(|error| {
            RpcError::new(
                INVALID_PARAMS,
                format_args!("Failed to read identity keypair from provided byte array: {error}"),
            )
        })?;
        // Wipes the bytes now rather than at the end of the call.
        drop(keypair_bytes);
        self.set_keypair(&keypair)
    }

    /// `resetIdentity()`: a new random identity. Like jet, it skips the allowed-identity
    /// check and logs nothing.
    ///
    /// # Returns
    ///
    /// [`Reply::Null`].
    ///
    /// # Errors
    ///
    /// [`SERVER_BUSY`] when every identity slot is taken.
    fn reset_identity(&mut self) -> Result<Reply, RpcError> {
        self.push_identity(&HardenedKeypair::new())?;
        Ok(Reply::Null)
    }

    /// `setMinTipLamports(lamports)`.
    ///
    /// # Arguments
    ///
    /// * `params` - `[lamports]`, or `{"lamports": ...}`.
    ///
    /// # Returns
    ///
    /// [`Reply::Null`].
    ///
    /// # Errors
    ///
    /// [`INVALID_PARAMS`] if `lamports` is missing or not a `u64`.
    fn set_min_tip_lamports(&self, params: Params<'_>) -> Result<Reply, RpcError> {
        let lamports = if params.is_object() {
            params.parse::<SetMinTipLamportsNamed>()?.lamports
        } else {
            params.sequence().next::<u64>()?
        };
        let previous = self.min_tip_lamports.set(lamports);
        info!(previous, lamports, "update min tip lamports");
        Ok(Reply::Null)
    }

    /// Applies a keypair the caller chose, as jet's `set_keypair`: refused unless it is the
    /// allowed identity.
    ///
    /// # Arguments
    ///
    /// * `keypair` - The new identity.
    ///
    /// # Returns
    ///
    /// [`Reply::Null`].
    ///
    /// # Errors
    ///
    /// [`INVALID_PARAMS`] (`invalid identity`) for an identity other than the allowed one;
    /// [`SERVER_BUSY`] when every identity slot is taken.
    fn set_keypair(&mut self, keypair: &HardenedKeypair) -> Result<Reply, RpcError> {
        if self
            .allowed_identity
            .is_some_and(|allowed| allowed != keypair.pubkey())
        {
            return Err(RpcError::new(
                INVALID_PARAMS,
                format_args!("invalid identity"),
            ));
        }
        self.push_identity(keypair)?;
        info!("update identity: {}", self.current_identity);
        Ok(Reply::Null)
    }

    /// Hands a keypair to the sender and, once it is on the link, makes it the current
    /// identity.
    ///
    /// # Arguments
    ///
    /// * `keypair` - The new identity.
    ///
    /// # Errors
    ///
    /// [`SERVER_BUSY`] when every identity slot is taken; the current identity is
    /// unchanged.
    fn push_identity(&mut self, keypair: &HardenedKeypair) -> Result<(), RpcError> {
        let Some(mut slot) = self.identities.claim() else {
            return Err(RpcError::new(SERVER_BUSY, format_args!("{BUSY_MESSAGE}")));
        };
        // Straight from the keypair into the slot: no copy of the seed is left on this
        // thread. The sender releases the slot wiped.
        slot.buf_mut()[..IDENTITY_SEED_BYTES].copy_from_slice(keypair.private_bytes());
        let pubkey = keypair.pubkey();
        slot.publish(IDENTITY_SEED_BYTES, IdentityChange { pubkey });
        self.current_identity = pubkey;
        Ok(())
    }
}

/// A request body that starts with `{`, classified as jsonrpsee's `handle_rpc_call` does.
enum Incoming<'r> {
    /// A request with a valid id: run the method and answer.
    Call(Call<'r>),
    /// A request without a valid id: not run, acknowledged with `null`.
    Notification,
    /// Not a request, but with a valid `id`: [`INVALID_REQUEST`], echoing it.
    InvalidRequest(&'r RawValue),
    /// Anything else: [`PARSE_ERROR`] with a `null` id.
    ParseError,
}

impl<'r> Incoming<'r> {
    /// Classifies a body.
    ///
    /// jsonrpsee tries, in order: a request (`Request`: `jsonrpc` is `"2.0"`, a `method`
    /// string, an `id` that is `null`, a `u64` or a string), a notification
    /// (`Notification`: the same without the id, which is then an ignored field), then an
    /// object with a valid `id` (`prepare_error`), and gives up with a parse error.
    ///
    /// # Arguments
    ///
    /// * `body` - The HTTP body.
    ///
    /// # Returns
    ///
    /// What the body is, borrowing from it.
    fn parse(body: &'r [u8]) -> Self {
        if let Ok(call) = serde_json::from_slice::<Call<'r>>(body)
            && call.jsonrpc.is_version_2()
            && is_valid_id(call.id)
        {
            return Self::Call(call);
        }
        if serde_json::from_slice::<NotificationObject<'r>>(body)
            .is_ok_and(|notification| notification.jsonrpc.is_version_2())
        {
            return Self::Notification;
        }
        match serde_json::from_slice::<IdOnly<'r>>(body) {
            Ok(IdOnly { id }) if is_valid_id(id) => Self::InvalidRequest(id),
            _ => Self::ParseError,
        }
    }
}

/// Whether a raw JSON value is a jsonrpsee `Id`: `null`, a `u64` or a string.
///
/// # Arguments
///
/// * `id` - The raw value.
///
/// # Returns
///
/// `true` for a valid id.
fn is_valid_id(id: &RawValue) -> bool {
    let text = id.get();
    // A raw value is valid JSON, so a leading quote means a string.
    text == "null" || text.starts_with('"') || serde_json::from_str::<u64>(text).is_ok()
}

/// A JSON-RPC request, with the fields of jsonrpsee's `Request`.
#[derive(Deserialize)]
struct Call<'r> {
    /// The protocol version; jsonrpsee requires `"2.0"`.
    #[serde(borrow)]
    jsonrpc: Text<'r>,
    /// The id to echo; jsonrpsee requires `null`, a `u64` or a string.
    #[serde(borrow)]
    id: &'r RawValue,
    /// The method name.
    #[serde(borrow)]
    method: Text<'r>,
    /// The parameters, `None` when absent or `null`.
    #[serde(borrow, default)]
    params: Option<&'r RawValue>,
}

/// A JSON-RPC notification, with the fields of jsonrpsee's `Notification`.
#[derive(Deserialize)]
struct NotificationObject<'r> {
    /// The protocol version; jsonrpsee requires `"2.0"`.
    #[serde(borrow)]
    jsonrpc: Text<'r>,
    /// The method name, never run; read so a missing or non-string one is refused.
    #[serde(borrow, rename = "method")]
    _method: Text<'r>,
    /// The parameters, never read; a known field, so a duplicate is refused as jsonrpsee
    /// refuses it.
    #[serde(rename = "params", default)]
    _params: Option<IgnoredAny>,
}

/// An object's `id`, for jsonrpsee's `prepare_error`.
#[derive(Deserialize)]
struct IdOnly<'r> {
    /// The id, as raw JSON.
    #[serde(borrow)]
    id: &'r RawValue,
}

/// A JSON string, borrowed from the body unless it has an escape.
#[derive(Deserialize)]
struct Text<'r>(#[serde(borrow)] Cow<'r, str>);

impl Text<'_> {
    /// Whether this is the JSON-RPC version jsonrpsee takes.
    ///
    /// # Returns
    ///
    /// `true` for `"2.0"`.
    fn is_version_2(&self) -> bool {
        self.0 == "2.0"
    }
}

/// A method's parameters, read as jsonrpsee's generated server code reads them
/// (`jsonrpsee_types::Params`): an object by name, anything else as a sequence.
#[derive(Clone, Copy)]
struct Params<'p>(Option<&'p str>);

impl<'p> Params<'p> {
    /// Wraps a request's parameters.
    ///
    /// # Arguments
    ///
    /// * `raw` - The `params` field, `None` when absent or `null`.
    ///
    /// # Returns
    ///
    /// The parameters, trimmed.
    fn new(raw: Option<&'p RawValue>) -> Self {
        Self(raw.map(|raw| raw.get().trim()))
    }

    /// Whether the parameters are given by name.
    ///
    /// # Returns
    ///
    /// `true` for a JSON object.
    fn is_object(self) -> bool {
        self.0.is_some_and(|json| json.starts_with('{'))
    }

    /// Reads the parameters by position.
    ///
    /// # Returns
    ///
    /// A sequence; `[]` and absent parameters are empty.
    fn sequence(self) -> ParamsSequence<'p> {
        ParamsSequence(match self.0 {
            Some("[]") | None => "",
            Some(json) => json,
        })
    }

    /// Reads the parameters by name.
    ///
    /// # Returns
    ///
    /// The parameters as `T`.
    ///
    /// # Errors
    ///
    /// `Invalid params` with the parser's error as `data` if they do not parse as `T`.
    fn parse<T: Deserialize<'p>>(self) -> Result<T, RpcError> {
        serde_json::from_str(self.0.unwrap_or("null")).map_err(|error| RpcError::bad_params(&error))
    }
}

/// Positional parameters, read one at a time as jsonrpsee's `ParamsSequence` reads them:
/// values past the last one read are ignored.
///
/// # Examples
///
/// ```ignore
/// let mut sequence = params.sequence();
/// let (keypair_file, require_tower) = (sequence.next::<Text<'_>>()?, sequence.next::<bool>()?);
/// ```
struct ParamsSequence<'p>(&'p str);

impl<'p> ParamsSequence<'p> {
    /// Reads the next parameter.
    ///
    /// # Returns
    ///
    /// The parameter as `T`.
    ///
    /// # Errors
    ///
    /// `Invalid params` with `data` `No more params` when none is left, jsonrpsee's
    /// "Expected one of ..." when the parameters are not an array, or the parser's error.
    fn next<T: Deserialize<'p>>(&mut self) -> Result<T, RpcError> {
        let mut json = self.0;
        match json.as_bytes().first() {
            None | Some(b']') => {
                self.0 = "";
                return Err(RpcError::bad_params(&NO_MORE_PARAMS));
            }
            // `[` before the first value, `,` before every other one.
            Some(b'[' | b',') => json = &json[1..],
            Some(_) => {
                return Err(RpcError::bad_params(&format_args!(
                    "Invalid params. Expected one of '[', ']' or ',' but found {json:?}"
                )));
            }
        }
        let mut values = serde_json::Deserializer::from_str(json).into_iter::<T>();
        match values.next() {
            None => {
                self.0 = "";
                Err(RpcError::bad_params(&NO_MORE_PARAMS))
            }
            Some(Ok(value)) => {
                self.0 = json[values.byte_offset()..].trim_start();
                Ok(value)
            }
            Some(Err(error)) => {
                self.0 = "";
                Err(RpcError::bad_params(&error))
            }
        }
    }
}

/// `setIdentity`'s parameters by name; jsonrpsee takes the snake and camel case names.
#[derive(Deserialize)]
struct SetIdentityNamed<'p> {
    /// The keypair file.
    #[serde(borrow, alias = "keypairFile")]
    keypair_file: Text<'p>,
    /// Refused when `true`.
    #[serde(alias = "requireTower")]
    require_tower: bool,
}

/// `setIdentityFromBytes`'s parameters by name.
#[derive(Deserialize)]
struct SetIdentityFromBytesNamed {
    /// The keypair's bytes.
    #[serde(alias = "identityKeypair")]
    identity_keypair: KeypairBytes,
    /// Refused when `true`.
    #[serde(alias = "requireTower")]
    require_tower: bool,
}

/// `setMinTipLamports`'s parameters by name.
#[derive(Deserialize)]
struct SetMinTipLamportsNamed {
    /// The new minimum tip.
    lamports: u64,
}

/// A JSON-RPC result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Reply {
    /// `null`, what jsonrpsee answers for `()`.
    Null,
    /// A number.
    Number(u64),
    /// A public key, as a base58 string.
    Pubkey(Pubkey),
}

/// Writes a [`Reply`] as a JSON-RPC result.
///
/// # Arguments
///
/// * `json` - An empty response buffer.
/// * `id` - The request's id.
/// * `reply` - The result.
fn write_reply(json: &mut JsonBuf<'_>, id: &RawValue, reply: Reply) {
    match reply {
        Reply::Null => jsonrpc::write_result_raw(json, Some(id), "null"),
        Reply::Number(value) => {
            jsonrpc::write_result_raw(
                json,
                Some(id),
                StackText::format(format_args!("{value}")).as_str(),
            );
        }
        Reply::Pubkey(pubkey) => {
            let mut text = [0u8; PUBKEY_BASE58_BYTES];
            let text_len = bs58::encode(pubkey.as_ref())
                .onto(&mut text[..])
                .expect("32 bytes are at most 44 base58 characters");
            let text = std::str::from_utf8(&text[..text_len]).expect("base58 is ASCII");
            jsonrpc::write_result_str(json, Some(id), text);
        }
    }
}

/// A JSON-RPC error: its code, message and, for parameters that do not parse, `data`.
struct RpcError {
    /// The JSON-RPC error code.
    code: i64,
    /// The message, cut at [`MESSAGE_BYTES`].
    message: StackText,
    /// jsonrpsee's `data`: the parser's error, for parameters that do not parse.
    data: Option<StackText>,
}

impl RpcError {
    /// Builds an error without `data`, as jet's `invalid_params(message)` does.
    ///
    /// # Arguments
    ///
    /// * `code` - The JSON-RPC error code.
    /// * `message` - The message, formatted on the stack.
    ///
    /// # Returns
    ///
    /// The error.
    fn new(code: i64, message: fmt::Arguments<'_>) -> Self {
        Self {
            code,
            message: StackText::format(message),
            data: None,
        }
    }

    /// Builds jsonrpsee's error for parameters that do not parse: [`INVALID_PARAMS`],
    /// `Invalid params`, the reason as `data`.
    ///
    /// # Arguments
    ///
    /// * `reason` - Why they do not parse.
    ///
    /// # Returns
    ///
    /// The error.
    fn bad_params(reason: &dyn fmt::Display) -> Self {
        Self {
            code: INVALID_PARAMS,
            message: StackText::format(format_args!("{INVALID_PARAMS_MESSAGE}")),
            data: Some(StackText::format(format_args!("{reason}"))),
        }
    }

    /// Writes the error response.
    ///
    /// # Arguments
    ///
    /// * `json` - An empty response buffer.
    /// * `id` - The request's id.
    fn write(&self, json: &mut JsonBuf<'_>, id: &RawValue) {
        let Some(data) = &self.data else {
            jsonrpc::write_error(json, Some(id), self.code, self.message.as_str());
            return;
        };
        json.push(br#"{"jsonrpc":"2.0","error":{"code":"#);
        let _ = fmt::Write::write_fmt(json, format_args!("{}", self.code));
        json.push(br#","message":"#);
        json.push_string(self.message.as_str());
        json.push(br#","data":"#);
        json.push_string(data.as_str());
        json.push(br#"},"id":"#);
        json.push(id.get().as_bytes());
        json.push(b"}");
    }
}

/// A keypair's bytes as the client sent them, without a heap copy: the first
/// `KEYPAIR_BYTES + 1` bytes and how many of them were sent. One more than a keypair is
/// enough to tell "too long" apart, so [`HardenedKeypair::try_from`] reports the length
/// error jet reports for a longer array. Wiped on drop.
struct KeypairBytes {
    /// The first bytes sent.
    bytes: [u8; KEYPAIR_BYTES + 1],
    /// How many of `bytes` were sent, at most `KEYPAIR_BYTES + 1`.
    byte_count: usize,
}

impl KeypairBytes {
    /// The bytes kept.
    ///
    /// # Returns
    ///
    /// The first `byte_count` bytes: exactly what was sent when it is 64 bytes or fewer,
    /// 65 bytes for anything longer.
    fn as_slice(&self) -> &[u8] {
        &self.bytes[..self.byte_count]
    }
}

impl Drop for KeypairBytes {
    fn drop(&mut self) {
        self.bytes.zeroize();
    }
}

impl<'de> Deserialize<'de> for KeypairBytes {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_seq(KeypairBytesVisitor)
    }
}

/// Reads a JSON array of bytes into a [`KeypairBytes`], with the errors serde gives the
/// `Vec<u8>` jet reads.
struct KeypairBytesVisitor;

impl<'de> Visitor<'de> for KeypairBytesVisitor {
    type Value = KeypairBytes;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        // What serde's `Vec` visitor expects, so the errors read as jet's.
        formatter.write_str("a sequence")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<KeypairBytes, A::Error> {
        let mut keypair = KeypairBytes {
            bytes: [0; KEYPAIR_BYTES + 1],
            byte_count: 0,
        };
        while let Some(byte) = seq.next_element::<u8>()? {
            // Past `KEYPAIR_BYTES + 1` the length is wrong either way: read the rest of the
            // array, keep nothing more.
            if let Some(kept) = keypair.bytes.get_mut(keypair.byte_count) {
                *kept = byte;
                keypair.byte_count += 1;
            }
        }
        Ok(keypair)
    }
}

/// Text formatted on the stack, cut at [`MESSAGE_BYTES`] on a character boundary.
///
/// # Examples
///
/// ```ignore
/// let message = StackText::format(format_args!("Invalid params: {error}"));
/// jsonrpc::write_error(&mut json, id, INVALID_PARAMS, message.as_str());
/// ```
struct StackText {
    /// The text written so far.
    bytes: [u8; MESSAGE_BYTES],
    /// How many of `bytes` hold text.
    text_len: usize,
    /// Something was cut: nothing more is written, so the text stays a prefix.
    cut: bool,
}

impl StackText {
    /// Formats `args`.
    ///
    /// # Arguments
    ///
    /// * `args` - What to write, from [`format_args!`].
    ///
    /// # Returns
    ///
    /// The text, its first [`MESSAGE_BYTES`] bytes at most.
    fn format(args: fmt::Arguments<'_>) -> Self {
        let mut text = Self {
            bytes: [0; MESSAGE_BYTES],
            text_len: 0,
            cut: false,
        };
        // `write_str` never fails: it cuts.
        let _ = fmt::Write::write_fmt(&mut text, args);
        text
    }

    /// The text.
    ///
    /// # Returns
    ///
    /// The text written, valid UTF-8.
    fn as_str(&self) -> &str {
        std::str::from_utf8(&self.bytes[..self.text_len]).expect("only whole characters are copied")
    }
}

impl fmt::Write for StackText {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        if self.cut {
            return Ok(());
        }
        let room = MESSAGE_BYTES - self.text_len;
        let take = if text.len() <= room {
            text.len()
        } else {
            self.cut = true;
            text.floor_char_boundary(room)
        };
        self.bytes[self.text_len..self.text_len + take].copy_from_slice(&text.as_bytes()[..take]);
        self.text_len += take;
        Ok(())
    }
}

/// What `/health` answers.
#[derive(Debug)]
enum Health {
    /// `200 ok`.
    Ok,
    /// `503 identity mismatch`: the current identity is not the allowed one.
    IdentityMismatch,
    /// `503 tpu sender has stalled`: only failures in the activity window, spread out.
    Stalled,
    /// `503` with jet's health-status error.
    Unhealthy(anyhow::Error),
}

/// Decides `/health` as jet's `HealthService::health_check`.
///
/// # Arguments
///
/// * `current_identity` - The identity last handed to the sender.
/// * `allowed_identity` - The expected identity, if any.
/// * `activity` - The sender's successes and failures.
/// * `now` - The time to read `activity` at.
/// * `health_status` - jet's `get_health_status`, called only once the other checks pass.
///
/// # Returns
///
/// The answer: identity first, then a stall, then `health_status`.
fn evaluate_health(
    current_identity: Pubkey,
    allowed_identity: Option<Pubkey>,
    activity: &TpuActivityTracker,
    now: Instant,
    health_status: impl FnOnce() -> anyhow::Result<()>,
) -> Health {
    if allowed_identity.is_some_and(|expected| expected != current_identity) {
        return Health::IdentityMismatch;
    }
    let sent_count = activity.sent_activity.count_in_window(now);
    let failed_count = activity.failed_activity.count_in_window(now);
    // jet: nothing sent but failures, and those over at least a fifth of the wheel's
    // ticks, so a single burst of failures does not count as a stall.
    if sent_count == 0
        && failed_count > 0
        && activity
            .failed_activity
            .active_slot_fraction_at_least(now, 1, 5)
    {
        return Health::Stalled;
    }
    match health_status() {
        Ok(()) => Health::Ok,
        Err(error) => Health::Unhealthy(error),
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{
            link::slot_link::{LinkConsumer, leaked_slot_link},
            mem::region::Region,
        },
        jet_http::{Server, ServerMemory},
        serde_json::{Value, json},
        solana_keypair::Keypair,
        solana_signer::Signer,
        std::{
            fmt::Write as _,
            io::{BufRead, BufReader, Read, Write},
            net::{SocketAddr, TcpListener, TcpStream},
            path::PathBuf,
            thread,
            time::Duration,
        },
        yellowstone_jet::rpc::admin::{JetIdentityUpdater, RpcServer, RpcServerImpl},
    };

    /// A cluster view whose latest slot is fixed.
    struct FixedSlot(u64);

    impl ClusterTpuInfoProvider for FixedSlot {
        fn latest_seen_slot(&self) -> u64 {
            self.0
        }
    }

    const LATEST_SLOT: u64 = 123_456_789;

    const INITIAL_MIN_TIP: u64 = 10_000;

    const JSON: Option<&str> = Some("application/json");

    /// An identity change taken off the link, as the sender sees it.
    struct Popped {
        pubkey: Pubkey,
        seed: [u8; IDENTITY_SEED_BYTES],
    }

    /// The sender's end of the identity link.
    struct SenderEnd(LinkConsumer<'static, IdentityChange>);

    impl SenderEnd {
        /// Takes the next identity change as the sender does: reads the seed, then
        /// releases the slot wiped.
        ///
        /// # Returns
        ///
        /// The change, or `None` when none is waiting.
        fn pop(&mut self) -> Option<Popped> {
            let received = self.0.pop()?;
            let seed = self.0.payload(&received).try_into().unwrap();
            self.0.release_wiped(received.slot);
            Some(Popped {
                pubkey: received.meta.pubkey,
                seed,
            })
        }
    }

    /// What a test server starts with.
    struct Fixture {
        initial_identity: Pubkey,
        allowed_identity: Option<Pubkey>,
        identity_slots: u32,
        min_tip_lamports: Arc<MinTipLamports>,
        activity: Arc<TpuActivityTracker>,
    }

    impl Fixture {
        fn new() -> Self {
            Self {
                initial_identity: Pubkey::new_unique(),
                allowed_identity: None,
                identity_slots: 4,
                min_tip_lamports: Arc::new(MinTipLamports::new(INITIAL_MIN_TIP)),
                activity: Arc::new(TpuActivityTracker::default()),
            }
        }
    }

    /// A parsed HTTP response.
    struct HttpReply {
        status: u16,
        content_type: Option<String>,
        body: Vec<u8>,
    }

    /// Serves an [`AdminHandler`] built from `fixture` on a free port for the duration of
    /// `check`, with [`SERVER_PARAMS`] and [`server_config`].
    fn serve(fixture: &Fixture, check: impl FnOnce(SocketAddr, &mut SenderEnd)) {
        serve_then_inspect(fixture, check, |_| {});
    }

    /// [`serve`], then hands `inspect` the server's whole region once the server has
    /// stopped: its connection buffers as the last requests left them.
    fn serve_then_inspect(
        fixture: &Fixture,
        check: impl FnOnce(SocketAddr, &mut SenderEnd),
        inspect: impl FnOnce(&[u8]),
    ) {
        let (producer, consumer) = leaked_slot_link::<IdentityChange>(fixture.identity_slots, 64);
        let mut consumer = SenderEnd(consumer);

        let mut server_region = Region::map(SERVER_PARAMS.footprint().unwrap()).unwrap();
        let memory = ServerMemory::format(server_region.bytes_mut(), &SERVER_PARAMS).unwrap();

        let mut response = vec![0u8; RESPONSE_BYTES];
        let handler = AdminHandler::new(
            AdminDeps {
                identities: producer,
                initial_identity: fixture.initial_identity,
                allowed_identity: fixture.allowed_identity,
                cluster_tpu_info: Arc::new(FixedSlot(LATEST_SLOT)),
                min_tip_lamports: Arc::clone(&fixture.min_tip_lamports),
                activity: Arc::clone(&fixture.activity),
            },
            &mut response,
        );
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = Server::new(listener, server_config(), memory, handler).unwrap();
        let shutdown = server.shutdown_handle();
        thread::scope(|scope| {
            let serving = scope.spawn(move || server.run());
            // A failed assertion in `check` must still stop the server, or the scope waits
            // for it forever and the test hangs instead of failing.
            let checked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                check(address, &mut consumer);
            }));
            shutdown.shutdown();
            serving.join().unwrap().unwrap();
            if let Err(panic) = checked {
                std::panic::resume_unwind(panic);
            }
        });
        inspect(server_region.bytes_mut());
    }

    /// jet's identity updater, reduced to the identity it holds.
    struct JetIdentity(Pubkey);

    #[jsonrpsee::core::async_trait]
    impl JetIdentityUpdater for JetIdentity {
        async fn update_identity(&mut self, identity: HardenedKeypair) {
            self.0 = identity.pubkey();
        }

        fn get_identity(&self) -> Pubkey {
            self.0
        }
    }

    /// Serves jet's own admin JSON-RPC (`RpcServerImpl` on a default jsonrpsee server, as
    /// jet's `AdminServer` builds it, without the `/health` and `/metrics` middleware) with
    /// the same starting state as `fixture`, but state of its own, for the duration of
    /// `check`.
    fn serve_jet(fixture: &Fixture, check: impl FnOnce(SocketAddr)) {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let rpc = RpcServerImpl {
            allowed_identity: fixture.allowed_identity,
            jet_identity_updater: Arc::new(tokio::sync::Mutex::new(JetIdentity(
                fixture.initial_identity,
            ))),
            cluster_tpu_info: Arc::new(FixedSlot(LATEST_SLOT)),
            min_tip_lamports: Arc::new(MinTipLamports::new(fixture.min_tip_lamports.get())),
        };
        let (address, handle) = runtime.block_on(async {
            let server = jsonrpsee::server::ServerBuilder::new()
                .build("127.0.0.1:0")
                .await
                .unwrap();
            (server.local_addr().unwrap(), server.start(rpc.into_rpc()))
        });
        check(address);
        handle.stop().unwrap();
        runtime.block_on(handle.stopped());
    }

    /// Serves jet2 and jet side by side, from the same starting state.
    fn serve_both(fixture: &Fixture, check: impl FnOnce(SocketAddr, SocketAddr, &mut SenderEnd)) {
        serve(fixture, |jet2, identities| {
            serve_jet(fixture, |jet| check(jet, jet2, identities));
        });
    }

    /// Sends one request on a new connection and reads the reply.
    fn request(
        address: SocketAddr,
        method: &str,
        path: &str,
        content_type: Option<&str>,
        body: &[u8],
    ) -> HttpReply {
        let mut stream = TcpStream::connect(address).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let mut head = format!("{method} {path} HTTP/1.1\r\nhost: x\r\nconnection: close\r\n");
        if let Some(content_type) = content_type {
            write!(head, "content-type: {content_type}\r\n").unwrap();
        }
        write!(head, "content-length: {}\r\n\r\n", body.len()).unwrap();
        let mut bytes = head.into_bytes();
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
        let mut body = Vec::new();
        reader.read_to_end(&mut body).unwrap();
        HttpReply {
            status,
            content_type,
            body,
        }
    }

    /// A JSON-RPC request body with id 1 and positional or named `params` (or none).
    fn call_body(method: &str, params: Option<Value>) -> Vec<u8> {
        let mut body = json!({"jsonrpc": "2.0", "id": 1, "method": method});
        if let Some(params) = params {
            body["params"] = params;
        }
        body.to_string().into_bytes()
    }

    /// Calls a JSON-RPC method on jet2.
    fn rpc(address: SocketAddr, method: &str, params: Option<Value>) -> (u16, Value) {
        let reply = request(address, "POST", "/", JSON, &call_body(method, params));
        assert_eq!(reply.content_type.as_deref(), Some(jsonrpc::CONTENT_TYPE));
        (reply.status, serde_json::from_slice(&reply.body).unwrap())
    }

    /// The `(code, message)` of a JSON-RPC error jet2 answered 200.
    fn rpc_error(address: SocketAddr, method: &str, params: Option<Value>) -> (i64, String) {
        let (status, value) = rpc(address, method, params);
        assert_eq!(status, 200, "{value}");
        (
            value["error"]["code"].as_i64().unwrap(),
            value["error"]["message"].as_str().unwrap().to_owned(),
        )
    }

    fn get_identity(address: SocketAddr) -> String {
        let (status, value) = rpc(address, "getIdentity", None);
        assert_eq!(status, 200);
        value["result"].as_str().unwrap().to_owned()
    }

    /// Sends the same request to jet and jet2 and checks they answer the same: status,
    /// content type and body (compared as JSON when it is JSON).
    ///
    /// The one difference allowed: jsonrpsee labels JSON `application/json; charset=utf-8`,
    /// jet2's shared JSON-RPC code `application/json`.
    fn assert_same(
        (jet, jet2): (SocketAddr, SocketAddr),
        method: &str,
        path: &str,
        content_type: Option<&str>,
        body: &[u8],
    ) {
        let expected = request(jet, method, path, content_type, body);
        let actual = request(jet2, method, path, content_type, body);
        let context = format!(
            "{method} {path} {content_type:?} {}",
            String::from_utf8_lossy(body)
        );
        assert_eq!(actual.status, expected.status, "{context}");
        assert_eq!(actual.content_type, expected.content_type, "{context}");
        match (
            serde_json::from_slice::<Value>(&expected.body),
            serde_json::from_slice::<Value>(&actual.body),
        ) {
            (Ok(expected), Ok(actual)) => assert_eq!(actual, expected, "{context}"),
            _ => assert_eq!(
                String::from_utf8_lossy(&actual.body),
                String::from_utf8_lossy(&expected.body),
                "{context}"
            ),
        }
    }

    /// [`assert_same`] for a JSON-RPC call on `/`.
    fn assert_same_call(servers: (SocketAddr, SocketAddr), method: &str, params: Option<Value>) {
        assert_same(servers, "POST", "/", JSON, &call_body(method, params));
    }

    fn keypair_bytes(keypair: &Keypair) -> Value {
        json!(keypair.to_bytes().to_vec())
    }

    fn secret(keypair: &Keypair) -> [u8; 32] {
        keypair.to_bytes()[..32].try_into().unwrap()
    }

    /// Writes `keypair` as a JSON keypair file in a fresh temporary directory.
    fn keypair_file(keypair: &Keypair, name: &str) -> PathBuf {
        let directory = std::env::temp_dir().join(format!(
            "jet2-admin-{}-{}",
            std::process::id(),
            Pubkey::new_unique()
        ));
        std::fs::create_dir_all(&directory).unwrap();
        let path = directory.join(name);
        std::fs::write(&path, format!("{:?}", keypair.to_bytes())).unwrap();
        path
    }

    // ---------------------------------------------------------- server params and config

    #[test]
    fn server_config_fits_the_server_params() {
        assert!(SERVER_PARAMS.footprint().is_ok());
        assert_eq!(server_config().validate(&SERVER_PARAMS), Ok(()));
        assert_eq!(SERVER_PARAMS.send_bytes(), 2 << 20);
    }

    #[test]
    #[should_panic(expected = "admin response buffer is 4095 bytes")]
    fn a_short_response_buffer_panics() {
        let (producer, _consumer) = leaked_slot_link::<IdentityChange>(1, 64);
        let mut response = vec![0u8; RESPONSE_BYTES - 1];
        let _ = AdminHandler::new(
            AdminDeps {
                identities: producer,
                initial_identity: Pubkey::new_unique(),
                allowed_identity: None,
                cluster_tpu_info: Arc::new(FixedSlot(0)),
                min_tip_lamports: Arc::new(MinTipLamports::new(0)),
                activity: Arc::new(TpuActivityTracker::default()),
            },
            &mut response,
        );
    }

    // ---------------------------------------------------------------- parity with jet

    #[test]
    fn http_framing_matches_jet() {
        serve_both(&Fixture::new(), |jet, jet2, _| {
            let servers = (jet, jet2);
            let slot = call_body("getLatestSlot", None);
            for (method, path, content_type, body) in [
                // Not a POST: 405, on any path, a query-carrying /health included.
                ("GET", "/", JSON, &b""[..]),
                ("PUT", "/", JSON, &slot[..]),
                ("post", "/", JSON, &slot[..]),
                ("GET", "/health?x=1", None, b""),
                ("GET", "/metrics?x", None, b""),
                // Any path takes JSON-RPC.
                ("POST", "/anything", JSON, &slot[..]),
                ("POST", "/health/", JSON, &slot[..]),
                // Content types: 415 unless one of jsonrpsee's, matched without case.
                ("POST", "/", None, &slot[..]),
                ("POST", "/", Some("text/plain"), &slot[..]),
                (
                    "POST",
                    "/",
                    Some("application/json ; charset=utf-8"),
                    &slot[..],
                ),
                ("POST", "/", Some("application/jsonx"), &slot[..]),
                (
                    "POST",
                    "/",
                    Some("application/json; charset=utf-8"),
                    &slot[..],
                ),
                (
                    "POST",
                    "/",
                    Some("application/json;charset=utf-8"),
                    &slot[..],
                ),
                ("POST", "/", Some("Application/JSON-RPC"), &slot[..]),
                (
                    "POST",
                    "/",
                    Some("application/json-rpc; charset=UTF-8"),
                    &slot[..],
                ),
                (
                    "POST",
                    "/",
                    Some("application/json-rpc;charset=utf-8"),
                    &slot[..],
                ),
            ] {
                assert_same(servers, method, path, content_type, body);
            }
        });
    }

    #[test]
    fn json_rpc_envelopes_match_jet() {
        serve_both(&Fixture::new(), |jet, jet2, _| {
            let servers = (jet, jet2);
            for body in [
                // Malformed: not starting with `{` or `[`: 400.
                &b""[..],
                b"   ",
                b"5",
                b"null",
                br#""x""#,
                b"}",
                // Starting with `{` but not JSON: a parse error, 200.
                b"{",
                b"{} x",
                b"  \r\n {\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"getLatestSlot\"}  ",
                // Not a request: invalid request with the id when it is valid, else a
                // parse error.
                b"{}",
                br#"{"id":1}"#,
                br#"{"id":"a","method":"getLatestSlot"}"#,
                br#"{"jsonrpc":"1.0","id":2,"method":"getLatestSlot"}"#,
                br#"{"jsonrpc":"2.0","id":3,"method":5}"#,
                br#"{"jsonrpc":"2.0","id":-3,"method":5}"#,
                br#"{"jsonrpc":2,"id":null}"#,
                br#"{"jsonrpc":"2.0","id":1,"method":"getLatestSlot","params":[],"params":[]}"#,
                // Ids: null, any u64 and strings are calls.
                br#"{"jsonrpc":"2.0","id":null,"method":"getLatestSlot"}"#,
                br#"{"jsonrpc":"2.0","id":18446744073709551615,"method":"getLatestSlot"}"#,
                br#"{"jsonrpc":"2.0","id":"a\"b","method":"getLatestSlot"}"#,
                br#"{"jsonrpc":"2.0","id":4,"method":"getLatestSlot"}"#,
                br#"{"jsonrpc":"2.0","id":5,"method":"getLatestSlot","extra":true}"#,
                // Notifications: no id, or one that is not an id; `null`, not run.
                br#"{"jsonrpc":"2.0","method":"setMinTipLamports","params":[1]}"#,
                br#"{"jsonrpc":"2.0","id":-1,"method":"setMinTipLamports","params":[2]}"#,
                br#"{"jsonrpc":"2.0","id":1.5,"method":"setMinTipLamports","params":[3]}"#,
                br#"{"jsonrpc":"2.0","id":{},"method":"setMinTipLamports","params":[4]}"#,
                br#"{"jsonrpc":"2.0","id":1,"id":2,"method":"setMinTipLamports","params":[5]}"#,
                // Unknown method.
                br#"{"jsonrpc":"2.0","id":6,"method":"getVersion"}"#,
                // Methods without parameters ignore any given.
                br#"{"jsonrpc":"2.0","id":7,"method":"getLatestSlot","params":"junk"}"#,
                br#"{"jsonrpc":"2.0","id":8,"method":"getIdentity","params":{"a":1}}"#,
                br#"{"jsonrpc":"2.0","id":9,"method":"getMinTipLamports","params":[1,2,3]}"#,
            ] {
                assert_same(servers, "POST", "/", JSON, body);
            }
        });
    }

    #[test]
    fn notifications_are_not_run() {
        let fixture = Fixture::new();
        serve(&fixture, |address, identities| {
            let keypair = Keypair::new();
            for body in [
                json!({"jsonrpc": "2.0", "method": "setMinTipLamports", "params": [1]}),
                json!({"jsonrpc": "2.0", "id": -1, "method": "resetIdentity"}),
                json!({"jsonrpc": "2.0", "method": "setIdentityFromBytes",
                       "params": [keypair_bytes(&keypair), false]}),
            ] {
                let reply = request(address, "POST", "/", JSON, body.to_string().as_bytes());
                assert_eq!((reply.status, reply.body.as_slice()), (200, &b"null"[..]));
            }
            assert_eq!(fixture.min_tip_lamports.get(), INITIAL_MIN_TIP);
            assert!(identities.pop().is_none());
            assert_eq!(get_identity(address), fixture.initial_identity.to_string());
        });
    }

    #[test]
    fn set_min_tip_lamports_params_match_jet() {
        serve_both(&Fixture::new(), |jet, jet2, _| {
            let servers = (jet, jet2);
            for params in [
                None,
                Some(Value::Null),
                Some(json!([])),
                Some(json!("5")),
                Some(json!(5)),
                Some(json!(["5"])),
                Some(json!([-1])),
                Some(json!([1.5])),
                Some(json!([u64::MAX])),
                Some(json!([7, "ignored"])),
                Some(json!({"lamports": 8})),
                Some(json!({"lamports": 9, "other": 1})),
                Some(json!({"lamport": 10})),
                Some(json!({})),
            ] {
                assert_same_call(servers, "setMinTipLamports", params);
                assert_same_call(servers, "getMinTipLamports", None);
            }
            // Raw parameter texts serde_json would not produce.
            for params in ["[ ]", "[1 2]", "[1,]", "[,1]", "[11  ,  2]", "[\n12\n]"] {
                let body = format!(
                    r#"{{"jsonrpc":"2.0","id":1,"method":"setMinTipLamports","params":{params}}}"#
                );
                assert_same(servers, "POST", "/", JSON, body.as_bytes());
                assert_same_call(servers, "getMinTipLamports", None);
            }
        });
    }

    #[test]
    fn set_identity_from_bytes_params_match_jet() {
        let allowed = Keypair::new();
        let fixture = Fixture {
            allowed_identity: Some(allowed.pubkey()),
            identity_slots: 64,
            ..Fixture::new()
        };
        serve_both(&fixture, |jet, jet2, _| {
            let servers = (jet, jet2);
            let allowed_bytes = keypair_bytes(&allowed);
            let mut mismatched = Keypair::new().to_bytes();
            mismatched[32..].copy_from_slice(&Keypair::new().pubkey().to_bytes());
            let mut cases = vec![
                None,
                Some(json!([])),
                Some(json!([allowed_bytes.clone()])),
                Some(json!([[256], false])),
                Some(json!([[-1], false])),
                Some(json!(["bytes", false])),
                Some(json!([null, false])),
                Some(json!([allowed_bytes.clone(), "no"])),
                Some(json!([allowed_bytes.clone(), true])),
                Some(json!([mismatched.to_vec(), false])),
                Some(json!([keypair_bytes(&Keypair::new()), false])),
                Some(json!({"identity_keypair": allowed_bytes.clone()})),
                Some(json!({"identityKeypair": [1, 2], "requireTower": false})),
            ];
            for byte_count in [0usize, 1, 63, 65, 66, 1000] {
                cases.push(Some(json!([vec![1u8; byte_count], false])));
            }
            // Accepted: by position (an extra value ignored), by snake and camel case name.
            cases.push(Some(json!([allowed_bytes.clone(), false, "extra"])));
            cases.push(Some(
                json!({"identity_keypair": allowed_bytes.clone(), "require_tower": false}),
            ));
            cases.push(Some(
                json!({"identityKeypair": allowed_bytes.clone(), "requireTower": false}),
            ));
            for params in cases {
                assert_same_call(servers, "setIdentityFromBytes", params);
                assert_same_call(servers, "getIdentity", None);
            }
        });
    }

    #[test]
    fn set_identity_params_match_jet() {
        let allowed = Keypair::new();
        let fixture = Fixture {
            allowed_identity: Some(allowed.pubkey()),
            identity_slots: 64,
            ..Fixture::new()
        };
        serve_both(&fixture, |jet, jet2, _| {
            let servers = (jet, jet2);
            let allowed_path = keypair_file(&allowed, "allowed.json");
            let allowed_path = allowed_path.to_str().unwrap();
            let other_path = keypair_file(&Keypair::new(), "other.json");
            let other_path = other_path.to_str().unwrap();
            let long_path = format!("/nonexistent/{}", "a".repeat(900));
            for params in [
                None,
                Some(json!([allowed_path])),
                Some(json!([1, false])),
                Some(json!([allowed_path, 1])),
                Some(json!([allowed_path, true])),
                Some(json!(["/nonexistent/jet2/id.json", false])),
                Some(json!([long_path, false])),
                Some(json!([other_path, false])),
                Some(json!({"keypair_file": allowed_path})),
                Some(json!([allowed_path, false, 1])),
                Some(json!({"keypair_file": allowed_path, "require_tower": false})),
                Some(json!({"keypairFile": allowed_path, "requireTower": false})),
            ] {
                assert_same_call(servers, "setIdentity", params);
                assert_same_call(servers, "getIdentity", None);
            }
        });
    }

    #[test]
    fn reset_identity_matches_jet() {
        serve_both(&Fixture::new(), |jet, jet2, _| {
            // The new identity is random: only the answer is compared.
            assert_same_call((jet, jet2), "resetIdentity", Some(json!(["ignored"])));
        });
    }

    #[test]
    fn positional_params_read_as_jsonrpsee_reads_them() {
        let cases = [
            "[]",
            "[ ]",
            "[1]",
            "[1,2]",
            "1",
            "{}",
            "\"x\"",
            "null",
            "[\"a\",1]",
            "[18446744073709551616]",
            "[ 3 , 4 ]",
            "[[5],6]",
            "[-1]",
        ];
        for raw in cases {
            let raw_value = RawValue::from_string(raw.to_owned()).ok();
            let ours = Params::new(raw_value.as_deref());
            let theirs = jsonrpsee::types::Params::new(Some(raw));
            let mut ours = ours.sequence();
            let mut theirs = theirs.sequence();
            for position in 0..3 {
                let expected = theirs.next::<u64>().map_err(|error| {
                    (
                        error.code(),
                        error.message().to_owned(),
                        error.data().map(|data| data.get().to_owned()),
                    )
                });
                let actual = ours.next::<u64>().map_err(|error| {
                    (
                        error.code as i32,
                        error.message.as_str().to_owned(),
                        error
                            .data
                            .map(|data| serde_json::to_string(data.as_str()).unwrap()),
                    )
                });
                assert_eq!(actual, expected, "{raw} at {position}");
            }
        }
    }

    // ---------------------------------------------------------------- what only jet2 does

    #[test]
    fn get_latest_slot_answers_the_cluster_view() {
        serve(&Fixture::new(), |address, _| {
            let (status, value) = rpc(address, "getLatestSlot", None);
            assert_eq!(status, 200);
            assert_eq!(
                value,
                json!({"jsonrpc": "2.0", "result": LATEST_SLOT, "id": 1})
            );
        });
    }

    #[test]
    fn get_identity_answers_the_initial_identity() {
        let fixture = Fixture::new();
        serve(&fixture, |address, _| {
            assert_eq!(get_identity(address), fixture.initial_identity.to_string());
        });
    }

    #[test]
    fn set_identity_from_bytes_pushes_the_seed_and_changes_the_identity() {
        serve(&Fixture::new(), |address, identities| {
            let keypair = Keypair::new();
            let (status, value) = rpc(
                address,
                "setIdentityFromBytes",
                Some(json!([keypair_bytes(&keypair), false])),
            );
            assert_eq!(status, 200);
            assert_eq!(value["result"], Value::Null);
            let change = identities.pop().unwrap();
            assert_eq!(change.pubkey, keypair.pubkey());
            assert_eq!(change.seed, secret(&keypair));
            assert!(identities.pop().is_none());
            assert_eq!(get_identity(address), keypair.pubkey().to_string());
        });
    }

    #[test]
    fn keypairs_sent_in_any_request_are_wiped_from_the_server_memory() {
        let keypairs: Vec<Keypair> = (0..4).map(|_| Keypair::new()).collect();
        // The keypair as it travels: a JSON array of its 64 bytes.
        let texts: Vec<String> = keypairs
            .iter()
            .map(|keypair| keypair_bytes(keypair).to_string())
            .collect();
        serve_then_inspect(
            &Fixture::new(),
            |address, identities| {
                // Applied.
                let (status, _) = rpc(
                    address,
                    "setIdentityFromBytes",
                    Some(json!([keypair_bytes(&keypairs[0]), false])),
                );
                assert_eq!(status, 200);
                assert!(identities.pop().is_some());
                // A notification: not run.
                let notification = format!(
                    r#"{{"jsonrpc":"2.0","method":"setIdentityFromBytes","params":[{},false]}}"#,
                    texts[1]
                );
                let reply = request(address, "POST", "/", JSON, notification.as_bytes());
                assert_eq!(reply.status, 200);
                // Malformed JSON: a parse error.
                let malformed = format!(r#"{{"params":[{}"#, texts[2]);
                assert_eq!(
                    request(address, "POST", "/", JSON, malformed.as_bytes()).status,
                    200
                );
                // The wrong content type: refused before JSON-RPC.
                let refused = request(
                    address,
                    "POST",
                    "/",
                    Some("text/plain"),
                    texts[3].as_bytes(),
                );
                assert_eq!(refused.status, 415);
                assert!(identities.pop().is_none());
            },
            |memory| {
                for text in &texts {
                    assert!(
                        !memory
                            .windows(text.len())
                            .any(|window| window == text.as_bytes()),
                        "a keypair stayed in the server's memory"
                    );
                }
            },
        );
    }

    #[test]
    fn refused_identities_push_nothing() {
        let allowed = Keypair::new();
        let fixture = Fixture {
            allowed_identity: Some(allowed.pubkey()),
            ..Fixture::new()
        };
        serve(&fixture, |address, identities| {
            let other = Keypair::new();
            for (method, params) in [
                (
                    "setIdentityFromBytes",
                    json!([keypair_bytes(&other), false]),
                ),
                (
                    "setIdentityFromBytes",
                    json!([keypair_bytes(&allowed), true]),
                ),
                ("setIdentityFromBytes", json!([[1, 2, 3], false])),
                (
                    "setIdentityFromBytes",
                    json!({"identity_keypair": keypair_bytes(&allowed)}),
                ),
                ("setIdentity", json!(["/nonexistent/id.json", false])),
                (
                    "setIdentity",
                    json!([keypair_file(&other, "id.json").to_str().unwrap(), false]),
                ),
            ] {
                let (code, _) = rpc_error(address, method, Some(params));
                assert_eq!(code, INVALID_PARAMS);
            }
            assert!(identities.pop().is_none());
            assert_eq!(get_identity(address), fixture.initial_identity.to_string());
        });
    }

    #[test]
    fn set_identity_reads_the_keypair_file() {
        serve(&Fixture::new(), |address, identities| {
            let keypair = Keypair::new();
            let path = keypair_file(&keypair, "id.json");
            let (status, value) = rpc(
                address,
                "setIdentity",
                Some(json!([path.to_str().unwrap(), false])),
            );
            assert_eq!(status, 200, "{value}");
            assert_eq!(value["result"], Value::Null);
            let change = identities.pop().unwrap();
            assert_eq!(
                (change.pubkey, change.seed),
                (keypair.pubkey(), secret(&keypair))
            );
            assert_eq!(get_identity(address), keypair.pubkey().to_string());
        });
    }

    #[test]
    fn set_identity_accepts_a_path_with_json_escapes() {
        serve(&Fixture::new(), |address, identities| {
            let keypair = Keypair::new();
            let path = keypair_file(&keypair, "quote\"d.json");
            // `\/` and `\"` are escapes: the path cannot be borrowed from the body.
            let escaped = path
                .to_str()
                .unwrap()
                .replace('/', "\\/")
                .replace('"', "\\\"");
            let body = format!(
                r#"{{"jsonrpc":"2.0","id":1,"method":"setIdentity","params":["{escaped}",false]}}"#
            );
            let reply = request(address, "POST", "/", JSON, body.as_bytes());
            let value: Value = serde_json::from_slice(&reply.body).unwrap();
            assert_eq!(value["result"], Value::Null, "{value}");
            assert_eq!(identities.pop().unwrap().pubkey, keypair.pubkey());
        });
    }

    #[test]
    fn a_long_error_message_is_cut_not_refused() {
        serve(&Fixture::new(), |address, _| {
            let path = format!("/nonexistent/{}", "a".repeat(2000));
            let (code, message) = rpc_error(address, "setIdentity", Some(json!([path, false])));
            assert_eq!(code, INVALID_PARAMS);
            assert_eq!(message.len(), MESSAGE_BYTES);
            assert!(message.starts_with("Failed to read identity keypair from /nonexistent/aaa"));
        });
    }

    #[test]
    fn reset_identity_pushes_a_random_identity_even_when_one_is_allowed() {
        let fixture = Fixture {
            allowed_identity: Some(Pubkey::new_unique()),
            ..Fixture::new()
        };
        serve(&fixture, |address, identities| {
            let (status, value) = rpc(address, "resetIdentity", None);
            assert_eq!(status, 200);
            assert_eq!(value["result"], Value::Null);
            let change = identities.pop().unwrap();
            assert_ne!(change.pubkey, fixture.initial_identity);
            // The seed is the secret of the identity announced.
            let derived = Keypair::new_from_array(change.seed);
            assert_eq!(derived.pubkey(), change.pubkey);
            assert_eq!(get_identity(address), change.pubkey.to_string());

            let health = request(address, "GET", HEALTH_PATH, None, b"");
            assert_eq!(
                (health.status, health.body.as_slice()),
                (503, &b"identity mismatch"[..])
            );
        });
    }

    #[test]
    fn every_identity_slot_taken_is_busy_and_keeps_the_identity() {
        let fixture = Fixture {
            identity_slots: 1,
            ..Fixture::new()
        };
        serve(&fixture, |address, identities| {
            let first = Keypair::new();
            let (status, _) = rpc(
                address,
                "setIdentityFromBytes",
                Some(json!([keypair_bytes(&first), false])),
            );
            assert_eq!(status, 200);

            // Exactly full: the next change is refused, for every identity method.
            let second = Keypair::new();
            let path = keypair_file(&second, "id.json");
            for (method, params) in [
                (
                    "setIdentityFromBytes",
                    Some(json!([keypair_bytes(&second), false])),
                ),
                ("setIdentity", Some(json!([path.to_str().unwrap(), false]))),
                ("resetIdentity", None),
            ] {
                let (status, value) = rpc(address, method, params);
                assert_eq!(status, 503, "{method}");
                assert_eq!(value["error"]["code"], SERVER_BUSY);
                assert_eq!(value["error"]["message"], BUSY_MESSAGE);
                assert_eq!(value["id"], 1);
            }
            assert_eq!(get_identity(address), first.pubkey().to_string());

            // Freed: the sender took the first change, and the next one goes through.
            assert_eq!(identities.pop().unwrap().pubkey, first.pubkey());
            assert!(identities.pop().is_none());
            let (status, _) = rpc(
                address,
                "setIdentityFromBytes",
                Some(json!([keypair_bytes(&second), false])),
            );
            assert_eq!(status, 200);
            assert_eq!(identities.pop().unwrap().pubkey, second.pubkey());
            assert_eq!(get_identity(address), second.pubkey().to_string());
        });
    }

    #[test]
    fn min_tip_lamports_is_read_and_set_through_the_shared_value() {
        let fixture = Fixture::new();
        serve(&fixture, |address, _| {
            let (_, value) = rpc(address, "getMinTipLamports", None);
            assert_eq!(value["result"], INITIAL_MIN_TIP);

            let (status, value) = rpc(address, "setMinTipLamports", Some(json!([u64::MAX])));
            assert_eq!(status, 200);
            assert_eq!(value["result"], Value::Null);
            assert_eq!(fixture.min_tip_lamports.get(), u64::MAX);

            fixture.min_tip_lamports.set(5);
            let (_, value) = rpc(address, "getMinTipLamports", None);
            assert_eq!(value["result"], 5);
        });
    }

    #[test]
    fn bad_params_carry_the_reason_as_data() {
        serve(&Fixture::new(), |address, _| {
            let (_, value) = rpc(address, "setMinTipLamports", None);
            assert_eq!(
                value["error"],
                json!({"code": INVALID_PARAMS, "message": "Invalid params", "data": "No more params"})
            );
        });
    }

    #[test]
    fn batches_are_refused() {
        serve(&Fixture::new(), |address, _| {
            let reply = request(
                address,
                "POST",
                "/",
                JSON,
                br#" [{"jsonrpc":"2.0","id":1,"method":"getIdentity"}]"#,
            );
            assert_eq!(reply.status, 200);
            let value: Value = serde_json::from_slice(&reply.body).unwrap();
            assert_eq!(
                value,
                json!({"jsonrpc": "2.0", "id": null, "error": {
                    "code": BATCHES_NOT_SUPPORTED,
                    "message": BATCHES_NOT_SUPPORTED_MESSAGE,
                }})
            );
        });
    }

    #[test]
    fn a_response_past_the_buffer_is_500() {
        serve(&Fixture::new(), |address, _| {
            // The id is echoed: one string id makes the response exactly one byte past
            // RESPONSE_BYTES, one byte shorter makes it fit exactly.
            let fixed_len =
                br#"{"jsonrpc":"2.0","result":,"id":""}"#.len() + LATEST_SLOT.to_string().len();
            for (id_len, status) in [
                (RESPONSE_BYTES - fixed_len, 200),
                (RESPONSE_BYTES - fixed_len + 1, 500),
            ] {
                let id = "i".repeat(id_len);
                let body = format!(r#"{{"jsonrpc":"2.0","id":"{id}","method":"getLatestSlot"}}"#);
                let reply = request(address, "POST", "/", JSON, body.as_bytes());
                assert_eq!(reply.status, status, "{id_len}");
                let value: Value = serde_json::from_slice(&reply.body).unwrap();
                if status == 500 {
                    assert_eq!(value["error"]["code"], jsonrpc::INTERNAL_ERROR);
                } else {
                    assert_eq!(reply.body.len(), RESPONSE_BYTES);
                    assert_eq!(value["result"], LATEST_SLOT);
                }
            }
        });
    }

    // ---------------------------------------------------------------- /health and /metrics

    #[test]
    fn health_reports_an_identity_mismatch_on_any_method() {
        let fixture = Fixture {
            allowed_identity: Some(Pubkey::new_unique()),
            ..Fixture::new()
        };
        serve(&fixture, |address, _| {
            for (method, path) in [
                ("GET", HEALTH_PATH),
                ("POST", HEALTH_PATH),
                ("GET", "/health?"),
            ] {
                let reply = request(address, method, path, None, b"");
                assert_eq!(reply.status, 503);
                assert_eq!(reply.content_type, None);
                assert_eq!(reply.body, b"identity mismatch");
            }
        });
    }

    #[test]
    fn health_passes_jets_health_status_through() {
        serve(&Fixture::new(), |address, _| {
            let reply = request(address, "GET", HEALTH_PATH, None, b"");
            // The status reads process-wide metrics: compare with what jet says right now.
            let expected = match yellowstone_jet::metrics::jet::get_health_status() {
                Ok(()) => (200, "ok".to_owned()),
                Err(error) => (503, error.to_string()),
            };
            assert_eq!(
                (reply.status, String::from_utf8(reply.body).unwrap()),
                expected
            );
        });
    }

    #[test]
    fn metrics_serves_the_registry_as_text() {
        crate::metrics::init();
        serve(&Fixture::new(), |address, _| {
            let reply = request(address, "DELETE", METRICS_PATH, None, b"");
            assert_eq!(reply.status, 200);
            // jet sends no content type.
            assert_eq!(reply.content_type, None);
            let text = String::from_utf8(reply.body).unwrap();
            assert!(text.contains("jet2_sender_payloads_sent_total"), "{text}");
        });
    }

    // ---------------------------------------------------------------- evaluate_health

    /// A tracker whose failures fill `failed_ticks` distinct ticks, and the instant just after.
    fn tracker_with_failures(failed_ticks: u32) -> (TpuActivityTracker, Instant) {
        let tracker = TpuActivityTracker::default();
        let base = Instant::now();
        // The wheel's ticks are 100 ms: one failure per tick.
        for tick in 0..failed_ticks {
            tracker
                .failed_activity
                .increment(base + Duration::from_millis(100) * tick);
        }
        (tracker, base + Duration::from_millis(100) * failed_ticks)
    }

    fn healthy() -> anyhow::Result<()> {
        Ok(())
    }

    #[test]
    fn no_activity_and_a_good_status_is_ok() {
        let identity = Pubkey::new_unique();
        let tracker = TpuActivityTracker::default();
        let health = evaluate_health(identity, Some(identity), &tracker, Instant::now(), healthy);
        assert!(matches!(health, Health::Ok));
    }

    #[test]
    fn failures_over_a_fifth_of_the_window_are_a_stall() {
        // 300 ticks of 100 ms: a fifth is 60.
        let (tracker, now) = tracker_with_failures(60);
        let health = evaluate_health(Pubkey::new_unique(), None, &tracker, now, healthy);
        assert!(matches!(health, Health::Stalled));
    }

    #[test]
    fn failures_one_tick_short_of_a_fifth_are_not_a_stall() {
        let (tracker, now) = tracker_with_failures(59);
        let health = evaluate_health(Pubkey::new_unique(), None, &tracker, now, healthy);
        assert!(matches!(health, Health::Ok));
    }

    #[test]
    fn a_success_in_the_window_is_not_a_stall() {
        let (tracker, now) = tracker_with_failures(100);
        tracker.sent_activity.increment(now);
        let health = evaluate_health(Pubkey::new_unique(), None, &tracker, now, healthy);
        assert!(matches!(health, Health::Ok));
    }

    #[test]
    fn identity_mismatch_comes_before_a_stall_and_the_status() {
        let (tracker, now) = tracker_with_failures(100);
        let mut status_called = false;
        let health = evaluate_health(
            Pubkey::new_unique(),
            Some(Pubkey::new_unique()),
            &tracker,
            now,
            || {
                status_called = true;
                Ok(())
            },
        );
        assert!(matches!(health, Health::IdentityMismatch));
        assert!(!status_called);
    }

    #[test]
    fn a_bad_status_is_unhealthy_with_its_error() {
        let tracker = TpuActivityTracker::default();
        let health = evaluate_health(Pubkey::new_unique(), None, &tracker, Instant::now(), || {
            Err(anyhow::anyhow!("no information about leaders"))
        });
        let Health::Unhealthy(error) = health else {
            panic!("expected unhealthy, got {health:?}");
        };
        assert_eq!(error.to_string(), "no information about leaders");
    }

    // ---------------------------------------------------------------- helpers

    #[test]
    fn stack_text_keeps_exactly_full_text() {
        let text = "x".repeat(MESSAGE_BYTES);
        assert_eq!(StackText::format(format_args!("{text}")).as_str(), text);
    }

    #[test]
    fn stack_text_cuts_on_a_character_boundary_and_stops() {
        // `é` is two bytes and straddles the end: it is dropped whole, and so is what follows.
        let head = "x".repeat(MESSAGE_BYTES - 1);
        let text = StackText::format(format_args!("{head}é{}", "y"));
        assert_eq!(text.as_str(), head);

        let mut text = StackText::format(format_args!("{head}é"));
        let _ = write!(text, "z");
        assert_eq!(text.as_str(), head);
    }

    #[test]
    fn numbers_and_the_longest_pubkey_are_written_whole() {
        let id = RawValue::from_string("null".to_owned()).unwrap();
        let mut scratch = [0u8; 256];
        let mut json = JsonBuf::new(&mut scratch);
        write_reply(&mut json, &id, Reply::Number(u64::MAX));
        assert_eq!(
            json.as_bytes().unwrap(),
            br#"{"jsonrpc":"2.0","result":18446744073709551615,"id":null}"#
        );

        let pubkey = Pubkey::new_from_array([0xff; 32]);
        let mut json = JsonBuf::new(&mut scratch);
        write_reply(&mut json, &id, Reply::Pubkey(pubkey));
        let value: Value = serde_json::from_slice(json.as_bytes().unwrap()).unwrap();
        assert_eq!(value["result"], pubkey.to_string());
        assert_eq!(pubkey.to_string().len(), PUBKEY_BASE58_BYTES);
    }

    #[test]
    fn keypair_bytes_keep_one_byte_past_a_keypair() {
        for (byte_count, kept) in [(0usize, 0usize), (64, 64), (65, 65), (66, 65), (1000, 65)] {
            let bytes: Vec<u8> = (0..byte_count).map(|index| index as u8).collect();
            let parsed: KeypairBytes = serde_json::from_value(json!(bytes)).unwrap();
            assert_eq!(parsed.as_slice(), &bytes[..kept], "{byte_count} bytes");
        }
    }

    #[test]
    fn keypair_bytes_fail_as_a_vec_of_bytes_fails() {
        for value in [json!([1, 256]), json!("abc"), json!(null), json!({})] {
            let ours = serde_json::from_value::<KeypairBytes>(value.clone())
                .err()
                .unwrap();
            let jets = serde_json::from_value::<Vec<u8>>(value).err().unwrap();
            assert_eq!(ours.to_string(), jets.to_string());
        }
    }
}
