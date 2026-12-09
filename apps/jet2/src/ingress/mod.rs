//! The transaction HTTP thread: jet's transaction endpoints served by a [`jet_http`] server,
//! each accepted transaction handed to the sender thread through the request link.
//!
//! ```no_run
//! use {
//!     jet2::{
//!         ingress::{IngressDeps, IngressHandler, RESPONSE_BYTES},
//!         link::slot_link::{SlotLink, SlotLinkParams},
//!         mem::region::Region,
//!         messages::{REQUEST_SLOT_SIZE, TxMeta},
//!     },
//!     jet_http::{Config, Server, ServerParams, ServerMemory},
//!     std::{net::TcpListener, sync::Arc},
//!     yellowstone_jet::tip::MinTipLamports,
//! };
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! // The request link to the sender thread, formatted once at startup (jet2's plan places
//! // it in the shared region; here it has a region of its own).
//! let link = SlotLinkParams { slot_count: 1024, slot_size: REQUEST_SLOT_SIZE };
//! let mut link_region = Region::map(SlotLink::<TxMeta>::footprint(&link)?)?;
//! let (requests, _sender_end) = SlotLink::<TxMeta>::new(link_region.bytes_mut(), &link)?.join();
//!
//! // The handler's response scratch, also made once.
//! let mut response = vec![0u8; RESPONSE_BYTES];
//! let handler = IngressHandler::new(
//!     IngressDeps {
//!         requests,
//!         tip_addresses: None,
//!         min_tip_lamports: Arc::new(MinTipLamports::new(0)),
//!         fail_on_preflight: true,
//!         log_invalid_txn: false,
//!     },
//!     &mut response,
//! );
//!
//! let server_params = ServerParams::default();
//! let mut server_region = Region::map(server_params.footprint()?)?;
//! let memory = ServerMemory::format(server_region.bytes_mut(), &server_params)?;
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
//! - **Every transaction goes through one sequence of checks,** whichever endpoint it came
//!   to: the bytes (a raw body's size, or the text decoded), agave's legacy/v0 size limit,
//!   parsing, the tip (send-via-tip only), preflight (JSON-RPC only), sanitize, the number of
//!   policies, and last a request slot. The first failure is the answer.
//! - **A full request link refuses the transaction, it never waits:** JSON-RPC answers HTTP
//!   `503` with error [`SERVER_BUSY`], the plain API `503 server busy, retry`. The client
//!   retries later. A slot is claimed only once every other check has passed, so a refused
//!   transaction is told why even when the link is full, and never holds a slot.
//! - **Answers match jet's:** the same checks, with the same messages and codes; client
//!   mistakes are [`INVALID_PARAMS`] or `400`. Two messages say less,
//!   because the transaction is read with `agave-transaction-view`, which does not say why
//!   it refuses: bytes that are not a transaction are a `malformed transaction` where jet
//!   prints wincode's error, and a transaction failing sanitize is `sanitize failed` where
//!   jet names the check. No signature or no account key is malformed here, where jet
//!   parses it and refuses it at sanitize.
//! - **Transactions are at most `PACKET_DATA_SIZE` on the wire,** jet's limit, checked with
//!   jet's messages. A request slot holds [`MAX_TRANSACTION_BYTES`], asserted at compile
//!   time to be no less, so every transaction jet accepts fits.
//! - **Legacy and v0 transactions are at most [`MAX_LEGACY_OR_V0_BYTES`] (1232),** where jet
//!   takes 4096: agave's leaders drop anything longer, so jet2 refuses it rather than send
//!   it. The raw body or the decoded text is measured, trailing bytes included, as jet
//!   measures its own limit, and refused with jet's too-large wording before it is parsed.
//! - **Only the transaction is sent, never the bytes after it:** a transaction is read from
//!   the front of the body or the decoded text, and anything after it is dropped. jet does
//!   this on JSON-RPC, where it serializes the transaction again, but its plain API sends
//!   them, and agave's signature verification discards a packet the transaction does not
//!   fill exactly.
//! - **JSON-RPC framing is jsonrpsee's:** a `content-type` other than JSON is `415`, a body
//!   that does not open with `{` or `[` is `400`, and a notification (no `id`) is answered
//!   with an empty `200` and not run, so its transaction is not sent.
//! - **At most [`MAX_FORWARDING_POLICIES`] forwarding policies** per transaction; more is a
//!   client error.
//! - **The transaction is never copied to the heap.** A raw body is read where it is; text
//!   is decoded ([`crate::decode`]) into a buffer the handler allocates once, at startup.
//!   Either is read in place with `agave-transaction-view` ([`crate::transaction`]) and,
//!   once accepted, copied into its request slot. Responses are written into the
//!   [`RESPONSE_BYTES`] buffer given to [`IngressHandler::new`], messages and signatures
//!   into stack buffers. What still allocates: the view's table of instruction offsets (one
//!   small allocation per legacy or v0 transaction), parsing the `sendTransaction`
//!   parameters (jet's types), and the error logs.
//!
//! # Modules
//!
//! | Module | Holds |
//! |---|---|
//! | `submit` | The one sequence of checks and the publishing, with its error |
//! | `rpc` | JSON-RPC framing, `getVersion`, `sendTransaction`'s parameters and wording |
//! | `api` | The plain API's options, policies header, wording and logs |
//! | `refusal` | What a refusal answers: its kind and message |
//! | `http` | Client ids, header text, and writing `text/plain`, JSON and signatures |

mod api;
mod http;
mod refusal;
mod rpc;
mod submit;
#[cfg(test)]
mod tests;

#[cfg(doc)]
use crate::{
    jsonrpc::{INVALID_PARAMS, SERVER_BUSY},
    messages::MAX_FORWARDING_POLICIES,
    transaction::MAX_LEGACY_OR_V0_BYTES,
};
use {
    crate::{
        link::slot_link::LinkProducer,
        messages::{MAX_TRANSACTION_BYTES, POLICIES_OFFSET, REQUEST_SLOT_SIZE, TxMeta},
        transaction::TipAddresses,
    },
    api::API_TRANSACTIONS_PATH,
    jet_http::{Handler, Request, ResponseWriter, Sent},
    rpc::RpcRoute,
    std::sync::Arc,
    submit::Submitter,
    yellowstone_jet::{
        http_tx_handler::SEND_VIA_TIP_PATH, tip::MinTipLamports,
        transaction_handler::TransactionHandler,
    },
    yellowstone_jet_tpu_client::core::PACKET_DATA_SIZE,
};

// Every transaction jet's checks accept fits a request slot, before its policies.
const _: () = assert!(MAX_TRANSACTION_BYTES >= PACKET_DATA_SIZE);
const _: () = assert!(POLICIES_OFFSET >= PACKET_DATA_SIZE);

/// Bytes of response scratch [`IngressHandler::new`] needs: room for any JSON-RPC answer.
pub const RESPONSE_BYTES: usize = 64 * 1024;

/// The message of a busy answer, on both APIs.
const BUSY_MESSAGE: &str = "server busy, retry";

/// Why bytes that are not a transaction were refused, where jet prints wincode's error:
/// `agave-transaction-view` does not say what is wrong.
const MALFORMED_TRANSACTION: &str = "malformed transaction";

/// Why a transaction failing sanitize was refused, where jet names the check that failed.
const SANITIZE_FAILED: &str = "sanitize failed";

/// What the transaction HTTP thread needs from the rest of jet2.
pub struct IngressDeps<'a> {
    /// The producing end of the request link to the sender thread.
    pub requests: LinkProducer<'a, TxMeta>,
    /// Addresses a `/api/v1/send-via-tip` transaction may tip; [`None`] refuses every
    /// transaction sent there.
    pub tip_addresses: Option<TipAddresses>,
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
    /// Checks each transaction and publishes it on the request link.
    submitter: Submitter<'a>,
    /// Log the signature or body of a refused transaction instead of `[REDACTED]`.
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
    /// * `response` - Response scratch, at least [`RESPONSE_BYTES`] bytes, placed by the
    ///   plan at startup.
    ///
    /// # Returns
    ///
    /// The handler, with jet's `getVersion` answer already serialized and its decode buffer
    /// allocated.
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
        // Checked here rather than by `messages::write_policies` on the first transaction.
        assert!(
            deps.requests.slot_size() >= REQUEST_SLOT_SIZE as usize,
            "request slots are {} bytes, need {REQUEST_SLOT_SIZE}",
            deps.requests.slot_size()
        );
        let version_json = serde_json::to_string(&TransactionHandler::get_version())
            .expect("a struct of strings serializes");
        Self {
            submitter: Submitter::new(
                deps.requests,
                deps.tip_addresses,
                deps.min_tip_lamports,
                deps.fail_on_preflight,
            ),
            log_invalid_txn: deps.log_invalid_txn,
            version_json,
            response,
        }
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
