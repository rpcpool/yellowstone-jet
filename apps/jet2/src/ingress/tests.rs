//! End-to-end tests: an [`IngressHandler`] served by a `jet_http` server on a free port,
//! driven over TCP as a client would, with the request link read as the sender would.

use {
    super::{
        api::FORWARDING_POLICIES_HEADER,
        rpc::{
            JSONRPC_CONTENT_TYPES, JSONRPC_METHOD_NOT_ALLOWED, JSONRPC_OPENING_SCAN_BYTES,
            JSONRPC_UNSUPPORTED_CONTENT_TYPE,
        },
        *,
    },
    crate::{
        jsonrpc::{
            self, INVALID_PARAMS, INVALID_REQUEST, METHOD_NOT_FOUND, PARSE_ERROR, SERVER_BUSY,
        },
        link::slot_link::{LinkConsumer, leaked_slot_link},
        mem::region::Region,
        messages::{MAX_FORWARDING_POLICIES, REQUEST_SLOT_SIZE, RequestFields, RequestView},
        transaction::MAX_LEGACY_OR_V0_BYTES,
    },
    base64::{Engine as _, prelude::BASE64_STANDARD},
    jet_http::{Config, Server, ServerMemory, ServerParams},
    solana_hash::Hash,
    solana_keypair::Keypair,
    solana_message::{VersionedMessage, v0},
    solana_pubkey::Pubkey,
    solana_signer::Signer,
    solana_system_interface::instruction::{advance_nonce_account, transfer},
    solana_transaction::{Instruction, versioned::VersionedTransaction},
    solana_transaction_status_client_types::TransactionBinaryEncoding,
    std::{
        io::{BufRead, BufReader, Read, Write},
        net::{SocketAddr, TcpListener, TcpStream},
        thread,
        time::Duration,
    },
    uuid::Uuid,
    yellowstone_jet::http_tx_handler::SIMULATION_PERFORMED_HEADER,
};

const MIN_TIP_LAMPORTS: u64 = 1_000_000;

/// How an [`IngressHandler`] under test is set up.
struct Setup {
    slot_count: u32,
    tip_addresses: Option<TipAddresses>,
    min_tip_lamports: Arc<MinTipLamports>,
    fail_on_preflight: bool,
}

impl Default for Setup {
    fn default() -> Self {
        Self {
            slot_count: 4,
            tip_addresses: None,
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

/// A transaction the sender would pop: its fields, wire bytes and policies.
struct Popped {
    request: RequestFields,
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
        let request = RequestView::new(self.requests.slot_bytes(received.slot), &received);
        let popped = Popped {
            request: request.fields(),
            wire: request.wire().to_vec(),
            policies: request.policies().collect(),
        };
        self.requests.release(received.slot);
        Some(popped)
    }
}

/// Serves an [`IngressHandler`] on a free port, with a request link of
/// `setup.slot_count` slots, while `check` runs.
fn with_ingress(setup: Setup, check: impl FnOnce(SocketAddr, &mut Sender)) {
    let (requests, consumer) = leaked_slot_link::<TxMeta>(setup.slot_count, REQUEST_SLOT_SIZE);

    let mut response = vec![0u8; RESPONSE_BYTES];
    let handler = IngressHandler::new(
        IngressDeps {
            requests,
            tip_addresses: setup.tip_addresses,
            min_tip_lamports: setup.min_tip_lamports,
            fail_on_preflight: setup.fail_on_preflight,
            log_invalid_txn: true,
        },
        &mut response,
    );

    let server_params = ServerParams {
        max_connections: 4,
        connection_scratch_bytes: 32 * 1024,
    };
    let mut server_region = Region::map(server_params.footprint().unwrap()).unwrap();
    let memory = ServerMemory::format(server_region.bytes_mut(), &server_params).unwrap();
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
    let body = serde_json::json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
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

/// A transaction that parses but fails sanitize in jet and here: its header asks for
/// two signatures and it carries one.
fn unsanitary_transaction() -> VersionedTransaction {
    let mut transaction = any_transaction();
    let VersionedMessage::V0(message) = &mut transaction.message else {
        unreachable!("built as v0")
    };
    message.header.num_required_signatures = 2;
    assert!(
        transaction.sanitize().is_err(),
        "jet refuses it at sanitize"
    );
    transaction
}

/// jet's decoder's answer for `text`: its message, for JSON-RPC, and its error object
/// as the plain API prints it.
fn jet_decoder_error(text: &str, encoding: TransactionBinaryEncoding) -> (String, String) {
    let error = yellowstone_jet::solana::decode_and_deserialize::<VersionedTransaction>(
        text.to_owned(),
        encoding,
    )
    .unwrap_err();
    (
        error.message().to_owned(),
        format!("invalid parameters: {error}"),
    )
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
            popped.request,
            RequestFields {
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
        assert_eq!(popped.request.policy_count, 0);
        assert_eq!(popped.request.x_request_id, None);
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
        assert!(sender.pop().unwrap().request.durable_nonce);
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

        assert_eq!(sender.pop().unwrap().request.signature, first.signatures[0]);
        assert_eq!(send_base64(address, "/", &[], &second).status, 200);
        assert_eq!(
            sender.pop().unwrap().request.signature,
            second.signatures[0]
        );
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

        // Bad text, a quote that jet's message escapes, past the encoded limit, past a
        // packet once decoded: jet's decoder's message, word for word.
        let too_large = BASE64_STANDARD.encode([0u8; PACKET_DATA_SIZE + 1]);
        for (text, encoding, name) in [
            ("!!!", TransactionBinaryEncoding::Base64, "base64"),
            ("a\"b", TransactionBinaryEncoding::Base58, "base58"),
            (
                &"2".repeat(5595),
                TransactionBinaryEncoding::Base58,
                "base58",
            ),
            (&too_large, TransactionBinaryEncoding::Base64, "base64"),
        ] {
            let reply = rpc(
                address,
                "/",
                &[],
                "sendTransaction",
                serde_json::json!([text, {"encoding": name, "skipPreflight": true}]),
            );
            assert_eq!(
                rpc_error(&reply),
                (INVALID_PARAMS, jet_decoder_error(text, encoding).0),
                "{text:.20}"
            );
        }

        // Bytes that are not a transaction: jet's wording, without wincode's reason.
        let reply = rpc(
            address,
            "/",
            &[],
            "sendTransaction",
            serde_json::json!([BASE64_STANDARD.encode([0xFF; 64]), {"encoding": "base64"}]),
        );
        assert_eq!(
            rpc_error(&reply),
            (
                INVALID_PARAMS,
                "failed to deserialize solana_transaction::versioned::VersionedTransaction: \
                 malformed transaction"
                    .to_owned()
            )
        );
        assert!(sender.pop().is_none());
    });
}

#[test]
fn unsanitary_transactions_are_invalid() {
    with_ingress(Setup::default(), |address, sender| {
        let reply = send_base64(address, "/", &[], &unsanitary_transaction());
        assert_eq!(
            rpc_error(&reply),
            (
                INVALID_PARAMS,
                "invalid transaction: sanitize failed".to_owned()
            )
        );

        // jet parses a transaction without signatures and refuses it at sanitize; the
        // view refuses it as it parses.
        let mut unsigned = any_transaction();
        unsigned.signatures.clear();
        let (code, message) = rpc_error(&send_base64(address, "/", &[], &unsigned));
        assert_eq!(code, INVALID_PARAMS);
        assert!(message.ends_with(": malformed transaction"), "{message}");
        assert!(sender.pop().is_none());
    });
}

#[test]
fn refused_transactions_give_their_slot_back() {
    let setup = Setup {
        slot_count: 1,
        ..Setup::default()
    };
    with_ingress(setup, |address, sender| {
        let send = |data: String, skip_preflight: bool, path: &str| {
            rpc(
                address,
                path,
                &[],
                "sendTransaction",
                serde_json::json!([data, {"encoding": "base64", "skipPreflight": skip_preflight}]),
            )
        };
        // Refused at each step after the slot is claimed: decoding, parsing, the tip,
        // preflight, sanitize, too many policies, then the plain API's decoding.
        let refusals = [
            send("!!!".to_owned(), true, "/"),
            send(BASE64_STANDARD.encode([0xFF; 64]), true, "/"),
            send(base64(&any_transaction()), true, SEND_VIA_TIP_PATH),
            send(base64(&any_transaction()), false, "/"),
            send(base64(&unsanitary_transaction()), true, "/"),
            rpc(
                address,
                "/",
                &[],
                "sendTransaction",
                serde_json::json!([
                    base64(&any_transaction()),
                    {
                        "encoding": "base64",
                        "skipPreflight": true,
                        "forwardingPolicies": vec![Pubkey::new_unique().to_string(); 17],
                    },
                ]),
            ),
            call(
                address,
                "POST",
                "/api/v1/transactions?encoding=base64",
                &[],
                b"!!!",
            ),
        ];
        for reply in refusals {
            assert_ne!(reply.status, 503, "{}", reply.text());
            // JSON-RPC refusals are 200s with an error object; the plain API's are 400s.
            if reply.status == 200 {
                assert!(reply.json().get("error").is_some());
            }
        }
        // The one slot is free again.
        let transaction = any_transaction();
        assert_eq!(send_base64(address, "/", &[], &transaction).status, 200);
        assert_eq!(sender.pop().unwrap().wire, wire(&transaction));
    });
}

#[test]
fn a_full_link_answers_busy_only_for_a_transaction_that_passes_every_check() {
    let setup = Setup {
        slot_count: 1,
        ..Setup::default()
    };
    with_ingress(setup, |address, sender| {
        let first = any_transaction();
        assert_eq!(send_base64(address, "/", &[], &first).status, 200);

        // The link is full: what is refused is still told why, on every path.
        let reply = rpc(
            address,
            "/",
            &[],
            "sendTransaction",
            serde_json::json!(["!!!", {"encoding": "base64"}]),
        );
        assert_eq!(reply.status, 200);
        assert_eq!(rpc_error(&reply).0, INVALID_PARAMS);
        let reply = call(
            address,
            "POST",
            "/api/v1/transactions?encoding=base64",
            &[],
            b"!!!",
        );
        assert_eq!(reply.status, 400);
        let reply = call(
            address,
            "POST",
            API_TRANSACTIONS_PATH,
            &[OCTET_STREAM],
            &[0xFF; 64],
        );
        assert_eq!(reply.status, 400);

        // A valid transaction is busy, on every path.
        let second = any_transaction();
        let reply = send_base64(address, "/", &[], &second);
        assert_eq!(reply.status, 503);
        assert_eq!(rpc_error(&reply), (SERVER_BUSY, BUSY_MESSAGE.to_owned()));
        let reply = call(
            address,
            "POST",
            "/api/v1/transactions?encoding=base64",
            &[],
            base64(&second).as_bytes(),
        );
        assert_eq!((reply.status, reply.text()), (503, BUSY_MESSAGE));
        let reply = call(
            address,
            "POST",
            API_TRANSACTIONS_PATH,
            &[OCTET_STREAM],
            &wire(&second),
        );
        assert_eq!((reply.status, reply.text()), (503, BUSY_MESSAGE));

        assert_eq!(sender.pop().unwrap().request.signature, first.signatures[0]);
        assert!(sender.pop().is_none());
    });
}

#[test]
fn bytes_after_the_transaction_are_never_sent() {
    with_ingress(Setup::default(), |address, sender| {
        let transaction = any_transaction();
        let mut padded = wire(&transaction);
        padded.extend_from_slice(&[0xAB; 10]);
        let padded_base64 = BASE64_STANDARD.encode(&padded);

        // JSON-RPC: jet sends the transaction serialized again, without them, as jet2 does
        // on every path.
        let reply = rpc(
            address,
            "/",
            &[],
            "sendTransaction",
            serde_json::json!([padded_base64, {"encoding": "base64", "skipPreflight": true}]),
        );
        assert_eq!(reply.status, 200);
        assert_eq!(sender.pop().unwrap().wire, wire(&transaction));

        // The plain API, where jet sends what it decoded, or the body, as it is.
        let reply = call(
            address,
            "POST",
            "/api/v1/transactions?encoding=base64",
            &[],
            padded_base64.as_bytes(),
        );
        assert_eq!(reply.status, 200);
        assert_eq!(sender.pop().unwrap().wire, wire(&transaction));
        let reply = call(
            address,
            "POST",
            API_TRANSACTIONS_PATH,
            &[OCTET_STREAM],
            &padded,
        );
        assert_eq!(reply.status, 200);
        assert_eq!(sender.pop().unwrap().wire, wire(&transaction));
    });
}

/// A signed v0 transaction of exactly `wire_bytes` bytes on the wire: one instruction
/// whose data fills the rest.
fn transaction_of_size(wire_bytes: usize) -> VersionedTransaction {
    let payer = Keypair::new();
    let program = Pubkey::new_unique();
    let build = |data_bytes: usize| {
        let instruction = Instruction::new_with_bytes(program, &vec![0xEE; data_bytes], vec![]);
        let message =
            v0::Message::try_compile(&payer.pubkey(), &[instruction], &[], Hash::new_unique())
                .unwrap();
        VersionedTransaction::try_new(VersionedMessage::V0(message), &[&payer]).unwrap()
    };
    let empty_bytes = wire(&build(0)).len();
    // Data of 128 bytes or more takes a second short-vec length byte, so the first try
    // can be one over.
    let mut data_bytes = wire_bytes - empty_bytes;
    loop {
        let transaction = build(data_bytes);
        let size = wire(&transaction).len();
        if size == wire_bytes {
            return transaction;
        }
        assert_eq!(size, wire_bytes + 1);
        data_bytes -= 1;
    }
}

/// The refusal of a legacy or v0 transaction of `size` bytes.
fn oversized_message(size: usize) -> String {
    format!(
        "invalid transaction: transaction size {size} exceeds maximum allowed size of 1232 \
         bytes for legacy and v0 transactions"
    )
}

#[test]
fn legacy_and_v0_transactions_up_to_1232_bytes_are_accepted_on_every_path() {
    with_ingress(Setup::default(), |address, sender| {
        let transaction = transaction_of_size(1232);
        let signature = transaction.signatures[0].to_string();

        let reply = send_base64(address, "/", &[], &transaction);
        assert_eq!(reply.json()["result"], signature);
        assert_eq!(sender.pop().unwrap().wire, wire(&transaction));

        let reply = call(
            address,
            "POST",
            "/api/v1/transactions?encoding=base64",
            &[],
            base64(&transaction).as_bytes(),
        );
        assert_eq!(reply.status, 200, "{}", reply.text());
        assert_eq!(sender.pop().unwrap().wire, wire(&transaction));

        let reply = call(
            address,
            "POST",
            API_TRANSACTIONS_PATH,
            &[OCTET_STREAM],
            &wire(&transaction),
        );
        assert_eq!(reply.status, 200, "{}", reply.text());
        assert_eq!(sender.pop().unwrap().wire, wire(&transaction));
    });
}

#[test]
fn legacy_and_v0_transactions_over_1232_bytes_are_refused_on_every_path() {
    with_ingress(Setup::default(), |address, sender| {
        // One byte over agave's limit, well under jet's 4096.
        let transaction = transaction_of_size(1233);

        let reply = send_base64(address, "/", &[], &transaction);
        assert_eq!(rpc_error(&reply), (INVALID_PARAMS, oversized_message(1233)));

        let reply = call(
            address,
            "POST",
            "/api/v1/transactions?encoding=base64",
            &[],
            base64(&transaction).as_bytes(),
        );
        assert_eq!(
            (reply.status, reply.text()),
            (400, oversized_message(1233).as_str())
        );

        let reply = call(
            address,
            "POST",
            API_TRANSACTIONS_PATH,
            &[OCTET_STREAM],
            &wire(&transaction),
        );
        assert_eq!(
            (reply.status, reply.text()),
            (400, oversized_message(1233).as_str())
        );
        assert!(sender.pop().is_none());
    });
}

#[test]
fn too_many_keys_for_1232_bytes_are_refused_as_too_large_not_malformed() {
    with_ingress(Setup::default(), |address, sender| {
        // 40 transfers to distinct accounts: 42 static keys, more than 1232 bytes hold,
        // which the view would refuse as malformed.
        let payer = Keypair::new();
        let transfers: Vec<_> = (0..40)
            .map(|_| transfer(&payer.pubkey(), &Pubkey::new_unique(), 1))
            .collect();
        let message =
            v0::Message::try_compile(&payer.pubkey(), &transfers, &[], Hash::new_unique()).unwrap();
        let transaction =
            VersionedTransaction::try_new(VersionedMessage::V0(message), &[&payer]).unwrap();
        let size = wire(&transaction).len();
        assert!(size > 1232 && size <= PACKET_DATA_SIZE, "{size}");

        let reply = send_base64(address, "/", &[], &transaction);
        assert_eq!(rpc_error(&reply), (INVALID_PARAMS, oversized_message(size)));
        assert!(sender.pop().is_none());
    });
}

#[test]
fn trailing_bytes_count_toward_the_1232_byte_limit() {
    with_ingress(Setup::default(), |address, sender| {
        // A small transaction, padded to one byte over: the body or the decoded text is
        // measured as jet measures its own limit, though only the transaction would be
        // sent.
        let transaction = any_transaction();
        let mut padded = wire(&transaction);
        padded.resize(1233, 0xAB);

        let reply = call(
            address,
            "POST",
            API_TRANSACTIONS_PATH,
            &[OCTET_STREAM],
            &padded,
        );
        assert_eq!(
            (reply.status, reply.text()),
            (400, oversized_message(1233).as_str())
        );

        let reply = rpc(
            address,
            "/",
            &[],
            "sendTransaction",
            serde_json::json!([
                BASE64_STANDARD.encode(&padded),
                {"encoding": "base64", "skipPreflight": true},
            ]),
        );
        assert_eq!(rpc_error(&reply), (INVALID_PARAMS, oversized_message(1233)));
        assert!(sender.pop().is_none());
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
            usize::from(sender.pop().unwrap().request.policy_count),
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
        tip_addresses: Some(TipAddresses::parse(&tip.to_string()).unwrap()),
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
        let meta = sender.pop().unwrap().request;
        assert_eq!(meta.x_request_id, Some(request_id));
        assert_eq!(meta.x_subscription_id, None);
    });
}

#[test]
fn send_via_tip_refuses_missing_or_small_tips_and_follows_the_minimum() {
    let tip = Pubkey::new_unique();
    let min_tip_lamports = Arc::new(MinTipLamports::new(MIN_TIP_LAMPORTS));
    let setup = Setup {
        tip_addresses: Some(TipAddresses::parse(&tip.to_string()).unwrap()),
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
        assert_eq!(popped.request.signature, transaction.signatures[0]);
        assert_eq!(popped.request.x_request_id, Some(request_id));
        assert_eq!(popped.request.x_subscription_id, Some(subscription_id));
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
        assert_eq!(
            garbage.text(),
            "invalid parameters: failed to deserialize transaction: malformed transaction"
        );
        assert!(sender.pop().is_none());
    });
}

#[test]
fn api_raw_body_of_exactly_the_limit_is_accepted() {
    with_ingress(Setup::default(), |address, sender| {
        // The limit is on the body, bytes after the transaction included: pad a v0
        // transaction to agave's limit for it. One past is
        // `trailing_bytes_count_toward_the_1232_byte_limit`.
        let transaction = any_transaction();
        let mut body = wire(&transaction);
        body.resize(MAX_LEGACY_OR_V0_BYTES, 0);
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
        // Only the transaction is sent.
        assert_eq!(sender.pop().unwrap().wire, wire(&transaction));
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
        // jet prints its decoder's error object as it is, word for word.
        assert_eq!(
            reply.text(),
            jet_decoder_error("!!!", TransactionBinaryEncoding::Base64).1
        );
        // A quote in jet's message is escaped in the object's `Debug`.
        let reply = call(address, "POST", API_TRANSACTIONS_PATH, &[], b"a\"b");
        assert_eq!(
            reply.text(),
            jet_decoder_error("a\"b", TransactionBinaryEncoding::Base58).1
        );
        // Bytes that are not a transaction: jet's wording, without wincode's reason.
        let reply = call(
            address,
            "POST",
            "/api/v1/transactions?encoding=base64",
            &[],
            BASE64_STANDARD.encode([0xFF; 64]).as_bytes(),
        );
        assert_eq!(
            reply.text(),
            "invalid parameters: ErrorObject { code: InvalidParams, message: \"failed to \
             deserialize solana_transaction::versioned::VersionedTransaction: malformed \
             transaction\", data: None }"
        );

        let raw = wire(&unsanitary_transaction());
        let reply = call(
            address,
            "POST",
            API_TRANSACTIONS_PATH,
            &[OCTET_STREAM],
            &raw,
        );
        let encoded = BASE64_STANDARD.encode(&raw);
        let encoded_reply = call(
            address,
            "POST",
            "/api/v1/transactions?encoding=base64",
            &[],
            encoded.as_bytes(),
        );
        for reply in [reply, encoded_reply] {
            assert_eq!(
                (reply.status, reply.text()),
                (400, "invalid transaction: sanitize failed")
            );
        }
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

#[test]
#[should_panic(expected = "request slots are 1024 bytes")]
fn request_slots_smaller_than_a_request_panic() {
    let (requests, _consumer) = leaked_slot_link::<TxMeta>(1, 1024);
    let mut response = vec![0u8; RESPONSE_BYTES];
    let _ = IngressHandler::new(
        IngressDeps {
            requests,
            tip_addresses: None,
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
    let (requests, _consumer) = leaked_slot_link::<TxMeta>(1, REQUEST_SLOT_SIZE);
    let mut response = [0u8; 10];
    let _ = IngressHandler::new(
        IngressDeps {
            requests,
            tip_addresses: None,
            min_tip_lamports: Arc::new(MinTipLamports::new(0)),
            fail_on_preflight: true,
            log_invalid_txn: false,
        },
        &mut response,
    );
}
