//! End-to-end tests of the client: against this crate's server, against scripted TCP peers for
//! framing and failures, and against a rustls server for TLS.

mod common;

use {
    common::{IO_TIMEOUT, TestServer},
    jet_http::{
        Config, ServerParams,
        client::{
            Client, ClientConfig, ClientConfigError, ClientError, ClientMemory, ClientParams,
            Endpoint, RequestError, RequestId, SendError,
        },
    },
    rustls::{
        RootCertStore, ServerConfig, ServerConnection, StreamOwned,
        pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer},
    },
    std::{
        io::{self, Read, Write},
        net::{SocketAddr, TcpListener, TcpStream},
        sync::{Arc, mpsc},
        thread::{self, JoinHandle},
        time::{Duration, Instant},
    },
};

const PARAMS: ClientParams = ClientParams {
    max_connections: 4,
    request_bytes: 64 * 1024,
    response_bytes: 16 * 1024,
};

/// Formats `params` in a leaked region, as a caller would from its own allocation.
fn memory(params: &ClientParams) -> ClientMemory<'static> {
    let footprint = params.footprint().unwrap();
    let allocation = vec![0u8; footprint + ClientParams::ALIGNMENT].leak();
    let offset = allocation.as_ptr().align_offset(ClientParams::ALIGNMENT);
    ClientMemory::format(&mut allocation[offset..offset + footprint], params).unwrap()
}

fn plain_client(address: SocketAddr, config: ClientConfig) -> Client<'static> {
    let endpoint = Endpoint::plain("127.0.0.1", address.port()).unwrap();
    Client::new(endpoint, config, memory(&PARAMS)).unwrap()
}

/// A completed request, copied out of the callback.
#[derive(Debug)]
struct Outcome {
    request_id: RequestId,
    result: Result<Reply, RequestError>,
}

#[derive(Debug)]
struct Reply {
    status: u16,
    headers: Vec<(String, Vec<u8>)>,
    body: Vec<u8>,
}

impl Reply {
    fn header(&self, name: &str) -> Option<&[u8]> {
        self.headers
            .iter()
            .find(|(header, _)| header.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_slice())
    }
}

impl Outcome {
    fn reply(self) -> Reply {
        self.result.expect("the request succeeded")
    }

    fn error(self) -> RequestError {
        self.result.expect_err("the request failed")
    }
}

/// Polls until `count` requests completed; panics after [`IO_TIMEOUT`].
fn wait_for(client: &mut Client<'_>, count: usize) -> Vec<Outcome> {
    let deadline = Instant::now() + IO_TIMEOUT;
    let mut outcomes = Vec::new();
    while outcomes.len() < count {
        assert!(
            Instant::now() < deadline,
            "only {} of {count} completed",
            outcomes.len()
        );
        client
            .poll(Duration::from_millis(50), |completion| {
                outcomes.push(Outcome {
                    request_id: completion.request_id,
                    result: completion.result.map(|response| Reply {
                        status: response.status(),
                        headers: response
                            .headers()
                            .map(|(name, value)| (name.to_owned(), value.to_vec()))
                            .collect(),
                        body: response.body().to_vec(),
                    }),
                });
            })
            .unwrap();
    }
    outcomes
}

fn wait_one(client: &mut Client<'_>) -> Outcome {
    wait_for(client, 1).pop().unwrap()
}

/// Polls for `duration`, expecting no completion.
fn poll_for(client: &mut Client<'_>, duration: Duration) {
    let deadline = Instant::now() + duration;
    while Instant::now() < deadline {
        client
            .poll(Duration::from_millis(10), |completion| {
                panic!("unexpected completion {:?}", completion.request_id)
            })
            .unwrap();
    }
}

fn post(client: &mut Client<'_>, target: &str, body: &[u8]) -> RequestId {
    client.request("POST", target).unwrap().send(body).unwrap()
}

// ---- Scripted peers ----

/// A request as a peer read it: the head as text, then the body.
struct ReceivedRequest {
    head: String,
    body: Vec<u8>,
}

/// Reads one request; `None` if the client closed first.
fn read_request(stream: &mut impl Read) -> Option<ReceivedRequest> {
    let mut bytes = Vec::new();
    let mut chunk = [0u8; 4096];
    let head_end = loop {
        if let Some(position) = bytes.windows(4).position(|window| window == b"\r\n\r\n") {
            break position + 4;
        }
        match stream.read(&mut chunk) {
            Ok(0) | Err(_) => return None,
            Ok(read) => bytes.extend_from_slice(&chunk[..read]),
        }
    };
    let head = String::from_utf8(bytes[..head_end].to_vec()).unwrap();
    let body_len = head
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().unwrap())
        })
        .unwrap_or(0);
    while bytes.len() < head_end + body_len {
        match stream.read(&mut chunk) {
            Ok(0) | Err(_) => return None,
            Ok(read) => bytes.extend_from_slice(&chunk[..read]),
        }
    }
    Some(ReceivedRequest {
        head,
        body: bytes[head_end..].to_vec(),
    })
}

/// Runs `script` on a listener of its own thread; returns the listener's address.
fn peer(script: impl FnOnce(TcpListener) + Send + 'static) -> (SocketAddr, JoinHandle<()>) {
    peer_on("127.0.0.1", script)
}

/// [`peer`], listening on `ip`.
fn peer_on(
    ip: &str,
    script: impl FnOnce(TcpListener) + Send + 'static,
) -> (SocketAddr, JoinHandle<()>) {
    let listener = TcpListener::bind((ip, 0)).unwrap();
    let address = listener.local_addr().unwrap();
    (address, thread::spawn(move || script(listener)))
}

fn accept(listener: &TcpListener) -> TcpStream {
    let (stream, _) = listener.accept().unwrap();
    stream.set_read_timeout(Some(IO_TIMEOUT)).unwrap();
    stream
}

/// A peer that answers each request on one connection with `reply`, `count` times.
fn answer(stream: &mut TcpStream, reply: &[u8]) -> ReceivedRequest {
    let request = read_request(stream).expect("a request");
    stream.write_all(reply).unwrap();
    request
}

const OK: &[u8] = b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok";

// ---- Against this crate's server ----

#[test]
fn post_body_reaches_the_server_and_its_reply_comes_back() {
    let server = TestServer::start(Config::default());
    let mut client = plain_client(server.address, ClientConfig::default());
    let request_id = post(&mut client, "/echo", b"payload");
    let outcome = wait_one(&mut client);
    assert_eq!(outcome.request_id, request_id);
    let reply = outcome.reply();
    assert_eq!(reply.status, 200);
    assert_eq!(reply.body, b"payload");
    assert_eq!(reply.header("x-method"), Some(&b"POST"[..]));
    assert_eq!(client.in_flight_count(), 0);
}

#[test]
fn a_status_code_is_not_an_error() {
    let server = TestServer::start(Config::default());
    let mut client = plain_client(server.address, ClientConfig::default());
    client
        .request("GET", "/missing")
        .unwrap()
        .send(b"")
        .unwrap();
    assert_eq!(wait_one(&mut client).reply().status, 404);
}

#[test]
fn every_connection_carries_a_request_at_once_and_the_next_waits() {
    let server = TestServer::start(Config::default());
    let mut client = plain_client(server.address, ClientConfig::default());
    for round in 0..3 {
        let mut sent = Vec::new();
        for connection_index in 0..PARAMS.max_connections {
            let body = format!("round {round} request {connection_index}");
            sent.push((post(&mut client, "/echo", body.as_bytes()), body));
        }
        assert_eq!(client.in_flight_count(), PARAMS.max_connections);
        assert!(client.request("POST", "/echo").is_none());
        let outcomes = wait_for(&mut client, PARAMS.max_connections);
        for (request_id, body) in sent {
            let outcome = outcomes
                .iter()
                .find(|outcome| outcome.request_id == request_id)
                .unwrap();
            let reply = outcome.result.as_ref().unwrap();
            assert_eq!(reply.body, body.as_bytes());
        }
    }
}

#[test]
fn head_response_has_no_body_and_the_connection_stays_in_step() {
    let server = TestServer::start(Config::default());
    let mut client = plain_client(server.address, ClientConfig::default());
    client.request("HEAD", "/hello").unwrap().send(b"").unwrap();
    let reply = wait_one(&mut client).reply();
    assert_eq!(reply.status, 200);
    assert_eq!(reply.header("content-length"), Some(&b"5"[..]));
    assert!(reply.body.is_empty());
    client.request("GET", "/hello").unwrap().send(b"").unwrap();
    assert_eq!(wait_one(&mut client).reply().body, b"hello");
}

#[test]
fn a_response_that_fills_the_buffer_fits_and_one_past_it_fails() {
    // A 32 KiB send buffer, so the server can send more than the client's 16 KiB.
    let server_params = ServerParams {
        connection_scratch_bytes: 64 * 1024,
        ..common::TEST_LAYOUT
    };
    let server = TestServer::start_with(Config::default(), &server_params, common::Routes);
    let mut client = plain_client(server.address, ClientConfig::default());
    // The server's head for `/big` is under 200 bytes.
    let fits = PARAMS.response_bytes - 200;
    client
        .request("GET", &format!("/big?n={fits}"))
        .unwrap()
        .send(b"")
        .unwrap();
    assert_eq!(wait_one(&mut client).reply().body, common::pattern(fits));
    client
        .request("GET", &format!("/big?n={}", PARAMS.response_bytes))
        .unwrap()
        .send(b"")
        .unwrap();
    assert!(matches!(
        wait_one(&mut client).error(),
        RequestError::ResponseTooLarge
    ));
}

#[test]
fn a_body_of_exactly_the_capacity_is_sent() {
    let params = ClientParams {
        request_bytes: 8 * 1024,
        ..PARAMS
    };
    let server = TestServer::start(Config::default());
    let endpoint = Endpoint::plain("127.0.0.1", server.address.port()).unwrap();
    let mut client = Client::new(endpoint, ClientConfig::default(), memory(&params)).unwrap();
    let writer = client.request("POST", "/echo").unwrap();
    let capacity = writer.body_capacity();
    assert_eq!(
        capacity,
        params.request_bytes - ClientConfig::default().max_head_bytes
    );
    let body = common::pattern(capacity);
    writer.send(&body).unwrap();
    assert_eq!(wait_one(&mut client).reply().body, body);
}

// ---- The request on the wire ----

#[test]
fn the_head_carries_host_the_callers_headers_and_content_length() {
    let (address, peer) = peer(|listener| {
        let port = listener.local_addr().unwrap().port();
        let mut stream = accept(&listener);
        let post = answer(&mut stream, OK);
        assert_eq!(
            post.head,
            format!(
                "POST /insert?x=1 HTTP/1.1\r\nhost: localhost:{port}\r\nx-probe: a b\r\n\
                 content-length: 5\r\n\r\n"
            )
        );
        assert_eq!(post.body, b"hello");
        let get = answer(&mut stream, OK);
        assert_eq!(
            get.head,
            format!("GET / HTTP/1.1\r\nhost: localhost:{port}\r\n\r\n")
        );
        let empty_post = answer(&mut stream, OK);
        assert_eq!(
            empty_post.head,
            format!("POST / HTTP/1.1\r\nhost: localhost:{port}\r\ncontent-length: 0\r\n\r\n")
        );
    });
    // `localhost` may resolve to `::1` first, where nothing listens: the client moves on to
    // `127.0.0.1`.
    let endpoint = Endpoint::plain("localhost", address.port()).unwrap();
    let mut client = Client::new(endpoint, ClientConfig::default(), memory(&PARAMS)).unwrap();
    client
        .request("POST", "/insert?x=1")
        .unwrap()
        .header("x-probe", "a b")
        .send(b"hello")
        .unwrap();
    wait_one(&mut client).reply();
    client.request("GET", "/").unwrap().send(b"").unwrap();
    wait_one(&mut client).reply();
    client.request("POST", "/").unwrap().send(b"").unwrap();
    wait_one(&mut client).reply();
    peer.join().unwrap();
}

#[test]
fn send_with_encodes_the_body_in_place() {
    let (address, peer) = peer(|listener| {
        let request = answer(&mut accept(&listener), OK);
        assert!(request.head.contains("content-length: 3\r\n"));
        assert_eq!(request.body, b"abc");
    });
    let mut client = plain_client(address, ClientConfig::default());
    client
        .request("POST", "/")
        .unwrap()
        .send_with(|body| {
            body[..3].copy_from_slice(b"abc");
            3
        })
        .unwrap();
    wait_one(&mut client).reply();
    peer.join().unwrap();
}

#[test]
#[should_panic(expected = "`fill` wrote")]
fn send_with_panics_when_fill_claims_more_than_it_was_given() {
    let address: SocketAddr = "127.0.0.1:9".parse().unwrap();
    let mut client = plain_client(address, ClientConfig::default());
    let _ = client
        .request("POST", "/")
        .unwrap()
        .send_with(|body| body.len() + 1);
}

#[test]
fn request_ids_increase_from_zero() {
    let server = TestServer::start(Config::default());
    let mut client = plain_client(server.address, ClientConfig::default());
    for expected in 0..3 {
        let request_id = post(&mut client, "/echo", b"x");
        assert_eq!(request_id.get(), expected);
        wait_one(&mut client).reply();
    }
}

// ---- Requests refused before sending ----

#[test]
fn each_invalid_request_is_refused_and_leaves_the_connection_free() {
    let address: SocketAddr = "127.0.0.1:9".parse().unwrap();
    let mut client = plain_client(address, ClientConfig::default());
    let long_value = "v".repeat(ClientConfig::default().max_head_bytes);
    let cases: [(&str, &str, &str, &str, SendError); 9] = [
        ("", "/", "x", "y", SendError::InvalidMethod),
        ("GE T", "/", "x", "y", SendError::InvalidMethod),
        ("GET", "", "x", "y", SendError::InvalidTarget),
        ("GET", "/a b", "x", "y", SendError::InvalidTarget),
        ("GET", "/", "x y", "y", SendError::InvalidHeader),
        ("GET", "/", "", "y", SendError::InvalidHeader),
        ("GET", "/", "x", "a\r\nb", SendError::InvalidHeader),
        ("GET", "/", "Content-Length", "1", SendError::ReservedHeader),
        ("GET", "/", "x", &long_value, SendError::HeadTooLarge),
    ];
    for (method, target, name, value, error) in cases {
        let result = client
            .request(method, target)
            .unwrap()
            .header(name, value)
            .send(b"");
        assert_eq!(result, Err(error), "{method:?} {target:?} {name:?}");
    }
    for reserved in ["host", "TRANSFER-ENCODING"] {
        let result = client
            .request("GET", "/")
            .unwrap()
            .header(reserved, "x")
            .send(b"");
        assert_eq!(result, Err(SendError::ReservedHeader));
    }
    let writer = client.request("POST", "/").unwrap();
    let capacity = writer.body_capacity();
    assert_eq!(
        writer.send(&vec![0; capacity + 1]),
        Err(SendError::BodyTooLarge {
            body_bytes: capacity + 1,
            capacity,
        })
    );
    assert_eq!(client.in_flight_count(), 0);
    // Every connection is still free.
    for _ in 0..PARAMS.max_connections {
        assert!(client.request("GET", "/").is_some());
    }
}

#[test]
fn new_refuses_a_config_that_does_not_fit_the_memory() {
    let config = ClientConfig {
        max_head_bytes: PARAMS.request_bytes + 1,
        ..ClientConfig::default()
    };
    let endpoint = Endpoint::plain("127.0.0.1", 9).unwrap();
    let result = Client::new(endpoint, config, memory(&PARAMS));
    assert!(matches!(
        result,
        Err(ClientError::Config(
            ClientConfigError::HeadExceedsRequestBuffer { .. }
        ))
    ));
}

// ---- Response framing ----

#[test]
fn a_chunked_response_split_across_writes_is_decoded() {
    let (address, peer) = peer(|listener| {
        let mut stream = accept(&listener);
        read_request(&mut stream).unwrap();
        let parts: [&[u8]; 5] = [
            b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n",
            b"5\r\nhel",
            b"lo\r\n6;ext=1\r\n world\r\n",
            b"0\r\nx-trailer: 1\r\n",
            b"\r\n",
        ];
        for part in parts {
            stream.write_all(part).unwrap();
            thread::sleep(Duration::from_millis(5));
        }
        // Kept alive: the next request arrives on the same connection.
        answer(&mut stream, OK);
    });
    let mut client = plain_client(address, ClientConfig::default());
    client.request("GET", "/").unwrap().send(b"").unwrap();
    assert_eq!(wait_one(&mut client).reply().body, b"hello world");
    client.request("GET", "/").unwrap().send(b"").unwrap();
    assert_eq!(wait_one(&mut client).reply().body, b"ok");
    peer.join().unwrap();
}

#[test]
fn a_body_without_length_runs_to_the_close() {
    let (address, peer) = peer(|listener| {
        let mut stream = accept(&listener);
        answer(&mut stream, b"HTTP/1.1 200 OK\r\n\r\nall of it");
    });
    let mut client = plain_client(address, ClientConfig::default());
    client.request("GET", "/").unwrap().send(b"").unwrap();
    assert_eq!(wait_one(&mut client).reply().body, b"all of it");
    peer.join().unwrap();
}

#[test]
fn an_interim_response_is_skipped() {
    let (address, peer) = peer(|listener| {
        answer(
            &mut accept(&listener),
            b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 201 Created\r\ncontent-length: 0\r\n\r\n",
        );
    });
    let mut client = plain_client(address, ClientConfig::default());
    post(&mut client, "/", b"x");
    let reply = wait_one(&mut client).reply();
    assert_eq!(reply.status, 201);
    assert!(reply.body.is_empty());
    peer.join().unwrap();
}

// ---- Connection reuse ----

#[test]
fn keep_alive_sends_every_request_on_one_connection() {
    let (address, peer) = peer(|listener| {
        let mut stream = accept(&listener);
        for _ in 0..3 {
            answer(&mut stream, OK);
        }
        listener.set_nonblocking(true).unwrap();
        let second = listener.accept().map(|_| ()).map_err(|error| error.kind());
        assert_eq!(second, Err(io::ErrorKind::WouldBlock));
    });
    let mut client = plain_client(address, ClientConfig::default());
    for _ in 0..3 {
        post(&mut client, "/", b"x");
        wait_one(&mut client).reply();
    }
    peer.join().unwrap();
}

#[test]
fn connection_close_makes_the_next_request_open_a_new_connection() {
    let (address, peer) = peer(|listener| {
        let mut first = accept(&listener);
        answer(
            &mut first,
            b"HTTP/1.1 200 OK\r\nconnection: close\r\ncontent-length: 1\r\n\r\na",
        );
        drop(first);
        answer(&mut accept(&listener), OK);
    });
    let mut client = plain_client(address, ClientConfig::default());
    post(&mut client, "/", b"x");
    assert_eq!(wait_one(&mut client).reply().body, b"a");
    post(&mut client, "/", b"x");
    assert_eq!(wait_one(&mut client).reply().body, b"ok");
    peer.join().unwrap();
}

#[test]
fn an_idle_connection_the_server_closed_is_not_reused() {
    let (address, peer) = peer(|listener| {
        let mut first = accept(&listener);
        answer(&mut first, OK);
        drop(first);
        answer(&mut accept(&listener), OK);
    });
    let mut client = plain_client(address, ClientConfig::default());
    post(&mut client, "/", b"x");
    wait_one(&mut client).reply();
    // Long enough for the server's close to arrive and be read.
    poll_for(&mut client, Duration::from_millis(100));
    post(&mut client, "/", b"x");
    assert_eq!(wait_one(&mut client).reply().body, b"ok");
    peer.join().unwrap();
}

#[test]
fn an_idle_connection_is_closed_after_the_idle_timeout() {
    let (address, peer) = peer(|listener| {
        let mut stream = accept(&listener);
        answer(&mut stream, OK);
        let started = Instant::now();
        let mut byte = [0u8; 1];
        assert_eq!(stream.read(&mut byte).unwrap(), 0, "the client closed");
        assert!(started.elapsed() < IO_TIMEOUT);
    });
    let config = ClientConfig {
        idle_timeout: Duration::from_millis(50),
        ..ClientConfig::default()
    };
    let mut client = plain_client(address, config);
    post(&mut client, "/", b"x");
    wait_one(&mut client).reply();
    let deadline = Instant::now() + IO_TIMEOUT;
    while !peer.is_finished() {
        assert!(Instant::now() < deadline);
        client
            .poll(Duration::from_millis(10), |_| unreachable!())
            .unwrap();
    }
    peer.join().unwrap();
}

// ---- Failures ----

#[test]
fn a_refused_connection_fails_with_connect() {
    let address = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let mut client = plain_client(address, ClientConfig::default());
    post(&mut client, "/", b"x");
    assert!(matches!(
        wait_one(&mut client).error(),
        RequestError::Connect(_)
    ));
    assert_eq!(client.in_flight_count(), 0);
}

#[test]
fn a_silent_server_times_out_and_frees_the_connection() {
    let (release, released) = mpsc::channel::<()>();
    let (address, peer) = peer(move |listener| {
        let mut stream = accept(&listener);
        read_request(&mut stream).unwrap();
        let _ = released.recv_timeout(IO_TIMEOUT);
    });
    let config = ClientConfig {
        request_timeout: Duration::from_millis(100),
        ..ClientConfig::default()
    };
    let mut client = plain_client(address, config);
    let started = Instant::now();
    post(&mut client, "/", b"x");
    assert!(matches!(
        wait_one(&mut client).error(),
        RequestError::TimedOut
    ));
    assert!(started.elapsed() >= Duration::from_millis(100));
    assert_eq!(client.in_flight_count(), 0);
    release.send(()).unwrap();
    peer.join().unwrap();
}

#[test]
fn a_close_before_any_response_byte_is_connection_closed() {
    let (address, peer) = peer(|listener| {
        let mut stream = accept(&listener);
        read_request(&mut stream).unwrap();
    });
    let mut client = plain_client(address, ClientConfig::default());
    post(&mut client, "/", b"x");
    assert!(matches!(
        wait_one(&mut client).error(),
        RequestError::ConnectionClosed
    ));
    peer.join().unwrap();
}

#[test]
fn a_close_partway_through_the_body_is_truncated() {
    let (address, peer) = peer(|listener| {
        answer(
            &mut accept(&listener),
            b"HTTP/1.1 200 OK\r\ncontent-length: 10\r\n\r\nabc",
        );
    });
    let mut client = plain_client(address, ClientConfig::default());
    post(&mut client, "/", b"x");
    assert!(matches!(
        wait_one(&mut client).error(),
        RequestError::Truncated
    ));
    peer.join().unwrap();
}

#[test]
fn a_response_that_is_not_http_is_malformed() {
    let (address, peer) = peer(|listener| {
        let mut stream = accept(&listener);
        answer(&mut stream, b"SSH-2.0-OpenSSH\r\n\r\n");
        // Held open: the client must refuse the bytes without waiting for a close.
        let _ = read_request(&mut stream);
    });
    let mut client = plain_client(address, ClientConfig::default());
    post(&mut client, "/", b"x");
    assert!(matches!(
        wait_one(&mut client).error(),
        RequestError::Malformed(_)
    ));
    peer.join().unwrap();
}

#[test]
fn a_switching_protocols_response_is_malformed() {
    let (address, peer) = peer(|listener| {
        answer(
            &mut accept(&listener),
            b"HTTP/1.1 101 Switching Protocols\r\nupgrade: websocket\r\n\r\n",
        );
    });
    let mut client = plain_client(address, ClientConfig::default());
    post(&mut client, "/", b"x");
    assert!(matches!(
        wait_one(&mut client).error(),
        RequestError::Malformed(_)
    ));
    peer.join().unwrap();
}

// ---- TLS ----

const CA: &[u8] = include_bytes!("tls/ca.der");
const SERVER_CERT: &[u8] = include_bytes!("tls/server.der");
const SERVER_KEY: &[u8] = include_bytes!("tls/server.key.der");

fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::aws_lc_rs::default_provider())
}

/// A TLS peer for `localhost` that answers `requests` requests on one connection with [`OK`].
fn tls_peer(requests: usize) -> (SocketAddr, JoinHandle<()>) {
    tls_peer_on("127.0.0.1", requests)
}

/// [`tls_peer`], listening on `ip`.
fn tls_peer_on(ip: &str, requests: usize) -> (SocketAddr, JoinHandle<()>) {
    let config = ServerConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![CertificateDer::from(SERVER_CERT.to_vec())],
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(SERVER_KEY.to_vec())),
        )
        .unwrap();
    let config = Arc::new(config);
    peer_on(ip, move |listener| {
        let stream = accept(&listener);
        let session = ServerConnection::new(config).unwrap();
        let mut stream = StreamOwned::new(session, stream);
        for _ in 0..requests {
            // A failed handshake ends the script; the client side checks the error.
            if read_request(&mut stream).is_none() {
                return;
            }
            stream.write_all(OK).unwrap();
            stream.flush().unwrap();
        }
    })
}

/// A TLS client for `host` on `address`'s port.
fn tls_client(address: SocketAddr, roots: RootCertStore, host: &str) -> Client<'static> {
    let config = rustls::ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let endpoint = Endpoint::tls(host, address.port(), Arc::new(config)).unwrap();
    Client::new(endpoint, ClientConfig::default(), memory(&PARAMS)).unwrap()
}

fn trusted_roots() -> RootCertStore {
    let mut roots = RootCertStore::empty();
    roots.add(CertificateDer::from(CA.to_vec())).unwrap();
    roots
}

#[test]
fn tls_requests_succeed_and_reuse_the_connection() {
    let (address, peer) = tls_peer(3);
    let mut client = tls_client(address, trusted_roots(), "localhost");
    for _ in 0..3 {
        post(&mut client, "/", b"over tls");
        let reply = wait_one(&mut client).reply();
        assert_eq!(reply.status, 200);
        assert_eq!(reply.body, b"ok");
    }
    peer.join().unwrap();
}

#[test]
fn tls_with_a_large_body_drains_through_the_session() {
    let (address, peer) = peer_echo_length();
    let mut client = tls_client(address, trusted_roots(), "localhost");
    let body = common::pattern(60 * 1024);
    post(&mut client, "/", &body);
    assert_eq!(
        wait_one(&mut client).reply().body,
        body.len().to_string().as_bytes()
    );
    peer.join().unwrap();
}

/// A TLS peer that answers one request with its body's length.
fn peer_echo_length() -> (SocketAddr, JoinHandle<()>) {
    let config = ServerConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![CertificateDer::from(SERVER_CERT.to_vec())],
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(SERVER_KEY.to_vec())),
        )
        .unwrap();
    let config = Arc::new(config);
    peer(move |listener| {
        let session = ServerConnection::new(config).unwrap();
        let mut stream = StreamOwned::new(session, accept(&listener));
        let request = read_request(&mut stream).unwrap();
        let length = request.body.len().to_string();
        let reply = format!(
            "HTTP/1.1 200 OK\r\ncontent-length: {}\r\n\r\n{length}",
            length.len()
        );
        stream.write_all(reply.as_bytes()).unwrap();
        stream.flush().unwrap();
    })
}

#[test]
fn tls_with_an_untrusted_certificate_fails_with_tls() {
    let (address, peer) = tls_peer(1);
    let mut client = tls_client(address, RootCertStore::empty(), "localhost");
    post(&mut client, "/", b"x");
    assert!(matches!(
        wait_one(&mut client).error(),
        RequestError::Tls(_)
    ));
    peer.join().unwrap();
}

// Linux routes all of 127.0.0.0/8 to loopback; the certificate names only 127.0.0.1.
#[cfg(target_os = "linux")]
#[test]
fn tls_with_a_host_the_certificate_does_not_name_fails_with_tls() {
    let (address, peer) = tls_peer_on("127.0.0.2", 1);
    let mut client = tls_client(address, trusted_roots(), "127.0.0.2");
    post(&mut client, "/", b"x");
    assert!(matches!(
        wait_one(&mut client).error(),
        RequestError::Tls(_)
    ));
    peer.join().unwrap();
}

#[test]
fn tls_to_a_plain_http_server_fails_with_tls() {
    let server = TestServer::start(Config::default());
    let mut client = tls_client(server.address, trusted_roots(), "localhost");
    post(&mut client, "/", b"x");
    assert!(matches!(
        wait_one(&mut client).error(),
        RequestError::Tls(_)
    ));
}
