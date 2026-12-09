//! Helpers shared by the integration tests: memory for a server, a routing handler, and a
//! blocking HTTP/1.1 client.

#![allow(dead_code)]

use {
    jet_http::{
        Config, Handler, Request, ResponseWriter, Sent, Server, ServerMemory, ServerParams,
        ShutdownHandle,
    },
    std::{
        io::{BufRead, BufReader, Read, Write},
        net::{SocketAddr, TcpListener, TcpStream},
        thread::{self, JoinHandle},
        time::Duration,
    },
};

/// Longest any test waits on the network before failing.
pub const IO_TIMEOUT: Duration = Duration::from_secs(10);

/// The params most tests use: few connections, default buffers (16 KiB each way).
pub const TEST_LAYOUT: ServerParams = ServerParams {
    max_connections: 16,
    connection_scratch_bytes: 32 * 1024,
};

/// Formats `params` in a region taken from a leaked `Vec`, as a caller would from its own
/// allocation.
pub fn server_memory(params: &ServerParams) -> ServerMemory<'static> {
    let footprint = params.footprint().unwrap();
    let allocation = vec![0u8; footprint + ServerParams::ALIGNMENT].leak();
    let offset = allocation.as_ptr().align_offset(ServerParams::ALIGNMENT);
    ServerMemory::format(&mut allocation[offset..offset + footprint], params).unwrap()
}

/// A server running on its own thread; stops and joins when dropped.
pub struct TestServer {
    pub address: SocketAddr,
    shutdown: ShutdownHandle,
    thread: Option<JoinHandle<Result<(), jet_http::ServerError>>>,
}

impl TestServer {
    pub fn start(config: Config) -> Self {
        Self::start_with(config, &TEST_LAYOUT, Routes)
    }

    pub fn start_with<H: Handler + Send + 'static>(
        config: Config,
        params: &ServerParams,
        handler: H,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = Server::new(listener, config, server_memory(params), handler).unwrap();
        let shutdown = server.shutdown_handle();
        let thread = thread::spawn(move || server.run());
        Self {
            address,
            shutdown,
            thread: Some(thread),
        }
    }

    pub fn connect(&self) -> Client<TcpStream> {
        let stream = TcpStream::connect(self.address).unwrap();
        stream.set_read_timeout(Some(IO_TIMEOUT)).unwrap();
        Client::new(stream)
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.shutdown.shutdown();
        if let Some(thread) = self.thread.take() {
            let result = thread.join();
            // Don't panic again while a failed test is already unwinding.
            if !thread::panicking() {
                result.unwrap().unwrap();
            }
        }
    }
}

/// The handler under test. Allocates nothing.
///
/// - `/hello`: `200 hello`.
/// - `/echo`: the request body, with the method in `x-method`.
/// - `/big?n=N`: N bytes of [`pattern`].
/// - `/headers`: the request's `x-probe` header, or `none`.
/// - anything else: `404`.
pub struct Routes;

/// Bytes `/big` draws from; the longest body a test asks for.
static PATTERN: [u8; 64 * 1024] = {
    let mut bytes = [0u8; 64 * 1024];
    let mut index = 0;
    while index < bytes.len() {
        bytes[index] = (index % 251) as u8;
        index += 1;
    }
    bytes
};

impl Handler for Routes {
    fn handle<'r>(&mut self, request: &Request<'_>, response: ResponseWriter<'r>) -> Sent<'r> {
        match request.path() {
            "/hello" => response.send_text(200, "hello"),
            "/echo" => response
                .header("x-method", request.method())
                .send(200, request.body()),
            "/big" => {
                let length: usize = request
                    .query()
                    .and_then(|query| query.strip_prefix("n="))
                    .and_then(|length| length.parse().ok())
                    .unwrap_or(0);
                response.send(200, &PATTERN[..length])
            }
            "/headers" => {
                let probe = request.header("x-probe").unwrap_or(b"none");
                response.send(200, probe)
            }
            _ => response.send_text(404, "not found"),
        }
    }
}

/// The first `length` bytes `/big` sends.
pub fn pattern(length: usize) -> Vec<u8> {
    PATTERN[..length].to_vec()
}

/// A parsed response.
pub struct Reply {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl Reply {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(header_name, _)| header_name.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }
}

/// A blocking HTTP/1.1 client over any stream.
pub struct Client<S: Read + Write> {
    pub stream: BufReader<S>,
}

impl<S: Read + Write> Client<S> {
    pub fn new(stream: S) -> Self {
        Self {
            stream: BufReader::new(stream),
        }
    }

    pub fn send(&mut self, bytes: &[u8]) {
        let inner = self.stream.get_mut();
        inner.write_all(bytes).unwrap();
        inner.flush().unwrap();
    }

    pub fn get(&mut self, target: &str) -> Reply {
        self.send(format!("GET {target} HTTP/1.1\r\nhost: t\r\n\r\n").as_bytes());
        self.read_reply(false)
    }

    pub fn post(&mut self, target: &str, body: &[u8]) -> Reply {
        let mut request = format!(
            "POST {target} HTTP/1.1\r\nhost: t\r\ncontent-length: {}\r\n\r\n",
            body.len()
        )
        .into_bytes();
        request.extend_from_slice(body);
        self.send(&request);
        self.read_reply(false)
    }

    /// Reads one response. `head_only` is for answers to `HEAD`, which have no body.
    pub fn read_reply(&mut self, head_only: bool) -> Reply {
        let mut line = String::new();
        self.stream.read_line(&mut line).unwrap();
        let status: u16 = line
            .split_whitespace()
            .nth(1)
            .unwrap_or_else(|| panic!("bad status line {line:?}"))
            .parse()
            .unwrap();
        let mut headers = Vec::new();
        loop {
            line.clear();
            self.stream.read_line(&mut line).unwrap();
            let line = line.trim_end();
            if line.is_empty() {
                break;
            }
            let (name, value) = line.split_once(':').unwrap();
            headers.push((name.to_owned(), value.trim().to_owned()));
        }
        let mut reply = Reply {
            status,
            headers,
            body: Vec::new(),
        };
        let length: usize = reply
            .header("content-length")
            .map_or(0, |value| value.parse().unwrap());
        if !head_only && status >= 200 {
            reply.body = vec![0; length];
            self.stream.read_exact(&mut reply.body).unwrap();
        }
        reply
    }

    /// Whether the server has closed the connection: the next read ends without data.
    pub fn is_closed_by_server(&mut self) -> bool {
        let mut byte = [0u8; 1];
        match self.stream.read(&mut byte) {
            Ok(0) => true,
            Ok(_) => false,
            // A reset also means the server closed.
            Err(error) => matches!(
                error.kind(),
                std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::ConnectionAborted
                    | std::io::ErrorKind::BrokenPipe
                    | std::io::ErrorKind::UnexpectedEof
            ),
        }
    }
}
