//! A small HTTP server built on `jet_http`, showing how to set one up end to end.
//!
//! ```text
//! cargo run -p yellowstone-jet-http --bin example_server -- 127.0.0.1:8080
//! curl http://127.0.0.1:8080/health
//! curl -d 'hello' http://127.0.0.1:8080/echo
//! curl http://127.0.0.1:8080/stats
//! ```
//!
//! The steps are always the same:
//!
//! 1. Write a [`Handler`] (or wrap a closure with [`jet_http::handler_fn`]).
//! 2. Size the server's memory with a [`ServerParams`] and allocate a region that large, aligned.
//! 3. Format the region with [`ServerMemory::format`].
//! 4. Bind a [`TcpListener`] yourself and hand it to [`Server::new`].
//! 5. Call [`Server::run`] on the thread that should serve. It returns once a
//!    [`ShutdownHandle`](jet_http::ShutdownHandle) asks it to stop; here it serves until the
//!    process is killed.

use {
    jet_http::{
        Config, Handler, Request, ResponseWriter, Sent, Server, ServerMemory, ServerParams,
    },
    std::{error::Error, io::Write, net::TcpListener},
};

/// Where the server listens when no address is given on the command line.
const DEFAULT_ADDRESS: &str = "127.0.0.1:8080";

/// Decimal digits in `u64::MAX`, so any count fits.
const DIGITS_CAPACITY: usize = 20;

/// The example's handler. A struct rather than a closure, because it keeps state between
/// requests: the server owns it and calls it on its one thread, so `&mut self` needs no lock.
///
/// - `GET /health`: `200 ok`.
/// - `POST /echo`: the request body, sent back with the request's `content-type`.
/// - `GET /stats`: how many requests this handler answered before this one.
/// - anything else: `404 not found`.
///
/// # Examples
///
/// ```ignore
/// let server = Server::new(listener, Config::default(), memory, ExampleHandler::default())?;
/// server.run()?;
/// ```
#[derive(Default)]
struct ExampleHandler {
    /// Requests answered so far, every route included.
    requests_served: u64,
}

impl Handler for ExampleHandler {
    fn handle<'r>(&mut self, request: &Request<'_>, response: ResponseWriter<'r>) -> Sent<'r> {
        let requests_served_before = self.requests_served;
        self.requests_served += 1;
        match (request.method(), request.path()) {
            ("GET", "/health") => response.send_text(200, "ok"),
            ("POST", "/echo") => {
                // Header values are bytes on the wire; `ResponseWriter::header` takes text.
                let content_type = request
                    .header("content-type")
                    .and_then(|value| std::str::from_utf8(value).ok())
                    .unwrap_or("application/octet-stream");
                response
                    .header("content-type", content_type)
                    .send(200, request.body())
            }
            ("GET", "/stats") => {
                // Format into a stack buffer: the handler runs on the event loop, and serving
                // otherwise allocates nothing.
                let mut digits = [0u8; DIGITS_CAPACITY];
                let mut cursor = &mut digits[..];
                write!(cursor, "{requests_served_before}").expect("a u64 fits in 20 bytes");
                // `write!` advanced `cursor` past what it wrote; what is left is unused.
                let written = DIGITS_CAPACITY - cursor.len();
                response
                    .header("content-type", "text/plain; charset=utf-8")
                    .send(200, &digits[..written])
            }
            _ => response.send_text(404, "not found"),
        }
    }
}

/// Allocates a region of `params.footprint()` bytes aligned to [`ServerParams::ALIGNMENT`] and
/// formats it.
///
/// A `Vec` stands in for wherever a real program keeps memory (huge pages, a shared mapping,
/// ...). The crate only needs the region to be aligned and to outlive the server.
///
/// # Arguments
///
/// * `allocation` - Holds the region, grown here to fit; it must outlive the returned memory.
/// * `params` - How many connections, and how much buffer each.
///
/// # Returns
///
/// The formatted memory, ready for [`Server::new`].
///
/// # Errors
///
/// Returns an error if the params are invalid or the region cannot be formatted.
fn format_memory<'a>(
    allocation: &'a mut Vec<u8>,
    params: &ServerParams,
) -> Result<ServerMemory<'a>, Box<dyn Error>> {
    let footprint = params.footprint()?;
    // Allocate one alignment more so an aligned start always exists inside the allocation.
    allocation.resize(footprint + ServerParams::ALIGNMENT, 0);
    let offset = allocation.as_ptr().align_offset(ServerParams::ALIGNMENT);
    Ok(ServerMemory::format(
        &mut allocation[offset..offset + footprint],
        params,
    )?)
}

fn main() -> Result<(), Box<dyn Error>> {
    let address = std::env::args()
        .nth(1)
        .unwrap_or_else(|| DEFAULT_ADDRESS.to_owned());

    // 64 clients at once, 32 KiB each: 16 KiB for the request, 16 KiB for the response.
    let params = ServerParams {
        max_connections: 64,
        connection_scratch_bytes: 32 * 1024,
    };
    let mut allocation = Vec::new();
    let memory = format_memory(&mut allocation, &params)?;

    // The caller binds the socket, so it picks the address and any socket options.
    let listener = TcpListener::bind(&address)?;
    println!("listening on http://{}", listener.local_addr()?);

    // `Config::default()` limits heads to 4 KiB and bodies to 12 KiB, which fits the
    // params' 16 KiB receive buffer; `Server::new` refuses a config that does not fit.
    let server = Server::new(
        listener,
        Config::default(),
        memory,
        ExampleHandler::default(),
    )?;
    server.run()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        std::{
            io::{BufRead, BufReader, Read},
            net::{SocketAddr, TcpStream},
            thread,
            time::Duration,
        },
    };

    /// A parsed response: the status code, the `content-type`, and the body.
    struct Reply {
        status: u16,
        content_type: Option<String>,
        body: Vec<u8>,
    }

    /// Serves [`ExampleHandler`] on a free port for the duration of `check`, then stops.
    ///
    /// # Arguments
    ///
    /// * `check` - Given the server's address; runs while the server serves.
    fn with_server(check: impl FnOnce(SocketAddr)) {
        let params = ServerParams {
            max_connections: 4,
            connection_scratch_bytes: 32 * 1024,
        };
        let mut allocation = Vec::new();
        let memory = format_memory(&mut allocation, &params).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = Server::new(
            listener,
            Config::default(),
            memory,
            ExampleHandler::default(),
        )
        .unwrap();
        let shutdown = server.shutdown_handle();
        thread::scope(|scope| {
            let serving = scope.spawn(move || server.run());
            check(address);
            shutdown.shutdown();
            serving.join().unwrap().unwrap();
        });
    }

    /// Sends one request on a new connection and reads the reply.
    ///
    /// # Arguments
    ///
    /// * `address` - The server.
    /// * `head` - The request line and headers, without the final blank line or
    ///   `content-length`.
    /// * `body` - The request body; may be empty.
    fn request(address: SocketAddr, head: &str, body: &[u8]) -> Reply {
        let mut stream = TcpStream::connect(address).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let mut bytes = format!(
            "{head}\r\nconnection: close\r\ncontent-length: {}\r\n\r\n",
            body.len()
        )
        .into_bytes();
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

    #[test]
    fn health_answers_ok() {
        with_server(|address| {
            let reply = request(address, "GET /health HTTP/1.1\r\nhost: x", b"");
            assert_eq!(reply.status, 200);
            assert_eq!(reply.body, b"ok");
        });
    }

    #[test]
    fn echo_returns_the_body_with_its_content_type() {
        with_server(|address| {
            let reply = request(
                address,
                "POST /echo HTTP/1.1\r\nhost: x\r\ncontent-type: application/json",
                br#"{"a":1}"#,
            );
            assert_eq!(reply.status, 200);
            assert_eq!(reply.content_type.as_deref(), Some("application/json"));
            assert_eq!(reply.body, br#"{"a":1}"#);
        });
    }

    #[test]
    fn echo_without_a_content_type_answers_octet_stream() {
        with_server(|address| {
            let reply = request(address, "POST /echo HTTP/1.1\r\nhost: x", b"raw");
            assert_eq!(
                reply.content_type.as_deref(),
                Some("application/octet-stream")
            );
            assert_eq!(reply.body, b"raw");
        });
    }

    #[test]
    fn echo_of_an_empty_body_is_empty() {
        with_server(|address| {
            let reply = request(address, "POST /echo HTTP/1.1\r\nhost: x", b"");
            assert_eq!(reply.status, 200);
            assert!(reply.body.is_empty());
        });
    }

    #[test]
    fn stats_counts_the_requests_answered_before_it() {
        with_server(|address| {
            assert_eq!(
                request(address, "GET /stats HTTP/1.1\r\nhost: x", b"").body,
                b"0"
            );
            request(address, "GET /health HTTP/1.1\r\nhost: x", b"");
            request(address, "GET /missing HTTP/1.1\r\nhost: x", b"");
            assert_eq!(
                request(address, "GET /stats HTTP/1.1\r\nhost: x", b"").body,
                b"3"
            );
        });
    }

    #[test]
    fn unknown_paths_and_wrong_methods_are_not_found() {
        with_server(|address| {
            let unknown = request(address, "GET /nope HTTP/1.1\r\nhost: x", b"");
            assert_eq!(unknown.status, 404);
            assert_eq!(unknown.body, b"not found");
            let wrong_method = request(address, "GET /echo HTTP/1.1\r\nhost: x", b"");
            assert_eq!(wrong_method.status, 404);
        });
    }
}
