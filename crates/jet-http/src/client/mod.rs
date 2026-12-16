//! A single-threaded HTTP/1.1 client on `mio`, over plain TCP or TLS, that runs in memory its
//! caller provides and is driven from the caller's own loop.
//!
//! ```
//! use {
//!     jet_http::client::{Client, ClientConfig, ClientMemory, ClientParams, Endpoint},
//!     std::{io::{Read, Write}, net::TcpListener, time::Duration},
//! };
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! # let listener = TcpListener::bind("127.0.0.1:0")?;
//! # let address = listener.local_addr()?;
//! # let server = std::thread::spawn(move || {
//! #     let (mut socket, _) = listener.accept().unwrap();
//! #     let mut request = [0u8; 1024];
//! #     let _ = socket.read(&mut request).unwrap();
//! #     socket.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok").unwrap();
//! # });
//! // 1. Size the memory, and allocate it aligned (here, from a `Vec`).
//! let params = ClientParams { max_connections: 2, ..ClientParams::default() };
//! let footprint = params.footprint()?;
//! let mut allocation = vec![0u8; footprint + ClientParams::ALIGNMENT];
//! let offset = allocation.as_ptr().align_offset(ClientParams::ALIGNMENT);
//! let memory = ClientMemory::format(&mut allocation[offset..offset + footprint], &params)?;
//!
//! // 2. One client per endpoint. Building it resolves the host; an IP address skips the lookup.
//! let endpoint = Endpoint::plain("127.0.0.1", address.port())?;
//! let mut client = Client::new(endpoint, ClientConfig::default(), memory)?;
//!
//! // 3. Build and queue a request, then poll until its completion arrives.
//! let writer = client.request("POST", "/insert").expect("a connection is free");
//! let request_id = writer.header("content-type", "text/plain").send(b"hello")?;
//! let mut status = None;
//! while status.is_none() {
//!     client.poll(Duration::from_millis(100), |completion| {
//!         assert_eq!(completion.request_id, request_id);
//!         let response = completion.result.expect("the server answered");
//!         assert_eq!(response.body(), b"ok");
//!         status = Some(response.status());
//!     })?;
//! }
//! assert_eq!(status, Some(200));
//! # server.join().unwrap();
//! # Ok(())
//! # }
//! ```
//!
//! # Which call to use
//!
//! | Goal | Call |
//! |---|---|
//! | Size the memory | [`ClientParams::footprint`], aligned to [`ClientParams::ALIGNMENT`] |
//! | Lay the client out in a region | [`ClientMemory::format`]`(region, &params)` |
//! | Talk plain HTTP | [`Endpoint::plain`]`("clickhouse.internal", 8123)` |
//! | Talk HTTPS | [`Endpoint::tls`]`("clickhouse.internal", 8443, rustls_config)` |
//! | Start a request | [`Client::request`]`(method, target)`, then [`RequestWriter::send`] |
//! | Encode a large body without a copy | [`RequestWriter::send_with`]`(\|body\| encode(body))` |
//! | Make progress and collect responses | [`Client::poll`]`(timeout, \|completion\| ..)` |
//! | Know whether a request can start now | [`Client::in_flight_count`]` < `[`ClientParams::max_connections`] |
//!
//! # Contract
//!
//! - **[`Endpoint::plain`] and [`Endpoint::tls`] block while they resolve the host,** once:
//!   build the endpoint at startup. Connections use the addresses found then, trying the next
//!   when a connect fails; a DNS change needs a new endpoint and client.
//! - **Nothing happens outside [`Client::poll`].** `send` only queues; connecting, sending,
//!   receiving and timeouts all run inside `poll`. Call it in a loop while
//!   [`Client::in_flight_count`] is above zero.
//! - **One request per connection at a time, no pipelining.** [`Client::request`] returns
//!   [`None`] when all [`ClientParams::max_connections`] are busy; poll, then try again.
//! - **A body must fit [`RequestWriter::body_capacity`]**, which is
//!   [`ClientParams::request_bytes`]` - `[`ClientConfig::max_head_bytes`]. A response,
//!   head and body together, must fit [`ClientParams::response_bytes`], or the request fails
//!   with [`RequestError::ResponseTooLarge`].
//! - **The response is borrowed for the callback only.** Copy what you need out of
//!   [`Response`] before the callback returns: the next request reuses the buffer.
//! - **Every sent request completes exactly once**, with a response or a [`RequestError`].
//!   A failed request closes its connection. The client never retries: on
//!   [`RequestError::ConnectionClosed`] the request may have reached the server, so retry only
//!   what is safe to repeat.
//! - **A status code is not an error.** A `500` arrives as `Ok` with
//!   [`Response::status`]` == 500`.
//! - **[`ClientConfig::request_timeout`] counts from `send`** to the last response byte,
//!   connecting and TLS included. Timeouts are checked every 10 ms, so they fire up to 10 ms
//!   late.
//! - **Plain TCP allocates nothing after [`Client::new`].** TLS allocates inside rustls.
//!
//! # Responses
//!
//! Bodies framed by `content-length`, chunked bodies (decoded, trailers dropped), and bodies
//! that run to the end of the connection are supported. Interim `1xx` responses are skipped.
//! A connection is reused when the server allows keep-alive and nothing followed the
//! response; it is closed after [`ClientConfig::idle_timeout`] unused.

mod config;
mod connection;
mod endpoint;
mod error;
mod memory;
mod request;
mod response;
mod transport;

pub use {
    config::{ClientConfig, MIN_HEAD_BYTES},
    endpoint::Endpoint,
    error::{
        ClientConfigError, ClientError, ClientFormatError, ClientParamsError, EndpointError,
        RequestError, SendError,
    },
    memory::{
        ClientMemory, ClientParams, MAX_BUFFER_BYTES, MAX_CLIENT_CONNECTIONS, MIN_REQUEST_BYTES,
        MIN_RESPONSE_BYTES,
    },
    request::RequestWriter,
};
use {
    connection::{Expired, Step},
    mio::{Events, Poll, Token},
    response::MAX_RESPONSE_HEADERS,
    std::{
        io,
        time::{Duration, Instant},
    },
};

/// How often deadlines are checked, and so the longest [`Client::poll`] waits while a
/// connection is open.
const SWEEP_TICK: Duration = Duration::from_millis(10);

/// Names one request sent with [`RequestWriter::send`]; its [`Completion`] carries the same
/// value. Ids increase by one per request sent, from 0.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RequestId(u64);

impl RequestId {
    pub const fn get(self) -> u64 {
        self.0
    }
}

/// The outcome of one request, handed to the [`Client::poll`] callback.
#[derive(Debug)]
pub struct Completion<'a> {
    /// The id [`RequestWriter::send`] returned.
    pub request_id: RequestId,
    /// The response, or why there is none.
    pub result: Result<Response<'a>, RequestError>,
}

/// A complete response, borrowed from the connection's buffer for the duration of the
/// [`Client::poll`] callback.
///
/// # Examples
///
/// ```ignore
/// client.poll(timeout, |completion| match completion.result {
///     Ok(response) if response.status() == 200 => acked.push(completion.request_id),
///     Ok(response) => warn!(status = response.status(), body = ?response.body(), "refused"),
///     Err(error) => warn!(%error, "failed"),
/// })?;
/// ```
#[derive(Debug)]
pub struct Response<'a> {
    status: u16,
    headers: &'a [httparse::Header<'a>],
    body: &'a [u8],
}

impl<'a> Response<'a> {
    pub const fn status(&self) -> u16 {
        self.status
    }

    /// The value of the first header named `name`, compared case-insensitively, with
    /// surrounding whitespace trimmed.
    pub fn header(&self, name: &str) -> Option<&'a [u8]> {
        self.headers
            .iter()
            .find(|header| header.name.eq_ignore_ascii_case(name))
            .map(|header| header.value.trim_ascii())
    }

    /// Every header as `(name, value)`, in the order received, values trimmed.
    pub fn headers(&self) -> impl Iterator<Item = (&'a str, &'a [u8])> + '_ {
        self.headers
            .iter()
            .map(|header| (header.name, header.value.trim_ascii()))
    }

    /// The body, with chunked framing removed.
    pub const fn body(&self) -> &'a [u8] {
        self.body
    }
}

/// An HTTP/1.1 client for one endpoint, running in memory the caller formatted, driven by
/// [`Client::poll`] from the caller's loop.
///
/// # Examples
///
/// ```ignore
/// let memory = ClientMemory::format(region, &params)?;
/// let endpoint = Endpoint::tls("clickhouse.internal", 8443, tls_config)?;
/// let mut client = Client::new(endpoint, config, memory)?;
/// if let Some(writer) = client.request("POST", "/?query=INSERT%20INTO%20t%20FORMAT%20JSONEachRow") {
///     let request_id = writer.send(batch)?;
/// }
/// client.poll(Duration::from_millis(1), |completion| handle(completion))?;
/// ```
pub struct Client<'m> {
    endpoint: Endpoint,
    config: ClientConfig,
    memory: ClientMemory<'m>,
    poll: Poll,
    events: Events,
    next_request_id: u64,
    /// Requests sent and not yet completed.
    in_flight: usize,
    /// Some connection may be open or busy, so deadlines need checking. Set by every send,
    /// recomputed by each sweep.
    may_have_deadlines: bool,
    last_sweep: Instant,
}

impl<'m> Client<'m> {
    /// A client sending to `endpoint`, using `memory` from [`ClientMemory::format`].
    /// Opens no connection: the first is opened by the first request.
    ///
    /// # Errors
    ///
    /// [`ClientError::Config`] when `config` does not fit the memory's params,
    /// [`ClientError::Io`] when the poller cannot be created.
    pub fn new(
        endpoint: Endpoint,
        config: ClientConfig,
        memory: ClientMemory<'m>,
    ) -> Result<Self, ClientError> {
        config.validate(memory.params())?;
        let events = Events::with_capacity(memory.params().max_connections.min(1024));
        Ok(Self {
            endpoint,
            config,
            memory,
            poll: Poll::new()?,
            events,
            next_request_id: 0,
            in_flight: 0,
            may_have_deadlines: false,
            last_sweep: Instant::now(),
        })
    }

    /// Starts a `method` request for `target` (a path and query, such as `/?query=...`) on a
    /// free connection, preferring one already open. [`None`] when every connection is busy:
    /// call [`Client::poll`] and try again.
    pub fn request(&mut self, method: &str, target: &str) -> Option<RequestWriter<'_, 'm>> {
        if self.in_flight == self.memory.params().max_connections {
            return None;
        }
        let slots = self.memory.slots();
        let connection_index = slots
            .iter()
            .position(|slot| slot.connection.is_idle_and_open())
            .or_else(|| slots.iter().position(|slot| slot.connection.is_free()))?;
        Some(RequestWriter::new(self, connection_index, method, target))
    }

    /// Requests sent and not yet completed.
    pub const fn in_flight_count(&self) -> usize {
        self.in_flight
    }

    /// Makes all the progress the sockets allow, calling `on_completion` once for each
    /// request that finished, in the order they finished.
    ///
    /// Waits up to `timeout` for the first socket event, less while there is work: not at all
    /// when a request was just sent, and at most 10 ms while any connection is open, so
    /// deadlines are checked. Returns after one pass, so it may return before `timeout` with
    /// nothing completed; call it in a loop.
    ///
    /// # Errors
    ///
    /// The poller's [`io::Error`], which is unexpected and leaves requests in flight. One
    /// request's failure is never an error here: it arrives as a [`Completion`].
    pub fn poll(
        &mut self,
        timeout: Duration,
        mut on_completion: impl FnMut(Completion<'_>),
    ) -> io::Result<()> {
        let timeout = if self.memory.ready_count() > 0 {
            Duration::ZERO
        } else if self.may_have_deadlines {
            timeout.min(SWEEP_TICK)
        } else {
            timeout
        };
        match self.poll.poll(&mut self.events, Some(timeout)) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
        let now = Instant::now();
        // `events` is moved out so `drive` may borrow `self`; an empty `Events` does not
        // allocate.
        let events = std::mem::replace(&mut self.events, Events::with_capacity(0));
        for event in &events {
            // A connection's token is its index in the memory's slots (see `drive`).
            self.drive(event.token().0, now, &mut on_completion);
        }
        self.events = events;
        // Connections with a request just sent: their sockets may already be writable, which
        // raises no new edge, so they are driven here.
        while let Some(connection_index) = self.memory.pop_ready() {
            self.drive(connection_index, now, &mut on_completion);
        }
        if now.duration_since(self.last_sweep) >= SWEEP_TICK {
            self.sweep(now, &mut on_completion);
            self.last_sweep = now;
        }
        Ok(())
    }

    /// Drives the connection at `connection_index`, and reports its request if it finished.
    fn drive(
        &mut self,
        connection_index: usize,
        now: Instant,
        on_completion: &mut impl FnMut(Completion<'_>),
    ) {
        let registry = self.poll.registry();
        let slot = &mut self.memory.slots_mut()[connection_index];
        let step = slot.connection.drive(
            slot.request,
            slot.response,
            &self.endpoint,
            registry,
            Token(connection_index),
        );
        match step {
            Step::Pending => {}
            Step::Failed(request_id, error) => {
                self.in_flight -= 1;
                on_completion(Completion {
                    request_id,
                    result: Err(error),
                });
            }
            Step::Response { request_id, parsed } => {
                self.in_flight -= 1;
                let mut headers = [httparse::EMPTY_HEADER; MAX_RESPONSE_HEADERS];
                let mut head = httparse::Response::new(&mut headers);
                // The parser accepted these bytes as a complete head with at most
                // `MAX_RESPONSE_HEADERS` fields, so parsing them again succeeds.
                let parsed_again = head.parse(&slot.response[..parsed.head_len]);
                debug_assert!(matches!(parsed_again, Ok(httparse::Status::Complete(_))));
                on_completion(Completion {
                    request_id,
                    result: Ok(Response {
                        status: head.code.unwrap_or_default(),
                        headers: head.headers,
                        body: &slot.response[parsed.body],
                    }),
                });
                slot.connection.finish(
                    parsed.keep_alive,
                    slot.response,
                    registry,
                    now,
                    self.config.idle_timeout,
                );
            }
        }
    }

    /// Fails requests past their deadline and closes connections idle too long.
    fn sweep(&mut self, now: Instant, on_completion: &mut impl FnMut(Completion<'_>)) {
        let registry = self.poll.registry();
        let mut may_have_deadlines = false;
        for slot in self.memory.slots_mut() {
            if let Expired::Request(request_id) = slot.connection.expire(now, registry) {
                self.in_flight -= 1;
                on_completion(Completion {
                    request_id,
                    result: Err(RequestError::TimedOut),
                });
            }
            may_have_deadlines |= slot.connection.is_open() || !slot.connection.is_free();
        }
        self.may_have_deadlines = may_have_deadlines;
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::layout::tests::aligned_region,
        std::{
            io::{Read, Write},
            net::{SocketAddr, TcpListener},
        },
    };

    fn client(endpoint: Endpoint) -> Client<'static> {
        let params = ClientParams {
            max_connections: 1,
            request_bytes: 8 * 1024,
            response_bytes: 1024,
        };
        let memory = ClientMemory::format(aligned_region(params.footprint().unwrap()), &params);
        Client::new(endpoint, ClientConfig::default(), memory.unwrap()).unwrap()
    }

    /// An address nothing listens on, so a connect to it is refused.
    fn refused_address() -> SocketAddr {
        TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
    }

    /// Polls until the one request completes; its status, or the error's text.
    fn complete(client: &mut Client<'_>) -> Result<u16, RequestError> {
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut outcome = None;
        while outcome.is_none() {
            assert!(Instant::now() < deadline);
            client
                .poll(Duration::from_millis(50), |completion| {
                    outcome = Some(completion.result.map(|response| response.status()));
                })
                .unwrap();
        }
        outcome.unwrap()
    }

    #[test]
    fn a_refused_address_moves_the_request_to_the_next() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let peer = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            let mut request = [0u8; 1024];
            let _ = socket.read(&mut request).unwrap();
            socket
                .write_all(b"HTTP/1.1 204 No Content\r\n\r\n")
                .unwrap();
        });
        let endpoint = Endpoint::with_addresses(
            vec![refused_address(), refused_address(), address],
            "localhost",
        );
        let mut client = client(endpoint);
        client.request("GET", "/").unwrap().send(b"").unwrap();
        assert_eq!(complete(&mut client).unwrap(), 204);
        peer.join().unwrap();
    }

    #[test]
    fn every_address_refused_fails_with_connect() {
        let endpoint =
            Endpoint::with_addresses(vec![refused_address(), refused_address()], "localhost");
        let mut client = client(endpoint);
        client.request("GET", "/").unwrap().send(b"").unwrap();
        assert!(matches!(
            complete(&mut client),
            Err(RequestError::Connect(_))
        ));
        assert_eq!(client.in_flight_count(), 0);
        // The next request starts again from the first address.
        client.request("GET", "/").unwrap().send(b"").unwrap();
        assert!(matches!(
            complete(&mut client),
            Err(RequestError::Connect(_))
        ));
    }
}
