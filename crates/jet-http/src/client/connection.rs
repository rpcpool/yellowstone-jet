//! One connection's life: open the socket when a request needs it, finish TCP and TLS, send
//! the request, read the response, then wait idle for the next request or close.

use {
    super::{
        Endpoint, RequestId,
        endpoint::TlsEndpoint,
        error::RequestError,
        response::{Parsed, ResponseError, ResponseParser},
        transport::Transport,
    },
    mio::{Interest, Registry, Token, net::TcpStream},
    std::{
        io,
        net::SocketAddr,
        sync::Arc,
        time::{Duration, Instant},
    },
};

/// One connection slot's state: an open socket or none, and the request in progress or none.
/// A socket is only ever opened for a request, so `session` without `exchange` is an idle
/// keep-alive connection.
pub(crate) struct Connection {
    session: Option<Session>,
    exchange: Option<Exchange>,
}

/// An open socket.
struct Session {
    transport: Transport,
    phase: Phase,
    /// When an idle session is closed; set each time it becomes idle.
    idle_deadline: Instant,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// The TCP connect is in progress.
    Connecting,
    /// TCP is up; the TLS handshake is in progress.
    Handshaking,
    /// Ready for HTTP.
    Ready,
}

/// A request accepted by [`Connection::begin`] and not yet answered.
pub(crate) struct Exchange {
    pub(crate) request_id: RequestId,
    /// The head is `request[..head_len]`.
    pub(crate) head_len: usize,
    /// The body is `request[body_start..body_start + body_len]`.
    pub(crate) body_start: usize,
    pub(crate) body_len: usize,
    /// Bytes of head, then body, written so far.
    pub(crate) sent: usize,
    /// When the request times out.
    pub(crate) deadline: Instant,
    /// Response bytes in the response buffer.
    pub(crate) received: usize,
    /// The index, in the endpoint's addresses, of the address a new socket connects to.
    pub(crate) address_index: usize,
    pub(crate) parser: ResponseParser,
}

/// The result of driving a connection.
pub(crate) enum Step {
    /// Waiting for the socket.
    Pending,
    /// The response to `request_id` is complete in the response buffer. Call
    /// [`Connection::finish`] once it has been read.
    Response {
        request_id: RequestId,
        parsed: Parsed,
    },
    /// The request failed; the connection is already closed.
    Failed(RequestId, RequestError),
}

/// What is past its deadline.
pub(crate) enum Expired {
    /// The request; the connection is already closed.
    Request(RequestId),
    /// Nothing, or only an idle session, which is already closed.
    Nothing,
}

impl Connection {
    pub(crate) const fn new() -> Self {
        Self {
            session: None,
            exchange: None,
        }
    }

    /// No request is in progress, so [`Connection::begin`] may be called.
    pub(crate) const fn is_free(&self) -> bool {
        self.exchange.is_none()
    }

    /// The socket is open, whether busy or idle.
    pub(crate) const fn is_open(&self) -> bool {
        self.session.is_some()
    }

    /// Free, with a socket already open and ready: the cheapest place for the next request.
    pub(crate) fn is_idle_and_open(&self) -> bool {
        self.exchange.is_none()
            && self
                .session
                .as_ref()
                .is_some_and(|session| session.phase == Phase::Ready)
    }

    /// Takes `exchange` as this connection's request; drive the connection to send it.
    ///
    /// # Panics
    ///
    /// Panics if a request is already in progress ([`Connection::is_free`] is `false`).
    pub(crate) fn begin(&mut self, exchange: Exchange) {
        assert!(self.exchange.is_none(), "a request is already in progress");
        self.exchange = Some(exchange);
    }

    /// Makes all the progress the socket allows: opens it if needed, completes TCP and TLS,
    /// writes the request in `request`, and reads the response into `response`.
    ///
    /// `token` is the connection's poll token. With no request in progress, it only checks an
    /// idle socket: one the server closed, or that received bytes nobody asked for, is
    /// closed.
    pub(crate) fn drive(
        &mut self,
        request: &[u8],
        response: &mut [u8],
        endpoint: &Endpoint,
        registry: &Registry,
        token: Token,
    ) -> Step {
        if self.exchange.is_none() {
            self.check_idle(response, registry);
            return Step::Pending;
        }
        // Split borrows: the session may be closed and reopened while the exchange is held.
        let Self { session, exchange } = self;
        let exchange = exchange.as_mut().expect("checked above");
        let request_id = exchange.request_id;
        let result = loop {
            let result = advance(
                session, exchange, request, response, endpoint, registry, token,
            );
            match result {
                // Nothing is sent before the connect succeeds, so the same request may try
                // the next address at once.
                Err(RequestError::Connect(_))
                    if exchange.address_index + 1 < endpoint.addresses().len() =>
                {
                    close_session(session, registry);
                    exchange.address_index += 1;
                }
                result => break result,
            }
        };
        match result {
            Ok(Some(parsed)) => Step::Response { request_id, parsed },
            Ok(None) => Step::Pending,
            Err(error) => {
                self.exchange = None;
                self.close(registry);
                Step::Failed(request_id, error)
            }
        }
    }

    /// Ends the request after its response was read: the socket stays open for the next
    /// request until `now + idle_timeout` if `keep_alive`, and closes otherwise. `scratch`
    /// (the response buffer) receives anything the server sent past the response.
    pub(crate) fn finish(
        &mut self,
        keep_alive: bool,
        scratch: &mut [u8],
        registry: &Registry,
        now: Instant,
        idle_timeout: Duration,
    ) {
        self.exchange = None;
        match self.session.as_mut() {
            Some(session) if keep_alive => {
                session.idle_deadline = now + idle_timeout;
                // The poller is edge-triggered: bytes left unread would raise no new event,
                // and the next request would read them as its response.
                self.check_idle(scratch, registry);
            }
            _ => self.close(registry),
        }
    }

    /// Closes what is past its deadline at `now`: a request in progress, or an idle socket.
    pub(crate) fn expire(&mut self, now: Instant, registry: &Registry) -> Expired {
        if let Some(exchange) = &self.exchange {
            if now >= exchange.deadline {
                let request_id = exchange.request_id;
                self.exchange = None;
                self.close(registry);
                return Expired::Request(request_id);
            }
        } else if self
            .session
            .as_ref()
            .is_some_and(|session| now >= session.idle_deadline)
        {
            self.close(registry);
        }
        Expired::Nothing
    }

    /// Reads an idle socket until it would block. Data nobody asked for, the server's close
    /// or an error closes it; TLS records with no data (a session ticket) leave it open.
    fn check_idle(&mut self, scratch: &mut [u8], registry: &Registry) {
        let Some(session) = self.session.as_mut() else {
            return;
        };
        loop {
            match session.transport.read(scratch) {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => return,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                // `Ok(0)`, unexpected bytes, or a failure: the connection is unusable.
                _ => {
                    self.close(registry);
                    return;
                }
            }
        }
    }

    fn close(&mut self, registry: &Registry) {
        close_session(&mut self.session, registry);
    }
}

/// Advances `exchange` on `session`, first opening it to the exchange's address if it is
/// closed. `Ok(None)` while waiting.
fn advance(
    session: &mut Option<Session>,
    exchange: &mut Exchange,
    request: &[u8],
    response: &mut [u8],
    endpoint: &Endpoint,
    registry: &Registry,
    token: Token,
) -> Result<Option<Parsed>, RequestError> {
    if session.is_none() {
        let address = endpoint.addresses()[exchange.address_index];
        *session = Some(Session::open(
            address,
            endpoint.tls_settings(),
            registry,
            token,
        )?);
    }
    let session = session.as_mut().expect("opened above");
    session.advance(exchange, request, response)
}

/// Closes `session` if it is open: TLS `close_notify` if it fits, then the socket.
fn close_session(session: &mut Option<Session>, registry: &Registry) {
    if let Some(mut session) = session.take() {
        session.transport.close();
        let _ = registry.deregister(session.transport.socket_mut());
    }
}

impl Session {
    /// Starts a non-blocking connect to `address`, over TLS when `tls` is set, and registers
    /// the socket under `token`.
    fn open(
        address: SocketAddr,
        tls: Option<&TlsEndpoint>,
        registry: &Registry,
        token: Token,
    ) -> Result<Self, RequestError> {
        let socket = TcpStream::connect(address).map_err(RequestError::Connect)?;
        // Requests are written whole; waiting to coalesce them only adds latency.
        let _ = socket.set_nodelay(true);
        let mut transport = match tls {
            None => Transport::Plain(socket),
            Some(tls) => Transport::tls(socket, Arc::clone(&tls.config), tls.server_name.clone())
                .map_err(|error| {
                RequestError::Tls(io::Error::new(io::ErrorKind::InvalidInput, error))
            })?,
        };
        // Both interests, once: the poller is edge-triggered, and the connection is driven
        // until its socket would block, so an edge is never lost.
        registry
            .register(
                transport.socket_mut(),
                token,
                Interest::READABLE | Interest::WRITABLE,
            )
            .map_err(RequestError::Connect)?;
        Ok(Self {
            transport,
            phase: Phase::Connecting,
            idle_deadline: Instant::now(),
        })
    }

    /// Advances `exchange` as far as the socket allows. `Ok(None)` while waiting.
    fn advance(
        &mut self,
        exchange: &mut Exchange,
        request: &[u8],
        response: &mut [u8],
    ) -> Result<Option<Parsed>, RequestError> {
        if self.phase == Phase::Connecting {
            if !is_connected(self.transport.socket()).map_err(RequestError::Connect)? {
                return Ok(None);
            }
            self.phase = Phase::Handshaking;
        }
        if self.phase == Phase::Handshaking {
            if !self
                .transport
                .drive_handshake()
                .map_err(RequestError::Tls)?
            {
                return Ok(None);
            }
            self.phase = Phase::Ready;
        }
        self.send(exchange, request)?;
        // Read even while the body is still going out: a server may answer early (a 413, say).
        self.receive(exchange, response)
    }

    /// Writes the rest of the head, then the rest of the body, until done or the socket is
    /// full.
    fn send(&mut self, exchange: &mut Exchange, request: &[u8]) -> Result<(), RequestError> {
        let total = exchange.head_len + exchange.body_len;
        while exchange.sent < total {
            let pending = if exchange.sent < exchange.head_len {
                &request[exchange.sent..exchange.head_len]
            } else {
                let body_sent = exchange.sent - exchange.head_len;
                &request[exchange.body_start + body_sent..exchange.body_start + exchange.body_len]
            };
            match self.transport.write(pending) {
                Ok(0) => return Err(RequestError::Io(io::ErrorKind::WriteZero.into())),
                Ok(written) => exchange.sent += written,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(()),
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(RequestError::Io(error)),
            }
        }
        // Everything is accepted; over TLS some may still wait in the session.
        self.transport.flush().map_err(RequestError::Io)
    }

    /// Reads until the response is complete or the socket would block.
    fn receive(
        &mut self,
        exchange: &mut Exchange,
        response: &mut [u8],
    ) -> Result<Option<Parsed>, RequestError> {
        let fully_sent = exchange.sent == exchange.head_len + exchange.body_len;
        loop {
            // The parser keeps room for one more byte while it waits, so this slice is never
            // empty (an empty read would look like the server closing).
            debug_assert!(exchange.received < response.len());
            let peer_closed = match self.transport.read(&mut response[exchange.received..]) {
                Ok(0) => true,
                Ok(read) => {
                    exchange.received += read;
                    false
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(None),
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(RequestError::Io(error)),
            };
            let parsed = exchange
                .parser
                .advance(response, &mut exchange.received, peer_closed)
                .map_err(|error| match error {
                    ResponseError::TooLarge => RequestError::ResponseTooLarge,
                    ResponseError::Malformed(reason) => RequestError::Malformed(reason),
                    ResponseError::Truncated => RequestError::Truncated,
                    ResponseError::ClosedBeforeResponse => RequestError::ConnectionClosed,
                })?;
            if let Some(mut parsed) = parsed {
                // An early answer leaves part of the request unsent: the stream is out of step.
                parsed.keep_alive &= fully_sent;
                return Ok(Some(parsed));
            }
            // Once the peer closed, the parser returns a response or an error, never `None`.
            debug_assert!(!peer_closed);
        }
    }
}

/// Whether a non-blocking connect on `socket` has finished, as mio documents for
/// [`TcpStream::connect`]: a pending error means it failed; no peer address yet means it is
/// still in progress.
///
/// # Errors
///
/// The error the connect failed with.
fn is_connected(socket: &TcpStream) -> io::Result<bool> {
    if let Some(error) = socket.take_error()? {
        return Err(error);
    }
    match socket.peer_addr() {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::NotConnected => Ok(false),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use {super::*, mio::Poll, std::net::TcpListener};

    fn exchange(request_id: u64, deadline: Instant) -> Exchange {
        Exchange {
            request_id: RequestId(request_id),
            head_len: 0,
            body_start: 0,
            body_len: 0,
            sent: 0,
            deadline,
            received: 0,
            address_index: 0,
            parser: ResponseParser::new(false),
        }
    }

    #[test]
    fn a_new_connection_is_free_and_closed() {
        let connection = Connection::new();
        assert!(connection.is_free());
        assert!(!connection.is_open());
        assert!(!connection.is_idle_and_open());
    }

    #[test]
    #[should_panic(expected = "a request is already in progress")]
    fn begin_twice_panics() {
        let mut connection = Connection::new();
        connection.begin(exchange(0, Instant::now()));
        connection.begin(exchange(1, Instant::now()));
    }

    #[test]
    fn a_request_expires_at_its_deadline_and_not_before() {
        let poll = Poll::new().unwrap();
        let deadline = Instant::now() + Duration::from_secs(1);
        let mut connection = Connection::new();
        connection.begin(exchange(7, deadline));
        let before = deadline - Duration::from_millis(1);
        assert!(matches!(
            connection.expire(before, poll.registry()),
            Expired::Nothing
        ));
        assert!(!connection.is_free());
        assert!(matches!(
            connection.expire(deadline, poll.registry()),
            Expired::Request(RequestId(7))
        ));
        assert!(connection.is_free());
    }

    #[test]
    fn a_connect_in_progress_reports_not_connected_then_connected() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let socket = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        // Loopback connects finish quickly; poll the predicate until it does.
        let deadline = Instant::now() + Duration::from_secs(10);
        while !is_connected(&socket).unwrap() {
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn a_refused_connect_reports_its_error() {
        let address = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();
        let socket = TcpStream::connect(address).unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            match is_connected(&socket) {
                Err(error) => {
                    assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);
                    return;
                }
                Ok(connected) => assert!(!connected, "connected to a closed port"),
            }
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}
