//! One HTTP/1.1 connection as a state machine over its two buffers, with no I/O.
//!
//! The caller moves the bytes. Each turn it asks [`Turn::next_action`] what to do, does it on
//! its socket, and reports the result with [`Turn::on_sent`], [`Turn::on_received`] or
//! [`Turn::on_peer_finished`]. Everything else lives here: framing requests, calling the
//! handler, sending one response at a time, refusing bad requests, `100 Continue`, the
//! per-turn budget and the deadlines. Tests drive it with plain bytes and fixed instants.

use {
    crate::{
        config::Config,
        handler::{Handler, Request},
        request::{MAX_HEADERS, parse_head},
        response::ResponseWriter,
    },
    httparse::EMPTY_HEADER,
    std::time::{Duration, Instant},
    zeroize::Zeroize,
};

/// The interim response sent to a client that asked for `Expect: 100-continue`.
const CONTINUE_RESPONSE: &[u8] = b"HTTP/1.1 100 Continue\r\n\r\n";

/// A connection's two buffers, placed in the server's region by
/// [`ServerMemory::format`](crate::ServerMemory::format).
pub(crate) struct Buffers<'a> {
    /// Received bytes: at most one request plus the start of the next.
    pub receive: &'a mut [u8],
    /// The response being sent.
    pub send: &'a mut [u8],
}

/// What the caller does next for a connection, from [`Turn::next_action`].
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Action<'b> {
    /// Write these bytes to the peer, then report how many left with [`Turn::on_sent`]. If
    /// none can be written now, end the turn and wait for the socket.
    Send(&'b [u8]),
    /// Read into this space, then report with [`Turn::on_received`], or
    /// [`Turn::on_peer_finished`] when the peer closed its sending side. If nothing can be read
    /// now, end the turn and wait for the socket.
    Receive(&'b mut [u8]),
    /// The turn's budget is used up with work possibly left: give the connection another turn
    /// soon, without waiting for the socket.
    Yield,
    /// The connection is finished: every queued byte was handed to the caller. Close it.
    Close,
}

/// What the connection is waiting for; decides which timeout applies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Activity {
    /// Between requests, nothing buffered: `idle_timeout`.
    Idle,
    /// Part of a request is buffered: `request_timeout`.
    Receiving,
    /// A response is still leaving: `request_timeout`.
    Sending,
}

/// One HTTP/1.1 connection's state: cursors into its [`Buffers`], flags, and its deadline.
///
/// # Examples
///
/// ```ignore
/// let mut connection = Connection::new(now, &config);
/// let mut turn = connection.turn(&config);
/// loop {
///     match turn.next_action(&mut buffers, &mut handler) {
///         Action::Send(bytes) => turn.on_sent(socket.write(bytes)?),
///         Action::Receive(space) => turn.on_received(socket.read(space)?),
///         Action::Yield | Action::Close => break,
///     }
/// }
/// turn.finish(now);
/// ```
pub(crate) struct Connection {
    /// `receive[..received]` holds bytes not consumed yet.
    received: usize,
    /// `send[send_start..send_end]` has not been handed to the caller yet.
    send_start: usize,
    send_end: usize,
    /// The client closed its sending side.
    peer_finished: bool,
    /// Close once the send buffer is empty: the last response said `connection: close`.
    close_after_flush: bool,
    /// `100 Continue` was already sent for the request being received.
    continue_sent: bool,
    activity: Activity,
    deadline: Instant,
}

impl Connection {
    /// Creates the state for a freshly accepted client.
    ///
    /// # Arguments
    ///
    /// * `now` - The current time.
    /// * `config` - Supplies the timeouts.
    ///
    /// # Returns
    ///
    /// A connection with empty buffers, waiting for its first request: idle, so it expires
    /// after `idle_timeout` if no request starts.
    pub(crate) fn new(now: Instant, config: &Config) -> Self {
        Self {
            received: 0,
            send_start: 0,
            send_end: 0,
            peer_finished: false,
            close_after_flush: false,
            continue_sent: false,
            activity: Activity::Idle,
            deadline: now + timeout_for(Activity::Idle, config),
        }
    }

    /// Whether the connection has outlived its timeout.
    ///
    /// # Arguments
    ///
    /// * `now` - The current time.
    ///
    /// # Returns
    ///
    /// `true` once `now` has reached the deadline for what the connection is doing.
    pub(crate) fn is_expired(&self, now: Instant) -> bool {
        now >= self.deadline
    }

    /// Starts a turn with a fresh budget of `config.drive_budget` steps.
    ///
    /// # Arguments
    ///
    /// * `config` - Supplies the budget and the request limits.
    ///
    /// # Returns
    ///
    /// The [`Turn`]; end it with [`Turn::finish`].
    pub(crate) const fn turn<'c>(&'c mut self, config: &'c Config) -> Turn<'c> {
        Turn {
            connection: self,
            config,
            budget: config.drive_budget,
        }
    }

    /// What the connection is doing now, from its cursors.
    ///
    /// # Returns
    ///
    /// [`Activity::Sending`] while bytes are queued, [`Activity::Receiving`] while a request is
    /// partly buffered, otherwise [`Activity::Idle`].
    const fn current_activity(&self) -> Activity {
        if self.send_start < self.send_end {
            Activity::Sending
        } else if self.received > 0 {
            Activity::Receiving
        } else {
            Activity::Idle
        }
    }
}

/// One turn of a [`Connection`]: at most `drive_budget` steps, a step being one read or one
/// request answered. Sending does not count: a turn always gets the pending response out if
/// the socket takes it.
///
/// # Examples
///
/// ```ignore
/// let mut turn = connection.turn(&config);
/// let outcome = loop {
///     match turn.next_action(&mut buffers, &mut handler) {
///         Action::Send(bytes) => match socket.write(bytes) {
///             Ok(written) => turn.on_sent(written),
///             Err(_) => break Drive::Waiting,
///         },
///         Action::Receive(space) => match socket.read(space) {
///             Ok(0) => turn.on_peer_finished(),
///             Ok(read) => turn.on_received(read),
///             Err(_) => break Drive::Waiting,
///         },
///         Action::Yield => break Drive::Yielded,
///         Action::Close => break Drive::Close,
///     }
/// };
/// turn.finish(now);
/// ```
#[must_use = "end the turn with `finish`, which restarts the deadline"]
pub(crate) struct Turn<'c> {
    connection: &'c mut Connection,
    config: &'c Config,
    budget: u32,
}

impl Turn<'_> {
    /// Decides the next step and, when a complete request is buffered, answers it.
    ///
    /// The pending response always goes first, and only one response is ever in the send
    /// buffer, so a client that stops reading stops being served.
    ///
    /// # Arguments
    ///
    /// * `buffers` - The connection's buffers.
    /// * `handler` - Answers a complete request.
    ///
    /// # Returns
    ///
    /// The [`Action`] to take, borrowing from `buffers`.
    pub(crate) fn next_action<'b, H: Handler>(
        &mut self,
        buffers: &'b mut Buffers<'_>,
        handler: &mut H,
    ) -> Action<'b> {
        let connection = &mut *self.connection;
        if connection.send_start < connection.send_end {
            return Action::Send(&buffers.send[connection.send_start..connection.send_end]);
        }
        if connection.close_after_flush {
            return Action::Close;
        }
        if self.budget == 0 {
            return Action::Yield;
        }
        if self.answer_buffered(buffers, handler) {
            self.budget -= 1;
            let connection = &*self.connection;
            return Action::Send(&buffers.send[connection.send_start..connection.send_end]);
        }
        let connection = &*self.connection;
        if connection.peer_finished {
            return Action::Close;
        }
        if connection.received == buffers.receive.len() {
            // `Config::validate` makes the receive buffer hold the largest request, and a head
            // that reaches `max_head_bytes` is refused, so a full buffer always holds a complete
            // request (answered above). Close rather than spin if not.
            debug_assert!(false, "receive buffer full without a complete request");
            return Action::Close;
        }
        self.budget -= 1;
        Action::Receive(&mut buffers.receive[connection.received..])
    }

    /// Records that the first `sent_len` bytes of the last [`Action::Send`] left.
    ///
    /// # Arguments
    ///
    /// * `sent_len` - Bytes written; at most the length of the bytes offered.
    ///
    /// # Panics
    ///
    /// Panics if `sent_len` is more than was offered.
    pub(crate) fn on_sent(&mut self, sent_len: usize) {
        let connection = &mut *self.connection;
        assert!(
            sent_len <= connection.send_end - connection.send_start,
            "sent more than was offered"
        );
        connection.send_start += sent_len;
        if connection.send_start == connection.send_end {
            connection.send_start = 0;
            connection.send_end = 0;
        }
    }

    /// Records that `received_len` bytes were read into the last [`Action::Receive`] space.
    ///
    /// # Arguments
    ///
    /// * `received_len` - Bytes read, more than 0 and at most the space offered. Report an
    ///   end of stream with [`Turn::on_peer_finished`] instead of 0.
    ///
    /// # Panics
    ///
    /// Panics if `received_len` is 0.
    pub(crate) fn on_received(&mut self, received_len: usize) {
        assert!(
            received_len > 0,
            "report end of stream with `on_peer_finished`"
        );
        self.connection.received += received_len;
    }

    /// Records that the peer closed its sending side. Requests already received are still
    /// answered; then the connection closes.
    pub(crate) const fn on_peer_finished(&mut self) {
        self.connection.peer_finished = true;
    }

    /// Ends the turn and restarts the deadline if what the connection is doing changed.
    /// Staying in the same activity keeps the old deadline, so a client cannot extend it by
    /// sending slowly.
    ///
    /// # Arguments
    ///
    /// * `now` - The current time.
    pub(crate) fn finish(self, now: Instant) {
        let connection = self.connection;
        let activity = connection.current_activity();
        if activity != connection.activity {
            connection.activity = activity;
            connection.deadline = now + timeout_for(activity, self.config);
        }
    }

    /// Answers the request at the start of the receive buffer if it is complete. The send
    /// buffer must be empty.
    ///
    /// # Arguments
    ///
    /// * `buffers` - The connection's buffers.
    /// * `handler` - Answers the request.
    ///
    /// # Returns
    ///
    /// `true` when something was written to the send buffer: a response, a refusal, or
    /// `100 Continue`. After a response the request's bytes are consumed, zeroed first if the
    /// handler asked with [`ResponseWriter::wipe_request`], and the rest moved to the front.
    /// After a refusal the connection is marked to close and the rest of the input
    /// is dropped.
    fn answer_buffered<H: Handler>(&mut self, buffers: &mut Buffers<'_>, handler: &mut H) -> bool {
        let connection = &mut *self.connection;
        if connection.received == 0 {
            return false;
        }
        let received = &buffers.receive[..connection.received];
        let mut headers = [EMPTY_HEADER; MAX_HEADERS];
        let head = match parse_head(received, &mut headers, &self.config.limits()) {
            Ok(None) => return false,
            Ok(Some(head)) => head,
            Err(error) => {
                let sent = ResponseWriter::new(buffers.send, false, true)
                    .send_text(error.status(), error.message());
                connection.send_start = sent.start();
                connection.send_end = sent.end();
                connection.close_after_flush = true;
                connection.received = 0;
                return true;
            }
        };
        let request_len = head.head_len + head.content_length;
        if connection.received < request_len {
            if head.expect_continue && !connection.continue_sent {
                buffers.send[..CONTINUE_RESPONSE.len()].copy_from_slice(CONTINUE_RESPONSE);
                connection.send_start = 0;
                connection.send_end = CONTINUE_RESPONSE.len();
                connection.continue_sent = true;
                return true;
            }
            return false;
        }
        let keep_alive = head.keep_alive;
        let is_head_request = head.method == "HEAD";
        let request = Request::new(&head, &received[head.head_len..request_len]);
        let response = ResponseWriter::new(buffers.send, keep_alive, !is_head_request);
        let sent = handler.handle(&request, response);
        connection.send_start = sent.start();
        connection.send_end = sent.end();
        if sent.wipes_request() {
            // Before the move below: it overwrites only as much of the request as there are
            // pipelined bytes, and copies from past the request, so these stay zero.
            buffers.receive[..request_len].zeroize();
        }

        // Pipelined bytes after this request move to the front for the next one.
        buffers
            .receive
            .copy_within(request_len..connection.received, 0);
        connection.received -= request_len;
        connection.continue_sent = false;
        connection.close_after_flush = !keep_alive;
        true
    }
}

/// How long a connection may stay in `activity`.
///
/// # Arguments
///
/// * `activity` - What the connection is doing.
/// * `config` - Supplies both timeouts.
///
/// # Returns
///
/// `idle_timeout` for [`Activity::Idle`], `request_timeout` otherwise.
const fn timeout_for(activity: Activity, config: &Config) -> Duration {
    match activity {
        Activity::Idle => config.idle_timeout,
        Activity::Receiving | Activity::Sending => config.request_timeout,
    }
}

#[cfg(test)]
mod tests {
    use {super::*, crate::response::Sent, std::time::Duration};

    /// Answers `/echo` with the body, `HEAD` and everything else with `ok`, asking for
    /// `/secret` requests to be wiped; counts calls.
    #[derive(Default)]
    struct Echo {
        calls: usize,
    }

    impl Handler for Echo {
        fn handle<'r>(&mut self, request: &Request<'_>, response: ResponseWriter<'r>) -> Sent<'r> {
            self.calls += 1;
            if request.path() == "/echo" {
                response.send(200, request.body())
            } else if request.path() == "/secret" {
                response.wipe_request().send(200, b"ok")
            } else {
                response.send(200, b"ok")
            }
        }
    }

    /// The bytes `Echo` sends for a keep-alive request to anything but `/echo`.
    const OK: &[u8] = b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: keep-alive\r\n\r\nok";
    const GET: &[u8] = b"GET / HTTP/1.1\r\n\r\n";

    /// A connection and a scripted peer, driven exactly as `Session::drive` drives a socket.
    struct Harness {
        connection: Connection,
        buffers: Buffers<'static>,
        config: Config,
        handler: Echo,
        /// Bytes the peer sent; `inbound[inbound_read..]` is not read yet.
        inbound: Vec<u8>,
        inbound_read: usize,
        /// Most bytes one read returns.
        read_chunk: usize,
        /// After `inbound` is drained, reads report the end of the stream.
        peer_finished: bool,
        /// Bytes the socket still accepts; a send with none left blocks.
        writable: usize,
        outbound: Vec<u8>,
    }

    impl Harness {
        fn new(config: Config) -> Self {
            Self::starting_at(config, Instant::now())
        }

        fn starting_at(config: Config, now: Instant) -> Self {
            let buffers = Buffers {
                receive: vec![0; 16 * 1024].leak(),
                send: vec![0; 16 * 1024].leak(),
            };
            Self {
                connection: Connection::new(now, &config),
                buffers,
                config,
                handler: Echo::default(),
                inbound: Vec::new(),
                inbound_read: 0,
                read_chunk: usize::MAX,
                peer_finished: false,
                writable: usize::MAX,
                outbound: Vec::new(),
            }
        }

        fn send(&mut self, bytes: &[u8]) {
            self.inbound.extend_from_slice(bytes);
        }

        /// One turn at `now`, as the driver takes it.
        fn turn_at(&mut self, now: Instant) -> Outcome {
            let mut turn = self.connection.turn(&self.config);
            let outcome = loop {
                match turn.next_action(&mut self.buffers, &mut self.handler) {
                    Action::Send(bytes) => {
                        let written = bytes.len().min(self.writable);
                        if written == 0 {
                            break Outcome::Waiting;
                        }
                        self.outbound.extend_from_slice(&bytes[..written]);
                        self.writable -= written;
                        turn.on_sent(written);
                    }
                    Action::Receive(space) => {
                        let unread = &self.inbound[self.inbound_read..];
                        if unread.is_empty() {
                            if self.peer_finished {
                                turn.on_peer_finished();
                                continue;
                            }
                            break Outcome::Waiting;
                        }
                        let read = unread.len().min(space.len()).min(self.read_chunk);
                        space[..read].copy_from_slice(&unread[..read]);
                        self.inbound_read += read;
                        turn.on_received(read);
                    }
                    Action::Yield => break Outcome::Yielded,
                    Action::Close => break Outcome::Close,
                }
            };
            turn.finish(now);
            outcome
        }

        fn turn(&mut self) -> Outcome {
            self.turn_at(Instant::now())
        }

        /// Turns until the connection stops yielding.
        fn run(&mut self) -> Outcome {
            loop {
                let outcome = self.turn();
                if outcome != Outcome::Yielded {
                    return outcome;
                }
            }
        }
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Outcome {
        Waiting,
        Yielded,
        Close,
    }

    /// Whether `needle` appears anywhere in `haystack`.
    fn contains(haystack: &[u8], needle: &[u8]) -> bool {
        haystack
            .windows(needle.len())
            .any(|window| window == needle)
    }

    /// A `POST` to `path` carrying `body`.
    fn post(path: &str, body: &[u8]) -> Vec<u8> {
        let mut request = format!(
            "POST {path} HTTP/1.1\r\ncontent-length: {}\r\n\r\n",
            body.len()
        )
        .into_bytes();
        request.extend_from_slice(body);
        request
    }

    #[test]
    fn a_request_the_handler_wipes_leaves_nothing_in_the_receive_buffer() {
        let mut harness = Harness::new(Config::default());
        let secret = b"secret-key-0123456789abcdef";
        harness.send(&post("/secret", secret));
        assert_eq!(harness.run(), Outcome::Waiting);
        assert_eq!(harness.outbound, OK);
        assert!(!contains(harness.buffers.receive, secret));
        assert!(!contains(harness.buffers.receive, b"/secret"));
        assert!(harness.buffers.receive.iter().all(|&byte| byte == 0));
    }

    #[test]
    fn a_request_the_handler_does_not_wipe_stays_in_the_receive_buffer() {
        let mut harness = Harness::new(Config::default());
        let kept = b"not-a-secret-0123456789";
        harness.send(&post("/other", kept));
        assert_eq!(harness.run(), Outcome::Waiting);
        assert_eq!(harness.outbound, OK);
        assert!(contains(harness.buffers.receive, kept));
    }

    #[test]
    fn wiping_keeps_the_pipelined_request_after_it() {
        let mut harness = Harness::new(Config::default());
        let secret = b"secret-key-0123456789abcdef";
        // A short request after a long one: the move covers little of the wiped bytes.
        let mut bytes = post("/secret", secret);
        bytes.extend_from_slice(GET);
        harness.send(&bytes);
        assert_eq!(harness.run(), Outcome::Waiting);
        assert_eq!(harness.outbound, [OK, OK].concat());
        assert_eq!(harness.handler.calls, 2);
        assert!(!contains(harness.buffers.receive, secret));
        // The GET was answered from the front of the buffer, and was not wiped itself.
        assert!(harness.buffers.receive.starts_with(GET));
    }

    #[test]
    fn a_pipelined_request_longer_than_the_wiped_one_is_kept_whole() {
        let mut harness = Harness::new(Config::default());
        let secret = b"key";
        let long_body = vec![b'x'; 300];
        let mut bytes = post("/secret", secret);
        let second = post("/echo", &long_body);
        bytes.extend_from_slice(&second);
        harness.send(&bytes);
        assert_eq!(harness.run(), Outcome::Waiting);
        assert_eq!(harness.handler.calls, 2);
        // The echo answered with its whole body: the wipe did not touch it.
        assert!(harness.outbound.ends_with(&long_body));
        assert!(!contains(
            &harness.buffers.receive[..second.len()],
            b"/secret"
        ));
    }

    fn post_echo(body: &[u8]) -> Vec<u8> {
        let mut request = format!(
            "POST /echo HTTP/1.1\r\ncontent-length: {}\r\n\r\n",
            body.len()
        )
        .into_bytes();
        request.extend_from_slice(body);
        request
    }

    fn echo_response(body: &[u8]) -> Vec<u8> {
        let mut response = format!(
            "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: keep-alive\r\n\r\n",
            body.len()
        )
        .into_bytes();
        response.extend_from_slice(body);
        response
    }

    // ---- Requests and responses ----

    #[test]
    fn complete_request_is_answered_and_the_connection_waits_for_more() {
        let mut harness = Harness::new(Config::default());
        harness.send(GET);
        assert_eq!(harness.run(), Outcome::Waiting);
        assert_eq!(harness.outbound, OK);
        assert_eq!(harness.handler.calls, 1);
    }

    #[test]
    fn nothing_received_means_nothing_sent() {
        let mut harness = Harness::new(Config::default());
        assert_eq!(harness.run(), Outcome::Waiting);
        assert!(harness.outbound.is_empty());
    }

    #[test]
    fn request_cut_at_every_byte_is_answered_once_whole() {
        let request = post_echo(b"hello");
        for cut in 1..request.len() {
            let mut harness = Harness::new(Config::default());
            harness.send(&request[..cut]);
            assert_eq!(harness.run(), Outcome::Waiting);
            assert!(harness.outbound.is_empty(), "answered after {cut} bytes");
            harness.send(&request[cut..]);
            assert_eq!(harness.run(), Outcome::Waiting);
            assert_eq!(harness.outbound, echo_response(b"hello"), "cut at {cut}");
            assert_eq!(harness.handler.calls, 1);
        }
    }

    #[test]
    fn request_read_one_byte_at_a_time_is_answered() {
        let mut harness = Harness::new(Config::default());
        harness.read_chunk = 1;
        harness.send(&post_echo(b"hello"));
        assert_eq!(harness.run(), Outcome::Waiting);
        assert_eq!(harness.outbound, echo_response(b"hello"));
    }

    #[test]
    fn pipelined_requests_in_one_read_are_answered_in_order() {
        let mut harness = Harness::new(Config::default());
        for body in [&b"one"[..], b"two", b"three"] {
            harness.send(&post_echo(body));
        }
        assert_eq!(harness.run(), Outcome::Waiting);
        let expected: Vec<u8> = [&b"one"[..], b"two", b"three"]
            .iter()
            .flat_map(|body| echo_response(body))
            .collect();
        assert_eq!(harness.outbound, expected);
    }

    #[test]
    fn partial_pipelined_request_is_moved_to_the_front_and_completed_later() {
        let second = post_echo(b"second");
        let mut harness = Harness::new(Config::default());
        harness.send(&post_echo(b"first"));
        harness.send(&second[..10]);
        assert_eq!(harness.run(), Outcome::Waiting);
        assert_eq!(harness.outbound, echo_response(b"first"));
        harness.send(&second[10..]);
        assert_eq!(harness.run(), Outcome::Waiting);
        let mut expected = echo_response(b"first");
        expected.extend(echo_response(b"second"));
        assert_eq!(harness.outbound, expected);
    }

    #[test]
    fn request_with_head_and_body_at_their_limits_fills_the_receive_buffer_and_is_answered() {
        let config = Config {
            max_head_bytes: 1024,
            max_body_bytes: 15 * 1024,
            ..Config::default()
        };
        // A head of exactly `max_head_bytes`, padded with a header, and a body of exactly
        // `max_body_bytes`: together the whole 16 KiB receive buffer.
        let mut request = b"POST /echo HTTP/1.1\r\ncontent-length: 15360\r\nx-pad: ".to_vec();
        request.resize(1024 - 4, b'p');
        request.extend_from_slice(b"\r\n\r\n");
        request.resize(16 * 1024, b'x');
        let mut harness = Harness::new(config);
        harness.send(&request);
        assert_eq!(harness.run(), Outcome::Waiting);
        assert_eq!(harness.handler.calls, 1);
        assert_eq!(harness.outbound, echo_response(&[b'x'; 15 * 1024]));
    }

    #[test]
    fn head_request_gets_no_body() {
        let mut harness = Harness::new(Config::default());
        harness.send(b"HEAD / HTTP/1.1\r\n\r\n");
        assert_eq!(harness.run(), Outcome::Waiting);
        assert_eq!(
            harness.outbound,
            b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: keep-alive\r\n\r\n"
        );
    }

    // ---- Sending ----

    #[test]
    fn response_cut_at_every_offset_resumes_where_it_stopped() {
        for cut in 0..OK.len() {
            let mut harness = Harness::new(Config::default());
            harness.writable = cut;
            harness.send(GET);
            assert_eq!(harness.run(), Outcome::Waiting);
            assert_eq!(harness.outbound, &OK[..cut]);
            harness.writable = usize::MAX;
            assert_eq!(harness.run(), Outcome::Waiting);
            assert_eq!(harness.outbound, OK, "cut at {cut}");
        }
    }

    #[test]
    fn next_request_waits_until_the_previous_response_has_left() {
        let mut harness = Harness::new(Config::default());
        harness.writable = 10;
        harness.send(&GET.repeat(2));
        assert_eq!(harness.run(), Outcome::Waiting);
        // The second request is buffered but not answered: one response at a time.
        assert_eq!(harness.handler.calls, 1);
        harness.writable = usize::MAX;
        assert_eq!(harness.run(), Outcome::Waiting);
        assert_eq!(harness.handler.calls, 2);
        assert_eq!(harness.outbound, OK.repeat(2));
    }

    #[test]
    #[should_panic(expected = "sent more than was offered")]
    fn reporting_more_sent_than_offered_panics() {
        let mut harness = Harness::new(Config::default());
        harness.send(GET);
        let mut turn = harness.connection.turn(&harness.config);
        let _ = turn.next_action(&mut harness.buffers, &mut harness.handler); // Receive
        turn.on_received(GET.len());
        let Action::Send(bytes) = turn.next_action(&mut harness.buffers, &mut harness.handler)
        else {
            panic!("expected Send");
        };
        let offered = bytes.len();
        turn.on_sent(offered + 1);
    }

    #[test]
    #[should_panic(expected = "on_peer_finished")]
    fn reporting_zero_bytes_received_panics() {
        let mut harness = Harness::new(Config::default());
        let mut turn = harness.connection.turn(&harness.config);
        let _ = turn.next_action(&mut harness.buffers, &mut harness.handler);
        turn.on_received(0);
    }

    // ---- Closing ----

    #[test]
    fn connection_close_closes_only_after_the_response_has_left() {
        let mut harness = Harness::new(Config::default());
        harness.writable = 5;
        harness.send(b"GET / HTTP/1.1\r\nconnection: close\r\n\r\n");
        assert_eq!(harness.run(), Outcome::Waiting);
        harness.writable = usize::MAX;
        assert_eq!(harness.run(), Outcome::Close);
        assert!(harness.outbound.ends_with(b"connection: close\r\n\r\nok"));
    }

    #[test]
    fn requests_after_connection_close_are_ignored() {
        let mut harness = Harness::new(Config::default());
        harness.send(b"GET / HTTP/1.1\r\nconnection: close\r\n\r\n");
        harness.send(GET);
        assert_eq!(harness.run(), Outcome::Close);
        assert_eq!(harness.handler.calls, 1);
    }

    #[test]
    fn http_1_0_closes_after_its_response() {
        let mut harness = Harness::new(Config::default());
        harness.send(b"GET / HTTP/1.0\r\n\r\n");
        assert_eq!(harness.run(), Outcome::Close);
        assert!(harness.outbound.ends_with(b"connection: close\r\n\r\nok"));
    }

    #[test]
    fn end_of_stream_with_nothing_buffered_closes() {
        let mut harness = Harness::new(Config::default());
        harness.peer_finished = true;
        assert_eq!(harness.run(), Outcome::Close);
        assert!(harness.outbound.is_empty());
    }

    #[test]
    fn end_of_stream_in_the_middle_of_a_request_closes_without_answering() {
        let mut harness = Harness::new(Config::default());
        harness.send(&post_echo(b"hello")[..20]);
        harness.peer_finished = true;
        assert_eq!(harness.run(), Outcome::Close);
        assert_eq!(harness.handler.calls, 0);
        assert!(harness.outbound.is_empty());
    }

    #[test]
    fn half_closed_client_still_gets_every_buffered_request_answered() {
        let mut harness = Harness::new(Config::default());
        harness.send(&GET.repeat(3));
        harness.peer_finished = true;
        assert_eq!(harness.run(), Outcome::Close);
        assert_eq!(harness.outbound, OK.repeat(3));
    }

    #[test]
    fn half_closed_client_waits_for_its_blocked_response_before_closing() {
        let mut harness = Harness::new(Config::default());
        harness.writable = 3;
        harness.send(GET);
        harness.peer_finished = true;
        assert_eq!(harness.run(), Outcome::Waiting);
        harness.writable = usize::MAX;
        assert_eq!(harness.run(), Outcome::Close);
        assert_eq!(harness.outbound, OK);
    }

    // ---- Refusals and 100-continue ----

    #[test]
    fn refused_request_is_answered_then_closed_and_the_rest_is_ignored() {
        let mut harness = Harness::new(Config::default());
        harness.send(b"garbage\r\n\r\n");
        harness.send(GET);
        assert_eq!(harness.run(), Outcome::Close);
        assert_eq!(harness.handler.calls, 0);
        assert!(
            harness
                .outbound
                .starts_with(b"HTTP/1.1 400 Bad Request\r\n")
        );
        assert!(
            harness
                .outbound
                .windows(17)
                .any(|window| window == b"connection: close")
        );
    }

    #[test]
    fn oversized_body_is_refused_from_the_head_alone() {
        let mut harness = Harness::new(Config::default());
        harness.send(b"POST / HTTP/1.1\r\ncontent-length: 999999\r\n\r\n");
        assert_eq!(harness.run(), Outcome::Close);
        assert!(harness.outbound.starts_with(b"HTTP/1.1 413"));
    }

    #[test]
    fn refusal_waits_for_its_blocked_response_before_closing() {
        let mut harness = Harness::new(Config::default());
        harness.writable = 4;
        harness.send(b"garbage\r\n\r\n");
        assert_eq!(harness.run(), Outcome::Waiting);
        harness.writable = usize::MAX;
        assert_eq!(harness.run(), Outcome::Close);
        assert!(harness.outbound.starts_with(b"HTTP/1.1 400"));
    }

    #[test]
    fn expect_continue_is_answered_once_while_the_body_arrives_in_pieces() {
        let head = b"POST /echo HTTP/1.1\r\ncontent-length: 4\r\nexpect: 100-continue\r\n\r\n";
        let mut harness = Harness::new(Config::default());
        harness.send(head);
        assert_eq!(harness.run(), Outcome::Waiting);
        assert_eq!(harness.outbound, CONTINUE_RESPONSE);
        harness.send(b"da");
        assert_eq!(harness.run(), Outcome::Waiting);
        assert_eq!(harness.outbound, CONTINUE_RESPONSE);
        harness.send(b"ta");
        assert_eq!(harness.run(), Outcome::Waiting);
        let mut expected = CONTINUE_RESPONSE.to_vec();
        expected.extend(echo_response(b"data"));
        assert_eq!(harness.outbound, expected);
    }

    #[test]
    fn expect_continue_with_the_body_already_there_gets_no_interim_response() {
        let mut harness = Harness::new(Config::default());
        harness
            .send(b"POST /echo HTTP/1.1\r\ncontent-length: 4\r\nexpect: 100-continue\r\n\r\ndata");
        assert_eq!(harness.run(), Outcome::Waiting);
        assert_eq!(harness.outbound, echo_response(b"data"));
    }

    #[test]
    fn expect_continue_is_sent_again_for_the_next_request() {
        let head = b"POST /echo HTTP/1.1\r\ncontent-length: 1\r\nexpect: 100-continue\r\n\r\n";
        let mut harness = Harness::new(Config::default());
        for _ in 0..2 {
            harness.send(head);
            assert_eq!(harness.run(), Outcome::Waiting);
            assert!(harness.outbound.ends_with(CONTINUE_RESPONSE));
            harness.send(b"x");
            assert_eq!(harness.run(), Outcome::Waiting);
        }
        assert_eq!(harness.handler.calls, 2);
    }

    // ---- Budget ----

    fn turns_until_waiting(harness: &mut Harness) -> Vec<Outcome> {
        let mut turns = Vec::new();
        loop {
            let outcome = harness.turn();
            turns.push(outcome);
            if outcome != Outcome::Yielded {
                return turns;
            }
        }
    }

    #[test]
    fn budget_counts_reads_and_answers_and_turns_resume_the_work() {
        let mut harness = Harness::new(Config {
            drive_budget: 2,
            ..Config::default()
        });
        harness.send(&GET.repeat(5));
        // 1 read + 5 answers = 6 steps: three turns of 2, then one that finds nothing to do.
        assert_eq!(
            turns_until_waiting(&mut harness),
            vec![
                Outcome::Yielded,
                Outcome::Yielded,
                Outcome::Yielded,
                Outcome::Waiting
            ]
        );
        assert_eq!(harness.outbound, OK.repeat(5));
    }

    #[test]
    fn budget_of_one_makes_progress_every_turn() {
        let mut harness = Harness::new(Config {
            drive_budget: 1,
            ..Config::default()
        });
        harness.send(GET);
        // Turn 1 reads, turn 2 answers (and sends), turn 3 finds nothing to read.
        assert_eq!(
            turns_until_waiting(&mut harness),
            vec![Outcome::Yielded, Outcome::Yielded, Outcome::Waiting]
        );
        assert_eq!(harness.outbound, OK);
    }

    #[test]
    fn each_read_counts_even_when_reads_are_small() {
        let mut harness = Harness::new(Config {
            drive_budget: 4,
            ..Config::default()
        });
        harness.read_chunk = 1;
        harness.send(GET);
        // 18 one-byte reads and one answer: 19 steps. Four full turns of 4 take 16 reads; the
        // fifth takes the last 2 reads and the answer, and its last step finds nothing to read.
        assert_eq!(
            turns_until_waiting(&mut harness),
            vec![
                Outcome::Yielded,
                Outcome::Yielded,
                Outcome::Yielded,
                Outcome::Yielded,
                Outcome::Waiting
            ]
        );
        assert_eq!(harness.outbound, OK);
    }

    #[test]
    fn sending_does_not_use_the_budget() {
        let mut harness = Harness::new(Config {
            drive_budget: 1,
            ..Config::default()
        });
        harness.read_chunk = usize::MAX;
        harness.send(GET);
        assert_eq!(harness.turn(), Outcome::Yielded); // read
        // The answer uses the last step; its response still goes out in the same turn.
        assert_eq!(harness.turn(), Outcome::Yielded);
        assert_eq!(harness.outbound, OK);
    }

    // ---- Deadlines ----

    const IDLE: Duration = Duration::from_secs(60);
    const REQUEST: Duration = Duration::from_secs(10);
    const TICK: Duration = Duration::from_nanos(1);

    fn timed_config() -> Config {
        Config {
            idle_timeout: IDLE,
            request_timeout: REQUEST,
            ..Config::default()
        }
    }

    #[test]
    fn new_connection_expires_after_the_idle_timeout() {
        let start = Instant::now();
        let harness = Harness::starting_at(timed_config(), start);
        assert!(!harness.connection.is_expired(start + IDLE - TICK));
        assert!(harness.connection.is_expired(start + IDLE));
    }

    #[test]
    fn request_timeout_counts_from_the_first_byte_and_trickling_does_not_extend_it() {
        let start = Instant::now();
        let mut harness = Harness::starting_at(timed_config(), start);
        let request = post_echo(b"hello");
        let first_byte = start + Duration::from_secs(30);
        harness.send(&request[..5]);
        assert_eq!(harness.turn_at(first_byte), Outcome::Waiting);
        // More bytes, still incomplete, later on.
        harness.send(&request[5..10]);
        assert_eq!(
            harness.turn_at(first_byte + Duration::from_secs(9)),
            Outcome::Waiting
        );
        assert!(!harness.connection.is_expired(first_byte + REQUEST - TICK));
        assert!(harness.connection.is_expired(first_byte + REQUEST));
    }

    #[test]
    fn blocked_response_gets_the_request_timeout_and_idle_restarts_once_it_left() {
        let start = Instant::now();
        let mut harness = Harness::starting_at(timed_config(), start);
        harness.writable = 3;
        harness.send(GET);
        let blocked = start + Duration::from_secs(1);
        assert_eq!(harness.turn_at(blocked), Outcome::Waiting);
        assert!(harness.connection.is_expired(blocked + REQUEST));

        harness.writable = usize::MAX;
        let drained = blocked + Duration::from_secs(2);
        assert_eq!(harness.turn_at(drained), Outcome::Waiting);
        assert!(!harness.connection.is_expired(drained + IDLE - TICK));
        assert!(harness.connection.is_expired(drained + IDLE));
    }

    #[test]
    fn staying_idle_keeps_the_first_idle_deadline() {
        let start = Instant::now();
        let mut harness = Harness::starting_at(timed_config(), start);
        // A turn with nothing to do, much later, does not push the deadline back.
        assert_eq!(
            harness.turn_at(start + Duration::from_secs(50)),
            Outcome::Waiting
        );
        assert!(harness.connection.is_expired(start + IDLE));
    }
}
