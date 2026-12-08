//! Moves a connection's bytes between its [`Transport`] and the sans-IO [`Connection`].

use {
    crate::{
        config::Config,
        connection::{Action, Buffers, Connection, TransportState},
        handler::Handler,
        transport::Transport,
    },
    mio::net::TcpStream,
    std::{io, time::Instant},
};

/// What the server does with a connection after [`Session::drive`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Drive {
    /// The socket would block: wait for its next event.
    Waiting,
    /// The budget ran out with work possibly left: give it another turn without waiting for
    /// an event, since none may come (the poller is edge-triggered).
    Yielded,
    /// Finished: deregister and drop it.
    Close,
}

/// A place for one connection: its buffers, kept for the server's lifetime, and the session
/// using them, if any.
pub(crate) struct ConnectionSlot<'a> {
    pub buffers: Buffers<'a>,
    pub session: Option<Session>,
    /// The slot is in the server's ready queue (see `ServerMemory::push_ready`).
    pub queued: bool,
}

impl<'a> ConnectionSlot<'a> {
    /// A free slot owning `buffers`.
    ///
    /// # Arguments
    ///
    /// * `buffers` - The slot's receive and send buffers.
    pub(crate) const fn new(buffers: Buffers<'a>) -> Self {
        Self {
            buffers,
            session: None,
            queued: false,
        }
    }
}

/// An accepted client: its byte stream and its HTTP state.
///
/// # Examples
///
/// ```ignore
/// let mut session = Session::new(Transport::plain(socket), now, &config);
/// match session.drive(&mut slot.buffers, &mut handler, &config, now) {
///     Drive::Waiting => {}
///     Drive::Yielded => memory.push_ready(slot_index),
///     Drive::Close => session.close(),
/// }
/// ```
pub(crate) struct Session {
    transport: Transport,
    connection: Connection,
}

impl Session {
    /// Starts a session for a freshly accepted client.
    ///
    /// # Arguments
    ///
    /// * `transport` - The client's stream.
    /// * `now` - The current time.
    /// * `config` - Supplies the timeouts.
    ///
    /// # Returns
    ///
    /// A session waiting for its first request.
    pub(crate) fn new(transport: Transport, now: Instant, config: &Config) -> Self {
        let connection = Connection::new(now, config, transport_state(&transport));
        Self {
            transport,
            connection,
        }
    }

    /// The socket, for registering with the poller.
    pub(crate) const fn socket_mut(&mut self) -> &mut TcpStream {
        self.transport.socket_mut()
    }

    /// Whether the connection has outlived its timeout.
    ///
    /// # Arguments
    ///
    /// * `now` - The current time.
    ///
    /// # Returns
    ///
    /// `true` once its deadline has passed.
    pub(crate) fn is_expired(&self, now: Instant) -> bool {
        self.connection.is_expired(now)
    }

    /// Closes the stream politely; call once, after the socket is deregistered.
    pub(crate) fn close(mut self) {
        self.transport.close();
    }

    /// Gives the connection one turn: does the I/O its actions ask for until the socket would
    /// block, the budget runs out, or the connection is finished.
    ///
    /// # Arguments
    ///
    /// * `buffers` - The slot's buffers.
    /// * `handler` - Answers each complete request.
    /// * `config` - Supplies limits, timeouts and the budget.
    /// * `now` - The current time.
    ///
    /// # Returns
    ///
    /// [`Drive::Waiting`], [`Drive::Yielded`] or [`Drive::Close`]; see each. Any I/O error
    /// other than "would block" or "interrupted" closes the connection.
    pub(crate) fn drive<H: Handler>(
        &mut self,
        buffers: &mut Buffers<'_>,
        handler: &mut H,
        config: &Config,
        now: Instant,
    ) -> Drive {
        let transport = &mut self.transport;
        let mut turn = self.connection.turn(config);
        let outcome = loop {
            match turn.next_action(buffers, handler) {
                Action::Send(bytes) => match transport.write(bytes) {
                    // `Transport::write` takes at least one byte or reports "would block".
                    Ok(0) => break Drive::Close,
                    Ok(written) => turn.on_sent(written),
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                        break Drive::Waiting;
                    }
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                    Err(_) => break Drive::Close,
                },
                Action::Receive(space) => {
                    // Over TLS, bytes accepted earlier (a handshake flight, the end of a
                    // response) leave before more is read, so a client that stops reading
                    // stops being served.
                    if transport.flush().is_err() {
                        break Drive::Close;
                    }
                    if transport.has_unsent_bytes() {
                        break Drive::Waiting;
                    }
                    match transport.read(space) {
                        Ok(0) => turn.on_peer_finished(),
                        Ok(read) => turn.on_received(read),
                        Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                            break Drive::Waiting;
                        }
                        Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                        Err(_) => break Drive::Close,
                    }
                }
                Action::Yield => break Drive::Yielded,
                // Over TLS, the last response may still be in the session: let it leave first.
                Action::Close => match transport.flush() {
                    Ok(()) if transport.has_unsent_bytes() => break Drive::Waiting,
                    _ => break Drive::Close,
                },
            }
        };
        turn.finish(now, transport_state(transport));
        outcome
    }
}

/// What `transport` is doing, for the connection's deadline.
///
/// # Arguments
///
/// * `transport` - The client's stream.
///
/// # Returns
///
/// Whether it holds unsent bytes and whether its TLS handshake is running.
fn transport_state(transport: &Transport) -> TransportState {
    TransportState {
        has_unsent_bytes: transport.has_unsent_bytes(),
        is_handshaking: transport.is_handshaking(),
    }
}
