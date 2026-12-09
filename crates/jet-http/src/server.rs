//! The event loop: accepts clients and drives their connections on one thread, taking turns.

use {
    crate::{
        config::{Config, IdleStrategy},
        driver::{Drive, Session},
        error::ServerError,
        handler::Handler,
        memory::ServerMemory,
    },
    mio::{Events, Interest, Poll, Token, Waker, net::TcpListener},
    std::{
        io,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        time::{Duration, Instant},
    },
};

/// The listener's token. Connections use their slot index, which stays below
/// [`MAX_CONNECTIONS`](crate::MAX_CONNECTIONS), so the two highest values are free for the
/// listener and the waker.
const LISTENER: Token = Token(usize::MAX);
/// The waker's token; see [`LISTENER`].
const WAKER: Token = Token(usize::MAX - 1);
/// How often expired connections are looked for, and the longest the loop sleeps.
const TIMER_TICK: Duration = Duration::from_millis(100);
/// Events taken from the poller per pass.
const EVENT_CAPACITY: usize = 256;
/// Clients accepted per pass before the loop serves connections again; the rest are accepted
/// on the next pass.
const ACCEPT_BUDGET: usize = 64;

/// How long one pass may wait in the poller.
///
/// # Arguments
///
/// * `has_pending_work` - A client waits to be accepted, or a connection waits for another
///   turn: the pass must not sleep.
/// * `idle_strategy` - What to do when there is no such work.
///
/// # Returns
///
/// [`Duration::ZERO`] when there is pending work or the strategy is
/// [`IdleStrategy::BusySpin`]; [`TIMER_TICK`] otherwise, so the timeout sweep still runs.
const fn poll_timeout(has_pending_work: bool, idle_strategy: IdleStrategy) -> Duration {
    match (has_pending_work, idle_strategy) {
        (true, _) | (false, IdleStrategy::BusySpin) => Duration::ZERO,
        (false, IdleStrategy::Sleep) => TIMER_TICK,
    }
}

/// A single-threaded HTTP/1.1 server over plain TCP, running in memory the caller formatted.
///
/// [`Server::new`] takes a listening socket the caller bound; [`Server::run`] serves until a
/// [`ShutdownHandle`] stops it. Everything runs on the thread that calls `run`, including the
/// [`Handler`]. Serving allocates nothing: connections live in the [`ServerMemory`] slots.
///
/// # Examples
///
/// ```ignore
/// let memory = ServerMemory::format(region, &params)?;
/// let listener = std::net::TcpListener::bind(address)?;
/// let server = Server::new(listener, Config::default(), memory, handler)?;
/// let shutdown = server.shutdown_handle();
/// std::thread::scope(|scope| {
///     let thread = scope.spawn(move || server.run());
///     // ...
///     shutdown.shutdown();
///     thread.join().unwrap()
/// })?;
/// ```
pub struct Server<'a, H> {
    poll: Poll,
    /// Taken out of the server for the duration of `run`.
    events: Events,
    listener: TcpListener,
    /// The listener may hold clients not accepted yet: the last pass ran out of budget.
    listener_ready: bool,
    memory: ServerMemory<'a>,
    handler: H,
    config: Config,
    shutdown: ShutdownHandle,
}

/// Stops a running [`Server`] from another thread. Cheap to clone.
///
/// # Examples
///
/// ```ignore
/// let shutdown = server.shutdown_handle();
/// let thread = std::thread::spawn(move || server.run());
/// shutdown.shutdown();
/// ```
#[derive(Clone)]
pub struct ShutdownHandle {
    requested: Arc<AtomicBool>,
    waker: Arc<Waker>,
}

impl ShutdownHandle {
    /// Asks the server to stop. [`Server::run`] returns `Ok(())` shortly after, dropping every
    /// open connection without finishing its response.
    ///
    /// Calling it again, or after the server stopped, does nothing.
    pub fn shutdown(&self) {
        self.requested.store(true, Ordering::Release);
        // A failed wake only delays the stop until the loop's next tick.
        let _ = self.waker.wake();
    }
}

impl<'a, H: Handler> Server<'a, H> {
    /// Builds a server around a listening socket the caller bound. Nothing is served until
    /// [`Server::run`].
    ///
    /// The caller chooses the address and any socket options (`SO_REUSEPORT`, backlog, ...)
    /// before handing the listener over; with port 0, read the real port from
    /// [`std::net::TcpListener::local_addr`] first.
    ///
    /// # Arguments
    ///
    /// * `listener` - A bound, listening socket. It is switched to non-blocking mode here, so
    ///   it may be given in either mode.
    /// * `config` - Limits, timeouts and the per-connection budget.
    /// * `memory` - Formatted by [`ServerMemory::format`]; sets how many connections and how
    ///   much buffer each has.
    /// * `handler` - Answers every request.
    ///
    /// # Returns
    ///
    /// The server, ready to [`run`](Server::run).
    ///
    /// # Errors
    ///
    /// [`ServerError::Config`] if `config` does not work with `memory`'s params,
    /// [`ServerError::Io`] if the listener could not be made non-blocking or registered, or
    /// the poller could not be created.
    pub fn new(
        listener: std::net::TcpListener,
        config: Config,
        memory: ServerMemory<'a>,
        handler: H,
    ) -> Result<Self, ServerError> {
        config.validate(memory.params())?;
        let poll = Poll::new()?;
        // mio expects a non-blocking socket; a blocking `accept` would stall the loop.
        listener.set_nonblocking(true)?;
        let mut listener = TcpListener::from_std(listener);
        poll.registry()
            .register(&mut listener, LISTENER, Interest::READABLE)?;
        let waker = Arc::new(Waker::new(poll.registry(), WAKER)?);
        Ok(Self {
            poll,
            events: Events::with_capacity(EVENT_CAPACITY),
            listener,
            listener_ready: false,
            memory,
            handler,
            config,
            shutdown: ShutdownHandle {
                requested: Arc::new(AtomicBool::new(false)),
                waker,
            },
        })
    }

    /// A handle that stops [`Server::run`] from another thread. Take it before `run`, which
    /// consumes the server.
    pub fn shutdown_handle(&self) -> ShutdownHandle {
        self.shutdown.clone()
    }

    /// Serves clients on the calling thread until [`ShutdownHandle::shutdown`] is called.
    ///
    /// Each pass handles the poller's events, accepts up to 64 waiting clients, and gives one
    /// more turn to every connection that used up its [`Config::drive_budget`] on the
    /// previous pass. A pass with such work left does not sleep.
    ///
    /// # Returns
    ///
    /// `Ok(())` after a shutdown request.
    ///
    /// # Errors
    ///
    /// [`ServerError::Io`] if the poller fails, which ends the server. A single client's
    /// failure only closes that client.
    ///
    /// # Panics
    ///
    /// Propagates a panic from the [`Handler`].
    pub fn run(mut self) -> Result<(), ServerError> {
        // `Events::with_capacity(0)` does not allocate.
        let mut events = std::mem::replace(&mut self.events, Events::with_capacity(0));
        let mut last_sweep = Instant::now();
        loop {
            let has_pending_work = self.listener_ready || self.memory.ready_count() > 0;
            let timeout = poll_timeout(has_pending_work, self.config.idle_strategy);
            match self.poll.poll(&mut events, Some(timeout)) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error.into()),
            }
            if self.shutdown.requested.load(Ordering::Acquire) {
                return Ok(());
            }
            let now = Instant::now();
            // Connections that yielded before this pass get one turn each, after the events;
            // one that yields again during this pass waits for the next.
            let yielded_count = self.memory.ready_count();
            for event in &events {
                match event.token() {
                    LISTENER => self.listener_ready = true,
                    // The waker only ends the poll; the shutdown flag was checked above.
                    WAKER => {}
                    // A connection's token is its slot index (see `admit`).
                    Token(slot_index) => self.drive_connection(slot_index, now),
                }
            }
            if self.listener_ready {
                self.accept_pending(now);
            }
            for _ in 0..yielded_count {
                if let Some(slot_index) = self.memory.pop_ready() {
                    self.drive_connection(slot_index, now);
                }
            }
            if now.duration_since(last_sweep) >= TIMER_TICK {
                self.close_expired(now);
                last_sweep = now;
            }
        }
    }

    /// Accepts up to [`ACCEPT_BUDGET`] waiting clients.
    ///
    /// The listener is edge-triggered: `listener_ready` stays set until `accept` would block,
    /// so clients left over by the budget are accepted on the next pass.
    ///
    /// # Arguments
    ///
    /// * `now` - The current time, for the new connections' deadlines.
    fn accept_pending(&mut self, now: Instant) {
        for _ in 0..ACCEPT_BUDGET {
            match self.listener.accept() {
                Ok((socket, _peer)) => self.admit(socket, now),
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    self.listener_ready = false;
                    return;
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => {
                    // Out of file descriptors and the like: retrying at once would spin. Wait
                    // for the next client to arrive.
                    tracing::warn!(%error, "accept failed");
                    self.listener_ready = false;
                    return;
                }
            }
        }
    }

    /// Puts an accepted client in a free slot, or closes it when every slot is taken or it
    /// cannot be registered.
    ///
    /// # Arguments
    ///
    /// * `socket` - The accepted socket.
    /// * `now` - The current time.
    fn admit(&mut self, socket: mio::net::TcpStream, now: Instant) {
        let Some(slot_index) = self.memory.acquire() else {
            tracing::debug!("connection refused: every slot is taken");
            return;
        };
        // Responses are written whole; waiting to coalesce them only adds latency.
        let _ = socket.set_nodelay(true);
        let mut session = Session::new(socket, now, &self.config);
        // Both interests, once: the poller is edge-triggered, and a connection is driven until
        // its socket would block (or put on the ready queue), so an edge is never lost.
        if let Err(error) = self.poll.registry().register(
            session.socket_mut(),
            Token(slot_index),
            Interest::READABLE | Interest::WRITABLE,
        ) {
            tracing::warn!(%error, "could not register a connection");
            self.memory.release(slot_index);
            return;
        }
        if let Some(slot) = self.memory.slot_mut(slot_index) {
            slot.session = Some(session);
        }
    }

    /// Gives one connection a turn, then queues it for another, removes it, or leaves it to
    /// wait for its next event.
    ///
    /// # Arguments
    ///
    /// * `slot_index` - The connection's slot. Ignored if the slot is empty: an event or a
    ///   queue entry for a connection closed earlier.
    /// * `now` - The current time.
    fn drive_connection(&mut self, slot_index: usize, now: Instant) {
        let Some(slot) = self.memory.slot_mut(slot_index) else {
            return;
        };
        let Some(session) = slot.session.as_mut() else {
            return;
        };
        match session.drive(&mut slot.buffers, &mut self.handler, &self.config, now) {
            Drive::Waiting => {}
            Drive::Yielded => self.memory.push_ready(slot_index),
            Drive::Close => self.remove_connection(slot_index),
        }
    }

    /// Closes every connection whose deadline has passed.
    ///
    /// # Arguments
    ///
    /// * `now` - The current time.
    fn close_expired(&mut self, now: Instant) {
        for slot_index in 0..self.memory.slot_count() {
            let expired = self
                .memory
                .slot_mut(slot_index)
                .and_then(|slot| slot.session.as_ref())
                .is_some_and(|session| session.is_expired(now));
            if expired {
                tracing::debug!("closing an expired connection");
                self.remove_connection(slot_index);
            }
        }
    }

    /// Deregisters and closes the connection in `slot_index` and frees the slot. A ready-queue
    /// entry for it stays and is skipped when popped.
    ///
    /// # Arguments
    ///
    /// * `slot_index` - A slot holding a connection.
    fn remove_connection(&mut self, slot_index: usize) {
        let Some(mut session) = self
            .memory
            .slot_mut(slot_index)
            .and_then(|slot| slot.session.take())
        else {
            return;
        };
        let _ = self.poll.registry().deregister(session.socket_mut());
        // Dropping the session closes its socket.
        drop(session);
        self.memory.release(slot_index);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sleep_waits_one_tick_when_idle() {
        assert_eq!(poll_timeout(false, IdleStrategy::Sleep), TIMER_TICK);
    }

    #[test]
    fn sleep_does_not_wait_with_pending_work() {
        assert_eq!(poll_timeout(true, IdleStrategy::Sleep), Duration::ZERO);
    }

    #[test]
    fn busy_spin_never_waits() {
        assert_eq!(poll_timeout(false, IdleStrategy::BusySpin), Duration::ZERO);
        assert_eq!(poll_timeout(true, IdleStrategy::BusySpin), Duration::ZERO);
    }
}
