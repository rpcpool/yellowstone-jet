//! A non-blocking byte stream that is either plain TCP or TLS over TCP.
//!
//! The connection logic above it reads and writes bytes and never learns which one it has.
//! Every method follows `std::io` rules for a non-blocking socket: [`io::ErrorKind::WouldBlock`]
//! means "try again after the next event".

use {
    mio::net::TcpStream,
    rustls::ServerConnection,
    std::{
        io::{self, Read, Write},
        sync::Arc,
    },
};

/// Most plaintext rustls may hold for a TLS connection before [`Transport::write`] reports
/// [`io::ErrorKind::WouldBlock`]. Bounds memory when the client reads slowly.
const TLS_WRITE_BUFFER_LIMIT: usize = 64 * 1024;

/// A client's byte stream, plain or TLS.
pub(crate) enum Transport {
    /// Plain TCP.
    Plain(TcpStream),
    /// TLS over TCP. Boxed because a rustls session is large next to a bare socket.
    Tls(Box<TlsTransport>),
}

/// A TCP socket and the rustls session that encrypts it.
pub(crate) struct TlsTransport {
    socket: TcpStream,
    session: ServerConnection,
}

impl Transport {
    /// Wraps a freshly accepted socket without TLS.
    ///
    /// # Arguments
    ///
    /// * `socket` - The accepted, non-blocking socket.
    ///
    /// # Returns
    ///
    /// A plain [`Transport`].
    pub(crate) const fn plain(socket: TcpStream) -> Self {
        Self::Plain(socket)
    }

    /// Wraps a freshly accepted socket in a new TLS session. The handshake runs as bytes
    /// arrive through [`Transport::read`].
    ///
    /// # Arguments
    ///
    /// * `socket` - The accepted, non-blocking socket.
    /// * `config` - The TLS configuration to serve with.
    ///
    /// # Returns
    ///
    /// A TLS [`Transport`] waiting for the client's hello.
    ///
    /// # Errors
    ///
    /// Returns the [`rustls::Error`] when `config` cannot start a session. The socket is
    /// dropped, which closes it.
    pub(crate) fn tls(
        socket: TcpStream,
        config: Arc<rustls::ServerConfig>,
    ) -> Result<Self, rustls::Error> {
        let mut session = ServerConnection::new(config)?;
        session.set_buffer_limit(Some(TLS_WRITE_BUFFER_LIMIT));
        Ok(Self::Tls(Box::new(TlsTransport { socket, session })))
    }

    /// The underlying socket, for registering with the poller.
    ///
    /// # Returns
    ///
    /// The mio socket.
    pub(crate) const fn socket_mut(&mut self) -> &mut TcpStream {
        match self {
            Self::Plain(socket) => socket,
            Self::Tls(tls) => &mut tls.socket,
        }
    }

    /// Reads decrypted bytes.
    ///
    /// Over TLS this also drives the handshake and sends whatever the session has to answer.
    ///
    /// # Arguments
    ///
    /// * `buf` - Where to put the bytes; must not be empty.
    ///
    /// # Returns
    ///
    /// The number of bytes read; `0` means the peer closed its sending side.
    ///
    /// # Errors
    ///
    /// [`io::ErrorKind::WouldBlock`] when no bytes are available yet. Any other error (a
    /// reset, a TLS protocol violation) is final: close the connection.
    pub(crate) fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Plain(socket) => socket.read(buf),
            Self::Tls(tls) => tls.read(buf),
        }
    }

    /// Writes bytes toward the peer, as many as fit right now.
    ///
    /// # Arguments
    ///
    /// * `buf` - The bytes to send; must not be empty.
    ///
    /// # Returns
    ///
    /// The number of bytes accepted, at least 1. The rest must be offered again.
    ///
    /// # Errors
    ///
    /// [`io::ErrorKind::WouldBlock`] when nothing can be accepted until the socket drains.
    /// Any other error is final: close the connection.
    pub(crate) fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Self::Plain(socket) => socket.write(buf),
            Self::Tls(tls) => tls.write(buf),
        }
    }

    /// Whether bytes are waiting to leave the socket that [`Transport::write`] already
    /// accepted. Always `false` for plain TCP, which hands every accepted byte to the kernel.
    ///
    /// # Returns
    ///
    /// `true` if a [`Transport::flush`] is still needed.
    pub(crate) fn has_unsent_bytes(&self) -> bool {
        match self {
            Self::Plain(_) => false,
            Self::Tls(tls) => tls.session.wants_write(),
        }
    }

    /// Pushes accepted bytes the TLS session still holds into the socket.
    ///
    /// # Errors
    ///
    /// A final I/O error. A full socket is not an error: check [`Transport::has_unsent_bytes`]
    /// afterwards.
    pub(crate) fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Plain(_) => Ok(()),
            Self::Tls(tls) => tls.flush_session(),
        }
    }

    /// Whether the TLS handshake is still running. Always `false` for plain TCP.
    ///
    /// # Returns
    ///
    /// `true` while the client has not finished the handshake.
    pub(crate) fn is_handshaking(&self) -> bool {
        match self {
            Self::Plain(_) => false,
            Self::Tls(tls) => tls.session.is_handshaking(),
        }
    }

    /// Ends the stream politely and best effort: sends TLS `close_notify` if it fits. The
    /// socket closes when `self` is dropped.
    pub(crate) fn close(&mut self) {
        if let Self::Tls(tls) = self {
            tls.session.send_close_notify();
            let _ = tls.flush_session();
        }
    }
}

impl TlsTransport {
    /// Writes the session's pending encrypted bytes to the socket until it is empty or the
    /// socket is full.
    ///
    /// # Errors
    ///
    /// A final I/O error. [`io::ErrorKind::WouldBlock`] is swallowed.
    fn flush_session(&mut self) -> io::Result<()> {
        while self.session.wants_write() {
            match self.session.write_tls(&mut self.socket) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(()),
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    /// See [`Transport::read`].
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        loop {
            // Decrypted bytes first: they may already be buffered although the socket is empty.
            match self.session.reader().read(buf) {
                Ok(read) => return Ok(read),
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                // The peer closed the TCP stream without `close_notify`. HTTP framing does not
                // depend on it, so treat it as an ordinary close.
                Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => return Ok(0),
                Err(error) => return Err(error),
            }
            match self.session.read_tls(&mut self.socket) {
                Ok(0) => return Ok(0),
                Ok(_) => {
                    let processed = self.session.process_new_packets();
                    // Send what the session produced (handshake flight, or a fatal alert) even
                    // when processing failed.
                    let flushed = self.flush_session();
                    if let Err(error) = processed {
                        return Err(io::Error::new(io::ErrorKind::InvalidData, error));
                    }
                    flushed?;
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
    }

    /// See [`Transport::write`].
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        // Free room in the session's buffer first.
        self.flush_session()?;
        let accepted = self.session.writer().write(buf)?;
        self.flush_session()?;
        if accepted == 0 && !buf.is_empty() {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        Ok(accepted)
    }
}
