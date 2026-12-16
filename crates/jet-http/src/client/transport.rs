//! A non-blocking byte stream to the server: plain TCP, or TLS over TCP.
//!
//! The connection logic above it reads and writes bytes and never learns which one it has.
//! Every method follows `std::io` rules for a non-blocking socket:
//! [`io::ErrorKind::WouldBlock`] means "try again after the next event".

use {
    mio::net::TcpStream,
    rustls::{ClientConnection, pki_types::ServerName},
    std::{
        io::{self, Read, Write},
        sync::Arc,
    },
};

/// Most plaintext rustls may hold before [`Transport::write`] reports
/// [`io::ErrorKind::WouldBlock`]. Bounds rustls's buffer while a large body drains.
const TLS_WRITE_BUFFER_LIMIT: usize = 64 * 1024;

/// The byte stream of one connection.
pub(crate) enum Transport {
    Plain(TcpStream),
    /// Boxed because a rustls session is large next to a bare socket.
    Tls(Box<TlsTransport>),
}

pub(crate) struct TlsTransport {
    socket: TcpStream,
    session: ClientConnection,
}

impl Transport {
    /// Starts a TLS session over `socket` for `server_name`; the handshake runs in
    /// [`Transport::drive_handshake`].
    ///
    /// # Errors
    ///
    /// The [`rustls::Error`] when `config` cannot start a session.
    pub(crate) fn tls(
        socket: TcpStream,
        config: Arc<rustls::ClientConfig>,
        server_name: ServerName<'static>,
    ) -> Result<Self, rustls::Error> {
        let mut session = ClientConnection::new(config, server_name)?;
        session.set_buffer_limit(Some(TLS_WRITE_BUFFER_LIMIT));
        Ok(Self::Tls(Box::new(TlsTransport { socket, session })))
    }

    pub(crate) const fn socket(&self) -> &TcpStream {
        match self {
            Self::Plain(socket) => socket,
            Self::Tls(tls) => &tls.socket,
        }
    }

    pub(crate) const fn socket_mut(&mut self) -> &mut TcpStream {
        match self {
            Self::Plain(socket) => socket,
            Self::Tls(tls) => &mut tls.socket,
        }
    }

    /// Advances the TLS handshake as far as the socket allows. `Ok(true)` once it is done
    /// (at once for plain TCP), `Ok(false)` while it waits for the server.
    ///
    /// Reads until the socket would block, so a readable edge is never left unconsumed.
    ///
    /// # Errors
    ///
    /// A final I/O error, [`io::ErrorKind::InvalidData`] wrapping the [`rustls::Error`] for a
    /// failed handshake (an untrusted certificate, say), or
    /// [`io::ErrorKind::UnexpectedEof`] when the server closes first.
    pub(crate) fn drive_handshake(&mut self) -> io::Result<bool> {
        let Self::Tls(tls) = self else {
            return Ok(true);
        };
        loop {
            tls.flush_session()?;
            if !tls.session.is_handshaking() {
                return Ok(true);
            }
            match tls.session.read_tls(&mut tls.socket) {
                Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
                Ok(_) => tls.process()?,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(false),
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
    }

    /// Reads decrypted bytes into `buf`, which is not empty. `Ok(0)` means the server closed
    /// its sending side.
    ///
    /// # Errors
    ///
    /// [`io::ErrorKind::WouldBlock`] when nothing is available yet. Any other error (a reset,
    /// a TLS alert) is final.
    pub(crate) fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Plain(socket) => socket.read(buf),
            Self::Tls(tls) => tls.read(buf),
        }
    }

    /// Writes as much of `buf`, which is not empty, as fits now; returns how much, at least 1.
    ///
    /// # Errors
    ///
    /// [`io::ErrorKind::WouldBlock`] when nothing fits until the socket drains. Any other
    /// error is final.
    pub(crate) fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Self::Plain(socket) => socket.write(buf),
            Self::Tls(tls) => tls.write(buf),
        }
    }

    /// Pushes bytes [`Transport::write`] accepted but rustls still holds into the socket. A
    /// full socket is not an error: the rest goes on the next call.
    ///
    /// # Errors
    ///
    /// A final I/O error.
    pub(crate) fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Plain(_) => Ok(()),
            Self::Tls(tls) => tls.flush_session(),
        }
    }

    /// Sends TLS `close_notify` if it fits, best effort. The socket closes when `self` drops.
    pub(crate) fn close(&mut self) {
        if let Self::Tls(tls) = self {
            tls.session.send_close_notify();
            let _ = tls.flush_session();
        }
    }
}

impl TlsTransport {
    /// Writes the session's pending encrypted bytes until it has none or the socket is full.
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

    /// Processes records just read, and sends what that produced (a handshake flight, or a
    /// fatal alert) even when processing failed.
    fn process(&mut self) -> io::Result<()> {
        let processed = self.session.process_new_packets();
        let flushed = self.flush_session();
        if let Err(error) = processed {
            return Err(io::Error::new(io::ErrorKind::InvalidData, error));
        }
        flushed
    }

    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        loop {
            // Decrypted bytes first: they may be buffered although the socket is empty.
            match self.session.reader().read(buf) {
                Ok(read) => return Ok(read),
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                // The server closed TCP without `close_notify`. HTTP framing does not depend on
                // it, so this is an ordinary close.
                Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => return Ok(0),
                Err(error) => return Err(error),
            }
            match self.session.read_tls(&mut self.socket) {
                Ok(0) => return Ok(0),
                Ok(_) => self.process()?,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
    }

    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        // Free room in the session's buffer first.
        self.flush_session()?;
        let accepted = self.session.writer().write(buf)?;
        self.flush_session()?;
        if accepted == 0 {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        Ok(accepted)
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        std::{
            net::TcpListener,
            time::{Duration, Instant},
        },
    };

    /// A connected plain transport and the peer's blocking socket.
    fn plain_pair() -> (Transport, std::net::TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let socket = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (peer, _) = listener.accept().unwrap();
        (Transport::Plain(socket), peer)
    }

    #[test]
    fn plain_handshake_is_done_at_once() {
        let (mut transport, _peer) = plain_pair();
        assert!(transport.drive_handshake().unwrap());
        transport.flush().unwrap();
    }

    #[test]
    fn plain_bytes_pass_both_ways_and_an_empty_socket_would_block() {
        let (mut transport, mut peer) = plain_pair();
        let mut buffer = [0u8; 16];
        assert_eq!(
            transport.read(&mut buffer).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        let deadline = Instant::now() + Duration::from_secs(10);
        let written = loop {
            match transport.write(b"ping") {
                Ok(written) => break written,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                Err(error) => panic!("{error}"),
            }
            assert!(Instant::now() < deadline);
        };
        assert_eq!(written, 4);
        let mut received = [0u8; 4];
        peer.read_exact(&mut received).unwrap();
        assert_eq!(&received, b"ping");
        peer.write_all(b"pong").unwrap();
        drop(peer);
        let mut collected = Vec::new();
        loop {
            match transport.read(&mut buffer) {
                Ok(0) => break,
                Ok(read) => collected.extend_from_slice(&buffer[..read]),
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    assert!(Instant::now() < deadline);
                }
                Err(error) => panic!("{error}"),
            }
        }
        assert_eq!(collected, b"pong");
    }
}
