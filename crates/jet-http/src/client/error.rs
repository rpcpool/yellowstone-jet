//! Errors from setting up a [`Client`](super::Client), building a request, and the requests
//! themselves.

use {crate::error::RegionTooSmall, std::io};

/// A [`ClientParams`](super::ClientParams) setting that
/// [`ClientParams::validate`](super::ClientParams::validate) refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ClientParamsError {
    /// `max_connections` is zero, so no request could ever be sent.
    #[error("`max_connections` must be at least 1")]
    NoConnections,
    /// `max_connections` is above [`MAX_CLIENT_CONNECTIONS`](super::MAX_CLIENT_CONNECTIONS).
    #[error("`max_connections` must be at most {}", super::MAX_CLIENT_CONNECTIONS)]
    TooManyConnections,
    /// `request_bytes` is below [`MIN_REQUEST_BYTES`](super::MIN_REQUEST_BYTES).
    #[error("`request_bytes` must be at least {}", super::MIN_REQUEST_BYTES)]
    RequestBufferTooSmall,
    /// `request_bytes` is above [`MAX_BUFFER_BYTES`](super::MAX_BUFFER_BYTES).
    #[error("`request_bytes` must be at most {}", super::MAX_BUFFER_BYTES)]
    RequestBufferTooLarge,
    /// `response_bytes` is below [`MIN_RESPONSE_BYTES`](super::MIN_RESPONSE_BYTES).
    #[error("`response_bytes` must be at least {}", super::MIN_RESPONSE_BYTES)]
    ResponseBufferTooSmall,
    /// `response_bytes` is above [`MAX_BUFFER_BYTES`](super::MAX_BUFFER_BYTES).
    #[error("`response_bytes` must be at most {}", super::MAX_BUFFER_BYTES)]
    ResponseBufferTooLarge,
}

/// Why [`ClientMemory::format`](super::ClientMemory::format) refused a region. Nothing is
/// written in any case.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ClientFormatError {
    /// The params are invalid.
    #[error("invalid params: {0}")]
    Params(#[from] ClientParamsError),
    /// The region does not start at a multiple of
    /// [`ClientParams::ALIGNMENT`](super::ClientParams::ALIGNMENT); the value is its address.
    #[error("memory region at {0:#x} is not aligned to {alignment}", alignment = super::ClientParams::ALIGNMENT)]
    Misaligned(usize),
    /// The region is shorter than [`ClientParams::footprint`](super::ClientParams::footprint).
    #[error(transparent)]
    TooSmall(#[from] RegionTooSmall),
}

/// A [`ClientConfig`](super::ClientConfig) setting that
/// [`ClientConfig::validate`](super::ClientConfig::validate) refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ClientConfigError {
    /// `max_head_bytes` is below [`MIN_HEAD_BYTES`](super::MIN_HEAD_BYTES).
    #[error("`max_head_bytes` must be at least {}", super::MIN_HEAD_BYTES)]
    HeadTooSmall,
    /// `max_head_bytes` is larger than the request buffer, which holds the head and the body.
    #[error("`max_head_bytes` is {max_head_bytes}, the request buffer holds {request_bytes}")]
    HeadExceedsRequestBuffer {
        /// The configured `max_head_bytes`.
        max_head_bytes: usize,
        /// The memory's `request_bytes`.
        request_bytes: usize,
    },
    /// `request_timeout` is zero, so every request would time out.
    #[error("`request_timeout` must be positive")]
    ZeroRequestTimeout,
    /// `idle_timeout` is zero, so no connection would ever be reused.
    #[error("`idle_timeout` must be positive")]
    ZeroIdleTimeout,
}

/// Why [`Endpoint::plain`](super::Endpoint::plain) or [`Endpoint::tls`](super::Endpoint::tls)
/// failed.
#[derive(Debug, thiserror::Error)]
pub enum EndpointError {
    /// The host is neither an IP address nor a name of letters, digits, `-`, `.` and `_`.
    #[error("invalid host: use a DNS name or an IP address, IPv6 without brackets")]
    InvalidHost,
    /// The system resolver failed, for example because the name does not exist or no DNS
    /// server answered. A retry may succeed.
    #[error("cannot resolve the host: {0}")]
    Resolve(io::Error),
    /// The system resolver returned no address.
    #[error("the host resolved to no address")]
    NoAddress,
}

/// Why [`Client::new`](super::Client::new) failed.
#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    /// The config does not work with the memory's params.
    #[error("invalid config: {0}")]
    Config(#[from] ClientConfigError),
    /// The poller could not be created.
    #[error("cannot create the poller: {0}")]
    Io(#[from] io::Error),
}

/// Why a request was not sent. Returned at once by
/// [`RequestWriter::send`](super::RequestWriter::send); the connection stays free and the
/// same request fails again unchanged.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SendError {
    /// The method is empty or not an HTTP token.
    #[error("invalid method")]
    InvalidMethod,
    /// The target is empty or holds a space or control character.
    #[error("invalid request target")]
    InvalidTarget,
    /// A header name is not an HTTP token, or its value holds CR, LF or NUL.
    #[error("invalid header field")]
    InvalidHeader,
    /// A header the client writes itself was given: `host`, `content-length` or
    /// `transfer-encoding`.
    #[error("header set by the client: host, content-length or transfer-encoding")]
    ReservedHeader,
    /// The request line and headers do not fit
    /// [`ClientConfig::max_head_bytes`](super::ClientConfig::max_head_bytes).
    #[error("request head larger than `max_head_bytes`")]
    HeadTooLarge,
    /// The body does not fit the request buffer after the head area.
    #[error("request body of {body_bytes} bytes, the buffer holds {capacity}")]
    BodyTooLarge {
        /// Length of the body given.
        body_bytes: usize,
        /// [`RequestWriter::body_capacity`](super::RequestWriter::body_capacity).
        capacity: usize,
    },
}

/// Why a sent request got no response. The connection it used is closed.
#[derive(Debug, thiserror::Error)]
pub enum RequestError {
    /// The TCP connection could not be opened (refused, unreachable). Nothing was sent.
    #[error("connect failed: {0}")]
    Connect(io::Error),
    /// The TLS handshake failed (an untrusted certificate, a protocol error). Nothing was
    /// sent.
    #[error("TLS handshake failed: {0}")]
    Tls(io::Error),
    /// Reading or writing failed after the connection was open, for example a reset. The
    /// request may have reached the server.
    #[error("connection failed: {0}")]
    Io(io::Error),
    /// The server closed the connection before sending any byte of a response. The request
    /// may have reached the server: a reused connection the server was closing at the same
    /// moment ends this way. Retrying is safe only if the request is idempotent.
    #[error("connection closed before the response")]
    ConnectionClosed,
    /// The server closed the connection partway through the response.
    #[error("connection closed partway through the response")]
    Truncated,
    /// The response is not valid HTTP/1.1; the text says what is wrong.
    #[error("malformed response: {0}")]
    Malformed(&'static str),
    /// The response does not fit [`ClientParams::response_bytes`](super::ClientParams).
    #[error("response larger than the response buffer")]
    ResponseTooLarge,
    /// No complete response within
    /// [`ClientConfig::request_timeout`](super::ClientConfig::request_timeout) of the send.
    #[error("request timed out")]
    TimedOut,
}
