//! Errors returned when formatting memory for, building or running a
//! [`Server`](crate::Server).

use std::io;

/// A [`ServerParams`](crate::ServerParams) setting that
/// [`ServerParams::validate`](crate::ServerParams::validate) refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ParamsError {
    /// `max_connections` is zero, so the server could never accept a client.
    #[error("`max_connections` must be at least 1")]
    NoConnections,
    /// `max_connections` is above [`MAX_CONNECTIONS`](crate::MAX_CONNECTIONS).
    #[error("`max_connections` must be at most {}", crate::MAX_CONNECTIONS)]
    TooManyConnections,
    /// `connection_scratch_bytes` is below
    /// [`MIN_CONNECTION_SCRATCH_BYTES`](crate::MIN_CONNECTION_SCRATCH_BYTES): the send half
    /// could not hold the server's own error responses.
    #[error(
        "`connection_scratch_bytes` must be at least {}",
        crate::MIN_CONNECTION_SCRATCH_BYTES
    )]
    ScratchTooSmall,
    /// `connection_scratch_bytes` is above
    /// [`MAX_CONNECTION_SCRATCH_BYTES`](crate::MAX_CONNECTION_SCRATCH_BYTES).
    #[error(
        "`connection_scratch_bytes` must be at most {}",
        crate::MAX_CONNECTION_SCRATCH_BYTES
    )]
    ScratchTooLarge,
}

/// The region given to [`ServerMemory::format`](crate::ServerMemory::format) is shorter than
/// the params' footprint.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("memory region has {available} bytes, the params need {needed}")]
pub struct RegionTooSmall {
    /// [`ServerParams::footprint`](crate::ServerParams::footprint) of the params.
    pub needed: usize,
    /// Length of the region given.
    pub available: usize,
}

/// Why [`ServerMemory::format`](crate::ServerMemory::format) refused a region.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum FormatError {
    /// The params are invalid; nothing was written.
    #[error("invalid params: {0}")]
    Params(#[from] ParamsError),
    /// The region does not start at a multiple of
    /// [`ServerParams::ALIGNMENT`](crate::ServerParams::ALIGNMENT); the value is its address.
    #[error("memory region at {0:#x} is not aligned to {alignment}", alignment = crate::ServerParams::ALIGNMENT)]
    Misaligned(usize),
    /// The region is too short; it needs [`ServerParams::footprint`](crate::ServerParams::footprint) bytes.
    #[error(transparent)]
    TooSmall(#[from] RegionTooSmall),
}

/// The request limits need more room than a connection's receive buffer has.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error(
    "`max_head_bytes` + `max_body_bytes` is {request_bytes}, the receive buffer holds {receive_bytes}"
)]
pub struct RequestExceedsReceiveBuffer {
    /// `max_head_bytes + max_body_bytes`, saturated at `usize::MAX`.
    pub request_bytes: usize,
    /// [`ServerParams::receive_bytes`](crate::ServerParams::receive_bytes) of the memory.
    pub receive_bytes: usize,
}

/// A [`Config`](crate::Config) setting that [`Config::validate`](crate::Config::validate)
/// refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ConfigError {
    /// `max_head_bytes` is zero, so no request head could ever fit.
    #[error("`max_head_bytes` must be at least 1")]
    NoHeadBytes,
    /// The largest request would not fit a connection's receive buffer: lower the limits or
    /// raise `connection_scratch_bytes`.
    #[error(transparent)]
    RequestExceedsReceiveBuffer(#[from] RequestExceedsReceiveBuffer),
    /// `idle_timeout` is zero, so every keep-alive connection would expire at once.
    #[error("`idle_timeout` must not be zero")]
    ZeroIdleTimeout,
    /// `request_timeout` is zero, so every request would expire before it was read.
    #[error("`request_timeout` must not be zero")]
    ZeroRequestTimeout,
    /// `drive_budget` is zero, so no connection could ever make progress.
    #[error("`drive_budget` must be at least 1")]
    ZeroDriveBudget,
}

/// Why [`Server::new`](crate::Server::new) or [`Server::run`](crate::Server::run) failed.
#[derive(Debug, thiserror::Error)]
pub enum ServerError {
    /// The [`Config`](crate::Config) was refused; the listener was not touched.
    #[error("invalid configuration: {0}")]
    Config(#[from] ConfigError),
    /// The operating system refused a socket or poller operation. A failure inside `run`
    /// ends the server.
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
}
