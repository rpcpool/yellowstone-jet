//! Client settings: the request head area and the timeouts.

use {
    super::{ClientParams, error::ClientConfigError},
    std::time::Duration,
};

/// Smallest [`ClientConfig::max_head_bytes`]: a request line, a `host` and a
/// `content-length`.
pub const MIN_HEAD_BYTES: usize = 64;

/// Settings for a [`Client`](super::Client). Start from [`ClientConfig::default`] and
/// override fields; [`Client::new`](super::Client::new) validates them against the memory's
/// params.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientConfig {
    /// Bytes at the start of each request buffer kept for the request line and headers; the
    /// body gets the rest, `request_bytes - max_head_bytes`.
    pub max_head_bytes: usize,
    /// How long a request may take, from
    /// [`RequestWriter::send`](super::RequestWriter::send) to the last byte of its
    /// response, connecting and the TLS handshake included.
    pub request_timeout: Duration,
    /// How long an open connection may wait unused before the client closes it. Keep it below
    /// the server's own keep-alive timeout (10 s for ClickHouse by default), so the client
    /// does not send on a connection the server is closing.
    pub idle_timeout: Duration,
}

impl Default for ClientConfig {
    /// 4 KiB of head, 10 s per request, 5 s idle.
    fn default() -> Self {
        Self {
            max_head_bytes: 4 * 1024,
            request_timeout: Duration::from_secs(10),
            idle_timeout: Duration::from_secs(5),
        }
    }
}

impl ClientConfig {
    /// Checks that every setting works with memory formatted for `params`.
    ///
    /// # Errors
    ///
    /// The first [`ClientConfigError`] that applies, in the order the variants are declared.
    pub const fn validate(&self, params: &ClientParams) -> Result<(), ClientConfigError> {
        if self.max_head_bytes < MIN_HEAD_BYTES {
            return Err(ClientConfigError::HeadTooSmall);
        }
        if self.max_head_bytes > params.request_bytes {
            return Err(ClientConfigError::HeadExceedsRequestBuffer {
                max_head_bytes: self.max_head_bytes,
                request_bytes: params.request_bytes,
            });
        }
        if self.request_timeout.is_zero() {
            return Err(ClientConfigError::ZeroRequestTimeout);
        }
        if self.idle_timeout.is_zero() {
            return Err(ClientConfigError::ZeroIdleTimeout);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PARAMS: ClientParams = ClientParams {
        max_connections: 1,
        request_bytes: 8 * 1024,
        response_bytes: 1024,
    };

    #[test]
    fn default_config_validates_against_default_params() {
        assert_eq!(
            ClientConfig::default().validate(&ClientParams::default()),
            Ok(())
        );
    }

    #[test]
    fn head_limits_are_inclusive() {
        let smallest = ClientConfig {
            max_head_bytes: MIN_HEAD_BYTES,
            ..ClientConfig::default()
        };
        assert_eq!(smallest.validate(&PARAMS), Ok(()));
        let too_small = ClientConfig {
            max_head_bytes: MIN_HEAD_BYTES - 1,
            ..ClientConfig::default()
        };
        assert_eq!(
            too_small.validate(&PARAMS),
            Err(ClientConfigError::HeadTooSmall)
        );
        let whole_buffer = ClientConfig {
            max_head_bytes: PARAMS.request_bytes,
            ..ClientConfig::default()
        };
        assert_eq!(whole_buffer.validate(&PARAMS), Ok(()));
        let one_past = ClientConfig {
            max_head_bytes: PARAMS.request_bytes + 1,
            ..ClientConfig::default()
        };
        assert_eq!(
            one_past.validate(&PARAMS),
            Err(ClientConfigError::HeadExceedsRequestBuffer {
                max_head_bytes: PARAMS.request_bytes + 1,
                request_bytes: PARAMS.request_bytes,
            })
        );
    }

    #[test]
    fn zero_timeouts_are_refused() {
        let no_request_timeout = ClientConfig {
            request_timeout: Duration::ZERO,
            ..ClientConfig::default()
        };
        assert_eq!(
            no_request_timeout.validate(&PARAMS),
            Err(ClientConfigError::ZeroRequestTimeout)
        );
        let no_idle_timeout = ClientConfig {
            idle_timeout: Duration::ZERO,
            ..ClientConfig::default()
        };
        assert_eq!(
            no_idle_timeout.validate(&PARAMS),
            Err(ClientConfigError::ZeroIdleTimeout)
        );
    }
}
