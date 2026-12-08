//! Server configuration: limits, timeouts, scheduling and TLS. How much memory the server
//! has is decided separately, by [`ServerLayout`](crate::ServerLayout).

use {
    crate::{
        error::{ConfigError, RequestExceedsReceiveBuffer},
        memory::ServerLayout,
        request::Limits,
    },
    std::{sync::Arc, time::Duration},
};

/// Settings for a [`Server`](crate::Server).
///
/// Start from [`Config::default`] and override fields. [`Server::new`](crate::Server::new)
/// calls [`Config::validate`] against the memory's layout, so an invalid value is refused
/// before the listener is registered.
///
/// # Examples
///
/// ```ignore
/// let config = Config {
///     max_body_bytes: 2 * 1024,
///     idle_timeout: Duration::from_secs(5),
///     ..Config::default()
/// };
/// config.validate(&ServerLayout::default())?;
/// ```
#[derive(Clone)]
pub struct Config {
    /// Most bytes the request line and headers may take, counting the final blank line. A
    /// larger head is answered with `431` and the connection closed.
    pub max_head_bytes: usize,
    /// Largest `Content-Length` accepted. A larger one is answered with `413` and the
    /// connection closed, before any body byte is read. `max_head_bytes + max_body_bytes`
    /// must fit [`ServerLayout::receive_bytes`].
    pub max_body_bytes: usize,
    /// How long a keep-alive connection may sit with no request in progress before it is
    /// closed.
    pub idle_timeout: Duration,
    /// How long one request may take, counted from its first byte (or, over TLS, from the
    /// start of the handshake) until its response is fully written. It is not extended by
    /// progress, so a client that trickles bytes is still cut off. Also bounds how long a
    /// response may take to drain to a client that stopped reading.
    pub request_timeout: Duration,
    /// Steps one connection may take per turn before the server moves on to the others. A
    /// step is one read from the socket or one request answered. A connection that uses up
    /// its budget gets another turn after every other ready connection had one.
    pub drive_budget: u32,
    /// Serve TLS with this configuration, or plain TCP when `None`. Set its
    /// `alpn_protocols` to `[b"http/1.1".to_vec()]`: this crate speaks nothing else.
    pub tls: Option<Arc<rustls::ServerConfig>>,
}

impl Default for Config {
    /// 4 KiB of head and 12 KiB of body (together the default 16 KiB receive buffer), 60 s
    /// idle, 10 s per request, a budget of 16 steps, plain TCP.
    fn default() -> Self {
        Self {
            max_head_bytes: 4 * 1024,
            max_body_bytes: 12 * 1024,
            idle_timeout: Duration::from_secs(60),
            request_timeout: Duration::from_secs(10),
            drive_budget: 16,
            tls: None,
        }
    }
}

impl Config {
    /// Checks that every setting can work with memory formatted for `layout`.
    ///
    /// # Arguments
    ///
    /// * `layout` - The layout the server's memory was formatted for.
    ///
    /// # Returns
    ///
    /// `Ok(())` when the configuration is usable.
    ///
    /// # Errors
    ///
    /// The first of these that applies: [`ConfigError::NoHeadBytes`],
    /// [`ConfigError::RequestExceedsReceiveBuffer`], [`ConfigError::ZeroIdleTimeout`],
    /// [`ConfigError::ZeroRequestTimeout`], [`ConfigError::ZeroDriveBudget`]. Fix the
    /// setting; retrying unchanged cannot help.
    pub const fn validate(&self, layout: &ServerLayout) -> Result<(), ConfigError> {
        if self.max_head_bytes == 0 {
            return Err(ConfigError::NoHeadBytes);
        }
        let request_bytes = self.max_head_bytes.saturating_add(self.max_body_bytes);
        if request_bytes > layout.receive_bytes() {
            return Err(ConfigError::RequestExceedsReceiveBuffer(
                RequestExceedsReceiveBuffer {
                    request_bytes,
                    receive_bytes: layout.receive_bytes(),
                },
            ));
        }
        if self.idle_timeout.is_zero() {
            return Err(ConfigError::ZeroIdleTimeout);
        }
        if self.request_timeout.is_zero() {
            return Err(ConfigError::ZeroRequestTimeout);
        }
        if self.drive_budget == 0 {
            return Err(ConfigError::ZeroDriveBudget);
        }
        Ok(())
    }

    /// The size limits the request parser enforces.
    ///
    /// # Returns
    ///
    /// A [`Limits`] holding `max_head_bytes` and `max_body_bytes`.
    pub(crate) const fn limits(&self) -> Limits {
        Limits {
            max_head_bytes: self.max_head_bytes,
            max_body_bytes: self.max_body_bytes,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LAYOUT: ServerLayout = ServerLayout {
        max_connections: 1,
        connection_scratch_bytes: 32 * 1024,
    };

    #[test]
    fn default_config_validates_against_the_default_layout() {
        assert_eq!(Config::default().validate(&ServerLayout::default()), Ok(()));
    }

    #[test]
    fn default_request_limits_fill_the_default_receive_buffer_exactly() {
        let config = Config::default();
        assert_eq!(
            config.max_head_bytes + config.max_body_bytes,
            ServerLayout::default().receive_bytes()
        );
    }

    #[test]
    fn request_limits_one_byte_over_the_receive_buffer_are_refused() {
        let config = Config {
            max_body_bytes: Config::default().max_body_bytes + 1,
            ..Config::default()
        };
        assert_eq!(
            config.validate(&LAYOUT),
            Err(ConfigError::RequestExceedsReceiveBuffer(
                RequestExceedsReceiveBuffer {
                    request_bytes: 16 * 1024 + 1,
                    receive_bytes: 16 * 1024,
                }
            ))
        );
    }

    #[test]
    fn request_limits_that_overflow_are_refused_not_wrapped() {
        let config = Config {
            max_head_bytes: usize::MAX,
            max_body_bytes: usize::MAX,
            ..Config::default()
        };
        assert!(matches!(
            config.validate(&LAYOUT),
            Err(ConfigError::RequestExceedsReceiveBuffer(_))
        ));
    }

    #[test]
    fn zero_max_head_bytes_is_refused() {
        let config = Config {
            max_head_bytes: 0,
            ..Config::default()
        };
        assert_eq!(config.validate(&LAYOUT), Err(ConfigError::NoHeadBytes));
    }

    #[test]
    fn zero_idle_timeout_is_refused() {
        let config = Config {
            idle_timeout: Duration::ZERO,
            ..Config::default()
        };
        assert_eq!(config.validate(&LAYOUT), Err(ConfigError::ZeroIdleTimeout));
    }

    #[test]
    fn zero_request_timeout_is_refused() {
        let config = Config {
            request_timeout: Duration::ZERO,
            ..Config::default()
        };
        assert_eq!(
            config.validate(&LAYOUT),
            Err(ConfigError::ZeroRequestTimeout)
        );
    }

    #[test]
    fn zero_drive_budget_is_refused() {
        let config = Config {
            drive_budget: 0,
            ..Config::default()
        };
        assert_eq!(config.validate(&LAYOUT), Err(ConfigError::ZeroDriveBudget));
    }

    #[test]
    fn zero_max_body_bytes_is_allowed() {
        // A server that accepts no request bodies is a valid configuration.
        let config = Config {
            max_body_bytes: 0,
            ..Config::default()
        };
        assert_eq!(config.validate(&LAYOUT), Ok(()));
    }

    #[test]
    fn limits_mirror_the_size_settings() {
        let config = Config {
            max_head_bytes: 7,
            max_body_bytes: 9,
            ..Config::default()
        };
        let limits = config.limits();
        assert_eq!((limits.max_head_bytes, limits.max_body_bytes), (7, 9));
    }
}
