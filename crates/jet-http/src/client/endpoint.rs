//! Where a client sends its requests: a host and port, resolved to addresses when the endpoint
//! is built, with TLS settings for HTTPS.

use {
    super::error::EndpointError,
    rustls::pki_types::ServerName,
    std::{
        net::{IpAddr, SocketAddr, ToSocketAddrs},
        sync::Arc,
    },
};

/// Where a [`Client`](super::Client) sends its requests. Building one resolves the host, so
/// do it at startup, not in the loop that calls [`Client::poll`](super::Client::poll).
///
/// The `host` header is `host:port`, and for HTTPS the certificate is checked against
/// `host`. The addresses are resolved once: a new connection tries them in the order the
/// system resolver returned them, moving to the next when a connect fails. To follow a DNS
/// change, build a new endpoint and client.
///
/// # Examples
///
/// ```ignore
/// let endpoint = Endpoint::tls("clickhouse.internal", 8443, Arc::new(tls_config))?;
/// tracing::info!(addresses = ?endpoint.addresses(), "trace drain endpoint");
/// let client = Client::new(endpoint, ClientConfig::default(), memory)?;
/// ```
#[derive(Clone)]
pub struct Endpoint {
    /// Never empty.
    addresses: Vec<SocketAddr>,
    authority: String,
    tls: Option<TlsEndpoint>,
}

/// What a TLS connection needs besides its socket.
#[derive(Clone)]
pub(crate) struct TlsEndpoint {
    pub(crate) server_name: ServerName<'static>,
    pub(crate) config: Arc<rustls::ClientConfig>,
}

impl Endpoint {
    /// Plain HTTP to `host` on `port`, resolving `host` now. `host` is a DNS name such as
    /// `"clickhouse.internal"` or an IP address, IPv6 without brackets (`"::1"`); an address
    /// is used as it is, without a lookup.
    ///
    /// Blocks while the system resolver looks the name up.
    ///
    /// # Errors
    ///
    /// [`EndpointError::InvalidHost`] when `host` is neither an IP address nor made of
    /// letters, digits, `-`, `.` and `_` (checked before any lookup);
    /// [`EndpointError::Resolve`] when the lookup fails, which may succeed on retry;
    /// [`EndpointError::NoAddress`] when it returns no address.
    pub fn plain(host: &str, port: u16) -> Result<Self, EndpointError> {
        check_host(host)?;
        Ok(Self {
            addresses: resolve(host, port)?,
            authority: authority(host, port),
            tls: None,
        })
    }

    /// HTTPS to `host` on `port`, resolving `host` now and checking the server's certificate
    /// against it. `config` holds the trusted roots and is shared by every connection; build
    /// it once with [`rustls::ClientConfig::builder`].
    ///
    /// Blocks while the system resolver looks the name up.
    ///
    /// # Errors
    ///
    /// The errors of [`Endpoint::plain`].
    pub fn tls(
        host: &str,
        port: u16,
        config: Arc<rustls::ClientConfig>,
    ) -> Result<Self, EndpointError> {
        check_host(host)?;
        let server_name =
            ServerName::try_from(host.to_owned()).map_err(|_| EndpointError::InvalidHost)?;
        Ok(Self {
            addresses: resolve(host, port)?,
            authority: authority(host, port),
            tls: Some(TlsEndpoint {
                server_name,
                config,
            }),
        })
    }

    /// The resolved addresses, in the order connections try them; never empty.
    pub fn addresses(&self) -> &[SocketAddr] {
        &self.addresses
    }

    /// The `host` header's value.
    pub(crate) fn authority(&self) -> &str {
        &self.authority
    }

    /// The TLS settings; `None` for plain HTTP.
    pub(crate) const fn tls_settings(&self) -> Option<&TlsEndpoint> {
        self.tls.as_ref()
    }

    /// Plain HTTP to `addresses` as given, for tests that need several addresses.
    #[cfg(test)]
    pub(crate) fn with_addresses(addresses: Vec<SocketAddr>, authority: &str) -> Self {
        assert!(!addresses.is_empty());
        Self {
            addresses,
            authority: authority.to_owned(),
            tls: None,
        }
    }
}

/// Accepts an IP address, or a name of letters, digits, `-`, `.` and `_`, which is also a
/// valid `host` header value.
fn check_host(host: &str) -> Result<(), EndpointError> {
    let is_name = !host.is_empty()
        && host
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_'));
    if is_name || host.parse::<IpAddr>().is_ok() {
        Ok(())
    } else {
        Err(EndpointError::InvalidHost)
    }
}

/// `host:port`, with an IPv6 address in brackets.
fn authority(host: &str, port: u16) -> String {
    if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

/// Every address the system resolver returns for `host`, in its order.
fn resolve(host: &str, port: u16) -> Result<Vec<SocketAddr>, EndpointError> {
    let addresses: Vec<SocketAddr> = (host, port)
        .to_socket_addrs()
        .map_err(EndpointError::Resolve)?
        .collect();
    if addresses.is_empty() {
        return Err(EndpointError::NoAddress);
    }
    Ok(addresses)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tls_config() -> Arc<rustls::ClientConfig> {
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let config = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(rustls::RootCertStore::empty())
            .with_no_client_auth();
        Arc::new(config)
    }

    #[test]
    fn an_ip_address_is_used_without_a_lookup() {
        let endpoint = Endpoint::plain("127.0.0.1", 8123).unwrap();
        assert_eq!(endpoint.addresses(), ["127.0.0.1:8123".parse().unwrap()]);
        assert_eq!(endpoint.authority(), "127.0.0.1:8123");
        let endpoint = Endpoint::plain("::1", 8123).unwrap();
        assert_eq!(endpoint.addresses(), ["[::1]:8123".parse().unwrap()]);
        assert_eq!(endpoint.authority(), "[::1]:8123");
    }

    #[test]
    fn localhost_resolves_to_loopback_addresses_with_the_port() {
        let endpoint = Endpoint::plain("localhost", 80).unwrap();
        assert_eq!(endpoint.authority(), "localhost:80");
        assert!(!endpoint.addresses().is_empty());
        for address in endpoint.addresses() {
            assert!(address.ip().is_loopback(), "{address}");
            assert_eq!(address.port(), 80);
        }
    }

    #[test]
    fn an_invalid_host_is_refused_before_any_lookup() {
        for host in ["", "a b", "caf\u{e9}", "host:80", "[::1]", "x/y", "a\r\nb"] {
            assert!(
                matches!(Endpoint::plain(host, 80), Err(EndpointError::InvalidHost)),
                "{host:?}"
            );
            assert!(
                matches!(
                    Endpoint::tls(host, 443, tls_config()),
                    Err(EndpointError::InvalidHost)
                ),
                "{host:?}"
            );
        }
    }

    #[test]
    fn a_name_that_does_not_exist_fails_to_resolve() {
        // `.invalid` never resolves (RFC 6761).
        assert!(matches!(
            Endpoint::plain("no-such-host.invalid", 80),
            Err(EndpointError::Resolve(_))
        ));
    }

    #[test]
    fn tls_checks_the_certificate_against_the_host() {
        let endpoint = Endpoint::tls("localhost", 443, tls_config()).unwrap();
        let tls = endpoint.tls_settings().unwrap();
        assert_eq!(tls.server_name, ServerName::try_from("localhost").unwrap());
        let endpoint = Endpoint::tls("127.0.0.1", 443, tls_config()).unwrap();
        let tls = endpoint.tls_settings().unwrap();
        assert_eq!(tls.server_name, ServerName::try_from("127.0.0.1").unwrap());
        assert!(
            Endpoint::plain("localhost", 80)
                .unwrap()
                .tls_settings()
                .is_none()
        );
    }
}
