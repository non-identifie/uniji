//! Whether a backend credential may travel to a host over a cleartext scheme.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

#[derive(Debug, Clone, thiserror::Error, PartialEq, Eq)]
#[error(
    "refusing to send the credential to {host} in cleartext: use https or wss, \
     or a loopback, tailnet or private address"
)]
/// A credential [`refuse_cleartext`] would not send to `host` over a cleartext scheme.
pub struct CleartextCredential {
    pub(crate) host: String,
}

/// `Ok` when the scheme is TLS, or the host is loopback, on a tailnet or private.
///
/// # Errors
///
/// [`CleartextCredential`] for a cleartext scheme to any other host.
pub fn refuse_cleartext(secure: bool, host: &str) -> Result<(), CleartextCredential> {
    if secure || stays_near(host) {
        return Ok(());
    }
    Err(CleartextCredential {
        host: host.to_string(),
    })
}

fn stays_near(host: &str) -> bool {
    let host = host
        .trim_start_matches('[')
        .trim_end_matches(']')
        .trim_end_matches('.')
        .to_ascii_lowercase();
    if host == "localhost" || host.ends_with(".localhost") || host.ends_with(".ts.net") {
        return true;
    }
    match host.parse::<IpAddr>() {
        Ok(IpAddr::V4(ip)) => v4_near(ip),
        Ok(IpAddr::V6(ip)) => match ip.to_ipv4_mapped() {
            Some(ip) => v4_near(ip),
            None => v6_near(ip),
        },
        Err(_) => false,
    }
}

/// Tailscale's address range is the shared address space, `100.64.0.0/10` (RFC 6598).
fn v4_near(ip: Ipv4Addr) -> bool {
    let [a, b, ..] = ip.octets();
    ip.is_loopback() || ip.is_private() || (a == 100 && (64..128).contains(&b))
}

/// Unique local addresses, `fc00::/7` (RFC 4193), hold Tailscale's `fd7a:115c:a1e0::/48`.
fn v6_near(ip: Ipv6Addr) -> bool {
    ip.is_loopback() || (ip.segments()[0] & 0xfe00) == 0xfc00
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tls_carries_a_credential_anywhere() {
        assert_eq!(refuse_cleartext(true, "example.com"), Ok(()));
    }

    #[test]
    fn cleartext_is_allowed_to_loopback_tailnet_and_private_hosts() {
        for host in [
            "localhost",
            "127.0.0.1",
            "[::1]",
            "::ffff:127.0.0.1",
            "10.0.0.4",
            "172.16.9.1",
            "192.168.1.20",
            "100.101.102.103",
            "[fd7a:115c:a1e0::1]",
            "fd12:3456::1",
            "host.tail1234.ts.net",
            "HOST.tail1234.ts.net.",
        ] {
            assert_eq!(refuse_cleartext(false, host), Ok(()), "{host}");
        }
    }

    #[test]
    fn cleartext_to_a_public_host_is_refused() {
        for host in [
            "example.com",
            "8.8.8.8",
            "100.128.0.1",
            "172.32.0.1",
            "[2001:db8::1]",
            "ts.net.example.com",
        ] {
            let refused = refuse_cleartext(false, host).expect_err(host);
            assert_eq!(refused.host, host);
        }
    }
}
