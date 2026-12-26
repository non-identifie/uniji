//! Whether a URL keeps a secret sent over it on this machine or the tailnet, or off the wire.

use std::net::{IpAddr, Ipv6Addr};

use tokio_tungstenite::tungstenite::http::Uri;

/// `wss`, `https`, or `ws` and `http` to a loopback or tailnet host.
#[must_use]
pub fn keeps_secrets(url: &str) -> bool {
    let Ok(uri) = url.parse::<Uri>() else {
        return false;
    };
    let Some(scheme) = uri.scheme_str() else {
        return false;
    };
    if scheme.eq_ignore_ascii_case("wss") || scheme.eq_ignore_ascii_case("https") {
        return true;
    }
    let plain = scheme.eq_ignore_ascii_case("ws") || scheme.eq_ignore_ascii_case("http");
    plain
        && uri
            .host()
            .is_some_and(|host| is_loopback(host) || is_tailnet(host))
}

/// `localhost`, or an address in `127.0.0.0/8` or `::1`.
#[must_use]
pub fn is_loopback(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost") || address(host).is_some_and(|ip| ip.is_loopback())
}

/// An address in `100.64.0.0/10` or `fd7a:115c:a1e0::/48`, or a `*.ts.net` name.
#[must_use]
pub fn is_tailnet(host: &str) -> bool {
    match address(host) {
        Some(IpAddr::V4(ip)) => ip.octets()[0] == 100 && ip.octets()[1] & 0xC0 == 0x40,
        Some(IpAddr::V6(ip)) => in_tailnet_prefix(ip),
        None => host
            .trim_end_matches('.')
            .to_ascii_lowercase()
            .ends_with(".ts.net"),
    }
}

fn in_tailnet_prefix(ip: Ipv6Addr) -> bool {
    ip.segments()[..3] == [0xfd7a, 0x115c, 0xa1e0]
}

fn address(host: &str) -> Option<IpAddr> {
    host.trim_start_matches('[')
        .trim_end_matches(']')
        .parse()
        .ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loopback_is_the_name_and_both_families() {
        for host in [
            "localhost",
            "LOCALHOST",
            "127.0.0.1",
            "127.255.255.254",
            "::1",
            "[::1]",
        ] {
            assert!(is_loopback(host), "{host}");
        }
        for host in [
            "128.0.0.1",
            "126.255.255.255",
            "::2",
            "localhost.example",
            "desk",
        ] {
            assert!(!is_loopback(host), "{host}");
        }
    }

    #[test]
    fn the_tailnet_is_its_two_ranges_and_its_names() {
        for host in [
            "100.64.0.0",
            "100.100.100.100",
            "100.127.255.255",
            "fd7a:115c:a1e0::1",
            "[fd7a:115c:a1e0:ab12:4843:cd96:6200:1234]",
            "desk.tail1234.ts.net",
            "Desk.Tail1234.TS.NET.",
        ] {
            assert!(is_tailnet(host), "{host}");
        }
        for host in [
            "100.63.255.255",
            "100.128.0.0",
            "10.64.0.1",
            "fd7a:115c:a1e1::1",
            "fd7a:115d:a1e0::1",
            "desk.ts.net.example",
            "ts.net.evil.com",
            "evilts.net",
        ] {
            assert!(!is_tailnet(host), "{host}");
        }
    }

    #[test]
    fn a_url_keeps_secrets_when_encrypted_or_private() {
        for url in [
            "wss://desk.example/",
            "https://push.example",
            "ws://127.0.0.1:8765/?tkn=a",
            "ws://localhost:1",
            "ws://[::1]:9",
            "ws://100.64.1.2:8765",
            "ws://desk.tail1234.ts.net:8765",
            "WS://localhost:1",
        ] {
            assert!(keeps_secrets(url), "{url}");
        }
        for url in [
            "ws://desk.example/",
            "ws://192.168.1.2:8765",
            "ws://10.0.0.1",
            "http://push.example",
            "ftp://localhost",
            "desk:8765",
            "",
        ] {
            assert!(!keeps_secrets(url), "{url}");
        }
    }
}
