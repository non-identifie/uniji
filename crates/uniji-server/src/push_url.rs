//! Which push service URL `_sh.uniji/push/register` lets carry a send token.

use tokio_tungstenite::tungstenite::http::Uri;

/// `https`, or `http` that stays on this machine. `None` passes; `Some` names why not.
pub fn refusal_of(url: &str) -> Option<&'static str> {
    // `Uri` parses a fragment away silently, and a fragment would drop the
    // `/v1/push` suffix a sender appends.
    if url.contains('#') {
        return Some("pushUrl carries a fragment");
    }
    let Ok(uri) = url.parse::<Uri>() else {
        return Some("pushUrl does not parse");
    };
    let Some(host) = uri.host() else {
        return Some("pushUrl names no host");
    };
    if uri.query().is_some() {
        return Some("pushUrl carries a query");
    }
    match uri.scheme_str() {
        Some("https") => None,
        Some("http") if is_loopback(host) => None,
        Some("http") => Some("pushUrl must be https unless it is on this machine"),
        _ => Some("pushUrl must be https"),
    }
}

fn is_loopback(host: &str) -> bool {
    host == "localhost"
        || host
            .trim_start_matches('[')
            .trim_end_matches(']')
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn register_refuses_a_push_url_that_would_expose_the_token() {
        for allowed in [
            "https://push.example",
            "https://push.example:8443/base/",
            "http://localhost:8787",
            "http://127.0.0.1:9",
            "http://[::1]:9",
        ] {
            assert_eq!(refusal_of(allowed), None, "{allowed}");
        }
        for refused in [
            "http://push.example",
            "http://192.168.1.2:80",
            "ftp://push.example",
            "push.example",
            "https://push.example/?token=x",
            "https://push.example/x#",
            "https://push.example/x#frag",
            "not a url",
            "",
        ] {
            assert!(refusal_of(refused).is_some(), "{refused}");
        }
    }
}
