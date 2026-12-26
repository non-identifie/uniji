//! Reading a `uniji://server/add` link, by the rules every client reading one follows.

use std::collections::HashMap;

use uniji_config::BackendKind;

const SCHEME: &str = "uniji://";
const ROUTE: &str = "uniji://server/add";
const CROCKFORD: &str = "0123456789ABCDEFGHJKMNPQRSTVWXYZ";
const AHP: BackendKind = BackendKind::named("ahp");

#[derive(Clone, PartialEq, Eq)]
pub struct BackendLink {
    pub kind: BackendKind,
    pub address: String,
    pub username: Option<String>,
    pub name: Option<String>,
    /// A `uniji` link's one-time pairing code, which outranks a token in the same link.
    pub code: Option<String>,
    /// A `uniji` translator's listener token, or an `ahp` host's; no other kind's link carries
    /// a secret.
    pub token: Option<String>,
}

impl std::fmt::Debug for BackendLink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BackendLink")
            .field("kind", &self.kind)
            .field("address", &self.address)
            .field("username", &self.username)
            .field("name", &self.name)
            .field("code", &self.code.as_ref().map(|_| "<redacted>"))
            .field("token", &self.token.as_ref().map(|_| "<redacted>"))
            .finish()
    }
}

/// Why a `uniji://` link cannot be read.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum LinkError {
    /// Its route, a field or an escape is wrong.
    #[error("that link cannot be read")]
    Malformed,
    /// Its kind is not lowercase letters, digits and dashes.
    #[error("{0:?} is not a server kind: one is lowercase letters, digits and dashes")]
    UnknownKind(String),
}

/// `None` for text without the `uniji://` scheme, which is not a link at all.
pub fn read(text: &str) -> Option<Result<BackendLink, LinkError>> {
    let trimmed = text.trim();
    let lowered = trimmed.to_ascii_lowercase();
    if !lowered.starts_with(SCHEME) {
        return None;
    }
    if !lowered.starts_with(ROUTE) {
        return Some(Err(LinkError::Malformed));
    }
    let rest = &trimmed[ROUTE.len()..];
    // A pairing link's own unescaped `#` would cut the address short, unseen.
    if !(rest.is_empty() || rest.starts_with('?')) || rest.contains('#') {
        return Some(Err(LinkError::Malformed));
    }
    Some(items(rest).ok_or(LinkError::Malformed).and_then(parse))
}

fn items(rest: &str) -> Option<HashMap<String, String>> {
    let mut items = HashMap::new();
    let Some(query) = rest.strip_prefix('?') else {
        return Some(items);
    };
    for pair in query.split('&').filter(|pair| !pair.is_empty()) {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        items.entry(decode(key)?).or_insert(decode(value)?);
    }
    Some(items)
}

/// Strict, as Foundation's `removingPercentEncoding` is: a bad escape or a
/// sequence that is not UTF-8 reads as nothing, and `+` stays a plus.
fn decode(text: &str) -> Option<String> {
    let bytes = text.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            let escape = bytes.get(index + 1..index + 3)?;
            if !escape.iter().all(u8::is_ascii_hexdigit) {
                return None;
            }
            index += 3;
        } else {
            index += 1;
        }
    }
    percent_encoding::percent_decode_str(text)
        .decode_utf8()
        .ok()
        .map(String::from)
}

/// A decoded `%` not followed by two hex digits: never valid in an address.
fn has_stray_percent(value: &str) -> bool {
    let bytes = value.as_bytes();
    bytes.iter().enumerate().any(|(index, byte)| {
        *byte == b'%'
            && !bytes
                .get(index + 1..index + 3)
                .is_some_and(|escape| escape.iter().all(u8::is_ascii_hexdigit))
    })
}

/// RFC 6750 § 2.1's `b64token`, so nothing a link carries can reach a request as a header.
fn is_bearer_token(token: &str) -> bool {
    let body = token.trim_end_matches('=');
    !body.is_empty()
        && body
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "-._~+/".contains(c))
}

/// Crockford base32, read without case.
fn is_pairing_code(code: &str) -> bool {
    code.chars().count() == 10
        && code
            .chars()
            .all(|c| CROCKFORD.contains(c.to_ascii_uppercase()))
}

fn parse(mut items: HashMap<String, String>) -> Result<BackendLink, LinkError> {
    let named = items.remove("kind").filter(|kind| !kind.is_empty());
    let address = items
        .remove("address")
        .map(|address| address.trim().to_string())
        .filter(|address| !address.is_empty() && !has_stray_percent(address));
    let (Some(named), Some(address)) = (named, address) else {
        return Err(LinkError::Malformed);
    };
    let kind = named
        .parse::<BackendKind>()
        .map_err(|_| LinkError::UnknownKind(named))?;
    let uniji = kind == BackendKind::UNIJI;
    let present = |value: Option<String>| value.filter(|value| !value.is_empty());
    let code = present(items.remove("code")).filter(|_| uniji);
    if code.as_deref().is_some_and(|code| !is_pairing_code(code)) {
        return Err(LinkError::Malformed);
    }
    let carries_token = (uniji && code.is_none()) || kind == AHP;
    let token = present(items.remove("token")).filter(|_| carries_token);
    if token
        .as_deref()
        .is_some_and(|token| !is_bearer_token(token))
    {
        return Err(LinkError::Malformed);
    }
    Ok(BackendLink {
        kind,
        address,
        username: items.remove("username"),
        name: items.remove("name"),
        code,
        token,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reads(text: &str) -> BackendLink {
        read(text)
            .unwrap_or_else(|| panic!("{text} is not a link"))
            .unwrap_or_else(|err| panic!("{text}: {err}"))
    }

    #[test]
    fn a_link_reads_with_its_own_fields_and_any_well_spelled_kind() {
        let link = reads(
            "uniji://server/add?kind=other&address=desk.example.net%3A6767&name=Desk&username=op",
        );
        assert_eq!(link.kind.as_str(), "other");
        assert_eq!(link.address, "desk.example.net:6767");
        assert_eq!(link.name.as_deref(), Some("Desk"));
        assert_eq!(link.username.as_deref(), Some("op"));
        let link = reads(
            "UNIJI://server/add?kind=uniji&address=wss%3A%2F%2Fdesk&code=abcd234567&token=abc",
        );
        assert_eq!(link.kind, BackendKind::UNIJI);
        assert_eq!(link.code.as_deref(), Some("abcd234567"));
        assert_eq!(link.token, None);
        assert_eq!(
            reads("uniji://server/add?kind=uniji&address=desk&token=abc")
                .token
                .as_deref(),
            Some("abc")
        );
        assert_eq!(
            reads("uniji://server/add?kind=other&address=desk&token=abc").token,
            None
        );
        let link = reads("uniji://server/add?kind=ahp&address=desk&code=abcd234567&token=abc");
        assert_eq!(link.token.as_deref(), Some("abc"));
        assert_eq!(link.code, None);
        assert_eq!(
            reads("uniji://server/add?kind=other&address=a%252Bb").address,
            "a%2Bb"
        );
    }

    #[test]
    fn a_misspelled_kind_names_itself() {
        assert_eq!(
            read("uniji://server/add?kind=Other&address=desk"),
            Some(Err(LinkError::UnknownKind("Other".into())))
        );
    }

    #[test]
    fn a_malformed_link_is_refused() {
        for link in [
            "uniji://server/add?kind=other&address=%ZZ",
            "uniji://server/add?address=desk",
            "uniji://server/add?kind=other&address=%20",
            "uniji://server/add?kind=other&address=https://example.net/#offer=abc",
            "uniji://server/add?kind=uniji&address=wss%3A%2F%2Fdesk&token=abc%0D%0AX-Foo%3A%201",
            "uniji://server/add?kind=uniji&address=desk&code=short",
            "uniji://server/adder?kind=uniji&address=desk",
            "uniji://session/a",
        ] {
            assert_eq!(read(link), Some(Err(LinkError::Malformed)), "{link}");
        }
    }

    #[test]
    fn what_is_not_a_link_reads_as_nothing() {
        for text in [
            "https://example.net/#offer=abc",
            "desk.example.net:6767",
            "",
        ] {
            assert_eq!(read(text), None, "{text}");
        }
    }

    #[test]
    fn a_password_in_a_link_is_dropped() {
        let link = reads("uniji://server/add?kind=other&address=desk&password=hunter2");
        assert!(!format!("{link:?}").contains("hunter2"));
    }

    #[test]
    fn debug_never_prints_a_code_or_token() {
        let link = reads("uniji://server/add?kind=uniji&address=desk&token=secret-token");
        assert!(!format!("{link:?}").contains("secret-token"));
    }

    #[test]
    fn an_agent_token_in_a_link_is_dropped() {
        let link = reads("uniji://server/add?kind=ahp&address=desk&resource-token=ghp_secret");
        assert!(!format!("{link:?}").contains("ghp_secret"));
        assert_eq!(
            read("uniji://server/add?kind=ahp&address=desk&resource-token=a%0D%0AX-Foo%3A%201"),
            read("uniji://server/add?kind=ahp&address=desk")
        );
    }
}
