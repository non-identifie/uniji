//! The envelope every `agentSession.*` write carries: an operation id the host replays an
//! identical write by, and a fingerprint of the write that refuses a changed one as
//! `fingerprintMismatch`. The Orca backend page § Writes

use std::fmt::Write as _;

use data_encoding::HEXLOWER;
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};

/// Orca's `canonicalize`: keys sorted by UTF-16 code unit, nulls kept, strings and numbers as
/// `JSON.stringify` prints them.
/// `structured-agent-session-mutation.ts`
fn canonical(value: &Value, out: &mut String) {
    match value {
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort_by(|left, right| left.encode_utf16().cmp(right.encode_utf16()));
            out.push('{');
            for (index, key) in keys.into_iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                out.push_str(&Value::from(key.as_str()).to_string());
                out.push(':');
                canonical(&map[key], out);
            }
            out.push('}');
        }
        Value::Array(items) => {
            out.push('[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                canonical(item, out);
            }
            out.push(']');
        }
        Value::Number(number) => match number.as_f64() {
            Some(float) if number.is_f64() && float.fract() == 0.0 && float.abs() < 1e21 => {
                let _ = write!(out, "{float:.0}");
            }
            _ => out.push_str(&number.to_string()),
        },
        other => out.push_str(&other.to_string()),
    }
}

/// The SHA-256 hex of the canonical `{method, sessionId, fields}`, as Orca's host recomputes it.
pub(crate) fn fingerprint(method: &str, session_id: &str, fields: &Value) -> String {
    let mut text = String::new();
    canonical(
        &json!({"method": method, "sessionId": session_id, "fields": fields}),
        &mut text,
    );
    HEXLOWER.encode(&Sha256::digest(text.as_bytes()))
}

/// `<13-digit ms>-<32 hex>`, the only shape the host takes as a durable operation id.
pub(crate) fn operation_id() -> String {
    let entropy = crate::e2ee::random32().unwrap_or_else(|_| {
        let mut fallback = [0_u8; 32];
        fallback[..8].copy_from_slice(&uniji_protocol::time::now_ms().to_be_bytes());
        fallback
    });
    let hex = HEXLOWER.encode(&entropy[..16]);
    format!("{:013}-{hex}", uniji_protocol::time::now_ms())
}

/// A random v4 UUID, the session id a client mints for `agentSession.create`.
pub(crate) fn session_id() -> String {
    let mut bytes = crate::e2ee::random32().unwrap_or([0x5a; 32]);
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    let hex = HEXLOWER.encode(&bytes[..16]);
    format!(
        "{}-{}-{}-{}-{}",
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..]
    )
}

/// The params of a write: `fields` beside the envelope that fingerprints them. `fence` is the
/// runtime fence the session's journal last named, `None` for a session that must not exist yet.
pub(crate) fn params(
    method: &str,
    session_id: &str,
    fence: Option<u64>,
    operation: &str,
    fields: Value,
) -> Value {
    let envelope = json!({
        "sessionId": session_id,
        "clientOperationId": operation,
        "expectedRuntimeFence": fence,
        "payloadFingerprint": fingerprint(method, session_id, &fields),
    });
    let mut params = fields;
    if let Some(object) = params.as_object_mut() {
        object.insert("envelope".into(), envelope);
    }
    params
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vectors() -> Value {
        serde_json::from_str(include_str!("../tests/fixtures/fingerprints.json")).expect("vectors")
    }

    #[test]
    fn writes_fingerprint_as_orcas_own_code_does() {
        let vectors = vectors();
        for write in vectors["writes"].as_array().expect("writes") {
            assert_eq!(
                fingerprint(
                    write["method"].as_str().expect("method"),
                    write["sessionId"].as_str().expect("session"),
                    &write["fields"],
                ),
                write["fingerprint"],
                "{write}"
            );
        }
    }

    #[test]
    fn a_create_fingerprints_its_worktree_and_agent() {
        let vectors = vectors();
        for create in vectors["creates"].as_array().expect("creates") {
            assert_eq!(
                fingerprint(
                    "agentSession.create",
                    create["sessionId"].as_str().expect("session"),
                    &create["fields"],
                ),
                create["fingerprint"],
                "{create}"
            );
        }
    }

    #[test]
    fn an_operation_id_has_the_durable_shape() {
        let id = operation_id();
        let (millis, entropy) = id.split_once('-').expect("a dash");
        assert_eq!(millis.len(), 13);
        assert!(millis.bytes().all(|byte| byte.is_ascii_digit()));
        assert_eq!(entropy.len(), 32);
        assert!(entropy.bytes().all(|byte| byte.is_ascii_hexdigit()));
    }

    #[test]
    fn a_minted_session_id_is_a_v4_uuid() {
        let id = session_id();
        assert_eq!(id.len(), 36);
        assert_eq!(&id[14..15], "4");
    }

    #[test]
    fn the_envelope_sits_beside_the_fields() {
        let params = params(
            "agentSession.cancel",
            "s-12345678",
            Some(3),
            "op",
            json!({"turnId": "t"}),
        );
        assert_eq!(params["turnId"], "t");
        assert_eq!(params["envelope"]["expectedRuntimeFence"], 3);
        assert_eq!(
            params["envelope"]["payloadFingerprint"],
            fingerprint("agentSession.cancel", "s-12345678", &json!({"turnId": "t"}))
        );
    }
}
