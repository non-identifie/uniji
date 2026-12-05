//! The order every server answers `session/list` in: most recently active first, as ACP
//! has it.
//!
//! <https://agentclientprotocol.com/protocol/v2/session-list>

use std::cmp::Reverse;

use uniji_protocol::session::SessionInfo;

use crate::time::millis;

/// When the session was last active: its `updatedAt`, the last transcript entry it recorded,
/// or its `createdAt` when it has none.
#[must_use]
pub fn last_active_at(session: &SessionInfo) -> u64 {
    session
        .updated_at
        .as_deref()
        .and_then(millis)
        .unwrap_or(session.uniji.created_at)
}

/// Sorts `sessions` most recently active first. Ties go to the newer session, then to the
/// lower id, so two servers holding the same rows answer them in the same order.
pub fn most_recent_first(sessions: &mut [SessionInfo]) {
    sessions.sort_by(|a, b| {
        let key = |session: &SessionInfo| {
            (
                Reverse(last_active_at(session)),
                Reverse(session.uniji.created_at),
            )
        };
        key(a).cmp(&key(b)).then_with(|| a.id.cmp(&b.id))
    });
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn row(id: &str, created_at: u64, updated_at: Option<&str>) -> SessionInfo {
        let mut row = json!({
            "sessionId": id, "title": "t",
            "_meta": {"sh.uniji/session": {
                "agent": "a", "createdAt": created_at, "state": "idle",
                "capabilities": {}, "promptCapabilities": {},
            }},
        });
        if let Some(updated_at) = updated_at {
            row["updatedAt"] = json!(updated_at);
        }
        serde_json::from_value(row).unwrap()
    }

    fn ids(sessions: &[SessionInfo]) -> Vec<&str> {
        sessions.iter().map(|session| session.id.as_str()).collect()
    }

    #[test]
    fn activity_is_updated_at_and_falls_back_to_created_at() {
        assert_eq!(
            last_active_at(&row("s", 5, Some("2025-09-26T07:02:03.456Z"))),
            1_758_870_123_456
        );
        assert_eq!(last_active_at(&row("s", 5, None)), 5);
        assert_eq!(last_active_at(&row("s", 5, Some("not a time"))), 5);
    }

    #[test]
    fn the_most_recently_active_session_comes_first() {
        let mut sessions = vec![
            row("old-but-busy", 1, Some("2025-09-26T07:02:03.000Z")),
            row("new-and-quiet", 1_758_870_000_000, None),
            row("oldest-quiet", 2, None),
        ];
        most_recent_first(&mut sessions);
        assert_eq!(
            ids(&sessions),
            ["old-but-busy", "new-and-quiet", "oldest-quiet"]
        );
    }

    #[test]
    fn ties_go_to_the_newer_session_then_the_lower_id() {
        let at = Some("2025-09-26T07:02:03.000Z");
        let mut sessions = vec![row("b", 1, at), row("c", 2, at), row("a", 1, at)];
        most_recent_first(&mut sessions);
        assert_eq!(ids(&sessions), ["c", "a", "b"]);
    }
}
