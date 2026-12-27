//! Where a session starts in the list, from the one it came from.

use uniji_protocol::session::{SessionInfo, SessionOrigin};

/// The row of a session that came from `origin`, under it. One made from nothing is unchanged,
/// as is one naming itself or no id.
#[must_use]
pub fn starts_under(mut row: SessionInfo, origin: Option<SessionOrigin>) -> SessionInfo {
    if let Some(origin) =
        origin.filter(|from| !from.session_id.is_empty() && from.session_id != row.id)
    {
        row.uniji.parent = Some(origin.session_id.clone());
        row.uniji.origin = Some(Box::new(origin));
    }
    row
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn row() -> SessionInfo {
        serde_json::from_value(json!({
            "sessionId": "s",
            "title": "s",
            "_meta": {"sh.uniji/session": {
                "agent": "a",
                "capabilities": {},
                "promptCapabilities": {},
                "createdAt": 0,
            }},
        }))
        .expect("a row")
    }

    #[test]
    fn a_session_starts_under_the_one_it_came_from() {
        let placed = starts_under(row(), Some(SessionOrigin::forked("source")));

        assert_eq!(placed.uniji.parent.as_deref(), Some("source"));
        assert_eq!(
            placed.uniji.origin.as_deref(),
            Some(&SessionOrigin::forked("source"))
        );
    }

    #[test]
    fn a_session_from_nothing_or_itself_starts_at_the_top() {
        for origin in [
            None,
            Some(SessionOrigin::forked("")),
            Some(SessionOrigin::forked("s")),
        ] {
            assert_eq!(starts_under(row(), origin), row());
        }
    }
}
