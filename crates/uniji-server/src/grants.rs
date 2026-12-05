//! What a session's row grants: nothing while no agent is bound, since what the next
//! prompt binds may declare differently.

use uniji_protocol::prompt::PromptCapabilities;
use uniji_protocol::session::SessionInfo;

/// The row, with its prompt capabilities withdrawn when its status has no agent behind it.
pub fn bound_only(mut row: SessionInfo) -> SessionInfo {
    if !row.status().is_bound() {
        *row.uniji.prompt_capabilities = PromptCapabilities::new();
    }
    row
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use uniji_protocol::prompt::PromptImageCapabilities;
    use uniji_protocol::session::SessionState;

    use super::*;

    fn row(status: &str) -> SessionInfo {
        let mut row: SessionInfo = serde_json::from_value(json!({
            "sessionId": "s",
            "title": "s",
            "_meta": {"sh.uniji/session": {
                "agent": "a",
                "capabilities": {},
                "promptCapabilities": {},
                "createdAt": 1,
                "state": status,
            }},
        }))
        .expect("a row");
        *row.uniji.prompt_capabilities =
            PromptCapabilities::new().image(PromptImageCapabilities::new());
        row
    }

    #[test]
    fn an_unbound_row_grants_no_prompt_capability() {
        for status in ["_sh.uniji/asleep", "_sh.uniji/lost"] {
            assert!(matches!(
                row(status).status(),
                SessionState::Asleep | SessionState::Lost
            ));
            assert_eq!(
                *bound_only(row(status)).uniji.prompt_capabilities,
                PromptCapabilities::new()
            );
        }
    }

    #[test]
    fn a_bound_row_keeps_what_its_agent_declared() {
        let kept = bound_only(row("idle"));
        assert_eq!(*kept.status(), SessionState::Idle);
        assert!(kept.uniji.prompt_capabilities.image.is_some());
    }
}
