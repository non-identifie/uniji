//! Which sessions are active on one connection: the protocol specification's *Session setup*
//! page, § A session active on a connection.
//! <https://agentclientprotocol.com/protocol/v2/session-setup#session-lifecycle>

use std::collections::HashSet;

use crate::archive::ends_activity;
use crate::envelope::RpcError;
use crate::method;
use serde_json::Value;

/// The sessions active on one connection, read before every session-scoped request.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ActiveSessions(HashSet<String>);

impl ActiveSessions {
    /// Whether `session_id` is active on the connection.
    #[must_use]
    pub fn holds(&self, session_id: &str) -> bool {
        self.0.contains(session_id)
    }

    /// Every session active on the connection, in no order.
    pub fn sessions(&self) -> impl Iterator<Item = &str> {
        self.0.iter().map(String::as_str)
    }

    /// `-32002` for a request that needs its session active on the connection, when it is not.
    #[must_use]
    pub fn refusal(&self, method: &str, params: &Value) -> Option<RpcError> {
        if !session_scoped(method) {
            return None;
        }
        let session_id = named(params)?;
        (!self.holds(session_id)).then(|| RpcError::inactive_session(session_id))
    }

    /// Whether a notification under `method` is ignored: a `session/cancel` naming a session not
    /// active on the connection.
    #[must_use]
    pub fn ignores(&self, method: &str, params: &Value) -> bool {
        method == crate::notification::CANCEL && named(params).is_some_and(|id| !self.holds(id))
    }

    /// Applies what `method`, naming `session_id` in its params, did to the connection's sessions
    /// once `result` answered it. A refused request changes nothing.
    pub fn settle(&mut self, method: &str, session_id: Option<&str>, result: Option<&Value>) {
        let Some(result) = result else { return };
        match method {
            method::NEW_SESSION | method::FORK => {
                if let Some(session_id) = named(result) {
                    self.activate(session_id);
                }
            }
            method::RESUME => {
                if let Some(session_id) = session_id {
                    self.activate(session_id);
                }
            }
            method::CLOSE | method::ARCHIVE | method::DELETE if ends_activity(result) => {
                if let Some(session_id) = session_id {
                    self.end(session_id);
                }
            }
            _ => {}
        }
    }

    /// Makes `session_id` active on the connection.
    pub fn activate(&mut self, session_id: &str) {
        self.0.insert(session_id.to_owned());
    }

    /// Ends `session_id`'s activity on the connection.
    pub fn end(&mut self, session_id: &str) {
        self.0.remove(session_id);
    }
}

/// Whether `method` is one of ACP's session-scoped requests Uniji serves, which need their
/// session active on the connection.
#[must_use]
pub fn session_scoped(method: &str) -> bool {
    matches!(
        method,
        method::PROMPT
            | method::SET_CONFIG_OPTION
            | method::TOOL_CALL_CANCEL
            | method::TERMINAL_CANCEL
    )
}

/// Whether answering `method` may change which sessions are active on the connection.
#[must_use]
pub fn changes_activity(method: &str) -> bool {
    matches!(
        method,
        method::NEW_SESSION
            | method::FORK
            | method::RESUME
            | method::CLOSE
            | method::ARCHIVE
            | method::DELETE
    )
}

/// The `sessionId` a request's params or a result names.
#[must_use]
pub fn named(value: &Value) -> Option<&str> {
    value.get("sessionId").and_then(Value::as_str)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used)]

    use serde_json::json;

    use super::*;
    use crate::archive::archive_checking;

    fn on(id: &str) -> Value {
        json!({"sessionId": id})
    }

    #[test]
    fn a_session_scoped_request_needs_its_session_active() {
        let active = ActiveSessions::default();
        for verb in [
            method::PROMPT,
            method::SET_CONFIG_OPTION,
            method::TOOL_CALL_CANCEL,
            method::TERMINAL_CANCEL,
        ] {
            assert_eq!(
                active.refusal(verb, &on("s1")),
                Some(RpcError::inactive_session("s1")),
                "{verb}"
            );
        }
        for verb in [method::OPEN_SESSION, method::SET_TITLE, method::ARCHIVE] {
            assert_eq!(active.refusal(verb, &on("s1")), None, "{verb}");
        }
    }

    #[test]
    fn new_fork_and_resume_activate_and_close_archive_delete_end() {
        let mut active = ActiveSessions::default();
        active.settle(method::NEW_SESSION, None, Some(&on("made")));
        active.settle(method::FORK, Some("made"), Some(&on("forked")));
        active.settle(method::RESUME, Some("old"), Some(&json!({})));
        for id in ["made", "forked", "old"] {
            assert_eq!(active.refusal(method::PROMPT, &on(id)), None, "{id}");
        }

        active.settle(method::CLOSE, Some("made"), Some(&json!({})));
        active.settle(method::ARCHIVE, Some("forked"), Some(&json!({})));
        active.settle(method::DELETE, Some("old"), Some(&json!({})));
        assert_eq!(active, ActiveSessions::default());
    }

    #[test]
    fn an_archive_answered_checking_leaves_its_session_active() {
        let mut active = ActiveSessions::default();
        active.settle(method::RESUME, Some("s1"), Some(&json!({})));
        let checking = serde_json::to_value(archive_checking()).expect("encodes");

        active.settle(method::ARCHIVE, Some("s1"), Some(&checking));

        assert!(active.holds("s1"));
    }

    #[test]
    fn a_cancel_naming_a_session_not_active_is_ignored() {
        let mut active = ActiveSessions::default();
        assert!(active.ignores(crate::notification::CANCEL, &on("s1")));
        active.settle(method::RESUME, Some("s1"), Some(&json!({})));
        assert!(!active.ignores(crate::notification::CANCEL, &on("s1")));
        assert!(!active.ignores("_sh.uniji/client/presence", &on("s2")));
    }

    #[test]
    fn a_refused_request_changes_nothing() {
        let mut active = ActiveSessions::default();
        active.settle(method::RESUME, Some("s1"), None);
        assert!(!active.holds("s1"));

        active.settle(method::RESUME, Some("s1"), Some(&json!({})));
        active.settle(method::CLOSE, Some("s1"), None);
        assert!(active.holds("s1"));
    }
}
