//! The asks an open session holds: the permissions and questions waiting on a
//! person to answer them.
//!
//! The rules are the protocol's: what can still be answered is rebuilt from
//! what the session's open returns, never from its transcript; a push for
//! another session is not this session's; and an ask leaves once it is
//! resolved, however it was.

use serde_json::Value;

use uniji_protocol::elicitation::{ElicitationRequestedNotification, RaisedMode};
use uniji_protocol::entry::EntryBody;
use uniji_protocol::event::Event;
use uniji_protocol::permission::PermissionRequestedNotification;

use crate::transcript::Transcript;

/// The agent stopping to put something to a person.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Ask {
    /// It asks to run a tool, and offers the options an answer picks from.
    Permission(PermissionRequestedNotification),
    /// It asks the questions of a form.
    Question(ElicitationRequestedNotification),
}

impl Ask {
    /// The server's id for it, which an answer names.
    pub fn id(&self) -> String {
        match self {
            Self::Permission(asked) => asked.permission_id.clone(),
            Self::Question(asked) => asked.elicitation_id.to_string(),
        }
    }

    /// The session whose turn it holds.
    pub fn session(&self) -> &str {
        match self {
            Self::Permission(asked) => &asked.session_id,
            Self::Question(asked) => &asked.session_id,
        }
    }

    /// The transcript's own entry for it, which sits where it was raised.
    fn recorded_in(&self, body: &EntryBody) -> bool {
        match (self, body) {
            (Self::Permission(asked), EntryBody::Permission(entry)) => {
                entry.permission_id == asked.permission_id
            }
            (Self::Question(asked), EntryBody::Elicitation(entry)) => {
                entry.elicitation_id == asked.elicitation_id
            }
            _ => false,
        }
    }
}

/// Whether a terminal client can answer it: a page to open is left to a client that opens one.
fn asks_a_form(asked: &ElicitationRequestedNotification) -> bool {
    asked.mode != RaisedMode::Url
}

/// A session's pending asks, oldest first.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Asks {
    pending: Vec<Ask>,
}

impl Asks {
    /// Reads the pending asks of `session` from the result of
    /// `_sh.uniji/session/open`. The two lists are each oldest first; they are
    /// interleaved by where `transcript` records each ask, one it does not
    /// record going last. An ask that does not decode is left out.
    pub fn opened(session: &str, result: &Value, transcript: &Transcript) -> Self {
        let listed = |member: &str| {
            result
                .get(member)
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default()
        };
        let permissions = listed("pendingPermissions").into_iter().filter_map(|sent| {
            serde_json::from_value::<PermissionRequestedNotification>(sent)
                .ok()
                .map(Ask::Permission)
        });
        let questions = listed("pendingElicitations")
            .into_iter()
            .filter_map(|sent| {
                serde_json::from_value::<ElicitationRequestedNotification>(sent)
                    .ok()
                    .filter(asks_a_form)
                    .map(Ask::Question)
            });
        let mut pending: Vec<Ask> = permissions
            .chain(questions)
            .filter(|ask| ask.session() == session)
            .collect();
        let entries = transcript.entries();
        pending.sort_by_key(|ask| {
            entries
                .iter()
                .position(|entry| ask.recorded_in(&entry.body))
                .unwrap_or(usize::MAX)
        });
        Self { pending }
    }

    /// The asks waiting, oldest first.
    pub fn pending(&self) -> &[Ask] {
        &self.pending
    }

    /// Folds a push in: an ask raised for `session` joins the end, and one
    /// resolved leaves. Returns whether the asks changed; a push for another
    /// session, an ask already held, and the end of one not held change nothing.
    pub fn fold(&mut self, session: &str, event: Event) -> bool {
        let raised = match event {
            Event::PermissionRequested(asked) => Ask::Permission(asked),
            Event::ElicitationRequested(asked) if asks_a_form(&asked) => Ask::Question(asked),
            Event::PermissionResolved(resolved) if resolved.session_id == session => {
                return self.resolve(&resolved.permission_id);
            }
            Event::ElicitationResolved(resolved) if resolved.session_id == session => {
                return self.resolve(&resolved.elicitation_id.to_string());
            }
            _ => return false,
        };
        let id = raised.id();
        if raised.session() != session || self.pending.iter().any(|held| held.id() == id) {
            return false;
        }
        self.pending.push(raised);
        true
    }

    fn resolve(&mut self, id: &str) -> bool {
        let before = self.pending.len();
        self.pending.retain(|held| held.id() != id);
        self.pending.len() != before
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn permission(session: &str, id: &str) -> Value {
        json!({
            "sessionId": session, "permissionId": id, "title": "Write src/main.rs",
            "options": [{"optionId": "allow", "name": "Allow", "kind": "allow_once"}],
        })
    }

    fn question(session: &str, id: &str) -> Value {
        json!({
            "sessionId": session, "elicitationId": id, "mode": "form",
            "message": "A few questions",
            "requestedSchema": {"type": "object", "properties": {
                "pace": {"type": "string", "enum": ["steady", "fast"]},
            }},
        })
    }

    fn event(method: &str, params: Value) -> Event {
        Event::from_notification(method, params)
            .expect("a known method")
            .expect("decodes")
    }

    fn ids(asks: &Asks) -> Vec<String> {
        asks.pending().iter().map(Ask::id).collect()
    }

    #[test]
    fn the_open_rebuilds_the_asks_in_the_order_they_were_raised() {
        let transcript = Transcript::opened(&json!({
            "seq": 1, "state": "running", "pendingPermissions": [], "pendingElicitations": [],
            "transcript": [
            {"id": 1, "turn": 0, "recordedAt": 0, "updatedAt": 0, "body": {
                "sessionUpdate": "_sh.uniji/elicitation", "elicitationId": "q-1", "mode": "form",
                "message": "A few questions",
                "requestedSchema": {"type": "object", "properties": {}},
                "requestedAt": 0,
            }},
            {"id": 2, "turn": 0, "recordedAt": 0, "updatedAt": 0, "body": {
                "sessionUpdate": "_sh.uniji/permission", "permissionId": "p-1",
                "title": "Write src/main.rs",
                "options": [{"optionId": "allow", "name": "Allow", "kind": "allow_once"}],
                "requestedAt": 0,
            }},
        ]}))
        .expect("a transcript");
        let result = json!({
            "pendingPermissions": [permission("s", "p-2"), permission("s", "p-1")],
            "pendingElicitations": [question("s", "q-1"), {"sessionId": "s"}],
        });

        let asks = Asks::opened("s", &result, &transcript);
        assert_eq!(ids(&asks), ["q-1", "p-1", "p-2"]);
    }

    #[test]
    fn a_page_to_open_is_not_an_ask_here() {
        let page = json!({
            "sessionId": "s", "elicitationId": "q-2", "mode": "url",
            "message": "Sign in", "url": "https://example.com/device",
        });
        let mut asks = Asks::default();
        assert!(!asks.fold("s", event("_sh.uniji/elicitation/requested", page.clone())));
        let opened = Asks::opened(
            "s",
            &json!({"pendingElicitations": [page, question("s", "q-1")]}),
            &Transcript::default(),
        );
        assert_eq!(ids(&opened), ["q-1"]);
    }

    #[test]
    fn a_push_raises_an_ask_and_its_resolution_ends_it() {
        let mut asks = Asks::default();
        assert!(asks.fold(
            "s",
            event("_sh.uniji/permission/requested", permission("s", "p-1"))
        ));
        assert!(!asks.fold(
            "s",
            event("_sh.uniji/permission/requested", permission("s", "p-1"))
        ));
        assert!(!asks.fold(
            "s",
            event("_sh.uniji/permission/requested", permission("t", "p-2"))
        ));
        assert!(asks.fold(
            "s",
            event("_sh.uniji/elicitation/requested", question("s", "q-1"))
        ));
        assert_eq!(ids(&asks), ["p-1", "q-1"]);

        let resolved = json!({
            "sessionId": "s", "permissionId": "p-1",
            "outcome": {"outcome": "selected", "optionId": "allow"},
        });
        assert!(asks.fold(
            "s",
            event("_sh.uniji/permission/resolved", resolved.clone())
        ));
        assert!(!asks.fold("s", event("_sh.uniji/permission/resolved", resolved)));
        let elsewhere = json!({
            "sessionId": "t", "elicitationId": "q-1", "response": {"action": "cancel"},
        });
        assert!(!asks.fold("s", event("_sh.uniji/elicitation/resolved", elsewhere)));
        let withdrawn = json!({
            "sessionId": "s", "elicitationId": "q-1", "response": {"action": "cancel"},
        });
        assert!(asks.fold("s", event("_sh.uniji/elicitation/resolved", withdrawn)));
        assert_eq!(asks.pending(), []);
    }
}
