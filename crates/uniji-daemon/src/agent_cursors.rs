//! The session cursors the agent announces before its prompts, which its
//! `session/fork` takes.
//! Specified in the daemon's turns page, § Rewind.

use std::sync::Arc;

use agent_client_protocol::schema::MaybeUndefined;
use agent_client_protocol::v1::schema::{
    CursorAnchor, CursorAnchorPosition, CursorUpdate, SessionNotification, SessionUpdate,
};
use uniji_protocol::entry::{EntryBody, EntryId, TranscriptEntry};

use crate::session_file::Transcript;
use crate::state::SharedState;

/// The cursor before each prompt the agent can fork at.
#[derive(Debug, Default)]
pub struct AgentCursors {
    held: Vec<(EntryId, String)>,
}

impl AgentCursors {
    /// The cursor before the prompt `prompt`, when the agent announced one.
    pub(crate) fn at(&self, prompt: EntryId) -> Option<&str> {
        self.held
            .iter()
            .find(|(held, _)| *held == prompt)
            .map(|(_, cursor)| cursor.as_str())
    }

    fn prompt_of(&self, cursor: &str) -> Option<EntryId> {
        self.held
            .iter()
            .find(|(_, held)| held == cursor)
            .map(|(prompt, _)| *prompt)
    }

    /// The prompts a cursor is held for.
    pub(crate) fn prompts(&self) -> Vec<EntryId> {
        self.held.iter().map(|(prompt, _)| *prompt).collect()
    }

    /// The prompt whose cursor changed, held or given up.
    fn take(&mut self, transcript: &[TranscriptEntry], update: &CursorUpdate) -> Option<EntryId> {
        let cursor = update.cursor_id.to_string();
        let forks = match &update.capabilities {
            MaybeUndefined::Undefined => return None,
            MaybeUndefined::Null => false,
            MaybeUndefined::Value(capabilities) => capabilities.fork.is_some(),
        };
        // A later update may leave the anchor out, and no anchor moves.
        let placed = self.prompt_of(&cursor);
        if !forks {
            self.held.retain(|(_, held)| *held != cursor);
            return placed;
        }
        if placed.is_some() {
            return None;
        }
        let prompt = prompt_after(transcript, update.anchor.as_ref()?)?;
        self.held.retain(|(held, _)| *held != prompt);
        self.held.push((prompt, cursor));
        Some(prompt)
    }
}

/// The newest prompt, when `anchor` is the agent's last item before it. ACP v1 never reports a
/// prompt its client sent, so a live cursor is anchored `after` what precedes the prompt.
/// <https://agentclientprotocol.com/rfds/session-cursors#differences-in-v1>
fn prompt_after(transcript: &[TranscriptEntry], anchor: &CursorAnchor) -> Option<EntryId> {
    let at = transcript
        .iter()
        .rposition(|entry| entry.body.is_prompt())?;
    let last = transcript[..at]
        .iter()
        .rev()
        .find(|entry| is_agent_item(&entry.body))?;
    names(anchor, &last.body).then(|| transcript[at].id)
}

fn is_agent_item(body: &EntryBody) -> bool {
    matches!(
        body,
        EntryBody::AgentMessage(_)
            | EntryBody::AgentThought(_)
            | EntryBody::ToolCallUpdate(_)
            | EntryBody::CompactionUpdate(_)
    )
}

fn names(anchor: &CursorAnchor, body: &EntryBody) -> bool {
    let (named, position) = match (anchor, body) {
        (CursorAnchor::AgentMessage(anchor), EntryBody::AgentMessage(message)) => (
            anchor.message_id.0 == message.message_id.0,
            &anchor.position,
        ),
        (CursorAnchor::AgentThought(anchor), EntryBody::AgentThought(thought)) => (
            anchor.message_id.0 == thought.message_id.0,
            &anchor.position,
        ),
        (CursorAnchor::ToolCall(anchor), EntryBody::ToolCallUpdate(call)) => (
            anchor.tool_call_id.0 == call.tool_call_id.0,
            &anchor.position,
        ),
        (CursorAnchor::Compaction(anchor), EntryBody::CompactionUpdate(compaction)) => (
            anchor.compaction_id.0 == compaction.compaction_id.0,
            &anchor.position,
        ),
        _ => return false,
    };
    named && *position == CursorAnchorPosition::After
}

/// Takes in the cursor `notification` carries.
pub(crate) async fn take(
    state: &Arc<SharedState>,
    session_id: &str,
    transcript: &Transcript,
    notification: &SessionNotification,
) {
    let SessionUpdate::CursorUpdate(update) = &notification.update else {
        return;
    };
    let mut sessions = state.sessions.lock().await;
    let Some(entry) = sessions.get_mut(session_id) else {
        return;
    };
    let taken = entry.agent_cursors.take(&transcript.lock().await, update);
    drop(sessions);
    if let Some(prompt) = taken {
        crate::cursors::changed(state, session_id, prompt).await;
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;

    fn transcript(bodies: &[Value]) -> Vec<TranscriptEntry> {
        (1_u64..)
            .zip(bodies)
            .map(|(id, body)| {
                serde_json::from_value(json!({"id": id, "turn": 0, "body": body}))
                    .expect("an entry")
            })
            .collect()
    }

    fn user(id: &str) -> Value {
        json!({"sessionUpdate": "user_message", "messageId": id, "content": []})
    }

    fn agent(id: &str) -> Value {
        json!({"sessionUpdate": "agent_message", "messageId": id, "content": []})
    }

    fn call(id: &str) -> Value {
        json!({"sessionUpdate": "tool_call_update", "toolCallId": id, "title": "Run"})
    }

    fn after_message(id: &str) -> Value {
        json!({"type": "agent_message", "messageId": id, "position": "after"})
    }

    fn cursor(id: &str, capabilities: &Value, anchor: &Value) -> CursorUpdate {
        serde_json::from_value(
            json!({"cursorId": id, "capabilities": capabilities, "anchor": anchor}),
        )
        .expect("a cursor")
    }

    fn forkable(id: &str, anchor: &Value) -> CursorUpdate {
        cursor(id, &json!({"fork": {}}), anchor)
    }

    #[test]
    fn a_cursor_belongs_to_the_prompt_its_anchor_precedes() {
        let held = transcript(&[user("u1"), agent("a1"), user("u2")]);
        let mut cursors = AgentCursors::default();
        cursors.take(&held, &forkable("c2", &after_message("a1")));
        assert_eq!(cursors.at(3), Some("c2"));
        assert_eq!(cursors.at(1), None);
    }

    #[test]
    fn a_cursor_after_a_tool_call_belongs_to_the_prompt_that_follows_it() {
        let held = transcript(&[user("u1"), agent("a1"), call("t1"), user("u2")]);
        let mut cursors = AgentCursors::default();
        cursors.take(
            &held,
            &forkable(
                "c2",
                &json!({"type": "tool_call", "toolCallId": "t1", "position": "after"}),
            ),
        );
        assert_eq!(cursors.at(4), Some("c2"));
    }

    #[test]
    fn a_cursor_anchored_anywhere_else_is_dropped() {
        let held = transcript(&[user("u1"), agent("a1"), user("u2"), agent("a2")]);
        for anchor in [
            after_message("a2"),
            after_message("unknown"),
            json!({"type": "agent_message", "messageId": "a1", "position": "before"}),
            json!({"type": "user_message", "messageId": "u2", "position": "before"}),
            json!({"type": "_vendor", "position": "after"}),
        ] {
            let mut cursors = AgentCursors::default();
            cursors.take(&held, &forkable("c", &anchor));
            assert!(cursors.held.is_empty(), "{anchor}");
        }
    }

    #[test]
    fn a_cursor_no_fork_takes_is_not_held() {
        let held = transcript(&[user("u1"), agent("a1"), user("u2")]);
        let mut cursors = AgentCursors::default();
        cursors.take(
            &held,
            &cursor("c2", &json!({"rewind": {}}), &after_message("a1")),
        );
        assert_eq!(cursors.at(3), None);
        cursors.take(&held, &forkable("c2", &after_message("a1")));
        let cleared = json!({"cursorId": "c2", "capabilities": null});
        cursors.take(&held, &serde_json::from_value(cleared).expect("a cursor"));
        assert_eq!(cursors.at(3), None, "a cleared cursor is gone");
    }

    #[test]
    fn a_held_cursor_stays_with_its_prompt_through_later_updates() {
        let mut held = transcript(&[user("u1"), agent("a1"), user("u2")]);
        let mut cursors = AgentCursors::default();
        cursors.take(&held, &forkable("c2", &after_message("a1")));
        held.extend(
            transcript(&[user("u1"), agent("a1"), user("u2"), agent("a2"), user("u3")])
                .split_off(3),
        );
        let unanchored = json!({"cursorId": "c2", "capabilities": {"fork": {}}});
        for update in [
            serde_json::from_value(unanchored).expect("a cursor"),
            forkable("c2", &after_message("a1")),
        ] {
            cursors.take(&held, &update);
            assert_eq!(cursors.at(3), Some("c2"));
            assert_eq!(cursors.at(5), None);
        }
    }
}
