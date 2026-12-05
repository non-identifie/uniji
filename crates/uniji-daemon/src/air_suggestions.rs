//! The next prompt claude-agent-acp predicts, sent to a client that declares
//! AIR as `session_info_update._meta.promptSuggestions`.
//! Specified in the prompt-turn protocol page, § Prompt suggestions.

use std::sync::Arc;

use agent_client_protocol::v1::schema::{SessionNotification, SessionUpdate};
use serde::Deserialize;
use uniji_protocol::entry::{EntryBody, TranscriptEntry};
use uniji_protocol::{
    event::Event,
    prompt::{PromptSuggestion, SessionPromptSuggestionsUpdateNotification},
};
use uniji_server::air::AirName;

use crate::state::SharedState;
use crate::transcript::Transcript;

/// What a session's agent predicted, and what clients are shown of it.
#[derive(Debug, Default)]
pub struct Predicted {
    /// What the agent believes the client holds. It never resends an unchanged
    /// prediction, so one a turn hid comes back from here.
    held: Vec<PromptSuggestion>,
    shown: Vec<PromptSuggestion>,
}

impl Predicted {
    #[must_use]
    pub(crate) fn shown(&self) -> &[PromptSuggestion] {
        &self.shown
    }

    /// A prediction the agent made and the client was shown, as if it had arrived.
    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn held_and_shown(suggestions: Vec<PromptSuggestion>) -> Self {
        Self {
            held: suggestions.clone(),
            shown: suggestions,
        }
    }
}

#[derive(Deserialize)]
struct Suggestions {
    suggestions: Vec<Suggestion>,
}

#[derive(Deserialize)]
struct Suggestion {
    text: String,
}

/// Whether `value` reads as the prediction `read` takes, so a payload the
/// daemon ignores does not replace one it took.
pub(crate) fn readable(value: &serde_json::Value) -> bool {
    Suggestions::deserialize(value).is_ok()
}

/// The suggestions `update` carries, or `None` when it carries no readable list.
/// A suggestion repeating `last_prompt` is dropped: after a turn the agent took
/// on its own, the CLI can predict the person's previous prompt verbatim.
fn read(update: &SessionUpdate, last_prompt: Option<&str>) -> Option<Vec<PromptSuggestion>> {
    let SessionUpdate::SessionInfoUpdate(info) = update else {
        return None;
    };
    let value = info
        .meta
        .as_ref()?
        .get(AirName::PromptSuggestions.as_str())?;
    let read = Suggestions::deserialize(value).ok()?;
    Some(
        read.suggestions
            .into_iter()
            .filter_map(|suggestion| {
                let text = suggestion.text.trim();
                (!text.is_empty() && Some(text) != last_prompt)
                    .then(|| PromptSuggestion::new(vec![text.into()]))
            })
            .collect(),
    )
}

/// Holds and announces the suggestions `notification` carries, leaving it
/// whole for the fold, which still reads its title.
pub(crate) async fn take(
    state: &Arc<SharedState>,
    session_id: &str,
    transcript: &Transcript,
    notification: &SessionNotification,
) {
    if !matches!(notification.update, SessionUpdate::SessionInfoUpdate(_)) {
        return;
    }
    let last_prompt = last_prompt(&transcript.lock().await);
    if let Some(suggestions) = read(&notification.update, last_prompt.as_deref()) {
        show(state, session_id, |predicted| {
            predicted.held.clone_from(&suggestions);
            suggestions
        })
        .await;
    }
}

fn last_prompt(entries: &[TranscriptEntry]) -> Option<String> {
    entries.iter().rev().find_map(|entry| match &entry.body {
        EntryBody::UserMessage(_) => entry.body.text().map(|text| text.trim().to_string()),
        _ => None,
    })
}

/// Drops the prediction: the conversation it followed from is gone.
pub(crate) async fn clear(state: &Arc<SharedState>, session_id: &str) {
    show(state, session_id, |predicted| {
        predicted.held.clear();
        Vec::new()
    })
    .await;
}

/// Hides the prediction while a turn runs, keeping what the agent holds.
pub(crate) async fn hide(state: &Arc<SharedState>, session_id: &str) {
    show(state, session_id, |_| Vec::new()).await;
}

/// Shows again what a turn hid, unless the agent predicted anew meanwhile.
pub(crate) async fn restore(state: &Arc<SharedState>, session_id: &str) {
    show(state, session_id, |predicted| predicted.held.clone()).await;
}

async fn show(
    state: &Arc<SharedState>,
    session_id: &str,
    next: impl FnOnce(&mut Predicted) -> Vec<PromptSuggestion>,
) {
    let suggestions = {
        let mut sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get_mut(session_id) else {
            return;
        };
        let predicted = &mut entry.prompt_suggestions;
        let suggestions = next(predicted);
        if predicted.shown == suggestions {
            return;
        }
        predicted.shown.clone_from(&suggestions);
        suggestions
    };
    state.publish(Event::SessionPromptSuggestionsUpdate(
        SessionPromptSuggestionsUpdateNotification {
            session_id: session_id.to_string(),
            suggestions,
        },
    ));
}

#[cfg(test)]
mod tests {
    use agent_client_protocol::v1::schema::SessionInfoUpdate;
    use serde_json::json;

    use super::*;

    fn info(meta: &serde_json::Value) -> SessionUpdate {
        SessionUpdate::SessionInfoUpdate(
            SessionInfoUpdate::new().meta(meta.as_object().cloned().expect("an object")),
        )
    }

    #[test]
    fn reads_trimmed_texts_and_drops_blank_ones() {
        let update = info(&json!({"promptSuggestions": {"suggestions": [
            {"text": "  Run the tests "}, {"text": " "},
        ]}}));
        assert_eq!(
            read(&update, None),
            Some(vec![PromptSuggestion::new(vec!["Run the tests".into()])])
        );
    }

    #[test]
    fn drops_a_suggestion_repeating_the_last_prompt() {
        let update = info(&json!({"promptSuggestions": {"suggestions": [
            {"text": " Some changes were done, check "}, {"text": "Run the tests"},
        ]}}));
        assert_eq!(
            read(&update, Some("Some changes were done, check")),
            Some(vec![PromptSuggestion::new(vec!["Run the tests".into()])])
        );
    }

    #[test]
    fn a_title_alone_is_no_list() {
        let update = SessionUpdate::SessionInfoUpdate(SessionInfoUpdate::new().title("t"));
        assert_eq!(read(&update, None), None);
        assert_eq!(read(&info(&json!({"promptSuggestions": 3})), None), None);
    }
}
