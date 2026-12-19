//! Adopting a session title from the agent or from its first prompt.

use std::sync::Arc;

use uniji_protocol::entry::v2;

use crate::session_file::record_title;
use crate::session_view::publish_session_changed;
use crate::state::{HandedPrompt, LabelOrigin, SharedState};

/// Adopts a title the agent volunteered as this session's label, over anything
/// but a rename or a generated title.
///
/// An over-long title is dropped rather than truncated: `rename` rejects one at
/// the same bound, and cutting to fit would invent a label no one wrote.
pub(super) async fn adopt_agent_title(session_id: &str, title: &str, state: &Arc<SharedState>) {
    let title = title.trim();
    if title.is_empty() || title.chars().count() > crate::session_view::LABEL_LIMIT {
        return;
    }
    adopt_title(session_id, title, state, |origin| {
        origin.yields_to(LabelOrigin::Titled)
    })
    .await;
}

pub(super) const PROMPT_TITLE_LIMIT: usize = 80;

/// Adopts a prompt's first line as the label of a session that has no title
/// yet.
pub(super) async fn adopt_prompt_title(
    session_id: &str,
    prompt: &HandedPrompt,
    state: &Arc<SharedState>,
) {
    let Some(title) = prompt_title(&prompt.prompt, prompt.sender.as_ref()) else {
        return;
    };
    adopt_title(session_id, &title, state, |origin| {
        origin == LabelOrigin::Ordinal
    })
    .await;
}

pub(super) fn prompt_title(
    prompt: &[v2::ContentBlock],
    sender: Option<&uniji_server::sender::Sender>,
) -> Option<String> {
    let line = prompt
        .iter()
        .filter_map(|block| match block {
            v2::ContentBlock::Text(text) => Some(match sender {
                Some(sender) => crate::message_hops::unframed(sender, &text.text),
                None => text.text.as_str(),
            }),
            _ => None,
        })
        .flat_map(str::lines)
        .map(str::trim)
        .find(|line| !line.is_empty())?;
    if line.chars().count() <= PROMPT_TITLE_LIMIT {
        return Some(line.to_string());
    }
    let kept: String = line.chars().take(PROMPT_TITLE_LIMIT - 1).collect();
    Some(format!("{}…", kept.trim_end()))
}

async fn adopt_title(
    session_id: &str,
    title: &str,
    state: &Arc<SharedState>,
    may_replace: impl FnOnce(LabelOrigin) -> bool,
) {
    {
        let mut sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get_mut(session_id) else {
            return;
        };
        let unchanged = entry.label == title && entry.label_origin == LabelOrigin::Titled;
        if !may_replace(entry.label_origin) || unchanged {
            return;
        }
        entry.label = title.to_string();
        entry.label_origin = LabelOrigin::Titled;
        record_title(state, session_id, title).await;
    }

    publish_session_changed(state, &session_id.to_string()).await;
}
