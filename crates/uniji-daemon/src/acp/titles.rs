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
    adopt_title(session_id, title, state, LabelOrigin::Titled).await;
}

pub(super) const PROMPT_TITLE_LIMIT: usize = 80;

/// The label a prompt gives a session that has no title yet: its first line. A hook's prompt
/// names nothing.
pub(super) fn title_from(prompt: &HandedPrompt) -> Option<String> {
    if prompt.extension_meta.contains_key(crate::hooks::HOOK_META) {
        return None;
    }
    prompt_title(&prompt.prompt, prompt.sender.as_ref())
}

pub(super) async fn adopt_prompt_title(session_id: &str, title: &str, state: &Arc<SharedState>) {
    adopt_title(session_id, title, state, LabelOrigin::Prompt).await;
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
    incoming: LabelOrigin,
) {
    {
        let mut sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get_mut(session_id) else {
            return;
        };
        let unchanged = entry.label == title && entry.label_origin == incoming;
        if !entry.label_origin.yields_to(incoming) || unchanged {
            return;
        }
        entry.title_requests.set(incoming);
        entry.label = title.to_string();
        entry.label_origin = incoming;
        record_title(state, session_id, title, incoming == LabelOrigin::Prompt).await;
    }

    publish_session_changed(state, &session_id.to_string()).await;
}
