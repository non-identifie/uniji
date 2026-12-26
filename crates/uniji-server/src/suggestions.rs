//! Which of an agent's predicted prompts a client is shown.
//! docs/protocol/prompt-turn.md § Prompt suggestions

use uniji_protocol::entry::{EntryBody, TranscriptEntry};
use uniji_protocol::prompt::PromptSuggestion;

/// The text of the newest user message, trimmed.
#[must_use]
pub fn last_prompt(entries: &[TranscriptEntry]) -> Option<String> {
    entries.iter().rev().find_map(|entry| match &entry.body {
        EntryBody::UserMessage(_) => entry.body.text().map(|text| text.trim().to_string()),
        _ => None,
    })
}

/// `texts`, trimmed, without the blank ones and any repeating `last_prompt`: after a turn an
/// agent took on its own, it can predict the person's previous prompt verbatim.
#[must_use]
pub fn fresh<'a>(
    texts: impl IntoIterator<Item = &'a str>,
    last_prompt: Option<&str>,
) -> Vec<PromptSuggestion> {
    texts
        .into_iter()
        .map(str::trim)
        .filter(|text| !text.is_empty() && Some(*text) != last_prompt)
        .map(|text| PromptSuggestion::new(vec![text.into()]))
        .collect()
}
