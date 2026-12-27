//! A session's last turns, and how they read as text.

use uniji_protocol::entry::{EntryBody, TranscriptEntry, v2};
use uniji_protocol::session::SessionState;

use crate::terminal::neutralize;

/// How many characters of a tool call's title are printed.
const TITLE: usize = 200;

/// The last turns of a session, whole and oldest first.
#[derive(Debug)]
pub(crate) struct Turns {
    pub(crate) entries: Vec<TranscriptEntry>,
    /// Whether the last of them is still in flight.
    pub(crate) running: bool,
    /// Whether the session holds turns before them.
    pub(crate) earlier: bool,
}

/// Where the newest `count` turns start in `transcript`, when it holds them whole: every
/// turn, when it holds fewer and `whole` says it reaches the session's start.
pub(super) fn start_of(transcript: &[TranscriptEntry], count: u32, whole: bool) -> Option<usize> {
    let mut starts = (0..transcript.len())
        .rev()
        .filter(|&at| at > 0 && transcript[at - 1].turn != transcript[at].turn);
    let nth = usize::try_from(count).unwrap_or(usize::MAX) - 1;
    starts.nth(nth).or(whole.then_some(0))
}

impl Turns {
    pub(super) fn new(entries: Vec<TranscriptEntry>, state: &SessionState, earlier: bool) -> Self {
        let ended = entries
            .last()
            .is_none_or(|entry| matches!(entry.body, EntryBody::TurnEnd(_)));
        Self {
            running: state.has_turn() && !ended,
            entries,
            earlier,
        }
    }

    pub(crate) fn count(&self) -> usize {
        self.each().count()
    }

    fn each(&self) -> impl Iterator<Item = &[TranscriptEntry]> {
        self.entries.chunk_by(|a, b| a.turn == b.turn)
    }

    /// Each turn under a heading: its prompts, replies and errors, and a line per tool call.
    pub(crate) fn text(&self) -> String {
        let last = self.entries.last().map(|entry| entry.turn);
        let mut blocks: Vec<String> = Vec::new();
        for turn in self.each() {
            let number = turn[0].turn;
            let running = self.running && Some(number) == last;
            let mark = if running { ", running" } else { "" };
            blocks.push(format!("=== Turn {number}{mark} ==="));
            let heading = blocks.len();
            let mut after_call = false;
            for entry in turn {
                let Some(block) = block(&entry.body) else {
                    continue;
                };
                let is_call = matches!(entry.body, EntryBody::ToolCallUpdate(_));
                match blocks.last_mut() {
                    Some(calls) if is_call && after_call => {
                        calls.push('\n');
                        calls.push_str(&block);
                    }
                    _ => blocks.push(block),
                }
                after_call = is_call;
            }
            if blocks.len() == heading {
                blocks.push("(no messages or tool calls)".to_string());
            }
        }
        neutralize(&blocks.join("\n\n")).into_owned()
    }
}

fn block(body: &EntryBody) -> Option<String> {
    let text = body.text().map(|text| text.trim().to_string());
    match body {
        EntryBody::UserMessage(_) => Some(format!("Prompt:\n{}", or_no_text(text))),
        EntryBody::SessionMessage(message) => {
            let sender = message.sender_session_id.value().map_or_else(
                || "another session".to_string(),
                |id| format!("session {id}"),
            );
            Some(format!("Message from {sender}:\n{}", or_no_text(text)))
        }
        EntryBody::AgentMessage(_) => text
            .filter(|text| !text.is_empty())
            .map(|text| format!("Reply:\n{text}")),
        EntryBody::ToolCallUpdate(call) => Some(call_line(call)),
        EntryBody::Error(error) => Some(format!("Error: {}", error.message)),
        _ => None,
    }
}

fn or_no_text(text: Option<String>) -> String {
    text.filter(|text| !text.is_empty())
        .unwrap_or_else(|| "(no text)".to_string())
}

fn call_line(call: &v2::ToolCallUpdate) -> String {
    let mut title = [call.title.value(), call.name.value()]
        .into_iter()
        .flatten()
        .map(|named| named.split_whitespace().collect::<Vec<_>>().join(" "))
        .find(|named| !named.is_empty())
        .unwrap_or_else(|| "tool call".to_string());
    if let Some((cut, _)) = title.char_indices().nth(TITLE) {
        title.truncate(cut);
        title.push('…');
    }
    let status = call.status.value().cloned().unwrap_or_default();
    let status = serde_json::to_value(status)
        .ok()
        .and_then(|status| status.as_str().map(str::to_string))
        .unwrap_or_default();
    format!("- {title} ({status})")
}

#[cfg(test)]
mod tests {
    use super::*;
    use uniji_protocol::entry::{ErrorBody, TurnEndBody};

    fn entries(bodies: Vec<(u64, EntryBody)>) -> Vec<TranscriptEntry> {
        (1..)
            .zip(bodies)
            .map(|(id, (turn, body))| TranscriptEntry {
                id,
                turn,
                recorded_at: 0,
                updated_at: 0,
                body,
            })
            .collect()
    }

    fn user(text: &str) -> EntryBody {
        let content = match text {
            "" => vec![],
            text => vec![v2::ContentBlock::from(text.to_string())],
        };
        EntryBody::UserMessage(v2::UserMessage::new("u").content(content))
    }

    fn agent(text: &str) -> EntryBody {
        let content = vec![v2::ContentBlock::from(text.to_string())];
        EntryBody::AgentMessage(v2::AgentMessage::new("a").content(content))
    }

    fn call(title: &str, status: v2::ToolCallStatus) -> EntryBody {
        EntryBody::ToolCallUpdate(
            v2::ToolCallUpdate::new("c")
                .title(title.to_string())
                .status(status),
        )
    }

    fn end() -> EntryBody {
        EntryBody::TurnEnd(TurnEndBody {
            stop_reason: "end_turn".to_string(),
        })
    }

    #[test]
    fn a_turn_reads_as_its_prompt_replies_and_a_line_per_call() {
        let entries = entries(vec![
            (3, user("fix it")),
            (3, agent("Looking.")),
            (3, call("Read a.rs", v2::ToolCallStatus::Completed)),
            (3, call("cargo test\n  --all", v2::ToolCallStatus::Failed)),
            (3, agent("Fixed.")),
            (3, end()),
            (4, user("and now?")),
            (4, call("Edit b.rs", v2::ToolCallStatus::InProgress)),
        ]);

        let turns = Turns::new(entries, &SessionState::Running, false);

        assert_eq!(
            turns.text(),
            "=== Turn 3 ===\n\n\
             Prompt:\nfix it\n\n\
             Reply:\nLooking.\n\n\
             - Read a.rs (completed)\n\
             - cargo test --all (failed)\n\n\
             Reply:\nFixed.\n\n\
             === Turn 4, running ===\n\n\
             Prompt:\nand now?\n\n\
             - Edit b.rs (in_progress)"
        );
    }

    #[test]
    fn a_prompt_with_no_text_and_a_failed_turn_are_not_blank() {
        let failed = EntryBody::Error(ErrorBody {
            message: "out of quota".to_string(),
            code: None,
            failure: None,
        });
        let entries = entries(vec![(0, user("")), (0, failed), (0, end())]);

        let turns = Turns::new(entries, &SessionState::Idle, false);

        assert_eq!(
            turns.text(),
            "=== Turn 0 ===\n\nPrompt:\n(no text)\n\nError: out of quota"
        );
    }

    #[test]
    fn a_turn_holding_only_its_end_says_so() {
        let entries = entries(vec![(0, agent("Done.")), (0, end()), (1, end())]);

        let text = Turns::new(entries, &SessionState::Idle, false).text();

        assert!(
            text.ends_with("=== Turn 1 ===\n\n(no messages or tool calls)"),
            "{text}"
        );
    }

    #[test]
    fn a_call_with_a_blank_title_reads_as_its_name() {
        let named = v2::ToolCallUpdate::new("c")
            .title(" ".to_string())
            .name("web_search".to_string());
        assert_eq!(call_line(&named), "- web_search (pending)");
        assert_eq!(
            call_line(&v2::ToolCallUpdate::new("c")),
            "- tool call (pending)"
        );
    }

    #[test]
    fn a_long_title_is_cut_between_characters_and_an_escape_is_shown() {
        let title = format!("\u{1b}[2J{}", "é".repeat(TITLE));
        let entries = entries(vec![(0, call(&title, v2::ToolCallStatus::Completed))]);

        let text = Turns::new(entries, &SessionState::Idle, false).text();

        assert!(text.contains("- \\x1b[2J"), "{text}");
        assert!(text.ends_with("é… (completed)"), "{text}");
    }

    #[test]
    fn a_session_whose_last_turn_ended_marks_none_as_running() {
        let entries = entries(vec![(0, user("one")), (0, end())]);
        assert!(!Turns::new(entries, &SessionState::Running, false).running);
    }

    #[test]
    fn turns_are_held_once_the_one_before_them_shows() {
        let held = entries(vec![(1, end()), (2, user("a")), (2, end()), (3, user("b"))]);
        assert_eq!(start_of(&held, 1, false), Some(3));
        assert_eq!(start_of(&held, 2, false), Some(1));
        assert_eq!(start_of(&held, 3, false), None);
        assert_eq!(start_of(&held, 3, true), Some(0));
        assert_eq!(start_of(&held, 9, true), Some(0));
    }
}
