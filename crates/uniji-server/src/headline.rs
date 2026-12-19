//! What a session is doing, in one phrase — [`SessionInfoMeta::headline`].
//!
//! [`SessionInfoMeta::headline`]: uniji_protocol::session::SessionInfoMeta::headline

use uniji_protocol::entry::{EntryBody, TranscriptEntry, v2};
use uniji_protocol::tool_call::{ToolCallMeta, ToolCallRole, ToolCallSource};

/// The headline for a transcript, read off its most recent entry that says
/// anything.
///
/// Derived on every read rather than stored beside the session, so the
/// transcript stays the one producer of the fact and nothing has to be kept
/// correct across a turn or a restart.
///
/// Walks back past entries with nothing to say — a turn's end, an unknown
/// body, a blank message, a plan with every step done — so a session between
/// turns still reads as what it last did rather than as nothing. A few
/// entries at most in practice: every turn end follows the entries of its turn.
///
/// Sent whole, however long: what fits is the reading client's to decide by
/// laying it out, and a phone row and a desktop sidebar fit very different
/// amounts.
#[must_use]
pub fn headline(entries: &[TranscriptEntry]) -> Option<String> {
    entries.iter().rev().find_map(|entry| phrase(&entry.body))
}

fn phrase(body: &EntryBody) -> Option<String> {
    let line = match body {
        EntryBody::UserMessage(_)
        | EntryBody::SessionMessage(_)
        | EntryBody::AgentMessage(_)
        | EntryBody::AgentThought(_) => {
            return body
                .text()
                .as_deref()
                .and_then(first_line)
                .map(str::to_string);
        }
        EntryBody::ToolCallUpdate(call) => {
            if let Some(named) = mcp_call(call).or_else(|| loaded_tools(call)) {
                return Some(named);
            }
            let title = call.title.value().and_then(|title| first_line(title))?;
            if call.kind.value() == Some(&v2::ToolKind::Execute) {
                return Some(code_span(title));
            }
            Some(title)
        }
        EntryBody::Permission(permission) => first_line(&permission.title),
        EntryBody::Elicitation(elicitation) => {
            return uniji_protocol::elicitation::heading(&elicitation.requested_schema)
                .and_then(first_line)
                .or_else(|| first_line(&elicitation.message))
                .map(|line| format!("asked: {line}"));
        }
        EntryBody::PlanUpdate(update) => plan_step(update),
        // Named rather than left to a wildcard: a body added later must decide
        // whether it says what a session is doing.
        EntryBody::TerminalUpdate(_)
        | EntryBody::CompactionUpdate(_)
        | EntryBody::Error(_)
        | EntryBody::TurnEnd(_)
        | EntryBody::Unknown(_) => None,
    };
    line.map(str::to_string)
}

/// Named as the client's call row names it.
fn mcp_call(call: &v2::ToolCallUpdate) -> Option<String> {
    mcp_words(&told(call)?.source?)
}

fn told(call: &v2::ToolCallUpdate) -> Option<ToolCallMeta> {
    uniji_protocol::meta::get(call.meta.value(), uniji_protocol::meta::key::TOOL_CALL)
}

fn mcp_words(source: &ToolCallSource) -> Option<String> {
    let ToolCallSource::Mcp { server, tool, .. } = source else {
        return None;
    };
    Some(format!("{server} · {}", tool_words(tool)))
}

/// A tool search's `loaded` list, as the client's call row draws it: `Loaded <tools>`.
fn loaded_tools(call: &v2::ToolCallUpdate) -> Option<String> {
    let ToolCallRole::ToolSearch { loaded, .. } = told(call)?.role? else {
        return None;
    };
    let names: Vec<String> = loaded?
        .into_iter()
        .map(|tool| {
            tool.source
                .as_ref()
                .and_then(mcp_words)
                .unwrap_or(tool.name)
        })
        .collect();
    (!names.is_empty()).then(|| format!("Loaded {}", names.join(", ")))
}

/// A tool's name as words, spelled as the client's `ToolName.words` spells it.
fn tool_words(name: &str) -> String {
    let mut words: Vec<String> = Vec::new();
    let mut current = String::new();
    let mut previous: Option<char> = None;
    for character in name.chars() {
        if matches!(character, '_' | '-' | ' ') {
            if !current.is_empty() {
                words.push(std::mem::take(&mut current));
            }
        } else if character.is_uppercase() && previous.is_some_and(char::is_lowercase) {
            words.push(std::mem::replace(&mut current, character.to_string()));
        } else {
            current.push(character);
        }
        previous = Some(character);
    }
    if !current.is_empty() {
        words.push(current);
    }
    words
        .iter()
        .enumerate()
        .map(|(index, word)| {
            if index == 0 {
                let mut chars = word.chars();
                chars.next().map_or_else(String::new, |first| {
                    first.to_uppercase().chain(chars).collect()
                })
            } else {
                word.to_lowercase()
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// A command as one inline code span, so a client reads it in its code face.
///
/// <https://spec.commonmark.org/0.31.2/#code-spans>
fn code_span(command: &str) -> String {
    let longest_run = command
        .split(|character| character != '`')
        .map(str::len)
        .max()
        .unwrap_or(0);
    let fence = "`".repeat(longest_run + 1);
    let pad = if command.starts_with('`') || command.ends_with('`') {
        " "
    } else {
        ""
    };
    format!("{fence}{pad}{command}{pad}{fence}")
}

fn plan_step(update: &v2::PlanUpdate) -> Option<&str> {
    let v2::PlanUpdateContent::Items(plan) = &update.plan else {
        return None;
    };
    let step = |status| plan.entries.iter().find(|step| step.status == status);
    step(v2::PlanEntryStatus::InProgress)
        .or_else(|| step(v2::PlanEntryStatus::Pending))
        .and_then(|step| first_line(&step.content))
}

/// The first line of prose, block markers dropped and inline emphasis kept.
///
/// A message that is only a code block reads as the block's first line.
pub fn first_line(text: &str) -> Option<&str> {
    let mut open_fence = None;
    let mut first_code = None;
    for line in text.lines().map(str::trim) {
        let line = strip_block_markers(line);
        let delimiter = ["```", "~~~"]
            .into_iter()
            .find(|delimiter| line.starts_with(delimiter));
        match (open_fence, delimiter) {
            (None, Some(_)) => open_fence = delimiter,
            (Some(open), Some(delimiter)) if open == delimiter => open_fence = None,
            (Some(_), _) => {
                if !line.is_empty() {
                    first_code.get_or_insert(line);
                }
            }
            (None, None) if !line.is_empty() => return Some(line),
            (None, None) => {}
        }
    }
    first_code
}

fn strip_block_markers(mut line: &str) -> &str {
    loop {
        let rest = if line.starts_with('#') {
            let body = line.trim_start_matches('#');
            if body.is_empty() || body.starts_with(' ') {
                body
            } else {
                return line;
            }
        } else if let Some(body) = line.strip_prefix('>') {
            body
        } else if let Some(body) = ["- ", "* ", "+ "]
            .iter()
            .find_map(|bullet| line.strip_prefix(bullet))
        {
            body
        } else {
            return line;
        };
        line = rest.trim_start();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uniji_protocol::entry::TurnEndBody;
    use v2::PlanEntryStatus;

    fn entry(body: EntryBody) -> TranscriptEntry {
        TranscriptEntry {
            id: 1,
            turn: 0,
            recorded_at: 0,
            updated_at: 0,
            body,
        }
    }

    fn message(text: &str) -> TranscriptEntry {
        entry(EntryBody::AgentMessage(
            v2::AgentMessage::new("msg-1").content(vec![v2::ContentBlock::from(text)]),
        ))
    }

    fn tool_call(title: &str) -> TranscriptEntry {
        entry(EntryBody::ToolCallUpdate(
            v2::ToolCallUpdate::new("call_1")
                .title(title)
                .kind(v2::ToolKind::Execute)
                .status(v2::ToolCallStatus::InProgress),
        ))
    }

    fn step(content: &str, status: PlanEntryStatus) -> v2::PlanEntry {
        v2::PlanEntry::new(content, v2::PlanEntryPriority::Medium, status)
    }

    #[test]
    fn a_user_message_and_a_thought_read_as_their_text() {
        assert_eq!(
            headline(&[entry(EntryBody::UserMessage(
                v2::UserMessage::new("msg-1").content(vec![v2::ContentBlock::from("Fix the gate")]),
            ))]),
            Some("Fix the gate".to_string())
        );
        let sent = EntryBody::SessionMessage(
            v2::SessionMessage::new("msg-2")
                .sender_session_id(v2::SessionId::new("a-parent"))
                .content(vec![v2::ContentBlock::from("Review the fix")]),
        );
        assert_eq!(headline(&[entry(sent)]), Some("Review the fix".to_string()));
        let thought = EntryBody::AgentThought(
            v2::AgentThought::new("t").content(vec![v2::ContentBlock::from("weighing it")]),
        );
        assert_eq!(headline(&[entry(thought)]), Some("weighing it".to_string()));
    }

    #[test]
    fn a_message_of_only_a_link_says_nothing() {
        let link = EntryBody::AgentMessage(v2::AgentMessage::new("m").content(vec![
            v2::ContentBlock::ResourceLink(v2::ResourceLink::new("a.png", "uniji://media/YQ")),
        ]));
        assert_eq!(
            headline(&[message("before"), entry(link)]),
            Some("before".to_string())
        );
    }

    #[test]
    fn an_empty_transcript_has_nothing_to_say() {
        assert_eq!(headline(&[]), None);
    }

    #[test]
    fn a_tool_call_reads_as_its_title() {
        assert_eq!(
            headline(&[message("on it"), tool_call("cargo build")]),
            Some("`cargo build`".to_string())
        );
        let read = entry(EntryBody::ToolCallUpdate(
            v2::ToolCallUpdate::new("call_1")
                .title("Read src/lib.rs")
                .kind(v2::ToolKind::Read),
        ));
        assert_eq!(headline(&[read]), Some("Read src/lib.rs".to_string()));
    }

    #[test]
    fn a_command_holding_backticks_stays_one_code_span() {
        assert_eq!(
            headline(&[tool_call("echo `date` -- done")]),
            Some("``echo `date` -- done``".to_string())
        );
        assert_eq!(
            headline(&[tool_call("`which cargo`")]),
            Some("`` `which cargo` ``".to_string())
        );
    }

    fn sourced_call(name: &str, source: &serde_json::Value) -> TranscriptEntry {
        let meta = serde_json::json!({"sh.uniji/toolCall": {"source": source}});
        entry(EntryBody::ToolCallUpdate(
            v2::ToolCallUpdate::new("call_1")
                .name(name)
                .title(name)
                .kind(v2::ToolKind::Other)
                .meta(meta.as_object().cloned()),
        ))
    }

    #[test]
    fn an_mcp_call_reads_as_its_server_and_tool_in_words() {
        let call = sourced_call(
            "mcp__hub__archive_workspace",
            &serde_json::json!({"type": "mcp", "server": "hub", "tool": "archive_workspace"}),
        );
        assert_eq!(
            headline(&[call]),
            Some("hub · Archive workspace".to_string())
        );
        let camel = sourced_call(
            "mcp__xcode__XcodeListWorkspaces",
            &serde_json::json!({"type": "mcp", "server": "xcode", "tool": "XcodeListWorkspaces"}),
        );
        assert_eq!(
            headline(&[camel]),
            Some("xcode · Xcode list workspaces".to_string())
        );
    }

    #[test]
    fn a_tool_search_reads_as_the_tools_it_loaded() {
        let meta = serde_json::json!({"sh.uniji/toolCall": {"role": {"type": "tool_search", "loaded": [
            {"name": "mcp__hub__archive_agent",
             "source": {"type": "mcp", "server": "hub", "tool": "archive_agent"}},
            {"name": "WebFetch"},
        ]}}});
        let call = entry(EntryBody::ToolCallUpdate(
            v2::ToolCallUpdate::new("call_1")
                .title("Loaded mcp__hub__archive_agent, WebFetch")
                .kind(v2::ToolKind::Other)
                .meta(meta.as_object().cloned()),
        ));
        assert_eq!(
            headline(&[call]),
            Some("Loaded hub · Archive agent, WebFetch".to_string())
        );
    }

    #[test]
    fn a_tool_search_names_the_tools_it_can_read() {
        let meta = serde_json::json!({"sh.uniji/toolCall": {"role": {"type": "tool_search", "loaded": [
            {"title": "no name"},
            {"name": "WebFetch", "source": "builtin"},
            {"name": "mcp__notes__search", "source": {"type": "mcp", "server": 3}},
        ]}}});
        let call = entry(EntryBody::ToolCallUpdate(
            v2::ToolCallUpdate::new("call_1")
                .title("Loaded tools")
                .kind(v2::ToolKind::Other)
                .meta(meta.as_object().cloned()),
        ));
        assert_eq!(
            headline(&[call]),
            Some("Loaded WebFetch, mcp__notes__search".to_string())
        );
    }

    #[test]
    fn a_call_from_another_source_reads_as_its_title() {
        let skill = sourced_call(
            "Skill",
            &serde_json::json!({"type": "skill", "name": "acme:acme-tasks"}),
        );
        assert_eq!(headline(&[skill]), Some("Skill".to_string()));
    }

    fn elicitation(message: &str, schema: serde_json::Value) -> TranscriptEntry {
        entry(EntryBody::Elicitation(
            uniji_protocol::entry::ElicitationBody {
                elicitation_id: uniji_protocol::elicitation::ElicitationId::new("elicitation-1"),
                tool_call_id: None,
                message: message.to_string(),
                requested_schema: serde_json::from_value(schema).expect("a form"),
                url: None,
                response: None,
                requested_at: 0,
                decided_at: None,
                meta: None,
                mode: uniji_protocol::elicitation::RaisedMode::Form,
            },
        ))
    }

    #[test]
    fn an_elicitation_reads_as_its_first_propertys_title() {
        let asked = elicitation(
            "A few questions",
            serde_json::json!({"type": "object", "properties": {
                "mode": {"type": "string", "title": "Mode", "description": "Which mode?"}
            }}),
        );
        assert_eq!(headline(&[asked]), Some("asked: Mode".to_string()));
    }

    #[test]
    fn an_elicitation_falls_back_to_the_description_then_the_message() {
        let described = elicitation(
            "A few questions",
            serde_json::json!({"type": "object", "properties": {
                "mode": {"type": "string", "description": "Which mode?\nfast or slow"}
            }}),
        );
        assert_eq!(
            headline(&[described]),
            Some("asked: Which mode?".to_string())
        );
        let bare = elicitation(
            "Pick one\nplease",
            serde_json::json!({"type": "object", "properties": {}}),
        );
        assert_eq!(headline(&[bare]), Some("asked: Pick one".to_string()));
    }

    #[test]
    fn a_multi_line_body_reads_as_its_first_non_blank_line() {
        assert_eq!(
            headline(&[message("\n  Opened PR #57  \nwith three commits")]),
            Some("Opened PR #57".to_string())
        );
    }

    #[test]
    fn a_code_fence_is_never_the_headline() {
        assert_eq!(
            headline(&[message("```\nlet x = 1;\n```\nThe fix is in")]),
            Some("The fix is in".to_string())
        );
        assert_eq!(
            headline(&[message("```rust\nlet x = 1;\nlet y = 2;\n```")]),
            Some("let x = 1;".to_string()),
            "a message of only code reads as its first line of code"
        );
        assert_eq!(headline(&[message("```\n```")]), None);
    }

    #[test]
    fn a_quoted_code_fence_is_never_the_headline() {
        assert_eq!(
            headline(&[message("> ```\n> let x = 1;\n> ```\nThe fix is in")]),
            Some("The fix is in".to_string())
        );
    }

    #[test]
    fn a_fence_closes_only_on_its_own_delimiter() {
        assert_eq!(
            headline(&[message("```\n~~~\ncode\n```\nProse")]),
            Some("Prose".to_string())
        );
    }

    #[test]
    fn block_markers_are_dropped_and_inline_emphasis_kept() {
        let read = |text| headline(&[message(text)]);
        assert_eq!(
            read("# 🐝 The Hive That Wouldn't Sleep"),
            Some("🐝 The Hive That Wouldn't Sleep".to_string())
        );
        assert_eq!(read("### Done"), Some("Done".to_string()));
        assert_eq!(read("- opened PR #57"), Some("opened PR #57".to_string()));
        assert_eq!(read("> quoted"), Some("quoted".to_string()));
        assert_eq!(read("> - nested"), Some("nested".to_string()));
        assert_eq!(
            read("🧱 **Spawned:** the worker"),
            Some("🧱 **Spawned:** the worker".to_string())
        );
        assert_eq!(
            read("**Spawned:** the worker"),
            Some("**Spawned:** the worker".to_string())
        );
        assert_eq!(read("#57 merged"), Some("#57 merged".to_string()));
        assert_eq!(read("#\nthen prose"), Some("then prose".to_string()));
    }

    #[test]
    fn a_turn_end_reads_as_what_the_turn_last_did() {
        let entries = [
            tool_call("cargo build"),
            entry(EntryBody::TurnEnd(TurnEndBody {
                stop_reason: "end_turn".to_string(),
            })),
        ];
        assert_eq!(headline(&entries), Some("`cargo build`".to_string()));
    }

    #[test]
    fn a_plan_reads_as_its_step_in_progress_before_its_next_pending_one() {
        let plan = |steps| {
            entry(EntryBody::PlanUpdate(v2::PlanUpdate::new(
                v2::PlanUpdateContent::Items(v2::PlanItems::new("plan-1", steps)),
            )))
        };
        assert_eq!(
            headline(&[plan(vec![
                step("write the test", PlanEntryStatus::Completed),
                step("run the gate", PlanEntryStatus::Pending),
                step("fix the fold", PlanEntryStatus::InProgress),
            ])]),
            Some("fix the fold".to_string())
        );
        assert_eq!(
            headline(&[plan(vec![
                step("write the test", PlanEntryStatus::Completed),
                step("run the gate", PlanEntryStatus::Pending),
            ])]),
            Some("run the gate".to_string())
        );
        assert_eq!(
            headline(&[
                message("starting"),
                plan(vec![step("write the test", PlanEntryStatus::Completed)]),
            ]),
            Some("starting".to_string()),
            "a finished plan says nothing about what is happening now"
        );
    }

    #[test]
    fn a_long_phrase_is_sent_whole() {
        let long = "é".repeat(1000);
        assert_eq!(headline(&[message(&long)]), Some(long));
    }
}
