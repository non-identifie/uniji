//! A command's output as an agent reports it on the call that ran it: Zed's `_meta` terminal
//! keys for a shell command, and for one codex-acp files as a listing or a search, `rawOutput`.
//! Specified in the ACP backend page, § Codex's command output.

use data_encoding::BASE64;
use serde_json::Value;
use uniji_protocol::entry::{self, v2};

use super::input::ToolCallPatch;
use super::{
    TurnState, append_terminal_output, fold_terminal_update, held_call, patched_call, show_terminal,
};
use crate::sink::TranscriptSink;

/// Past this many bytes a terminal stops growing; the agent keeps the whole output.
const MAX_HELD: usize = 1 << 20;

/// codex-acp's name for the tool that runs a command.
const COMMAND_TOOL: &str = "exec_command";

const KEYS: [&str; 3] = ["terminal_info", "terminal_output", "terminal_exit"];

/// A terminal key of `patch`'s `_meta`, with the terminal it names.
fn keyed<'a>(patch: &'a ToolCallPatch, key: &str) -> Option<(&'a str, &'a Value)> {
    let value = patch.meta.as_ref()?.get(key)?;
    Some((value.get("terminal_id")?.as_str()?, value))
}

/// Opens, grows and exits the terminals `patch`'s `_meta` speaks of. Run before the call is
/// folded, so a call never names a terminal the session does not hold.
pub(super) async fn fold_call_terminal<S: TranscriptSink>(
    sink: &S,
    turn: &mut TurnState,
    patch: &ToolCallPatch,
) {
    if let Some((id, info)) = keyed(patch, "terminal_info") {
        let mut opened = v2::TerminalUpdate::new(id);
        if let Some(cwd) = info["cwd"].as_str() {
            opened = opened.cwd(v2::AbsolutePath::new(cwd));
        }
        fold_terminal_update(sink, turn, opened).await;
    }
    if let Some((id, output)) = keyed(patch, "terminal_output")
        && let Some(data) = output["data"].as_str()
    {
        let room = MAX_HELD.saturating_sub(held_bytes(sink, id).await);
        if room > 0 {
            let chunk = v2::TerminalOutputChunk::new(id, encoded(data, room));
            append_terminal_output(sink, turn, chunk).await;
        }
    }
    if let Some((id, exit)) = keyed(patch, "terminal_exit") {
        let status = v2::TerminalExitStatus::new()
            .exit_code(exit["exit_code"].as_i64())
            .signal(exit["signal"].as_str().map(str::to_string));
        let mut exited = v2::TerminalUpdate::new(id).exit_status(status);
        if let Some(whole) = ended_with_text(patch)
            && let Some((_, call)) = held_call(sink, &patch.tool_call_id).await
            && runs_command(&call)
        {
            exited = exited.output(v2::TerminalOutput::new(encoded(whole, MAX_HELD)));
        }
        fold_terminal_update(sink, turn, exited).await;
    }
}

/// The text a call ends with beside its terminal's exit. From codex-acp it is the whole output,
/// sent when a chunk was missed.
fn ended_with_text(patch: &ToolCallPatch) -> Option<&str> {
    keyed(patch, "terminal_exit")?;
    match patch.content.as_deref()? {
        [v2::ToolCallContent::Content(only)] => match &only.content {
            v2::ContentBlock::Text(text) => Some(&text.text),
            _ => None,
        },
        _ => None,
    }
}

fn runs_command(call: &v2::ToolCallUpdate) -> bool {
    call.name.value().is_some_and(|name| name == COMMAND_TOOL)
}

fn encoded(output: &str, room: usize) -> String {
    let bytes = output.as_bytes();
    BASE64.encode(&bytes[..bytes.len().min(room)])
}

async fn held_bytes<S: TranscriptSink>(sink: &S, terminal_id: &str) -> usize {
    sink.find_held(|entry| match &entry.body {
        entry::EntryBody::TerminalUpdate(held) if held.terminal_id.to_string() == terminal_id => {
            let data = held
                .output
                .value()
                .map_or("", |output| output.data.as_str());
            Some(data.trim_end_matches('=').len() * 3 / 4)
        }
        _ => None,
    })
    .await
    .unwrap_or(0)
}

/// `held` with `patch` applied and the output `patch` reports among its content.
pub(super) fn patched_with_output(
    held: v2::ToolCallUpdate,
    patch: &ToolCallPatch,
) -> v2::ToolCallUpdate {
    let shown = held.content.clone();
    let mut call = patched_call(held, patch);
    let mut terminals = KEYS
        .iter()
        .filter_map(|key| keyed(patch, key))
        .map(|(id, _)| id)
        .peekable();
    if terminals.peek().is_some() {
        if ended_with_text(patch).is_some() && runs_command(&call) {
            call.content = shown;
        }
        return terminals.fold(call, show_terminal);
    }
    let bare = call.content.value().is_none_or(Vec::is_empty);
    match patch.raw_output.as_ref().and_then(Value::as_str) {
        Some(output) if bare && runs_command(&call) => match console_block(output) {
            Some(block) => call.content(vec![v2::ContentBlock::from(block).into()]),
            None => call,
        },
        _ => call,
    }
}

/// `output` as a Markdown `console` code block, or `None` while it is blank.
#[must_use]
pub fn console_block(output: &str) -> Option<String> {
    let output = output.trim_end();
    if output.is_empty() {
        return None;
    }
    let longest = output.split(|c| c != '`').map(str::len).max().unwrap_or(0);
    let fence = "`".repeat(longest.max(2) + 1);
    Some(format!("{fence}console\n{output}\n{fence}"))
}
