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

/// Past this many bytes a terminal's output is cut; the agent keeps the whole output.
const MAX_HELD_OUTPUT: usize = 1 << 20;

/// Ends a cut output, so one held longer than [`MAX_HELD_OUTPUT`] is already marked.
const CUT_MARK: &str = "[output cut at 1 MiB]\n";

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
        append_capped_output(sink, turn, id, data.as_bytes()).await;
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
            exited = exited.output(v2::TerminalOutput::new(capped(
                whole.as_bytes(),
                MAX_HELD_OUTPUT,
                false,
            )));
        }
        fold_terminal_update(sink, turn, exited).await;
    }
}

/// Appends `output` to a terminal until it holds 1 MiB, then one line saying
/// the rest was left out. A terminal already cut takes nothing more.
pub async fn append_capped_output<S: TranscriptSink>(
    sink: &S,
    turn: &mut TurnState,
    terminal_id: &str,
    output: &[u8],
) {
    let (held, mid_line) = held_output(sink, terminal_id).await.unwrap_or_default();
    if held <= MAX_HELD_OUTPUT {
        let data = capped(output, MAX_HELD_OUTPUT - held, mid_line);
        let chunk = v2::TerminalOutputChunk::new(terminal_id, data);
        append_terminal_output(sink, turn, chunk).await;
    }
}

/// Whether a terminal is held, as it is not once a rewind drops it, and its output is not cut yet.
pub async fn output_can_grow<S: TranscriptSink>(sink: &S, terminal_id: &str) -> bool {
    held_output(sink, terminal_id)
        .await
        .is_some_and(|(held, _)| held <= MAX_HELD_OUTPUT)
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

/// `output` in base64, cut past `room` bytes and then ended with [`CUT_MARK`]. `mid_line` is
/// whether what it is appended to stops partway through a line, read when the cut keeps nothing.
fn capped(output: &[u8], room: usize, mid_line: bool) -> String {
    if output.len() <= room {
        return BASE64.encode(output);
    }
    let mut cut = output[..room].to_vec();
    if cut.last().map_or(mid_line, |&byte| byte != b'\n') {
        cut.push(b'\n');
    }
    cut.extend_from_slice(CUT_MARK.as_bytes());
    BASE64.encode(&cut)
}

/// The size of a held terminal's output, and whether it stops partway through a line.
async fn held_output<S: TranscriptSink>(sink: &S, terminal_id: &str) -> Option<(usize, bool)> {
    sink.find_held(|entry| match &entry.body {
        entry::EntryBody::TerminalUpdate(held) if held.terminal_id.to_string() == terminal_id => {
            let data = held
                .output
                .value()
                .map_or("", |output| output.data.as_str());
            let last_quad = &data.as_bytes()[data.len().saturating_sub(4)..];
            let mid_line = BASE64
                .decode(last_quad)
                .is_ok_and(|tail| tail.last().is_some_and(|&byte| byte != b'\n'));
            Some((data.trim_end_matches('=').len() * 3 / 4, mid_line))
        }
        _ => None,
    })
    .await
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
