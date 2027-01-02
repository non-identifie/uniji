//! Lifts ACP v1 session updates into [`FoldUpdate`].

use agent_client_protocol::v1::schema::{
    AvailableCommand, AvailableCommandInput, AvailableCommandsUpdate, ContentBlock, ContentChunk,
    SessionUpdate, ToolCall, ToolCallContent, ToolCallLocation, ToolCallUpdate,
};
use uniji_protocol::entry::{lift_v1, v2};

use super::input::{Chunk, FoldUpdate, ToolCallPatch};
use crate::diff::text_diff;
use crate::sink::SessionChange;

impl From<SessionUpdate> for FoldUpdate {
    fn from(update: SessionUpdate) -> Self {
        match update {
            SessionUpdate::UserMessageChunk(chunk) => Self::UserMessageChunk(lifted_chunk(&chunk)),
            SessionUpdate::AgentMessageChunk(chunk) => {
                Self::AgentMessageChunk(lifted_chunk(&chunk))
            }
            SessionUpdate::AgentThoughtChunk(chunk) => {
                Self::AgentThoughtChunk(lifted_chunk(&chunk))
            }
            SessionUpdate::ToolCall(call) => Self::ToolCall(ToolCallPatch::from(&call)),
            SessionUpdate::ToolCallUpdate(update) => {
                Self::ToolCallUpdate(ToolCallPatch::from(&update))
            }
            SessionUpdate::Plan(plan) => Self::Plan(
                plan.entries
                    .iter()
                    .filter_map(|entry| lift_v1(entry).ok())
                    .collect(),
            ),
            SessionUpdate::PlanUpdate(update) => Self::PlanUpdate(lift_v1(&update).ok()),
            SessionUpdate::PlanRemoved(removed) => Self::PlanRemoved {
                plan_id: removed.plan_id.to_string(),
            },
            SessionUpdate::CurrentModeUpdate(update) => {
                Self::SessionState(SessionChange::Mode(update.current_mode_id.to_string()))
            }
            SessionUpdate::ConfigOptionUpdate(update) => {
                Self::SessionState(SessionChange::ConfigOptions(update.config_options))
            }
            SessionUpdate::UsageUpdate(update) => Self::SessionState(SessionChange::Usage {
                used: update.used,
                size: update.size,
                cost: update
                    .cost
                    .map(|cost| uniji_protocol::session::SessionCost {
                        amount: cost.amount,
                        currency: cost.currency,
                    }),
            }),
            SessionUpdate::SessionInfoUpdate(info) => Self::SessionInfo {
                title: info.title.value().cloned(),
            },
            SessionUpdate::AvailableCommandsUpdate(update) => {
                Self::Commands(lifted_commands(&update))
            }
            SessionUpdate::Notice(notice) => Self::Notice(lift_v1(&notice).ok()),
            SessionUpdate::CompactionUpdate(update) => {
                Self::CompactionUpdate(lift_v1(&update).ok())
            }
            SessionUpdate::CompactionSummaryChunk(chunk) => Self::CompactionSummaryChunk {
                compaction_id: chunk.compaction_id.to_string(),
                block: lift_v1(&chunk.content).ok(),
            },
            SessionUpdate::CursorUpdate(_) => Self::Cursor,
            other => Self::Unmapped {
                variant: update_variant(&other),
            },
        }
    }
}

fn lifted_chunk(chunk: &ContentChunk) -> Chunk {
    Chunk {
        message_id: chunk.message_id.as_ref().map(ToString::to_string),
        block: lift_v1(&chunk.content).ok(),
    }
}

/// A v1 call announced whole names every member it has.
impl From<&ToolCall> for ToolCallPatch {
    fn from(call: &ToolCall) -> Self {
        Self {
            tool_call_id: call.tool_call_id.to_string(),
            title: Some(call.title.clone()),
            kind: lift_v1(&call.kind).ok(),
            status: lift_v1(&call.status).ok(),
            content: (!call.content.is_empty()).then(|| lifted_content(&call.content)),
            locations: (!call.locations.is_empty()).then(|| lifted_locations(&call.locations)),
            name: call.name.clone(),
            meta: call.meta.clone(),
            raw_output: call.raw_output.clone(),
            input_description: input_description(call.raw_input.as_ref()),
        }
    }
}

impl From<&ToolCallUpdate> for ToolCallPatch {
    fn from(update: &ToolCallUpdate) -> Self {
        let fields = &update.fields;
        Self {
            tool_call_id: update.tool_call_id.to_string(),
            title: fields.title.clone(),
            kind: fields.kind.and_then(|kind| lift_v1(&kind).ok()),
            status: fields.status.and_then(|status| lift_v1(&status).ok()),
            content: fields.content.as_deref().map(lifted_content),
            locations: fields.locations.as_deref().map(lifted_locations),
            name: fields.name.clone(),
            meta: update.meta.clone(),
            raw_output: fields.raw_output.clone(),
            input_description: input_description(fields.raw_input.as_ref()),
        }
    }
}

/// Claude Code takes `command_description` for `description` since 2.1.295, and
/// claude-agent-acp's `shellDescription` leaves the call's input as it was written.
fn input_description(raw_input: Option<&serde_json::Value>) -> Option<String> {
    let raw_input = raw_input?;
    let described = ["description", "command_description"]
        .iter()
        .find_map(|key| raw_input.get(key)?.as_str())?
        .trim();
    (!described.is_empty()).then(|| described.to_string())
}

fn lifted_commands(update: &AvailableCommandsUpdate) -> v2::AvailableCommandsUpdate {
    let commands = update.available_commands.iter().map(lift_command).collect();
    v2::AvailableCommandsUpdate::new(commands).meta(update.meta.clone())
}

/// v1 and v2 differ in shape here, so [`lift_v1`] cannot carry a command
/// across: v2 tags both the command and its input with a `type`.
fn lift_command(command: &AvailableCommand) -> v2::AvailableCommand {
    let input = command.input.as_ref().and_then(|input| match input {
        AvailableCommandInput::Unstructured(text) => Some(v2::AvailableCommandInput::Text(
            v2::TextCommandInput::new(&text.hint).meta(text.meta.clone()),
        )),
        _ => None,
    });
    v2::AvailableCommand::Command(
        v2::Command::new(&command.name, &command.description)
            .input(input)
            .meta(command.meta.clone()),
    )
}

fn kept_block(block: &ContentBlock) -> Option<v2::ContentBlock> {
    lift_v1(block).ok().and_then(super::kept)
}

/// A v1 call's text blocks are whole, and a client reads adjacent text items as one
/// streamed text, so adjacent ones lift into one item, a line apart.
fn lifted_content(content: &[ToolCallContent]) -> Vec<v2::ToolCallContent> {
    let mut lifted: Vec<v2::ToolCallContent> = Vec::new();
    for item in content.iter().filter_map(lifted_item) {
        if let (Some(held), Some(next)) = (lifted.last_mut().and_then(text_mut), text(&item)) {
            held.push('\n');
            held.push_str(next);
        } else {
            lifted.push(item);
        }
    }
    lifted
}

fn lifted_item(item: &ToolCallContent) -> Option<v2::ToolCallContent> {
    match item {
        ToolCallContent::Content(content) => {
            kept_block(&content.content).map(v2::ToolCallContent::from)
        }
        ToolCallContent::Diff(diff) => Some(v2::ToolCallContent::Diff(Box::new(text_diff(
            &diff.path,
            diff.old_text.as_deref(),
            &diff.new_text,
        )))),
        other => lift_v1(other).ok(),
    }
}

fn text(item: &v2::ToolCallContent) -> Option<&str> {
    match item {
        v2::ToolCallContent::Content(content) => match &content.content {
            v2::ContentBlock::Text(text) => Some(&text.text),
            _ => None,
        },
        _ => None,
    }
}

fn text_mut(item: &mut v2::ToolCallContent) -> Option<&mut String> {
    match item {
        v2::ToolCallContent::Content(content) => match &mut content.content {
            v2::ContentBlock::Text(text) => Some(&mut text.text),
            _ => None,
        },
        _ => None,
    }
}

fn lifted_locations(locations: &[ToolCallLocation]) -> Vec<v2::ToolCallLocation> {
    locations
        .iter()
        .filter_map(|location| lift_v1(location).ok())
        .collect()
}

/// The ACP variant's own name, read back off its serde tag.
///
/// Read from the tag rather than matched arm-by-arm because `SessionUpdate` is
/// `#[non_exhaustive]`: an exhaustive match would not compile against a newer
/// SDK, and a hand-kept name table would drift the moment one is added — which
/// is precisely the silent drift this warning exists to catch.
pub fn update_variant(update: &SessionUpdate) -> String {
    serde_json::to_value(update)
        .ok()
        .and_then(|value| {
            value
                .get("sessionUpdate")
                .and_then(serde_json::Value::as_str)
                .map(String::from)
        })
        .unwrap_or_else(|| "unknown".to_string())
}
