//! Reading a transcript written before it carried ACP v2 items.
//!
//! Every id minted here derives from the entry's own id, so a file lifts the
//! same way on every restore.

use std::fmt::Write as _;
use std::path::Path;

use serde_json::{Value, json};
use uniji_protocol::entry::EntryId;
use uniji_protocol::entry::{self, v2};

use crate::diff;
use crate::session_file::{LegacyEntry, LegacyRole};
use old::{
    DiffBody, DiffHunk, DiffOp, EntryBody, MessageRole, PermissionBody, PermissionOptionKind,
    PermissionOutcome, PlanBody, PlanStepPriority, PlanStepStatus, ToolCallBody, ToolCallKind,
    ToolCallStatus,
};
use uniji_server::agent_path::absolute;

/// The transcript's vocabulary before ACP v2 items, decode-only: a file written
/// then must still restore, and nothing writes these shapes any more.
pub(crate) mod old {
    use serde::{Deserialize, Deserializer};
    use uniji_protocol::entry::v2::ResourceLink;

    use crate::stored::StoredElicitation;

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
    #[cfg_attr(
        test,
        derive(schemars::JsonSchema),
        schemars(rename = "PreAcpPermissionOptionKind")
    )]
    #[serde(rename_all = "snake_case")]
    pub(crate) enum PermissionOptionKind {
        AllowOnce,
        AllowAlways,
        RejectOnce,
        RejectAlways,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
    #[cfg_attr(
        test,
        derive(schemars::JsonSchema),
        schemars(rename = "PreAcpPermissionOption")
    )]
    pub(crate) struct PermissionOption {
        pub(crate) id: String,
        pub(crate) label: String,
        pub(crate) kind: PermissionOptionKind,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
    #[cfg_attr(
        test,
        derive(schemars::JsonSchema),
        schemars(rename = "PreAcpPermissionOutcome")
    )]
    #[serde(rename_all = "snake_case")]
    pub(crate) enum PermissionOutcome {
        Selected(String),
        Cancelled {},
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
    #[cfg_attr(
        test,
        derive(schemars::JsonSchema),
        schemars(rename = "PreAcpMessageRole")
    )]
    #[serde(rename_all = "snake_case")]
    pub enum MessageRole {
        User,
        Agent,
    }

    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
    #[cfg_attr(
        test,
        derive(schemars::JsonSchema),
        schemars(rename = "PreAcpToolCallKind")
    )]
    #[serde(rename_all = "snake_case")]
    pub(crate) enum ToolCallKind {
        Read,
        Edit,
        Delete,
        Move,
        Search,
        Execute,
        Think,
        Fetch,
        SwitchMode,
        #[default]
        #[serde(other)]
        Other,
    }

    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
    #[cfg_attr(
        test,
        derive(schemars::JsonSchema),
        schemars(rename = "PreAcpToolCallStatus")
    )]
    #[serde(rename_all = "snake_case")]
    pub(crate) enum ToolCallStatus {
        #[default]
        Pending,
        InProgress,
        Completed,
        Failed,
        #[serde(other)]
        Unknown,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
    #[cfg_attr(
        test,
        derive(schemars::JsonSchema),
        schemars(rename = "PreAcpToolCallBody")
    )]
    pub struct ToolCallBody {
        pub(crate) tool_call_id: String,
        pub(crate) title: String,
        #[serde(default)]
        pub(crate) tool_kind: ToolCallKind,
        #[serde(default)]
        pub(crate) status: ToolCallStatus,
        #[serde(default)]
        pub(crate) output: Vec<String>,
        #[serde(default)]
        pub(crate) locations: Vec<String>,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
    #[cfg_attr(
        test,
        derive(schemars::JsonSchema),
        schemars(rename = "PreAcpPermissionBody")
    )]
    pub struct PermissionBody {
        pub(crate) permission_id: String,
        #[serde(default)]
        pub(crate) tool_call_id: Option<String>,
        #[serde(default)]
        pub(crate) title: Option<String>,
        #[serde(default)]
        pub(crate) tool_kind: Option<String>,
        #[serde(default)]
        pub(crate) content: Vec<String>,
        #[serde(default)]
        pub(crate) diffs: Vec<DiffBody>,
        #[serde(default)]
        pub(crate) locations: Vec<String>,
        #[serde(default)]
        pub(crate) options: Vec<PermissionOption>,
        #[serde(default)]
        pub(crate) outcome: Option<PermissionOutcome>,
        #[serde(default)]
        pub(crate) requested_at: u64,
        #[serde(default)]
        pub(crate) decided_at: Option<u64>,
    }

    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
    #[cfg_attr(
        test,
        derive(schemars::JsonSchema),
        schemars(rename = "PreAcpPlanStepPriority")
    )]
    #[serde(rename_all = "snake_case")]
    pub(crate) enum PlanStepPriority {
        High,
        #[default]
        Medium,
        Low,
        #[serde(other)]
        Other,
    }

    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
    #[cfg_attr(
        test,
        derive(schemars::JsonSchema),
        schemars(rename = "PreAcpPlanStepStatus")
    )]
    #[serde(rename_all = "snake_case")]
    pub(crate) enum PlanStepStatus {
        #[default]
        Pending,
        InProgress,
        Completed,
        #[serde(other)]
        Unknown,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
    #[cfg_attr(
        test,
        derive(schemars::JsonSchema),
        schemars(rename = "PreAcpPlanStep")
    )]
    pub(crate) struct PlanStep {
        pub(crate) content: String,
        #[serde(default)]
        pub(crate) priority: PlanStepPriority,
        #[serde(default)]
        pub(crate) status: PlanStepStatus,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
    #[cfg_attr(
        test,
        derive(schemars::JsonSchema),
        schemars(rename = "PreAcpPlanBody")
    )]
    pub struct PlanBody {
        #[serde(default)]
        pub(crate) steps: Vec<PlanStep>,
    }

    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
    #[cfg_attr(test, derive(schemars::JsonSchema), schemars(rename = "PreAcpDiffOp"))]
    #[serde(rename_all = "snake_case")]
    pub(crate) enum DiffOp {
        #[default]
        Context,
        Add,
        Remove,
        #[serde(other)]
        Other,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
    #[cfg_attr(
        test,
        derive(schemars::JsonSchema),
        schemars(rename = "PreAcpDiffLine")
    )]
    pub(crate) struct DiffLine {
        pub(crate) op: DiffOp,
        pub(crate) text: String,
        #[serde(default)]
        pub(crate) no_newline: bool,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
    #[cfg_attr(
        test,
        derive(schemars::JsonSchema),
        schemars(rename = "PreAcpDiffHunk")
    )]
    pub(crate) struct DiffHunk {
        #[serde(default)]
        pub(crate) old_start: u32,
        #[serde(default)]
        pub(crate) old_lines: u32,
        #[serde(default)]
        pub(crate) new_start: u32,
        #[serde(default)]
        pub(crate) new_lines: u32,
        #[serde(default)]
        pub(crate) lines: Vec<DiffLine>,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
    #[cfg_attr(
        test,
        derive(schemars::JsonSchema),
        schemars(rename = "PreAcpDiffBody")
    )]
    pub struct DiffBody {
        pub(crate) path: String,
        #[serde(default)]
        pub(crate) created: bool,
        #[serde(default)]
        pub(crate) hunks: Vec<DiffHunk>,
    }

    #[derive(Debug, Clone, PartialEq, Deserialize)]
    #[cfg_attr(
        test,
        derive(schemars::JsonSchema),
        schemars(rename = "PreAcpLinkBody")
    )]
    pub struct LinkBody {
        pub(crate) role: MessageRole,
        #[serde(flatten)]
        pub(crate) link: ResourceLink,
    }

    fn readable<'de, D: Deserializer<'de>>(deserializer: D) -> Result<StoredElicitation, D::Error> {
        let asked = StoredElicitation::deserialize(deserializer)?;
        asked.read().map_err(serde::de::Error::custom)?;
        Ok(asked)
    }

    #[derive(Debug, Clone, PartialEq, Deserialize)]
    #[cfg_attr(
        test,
        derive(schemars::JsonSchema),
        schemars(rename = "PreAcpEntryBody")
    )]
    #[serde(tag = "kind", rename_all = "snake_case")]
    pub enum EntryBody {
        Message {
            role: MessageRole,
            text: String,
        },
        Thought {
            text: String,
        },
        ToolCall(ToolCallBody),
        Permission(PermissionBody),
        #[serde(deserialize_with = "readable")]
        Elicitation(StoredElicitation),
        Plan(PlanBody),
        Diff(DiffBody),
        ResourceLink(LinkBody),
        TurnEnd {
            stop_reason: String,
        },
        #[serde(other)]
        Unknown,
    }

    #[derive(Debug, Clone, PartialEq, Deserialize)]
    #[cfg_attr(
        test,
        derive(schemars::JsonSchema),
        schemars(rename = "PreAcpTranscriptEntry")
    )]
    pub struct TranscriptEntry {
        #[serde(default)]
        pub(crate) id: u64,
        #[serde(default)]
        pub(crate) turn: u64,
        #[serde(default)]
        pub(crate) recorded_at: u64,
        #[serde(default)]
        pub(crate) updated_at: u64,
        pub(crate) body: EntryBody,
    }
}

/// A transcript line from before entries carried a body union, as the entry
/// minted at replay: `turn: 0` and no time, neither being recoverable.
#[must_use]
pub(crate) fn lift_legacy(legacy: &LegacyEntry) -> old::TranscriptEntry {
    old::TranscriptEntry {
        id: legacy.id,
        turn: 0,
        recorded_at: 0,
        updated_at: 0,
        body: match legacy.role {
            LegacyRole::User => EntryBody::Message {
                role: MessageRole::User,
                text: legacy.text.clone(),
            },
            LegacyRole::Agent => EntryBody::Message {
                role: MessageRole::Agent,
                text: legacy.text.clone(),
            },
            LegacyRole::Thought => EntryBody::Thought {
                text: legacy.text.clone(),
            },
        },
    }
}

pub(crate) fn lift_body(
    old: &EntryBody,
    entry_id: EntryId,
    cwd: Option<&Path>,
) -> entry::EntryBody {
    let message_id = format!("pre-acp-{entry_id}");
    match old {
        EntryBody::Message { role, text } => message(*role, message_id, text.as_str().into()),
        EntryBody::Thought { text } => entry::EntryBody::AgentThought(
            v2::AgentThought::new(message_id).content(vec![text.as_str().into()]),
        ),
        EntryBody::ToolCall(call) => entry::EntryBody::ToolCallUpdate(tool_call(call, cwd)),
        EntryBody::Diff(change) => {
            entry::EntryBody::ToolCallUpdate(diff_call(change, entry_id, cwd))
        }
        EntryBody::ResourceLink(link) => message(
            link.role,
            message_id,
            v2::ContentBlock::ResourceLink(resource_link(&link.link)),
        ),
        EntryBody::Plan(plan_body) => entry::EntryBody::PlanUpdate(plan(plan_body, message_id)),
        EntryBody::Permission(asked) => {
            entry::EntryBody::Permission(permission(asked, entry_id, cwd))
        }
        EntryBody::Elicitation(asked) => asked.read().map_or_else(
            |_| entry::EntryBody::Unknown(entry::UnknownBody::default()),
            entry::EntryBody::Elicitation,
        ),
        EntryBody::TurnEnd { stop_reason } => entry::EntryBody::TurnEnd(entry::TurnEndBody {
            stop_reason: stop_reason.clone(),
        }),
        EntryBody::Unknown => entry::EntryBody::Unknown(entry::UnknownBody::default()),
    }
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "restore hands over each decoded record and has no use for it after"
)]
pub(crate) fn lift_entry(old: old::TranscriptEntry, cwd: Option<&Path>) -> entry::TranscriptEntry {
    entry::TranscriptEntry {
        id: old.id,
        turn: old.turn,
        recorded_at: old.recorded_at,
        updated_at: old.updated_at,
        body: lift_body(&old.body, old.id, cwd),
    }
}

pub(crate) fn lift_config_option(old: &Value) -> Value {
    let mut option = old.clone();
    let Some(fields) = option.as_object_mut() else {
        return option;
    };
    for (from, to) in [("id", "configId"), ("current_value", "currentValue")] {
        if let Some(value) = fields.remove(from) {
            fields.insert(to.to_string(), value);
        }
    }
    if let Some(Value::Array(mut groups)) = fields.remove("groups") {
        for group in &mut groups {
            if let Some(group) = group.as_object_mut()
                && let Some(id) = group.remove("group_id")
            {
                group.insert("groupId".to_string(), id);
            }
        }
        fields.insert("options".to_string(), Value::Array(groups));
    }
    option
}

/// A text content block, in ACP's JSON shape.
pub fn text_chunk(text: &str) -> Value {
    json!({"type": "text", "text": text})
}

#[cfg(test)]
fn patch_from_hunks(path: &Path, created: bool, hunks: &[DiffHunk]) -> String {
    diff::git_patch(path, created, &unified_hunks(hunks))
}

fn message(role: MessageRole, message_id: String, block: v2::ContentBlock) -> entry::EntryBody {
    match role {
        MessageRole::User => {
            entry::EntryBody::UserMessage(v2::UserMessage::new(message_id).content(vec![block]))
        }
        MessageRole::Agent => {
            entry::EntryBody::AgentMessage(v2::AgentMessage::new(message_id).content(vec![block]))
        }
    }
}

fn tool_call(call: &ToolCallBody, cwd: Option<&Path>) -> v2::ToolCallUpdate {
    let update = v2::ToolCallUpdate::new(call.tool_call_id.as_str())
        .title(call.title.clone())
        .kind(tool_kind(call.tool_kind))
        .content(
            call.output
                .iter()
                .map(|text| v2::ToolCallContent::from(text.as_str()))
                .collect::<Vec<_>>(),
        )
        .locations(locations(&call.locations, cwd));
    match tool_status(call.status) {
        Some(status) => update.status(status),
        None => update,
    }
}

/// A diff whose path cannot be resolved keeps its call, without the diff or a location.
fn diff_call(change: &DiffBody, entry_id: EntryId, cwd: Option<&Path>) -> v2::ToolCallUpdate {
    let path = absolute(Path::new(&change.path), cwd);
    let shown = path
        .as_deref()
        .map_or_else(|| change.path.clone(), |path| path.display().to_string());
    let call = v2::ToolCallUpdate::new(format!("pre-acp-diff-{entry_id}"))
        .title(format!("Edit {shown}"))
        .kind(v2::ToolKind::Edit)
        .status(v2::ToolCallStatus::Completed);
    match (path, lifted_diff(change, cwd)) {
        (Some(path), Some(lifted)) => call
            .content(vec![v2::ToolCallContent::from(lifted)])
            .locations(vec![v2::ToolCallLocation::new(path)]),
        _ => call,
    }
}

fn lifted_diff(change: &DiffBody, cwd: Option<&Path>) -> Option<v2::Diff> {
    let path = absolute(Path::new(&change.path), cwd)?;
    Some(diff::git_diff(
        &path,
        change.created,
        &unified_hunks(&change.hunks),
    ))
}

fn unified_hunks(hunks: &[DiffHunk]) -> String {
    let mut text = String::new();
    for hunk in hunks {
        let _ = writeln!(
            text,
            "@@ -{} +{} @@",
            hunk_range(hunk.old_start, hunk.old_lines),
            hunk_range(hunk.new_start, hunk.new_lines)
        );
        for line in &hunk.lines {
            let marker = match line.op {
                DiffOp::Add => '+',
                DiffOp::Remove => '-',
                DiffOp::Context | DiffOp::Other => ' ',
            };
            let _ = writeln!(text, "{marker}{}", line.text);
            if line.no_newline {
                text.push_str("\\ No newline at end of file\n");
            }
        }
    }
    text
}

/// A one-line side omits its count, as `diff -u` writes it.
fn hunk_range(start: u32, lines: u32) -> String {
    if lines == 1 {
        start.to_string()
    } else {
        format!("{start},{lines}")
    }
}

fn resource_link(link: &uniji_protocol::prompt::ResourceLink) -> v2::ResourceLink {
    entry::lift_v1(link)
        .unwrap_or_else(|_| v2::ResourceLink::new(link.name.clone(), link.uri.clone()))
}

fn plan(plan: &PlanBody, plan_id: String) -> v2::PlanUpdate {
    let entries = plan
        .steps
        .iter()
        .map(|step| {
            let priority = match step.priority {
                PlanStepPriority::High => v2::PlanEntryPriority::High,
                PlanStepPriority::Low => v2::PlanEntryPriority::Low,
                PlanStepPriority::Medium | PlanStepPriority::Other => v2::PlanEntryPriority::Medium,
            };
            let status = match step.status {
                PlanStepStatus::InProgress => v2::PlanEntryStatus::InProgress,
                PlanStepStatus::Completed => v2::PlanEntryStatus::Completed,
                PlanStepStatus::Pending | PlanStepStatus::Unknown => v2::PlanEntryStatus::Pending,
            };
            v2::PlanEntry::new(step.content.clone(), priority, status)
        })
        .collect();
    v2::PlanUpdate::new(v2::PlanUpdateContent::Items(v2::PlanItems::new(
        plan_id, entries,
    )))
}

fn permission(
    asked: &PermissionBody,
    entry_id: EntryId,
    cwd: Option<&Path>,
) -> entry::PermissionBody {
    let tool_call_id = asked
        .tool_call_id
        .clone()
        .unwrap_or_else(|| format!("pre-acp-perm-{entry_id}"));
    let mut call = v2::ToolCallUpdate::new(tool_call_id);
    if let Some(title) = &asked.title {
        call = call.title(title.clone());
    }
    if let Some(kind) = &asked.tool_kind {
        call = call.kind(
            serde_json::from_value::<v2::ToolKind>(Value::from(kind.as_str()))
                .unwrap_or(v2::ToolKind::Other),
        );
    }
    let content: Vec<v2::ToolCallContent> = asked
        .content
        .iter()
        .map(|text| v2::ToolCallContent::from(text.as_str()))
        .chain(
            asked
                .diffs
                .iter()
                .filter_map(|change| lifted_diff(change, cwd))
                .map(v2::ToolCallContent::from),
        )
        .collect();
    call = call
        .content(content)
        .locations(locations(&asked.locations, cwd));
    entry::PermissionBody {
        permission_id: asked.permission_id.clone(),
        title: asked.title.clone().unwrap_or_default(),
        description: None,
        subject: Some(v2::RequestPermissionSubject::from(call)),
        options: asked
            .options
            .iter()
            .map(|option| {
                v2::PermissionOption::new(
                    option.id.as_str(),
                    option.label.clone(),
                    option_kind(option.kind),
                )
            })
            .collect(),
        outcome: asked.outcome.as_ref().map(|outcome| match outcome {
            PermissionOutcome::Selected(id) => v2::RequestPermissionOutcome::Selected(
                v2::SelectedPermissionOutcome::new(id.as_str()),
            ),
            PermissionOutcome::Cancelled {} => {
                v2::RequestPermissionOutcome::Cancelled(v2::CancelledPermissionOutcome::new())
            }
        }),
        requested_at: asked.requested_at,
        decided_at: asked.decided_at,
        meta: None,
    }
}

fn option_kind(kind: PermissionOptionKind) -> v2::PermissionOptionKind {
    match kind {
        PermissionOptionKind::AllowOnce => v2::PermissionOptionKind::AllowOnce,
        PermissionOptionKind::AllowAlways => v2::PermissionOptionKind::AllowAlways,
        PermissionOptionKind::RejectOnce => v2::PermissionOptionKind::RejectOnce,
        PermissionOptionKind::RejectAlways => v2::PermissionOptionKind::RejectAlways,
    }
}

fn tool_kind(kind: ToolCallKind) -> v2::ToolKind {
    match kind {
        ToolCallKind::Read => v2::ToolKind::Read,
        ToolCallKind::Edit => v2::ToolKind::Edit,
        ToolCallKind::Delete => v2::ToolKind::Delete,
        ToolCallKind::Move => v2::ToolKind::Move,
        ToolCallKind::Search => v2::ToolKind::Search,
        ToolCallKind::Execute => v2::ToolKind::Execute,
        ToolCallKind::Think => v2::ToolKind::Think,
        ToolCallKind::Fetch => v2::ToolKind::Fetch,
        ToolCallKind::SwitchMode => v2::ToolKind::SwitchMode,
        ToolCallKind::Other => v2::ToolKind::Other,
    }
}

fn tool_status(status: ToolCallStatus) -> Option<v2::ToolCallStatus> {
    match status {
        ToolCallStatus::Pending => Some(v2::ToolCallStatus::Pending),
        ToolCallStatus::InProgress => Some(v2::ToolCallStatus::InProgress),
        ToolCallStatus::Completed => Some(v2::ToolCallStatus::Completed),
        ToolCallStatus::Failed => Some(v2::ToolCallStatus::Failed),
        ToolCallStatus::Unknown => None,
    }
}

fn locations(paths: &[String], cwd: Option<&Path>) -> Vec<v2::ToolCallLocation> {
    paths
        .iter()
        .filter_map(|path| absolute(Path::new(path), cwd))
        .map(v2::ToolCallLocation::new)
        .collect()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    const FIXTURE: &str = include_str!("../tests/corpus/pre-acp.jsonl");

    fn old_body(body: Value) -> EntryBody {
        serde_json::from_value(body).expect("an old body decodes")
    }

    fn fixture_entries() -> Vec<old::TranscriptEntry> {
        FIXTURE
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).expect("a fixture line is JSON"))
            .filter(|record| record["kind"] == "entry")
            .map(|mut record| {
                if let Some(members) = record.as_object_mut() {
                    members.remove("kind");
                }
                serde_json::from_value(record).expect("an entry record decodes as an old entry")
            })
            .collect()
    }

    fn lifted_fixture() -> Vec<entry::TranscriptEntry> {
        fixture_entries()
            .into_iter()
            .map(|old| lift_entry(old, Some(Path::new("/repo"))))
            .collect()
    }

    fn wire(body: &entry::EntryBody) -> Value {
        serde_json::to_value(body).expect("a body serialises")
    }

    fn patch_text(body: &entry::EntryBody) -> String {
        wire(body)["content"][0]["patch"]["text"]
            .as_str()
            .unwrap_or_default()
            .to_string()
    }

    #[test]
    fn every_fixture_body_lifts_to_its_new_kind() {
        let kinds: Vec<&str> = lifted_fixture()
            .iter()
            .map(|entry| entry.body.session_update())
            .collect();
        assert_eq!(
            kinds,
            [
                "user_message",
                "agent_message",
                "agent_thought",
                "tool_call_update",
                "plan_update",
                "tool_call_update",
                "agent_message",
                "_sh.uniji/permission",
                "_sh.uniji/elicitation",
                "_sh.uniji/turn_end",
                "user_message",
                "_sh.uniji/unknown",
                "_sh.uniji/turn_end",
            ]
        );
    }

    #[test]
    fn a_lifted_entry_keeps_its_envelope() {
        let old = fixture_entries();
        let lifted = lifted_fixture();
        for (old, new) in old.iter().zip(&lifted) {
            assert_eq!(
                (new.id, new.turn, new.recorded_at, new.updated_at),
                (old.id, old.turn, old.recorded_at, old.updated_at)
            );
        }
    }

    #[test]
    fn a_lifted_message_and_plan_take_their_ids_from_the_entry() {
        let lifted = lifted_fixture();
        assert_eq!(
            wire(&lifted[0].body),
            json!({
                "sessionUpdate": "user_message", "messageId": "pre-acp-1",
                "content": [{"type": "text", "text": "Read the lib"}]
            })
        );
        assert_eq!(
            wire(&lifted[4].body),
            json!({
                "sessionUpdate": "plan_update",
                "plan": {"type": "items", "planId": "pre-acp-5", "entries": [
                    {"content": "Read the fold", "priority": "high", "status": "completed"},
                    {"content": "Widen the body", "priority": "medium", "status": "in_progress"}
                ]}
            })
        );
        assert_eq!(
            wire(&lifted[6].body),
            json!({
                "sessionUpdate": "agent_message", "messageId": "pre-acp-7",
                "content": [{
                    "type": "resource_link", "name": "a.png", "uri": "uniji://media/L3QvYS5wbmc",
                    "mimeType": "image/png", "size": 48213
                }]
            })
        );
    }

    #[test]
    fn a_lifted_tool_call_carries_its_output_as_content_items() {
        let lifted = lift_body(
            &old_body(json!({
                "kind": "tool_call", "tool_call_id": "call_1", "title": "Read src/lib.rs",
                "tool_kind": "other", "status": "hologram",
                "output": ["fn main() {}"], "locations": ["/repo/src/lib.rs"]
            })),
            4,
            None,
        );
        assert_eq!(
            wire(&lifted),
            json!({
                "sessionUpdate": "tool_call_update", "toolCallId": "call_1",
                "title": "Read src/lib.rs", "kind": "other",
                "content": [{"type": "content", "content": {"type": "text", "text": "fn main() {}"}}],
                "locations": [{"path": "/repo/src/lib.rs"}]
            })
        );
    }

    #[test]
    fn a_lifted_diff_is_a_call_whose_patch_names_the_absolute_path() {
        let lifted = lifted_fixture();
        let diff = &lifted[5].body;
        let held = wire(diff);
        assert_eq!(held["toolCallId"], "pre-acp-diff-6");
        assert_eq!(held["title"], "Edit /repo/src/lib.rs");
        assert_eq!(held["kind"], "edit");
        assert_eq!(held["status"], "completed");
        assert_eq!(held["locations"], json!([{"path": "/repo/src/lib.rs"}]));
        assert_eq!(held["content"][0]["type"], "diff");
        let patch = patch_text(diff);
        assert!(
            patch.starts_with(
                "diff --git /repo/src/lib.rs /repo/src/lib.rs\n--- /repo/src/lib.rs\n+++ /repo/src/lib.rs\n@@ -1 +1,2 @@"
            ),
            "{patch}"
        );
        assert!(
            patch.ends_with("+}\n\\ No newline at end of file\n"),
            "{patch}"
        );
    }

    #[test]
    fn a_created_file_lifts_as_an_add_from_dev_null() {
        let hunks: [DiffHunk; 1] = [serde_json::from_value(json!({
            "old_start": 0, "old_lines": 0, "new_start": 1, "new_lines": 1,
            "lines": [{"op": "add", "text": "a"}]
        }))
        .expect("an old hunk decodes")];
        assert_eq!(
            patch_from_hunks(Path::new("/p"), true, &hunks),
            "diff --git /p /p\nnew file mode 100644\n--- /dev/null\n+++ /p\n@@ -0,0 +1 @@\n+a\n"
        );
    }

    fn permission_line(outcome: Option<Value>, named: bool) -> Value {
        let mut line = json!({
            "kind": "permission",
            "permission_id": "perm-1",
            "content": ["ok?"],
            "diffs": [],
            "locations": ["src/main.rs"],
            "options": [
                {"id": "allow", "label": "Allow", "kind": "allow_once"},
                {"id": "reject", "label": "Reject", "kind": "reject_once"}
            ],
            "requested_at": 10,
            "decided_at": 11
        });
        if named {
            line["tool_call_id"] = json!("call_2");
            line["title"] = json!("Write src/main.rs");
            line["tool_kind"] = json!("edit");
        }
        if let Some(outcome) = outcome {
            line["outcome"] = outcome;
        }
        line
    }

    fn permission(outcome: Option<Value>) -> EntryBody {
        old_body(permission_line(outcome, true))
    }

    #[test]
    fn a_lifted_permission_carries_acp_option_and_outcome_names() {
        let selected = lift_body(
            &permission(Some(json!({"selected": "allow"}))),
            8,
            Some(Path::new("/repo")),
        );
        assert_eq!(
            wire(&selected),
            json!({
                "sessionUpdate": "_sh.uniji/permission", "permissionId": "perm-1",
                "title": "Write src/main.rs",
                "subject": {"type": "tool_call", "toolCall": {
                    "toolCallId": "call_2", "title": "Write src/main.rs", "kind": "edit",
                    "content": [{"type": "content", "content": {"type": "text", "text": "ok?"}}],
                    "locations": [{"path": "/repo/src/main.rs"}]
                }},
                "options": [
                    {"optionId": "allow", "name": "Allow", "kind": "allow_once"},
                    {"optionId": "reject", "name": "Reject", "kind": "reject_once"}
                ],
                "outcome": {"outcome": "selected", "optionId": "allow"},
                "requestedAt": 10, "decidedAt": 11
            })
        );
        let cancelled = lift_body(&permission(Some(json!({"cancelled": {}}))), 8, None);
        assert_eq!(wire(&cancelled)["outcome"], json!({"outcome": "cancelled"}));
    }

    #[test]
    fn a_permission_without_a_call_id_or_title_mints_them() {
        let lifted = wire(&lift_body(&old_body(permission_line(None, false)), 8, None));
        assert_eq!(lifted["title"], "");
        assert_eq!(
            lifted["subject"]["toolCall"]["toolCallId"],
            "pre-acp-perm-8"
        );
        assert!(lifted.get("outcome").is_none());
    }

    #[test]
    fn lifting_twice_gives_the_same_ids() {
        assert_eq!(lifted_fixture(), lifted_fixture());
        let ids: Vec<Option<String>> = lifted_fixture()
            .iter()
            .map(|entry| entry.body.acp_id().map(|(_, id)| id))
            .collect();
        assert_eq!(ids[0].as_deref(), Some("pre-acp-1"));
        assert_eq!(ids[5].as_deref(), Some("pre-acp-diff-6"));
    }

    #[test]
    fn a_relative_location_without_a_cwd_is_dropped() {
        let call = |cwd: Option<&Path>| {
            wire(&lift_body(
                &old_body(json!({
                    "kind": "tool_call", "tool_call_id": "c", "title": "Read",
                    "tool_kind": "read", "status": "completed",
                    "output": [], "locations": ["src/a.rs"]
                })),
                1,
                cwd,
            ))
        };
        assert_eq!(call(None)["locations"], json!([]));
        assert_eq!(
            call(Some(Path::new("/repo")))["locations"],
            json!([{"path": "/repo/src/a.rs"}])
        );
        assert_eq!(call(None)["content"], json!([]));
    }

    #[test]
    fn a_text_chunk_is_an_acp_text_block() {
        assert_eq!(text_chunk("hi"), json!({"type": "text", "text": "hi"}));
    }
}
