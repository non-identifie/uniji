//! The slice of Paseo's WebSocket protocol the translator reads and writes,
//! mirrored from `packages/protocol/src/messages.ts` at Paseo v0.9.2.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AgentSnapshot {
    pub id: String,
    pub provider: String,
    pub cwd: String,
    #[serde(default)]
    pub workspace_id: Option<String>,
    #[serde(default)]
    pub labels: std::collections::BTreeMap<String, String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub features: Vec<AgentFeature>,
    #[serde(default)]
    pub thinking_option_id: Option<String>,
    #[serde(default)]
    pub effective_thinking_option_id: Option<String>,
    pub created_at: String,
    pub updated_at: String,
    pub status: String,
    #[serde(default)]
    pub active_turn: Option<Value>,
    #[serde(default)]
    pub current_mode_id: Option<String>,
    #[serde(default)]
    pub available_modes: Vec<AgentMode>,
    #[serde(default)]
    pub pending_permissions: Vec<PermissionRequest>,
    #[serde(default)]
    pub last_error: Option<String>,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub archived_at: Option<String>,
    #[serde(default)]
    pub provider_unavailable: Option<bool>,
    #[serde(default)]
    pub runtime_info: Option<RuntimeInfo>,
    /// Untyped so a reading Paseo shapes oddly costs the reading, not the agent.
    #[serde(default)]
    pub last_usage: Option<Value>,
    #[serde(default)]
    pub last_user_message_at: Option<String>,
    #[serde(default)]
    pub persistence: Option<Persistence>,
    #[serde(default)]
    pub requires_attention: Option<bool>,
    #[serde(default)]
    pub attention_reason: Option<String>,
    #[serde(default)]
    pub attention_timestamp: Option<String>,
    #[serde(default)]
    pub capabilities: AgentCapabilities,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AgentCapabilities {
    #[serde(default)]
    pub supports_rewind_conversation: bool,
    #[serde(default)]
    pub supports_rewind_files: bool,
    #[serde(default)]
    pub supports_rewind_both: bool,
}

/// The provider's own handle on the conversation.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Persistence {
    pub session_id: String,
}

/// What the provider reports it runs, as against what Paseo recorded.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RuntimeInfo {
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub thinking_option_id: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct AgentMode {
    pub id: String,
    pub label: String,
    #[serde(default)]
    pub description: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum AgentFeature {
    Toggle {
        id: String,
        label: String,
        #[serde(default)]
        description: Option<String>,
        value: bool,
    },
    Select {
        id: String,
        label: String,
        #[serde(default)]
        value: Option<String>,
        options: Vec<SelectOption>,
    },
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AgentCommand {
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub argument_hint: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SelectOption {
    pub id: String,
    pub label: String,
    #[serde(default)]
    pub description: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ModelDefinition {
    pub id: String,
    pub label: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub is_selectable: Option<bool>,
    #[serde(default)]
    pub is_default: Option<bool>,
    #[serde(default)]
    pub thinking_options: Vec<SelectOption>,
    #[serde(default)]
    pub default_thinking_option_id: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ProviderEntry {
    pub provider: String,
    pub status: String,
    #[serde(default = "enabled_by_default")]
    pub enabled: bool,
    #[serde(default)]
    pub default_mode_id: Option<String>,
    #[serde(default)]
    pub models: Vec<ModelDefinition>,
    #[serde(default)]
    pub label: Option<String>,
}

fn enabled_by_default() -> bool {
    true
}

/// One of the daemon config's `agentProfiles` (`packages/protocol/src/agent-profile.ts`).
#[derive(Debug, Clone, Deserialize)]
pub(crate) struct AgentProfile {
    pub provider: String,
    #[serde(flatten)]
    pub launch: ProfileLaunch,
}

/// The profile's fields named as `AgentSessionConfig` names them, so a
/// `create_agent_request` carries them verbatim.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ProfileLaunch {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_option_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub feature_values: Option<Map<String, Value>>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct PermissionRequest {
    pub id: String,
    pub name: String,
    pub kind: String,
    #[serde(default)]
    pub input: Option<Value>,
    #[serde(default)]
    pub metadata: Option<Value>,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub detail: Option<Value>,
    #[serde(default)]
    pub actions: Vec<PermissionAction>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct PermissionAction {
    pub id: String,
    pub label: String,
    pub behavior: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum TimelineItem {
    UserMessage {
        text: String,
        #[serde(default, rename = "messageId")]
        message_id: Option<String>,
        #[serde(default, rename = "clientMessageId")]
        client_message_id: Option<String>,
    },
    AssistantMessage {
        text: String,
        #[serde(default, rename = "messageId")]
        message_id: Option<String>,
    },
    Reasoning {
        text: String,
    },
    ToolCall(Box<ToolCall>),
    Todo {
        items: Vec<TodoItem>,
    },
    Error {
        message: String,
    },
    #[serde(other)]
    Other,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ToolCall {
    pub call_id: String,
    pub name: String,
    #[serde(default)]
    pub detail: Value,
    pub status: String,
    #[serde(default)]
    pub error: Option<Value>,
    #[serde(default)]
    pub metadata: Option<ToolCallMetadata>,
    #[serde(default)]
    pub agent_message: Option<AgentMessage>,
}

/// Paseo `packages/protocol/src/agent-message.ts` `AgentMessageSchema`.
#[derive(Debug, Clone, Deserialize)]
pub(crate) struct AgentMessage {
    /// A string, so an event added upstream still decodes.
    pub event: String,
    pub sender: AgentSender,
    pub text: String,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct AgentSender {
    pub id: String,
    #[serde(default)]
    pub title: Option<String>,
}

impl AgentMessage {
    pub(crate) const PROMPT: &str = "message";

    pub(crate) fn sender_name(&self) -> &str {
        self.sender
            .title
            .as_deref()
            .filter(|title| !title.is_empty())
            .unwrap_or(&self.sender.id)
    }
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct ToolCallMetadata {
    pub approved: Option<bool>,
    #[serde(default)]
    pub source: Option<String>,
    #[serde(default, rename = "toolUseId")]
    pub tool_use_id: Option<String>,
    /// The ACP agent's own, on Paseo's ACP-backed providers.
    #[serde(default)]
    pub kind: Option<String>,
    #[serde(default)]
    pub title: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct TodoItem {
    pub text: String,
    #[serde(default)]
    pub completed: bool,
    #[serde(default)]
    pub status: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TimelineEntry {
    pub item: TimelineItem,
    #[serde(default)]
    pub turn_id: Option<String>,
    pub timestamp: String,
    pub seq_end: u64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TimelineCursor {
    pub epoch: String,
    pub seq: u64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TimelinePage {
    #[serde(default)]
    pub epoch: Option<String>,
    #[serde(default)]
    pub entries: Vec<TimelineEntry>,
    #[serde(default)]
    pub end_cursor: Option<TimelineCursor>,
    #[serde(default)]
    pub has_newer: bool,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum StreamEvent {
    TurnStarted,
    TurnCompleted,
    TurnFailed {
        error: String,
        #[serde(default)]
        code: Option<String>,
    },
    TurnCanceled,
    Timeline {
        item: TimelineItem,
        #[serde(default, rename = "turnId")]
        turn_id: Option<String>,
    },
    PermissionRequested {
        request: Box<PermissionRequest>,
    },
    PermissionResolved {
        #[serde(rename = "requestId")]
        request_id: String,
        resolution: Value,
    },
    #[serde(other)]
    Other,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AgentStream {
    pub agent_id: String,
    pub event: StreamEvent,
    pub timestamp: String,
    #[serde(default)]
    pub seq: Option<u64>,
    #[serde(default)]
    pub epoch: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum AgentUpdate {
    Upsert {
        agent: Box<AgentSnapshot>,
    },
    Remove {
        #[serde(rename = "agentId")]
        agent_id: String,
    },
}

/// A nested sub-agent names the root agent as its parent, and its own parent
/// in `parentSubagentId`, which the count does not need.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SubagentDescriptor {
    pub id: String,
    pub parent_agent_id: String,
    pub status: SubagentStatus,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SubagentStatus {
    Running,
    Completed,
    Failed,
    Canceled,
    #[serde(other)]
    Other,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum SubagentUpdate {
    Upsert {
        subagent: SubagentDescriptor,
    },
    #[serde(rename_all = "camelCase")]
    Remove {
        parent_agent_id: String,
        subagent_id: String,
    },
    #[serde(other)]
    Other,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Project {
    pub project_root_path: String,
}

/// A `file_explorer_response` listing. Paths are relative to the request's
/// `cwd`, and the root itself is `.`.
#[derive(Debug, Clone, Deserialize)]
pub(crate) struct ExplorerDirectory {
    pub path: String,
    #[serde(default)]
    pub entries: Vec<ExplorerEntry>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct ExplorerEntry {
    pub name: String,
    pub path: String,
    pub kind: String,
}

/// A `checkout_status_response` or `checkout_status_update` payload, as of
/// Paseo 0.11.2 (`packages/protocol/src/messages.ts:5203-5272`).
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CheckoutStatus {
    #[serde(default)]
    pub cwd: String,
    #[serde(default)]
    pub is_git: Option<bool>,
    #[serde(default)]
    pub is_paseo_owned_worktree: bool,
    #[serde(default)]
    pub repo_root: Option<String>,
    #[serde(default)]
    pub main_repo_root: Option<String>,
    #[serde(default)]
    pub current_branch: Option<String>,
    #[serde(default)]
    pub is_dirty: Option<bool>,
    #[serde(default)]
    pub base_ref: Option<String>,
    /// The ref a diff since the base is read against, e.g. `refs/remotes/origin/main`.
    #[serde(default)]
    pub comparison_base_ref: Option<String>,
    #[serde(default)]
    pub ahead_behind: Option<AheadBehind>,
    /// Full, e.g. `refs/remotes/origin/main`; the origin counts are against it.
    #[serde(default)]
    pub upstream_ref: Option<String>,
    #[serde(default)]
    pub ahead_of_origin: Option<u64>,
    #[serde(default)]
    pub behind_of_origin: Option<u64>,
    #[serde(default)]
    pub error: Option<CheckoutError>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct CheckoutError {
    pub code: String,
    pub message: String,
}

/// A `checkout.diff.get.response` payload, as of Paseo v0.23.2.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CheckoutDiff {
    pub files: Vec<DiffFile>,
    #[serde(default)]
    pub error: Option<CheckoutError>,
    #[serde(default)]
    pub diff_too_large: bool,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DiffFile {
    pub path: String,
    #[serde(default)]
    pub old_path: Option<String>,
    pub is_new: bool,
    pub is_deleted: bool,
    pub additions: u64,
    pub deletions: u64,
    #[serde(default)]
    pub hunks: Vec<DiffHunk>,
    #[serde(default)]
    pub status: DiffFileStatus,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum DiffFileStatus {
    #[default]
    Ok,
    Binary,
    /// `too_large`, and any reason a later Paseo gives for leaving the changes out.
    #[serde(other)]
    LeftOut,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct DiffHunk {
    pub lines: Vec<DiffLine>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct DiffLine {
    #[serde(rename = "type")]
    pub kind: DiffLineKind,
    pub content: String,
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum DiffLineKind {
    Header,
    Add,
    Remove,
    Context,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct AheadBehind {
    pub ahead: u64,
    pub behind: u64,
}

/// One account's report off `usage.list_reports.update`, as of Paseo
/// v0.11.0-beta.5.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct UsageReportEntry {
    pub id: String,
    #[serde(default)]
    pub account: UsageAccount,
    pub fetched_at: String,
    pub source_id: String,
    pub source_label: String,
    pub report: UsageReport,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct UsageAccount {
    #[serde(default)]
    pub label: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub(crate) enum UsageReport {
    #[serde(rename_all = "camelCase")]
    Available {
        #[serde(default)]
        plan_label: Option<String>,
        windows: Vec<UsageWindow>,
        #[serde(default)]
        balances: Vec<UsageBalance>,
    },
    Unavailable {
        problem: UsageProblem,
    },
    Error {
        error: String,
    },
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct UsageProblem {
    pub kind: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct UsageWindow {
    pub id: String,
    pub label: String,
    #[serde(default)]
    pub short_label: Option<String>,
    #[serde(default)]
    pub summary: Option<bool>,
    #[serde(default)]
    pub used_pct: Option<f64>,
    #[serde(default)]
    pub remaining_pct: Option<f64>,
    #[serde(default)]
    pub resets_at: Option<String>,
    #[serde(default)]
    pub runs_out_at: Option<String>,
    #[serde(default)]
    pub tone: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct UsageBalance {
    pub id: String,
    pub label: String,
    pub unit: String,
    #[serde(default)]
    pub used: Option<f64>,
    #[serde(default)]
    pub remaining: Option<f64>,
    #[serde(default)]
    pub limit: Option<f64>,
    #[serde(default)]
    pub resets_at: Option<String>,
    #[serde(default)]
    pub tone: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct Request {
    #[serde(rename = "type")]
    pub kind: &'static str,
    #[serde(flatten)]
    pub fields: Map<String, Value>,
}

impl Request {
    pub(crate) fn new(kind: &'static str, fields: Value) -> Self {
        let fields = match fields {
            Value::Object(map) => map,
            _ => Map::new(),
        };
        Self { kind, fields }
    }
}

/// why: without `selective_agent_timeline` Paseo streams every agent's
/// timeline (`packages/server/src/server/session.ts:1307`).
pub(crate) fn hello(hello: &Hello) -> Value {
    let mut message = serde_json::json!({
        "type": "hello",
        "clientId": hello.client_id,
        "clientType": hello.client_type,
        "protocolVersion": 1,
        "capabilities": {
            "selective_agent_timeline": true,
            "all_providers": true,
            "reasoning_merge_enum": true,
            "timeline_replacement_invalidation": true,
            "provider_subagents": true,
            "hello_rejection": true,
        },
    });
    if let Some(password) = &hello.password {
        message["auth"] = serde_json::json!({"kind": "password", "password": password});
    }
    message
}

/// Who the translator says it is to Paseo, and the password it offers.
pub(crate) struct Hello {
    pub client_id: String,
    pub client_type: &'static str,
    pub password: Option<String>,
}

const FILE_BEGIN: u8 = 0x10;
const FILE_CHUNK: u8 = 0x11;
const FILE_END: u8 = 0x12;
const FILE_CHUNK_SIZE: usize = 128 * 1024;

/// Paseo's file-transfer frames for one upload, in sending order
/// (`packages/protocol/src/binary-frames/file-transfer.ts`).
pub(crate) fn file_frames(
    request_id: &str,
    file_name: &str,
    mime: &str,
    bytes: &[u8],
    modified_at: &str,
) -> anyhow::Result<Vec<Vec<u8>>> {
    let id_length = u8::try_from(request_id.len())?;
    let header = |opcode: u8| {
        let mut frame = vec![opcode, id_length];
        frame.extend_from_slice(request_id.as_bytes());
        frame
    };
    let metadata = serde_json::to_vec(&serde_json::json!({
        "mime": mime,
        "size": bytes.len(),
        "encoding": "binary",
        "modifiedAt": modified_at,
        "fileName": file_name,
    }))?;
    let mut begin = header(FILE_BEGIN);
    begin.extend_from_slice(&u16::try_from(metadata.len())?.to_be_bytes());
    begin.extend_from_slice(&metadata);

    let mut frames = vec![begin];
    frames.extend(bytes.chunks(FILE_CHUNK_SIZE).map(|chunk| {
        let mut frame = header(FILE_CHUNK);
        frame.extend_from_slice(chunk);
        frame
    }));
    frames.push(header(FILE_END));
    Ok(frames)
}

/// One file-transfer frame Paseo sent, as [`file_frames`] lays them out.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum FileFrame {
    Begin { size: u64 },
    Chunk(Vec<u8>),
    End,
}

/// The request id a frame answers and what it carries; `None` for any binary
/// message that is not a well-formed file-transfer frame.
pub(crate) fn decode_file_frame(bytes: &[u8]) -> Option<(String, FileFrame)> {
    let (&opcode, rest) = bytes.split_first()?;
    let (&id_length, rest) = rest.split_first()?;
    if id_length == 0 || usize::from(id_length) > rest.len() {
        return None;
    }
    let (id, body) = rest.split_at(usize::from(id_length));
    let id = std::str::from_utf8(id).ok()?.to_string();
    let frame = match opcode {
        FILE_BEGIN => {
            let (length, metadata) = body.split_first_chunk::<2>()?;
            if usize::from(u16::from_be_bytes(*length)) != metadata.len() {
                return None;
            }
            let metadata: Value = serde_json::from_slice(metadata).ok()?;
            FileFrame::Begin {
                size: metadata.get("size")?.as_u64()?,
            }
        }
        FILE_CHUNK => FileFrame::Chunk(body.to_vec()),
        FILE_END if body.is_empty() => FileFrame::End,
        _ => return None,
    };
    Some((id, frame))
}

#[cfg(test)]
mod tests {
    use insta::assert_json_snapshot;

    use super::*;
    use crate::snapshot;

    fn header(opcode: u8, id: &str) -> Vec<u8> {
        let mut bytes = vec![opcode, u8::try_from(id.len()).expect("short id")];
        bytes.extend_from_slice(id.as_bytes());
        bytes
    }

    #[test]
    fn file_frames_match_paseos_layout() {
        let frames = file_frames(
            "uniji-7",
            "a.txt",
            "text/plain",
            b"hi!",
            "2026-10-03T00:00:00Z",
        )
        .expect("encodes");
        assert_eq!(frames.len(), 3);

        let begin = &frames[0];
        let head = header(0x10, "uniji-7");
        assert_eq!(begin[..head.len()], head[..]);
        let length = u16::from_be_bytes([begin[head.len()], begin[head.len() + 1]]);
        let metadata: Value =
            serde_json::from_slice(&begin[head.len() + 2..]).expect("metadata is JSON");
        assert_eq!(usize::from(length), begin.len() - head.len() - 2);
        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(metadata);

        let mut chunk = header(0x11, "uniji-7");
        chunk.extend_from_slice(b"hi!");
        assert_eq!(frames[1], chunk);
        assert_eq!(frames[2], header(0x12, "uniji-7"));
    }

    #[test]
    fn a_large_file_is_chunked_at_128_kib() {
        let bytes = vec![7u8; 300 * 1024];
        let frames = file_frames(
            "uniji-8",
            "big.bin",
            "application/octet-stream",
            &bytes,
            "t",
        )
        .expect("encodes");
        assert_eq!(frames.len(), 5);
        let header_length = header(0x11, "uniji-8").len();
        let sizes: Vec<usize> = frames[1..4]
            .iter()
            .map(|frame| frame.len() - header_length)
            .collect();
        assert_eq!(sizes, [128 * 1024, 128 * 1024, 44 * 1024]);
    }

    #[test]
    fn an_empty_file_is_a_begin_and_an_end() {
        let frames = file_frames("uniji-9", "empty", "text/plain", &[], "t").expect("encodes");
        assert_eq!(frames.len(), 2);
        assert_eq!(frames[1], header(0x12, "uniji-9"));
    }

    #[test]
    fn decoding_reads_back_what_file_frames_lays_out() {
        let frames = file_frames("uniji-3", "a.png", "image/png", b"png", "t").expect("encodes");
        let decoded: Vec<_> = frames
            .iter()
            .map(|frame| decode_file_frame(frame).expect("decodes"))
            .collect();
        assert_eq!(
            decoded,
            [
                ("uniji-3".into(), FileFrame::Begin { size: 3 }),
                ("uniji-3".into(), FileFrame::Chunk(b"png".to_vec())),
                ("uniji-3".into(), FileFrame::End),
            ]
        );
    }

    #[test]
    fn decoding_refuses_what_is_not_a_file_frame() {
        assert_eq!(decode_file_frame(&[0x01, 1, b'x']), None);
        assert_eq!(decode_file_frame(&[0x11, 9, b'x']), None);
        let mut end = header(0x12, "uniji-1");
        end.push(0);
        assert_eq!(decode_file_frame(&end), None);
    }
}
