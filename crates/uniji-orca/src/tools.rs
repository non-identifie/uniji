//! What a tool call is drawn as, read from its name and input as Orca's own clients read it.
//! The Orca backend page § Tool calls

use std::path::Path;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use percent_encoding::percent_decode_str;
use serde::Deserialize;
use serde_json::Value;
use uniji_protocol::entry::v2;
use uniji_protocol::tool_call::ToolCallMeta;
use uniji_server::diff::{git_diff, text_diff};

use crate::media::path_link;

/// A call's entries: the terminal a shell call shows, then the call.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Call {
    pub(crate) id: String,
    pub(crate) terminal: Option<v2::TerminalUpdate>,
    pub(crate) update: v2::ToolCallUpdate,
    /// The call gave a diff, so a `diff` item repeating it adds nothing.
    pub(crate) own_diff: bool,
    pub(crate) failed: bool,
}

/// One state of the session's plan under `plan_id`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Plan {
    pub(crate) plan_id: String,
    pub(crate) entries: Vec<v2::PlanEntry>,
}

/// What Orca's `tool-call` body becomes.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Drawn {
    Call(Box<Call>),
    Plan(Plan),
    /// A plan call that has not settled.
    Nothing,
}

/// The names Orca reads as a shell command (`native-chat-tool-activity.ts`), and the two Codex
/// rollouts add.
const SHELL_NAMES: &[&str] = &[
    "bash",
    "shell",
    "powershell",
    "terminal",
    "execute",
    "run_command",
    "run_commands",
    "run_shell_command",
    "shell_command",
    "exec_command",
    "run_terminal_cmd",
    "run_terminal_command",
    "exec",
    "local_shell",
];

fn kind(name: &str) -> v2::ToolKind {
    let name = name.to_ascii_lowercase();
    if SHELL_NAMES.contains(&name.as_str()) {
        return v2::ToolKind::Execute;
    }
    match name.as_str() {
        "read" | "read_file" | "view_file" => v2::ToolKind::Read,
        "edit" | "multiedit" | "write" | "str_replace" | "notebookedit" | "apply_patch"
        | "diff" => v2::ToolKind::Edit,
        "grep" | "glob" | "ls" | "list" | "list_dir" | "search" | "grep_search"
        | "find_by_name" | "websearch" | "web_search" | "web search" | "search_web" => {
            v2::ToolKind::Search
        }
        "webfetch" | "read_url_content" => v2::ToolKind::Fetch,
        _ => v2::ToolKind::Other,
    }
}

pub(crate) fn draw(id: &str, body: &Value) -> Drawn {
    let name = body["name"].as_str().unwrap_or("tool");
    let input = parsed(&body["input"]);
    let state = body["state"].as_str();
    let failed = state == Some("failed");
    if plan_keys(name).is_some() && !failed {
        // A running plan call may not hold its list yet, and nothing takes a call entry back.
        if state != Some("completed") {
            return Drawn::Nothing;
        }
        if let Some(plan) = plan(name, &input) {
            return Drawn::Plan(plan);
        }
    }
    let call_id = body["callId"].as_str().unwrap_or(id);
    let kind = kind(name);
    let output = body["output"]["head"]
        .as_str()
        .filter(|head| !head.is_empty());
    let runs_command = kind == v2::ToolKind::Execute;
    let command = runs_command.then(|| command(&input)).flatten();
    let title = command
        .clone()
        .unwrap_or_else(|| title(&kind, name, &input));
    let mut content = Vec::new();
    let mut terminal = None;
    let mut own_diff = false;
    if runs_command {
        terminal = Some(shell(call_id, command, &input, body));
        content.push(v2::Terminal::new(call_id.to_string()).into());
    } else {
        let diffs = if state == Some("completed") {
            let output = output.unwrap_or_default();
            (kind == v2::ToolKind::Edit && !creates_file(&input, output))
                .then(|| resolved_diff(&body["editPatch"], &input))
                .flatten()
                .map_or_else(|| diffs(name, &input, output), |diff| vec![diff])
        } else {
            Vec::new()
        };
        own_diff = !diffs.is_empty();
        if own_diff {
            content.extend(diffs.into_iter().map(v2::ToolCallContent::from));
        } else if let Some(output) = output {
            content.push(v2::ToolCallContent::from(output.to_string()));
        }
    }
    content.extend(
        body["outputImagePaths"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(|path| v2::ToolCallContent::from(path_link(path, None))),
    );
    let status = match state {
        Some("completed") => v2::ToolCallStatus::Completed,
        Some("failed") => v2::ToolCallStatus::Failed,
        _ => v2::ToolCallStatus::InProgress,
    };
    let mut update = v2::ToolCallUpdate::new(call_id.to_string())
        .kind(kind)
        .title(title)
        .status(status)
        .raw_input(body["input"].clone());
    if runs_command
        && let Some(description) = field(&input, &["description", "command_description"])
    {
        let marks = ToolCallMeta {
            description: Some(description.to_string()),
            ..ToolCallMeta::default()
        };
        let mut meta = None;
        uniji_protocol::meta::put(&mut meta, uniji_protocol::meta::key::TOOL_CALL, &marks);
        update = update.meta(meta);
    }
    if !content.is_empty() {
        update = update.content(content);
    }
    Drawn::Call(Box::new(Call {
        id: call_id.to_string(),
        terminal,
        update,
        own_diff,
        failed,
    }))
}

/// Codex sends some arguments as JSON text. `normalizeToolInput`
fn parsed(input: &Value) -> Value {
    input
        .as_str()
        .filter(|text| text.trim_start().starts_with(['{', '[']))
        .and_then(|text| serde_json::from_str(text).ok())
        .unwrap_or_else(|| input.clone())
}

fn field<'a>(input: &'a Value, keys: &[&str]) -> Option<&'a str> {
    keys.iter()
        .find_map(|key| input[key].as_str())
        .filter(|value| !value.trim().is_empty())
}

fn command(input: &Value) -> Option<String> {
    ["command", "cmd"]
        .iter()
        .find_map(|key| match &input[key] {
            Value::String(command) => Some(command.clone()),
            Value::Array(parts) => parts
                .iter()
                .map(Value::as_str)
                .collect::<Option<Vec<_>>>()
                .map(|parts| parts.join(" ")),
            _ => None,
        })
        .filter(|command| !command.trim().is_empty())
}

fn title(kind: &v2::ToolKind, name: &str, input: &Value) -> String {
    let subject = match kind {
        v2::ToolKind::Other => None,
        _ => field(
            input,
            &["pattern", "query", "url", "file_path", "path", "command"],
        ),
    };
    subject.map_or_else(|| name.to_string(), |subject| format!("{name} {subject}"))
}

/// The call's output so far, and its exit once it settled.
fn shell(
    call_id: &str,
    command: Option<String>,
    input: &Value,
    body: &Value,
) -> v2::TerminalUpdate {
    let mut terminal = v2::TerminalUpdate::new(call_id.to_string());
    if let Some(command) = command {
        terminal = terminal.command(command);
    }
    if let Some(cwd) = field(input, &["cwd", "workdir"]).filter(|cwd| Path::new(cwd).is_absolute())
    {
        terminal = terminal.cwd(v2::AbsolutePath::new(cwd));
    }
    if let Some(head) = body["output"]["head"]
        .as_str()
        .filter(|head| !head.is_empty())
    {
        terminal = terminal.output(v2::TerminalOutput::new(STANDARD.encode(head)));
    }
    if body["state"] != "running" {
        let code = body["exitCode"].as_i64();
        terminal = terminal.exit_status(v2::TerminalExitStatus::new().exit_code(code));
    }
    terminal
}

/// `NativeChatEditPatch`
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct EditPatch {
    file_path: Option<String>,
    hunks: Vec<EditHunk>,
    cut: Option<Value>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct EditHunk {
    old_start: u64,
    new_start: u64,
    lines: Vec<String>,
}

impl EditHunk {
    /// Counts its rows, since Orca sends 0 for a count the agent left out. `claude-edit-patch.ts`
    fn unified(&self) -> String {
        let without = |sign: char| {
            self.lines
                .iter()
                .filter(|line| !line.starts_with([sign, '\\']))
                .count()
        };
        let header = format!(
            "@@ -{},{} +{},{} @@\n",
            self.old_start,
            without('+'),
            self.new_start,
            without('-')
        );
        self.lines
            .iter()
            .fold(header, |hunk, line| hunk + line + "\n")
    }
}

/// The edit as Orca resolved it against the file, unless the patch leaves some of it out.
fn resolved_diff(resolved: &Value, input: &Value) -> Option<v2::Diff> {
    let edit = EditPatch::deserialize(resolved).ok()?;
    if edit.cut.is_some() || edit.hunks.is_empty() {
        return None;
    }
    let path = edit
        .file_path
        .as_deref()
        .or_else(|| field(input, &["file_path", "path"]))?;
    let hunks: String = edit.hunks.iter().map(EditHunk::unified).collect();
    Some(git_diff(Path::new(path), false, &hunks))
}

/// The edits a completed Claude edit names in its input. `native-chat-edit-normalize.ts`
fn diffs(name: &str, input: &Value, output: &str) -> Vec<v2::Diff> {
    if !matches!(
        name.to_ascii_lowercase().as_str(),
        "edit" | "multiedit" | "write" | "str_replace"
    ) {
        return Vec::new();
    }
    let Some(path) = field(input, &["file_path", "path"]) else {
        return Vec::new();
    };
    let path = Path::new(path);
    let pair = |edit: &Value| {
        let old = field_or_empty(edit, &["old_string", "oldString"]);
        let new = field_or_empty(edit, &["new_string", "newString"]);
        (old.is_some() || new.is_some())
            .then(|| text_diff(path, Some(old.unwrap_or_default()), new.unwrap_or_default()))
    };
    if let Some(edits) = input["edits"].as_array() {
        return edits.iter().filter_map(pair).collect();
    }
    if let Some(diff) = pair(input) {
        return vec![diff];
    }
    let Some(content) = field_or_empty(input, &["content", "file_text"]) else {
        return Vec::new();
    };
    let created = creates_file(input, output);
    vec![text_diff(path, (!created).then_some(""), content)]
}

/// A write is an add only where Orca says so; an overwrite otherwise reads as a change.
fn creates_file(input: &Value, output: &str) -> bool {
    input["command"] == "create" || output.trim_start().starts_with("File created successfully")
}

fn field_or_empty<'a>(input: &'a Value, keys: &[&str]) -> Option<&'a str> {
    keys.iter().find_map(|key| input[key].as_str())
}

/// Where a plan tool's input holds its list, and each step's text. `native-chat-task-list.ts`
fn plan_keys(name: &str) -> Option<(&'static str, &'static str)> {
    match name.to_ascii_lowercase().as_str() {
        "todowrite" => Some(("todos", "content")),
        "update_plan" => Some(("plan", "step")),
        "update_steps" => Some(("steps", "title")),
        _ => None,
    }
}

pub(crate) fn plan(name: &str, input: &Value) -> Option<Plan> {
    let (list, label) = plan_keys(name)?;
    let listed = parsed(&input[list]);
    let listed = listed.as_array()?;
    let entries: Vec<v2::PlanEntry> = listed
        .iter()
        .filter_map(|item| {
            let content = item[label].as_str().map(str::trim)?;
            let status = match item["status"].as_str() {
                Some("in_progress" | "inProgress") => v2::PlanEntryStatus::InProgress,
                Some("completed" | "done") => v2::PlanEntryStatus::Completed,
                Some("skipped" | "failed" | "cancelled") => v2::PlanEntryStatus::Cancelled,
                _ => v2::PlanEntryStatus::Pending,
            };
            (!content.is_empty()).then(|| {
                v2::PlanEntry::new(content.to_string(), v2::PlanEntryPriority::Medium, status)
            })
        })
        .collect();
    if entries.is_empty() && !listed.is_empty() {
        return None;
    }
    let plan_id = field(input, &["planId"]).unwrap_or("plan").to_string();
    Some(Plan { plan_id, entries })
}

/// The call a `diff` item repeats, which its item id names as
/// `legacy:<agent>:<session>:item:p:…/diff:["<callId>","<path>"]`, each part percent-encoded.
/// `native-chat-companion-diff.ts`
pub(crate) fn companion_owner(item_id: &str) -> Option<String> {
    const PREFIX: &str = "diff%3A%5B%22";
    const CALL_ID_END: &str = "%22%2C%22";
    const QUOTE: usize = "%22".len();
    let mut parts = item_id.split(':');
    let ("legacy", record) = (parts.next()?, parts.nth(2)?) else {
        return None;
    };
    let record = percent_decode_str(record).decode_utf8().ok()?;
    let key = record.strip_prefix("item:p:")?.rsplit([':', '/']).next()?;
    let end = key
        .strip_prefix(PREFIX)?
        .find(CALL_ID_END)
        .map(|at| at + PREFIX.len())?;
    let quoted = percent_decode_str(&key[PREFIX.len() - QUOTE..end + QUOTE])
        .decode_utf8()
        .ok()?;
    serde_json::from_str(&quoted).ok()
}
