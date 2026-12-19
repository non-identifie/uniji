//! Hermes' turn vocabulary in ACP's: gateway events and resumed history become
//! the updates `uniji_server::fold` reads, plus the few entries a host records
//! itself.

use agent_client_protocol::v1::schema::{
    ContentChunk, Meta, Plan, PlanEntry, PlanEntryPriority, PlanEntryStatus, SessionId,
    SessionNotification, SessionUpdate, ToolCall, ToolCallContent, ToolCallStatus, ToolCallUpdate,
    ToolCallUpdateFields, ToolKind, UsageUpdate,
};
use serde_json::{Value, json};
use uniji_protocol::entry::EntryId;
use uniji_protocol::entry::{Delivery, EntryBody, mark_delivery, v2};
use uniji_protocol::envelope::{RpcError, error_code};
use uniji_protocol::tool_call::{AskedOption, AskedQuestion, ToolCallMeta, ToolCallRole};
use uniji_server::fold::{self, TurnState};
use uniji_server::sink::TranscriptSink;
use uniji_server::source::named_call_source;
use uniji_server::transcript::{END_TURN, Sink, end_turn, fail_turn};

use crate::gateway::GatewayEvent;

pub(crate) const CANCELLED: &str = "cancelled";
/// 128 + SIGINT: the shell's exit for a command interrupted mid-run.
const INTERRUPTED_EXIT: i64 = 130;

#[derive(Debug)]
pub(crate) enum Translated {
    Update(Box<SessionNotification>),
    /// Recorded by the host: the fold drops a user message echoed before the agent speaks.
    User {
        text: String,
        /// The stored row it was read from, which a rewind names.
        row: Option<u64>,
        /// The scheduled job whose output this is.
        delivery: Option<String>,
    },
    /// A turn's final text, shown only when no `message.delta` streamed it.
    Reply(String),
    /// A call interrupted mid-run, settled outside the fold: ACP 1.x has no
    /// cancelled status to carry it.
    Cancelled(String),
    TurnEnd {
        stop_reason: String,
    },
    Failed(String),
}

/// A turn's fold state, and whether its reply has streamed.
#[derive(Default)]
pub(crate) struct Turn {
    fold: TurnState,
    replied: bool,
}

impl Turn {
    pub(crate) fn fold_state(&mut self) -> &mut TurnState {
        &mut self.fold
    }
}

fn update(session_id: &str, update: SessionUpdate) -> Translated {
    Translated::Update(Box::new(SessionNotification::new(
        SessionId::new(session_id),
        update,
    )))
}

fn text(value: &Value, key: &str) -> Option<String> {
    value
        .get(key)
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
        .map(ToString::to_string)
}

/// Hermes spells an MCP server's tool `mcp__<server>__<tool>`, as Claude does, and
/// names its own tools bare, so the call's source is read here rather than from the
/// opaque ACP name (the protocol specification's *Tool calls* page, § *Where a call comes from*).
/// `clarify`, Hermes' question tool, also carries what it asked and was answered.
fn source(tool: &str, args: &Value, result: Option<&Value>) -> Meta {
    let call = ToolCallMeta {
        source: Some(named_call_source(tool)),
        role: (tool == CLARIFY).then(|| question_role(args, result)),
        ..ToolCallMeta::default()
    };
    let mut meta = None;
    uniji_protocol::meta::put(&mut meta, uniji_protocol::meta::key::TOOL_CALL, &call);
    meta.unwrap_or_default()
}

const CLARIFY: &str = "clarify";

/// The protocol specification's *Tool calls* page, § *What a call is*. Hermes answers each question
/// in `result.responses`, in the order asked.
fn question_role(args: &Value, result: Option<&Value>) -> ToolCallRole {
    let responses = result.and_then(|result| result["responses"].as_array());
    let questions = args["questions"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
        .filter_map(|(at, item)| asked(item, responses.and_then(|all| all.get(at))))
        .collect();
    ToolCallRole::Question {
        questions,
        declined: None,
    }
}

fn asked(item: &Value, response: Option<&Value>) -> Option<AskedQuestion> {
    Some(AskedQuestion {
        question: text(item, "question")?,
        header: None,
        options: item["choices"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(|label| AskedOption {
                label: label.to_string(),
                description: None,
            })
            .collect(),
        multi_select: (item["multi_select"] == Value::Bool(true)).then_some(true),
        answer: response.and_then(|response| answer(&response["user_response"])),
    })
}

fn answer(said: &Value) -> Option<String> {
    match said {
        Value::String(text) => Some(text.clone()).filter(|text| !text.trim().is_empty()),
        Value::Array(picks) => {
            let picks: Vec<&str> = picks.iter().filter_map(Value::as_str).collect();
            (!picks.is_empty()).then(|| picks.join(", "))
        }
        _ => None,
    }
}

/// Hermes' `context` summarizes a shell command (`for i in … + 3 commands`), and an
/// execute call's title is the command (the protocol specification's *Tool calls* page).
fn title(tool: &str, call: &Value) -> String {
    let command = (tool == "terminal")
        .then(|| text(&call["args"], "command"))
        .flatten();
    command
        .or_else(|| text(call, "context"))
        .unwrap_or_else(|| tool.to_string())
}

fn kind(tool: &str) -> ToolKind {
    match tool {
        "terminal" | "execute_code" => ToolKind::Execute,
        "read_file" => ToolKind::Read,
        "write_file" | "patch" => ToolKind::Edit,
        "search_files" | "web_search" => ToolKind::Search,
        "web_extract" => ToolKind::Fetch,
        _ => ToolKind::Other,
    }
}

pub(crate) fn event(event: &GatewayEvent, session_id: &str) -> Vec<Translated> {
    let payload = &event.payload;
    match event.kind.as_str() {
        "message.delta" => text(payload, "text")
            .map(|text| {
                update(
                    session_id,
                    SessionUpdate::AgentMessageChunk(ContentChunk::new(text.into())),
                )
            })
            .into_iter()
            .collect(),
        "reasoning.delta" => text(payload, "text")
            .map(|text| {
                update(
                    session_id,
                    SessionUpdate::AgentThoughtChunk(ContentChunk::new(text.into())),
                )
            })
            .into_iter()
            .collect(),
        "tool.start" => {
            let Some(id) = text(payload, "tool_id") else {
                return Vec::new();
            };
            let name = text(payload, "name").unwrap_or_default();
            let title = title(&name, payload);
            vec![update(
                session_id,
                SessionUpdate::ToolCall(
                    ToolCall::new(id, title)
                        .name(name.clone())
                        .kind(kind(&name))
                        .status(ToolCallStatus::InProgress)
                        .raw_input(payload.get("args").cloned())
                        .meta(source(&name, &payload["args"], None)),
                ),
            )]
        }
        "tool.complete" => {
            let Some(id) = text(payload, "tool_id") else {
                return Vec::new();
            };
            let result = payload.get("result").cloned().unwrap_or(Value::Null);
            let interrupted = result["exit_code"].as_i64() == Some(INTERRUPTED_EXIT);
            let mut fields = completed(&result);
            if interrupted {
                fields.status = None;
            }
            let name = text(payload, "name").unwrap_or_default();
            let mut call = ToolCallUpdate::new(id.clone(), fields);
            if name == CLARIFY {
                call = call.meta(source(&name, &payload["args"], Some(&result)));
            }
            let mut out = vec![update(session_id, SessionUpdate::ToolCallUpdate(call))];
            if interrupted {
                out.push(Translated::Cancelled(id));
            }
            out
        }
        "session.usage" => {
            let usage = &payload["usage"];
            match (
                usage["context_used"].as_u64(),
                usage["context_max"].as_u64(),
            ) {
                (Some(used), Some(size)) => {
                    vec![update(
                        session_id,
                        SessionUpdate::UsageUpdate(UsageUpdate::new(used, size)),
                    )]
                }
                _ => Vec::new(),
            }
        }
        "todo.updated" => plan(payload)
            .map(|plan| update(session_id, SessionUpdate::Plan(plan)))
            .into_iter()
            .collect(),
        "message.complete" => match payload["status"].as_str() {
            Some("interrupted") => vec![Translated::TurnEnd {
                stop_reason: CANCELLED.into(),
            }],
            Some("error") => vec![Translated::Failed(
                text(payload, "error")
                    .unwrap_or_else(|| "Hermes ended the turn on an error".into()),
            )],
            _ => text(payload, "text")
                .map(Translated::Reply)
                .into_iter()
                .chain([Translated::TurnEnd {
                    stop_reason: END_TURN.into(),
                }])
                .collect(),
        },
        _ => Vec::new(),
    }
}

/// A todo snapshot as ACP's plan. ACP 1.x has no cancelled step, so a
/// cancelled todo leaves the plan.
fn plan(payload: &Value) -> Option<Plan> {
    let entries = payload["todos"]
        .as_array()?
        .iter()
        .filter_map(|todo| {
            let status = match todo["status"].as_str() {
                Some("in_progress") => PlanEntryStatus::InProgress,
                Some("completed") => PlanEntryStatus::Completed,
                Some("cancelled") => return None,
                _ => PlanEntryStatus::Pending,
            };
            let content = text(todo, "content").or_else(|| text(todo, "id"))?;
            Some(PlanEntry::new(content, PlanEntryPriority::Medium, status))
        })
        .collect();
    Some(Plan::new(entries))
}

/// A call fails when its result names an error or a nonzero exit, and its
/// content is the output with the error and the exit beside it.
fn completed(result: &Value) -> ToolCallUpdateFields {
    let error = result.get("error").filter(|error| !error.is_null());
    let exit = result["exit_code"].as_i64().filter(|code| *code != 0);
    let status = if error.is_some() || exit.is_some() {
        ToolCallStatus::Failed
    } else {
        ToolCallStatus::Completed
    };
    let output = match result {
        Value::String(output) => Some(output.clone()).filter(|output| !output.is_empty()),
        _ => text(result, "output"),
    };
    let error = error.map(|error| {
        error
            .as_str()
            .map_or_else(|| error.to_string(), ToString::to_string)
    });
    let content: Vec<ToolCallContent> = output
        .into_iter()
        .chain(error)
        .chain(exit.map(|code| format!("exit {code}")))
        .map(ToolCallContent::from)
        .collect();
    ToolCallUpdateFields::new()
        .status(status)
        .content((!content.is_empty()).then_some(content))
        .raw_output(Some(result.clone()))
}

/// When a stored row was written, in milliseconds; Hermes stamps rows in
/// epoch seconds.
fn written(row: &Value) -> Option<u64> {
    let seconds = row["timestamp"]
        .as_f64()
        .filter(|seconds| *seconds >= 0.0)?;
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "a non-negative epoch in milliseconds fits u64"
    )]
    Some((seconds * 1000.0) as u64)
}

/// A delivery's job name and output, without the preamble Hermes writes for the agent:
pub(crate) fn delivery_of(row: &Value) -> Option<(String, String)> {
    if row["display_kind"] != "internal_notification" {
        return None;
    }
    delivery_text(row["text"].as_str()?)
}

/// `[Cronjob "<name>" output — …]`, a blank line, then the output.
pub(crate) fn delivery_text(text: &str) -> Option<(String, String)> {
    let (first, rest) = text.split_once('\n').unwrap_or((text, ""));
    let named = first.strip_prefix("[Cronjob \"")?;
    let (name, _) = named.rsplit_once("\" output")?;
    Some((name.to_string(), rest.trim_start_matches('\n').to_string()))
}

/// Whether the transcript renders a stored row, which the session list's headline follows:
pub(crate) fn shown(row: &Value) -> bool {
    let role = row["role"].as_str();
    let opens_system = role == Some("user")
        && row["text"]
            .as_str()
            .or_else(|| row["content"].as_str())
            .is_some_and(|text| text.trim_start().starts_with("[System:"));
    matches!(role, Some("user" | "assistant" | "tool"))
        && row["display_kind"] != "hidden"
        && row["display_kind"] != "model_switch"
        && !opens_system
}

/// Whether a todo state holds a plan, which [`history`] adds to the last turn.
pub(crate) fn plans(todo_state: &Value) -> bool {
    plan(todo_state).is_some_and(|plan| !plan.entries.is_empty())
}

pub(crate) fn opens_turn(row: &Value) -> bool {
    row["role"] == "user" && shown(row) && text(row, "text").is_some() && !steers(row)
}

/// Hermes' `agent/prompt_builder.py` `STEER_MARKER_OPEN` and `STEER_MARKER_CLOSE`.
pub(crate) const STEER_OPEN: &str = "[OUT-OF-BAND USER MESSAGE — a direct message from the user, delivered once at this position; not tool output and not a new delivery when replayed from conversation history]";
pub(crate) const STEER_CLOSE: &str = "[/OUT-OF-BAND USER MESSAGE]";

/// A steer copied into a branch loses its `display_kind` and keeps only its marker, which
/// Hermes matches it by too (`agent/turn_context.py`) and fork
fn steers(row: &Value) -> bool {
    row["display_kind"] == "steer"
        || row["text"]
            .as_str()
            .is_some_and(|text| unmarked_steer(text).is_some())
}

fn unmarked_steer(text: &str) -> Option<&str> {
    let inner = text.trim().strip_prefix(STEER_OPEN)?;
    Some(inner.strip_suffix(STEER_CLOSE).unwrap_or(inner).trim())
}

/// What a stored row reads as in the transcript, which the session list's headline reads too:
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Reading {
    /// A delivery reads as its output, named by its job.
    User {
        text: String,
        delivery: Option<String>,
    },
    Assistant {
        thought: Option<String>,
        reply: Option<String>,
    },
    Tool,
}

/// `None` for a row the transcript does not render. Takes a resume's row shape: see [`resumed`].
pub(crate) fn reading(row: &Value) -> Option<Reading> {
    if !shown(row) {
        return None;
    }
    match row["role"].as_str()? {
        "user" => {
            let body = text(row, "text")?;
            let (text, delivery) = match delivery_of(row) {
                Some((name, output)) => (output, Some(name)),
                None => match unmarked_steer(&body) {
                    Some(steer) => (steer.to_string(), None),
                    None => (body, None),
                },
            };
            Some(Reading::User { text, delivery })
        }
        "assistant" => Some(Reading::Assistant {
            thought: text(row, "reasoning"),
            reply: text(row, "text"),
        }),
        "tool" => Some(Reading::Tool),
        _ => None,
    }
}

/// A resume's rows as Hermes renders them. The gateway's socket sends its stored rows as
/// `messages` and the rendered ones as `display_messages`; the dashboard's own socket sends
/// only the rendered ones, as `messages` relayed socket
pub(crate) fn resumed_rows(resumed: &Value) -> Vec<Value> {
    resumed["display_messages"]
        .as_array()
        .or_else(|| resumed["messages"].as_array())
        .cloned()
        .unwrap_or_default()
}

/// The dashboard's `GET /api/sessions/{id}/messages` row as a `session.resume` row: its
/// `display_content`, else its `content`, and its `id` are a resume's `text` and `row_id`.
/// (Read: `hermes_cli/web_routers/sessions.py`, which projects a steer and a compaction there.)
pub(crate) fn resumed(row: &Value) -> Value {
    let mut row = row.clone();
    for (dashboard, resume) in [
        ("display_content", "text"),
        ("content", "text"),
        ("id", "row_id"),
    ] {
        if row.get(resume).is_none_or(Value::is_null)
            && let Some(value) = row.get(dashboard).cloned()
        {
            row[resume] = value;
        }
    }
    row
}

/// What `profiles.list`'s `preview` reads as when no row can be read. A wrapper holding no
/// message text reads as nothing, except a delivery's preamble, which reads as its job.
/// Hermes collapses its whitespace and cuts it at 80 characters, adding `...`
/// (Read: `tui_gateway/methods_profiles.py` `_latest_message_preview`), so the cut can fall
/// inside a long job name or the steer marker.
pub(crate) fn preview(preview: &str) -> Option<String> {
    let uncut = preview.strip_suffix(CUT).unwrap_or(preview);
    if let Some((name, _)) = delivery_text(uncut) {
        return Some(name);
    }
    if let Some(cut) = uncut.strip_prefix(PREAMBLE) {
        return (!cut.contains('\n')).then(|| without_partial_close(cut).to_string());
    }
    let opening = uncut.trim();
    if opening.is_empty() || STEER_OPEN.starts_with(opening) {
        return None;
    }
    match reading(&json!({"role": "user", "text": preview}))? {
        Reading::User { text, .. } => Some(text).filter(|text| !text.trim().is_empty()),
        _ => None,
    }
}

const CUT: &str = "...";
const PREAMBLE: &str = "[Cronjob \"";
const CLOSE: &str = "\" output";

fn without_partial_close(cut: &str) -> &str {
    match cut.rfind('"') {
        Some(at) if CLOSE.starts_with(&cut[at..]) => &cut[..at],
        _ => cut,
    }
}

/// Whether the first row [`history`] reads of `rows` starts a turn, so that
/// after a closed turn they fold as they would at the end of a whole read.
pub(crate) fn starts_a_turn(rows: &[Value]) -> bool {
    rows.iter()
        .find(|row| shown(row) && (row["role"] != "user" || text(row, "text").is_some()))
        .is_none_or(opens_turn)
}

/// The rows `session.resume` returned from `from` on, as a transcript, each
/// item with when its row was written. A user row marked `display_kind:
/// "steer"` continues the turn it was sent into. The last turn stays open when
/// `running`, and `todo_state`, the session's plan, joins it.
pub(crate) fn history(
    messages: &[Value],
    from: usize,
    todo_state: &Value,
    session_id: &str,
    running: bool,
) -> Vec<(Option<u64>, Translated)> {
    let mut out = Vec::new();
    let mut open = false;
    let mut last = messages[..from.min(messages.len())]
        .iter()
        .rev()
        .find_map(written);
    for (at, row) in messages.iter().enumerate().skip(from) {
        let stamp = written(row).or(last);
        match row["role"].as_str().filter(|_| shown(row)) {
            Some("user") => {
                let Some(Reading::User { text, delivery }) = reading(row) else {
                    continue;
                };
                if open && !steers(row) {
                    let stop_reason = END_TURN.into();
                    out.push((last, Translated::TurnEnd { stop_reason }));
                }
                open = true;
                let row = row["row_id"].as_u64();
                out.push((
                    stamp,
                    Translated::User {
                        text,
                        row,
                        delivery,
                    },
                ));
            }
            Some("assistant") => {
                let Some(Reading::Assistant { thought, reply }) = reading(row) else {
                    continue;
                };
                if let Some(thought) = thought {
                    let chunk = ContentChunk::new(thought.into());
                    let item = update(session_id, SessionUpdate::AgentThoughtChunk(chunk));
                    out.push((stamp, item));
                }
                if let Some(body) = reply {
                    let chunk = ContentChunk::new(body.into());
                    let item = update(session_id, SessionUpdate::AgentMessageChunk(chunk));
                    out.push((stamp, item));
                }
            }
            Some("tool") => {
                let name = text(row, "name").unwrap_or_default();
                let id = text(row, "tool_call_id").unwrap_or_else(|| format!("row-{at}"));
                let title = title(&name, row);
                let call = ToolCall::new(id, title)
                    .name(name.clone())
                    .kind(kind(&name))
                    .status(ToolCallStatus::Completed)
                    .raw_input(row.get("args").cloned())
                    .meta(source(&name, &row["args"], None));
                out.push((stamp, update(session_id, SessionUpdate::ToolCall(call))));
            }
            _ => {}
        }
        last = stamp;
    }
    if let Some(plan) = plan(todo_state).filter(|plan| !plan.entries.is_empty()) {
        out.push((last, update(session_id, SessionUpdate::Plan(plan))));
    }
    if open && !running {
        let stop_reason = END_TURN.into();
        out.push((last, Translated::TurnEnd { stop_reason }));
    }
    out
}

fn user_message(id: EntryId, text: String, images: Vec<v2::ContentBlock>) -> v2::UserMessage {
    let text = (!text.is_empty() || images.is_empty())
        .then(|| v2::ContentBlock::Text(v2::TextContent::new(text)));
    v2::UserMessage::new(fold::minted_message_id(id))
        .content(text.into_iter().chain(images).collect::<Vec<_>>())
}

/// Records a user message inside the turn, which the fold's next run then
/// does not continue past.
pub(crate) async fn user<X: Send>(
    sink: &Sink<'_, X>,
    turn: &mut Turn,
    text: String,
    images: Vec<v2::ContentBlock>,
) -> EntryId {
    let entry = sink
        .record(move |id| EntryBody::UserMessage(user_message(id, text, images)))
        .await;
    turn.fold.interpose(entry);
    entry
}

/// Records one translated item, answering the entry a user message became.
/// A turn's fold state ends with the turn.
pub(crate) async fn apply<X: Send>(
    sink: &Sink<'_, X>,
    turn: &mut Turn,
    item: Translated,
    live: bool,
) -> Option<EntryId> {
    match item {
        Translated::Update(notification) => {
            if matches!(notification.update, SessionUpdate::AgentMessageChunk(_)) {
                turn.replied = true;
            }
            fold::handle_update(sink, notification.update.into(), &mut turn.fold).await;
        }
        Translated::Reply(text) => {
            if !turn.replied {
                let chunk = SessionUpdate::AgentMessageChunk(ContentChunk::new(text.into()));
                let notification = SessionNotification::new(SessionId::new(sink.session_id), chunk);
                fold::handle_update(sink, notification.update.into(), &mut turn.fold).await;
                turn.replied = true;
            }
        }
        Translated::User {
            text,
            delivery: Some(name),
            ..
        } => {
            let entry = sink
                .record(move |id| {
                    EntryBody::UserMessage(mark_delivery(
                        user_message(id, text, Vec::new()),
                        &Delivery { name },
                    ))
                })
                .await;
            turn.fold.interpose(entry);
            return Some(entry);
        }
        Translated::User { text, .. } => return Some(user(sink, turn, text, Vec::new()).await),
        Translated::Cancelled(tool_call_id) => {
            let held = sink
                .find_held(|entry| match &entry.body {
                    EntryBody::ToolCallUpdate(call)
                        if call.tool_call_id.to_string() == tool_call_id =>
                    {
                        Some((entry.id, call.clone()))
                    }
                    _ => None,
                })
                .await;
            if let Some((entry, call)) = held {
                let settled = call.status(v2::ToolCallStatus::Cancelled);
                sink.update(entry, EntryBody::ToolCallUpdate(settled)).await;
            }
        }
        Translated::TurnEnd { stop_reason } => {
            end_turn(sink, stop_reason, live).await;
            *turn = Turn::default();
        }
        Translated::Failed(message) => {
            fail_turn(
                sink,
                RpcError::new(error_code::INTERNAL_ERROR, message),
                live,
            )
            .await;
            *turn = Turn::default();
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use insta::assert_json_snapshot;
    use serde_json::{Value, json};
    use tokio::sync::{Mutex, broadcast};
    use uniji_protocol::entry::{EntryBody, TranscriptEntry, v2};
    use uniji_server::transcript::{Origin, Sink, Transcript};

    use super::*;
    use crate::gateway::GatewayEvent;
    use crate::snapshot;

    const TAPE: &str = include_str!("../tests/fixtures/recorded.tape.jsonl");

    fn connections() -> Vec<Vec<Value>> {
        let mut connections: Vec<Vec<Value>> = Vec::new();
        for line in TAPE.lines().skip(1) {
            let line: Value = serde_json::from_str(line).expect("tape line");
            if line["dir"] != "in" {
                continue;
            }
            let frame = line["frame"].clone();
            if frame["params"]["type"] == "gateway.ready" {
                connections.push(Vec::new());
            }
            connections.last_mut().expect("ready first").push(frame);
        }
        connections
    }

    fn events(frames: &[Value]) -> Vec<GatewayEvent> {
        frames
            .iter()
            .filter(|frame| frame["method"] == "event")
            .map(|frame| {
                let params = &frame["params"];
                GatewayEvent {
                    kind: params["type"].as_str().expect("type").into(),
                    session_id: params["session_id"].as_str().unwrap_or_default().into(),
                    payload: params.get("payload").cloned().unwrap_or_else(|| json!({})),
                    seq: params["seq"].as_u64(),
                    admission: None,
                    generation: None,
                }
            })
            .collect()
    }

    fn resumed(frames: &[Value]) -> Vec<Value> {
        frames
            .iter()
            .find_map(|frame| frame["result"]["messages"].as_array())
            .expect("a resume result")
            .clone()
    }

    async fn folded(items: Vec<Translated>) -> Vec<TranscriptEntry> {
        folded_history(items.into_iter().map(|item| (None, item)).collect()).await
    }

    async fn folded_history(items: Vec<(Option<u64>, Translated)>) -> Vec<TranscriptEntry> {
        let transcript = Mutex::new(Transcript::<()>::default());
        let (events, _) = broadcast::channel(4096);
        let mut turn = Turn::default();
        for (recorded_at, item) in items {
            let sink = Sink {
                session_id: "s1",
                transcript: &transcript,
                events: &events,
                origin: Origin {
                    seq: None,
                    recorded_at,
                },
            };
            apply(&sink, &mut turn, item, true).await;
        }
        transcript.lock().await.entries().to_vec()
    }

    fn translated(events: &[GatewayEvent]) -> Vec<Translated> {
        events
            .iter()
            .flat_map(|event| super::event(event, "s1"))
            .collect()
    }

    fn texts(value: &Value, out: &mut String) {
        match value {
            Value::Object(map) => {
                if let Some(Value::String(text)) = map.get("text") {
                    out.push_str(text);
                }
                map.values().for_each(|value| texts(value, out));
            }
            Value::Array(items) => items.iter().for_each(|value| texts(value, out)),
            _ => {}
        }
    }

    fn body_text(entry: &TranscriptEntry) -> String {
        let mut out = String::new();
        texts(&serde_json::to_value(&entry.body).expect("body"), &mut out);
        out
    }

    fn event_of(kind: &str, payload: Value) -> GatewayEvent {
        GatewayEvent {
            kind: kind.into(),
            session_id: "s1".into(),
            payload,
            seq: None,
            admission: None,
            generation: None,
        }
    }

    #[tokio::test]
    async fn a_streamed_reply_folds_into_one_agent_message() {
        let connection = &connections()[1];
        let deltas: String = events(connection)
            .iter()
            .filter(|event| event.kind == "message.delta")
            .filter_map(|event| event.payload["text"].as_str().map(ToString::to_string))
            .collect();

        let entries = folded(translated(&events(connection))).await;

        let agent: Vec<_> = entries
            .iter()
            .filter(|entry| matches!(entry.body, EntryBody::AgentMessage(_)))
            .collect();
        assert_eq!(agent.len(), 1);
        assert_eq!(body_text(agent[0]), deltas);
        assert!(deltas.contains("steered"));
    }

    #[tokio::test]
    async fn a_tool_call_starts_and_completes_as_one_entry() {
        let connection = &connections()[1];

        let entries = folded(translated(&events(connection))).await;

        let calls: Vec<_> = entries
            .iter()
            .filter_map(|entry| match &entry.body {
                EntryBody::ToolCallUpdate(call) => Some(call),
                _ => None,
            })
            .collect();
        assert_eq!(calls.len(), 1);
        assert_eq!(
            calls[0].tool_call_id.to_string(),
            "toolu_01QHkRqU2LLe5thgnmK81dG6"
        );
        assert_eq!(
            calls[0].status.value(),
            Some(&v2::ToolCallStatus::Completed)
        );
    }

    #[tokio::test]
    async fn a_complete_message_ends_the_turn_with_end_turn() {
        let entries = folded(translated(&events(&connections()[0]))).await;

        assert!(matches!(
            &entries.last().expect("entries").body,
            EntryBody::TurnEnd(end) if end.stop_reason == "end_turn"
        ));
    }

    #[tokio::test]
    async fn an_interrupted_message_ends_the_turn_cancelled() {
        let entries = folded(translated(&events(&connections()[2]))).await;

        assert!(matches!(
            &entries.last().expect("entries").body,
            EntryBody::TurnEnd(end) if end.stop_reason == "cancelled"
        ));
    }

    #[tokio::test]
    async fn a_command_interrupted_with_exit_130_is_a_cancelled_call() {
        let entries = folded(translated(&events(&connections()[2]))).await;

        let call = entries.iter().find_map(|entry| match &entry.body {
            EntryBody::ToolCallUpdate(call) => Some(call),
            _ => None,
        });
        let call = call.expect("a tool call");
        assert_eq!(call.status.value(), Some(&v2::ToolCallStatus::Cancelled));
        let shown = serde_json::to_string(call).expect("call");
        assert!(shown.contains("[Command interrupted]"), "{shown}");
    }

    const LOOP: &str = r#"for i in $(seq 1 12); do echo "tick $i"; sleep 5; done"#;

    fn loop_call() -> Value {
        json!({"name": "terminal", "context": "for i in $(seq 1 12) + 3 commands",
               "args": {"command": LOOP}})
    }

    #[tokio::test]
    async fn a_command_is_titled_by_itself_not_by_hermes_summary() {
        let mut start = loop_call();
        start["tool_id"] = json!("t1");
        let live = folded(translated(&[event_of("tool.start", start)])).await;

        let mut row = loop_call();
        row["role"] = json!("tool");
        row["tool_call_id"] = json!("t1");
        row["timestamp"] = json!(1_793_278_814.7);
        let resumed = folded_history(history(&[row], 0, &Value::Null, "s1", true)).await;

        for entries in [live, resumed] {
            let call = serde_json::to_value(only_call(&entries)).expect("call");
            assert_eq!(call["title"], LOOP);
        }
    }

    #[test]
    fn a_tool_other_than_the_shell_keeps_hermes_context_as_its_title() {
        let call = json!({"context": "notes.md", "args": {"command": "x"}});
        assert_eq!(super::title("read_file", &call), "notes.md");
        assert_eq!(super::title("terminal", &json!({})), "terminal");
    }

    #[tokio::test]
    async fn a_command_that_exits_nonzero_is_a_failed_call() {
        let entries = folded(translated(&[
            event_of("tool.start", json!({"tool_id": "t1", "name": "terminal"})),
            event_of(
                "tool.complete",
                json!({"tool_id": "t1", "result": {"output": "", "exit_code": 1, "error": null}}),
            ),
        ]))
        .await;

        let [entry] = entries.as_slice() else {
            panic!("expected one call, got {entries:?}");
        };
        let EntryBody::ToolCallUpdate(call) = &entry.body else {
            panic!("expected a call");
        };
        assert_eq!(call.status.value(), Some(&v2::ToolCallStatus::Failed));
        assert_eq!(call_texts(call), ["exit 1"]);
    }

    async fn call_source(tool: &str) -> Value {
        let entries = folded(translated(&[event_of(
            "tool.start",
            json!({"tool_id": "t1", "name": tool}),
        )]))
        .await;
        let call = serde_json::to_value(only_call(&entries)).expect("call");
        call["_meta"]["sh.uniji/toolCall"]["source"].clone()
    }

    #[tokio::test]
    async fn an_mcp_tool_names_its_server_and_tool_and_hermes_own_tool_is_builtin() {
        assert_eq!(
            call_source("mcp__safari__evaluate_javascript").await,
            json!({"type": "mcp", "server": "safari", "tool": "evaluate_javascript"})
        );
        assert_eq!(call_source("terminal").await, json!({"type": "builtin"}));
    }

    #[tokio::test]
    async fn a_clarify_call_carries_what_was_asked_and_answered() {
        let args =
            json!({"questions": [{"question": "Which colour?", "choices": ["red", "blue"]}]});
        let result = json!({"responses": [{"question": "Which colour?", "choices_offered": ["red", "blue"],
                                           "status": "answered", "user_response": "blue"}],
                            "outcome": "submitted"});
        let entries = folded(translated(&[
            event_of(
                "tool.start",
                json!({"tool_id": "t1", "name": "clarify", "context": "Which colour?", "args": args}),
            ),
            event_of(
                "tool.complete",
                json!({"tool_id": "t1", "name": "clarify", "args": args, "result": result}),
            ),
        ]))
        .await;

        let call = serde_json::to_value(only_call(&entries)).expect("call");
        assert_eq!(
            call["_meta"]["sh.uniji/toolCall"],
            json!({"source": {"type": "builtin"}, "role": {"type": "question", "questions": [
                {"question": "Which colour?", "options": [{"label": "red"}, {"label": "blue"}],
                 "answer": "blue"}
            ]}})
        );
    }

    #[tokio::test]
    async fn a_resumed_clarify_carries_what_was_asked() {
        let row = json!({"role": "tool", "name": "clarify", "tool_call_id": "t1",
                         "timestamp": 1_793_278_814.7,
                         "args": {"questions": [{"question": "Which?", "choices": ["a", "b"],
                                                 "multi_select": true}]}});
        let entries = folded_history(history(&[row], 0, &Value::Null, "s1", true)).await;

        let call = serde_json::to_value(only_call(&entries)).expect("call");
        assert_eq!(
            call["_meta"]["sh.uniji/toolCall"]["role"],
            json!({"type": "question", "questions": [
                {"question": "Which?", "options": [{"label": "a"}, {"label": "b"}], "multiSelect": true}
            ]})
        );
    }

    fn call_texts(call: &v2::ToolCallUpdate) -> Vec<String> {
        let call = serde_json::to_value(call).expect("call");
        call["content"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|block| block["content"]["text"].as_str().expect("text").into())
            .collect()
    }

    fn only_call(entries: &[TranscriptEntry]) -> &v2::ToolCallUpdate {
        let calls: Vec<_> = entries
            .iter()
            .filter_map(|entry| match &entry.body {
                EntryBody::ToolCallUpdate(call) => Some(call),
                _ => None,
            })
            .collect();
        let [call] = calls.as_slice() else {
            panic!("expected one call, got {calls:?}");
        };
        call
    }

    #[tokio::test]
    async fn the_recorded_sleep_calls_carry_their_output_and_exit() {
        let finished = folded(translated(&events(&connections()[1]))).await;
        let interrupted = folded(translated(&events(&connections()[2]))).await;

        let finished = only_call(&finished);
        assert_eq!(
            finished.status.value(),
            Some(&v2::ToolCallStatus::Completed)
        );
        assert!(call_texts(finished).is_empty(), "{finished:?}");
        assert_eq!(
            call_texts(only_call(&interrupted)),
            ["[Command interrupted]\nexit 130"]
        );
    }

    #[tokio::test]
    async fn a_failed_call_shows_its_error_and_exit_beside_its_output() {
        let entries = folded(translated(&[
            event_of("tool.start", json!({"tool_id": "t1", "name": "terminal"})),
            event_of(
                "tool.complete",
                json!({"tool_id": "t1", "result": {"output": "partial", "exit_code": 2, "error": "no such file"}}),
            ),
        ]))
        .await;

        assert_eq!(
            call_texts(only_call(&entries)),
            ["partial\nno such file\nexit 2"]
        );
    }

    #[tokio::test]
    async fn a_resumed_entry_carries_its_rows_timestamp() {
        let rows = resumed(&connections()[2]);

        let entries = folded_history(history(&rows, 0, &Value::Null, "s1", false)).await;

        let first = &rows[0];
        assert_eq!(first["role"], "user");
        assert_eq!(entries[0].recorded_at, 1_793_278_794_908);
        assert_eq!(first["timestamp"], 1_793_278_794.908_124);
        let written: Vec<u64> = rows.iter().filter_map(super::written).collect();
        for entry in &entries {
            assert!(written.contains(&entry.recorded_at), "{entry:?}");
        }
    }

    #[tokio::test]
    async fn history_closes_each_turn_before_the_next_prompt_and_keeps_a_steer_in_its_turn() {
        let rows = resumed(&connections()[2]);

        let entries = folded_history(history(&rows, 0, &Value::Null, "s1", false)).await;

        let shape: Vec<&str> = entries
            .iter()
            .map(|entry| match &entry.body {
                EntryBody::UserMessage(_) => "user",
                EntryBody::AgentMessage(_) => "agent",
                EntryBody::ToolCallUpdate(_) => "tool",
                EntryBody::TurnEnd(_) => "end",
                _ => "other",
            })
            .collect();
        assert_eq!(
            shape,
            [
                "user", "agent", "end", "user", "tool", "user", "agent", "end"
            ]
        );
        assert_eq!(entries[3].turn, entries[5].turn);
        assert_ne!(entries[0].turn, entries[3].turn);
    }

    #[tokio::test]
    async fn history_of_a_running_session_leaves_its_last_turn_open() {
        let rows = resumed(&connections()[2]);

        let entries = folded_history(history(&rows, 0, &Value::Null, "s1", true)).await;

        assert!(!matches!(
            entries.last().expect("entries").body,
            EntryBody::TurnEnd(_)
        ));
    }

    #[test]
    fn a_null_delta_and_the_spinner_record_nothing() {
        assert!(super::event(&event_of("message.delta", json!({"text": null})), "s1").is_empty());
        assert!(
            super::event(
                &event_of("thinking.delta", json!({"text": "(o_o) mulling..."})),
                "s1"
            )
            .is_empty()
        );
        assert!(
            super::event(
                &event_of("reasoning.available", json!({"text": "answer"})),
                "s1"
            )
            .is_empty()
        );
    }

    #[tokio::test]
    async fn an_error_completion_records_the_error_then_ends_the_turn() {
        let items = super::event(
            &event_of(
                "message.complete",
                json!({"status": "error", "error": "model overloaded"}),
            ),
            "s1",
        );

        let entries = folded(items).await;

        assert!(matches!(
            &entries[0].body,
            EntryBody::Error(error) if error.message == "model overloaded"
        ));
        assert!(matches!(
            &entries[1].body,
            EntryBody::TurnEnd(end) if end.stop_reason == uniji_protocol::prompt::STOP_ERROR
        ));
    }

    fn kinds(entries: &[TranscriptEntry]) -> Vec<&'static str> {
        entries
            .iter()
            .map(|entry| match &entry.body {
                EntryBody::UserMessage(_) => "user",
                EntryBody::AgentMessage(_) => "agent",
                EntryBody::AgentThought(_) => "thought",
                EntryBody::ToolCallUpdate(_) => "tool",
                EntryBody::PlanUpdate(_) => "plan",
                EntryBody::TurnEnd(_) => "end",
                _ => "other",
            })
            .collect()
    }

    fn replies(entries: &[TranscriptEntry]) -> Vec<String> {
        entries
            .iter()
            .filter(|entry| matches!(entry.body, EntryBody::AgentMessage(_)))
            .map(body_text)
            .collect()
    }

    #[tokio::test]
    async fn a_todo_snapshot_folds_into_a_plan() {
        let entries = folded(translated(&events(&connections()[3]))).await;

        let plan = entries
            .iter()
            .find_map(|entry| match &entry.body {
                EntryBody::PlanUpdate(plan) => Some(plan),
                _ => None,
            })
            .expect("a plan");
        let plan = serde_json::to_value(plan).expect("serialises");
        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(plan["plan"]["entries"]);
    }

    #[test]
    fn a_cancelled_todo_leaves_the_plan() {
        let todos = json!({"todos": [
            {"id": "a", "content": "a", "status": "cancelled"},
            {"id": "b", "content": "b", "status": "in_progress"},
        ]});

        let plan = super::plan(&todos).expect("a plan");

        assert_eq!(plan.entries.len(), 1);
        assert_eq!(plan.entries[0].content, "b");
    }

    #[tokio::test]
    async fn streamed_reasoning_folds_into_a_thought_ahead_of_the_reply() {
        let entries = folded(translated(&events(&connections()[3]))).await;

        let shape = kinds(&entries);
        let thought = shape.iter().position(|kind| *kind == "thought");
        let agent = shape.iter().position(|kind| *kind == "agent");
        assert!(thought.is_some() && thought < agent, "{shape:?}");
        assert!(body_text(&entries[thought.expect("a thought")]).contains("todo"));
    }

    #[tokio::test]
    async fn history_shows_an_assistant_rows_reasoning() {
        let rows = resumed(&connections()[4]);

        let entries = folded_history(history(&rows, 0, &Value::Null, "s1", false)).await;

        assert!(
            kinds(&entries).contains(&"thought"),
            "{:?}",
            kinds(&entries)
        );
    }

    #[tokio::test]
    async fn a_resumed_sessions_plan_joins_its_last_turn() {
        let result = connections()[4]
            .iter()
            .find_map(|frame| {
                frame["result"]
                    .get("messages")
                    .map(|_| frame["result"].clone())
            })
            .expect("a resume result");
        let rows = result["messages"].as_array().expect("rows").clone();

        let entries = folded_history(history(&rows, 0, &result["todo_state"], "s1", false)).await;

        let shape = kinds(&entries);
        assert_eq!(shape[shape.len() - 2..], ["plan", "end"], "{shape:?}");
    }

    #[tokio::test]
    async fn a_reply_no_delta_streamed_is_taken_from_the_completion() {
        let unstreamed: Vec<GatewayEvent> = events(&connections()[3])
            .into_iter()
            .filter(|event| event.kind != "message.delta")
            .collect();

        let entries = folded(translated(&unstreamed)).await;

        assert_eq!(replies(&entries), ["planned"]);
    }

    #[tokio::test]
    async fn a_streamed_reply_is_not_repeated_from_the_completion() {
        let entries = folded(translated(&events(&connections()[3]))).await;

        let replies = replies(&entries);
        assert_eq!(replies.len(), 1, "{replies:?}");
        assert_eq!(replies[0].trim(), "planned");
    }
}

#[cfg(test)]
mod delivery_tests {
    use super::*;
    use serde_json::json;

    fn row(kind: Option<&str>, text: &str) -> Value {
        json!({"role": "user", "display_kind": kind, "text": text})
    }

    #[test]
    fn a_delivery_folds_with_its_name_and_output_alone() {
        let read = delivery_of(&row(
            Some("internal_notification"),
            "[Cronjob \"Morning digest\" output \u{2014} scheduled job, not the user. Review it.]\n\nline one\nline two",
        ));
        assert_eq!(
            read,
            Some((
                "Morning digest".to_string(),
                "line one\nline two".to_string()
            ))
        );
    }

    #[test]
    fn a_job_name_with_quotes_reads_whole() {
        let read = delivery_of(&row(
            Some("internal_notification"),
            "[Cronjob \"The \"big\" output\" output \u{2014} scheduled job.]\n\nout",
        ));
        assert_eq!(
            read,
            Some(("The \"big\" output".to_string(), "out".to_string()))
        );
    }

    #[test]
    fn an_owners_row_starting_like_a_preamble_stays_the_owners() {
        let read = delivery_of(&row(
            None,
            "[Cronjob \"Morning digest\" output \u{2014} what is this?]\n\nhm",
        ));
        assert_eq!(read, None);
    }

    #[test]
    fn another_notification_is_no_delivery() {
        let read = delivery_of(&row(
            Some("internal_notification"),
            "A background task finished.",
        ));
        assert_eq!(read, None);
    }

    #[test]
    fn a_delivery_with_no_output_reads_empty() {
        let read = delivery_of(&row(
            Some("internal_notification"),
            "[Cronjob \"Quiet\" output \u{2014} scheduled job.]",
        ));
        assert_eq!(read, Some(("Quiet".to_string(), String::new())));
    }
}

#[cfg(test)]
mod properties {
    use proptest::prelude::*;
    use proptest::strategy::ValueTree;
    use proptest::test_runner::TestRunner;
    use serde_json::{Number, Value, json};

    use super::*;

    const KINDS: [&str; 8] = [
        "message.delta",
        "reasoning.delta",
        "tool.start",
        "tool.complete",
        "session.usage",
        "todo.updated",
        "message.complete",
        "status.update",
    ];
    const TOOLS: [&str; 8] = [
        "terminal",
        "execute_code",
        "read_file",
        "write_file",
        "patch",
        "search_files",
        "web_extract",
        "unheard_of",
    ];
    const STATUSES: [&str; 6] = [
        "interrupted",
        "error",
        "in_progress",
        "completed",
        "cancelled",
        "pending",
    ];

    fn json_value() -> BoxedStrategy<Value> {
        let leaf = prop_oneof![
            Just(Value::Null),
            any::<bool>().prop_map(Value::Bool),
            any::<i64>().prop_map(Value::from),
            any::<u64>().prop_map(Value::from),
            any::<f64>()
                .prop_map(|float| Number::from_f64(float).map_or(Value::Null, Value::Number)),
            any::<String>().prop_map(Value::String),
        ];
        leaf.prop_recursive(3, 32, 4, |inner| {
            prop_oneof![
                prop::collection::vec(inner.clone(), 0..4).prop_map(Value::Array),
                prop::collection::hash_map(any::<String>(), inner, 0..4)
                    .prop_map(|map| Value::Object(map.into_iter().collect())),
            ]
        })
        .boxed()
    }

    /// Mostly the shape the translator reads, sometimes anything: arbitrary JSON
    /// alone only proves the decoders refuse.
    fn or_hostile(shaped: impl Strategy<Value = Value> + 'static) -> BoxedStrategy<Value> {
        prop_oneof![4 => shaped, 1 => json_value()].boxed()
    }

    fn string() -> BoxedStrategy<Value> {
        or_hostile(any::<String>().prop_map(Value::from))
    }

    fn word(words: &'static [&'static str]) -> BoxedStrategy<Value> {
        or_hostile(prop::sample::select(words.to_vec()).prop_map(Value::from))
    }

    fn count() -> BoxedStrategy<Value> {
        or_hostile(prop_oneof![0_u64..200, any::<u64>()].prop_map(Value::from))
    }

    fn exit_code() -> BoxedStrategy<Value> {
        or_hostile(prop::sample::select(vec![0_i64, 1, 130, -1]).prop_map(Value::from))
    }

    fn tool_result() -> BoxedStrategy<Value> {
        or_hostile(prop_oneof![
            any::<String>().prop_map(Value::from),
            (string(), string(), exit_code()).prop_map(|(output, error, exit_code)| {
                json!({ "output": output, "error": error, "exit_code": exit_code })
            }),
        ])
    }

    fn todos() -> BoxedStrategy<Value> {
        let todo = (word(&STATUSES), string(), string()).prop_map(
            |(status, content, id)| json!({ "status": status, "content": content, "id": id }),
        );
        or_hostile(prop::collection::vec(todo, 0..4).prop_map(Value::Array))
    }

    fn payload_of(kind: &str) -> BoxedStrategy<Value> {
        match kind {
            "message.delta" | "reasoning.delta" => {
                string().prop_map(|text| json!({ "text": text })).boxed()
            }
            "tool.start" => (string(), word(&TOOLS), string(), json_value())
                .prop_map(|(tool_id, name, context, args)| {
                    json!({ "tool_id": tool_id, "name": name, "context": context, "args": args })
                })
                .boxed(),
            "tool.complete" => (string(), tool_result())
                .prop_map(|(tool_id, result)| json!({ "tool_id": tool_id, "result": result }))
                .boxed(),
            "session.usage" => (count(), count())
                .prop_map(|(used, max)| {
                    json!({ "usage": { "context_used": used, "context_max": max } })
                })
                .boxed(),
            "todo.updated" => todos().prop_map(|todos| json!({ "todos": todos })).boxed(),
            "message.complete" => (word(&STATUSES), string(), string())
                .prop_map(|(status, text, error)| {
                    json!({ "status": status, "text": text, "error": error })
                })
                .boxed(),
            _ => json_value(),
        }
    }

    fn gateway_event() -> BoxedStrategy<GatewayEvent> {
        prop_oneof![
            prop::sample::select(KINDS.to_vec()).prop_map(String::from),
            any::<String>(),
        ]
        .prop_flat_map(|kind| {
            (payload_of(&kind), any::<String>(), any::<Option<u64>>()).prop_map(
                move |(payload, session_id, seq)| GatewayEvent {
                    kind: kind.clone(),
                    session_id,
                    payload,
                    seq,
                    admission: None,
                    generation: None,
                },
            )
        })
        .boxed()
    }

    fn delivery_row() -> BoxedStrategy<Value> {
        let timestamp = or_hostile(
            any::<f64>()
                .prop_map(|float| Number::from_f64(float).map_or(Value::Null, Value::Number)),
        );
        let display_kind = or_hostile(
            prop::sample::select(vec!["internal_notification", "steer", "user"])
                .prop_map(Value::from),
        );
        let text = or_hostile(
            prop_oneof![
                any::<String>(),
                "\\[Cronjob \"[a-z ]{0,8}\" output[^\n]{0,12}\n+[ -~]{0,12}",
            ]
            .prop_map(Value::from),
        );
        (timestamp, display_kind, text)
            .prop_map(|(timestamp, display_kind, text)| {
                json!({ "timestamp": timestamp, "display_kind": display_kind, "text": text })
            })
            .boxed()
    }

    #[test]
    fn every_known_kind_is_reached_with_output() {
        let mut runner = TestRunner::deterministic();
        for kind in KINDS.iter().filter(|kind| **kind != "status.update") {
            let reached = (0..200).any(|_| {
                let payload = payload_of(kind)
                    .new_tree(&mut runner)
                    .expect("tree")
                    .current();
                let gateway = GatewayEvent {
                    kind: (*kind).into(),
                    session_id: "s".into(),
                    payload,
                    seq: None,
                    admission: None,
                    generation: None,
                };
                !event(&gateway, "s").is_empty()
            });
            assert!(reached, "{kind}: no generated payload produced output");
        }
    }

    proptest! {
        #[test]
        fn a_hostile_payload_never_panics_the_translator(gateway in gateway_event()) {
            let translated = event(&gateway, "s");
            if !KINDS.contains(&gateway.kind.as_str()) {
                prop_assert!(translated.is_empty());
            }
            if gateway.kind == "message.complete" {
                let ends = matches!(
                    translated.last(),
                    Some(Translated::TurnEnd { .. } | Translated::Failed(_))
                );
                prop_assert!(ends);
            }
        }

        #[test]
        fn a_hostile_row_never_panics_the_row_readers(row in delivery_row()) {
            let seconds = row["timestamp"].as_f64();
            prop_assert_eq!(written(&row).is_some(), seconds.is_some_and(|s| s >= 0.0));
            if row["display_kind"] != "internal_notification" {
                prop_assert_eq!(delivery_of(&row), None);
            }
            let _ = delivery_text(row["text"].as_str().unwrap_or_default());
        }

        #[test]
        fn arbitrary_text_never_panics_the_delivery_reader(text in any::<String>()) {
            let _ = delivery_text(&text);
        }

        #[test]
        fn a_delivery_is_read_back_as_written(
            name in "[^\\n]*",
            output in any::<String>(),
        ) {
            let text = format!("[Cronjob \"{name}\" output \u{2014} scheduled job.]\n\n{output}");
            let row = json!({ "display_kind": "internal_notification", "text": text });
            let expected = (name, output.trim_start_matches('\n').to_string());
            prop_assert_eq!(delivery_text(&text), Some(expected.clone()));
            prop_assert_eq!(delivery_of(&row), Some(expected));
        }
    }
}

#[cfg(test)]
mod shown_tests {
    use super::*;
    use serde_json::json;

    fn marker() -> Value {
        json!({
            "role": "user",
            "display_kind": "model_switch",
            "text": "[System: The active model for this chat has changed to claude-opus-5-5.]",
        })
    }

    #[test]
    fn a_model_switch_marker_is_not_shown() {
        assert!(!shown(&marker()));
        assert!(!shown(
            &json!({"role": "user", "display_kind": "hidden", "content": "goal"})
        ));
        assert!(!shown(
            &json!({"role": "user", "content": "[System: recovered a turn]"})
        ));
        assert!(shown(&json!({"role": "user", "text": "hello"})));
        assert!(shown(
            &json!({"role": "user", "display_kind": "steer", "text": "wait"})
        ));
    }

    #[test]
    fn a_branched_steer_is_read_by_its_marker_and_stays_in_its_turn() {
        let marked = format!("{STEER_OPEN}\nEmojis as well\n{STEER_CLOSE}");
        let rows = [
            json!({"role": "user", "text": "Rename the files"}),
            json!({"role": "assistant", "text": "on it"}),
            json!({"role": "user", "text": marked}),
            json!({"role": "assistant", "text": "done"}),
        ];

        let items = history(&rows, 0, &Value::Null, "s1", false);

        let users: Vec<&str> = items
            .iter()
            .filter_map(|(_, item)| match item {
                Translated::User { text, .. } => Some(text.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(users, ["Rename the files", "Emojis as well"]);
        let ends = items
            .iter()
            .filter(|(_, item)| matches!(item, Translated::TurnEnd { .. }))
            .count();
        assert_eq!(ends, 1);
        assert!(!opens_turn(&rows[2]));
    }

    #[test]
    fn a_preview_is_the_reply_or_the_job_name() {
        assert_eq!(
            preview("Everything checks out.").as_deref(),
            Some("Everything checks out.")
        );
        assert_eq!(
            preview("[Cronjob \"Morning digest\" output \u{2014} scheduled job.]\n\nout")
                .as_deref(),
            Some("Morning digest")
        );
    }

    #[test]
    fn a_preview_cut_inside_a_long_job_name_reads_as_the_name() {
        let cut =
            "[Cronjob \"Weekly infrastructure, backups and certificate expiry review for staff...";
        assert_eq!(cut.len(), 83);
        assert_eq!(
            preview(cut).as_deref(),
            Some("Weekly infrastructure, backups and certificate expiry review for staff")
        );
    }

    #[test]
    fn a_preview_cut_inside_its_closing_delimiter_reads_as_the_name() {
        for cut in ["\"", "\" ", "\" out"] {
            let cut_preview = format!("[Cronjob \"Nightly backup{cut}");
            assert_eq!(
                preview(&cut_preview).as_deref(),
                Some("Nightly backup"),
                "cut after {cut:?}"
            );
        }
    }

    #[test]
    fn a_preview_holding_only_a_wrapper_reads_as_nothing() {
        let steer: String = STEER_OPEN.chars().take(80).chain("...".chars()).collect();
        assert_eq!(preview(&steer), None);
        assert_eq!(preview(&steer[..steer.len() - 3]), None);
        assert_eq!(preview("[System: The active model for this chat has"), None);
        assert_eq!(preview(""), None);
    }

    #[test]
    fn a_collapsed_delivery_preview_reads_as_its_job() {
        assert_eq!(
            preview("[Cronjob \"Morning digest\" output \u{2014} scheduled job.] out").as_deref(),
            Some("Morning digest")
        );
    }

    #[test]
    fn a_dashboard_row_reads_its_display_projection() {
        let row = resumed(&json!({
            "id": 8,
            "role": "user",
            "content": "[CONTEXT COMPACTION handoff] raw",
            "display_content": "fix the header too",
        }));
        assert_eq!(
            reading(&row),
            Some(Reading::User {
                text: "fix the header too".into(),
                delivery: None
            })
        );
    }

    #[test]
    fn a_dashboard_row_reads_as_its_resume_row() {
        let marked = format!("{STEER_OPEN}\nwait\n{STEER_CLOSE}");
        let row = resumed(&json!({"id": 7, "role": "user", "content": marked}));
        assert_eq!(row["row_id"], 7);
        assert_eq!(
            reading(&row),
            Some(Reading::User {
                text: "wait".into(),
                delivery: None
            })
        );
    }

    #[test]
    fn history_drops_a_model_switch_marker() {
        let rows = [
            json!({"role": "user", "text": "hello"}),
            json!({"role": "assistant", "text": "hi"}),
            marker(),
        ];

        let items = history(&rows, 0, &Value::Null, "s1", false);

        let users = items
            .iter()
            .filter(|(_, item)| matches!(item, Translated::User { .. }))
            .count();
        assert_eq!(users, 1);
    }
}
