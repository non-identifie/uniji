//! The server's messages and events as the transcript entries `uniji_server::fold` records.
//!
//! One session's history read and its live events meet in [`Own`], which keys every
//! user message and every text or reasoning part, so a message read twice (after a
//! dropped stream, or both read and streamed) shows once.
//! The `OpenCode` backend page § Turns

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

use agent_client_protocol::v1::schema::{
    ContentBlock, ContentChunk, MessageId, SessionId, SessionNotification, SessionUpdate,
    ToolCallContent, ToolCallStatus, ToolCallUpdate, ToolCallUpdateFields, ToolKind,
};
use serde_json::{Value, json};
use uniji_protocol::entry::EntryId;
use uniji_protocol::entry::{EntryBody, v2};
use uniji_protocol::envelope::RpcError;
use uniji_protocol::tool_call::{AskedOption, AskedQuestion, ToolCallRole};
use uniji_server::external_links;
use uniji_server::fold::{self, TurnState};
use uniji_server::held::Uploads;
use uniji_server::sender::Sender;
use uniji_server::sink::TranscriptSink;
use uniji_server::transcript::{END_TURN, Sink, end_turn, fail_turn};

use crate::media::Linked;

const CANCELLED: &str = "cancelled";

/// What one session's fold remembers beyond its transcript.
pub(crate) struct Own {
    linked: Linked,
    users: HashMap<String, EntryId>,
    /// User messages the server's store has listed, and those the current read listed: a stored
    /// one missing from a read was deleted by a revert nobody told this fold of.
    stored_users: HashSet<String>,
    read_users: HashSet<String>,
    parts: HashMap<String, Part>,
    questions: HashMap<String, Value>,
    /// Payloads of `queue` items not yet delivered, which join no turn before then.
    queued: HashMap<String, Value>,
    turn: TurnState,
    /// Turn ends the transcript held when the current read began, and the idle markers read since.
    ended_before_read: usize,
    idles_read: usize,
    /// The message a committed revert cut at, once the transcript was refolded for it: the
    /// commit's own event then finds the work done.
    replaced_to: Option<String>,
    /// The call that started each shell, by the `shellID` its tool reports in `metadata`.
    shells: HashMap<String, String>,
    /// The calls that reported each child session, oldest first, by the `sessionID` the sub-agent
    /// tool reports in `metadata`: a follow-up names the same child.
    subagents: HashMap<String, Vec<String>>,
    /// The status each ended background job's call finished at, which `OpenCode` stores as
    /// `completed`.
    ended_jobs: HashMap<String, v2::ToolCallStatus>,
    /// The typed prompts of commands run here, oldest first: each is the next user item `OpenCode`
    /// admits, in the order the commands were posted.
    command_echoes: VecDeque<EntryId>,
}

/// A text or reasoning part: how much of it the transcript holds, and whether its
/// deltas can still be trusted to continue that.
#[derive(Default)]
struct Part {
    started: bool,
    muted: bool,
    ended: bool,
    folded: usize,
}

#[derive(Clone, Copy)]
enum Speech {
    Message,
    Thought,
}

impl Own {
    pub(crate) fn turn_state(&mut self) -> &mut TurnState {
        &mut self.turn
    }

    pub(crate) fn new(held: Arc<Uploads>) -> Self {
        Self {
            linked: Linked::new(held),
            users: HashMap::new(),
            stored_users: HashSet::new(),
            read_users: HashSet::new(),
            parts: HashMap::new(),
            questions: HashMap::new(),
            queued: HashMap::new(),
            turn: TurnState::default(),
            ended_before_read: 0,
            idles_read: 0,
            replaced_to: None,
            shells: HashMap::new(),
            subagents: HashMap::new(),
            ended_jobs: HashMap::new(),
            command_echoes: VecDeque::new(),
        }
    }

    /// Folds `message_id` onto the oldest command awaiting its echo, if one is.
    pub(crate) fn take_command_echo(&mut self, message_id: &str) -> bool {
        let Some(entry) = self.command_echoes.pop_front() else {
            return false;
        };
        self.users.insert(message_id.to_string(), entry);
        true
    }

    /// A command admits nothing to this session when it runs in a subagent or prompts no one.
    pub(crate) fn forget_command_echoes(&mut self) {
        self.command_echoes.clear();
    }

    /// The call that started the shell `shell_id`, as its tool reported it.
    pub(crate) fn shell_call(&self, shell_id: &str) -> Option<&str> {
        self.shells.get(shell_id).map(String::as_str)
    }

    /// The last call that reported the child session `child_id`, unless it was stopped: a
    /// follow-up's job starts before its own call is reported, and must not revive that one.
    pub(crate) fn subagent_call(&self, child_id: &str) -> Option<&str> {
        let call_id = self.subagents.get(child_id)?.last()?;
        let stopped = self.ended_jobs.get(call_id) == Some(&v2::ToolCallStatus::Cancelled);
        (!stopped).then_some(call_id)
    }

    pub(crate) fn job_ended(&mut self, call_id: String, status: v2::ToolCallStatus) {
        self.ended_jobs.insert(call_id, status);
    }

    fn note_shell(&mut self, call_id: &str, metadata: &Value) {
        if let Some(shell_id) = metadata["shellID"].as_str() {
            self.shells
                .insert(shell_id.to_string(), call_id.to_string());
        }
    }

    /// A call read again keeps its place, so a history read that fails midway moves nothing.
    fn note_subagent(&mut self, call_id: &str, metadata: &Value) {
        if let Some(child_id) = metadata["sessionID"].as_str() {
            let calls = self.subagents.entry(child_id.to_string()).or_default();
            if !calls.iter().any(|held| held == call_id) {
                calls.push(call_id.to_string());
            }
        }
    }

    /// The message id `OpenCode` holds for the prompt the wire names. A prompt's `messageId` is
    /// minted from its entry, so the keyed entries are the only way back.
    pub(crate) fn opencode_id(&self, wire_id: &str) -> Option<&str> {
        self.users
            .iter()
            .find(|(_, entry)| fold::minted_message_id(**entry) == wire_id)
            .map(|(message, _)| message.as_str())
    }

    /// Forgets every entry this fold keyed, ahead of folding the stored messages afresh. The
    /// links to held media stay, so a message read again shows the upload it already holds.
    pub(crate) fn reset_fold(&mut self) {
        self.users.clear();
        self.stored_users.clear();
        self.read_users.clear();
        self.parts.clear();
        self.questions.clear();
        self.shells.clear();
        self.subagents.clear();
        self.turn = TurnState::default();
        self.ended_before_read = 0;
        self.idles_read = 0;
    }

    /// Whether the transcript was already refolded for a revert to `message`, which is then
    /// forgotten: a message is cut once.
    pub(crate) fn take_replaced(&mut self, message: &str) -> bool {
        if self.replaced_to.as_deref() == Some(message) {
            self.replaced_to = None;
            return true;
        }
        false
    }

    pub(crate) fn replaced_to(&mut self, message: &str) {
        self.replaced_to = Some(message.to_string());
    }

    /// A read replays every idle marker from the first, so only those past the turns
    /// the transcript already ended are new.
    pub(crate) fn begin_read(&mut self, turns_ended: usize) {
        self.ended_before_read = turns_ended;
        self.idles_read = 0;
        self.read_users.clear();
    }

    /// Whether a user message an earlier read listed is missing from the current one.
    pub(crate) fn lost_stored_prompt(&self) -> bool {
        self.stored_users
            .iter()
            .any(|message| !self.read_users.contains(message))
    }

    /// A dropped stream lost the deltas between its last frame and the next
    /// connection, so a part still streaming waits for its ended text instead.
    pub(crate) fn mute_streaming(&mut self) {
        for part in self.parts.values_mut() {
            part.muted |= part.started && !part.ended;
        }
    }
}

pub(crate) fn user_message(
    entry: EntryId,
    text: String,
    links: Vec<v2::ContentBlock>,
) -> v2::UserMessage {
    let text = (!text.is_empty() || links.is_empty())
        .then(|| v2::ContentBlock::Text(v2::TextContent::new(text)));
    v2::UserMessage::new(fold::minted_message_id(entry))
        .content(text.into_iter().chain(links).collect::<Vec<_>>())
}

/// Records a user message once, answering the entry it is or already was.
pub(crate) async fn user(
    sink: &Sink<'_, ()>,
    own: &mut Own,
    message_id: &str,
    text: String,
    links: Vec<v2::ContentBlock>,
    sender: Option<Sender>,
) -> EntryId {
    if let Some(held) = own.users.get(message_id) {
        return *held;
    }
    let entry = sink
        .record(move |id| {
            external_links::marked(EntryBody::prompt(
                user_message(id, text, links),
                sender.map(|sender| sender.session_id),
            ))
        })
        .await;
    own.turn.interpose(entry);
    own.users.insert(message_id.to_string(), entry);
    entry
}

/// The sender rides a prompt's `metadata`, which `OpenCode` stores on the user message and
/// answers with it.
pub(crate) fn sender_metadata(sender: &Sender) -> Value {
    json!({"sh.uniji/message": {"sender": sender}})
}

fn stored_sender(message: &Value) -> Option<Sender> {
    let sender = message.pointer("/metadata/sh.uniji~1message/sender")?;
    serde_json::from_value(sender.clone()).ok()
}

/// Records a command's typed prompt: the next user item `OpenCode` admits is its expansion, and
/// folds onto this entry. The `OpenCode` backend page § Slash commands
pub(crate) async fn command(
    sink: &Sink<'_, ()>,
    own: &mut Own,
    text: String,
    links: Vec<v2::ContentBlock>,
) -> EntryId {
    let entry = sink
        .record(move |id| {
            external_links::marked(EntryBody::UserMessage(user_message(id, text, links)))
        })
        .await;
    own.turn.interpose(entry);
    own.command_echoes.push_back(entry);
    entry
}

/// A user message as `OpenCode` holds it, in a stored row or an enqueued payload: its files are
/// held for `_sh.uniji/file/fetch` only when the message is new.
pub(crate) async fn user_stored(
    sink: &Sink<'_, ()>,
    own: &mut Own,
    message_id: &str,
    message: &Value,
) {
    if own.users.contains_key(message_id) || own.take_command_echo(message_id) {
        return;
    }
    let text = message["text"].as_str().unwrap_or_default().to_string();
    let links = own
        .linked
        .user_files(sink.session_id, message_id, &message["files"]);
    user(sink, own, message_id, text, links, stored_sender(message)).await;
}

pub(crate) fn hold_queued(own: &mut Own, message_id: &str, payload: &Value) {
    own.queued.insert(message_id.to_string(), payload.clone());
}

pub(crate) fn drop_queued(own: &mut Own, message_id: &str) {
    own.queued.remove(message_id);
}

/// Records a held `queue` item once the server hands it to the model.
pub(crate) async fn queued_delivered(sink: &Sink<'_, ()>, own: &mut Own, message_id: &str) {
    if let Some(payload) = own.queued.remove(message_id) {
        user_stored(sink, own, message_id, &payload).await;
    }
}

fn chunk(session_id: &str, speech: Speech, key: &str, text: &str) -> SessionNotification {
    let content = ContentChunk::new(text.to_string().into()).message_id(MessageId::new(key));
    let update = match speech {
        Speech::Message => SessionUpdate::AgentMessageChunk(content),
        Speech::Thought => SessionUpdate::AgentThoughtChunk(content),
    };
    SessionNotification::new(SessionId::new(session_id), update)
}

/// The server numbers a message's text parts and reasoning parts apart, so an ordinal
/// names a part only beside its kind.
fn part_key(speech: Speech, message_id: &str, ordinal: u64) -> String {
    let kind = match speech {
        Speech::Message => "text",
        Speech::Thought => "reasoning",
    };
    format!("{message_id}:{kind}:{ordinal}")
}

pub(crate) fn text_started(own: &mut Own, data: &Value) {
    if let Some((message, ordinal)) = part_of(data) {
        part_started(own, Speech::Message, message, ordinal);
    }
}

pub(crate) fn reasoning_started(own: &mut Own, data: &Value) {
    if let Some((message, ordinal)) = part_of(data) {
        part_started(own, Speech::Thought, message, ordinal);
    }
}

fn part_started(own: &mut Own, speech: Speech, message_id: &str, ordinal: u64) {
    let part = own
        .parts
        .entry(part_key(speech, message_id, ordinal))
        .or_default();
    part.started = !part.ended;
}

/// A delta continues the part only while every earlier delta of it was heard.
async fn part_delta(
    sink: &Sink<'_, ()>,
    own: &mut Own,
    speech: Speech,
    message_id: &str,
    ordinal: u64,
    delta: &str,
) {
    let key = part_key(speech, message_id, ordinal);
    let Some(part) = own.parts.get_mut(&key) else {
        return;
    };
    if !part.started || part.muted || part.ended || delta.is_empty() {
        return;
    }
    part.folded += delta.len();
    fold::handle_update(
        sink,
        chunk(sink.session_id, speech, &key, delta).update.into(),
        &mut own.turn,
    )
    .await;
}

/// How a part's full text arrived.
#[derive(Clone, Copy)]
enum Fill {
    /// The part ended: its entry is brought to the full text, appending only what it lacks.
    Ended,
    /// A stored part may be one still streaming, which `OpenCode` fills with the text so far, so
    /// it folds as progress: the part stays open for its `ended` text, and racing deltas are muted.
    Stored,
}

async fn part_filled(
    sink: &Sink<'_, ()>,
    own: &mut Own,
    fill: Fill,
    speech: Speech,
    message_id: &str,
    ordinal: u64,
    text: &str,
) {
    let key = part_key(speech, message_id, ordinal);
    let part = own.parts.entry(key.clone()).or_default();
    if part.ended {
        return;
    }
    match fill {
        Fill::Ended => part.ended = true,
        Fill::Stored => part.muted = true,
    }
    fold_missing(sink, &mut own.turn, part, speech, &key, text).await;
}

async fn fold_missing(
    sink: &Sink<'_, ()>,
    turn: &mut TurnState,
    part: &mut Part,
    speech: Speech,
    key: &str,
    text: &str,
) {
    let Some(missing) = text.get(part.folded..).filter(|rest| !rest.is_empty()) else {
        return;
    };
    part.folded = text.len();
    fold::handle_update(
        sink,
        chunk(sink.session_id, speech, key, missing).update.into(),
        turn,
    )
    .await;
}

pub(crate) async fn text_delta(sink: &Sink<'_, ()>, own: &mut Own, data: &Value) {
    if let Some((message, ordinal)) = part_of(data) {
        let delta = data["delta"].as_str().unwrap_or_default();
        part_delta(sink, own, Speech::Message, message, ordinal, delta).await;
    }
}

pub(crate) async fn reasoning_delta(sink: &Sink<'_, ()>, own: &mut Own, data: &Value) {
    if let Some((message, ordinal)) = part_of(data) {
        let delta = data["delta"].as_str().unwrap_or_default();
        part_delta(sink, own, Speech::Thought, message, ordinal, delta).await;
    }
}

pub(crate) async fn text_ended(sink: &Sink<'_, ()>, own: &mut Own, data: &Value) {
    if let Some((message, ordinal)) = part_of(data) {
        let text = data["text"].as_str().unwrap_or_default();
        part_filled(
            sink,
            own,
            Fill::Ended,
            Speech::Message,
            message,
            ordinal,
            text,
        )
        .await;
    }
}

pub(crate) async fn reasoning_ended(sink: &Sink<'_, ()>, own: &mut Own, data: &Value) {
    if let Some((message, ordinal)) = part_of(data) {
        let text = data["text"].as_str().unwrap_or_default();
        part_filled(
            sink,
            own,
            Fill::Ended,
            Speech::Thought,
            message,
            ordinal,
            text,
        )
        .await;
    }
}

fn part_of(data: &Value) -> Option<(&str, u64)> {
    Some((
        data["assistantMessageID"].as_str()?,
        data["ordinal"].as_u64()?,
    ))
}

fn kind(tool: &str) -> ToolKind {
    match tool {
        "read" => ToolKind::Read,
        "write" | "edit" => ToolKind::Edit,
        "shell" | "execute" => ToolKind::Execute,
        "glob" | "grep" | "websearch" => ToolKind::Search,
        "webfetch" => ToolKind::Fetch,
        _ => ToolKind::Other,
    }
}

/// A tool result's text, and its files as links `_sh.uniji/file/fetch` serves.
fn contents(
    own: &mut Own,
    session_id: &str,
    call_id: &str,
    content: &Value,
) -> Option<Vec<ToolCallContent>> {
    let shown: Vec<ToolCallContent> = content
        .as_array()?
        .iter()
        .filter(|item| item["type"] == "text")
        .filter_map(|item| item["text"].as_str())
        .filter(|text| !text.is_empty())
        .map(ToolCallContent::from)
        .chain(
            own.linked
                .tool_files::<ContentBlock>(session_id, call_id, content)
                .into_iter()
                .map(ToolCallContent::from),
        )
        .collect();
    (!shown.is_empty()).then_some(shown)
}

/// A tool call at some state, recorded if new and patched if held.
async fn tool(sink: &Sink<'_, ()>, own: &mut Own, id: &str, fields: ToolCallUpdateFields) {
    let update = SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(id.to_string(), fields));
    let notification = SessionNotification::new(SessionId::new(sink.session_id), update);
    fold::handle_update(sink, notification.update.into(), &mut own.turn).await;
}

pub(crate) async fn tool_input_started(sink: &Sink<'_, ()>, own: &mut Own, data: &Value) {
    let (Some(id), Some(name)) = (data["id"].as_str(), data["name"].as_str()) else {
        return;
    };
    let fields = ToolCallUpdateFields::new()
        .title(name.to_string())
        .kind(kind(name))
        .status(ToolCallStatus::Pending);
    tool(sink, own, id, fields).await;
    if name == QUESTION_TOOL {
        own.questions.insert(id.to_string(), Value::Null);
        mark_question(sink, id, &Value::Null, None).await;
    }
}

pub(crate) async fn tool_called(sink: &Sink<'_, ()>, own: &mut Own, data: &Value) {
    let Some(id) = data["id"].as_str() else {
        return;
    };
    let fields = ToolCallUpdateFields::new()
        .status(ToolCallStatus::InProgress)
        .raw_input(Some(data["input"].clone()));
    tool(sink, own, id, fields).await;
    if let Some(input) = own.questions.get_mut(id) {
        *input = data["input"].clone();
        mark_question(sink, id, input, None).await;
    }
}

pub(crate) async fn tool_succeeded(sink: &Sink<'_, ()>, own: &mut Own, data: &Value) {
    let Some(id) = data["id"].as_str() else {
        return;
    };
    own.note_shell(id, &data["metadata"]);
    own.note_subagent(id, &data["metadata"]);
    let fields = ToolCallUpdateFields::new()
        .status(ToolCallStatus::Completed)
        .content(contents(own, sink.session_id, id, &data["content"]));
    tool(sink, own, id, fields).await;
    if let Some(input) = own.questions.get(id) {
        mark_question(sink, id, input, Some(&data["metadata"]["answers"])).await;
    }
}

const QUESTION_TOOL: &str = "question";

/// What a person was asked and chose, as the protocol specification's *Tool calls* page § What a call is
/// has it; the tool reports picks as `metadata.answers`, one list per question.
async fn mark_question(sink: &Sink<'_, ()>, id: &str, input: &Value, answers: Option<&Value>) {
    let role = question_role(input, answers);
    fold::amend_held_call(sink, id, |mut held| {
        let mut meta = std::mem::take(&mut held.meta).take();
        uniji_protocol::meta::update::<uniji_protocol::tool_call::ToolCallMeta>(
            &mut meta,
            uniji_protocol::meta::key::TOOL_CALL,
            |call| call.role = Some(role),
        );
        held.meta(meta)
    })
    .await;
}

fn question_role(input: &Value, answers: Option<&Value>) -> ToolCallRole {
    let questions = input["questions"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
        .filter_map(|(index, item)| asked(item, answers.and_then(|all| all.get(index))))
        .collect();
    ToolCallRole::Question {
        questions,
        declined: None,
    }
}

fn asked(item: &Value, answer: Option<&Value>) -> Option<AskedQuestion> {
    let said = |of: &Value, name: &str| {
        let text = of[name].as_str().filter(|text| !text.is_empty());
        text.map(str::to_string)
    };
    let options = item["options"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|option| {
            Some(AskedOption {
                label: option["label"].as_str()?.to_string(),
                description: said(option, "description"),
            })
        })
        .collect();
    let picks: Vec<&str> = answer
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    Some(AskedQuestion {
        question: item["question"].as_str()?.to_string(),
        header: said(item, "header"),
        options,
        multi_select: (item["multiple"] == Value::Bool(true)).then_some(true),
        answer: (!picks.is_empty()).then(|| picks.join(", ")),
    })
}

pub(crate) async fn tool_failed(sink: &Sink<'_, ()>, own: &mut Own, data: &Value) {
    let Some(id) = data["id"].as_str() else {
        return;
    };
    let error = data["error"]["message"].as_str().map(ToolCallContent::from);
    let content: Vec<ToolCallContent> = contents(own, sink.session_id, id, &data["content"])
        .into_iter()
        .flatten()
        .chain(error)
        .collect();
    let fields = ToolCallUpdateFields::new()
        .status(ToolCallStatus::Failed)
        .content((!content.is_empty()).then_some(content));
    tool(sink, own, id, fields).await;
}

/// An ended job's stored part: a held call keeps its content, whose terminal the store lacks.
async fn ended_job(
    sink: &Sink<'_, ()>,
    own: &mut Own,
    id: &str,
    mut stored: ToolCallUpdateFields,
    status: v2::ToolCallStatus,
) {
    if !fold::holds_call(sink, id).await {
        stored.status = None;
        tool(sink, own, id, stored).await;
    }
    fold::amend_held_call(sink, id, |call| call.status(status)).await;
}

/// A tool part of a stored assistant message, in whichever state it was left.
async fn stored_tool(sink: &Sink<'_, ()>, own: &mut Own, part: &Value) {
    let (Some(id), Some(name)) = (part["id"].as_str(), part["name"].as_str()) else {
        return;
    };
    let state = &part["state"];
    own.note_shell(id, &state["metadata"]);
    if state["status"] != "error" {
        own.note_subagent(id, &state["metadata"]);
    }
    let mut fields = ToolCallUpdateFields::new()
        .title(name.to_string())
        .kind(kind(name));
    fields = match state["status"].as_str() {
        Some("completed") => fields
            .status(ToolCallStatus::Completed)
            .raw_input(Some(state["input"].clone()))
            .content(contents(own, sink.session_id, id, &state["content"])),
        Some("error") => {
            let error = state["error"]["message"]
                .as_str()
                .map(ToolCallContent::from);
            let content: Vec<ToolCallContent> =
                contents(own, sink.session_id, id, &state["content"])
                    .into_iter()
                    .flatten()
                    .chain(error)
                    .collect();
            fields
                .status(ToolCallStatus::Failed)
                .raw_input(Some(state["input"].clone()))
                .content((!content.is_empty()).then_some(content))
        }
        Some("running") => fields
            .status(ToolCallStatus::InProgress)
            .raw_input(Some(state["input"].clone())),
        _ => fields.status(ToolCallStatus::Pending),
    };
    if let Some(status) = own.ended_jobs.get(id).cloned() {
        ended_job(sink, own, id, fields, status).await;
    } else {
        tool(sink, own, id, fields).await;
    }
    if name == QUESTION_TOOL {
        let input = &state["input"];
        own.questions.insert(id.to_string(), input.clone());
        mark_question(sink, id, input, Some(&state["metadata"]["answers"])).await;
    }
}

/// One stored message, as the events that built it would have recorded it.
/// `live` tells subscribers a turn this read finds ended.
pub(crate) async fn stored_message(
    sink: &Sink<'_, ()>,
    own: &mut Own,
    message: &Value,
    live: bool,
) {
    let Some(id) = message["id"].as_str() else {
        return;
    };
    match message["type"].as_str() {
        Some("user") => {
            own.stored_users.insert(id.to_string());
            own.read_users.insert(id.to_string());
            user_stored(sink, own, id, message).await;
        }
        Some("assistant") => {
            let (mut texts_seen, mut reasonings_seen) = (0, 0);
            for part in message["content"].as_array().into_iter().flatten() {
                let text = part["text"].as_str().unwrap_or_default();
                let held = !text.is_empty();
                match part["type"].as_str() {
                    Some("text") => {
                        if held {
                            part_filled(
                                sink,
                                own,
                                Fill::Stored,
                                Speech::Message,
                                id,
                                texts_seen,
                                text,
                            )
                            .await;
                        }
                        texts_seen += 1;
                    }
                    Some("reasoning") => {
                        if held {
                            part_filled(
                                sink,
                                own,
                                Fill::Stored,
                                Speech::Thought,
                                id,
                                reasonings_seen,
                                text,
                            )
                            .await;
                        }
                        reasonings_seen += 1;
                    }
                    Some("tool") => stored_tool(sink, own, part).await,
                    _ => {}
                }
            }
        }
        Some("idle") => {
            own.idles_read += 1;
            if own.idles_read <= own.ended_before_read {
                return;
            }
            let error = message["error"]["message"]
                .as_str()
                .map(ToString::to_string);
            match message["outcome"].as_str() {
                Some("failed") => turn_failed(sink, error, live).await,
                Some("interrupted") => turn_ended(sink, CANCELLED, live).await,
                _ => turn_ended(sink, END_TURN, live).await,
            }
        }
        _ => {}
    }
}

pub(crate) async fn turn_ended(sink: &Sink<'_, ()>, stop_reason: &str, live: bool) {
    if sink.transcript.lock().await.turn_open() {
        external_links::mark_open_turn(sink).await;
        end_turn(sink, stop_reason.to_string(), live).await;
    }
}

pub(crate) async fn turn_failed(sink: &Sink<'_, ()>, message: Option<String>, live: bool) {
    if sink.transcript.lock().await.turn_open() {
        external_links::mark_open_turn(sink).await;
        let message = message.unwrap_or_else(|| "OpenCode ended the turn on an error".into());
        fail_turn(sink, RpcError::agent_failed(message, None), live).await;
    }
}
