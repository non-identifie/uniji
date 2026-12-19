//! One Paseo agent's timeline, folded into the Uniji transcript a client reads.
//!
//! why: entry ids and seqs are minted here, so a live push and a later
//! `open_session` agree on them only while the same `Transcript` lives.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::ops::BitOr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use serde_json::{Value, json};
use uniji_protocol::elicitation::{CreateElicitationResponse, ElicitationId};
use uniji_protocol::entry::{
    BodyPatch, EntryBody, ErrorBody, PermissionBody, TranscriptAppendNotification, TranscriptEntry,
    TranscriptEntryNotification, TranscriptUpdateNotification, TurnEndBody, lift_v1, v2,
};
use uniji_protocol::entry::{ElicitationBody, EntryId};
use uniji_protocol::envelope::{RpcError, error_code};
use uniji_protocol::event::Event;
use uniji_protocol::permission::PermissionRequestedNotification;
use uniji_protocol::prompt::{ResourceLink, STOP_ERROR, StateUpdateNotification, media_uri};
use uniji_protocol::sequence::Seq;
use uniji_protocol::session::SessionId;
use uniji_server::file_links::Linked;
use uniji_server::question_id;
use uniji_server::source::claude_mcp_source;

use uniji_protocol::tool_call::{
    AskedOption, AskedQuestion, LoadedTool, ToolCallMeta, ToolCallRole, ToolCallSource,
    ToolCallStep,
};

use crate::map::{self, detail_diff};
use crate::media::{Segment, agent_link, media_id_for, split_images, unfinished_image_at};
use crate::wire::{
    AgentMessage, PermissionRequest, TimelineEntry, TimelineItem, TodoItem, ToolCall,
};

pub(crate) use uniji_server::transcript::END_TURN;
pub(crate) const CANCELLED: &str = "cancelled";
/// Paseo's `SYSTEM_ERROR_PREFIX` and the space its `appendSystemErrorTimelineMessage` adds.
const SYSTEM_ERROR_PREFIX: &str = "[System Error] ";
const CODE_PARAGRAPH_PREFIX: &str = "code: ";

/// Paseo's `formatTurnFailedMessage` joins the error, `code: <code>` when set,
/// then a diagnostic, with blank lines; the error and diagnostic may span
/// paragraphs, so the code is the first `code: ` paragraph after the first.
fn system_error(text: &str) -> ErrorBody {
    let mut paragraphs: Vec<&str> = text.split("\n\n").collect();
    let code_at = paragraphs
        .iter()
        .skip(1)
        .position(|paragraph| paragraph.starts_with(CODE_PARAGRAPH_PREFIX))
        .map(|at| at + 1);
    let code = code_at.map(|at| paragraphs.remove(at)[CODE_PARAGRAPH_PREFIX.len()..].to_string());
    ErrorBody {
        message: paragraphs.join("\n\n"),
        code,
        failure: None,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Streaming {
    Agent,
    Thought,
}

impl Streaming {
    fn session_update(self) -> &'static str {
        match self {
            Self::Agent => "agent_message",
            Self::Thought => "agent_thought",
        }
    }
}

/// What a non-empty reasoning item from Paseo is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ThoughtReading {
    Reasoning,
    ProgressUpdate,
}

#[derive(Debug)]
struct OpenText {
    entry: EntryId,
    kind: Streaming,
    turn_id: Option<String>,
    message_id: Option<String>,
}

/// Assistant text from an `![` that may yet close into an image, kept back
/// until the next chunk decides it: Paseo streams agent-written Markdown in pieces.
#[derive(Debug)]
struct Held {
    text: String,
    turn_id: Option<String>,
    message_id: Option<String>,
    at: u64,
}

pub(crate) use uniji_server::backend::Emitted;

/// What a person sent, kept by the `clientMessageId` Paseo records on the user
/// entry, because Paseo's own text appends upload paths and keeps no image.
#[derive(Debug, Clone, Default)]
pub(crate) struct Echo {
    pub text: String,
    pub links: Vec<ResourceLink>,
    pub sender: Option<uniji_server::sender::Sender>,
}

pub(crate) type Echoes = Arc<Mutex<HashMap<String, Echo>>>;

#[derive(Debug)]
pub(crate) struct Transcript {
    session_id: SessionId,
    cwd: Option<PathBuf>,
    home: Option<PathBuf>,
    entries: Vec<TranscriptEntry>,
    seq: Seq,
    turn: u64,
    turn_id: Option<String>,
    open_text: Option<OpenText>,
    held: Option<Held>,
    message_ids: HashSet<(&'static str, String)>,
    calls: HashMap<String, EntryId>,
    /// Calls a permission's subject named before any timeline row reported them.
    unreported_calls: HashSet<String>,
    terminals: HashMap<String, EntryId>,
    /// Each Claude `AskUserQuestion` call's `input.questions`, which its answered row may drop.
    asked: HashMap<String, Value>,
    plan: Option<(EntryId, String)>,
    turn_ids_seen: bool,
    /// A system-error row ended the running turn, which a seed then closes as failed.
    failure: Option<RpcError>,
    relative_logged: bool,
    media: HashMap<String, PathBuf>,
    /// Linked by path, but not found on this disk to be sized.
    unsized_media: Vec<(String, PathBuf)>,
    echoes: Echoes,
    provider: String,
    thoughts: ThoughtReading,
    next_thoughts: ThoughtReading,
    /// Counts within `paseo_epoch`: Paseo numbers a reloaded agent's timeline from 1 again.
    pub paseo_seq: u64,
    pub paseo_epoch: Option<String>,
}

struct Prompt<'a> {
    text: &'a str,
    message_id: Option<&'a str>,
    client_message_id: Option<&'a str>,
    sender: Option<uniji_server::sender::Sender>,
}

/// Paseo `agent-messages/envelope.ts` `projectAgentMessage`: another agent's message
/// arrives as an `agent_message` tool call whose id is the message's.
const AGENT_MESSAGE_CALL: &str = "paseo-agent-message:";

/// Paseo `paseo-tool-presentation/agent-message.ts` `EVENT_LABELS`.
fn agent_event_label(event: &str) -> &'static str {
    match event {
        "finished" => "Agent finished",
        "errored" => "Agent errored",
        "permission-required" => "Agent needs permission",
        "closed" => "Agent closed",
        _ => "Agent message",
    }
}

/// Paseo `paseo-tool-presentation/agent-message.ts` `LEGACY_NOTIFICATION_TOOL_NAMES`.
fn notification_event(tool: &str) -> Option<&'static str> {
    match tool {
        "agent_finished" => Some("finished"),
        "agent_errored" => Some("errored"),
        "agent_needs_permission" => Some("permission-required"),
        "agent_closed" => Some("closed"),
        _ => None,
    }
}

fn prompt_from_agent(call: &ToolCall) -> Option<Prompt<'_>> {
    let message = call.agent_message.as_ref()?;
    (message.event == AgentMessage::PROMPT).then(|| Prompt {
        text: &message.text,
        message_id: call.call_id.strip_prefix(AGENT_MESSAGE_CALL),
        client_message_id: None,
        sender: Some(uniji_server::sender::Sender {
            session_id: message.sender.id.clone(),
            title: message.sender.title.clone(),
        }),
    })
}

fn is_streamed_text(item: &TimelineItem) -> bool {
    matches!(
        item,
        TimelineItem::AssistantMessage { .. } | TimelineItem::Reasoning { .. }
    )
}

impl Transcript {
    pub(crate) fn new(session_id: SessionId, cwd: Option<PathBuf>) -> Self {
        Self {
            session_id,
            cwd,
            home: None,
            entries: Vec::new(),
            seq: 0,
            turn: 0,
            turn_id: None,
            open_text: None,
            held: None,
            message_ids: HashSet::new(),
            calls: HashMap::new(),
            unreported_calls: HashSet::new(),
            terminals: HashMap::new(),
            asked: HashMap::new(),
            plan: None,
            turn_ids_seen: false,
            failure: None,
            relative_logged: false,
            media: HashMap::new(),
            unsized_media: Vec::new(),
            echoes: Echoes::default(),
            provider: String::new(),
            thoughts: ThoughtReading::Reasoning,
            next_thoughts: ThoughtReading::Reasoning,
            paseo_seq: 0,
            paseo_epoch: None,
        }
    }

    #[must_use]
    pub(crate) fn with_echoes(mut self, echoes: Echoes) -> Self {
        self.echoes = echoes;
        self
    }

    #[must_use]
    pub(crate) fn with_home(mut self, home: Option<PathBuf>) -> Self {
        self.home = home;
        self
    }

    #[must_use]
    pub(crate) fn with_provider(mut self, provider: &str) -> Self {
        self.provider = provider.to_string();
        self
    }

    #[must_use]
    pub(crate) fn with_progress_updates(mut self, on: bool) -> Self {
        self.set_progress_updates(on);
        self
    }

    /// Paseo applies a thinking option changed mid-turn from the next turn on
    /// (`setThinkingOption`), so the open turn keeps its reading.
    pub(crate) fn set_progress_updates(&mut self, on: bool) {
        self.next_thoughts = if on {
            ThoughtReading::ProgressUpdate
        } else {
            ThoughtReading::Reasoning
        };
        if !self.turn_is_open() {
            self.thoughts = self.next_thoughts;
        }
    }

    /// A turn-less item from an agent that carries turn ids is a cancelled turn's
    /// leftover; folded, it would open a turn that nothing closes.
    fn leaked_after_cancel(&self, item: &TimelineItem, turn_id: Option<&str>) -> bool {
        if turn_id.is_some() || !self.turn_ids_seen {
            return false;
        }
        match item {
            _ if is_streamed_text(item) => true,
            TimelineItem::UserMessage { .. } => false,
            TimelineItem::ToolCall(call) if prompt_from_agent(call).is_some() => false,
            TimelineItem::ToolCall(call) => {
                !self.turn_is_open() && !self.calls.contains_key(&call.call_id)
            }
            _ => !self.turn_is_open(),
        }
    }

    /// Whether folding `item` ends the open turn with no turn event, as a new turn's id or prompt
    /// does, so the turn can be linked before it is closed.
    pub(crate) fn item_closes_turn(&self, item: &TimelineItem, turn_id: Option<&str>) -> bool {
        let system_error = matches!(item, TimelineItem::AssistantMessage { text, .. }
            if text.starts_with(SYSTEM_ERROR_PREFIX));
        if !self.turn_is_open() || system_error || self.leaked_after_cancel(item, turn_id) {
            return false;
        }
        if turn_id.is_some() && self.turn_id.is_some() && turn_id != self.turn_id.as_deref() {
            return true;
        }
        let prompts = match item {
            TimelineItem::UserMessage { .. } => true,
            TimelineItem::ToolCall(call) => prompt_from_agent(call).is_some(),
            _ => false,
        };
        let in_open_turn = turn_id.is_some() && turn_id == self.turn_id.as_deref();
        prompts && !in_open_turn
    }

    pub(crate) fn turn_is_open(&self) -> bool {
        self.entries
            .last()
            .is_some_and(|entry| !matches!(entry.body, EntryBody::TurnEnd(_)))
    }

    #[must_use]
    pub(crate) fn numbered_after(mut self, seq: Seq) -> Self {
        self.seq = seq;
        self
    }

    pub(crate) fn entries(&self) -> &[TranscriptEntry] {
        &self.entries
    }

    pub(crate) fn absolute(&self, path: &str) -> Option<PathBuf> {
        absolute(self.cwd.as_deref(), path)
    }

    /// is dropped rather than sent relative or made up.
    fn resolved(&mut self, path: &str) -> Option<PathBuf> {
        let absolute = self.absolute(path);
        if absolute.is_none() && !self.relative_logged {
            self.relative_logged = true;
            tracing::warn!(session = %self.session_id, path, "no working directory to resolve a relative path against; dropping its diff and location");
        }
        absolute
    }

    pub(crate) fn seq(&self) -> Seq {
        self.seq
    }

    pub(crate) fn linked(&self, id: &str) -> Option<&Path> {
        self.media.get(id).map(PathBuf::as_path)
    }

    pub(crate) fn linked_paths(&self) -> impl Iterator<Item = &Path> {
        self.media.values().map(PathBuf::as_path)
    }

    pub(crate) fn seed(&mut self, history: &[TimelineEntry], running: bool) {
        let mut recalled = HashSet::new();
        for entry in history {
            let at = millis(&entry.timestamp);
            self.apply(&entry.item, entry.turn_id.as_deref(), at);
            if let TimelineItem::ToolCall(call) = &entry.item
                && !recalled.contains(&call.call_id)
            {
                let call = self.read_as_asked(call);
                if self.recall_ask(&call, at) {
                    recalled.insert(call.call_id.clone());
                }
            }
            self.paseo_seq = self.paseo_seq.max(entry.seq_end);
        }
        if !running {
            self.close_open_turn(END_TURN, self.last_recorded_at());
        }
    }

    pub(crate) fn apply(
        &mut self,
        item: &TimelineItem,
        turn_id: Option<&str>,
        at: u64,
    ) -> Vec<Emitted> {
        let mut out = if self.continues_held(item, turn_id) {
            Vec::new()
        } else {
            self.release_held()
        };
        if let TimelineItem::AssistantMessage { text, .. } = item
            && let Some(message) = text.strip_prefix(SYSTEM_ERROR_PREFIX)
        {
            self.failure = Some(RpcError::new(error_code::INTERNAL_ERROR, message));
            out.push(self.push(EntryBody::Error(system_error(message)), at));
            return out;
        }
        if self.leaked_after_cancel(item, turn_id) {
            return out;
        }
        self.turn_ids_seen |= turn_id.is_some();
        let in_open_turn = turn_id.is_some() && turn_id == self.turn_id.as_deref();
        if turn_id.is_some() && self.turn_id.is_some() && turn_id != self.turn_id.as_deref() {
            out.extend(self.close_open_turn(END_TURN, at));
        }
        if turn_id.is_some() {
            self.turn_id = turn_id.map(str::to_string);
        }
        match item {
            TimelineItem::UserMessage {
                text,
                message_id,
                client_message_id,
            } => {
                let prompt = Prompt {
                    text,
                    message_id: message_id.as_deref(),
                    client_message_id: client_message_id.as_deref(),
                    sender: None,
                };
                out.extend(self.prompt(prompt, turn_id, in_open_turn, at));
            }
            TimelineItem::ToolCall(call) => match prompt_from_agent(call) {
                Some(prompt) => out.extend(self.prompt(prompt, turn_id, in_open_turn, at)),
                None => out.extend(self.tool_call(call, at)),
            },
            TimelineItem::AssistantMessage { text, message_id } => {
                let text = match self.held.take() {
                    Some(held) => held.text + text,
                    None => text.clone(),
                };
                let (ready, unfinished) = text.split_at(unfinished_image_at(&text));
                out.extend(self.agent_text(ready, turn_id, message_id.as_deref(), at));
                if !unfinished.is_empty() {
                    self.held = Some(Held {
                        text: unfinished.to_string(),
                        turn_id: turn_id.map(str::to_string),
                        message_id: message_id.clone(),
                        at,
                    });
                }
            }
            TimelineItem::Reasoning { text } => {
                let block = v2::ContentBlock::from(text.as_str());
                out.extend(self.stream(Streaming::Thought, block, turn_id, None, at));
            }
            TimelineItem::Todo { items } => out.extend(self.plan(items, at)),
            TimelineItem::Error { message } => out.push(self.record_error(message.clone(), at)),
            TimelineItem::Other => {}
        }
        out
    }

    fn prompt(
        &mut self,
        prompt: Prompt<'_>,
        turn_id: Option<&str>,
        in_open_turn: bool,
        at: u64,
    ) -> Vec<Emitted> {
        let Prompt {
            text,
            message_id,
            client_message_id,
            sender,
        } = prompt;
        let mut out = Vec::new();
        // A steer Paseo delivers carries the running turn's id.
        if !in_open_turn {
            out.extend(self.close_open_turn(END_TURN, at));
        }
        self.turn_id = turn_id.map(str::to_string);
        let echo = self.echo_of(client_message_id);
        let sender = sender.or_else(|| echo.as_ref().and_then(|echo| echo.sender.clone()));
        let (text, links) = match echo {
            Some(echo) => (echo.text, echo.links),
            None => (text.to_string(), Vec::new()),
        };
        let mut content = Vec::new();
        if !text.is_empty() || links.is_empty() {
            content.push(v2::ContentBlock::from(text.as_str()));
        }
        content.extend(links.iter().map(link_block));
        // Paseo's `messageId` is what `agent.rewind.request` names a prompt by.
        let message_id = message_id
            .or(client_message_id)
            .filter(|named| {
                ["user_message", "session_message"]
                    .iter()
                    .all(|kind| !self.message_ids.contains(&(*kind, (*named).to_string())))
            })
            .map_or_else(|| minted_message_id(self.next_id()), str::to_string);
        let message = v2::UserMessage::new(message_id).content(content);
        let body = EntryBody::prompt(message, sender.map(|sender| sender.session_id));
        out.push(self.push(body, at));
        out
    }

    fn agent_text(
        &mut self,
        text: &str,
        turn_id: Option<&str>,
        message_id: Option<&str>,
        at: u64,
    ) -> Vec<Emitted> {
        let mut out = Vec::new();
        for segment in split_images(text, self.cwd.as_deref(), self.home.as_deref()) {
            let block = match segment {
                Segment::Text(text) => v2::ContentBlock::from(text),
                Segment::Image { alt, path } => self.agent_image(&alt, &path),
            };
            out.extend(self.stream(Streaming::Agent, block, turn_id, message_id, at));
        }
        out
    }

    fn continues_held(&self, item: &TimelineItem, turn_id: Option<&str>) -> bool {
        let TimelineItem::AssistantMessage { text, message_id } = item else {
            return false;
        };
        self.held.as_ref().is_some_and(|held| {
            !text.starts_with(SYSTEM_ERROR_PREFIX)
                && held.turn_id.as_deref() == turn_id
                && (held.message_id.is_none()
                    || message_id.is_none()
                    || held.message_id == *message_id)
        })
    }

    fn release_held(&mut self) -> Vec<Emitted> {
        let Some(held) = self.held.take() else {
            return Vec::new();
        };
        let block = v2::ContentBlock::from(held.text.as_str());
        let turn_id = held.turn_id.as_deref();
        self.stream(
            Streaming::Agent,
            block,
            turn_id,
            held.message_id.as_deref(),
            held.at,
        )
        .into_iter()
        .collect()
    }

    pub(crate) fn record_error(&mut self, message: String, at: u64) -> Emitted {
        self.push(
            EntryBody::Error(ErrorBody {
                message,
                code: None,
                failure: None,
            }),
            at,
        )
    }

    /// Paseo records the failure as a system-error row too, usually first, so
    /// the error is recorded once whichever arrives.
    pub(crate) fn record_turn_failure(
        &mut self,
        error: &str,
        code: Option<&str>,
        at: u64,
    ) -> Vec<Emitted> {
        let mut out = Vec::new();
        let code = code.map(str::trim).filter(|code| !code.is_empty());
        if !self.holds_failure(error) {
            out.push(self.push(
                EntryBody::Error(ErrorBody {
                    message: error.to_string(),
                    code: code.map(str::to_string),
                    failure: None,
                }),
                at,
            ));
        }
        let before = self.failure.replace(RpcError {
            code: error_code::INTERNAL_ERROR,
            message: error.to_string(),
            data: code.map(|code| json!({"code": code})),
        });
        out.extend(self.close_open_turn(END_TURN, at));
        if self.failure.is_some() {
            self.failure = before;
        }
        out
    }

    /// Whether the running turn, or the one just closed, holds `error`'s
    /// `_sh.uniji/error`, read past the paragraphs Paseo's `formatTurnFailedMessage` appends.
    fn holds_failure(&self, error: &str) -> bool {
        let error = match error.trim() {
            "" => "Provider run failed",
            error => error,
        };
        let closed = usize::from(
            self.entries
                .last()
                .is_some_and(|entry| matches!(entry.body, EntryBody::TurnEnd(_))),
        );
        self.entries
            .iter()
            .rev()
            .skip(closed)
            .take_while(|entry| !matches!(entry.body, EntryBody::TurnEnd(_)))
            .any(|entry| {
                matches!(&entry.body, EntryBody::Error(held)
                    if held.message.strip_prefix(error)
                        .is_some_and(|rest| rest.is_empty() || rest.starts_with("\n\n")))
            })
    }

    pub(crate) fn close_open_turn(&mut self, stop_reason: &str, at: u64) -> Vec<Emitted> {
        let mut out = self.release_held();
        if !self.turn_is_open() {
            return out;
        }
        let error = self.failure.take().filter(|_| stop_reason == END_TURN);
        let stop_reason = if error.is_some() {
            STOP_ERROR
        } else {
            stop_reason
        };
        out.extend(self.cancel_open_calls(at));
        let pushed = self.push(
            EntryBody::TurnEnd(TurnEndBody {
                stop_reason: stop_reason.to_string(),
            }),
            at,
        );
        self.turn += 1;
        self.turn_id = None;
        self.thoughts = self.next_thoughts;
        let turn_end = Event::StateUpdate(StateUpdateNotification::turn_ended(
            self.session_id.clone(),
            stop_reason.to_string(),
            error,
        ));
        out.extend([pushed, (turn_end, None)]);
        out
    }

    fn cancel_open_calls(&mut self, at: u64) -> Vec<Emitted> {
        uniji_server::turn::cancel_open_calls(&self.entries)
            .into_iter()
            .filter_map(|(id, settled)| self.update(id, settled, at))
            .collect()
    }

    pub(crate) fn record_permission(
        &mut self,
        asked: &PermissionRequestedNotification,
        at: u64,
    ) -> Vec<Emitted> {
        let mut out = Vec::new();
        if let Some(call) = uniji_server::permission::subject_call(asked.subject.as_ref()) {
            let id = call.tool_call_id.to_string();
            let (known, held) = self.held_call(&id);
            if known.is_none() {
                self.unreported_calls.insert(id.clone());
            }
            let next = uniji_server::fold::updated_call(held, call);
            let (emitted, entry_id) = self.upsert(known, EntryBody::ToolCallUpdate(next), at);
            out.extend(emitted);
            self.calls.insert(id, entry_id);
        }
        out.push(self.push(uniji_server::permission::asked(asked, at), at));
        out
    }

    fn held_call(&self, tool_call_id: &str) -> (Option<EntryId>, v2::ToolCallUpdate) {
        let known = self.calls.get(tool_call_id).copied();
        let held = self
            .entries
            .iter()
            .rev()
            .find_map(|entry| match &entry.body {
                EntryBody::ToolCallUpdate(call) if Some(entry.id) == known => Some(call.clone()),
                _ => None,
            })
            .unwrap_or_else(|| v2::ToolCallUpdate::new(tool_call_id));
        (known, held)
    }

    pub(crate) fn resolve_permission(
        &mut self,
        permission_id: &str,
        outcome: &v2::RequestPermissionOutcome,
        at: u64,
    ) -> Vec<Emitted> {
        let Some((id, decided)) =
            self.entries.iter().rev().find_map(|entry| {
                uniji_server::permission::decided(entry, permission_id, outcome, at)
            })
        else {
            return Vec::new();
        };
        let ended = self.end_own_call(permission_id, &decided, outcome, at);
        let mut out: Vec<Emitted> = self.update(id, decided, at).into_iter().collect();
        out.extend(ended);
        out
    }

    /// Ends the subject's call when nothing else will: one named after the request, which
    /// names no call, or one Paseo's timeline has not reported. A row the timeline
    /// reports later patches the status again.
    fn end_own_call(
        &mut self,
        permission_id: &str,
        decided: &EntryBody,
        outcome: &v2::RequestPermissionOutcome,
        at: u64,
    ) -> Option<Emitted> {
        let EntryBody::Permission(body) = decided else {
            return None;
        };
        let call = uniji_server::permission::subject_call(body.subject.as_ref())?;
        let id = call.tool_call_id.to_string();
        let unreported = self.unreported_calls.remove(&id);
        let minted = uniji_server::permission::own_call(permission_id, body.subject.as_ref());
        if !unreported && minted.is_none() {
            return None;
        }
        let (known, held) = self.held_call(&id);
        let status = uniji_server::permission::minted_call_status(&body.options, outcome);
        self.update(known?, EntryBody::ToolCallUpdate(held.status(status)), at)
    }

    pub(crate) fn record_elicitation(&mut self, body: ElicitationBody, at: u64) -> Emitted {
        self.push(EntryBody::Elicitation(body), at)
    }

    pub(crate) fn resolve_elicitation(
        &mut self,
        elicitation_id: &ElicitationId,
        response: CreateElicitationResponse,
        at: u64,
    ) -> Option<Emitted> {
        let (id, mut body) = self
            .entries
            .iter()
            .rev()
            .find_map(|entry| match &entry.body {
                EntryBody::Elicitation(body) if &body.elicitation_id == elicitation_id => {
                    Some((entry.id, body.clone()))
                }
                _ => None,
            })?;
        body.response = Some(response);
        body.decided_at = Some(at);
        self.update(id, EntryBody::Elicitation(body), at)
    }

    /// The `_sh.uniji/elicitation` or `_sh.uniji/permission` a settled call was asked through, which
    /// Paseo's timeline does not keep.
    fn recall_ask(&mut self, call: &ToolCall, at: u64) -> bool {
        if self.provider != "claude" {
            return false;
        }
        let body = match recalled_question(&self.session_id, call, at) {
            Some(question) => EntryBody::Elicitation(question),
            None => match self.recalled_refusal(call, at) {
                Some(refusal) => EntryBody::Permission(refusal),
                None => return false,
            },
        };
        self.push(body, at);
        true
    }

    fn recalled_refusal(&self, call: &ToolCall, at: u64) -> Option<PermissionBody> {
        if call.status != "failed"
            || matches!(call.name.as_str(), "AskUserQuestion" | "ExitPlanMode")
            || !refusal_text(call).is_some_and(is_permission_refusal)
        {
            return None;
        }
        let request = PermissionRequest {
            id: format!("permission-{}", call.call_id),
            name: call.name.clone(),
            kind: "tool".into(),
            input: None,
            metadata: Some(json!({ "toolUseId": call.call_id })),
            title: None,
            description: None,
            detail: Some(call.detail.clone()),
            actions: Vec::new(),
        };
        let asked = map::permission(&self.session_id, &request, self.cwd.as_deref());
        Some(PermissionBody {
            permission_id: asked.permission_id,
            title: asked.title,
            description: asked.description,
            subject: asked.subject,
            options: asked.options,
            outcome: Some(v2::RequestPermissionOutcome::Selected(
                v2::SelectedPermissionOutcome::new(map::DENY),
            )),
            requested_at: at,
            decided_at: Some(at),
            meta: None,
        })
    }

    /// Continues the open message or thought only while it is the last entry,
    /// so a chunk never lands above something recorded after it.
    fn stream(
        &mut self,
        kind: Streaming,
        block: v2::ContentBlock,
        turn_id: Option<&str>,
        message_id: Option<&str>,
        at: u64,
    ) -> Option<Emitted> {
        let continues = self.open_text.as_ref().is_some_and(|open| {
            open.kind == kind
                && open.turn_id.as_deref() == turn_id
                && (open.message_id.is_none()
                    || message_id.is_none()
                    || open.message_id.as_deref() == message_id)
                && self
                    .entries
                    .last()
                    .is_some_and(|last| last.id == open.entry)
        });
        if continues {
            let entry = self.open_text.as_ref().map_or(0, |open| open.entry);
            return self.append(entry, &block, at);
        }
        let id = self.next_id();
        let open = OpenText {
            entry: id,
            kind,
            turn_id: turn_id.map(str::to_string),
            message_id: message_id.map(str::to_string),
        };
        let message_id = message_id
            .filter(|named| {
                !self
                    .message_ids
                    .contains(&(kind.session_update(), (*named).to_string()))
            })
            .map_or_else(|| minted_message_id(id), str::to_string);
        let body = match kind {
            Streaming::Agent => {
                EntryBody::AgentMessage(v2::AgentMessage::new(message_id).content(vec![block]))
            }
            Streaming::Thought => {
                let thought = v2::AgentThought::new(message_id).content(vec![block]);
                EntryBody::AgentThought(if self.thoughts == ThoughtReading::ProgressUpdate {
                    thought.meta(
                        json!({"sh.uniji/message": {"progressUpdate": true}})
                            .as_object()
                            .cloned(),
                    )
                } else {
                    thought
                })
            }
        };
        let emitted = self.push(body, at);
        self.open_text = Some(open);
        Some(emitted)
    }

    fn echo_of(&self, client_message_id: Option<&str>) -> Option<Echo> {
        let echoes = self
            .echoes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        echoes.get(client_message_id?).cloned()
    }

    fn agent_image(&mut self, alt: &str, path: &Path) -> v2::ContentBlock {
        let id = media_id_for(path);
        let link = agent_link(&id, alt, path);
        if link.size.is_none() {
            self.unsized_media.push((id.clone(), path.to_path_buf()));
        }
        self.media.insert(id, path.to_path_buf());
        link_block(&link)
    }

    pub(crate) fn take_unsized_media(&mut self) -> Vec<(String, PathBuf)> {
        std::mem::take(&mut self.unsized_media)
    }

    /// Gives every link to media `id` still without a size the one read elsewhere.
    pub(crate) fn sized(
        &mut self,
        id: &str,
        size: u64,
        dimensions: Option<(u32, u32)>,
        at: u64,
    ) -> Vec<Emitted> {
        let uri = media_uri(id);
        let mut sized = Vec::new();
        for entry in &self.entries {
            let Ok(mut body) = serde_json::to_value(&entry.body) else {
                continue;
            };
            if size_links(&mut body, &uri, size, dimensions)
                && let Ok(body) = serde_json::from_value::<EntryBody>(body)
            {
                sized.push((entry.id, body));
            }
        }
        sized
            .into_iter()
            .filter_map(|(entry, body)| self.update(entry, body, at))
            .collect()
    }

    /// Sets the links the open turn gained on each entry still as it was read.
    pub(crate) fn link(&mut self, linked: &[Linked], at: u64) -> Vec<Emitted> {
        let mut out = Vec::new();
        for linked in linked {
            let body = self
                .entries
                .iter()
                .rev()
                .find(|entry| entry.id == linked.entry)
                .and_then(|entry| linked.applies_to(entry));
            out.extend(body.and_then(|body| self.update(linked.entry, body, at)));
        }
        out
    }

    /// Gives entries folded again the links kept from the turns they were linked in.
    pub(crate) fn relink(&mut self, kept: &[Linked], at: u64) -> Vec<Emitted> {
        uniji_server::file_links::relinked(&self.entries, kept)
            .into_iter()
            .filter_map(|(id, body)| self.update(id, body, at))
            .collect()
    }

    pub(crate) fn turns_ended(&self) -> usize {
        self.entries
            .iter()
            .filter(|entry| matches!(entry.body, EntryBody::TurnEnd(_)))
            .count()
    }

    /// One entry per `toolCallId`: Paseo re-sends a call whole, so a known one
    /// is patched with what changed, and with nothing when nothing did.
    fn tool_call(&mut self, call: &ToolCall, at: u64) -> Vec<Emitted> {
        let call = &self.read_as_asked(call);
        let mut out = Vec::new();
        let terminal_would_reopen = !self.turn_is_open()
            && self.calls.contains_key(&call.call_id)
            && !self.terminals.contains_key(&call.call_id);
        if let Some(terminal) = shell_terminal(call)
            && !terminal_would_reopen
        {
            let known = self.terminals.get(&call.call_id).copied();
            let (emitted, id) = self.upsert(known, EntryBody::TerminalUpdate(terminal), at);
            out.extend(emitted);
            self.terminals.insert(call.call_id.clone(), id);
        }
        let known = self.calls.get(&call.call_id).copied();
        let steps = sub_agent_steps(&self.provider, &call.detail);
        let mut update = self.tool_call_update(call, steps.is_some());
        let told = ToolCallMeta {
            source: call_source(&self.provider, call),
            role: call_role(&self.provider, call),
            steps,
            ..call_field(call)
        };
        if told != ToolCallMeta::default() {
            let mut meta = None;
            uniji_protocol::meta::put(&mut meta, uniji_protocol::meta::key::TOOL_CALL, &told);
            update = update.meta(meta);
        }
        let (emitted, id) = self.upsert(known, EntryBody::ToolCallUpdate(update), at);
        out.extend(emitted);
        self.calls.insert(call.call_id.clone(), id);
        self.unreported_calls.remove(&call.call_id);
        out
    }

    /// Paseo 0.20 settles an answered Claude question as a `plain_text` row without its input, given
    /// back here.
    fn read_as_asked<'c>(&mut self, call: &'c ToolCall) -> Cow<'c, ToolCall> {
        if !self.is_question(call) {
            return Cow::Borrowed(call);
        }
        if let Some(questions) = call.detail.pointer("/input/questions") {
            self.asked.insert(call.call_id.clone(), questions.clone());
        }
        let Some(questions) = (detail_type(call) == "plain_text")
            .then(|| self.asked.get(&call.call_id))
            .flatten()
        else {
            return Cow::Borrowed(call);
        };
        let mut read = call.clone();
        read.detail["input"] = json!({ "questions": questions });
        Cow::Owned(read)
    }

    fn is_question(&self, call: &ToolCall) -> bool {
        self.provider == "claude" && call.name == "AskUserQuestion"
    }

    fn upsert(
        &mut self,
        known: Option<EntryId>,
        body: EntryBody,
        at: u64,
    ) -> (Option<Emitted>, EntryId) {
        match known {
            Some(id) => (self.update(id, body, at), id),
            None => (Some(self.push(body, at)), self.last_id()),
        }
    }

    fn tool_call_update(&mut self, call: &ToolCall, log_read_as_steps: bool) -> v2::ToolCallUpdate {
        let detail = &call.detail;
        let path = text_field(detail, "filePath");
        let or_name = |key: &str| text_field(detail, key).unwrap_or(&call.name).to_string();
        let on_path = |verb: &str| format!("{verb} {}", path.unwrap_or_default());
        let detail_type = detail_type(call);
        let (title, kind, mut output) = match detail_type {
            "shell" => (or_name("command"), v2::ToolKind::Execute, Vec::new()),
            "read" => (
                on_path("Read") + &read_range(detail),
                v2::ToolKind::Read,
                read_text(detail),
            ),
            "edit" => (on_path("Edit"), v2::ToolKind::Edit, Vec::new()),
            "write" => (on_path("Write"), v2::ToolKind::Edit, Vec::new()),
            "search" => (
                search_title(detail, &call.name),
                v2::ToolKind::Search,
                search_text(detail),
            ),
            "fetch" => (
                fetch_title(detail, &call.name),
                v2::ToolKind::Fetch,
                fetch_text(detail),
            ),
            "sub_agent" => (
                sub_agent_title(call),
                v2::ToolKind::Think,
                if log_read_as_steps {
                    Vec::new()
                } else {
                    owned(detail, "log")
                },
            ),
            "plan" => (
                if plan_approval(call) == Some(true) {
                    "Exited Plan Mode"
                } else {
                    "Approve Plan"
                }
                .to_string(),
                v2::ToolKind::SwitchMode,
                owned(detail, "text"),
            ),
            "plain_text" if self.is_question(call) && detail.get("input").is_some() => (
                unknown_title(&self.provider, call),
                v2::ToolKind::Other,
                owned(detail, "text"),
            ),
            "plain_text" => {
                let (title, text) = plain_text(call);
                (title, v2::ToolKind::Other, text)
            }
            "unknown" => (
                unknown_title(&self.provider, call),
                v2::ToolKind::Other,
                unknown_output(detail)
                    .and_then(output_text)
                    .into_iter()
                    .collect(),
            ),
            _ => (call.name.clone(), v2::ToolKind::Other, Vec::new()),
        };
        let is_shell = kind == v2::ToolKind::Execute;
        let is_read = kind == v2::ToolKind::Read;
        if !is_shell {
            output.extend(error_text(call));
        }
        let path = path.and_then(|path| self.resolved(path));
        // One item: a client reads adjacent text items as one streamed text.
        let mut content: Vec<v2::ToolCallContent> = (!output.is_empty())
            .then(|| v2::ToolCallContent::from(output.join("\n").as_str()))
            .into_iter()
            .collect();
        if is_shell {
            content.push(v2::Terminal::new(call.call_id.as_str()).into());
        }
        content.extend(
            path.as_deref()
                .and_then(|path| detail_diff(detail, path))
                .map(v2::ToolCallContent::from),
        );
        let mut update = v2::ToolCallUpdate::new(call.call_id.as_str())
            .name(call.name.clone())
            .title(agent_title(call).unwrap_or(title))
            .kind(agent_kind(call).unwrap_or(kind));
        update = update.status(if plan_approval(call) == Some(false) {
            v2::ToolCallStatus::Failed
        } else {
            tool_status(&call.status)
        });
        if !content.is_empty() {
            update = update.content(content);
        }
        if let Some(path) = path {
            let line = is_read.then(|| line_field(detail, "offset")).flatten();
            update = update.locations(vec![v2::ToolCallLocation::new(path).line(line)]);
        }
        self.with_raw(update, call)
    }

    fn with_raw(&self, mut update: v2::ToolCallUpdate, call: &ToolCall) -> v2::ToolCallUpdate {
        let detail = &call.detail;
        let said = match detail_type(call) {
            "unknown" => unknown_output(detail),
            "plain_text" if self.is_question(call) => detail.get("text"),
            _ => None,
        };
        if (detail_type(call) == "unknown" || said.is_some())
            && let Some(input) = detail.get("input").filter(|input| !input.is_null())
        {
            update = update.raw_input(input.clone());
        }
        if let Some(said) = said {
            update = update.raw_output(said.clone());
        }
        update
    }

    /// The session's one plan.
    /// Paseo's todos carry no id, so each revision patches it.
    fn plan(&mut self, items: &[TodoItem], at: u64) -> Option<Emitted> {
        let entries = items.iter().map(plan_entry).collect();
        if let Some((id, plan_id)) = self.plan.clone() {
            return self.update(id, plan_body(plan_id, entries), at);
        }
        let id = self.next_id();
        let plan_id = format!("plan-{id}");
        let emitted = self.push(plan_body(plan_id.clone(), entries), at);
        self.plan = Some((id, plan_id));
        Some(emitted)
    }

    fn push(&mut self, body: EntryBody, at: u64) -> Emitted {
        if let Some(("messageId", message_id)) = body.acp_id() {
            self.message_ids.insert((body.session_update(), message_id));
        }
        let entry = TranscriptEntry {
            id: self.next_id(),
            turn: self.turn,
            recorded_at: at,
            updated_at: 0,
            body,
        };
        self.entries.push(entry.clone());
        self.open_text = None;
        self.seq += 1;
        let event = Event::TranscriptEntry(TranscriptEntryNotification {
            session_id: self.session_id.clone(),
            entry,
        });
        (event, Some(self.seq))
    }

    fn append(&mut self, id: EntryId, block: &v2::ContentBlock, at: u64) -> Option<Emitted> {
        let chunk = serde_json::to_value(block)
            .inspect_err(|error| tracing::warn!(%error, "dropping an unencodable chunk"))
            .ok()?;
        let entry = self.entries.iter_mut().rev().find(|entry| entry.id == id)?;
        let target = entry
            .body
            .grow(&chunk)
            .inspect_err(|error| tracing::warn!(%error, "dropping a chunk"))
            .ok()?;
        entry.updated_at = at;
        self.seq += 1;
        let event = Event::TranscriptAppend(TranscriptAppendNotification {
            session_id: self.session_id.clone(),
            entry_id: id,
            target,
            content: chunk,
            at,
        });
        Some((event, Some(self.seq)))
    }

    fn update(&mut self, id: EntryId, next: EntryBody, at: u64) -> Option<Emitted> {
        let entry = self.entries.iter_mut().rev().find(|entry| entry.id == id)?;
        let patch = BodyPatch::between(&entry.body, &next)?;
        entry.body = next;
        entry.updated_at = at;
        self.seq += 1;
        let event = Event::TranscriptUpdate(TranscriptUpdateNotification {
            session_id: self.session_id.clone(),
            entry_id: id,
            body: patch,
            at,
        });
        Some((event, Some(self.seq)))
    }

    fn next_id(&self) -> EntryId {
        self.last_id() + 1
    }

    fn last_id(&self) -> EntryId {
        self.entries.last().map_or(0, |entry| entry.id)
    }

    fn last_recorded_at(&self) -> u64 {
        self.entries
            .last()
            .map_or(0, |entry| entry.updated_at.max(entry.recorded_at))
    }
}

pub(crate) fn headline(history: &[TimelineEntry]) -> Option<String> {
    let mut transcript = Transcript::new(SessionId::new(), None);
    transcript.relative_logged = true;
    transcript.seed(history, false);
    uniji_server::headline::headline(transcript.entries())
}

impl Transcript {
    /// Where `message_id` falls among the fold's prompts, which [`is_prompt`]
    /// rows of the timeline produce one each, in order.
    pub(crate) fn prompt_ordinal(&self, message_id: &str) -> Option<usize> {
        self.entries
            .iter()
            .filter_map(|entry| entry.body.prompt_message_id())
            .position(|id| id.to_string() == message_id)
    }
}

pub(crate) fn is_prompt(item: &TimelineItem) -> bool {
    match item {
        TimelineItem::UserMessage { .. } => true,
        TimelineItem::ToolCall(call) => prompt_from_agent(call).is_some(),
        _ => false,
    }
}

pub(crate) fn absolute(cwd: Option<&Path>, path: &str) -> Option<PathBuf> {
    uniji_server::agent_path::absolute(Path::new(path), cwd)
}

fn minted_message_id(entry_id: EntryId) -> String {
    format!("msg-{entry_id}")
}

/// Whether any `resource_link` to `uri` without a size, anywhere in `value`, was given one.
fn size_links(value: &mut Value, uri: &str, size: u64, dimensions: Option<(u32, u32)>) -> bool {
    match value {
        Value::Object(object)
            if object.get("type").and_then(Value::as_str) == Some("resource_link")
                && object.get("uri").and_then(Value::as_str) == Some(uri)
                && object.get("size").is_none_or(Value::is_null) =>
        {
            object.insert("size".into(), Value::from(size));
            if let Some((width, height)) = dimensions {
                let meta = object.entry("_meta").or_insert_with(|| json!({}));
                meta["sh.uniji/media"]["width"] = Value::from(width);
                meta["sh.uniji/media"]["height"] = Value::from(height);
            }
            true
        }
        Value::Object(object) => object
            .values_mut()
            .map(|member| size_links(member, uri, size, dimensions))
            .fold(false, BitOr::bitor),
        Value::Array(items) => items
            .iter_mut()
            .map(|item| size_links(item, uri, size, dimensions))
            .fold(false, BitOr::bitor),
        _ => false,
    }
}

fn link_block(link: &ResourceLink) -> v2::ContentBlock {
    v2::ContentBlock::ResourceLink(
        lift_v1(link)
            .unwrap_or_else(|_| v2::ResourceLink::new(link.name.clone(), link.uri.clone())),
    )
}

fn tool_status(status: &str) -> v2::ToolCallStatus {
    match status {
        "running" => v2::ToolCallStatus::InProgress,
        "completed" => v2::ToolCallStatus::Completed,
        "failed" => v2::ToolCallStatus::Failed,
        "canceled" => v2::ToolCallStatus::Cancelled,
        other => v2::ToolCallStatus::Other(other.to_owned()),
    }
}

/// A refused `ExitPlanMode` can arrive as an `unknown` detail.
fn detail_type(call: &ToolCall) -> &str {
    match text_field(&call.detail, "type").unwrap_or_default() {
        "unknown" if call.name == "ExitPlanMode" => "plan",
        other => other,
    }
}

fn agent_title(call: &ToolCall) -> Option<String> {
    let title = call.metadata.as_ref()?.title.as_deref()?;
    (!title.is_empty()).then(|| title.to_owned())
}

fn agent_kind(call: &ToolCall) -> Option<v2::ToolKind> {
    let kind = call.metadata.as_ref()?.kind.as_deref()?;
    if kind.is_empty() {
        return None;
    }
    serde_json::from_value(Value::String(kind.to_owned())).ok()
}

/// Paseo can mark a refused plan `completed`, `providers/claude/tool-call-mapper.ts`.
fn plan_approval(call: &ToolCall) -> Option<bool> {
    call.metadata.as_ref()?.approved
}

fn plan_entry(item: &TodoItem) -> v2::PlanEntry {
    let status = match item.status.as_deref() {
        Some("in_progress") => v2::PlanEntryStatus::InProgress,
        Some("completed") => v2::PlanEntryStatus::Completed,
        _ if item.completed => v2::PlanEntryStatus::Completed,
        _ => v2::PlanEntryStatus::Pending,
    };
    v2::PlanEntry::new(item.text.clone(), v2::PlanEntryPriority::Medium, status)
}

fn plan_body(plan_id: String, entries: Vec<v2::PlanEntry>) -> EntryBody {
    EntryBody::PlanUpdate(v2::PlanUpdate::new(v2::PlanUpdateContent::Items(
        v2::PlanItems::new(plan_id, entries),
    )))
}

pub(crate) fn millis(timestamp: &str) -> u64 {
    uniji_server::time::millis(timestamp).unwrap_or(0)
}

fn shell_terminal(call: &ToolCall) -> Option<v2::TerminalUpdate> {
    let detail = &call.detail;
    if text_field(detail, "type") != Some("shell") {
        return None;
    }
    let mut terminal = v2::TerminalUpdate::new(call.call_id.as_str());
    if let Some(command) = text_field(detail, "command") {
        terminal = terminal.command(command.to_string());
    }
    if let Some(cwd) = text_field(detail, "cwd") {
        terminal = terminal.cwd(v2::AbsolutePath::new(PathBuf::from(cwd)));
    }
    let output = owned(detail, "output")
        .into_iter()
        .chain(error_text(call))
        .reduce(|mut text, error| {
            if !text.ends_with('\n') {
                text.push('\n');
            }
            text + &error
        });
    if let Some(output) = output {
        let data = data_encoding::BASE64.encode(output.as_bytes());
        terminal = terminal.output(v2::TerminalOutput::new(data));
    }
    if call.status != "running" {
        let code = detail.get("exitCode").and_then(Value::as_i64);
        terminal = terminal.exit_status(v2::TerminalExitStatus::new().exit_code(code));
    }
    Some(terminal)
}

/// Claude's failures arrive as its `tool_result` block, whose `content` is the text.
fn error_text(call: &ToolCall) -> Option<String> {
    let error = call.error.as_ref().filter(|error| !error.is_null())?;
    Some(match error {
        Value::String(text) => text.clone(),
        other => text_field(other, "content").map_or_else(|| other.to_string(), str::to_string),
    })
}

/// ACP's reference adapter's suffix, `claude-agent-acp` `reporters/read.js`.
fn read_range(detail: &Value) -> String {
    match (line_field(detail, "offset"), read_limit(detail)) {
        (offset, Some(limit)) => {
            let start = offset.unwrap_or(1);
            format!(" ({start} - {})", start + limit - 1)
        }
        (Some(offset), None) => format!(" (from line {offset})"),
        _ => String::new(),
    }
}

fn read_limit(detail: &Value) -> Option<u32> {
    line_field(detail, "limit")
}

/// Counted from the text returned, since `limit` is only a maximum.
fn last_line_read(call: &ToolCall) -> Option<u32> {
    let detail = &call.detail;
    let start = line_field(detail, "offset");
    if call.status != "completed" || (start.is_none() && read_limit(detail).is_none()) {
        return None;
    }
    let lines = read_text(detail).first()?.lines().count();
    let lines = u32::try_from(lines).ok().filter(|lines| *lines > 0)?;
    start.unwrap_or(1).checked_add(lines - 1)
}

/// Paseo stands this in for an image result (`providers/claude/agent.ts`), so it is not the file.
const IMAGE_PLACEHOLDER: &str = "[image]";

const IMAGE_EXTENSIONS: [&str; 5] = ["png", "jpg", "jpeg", "gif", "webp"];

fn read_text(detail: &Value) -> Vec<String> {
    let mut text = owned(detail, "content");
    let is_image = text_field(detail, "filePath")
        .and_then(|path| Path::new(path).extension()?.to_str())
        .is_some_and(|ext| {
            IMAGE_EXTENSIONS
                .iter()
                .any(|image| ext.eq_ignore_ascii_case(image))
        });
    if is_image {
        text.retain(|text| text != IMAGE_PLACEHOLDER);
    }
    text
}

/// ACP's reference adapter's titles, `claude-agent-acp` `reporters/search.js` and `web.js`.
fn search_title(detail: &Value, name: &str) -> String {
    let Some(query) = text_field(detail, "query") else {
        return name.to_string();
    };
    match text_field(detail, "toolName") {
        Some("grep") => format!("grep \"{query}\""),
        Some("glob") => format!("Find {query}"),
        Some("web_search") => format!("Search \"{query}\""),
        _ => query.to_string(),
    }
}

fn search_text(detail: &Value) -> Vec<String> {
    let content = owned(detail, "content");
    if !content.is_empty() {
        return content;
    }
    let strings = |key: &str| {
        detail
            .get(key)
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(str::to_string)
            .collect::<Vec<_>>()
    };
    let hits = detail
        .get("webResults")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|hit| {
            Some(format!(
                "{} ({})",
                text_field(hit, "title")?,
                text_field(hit, "url")?
            ))
        });
    let mut lines: Vec<String> = strings("filePaths")
        .into_iter()
        .chain(hits)
        .chain(strings("annotations"))
        .collect();
    if lines.is_empty() {
        return Vec::new();
    }
    if detail.get("truncated").and_then(Value::as_bool) == Some(true) {
        lines.push("(Results are truncated.)".to_string());
    }
    vec![lines.join("\n")]
}

/// ACP's reference adapter's title, `claude-agent-acp` `reporters/web.js`.
fn fetch_title(detail: &Value, name: &str) -> String {
    text_field(detail, "url").map_or_else(|| name.to_string(), |url| format!("Fetch {url}"))
}

fn call_field(call: &ToolCall) -> ToolCallMeta {
    let said = |key: &str| {
        let text = text_field(&call.detail, key).filter(|text| !text.is_empty());
        text.map(str::to_string)
    };
    let mut told = ToolCallMeta::default();
    match text_field(&call.detail, "type") {
        Some("read") => told.last_line = last_line_read(call).map(u64::from),
        Some("search") => told.query = said("query"),
        Some("fetch") => told.url = said("url"),
        _ => {}
    }
    told
}

/// The prompt stands in until the answer replaces it, as in `claude-agent-acp` `reporters/web.js`.
fn fetch_text(detail: &Value) -> Vec<String> {
    let result = owned(detail, "result");
    if result.is_empty() {
        owned(detail, "prompt")
    } else {
        result
    }
}

fn plain_text(call: &ToolCall) -> (String, Vec<String>) {
    let detail = &call.detail;
    if let Some(message) = &call.agent_message {
        return (
            format!(
                "{}: {}",
                agent_event_label(&message.event),
                message.sender_name()
            ),
            vec![message.text.clone()],
        );
    }
    let label = text_field(detail, "label").unwrap_or(&call.name);
    if let Some(event) = notification_event(&call.name) {
        return (
            format!("{}: {label}", agent_event_label(event)),
            owned(detail, "text"),
        );
    }
    match call.name.as_str() {
        "Skill" => (format!("Load skill: {label}"), Vec::new()),
        "task_notification" => {
            let envelope = text_field(detail, "text");
            // Paseo prefers a system record's JSON `summary`, which is not escaped, over the envelope's
            // (`task-notification-tool-call.ts` `parseTaskNotificationFromSystemRecord`).
            let title = if envelope.and_then(|text| tagged(text, "summary")) == Some(label) {
                unescape_xml(label)
            } else {
                label.to_string()
            };
            let body = envelope
                .and_then(|text| tagged(text, "result").or_else(|| tagged(text, "event")))
                .map(unescape_xml);
            (title, body.into_iter().collect())
        }
        _ => (label.to_string(), owned(detail, "text")),
    }
}

/// another provider's log also holds lines that are not tool calls, such as Codex's `[Assistant] …`.
fn sub_agent_steps(provider: &str, detail: &Value) -> Option<Vec<ToolCallStep>> {
    if provider != "claude" || text_field(detail, "type") != Some("sub_agent") {
        return None;
    }
    let log = text_field(detail, "log").filter(|log| !log.is_empty())?;
    log.split('\n')
        .map(|line| sub_agent_step(provider, line))
        .collect()
}

fn sub_agent_title(call: &ToolCall) -> String {
    text_field(&call.detail, "description")
        .or_else(|| text_field(&call.detail, "subAgentType"))
        .unwrap_or(&call.name)
        .to_string()
}

fn sub_agent_step(provider: &str, line: &str) -> Option<ToolCallStep> {
    let (name, rest) = line.strip_prefix('[')?.split_once(']')?;
    let title = match rest {
        "" => None,
        _ => Some(rest.strip_prefix(' ')?).filter(|title| !title.is_empty()),
    };
    if name.is_empty() {
        return None;
    }
    Some(ToolCallStep {
        title: title.map(str::to_string),
        source: (!hides_an_mcp_origin(name)).then(|| match (name, title) {
            ("Skill", Some(skill)) => ToolCallSource::Skill {
                name: skill.to_string(),
            },
            _ => mcp_source(provider, name).unwrap_or(ToolCallSource::Builtin {}),
        }),
        ..ToolCallStep::new(name, step_kind(name))
    })
}

fn step_kind(name: &str) -> v2::ToolKind {
    match name {
        "Bash" => v2::ToolKind::Execute,
        "Read" => v2::ToolKind::Read,
        "Edit" | "MultiEdit" | "Write" | "NotebookEdit" => v2::ToolKind::Edit,
        "Grep" | "Glob" | "WebSearch" => v2::ToolKind::Search,
        "WebFetch" => v2::ToolKind::Fetch,
        "Agent" | "Task" => v2::ToolKind::Think,
        _ => v2::ToolKind::Other,
    }
}

fn call_source(provider: &str, call: &ToolCall) -> Option<ToolCallSource> {
    let detail = &call.detail;
    match text_field(detail, "type") {
        Some("sub_agent") => Some(ToolCallSource::Agent {
            agent_type: text_field(detail, "subAgentType").map(str::to_string),
        }),
        Some("plain_text") if call.name == "Skill" => {
            text_field(detail, "label").map(|name| ToolCallSource::Skill {
                name: name.to_string(),
            })
        }
        _ => mcp_source(provider, &call.name).or_else(|| {
            (matches!(provider, "claude" | "codex")
                && !is_notice(call)
                && !hides_an_mcp_origin(&call.name))
            .then_some(ToolCallSource::Builtin {})
        }),
    }
}

/// Paseo renames any `*speak` tool to `speak` (`tool-name-normalization.ts` `isSpeakToolName`), and
/// names a denied MCP approval after its request (`codex-app-server-agent.ts` `emitDeniedToolCallTimelineEvent`).
fn hides_an_mcp_origin(name: &str) -> bool {
    matches!(name, "speak" | "CodexMcpElicitation")
}

/// Paseo's synthetic row, `providers/claude/task-notification-tool-call.ts`.
fn is_notice(call: &ToolCall) -> bool {
    call.metadata
        .as_ref()
        .and_then(|metadata| metadata.source.as_deref())
        == Some("claude_task_notification")
}

fn call_role(provider: &str, call: &ToolCall) -> Option<ToolCallRole> {
    match (provider, call.name.as_str()) {
        ("claude", "AskUserQuestion") => Some(question_role(call)),
        ("codex", "request_user_input" | "request_user_input_async") => {
            Some(ToolCallRole::Question {
                questions: Vec::new(),
                declined: None,
            })
        }
        _ if is_notice(call) => Some(ToolCallRole::TaskReport {
            origin: call
                .metadata
                .as_ref()
                .and_then(|metadata| metadata.tool_use_id.clone()),
        }),
        _ => tool_search(provider, call).map(|search| match search.found {
            Found::Matched(matches) => ToolCallRole::ToolSearch {
                matches: u64::try_from(matches).ok(),
                loaded: None,
            },
            Found::Picked(loaded) => ToolCallRole::ToolSearch {
                matches: None,
                loaded: Some(loaded),
            },
        }),
    }
}

/// Claude Code's `AskUserQuestion` result text, matched verbatim.
const ANSWERED: [&str; 2] = ["Your questions have been answered: ", "The user answered: "];
const NOT_ANSWERED: &str = "The user did not answer the questions.";
/// Claude Code's refusal, then the deny messages Paseo's question card sends.
const REFUSED: [&str; 4] = [
    "The user doesn't want to proceed",
    "The user answered with a message instead of approving",
    "Dismissed by user",
    "Cancelled by user",
];

/// Paseo passes Claude's result through as text, so the answers are read off it
/// against the questions asked.
fn question_role(call: &ToolCall) -> ToolCallRole {
    let output = unknown_output(&call.detail).and_then(Value::as_str);
    let declined = is_declined(call, output);
    let mut questions = asked_questions(call);
    if !declined {
        let asked: Vec<&str> = questions
            .iter()
            .map(|asked| asked.question.as_str())
            .collect();
        let answers = read_answers(call, &asked);
        for (asked, answer) in questions.iter_mut().zip(answers.unwrap_or_default()) {
            asked.answer = answer;
        }
    }
    ToolCallRole::Question {
        questions,
        declined: declined.then_some(true),
    }
}

fn asked_questions(call: &ToolCall) -> Vec<AskedQuestion> {
    let items = call.detail.pointer("/input/questions");
    items
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(asked_question)
        .collect()
}

fn asked_question(item: &Value) -> Option<AskedQuestion> {
    let said = |of: &Value, name: &str| text_field(of, name).map(str::to_string);
    let options = item.get("options").and_then(Value::as_array);
    Some(AskedQuestion {
        question: said(item, "question")?,
        header: said(item, "header"),
        options: options
            .into_iter()
            .flatten()
            .filter_map(|option| {
                Some(AskedOption {
                    label: said(option, "label")?,
                    description: said(option, "description"),
                })
            })
            .collect(),
        multi_select: (item.get("multiSelect") == Some(&Value::Bool(true))).then_some(true),
        answer: None,
    })
}

fn is_declined(call: &ToolCall, output: Option<&str>) -> bool {
    match call.status.as_str() {
        "failed" => error_text(call)
            .is_some_and(|error| REFUSED.iter().any(|refusal| error.starts_with(refusal))),
        "completed" => output == Some(NOT_ANSWERED),
        _ => false,
    }
}

fn read_answers(call: &ToolCall, asked: &[&str]) -> Option<Vec<Option<String>>> {
    match detail_type(call) {
        "plain_text" => read_blocks(text_field(&call.detail, "text")?, asked),
        _ => read_sentence(unknown_output(&call.detail)?.as_str()?, asked),
    }
}

/// Claude does not escape quotes, so an answer runs from its question's `"<question>"="`
/// marker to the next marker, or to the sentence's closing quote.
fn read_sentence(sentence: &str, asked: &[&str]) -> Option<Vec<Option<String>>> {
    let body = ANSWERED
        .iter()
        .find_map(|prefix| sentence.strip_prefix(prefix))?;
    let mut found: Vec<(usize, usize, usize)> = asked
        .iter()
        .enumerate()
        .filter_map(|(index, question)| {
            let marker = format!("\"{question}\"=\"");
            body.find(&marker).map(|at| (at, at + marker.len(), index))
        })
        .collect();
    found.sort_unstable();
    let mut answers = vec![None; asked.len()];
    for (position, &(_, start, index)) in found.iter().enumerate() {
        let end = match found.get(position + 1) {
            Some(&(next, _, _)) => body[..next].strip_suffix("\", ").map(str::len),
            None => last_answer_end(body),
        };
        answers[index] = end
            .filter(|&end| end >= start)
            .map(|end| body[start..end].to_string());
    }
    Some(answers)
}

/// The question a settled `AskUserQuestion` call asked, as Paseo raised it.
fn recalled_question(session_id: &str, call: &ToolCall, at: u64) -> Option<ElicitationBody> {
    if call.name != "AskUserQuestion" || !matches!(call.status.as_str(), "completed" | "failed") {
        return None;
    }
    let questions = call.detail.pointer("/input/questions")?.as_array()?;
    let raised: Vec<Value> = questions
        .iter()
        .map(|question| {
            let mut question = question.clone();
            if let Some(fields) = question.as_object_mut() {
                fields.insert("allowOther".into(), true.into());
            }
            question
        })
        .collect();
    let request = PermissionRequest {
        id: String::new(),
        name: call.name.clone(),
        kind: "question".into(),
        input: Some(json!({ "questions": raised })),
        metadata: Some(json!({ "toolUseId": call.call_id })),
        title: None,
        description: None,
        detail: None,
        actions: Vec::new(),
    };
    let (schema, tool_call_id) = map::question(&request)?;
    let output = unknown_output(&call.detail).and_then(Value::as_str);
    let resolution = if is_declined(call, output) {
        if output == Some(NOT_ANSWERED) {
            json!({"behavior": "allow", "updatedInput": {"answers": {}}})
        } else {
            json!({"behavior": "deny"})
        }
    } else {
        let asked: Vec<&str> = questions
            .iter()
            .filter_map(|asked| text_field(asked, "question"))
            .collect();
        let answers = read_answers(call, &asked)?;
        let record: serde_json::Map<String, Value> = asked
            .iter()
            .zip(answers)
            .filter_map(|(asked, answer)| Some(((*asked).to_string(), answer?.into())))
            .collect();
        json!({"behavior": "allow", "updatedInput": {"answers": record}})
    };
    let elicitation_id = ElicitationId::new(
        question_id::of(session_id, &format!("elicitation-{}", call.call_id)).as_str(),
    );
    let response = Some(map::question_outcome(&schema, &resolution));
    Some(ElicitationBody {
        response,
        decided_at: Some(at),
        ..ElicitationBody::form(elicitation_id, tool_call_id, String::new(), schema, at)
    })
}

fn refusal_text(call: &ToolCall) -> Option<&str> {
    let error = call.error.as_ref()?;
    error
        .as_str()
        .or_else(|| text_field(error, "content"))
        .or_else(|| text_field(error, "message"))
}

const DENY_DEFAULTS: [&str; 3] = [
    "Permission denied",
    "Permission request denied",
    "Permission request canceled",
];

fn is_permission_refusal(text: &str) -> bool {
    DENY_DEFAULTS.contains(&text) || REFUSED[..2].iter().any(|refusal| text.starts_with(refusal))
}

fn last_answer_end(body: &str) -> Option<usize> {
    if let Some(bare) = body.strip_suffix('"') {
        return Some(bare.len());
    }
    if let Some(bare) = body.strip_suffix("\".") {
        return Some(bare.len());
    }
    body.rfind("\". ")
}

/// Paseo 0.20 writes each answered question as `<question>\n<answer>`, in asking order, joined by
/// a blank line and escaping neither, so the answers are the split that reads the whole text.
fn read_blocks(text: &str, asked: &[&str]) -> Option<Vec<Option<String>>> {
    let mut answers = vec![None; asked.len()];
    for (index, start, end) in split_blocks(text, 0, asked, 0)? {
        answers[index] = Some(text[start..end].to_string());
    }
    Some(answers)
}

/// Of two questions that both open a block, the longer is the more specific; an answer runs to the
/// first blank line after which the rest still reads, else to the end.
fn split_blocks(
    text: &str,
    at: usize,
    asked: &[&str],
    from: usize,
) -> Option<Vec<(usize, usize, usize)>> {
    let index = (from..asked.len())
        .filter(|&index| {
            text[at..]
                .strip_prefix(asked[index])
                .is_some_and(|rest| rest.starts_with('\n'))
        })
        .min_by_key(|&index| std::cmp::Reverse(asked[index].len()))?;
    let start = at + asked[index].len() + 1;
    let rest = (start..text.len())
        .filter(|&end| text.as_bytes()[end..].starts_with(b"\n\n"))
        .find_map(|end| split_blocks(text, end + 2, asked, index + 1).map(|rest| (end, rest)));
    Some(match rest {
        Some((end, rest)) => [vec![(index, start, end)], rest].concat(),
        None => vec![(index, start, text.len())],
    })
}

fn mcp_source(provider: &str, name: &str) -> Option<ToolCallSource> {
    if let Some(source) = claude_mcp_source(name) {
        return Some(source);
    }
    // Paseo's Codex mapper names an MCP call `<server>.<tool>`, `codex/tool-call-mapper.ts` `buildMcpToolName`.
    if provider == "codex" {
        let (server, tool) = name.split_once('.')?;
        return Some(ToolCallSource::Mcp {
            server: server.to_string(),
            tool: tool.to_string(),
            plugin: None,
        });
    }
    None
}

fn tagged<'a>(text: &'a str, tag: &str) -> Option<&'a str> {
    let open = format!("<{tag}>");
    let start = text.find(&open)? + open.len();
    let end = text.rfind(&format!("</{tag}>"))?;
    text.get(start..end)
        .map(str::trim)
        .filter(|body| !body.is_empty())
}

/// One pass, so an escaped entity (`&amp;gt;`) reads as itself (`&gt;`) rather than as `>`.
fn unescape_xml(text: &str) -> String {
    const ENTITIES: [(&str, char); 6] = [
        ("&lt;", '<'),
        ("&gt;", '>'),
        ("&amp;", '&'),
        ("&quot;", '"'),
        ("&apos;", '\''),
        ("&#39;", '\''),
    ];
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find('&') {
        out.push_str(&rest[..at]);
        rest = &rest[at..];
        if let Some((entity, decoded)) =
            ENTITIES.iter().find(|(entity, _)| rest.starts_with(entity))
        {
            out.push(*decoded);
            rest = &rest[entity.len()..];
        } else {
            out.push('&');
            rest = &rest[1..];
        }
    }
    out.push_str(rest);
    out
}

struct ToolSearch {
    title: String,
    found: Found,
}

enum Found {
    Matched(usize),
    Picked(Vec<LoadedTool>),
}

/// Claude's miss, which arrives as text where a hit arrives as `tool_reference` blocks.
const NO_TOOL_MATCHED: &str = "No matching deferred tools found";

fn tool_search(provider: &str, call: &ToolCall) -> Option<ToolSearch> {
    if provider != "claude" || call.name != "ToolSearch" || call.status == "failed" {
        return None;
    }
    let query = call.detail.pointer("/input/query")?.as_str()?;
    let loaded: Vec<&str> = match unknown_output(&call.detail)? {
        Value::String(text) if text == NO_TOOL_MATCHED => Vec::new(),
        Value::Array(references) => references
            .iter()
            .map(|reference| {
                (text_field(reference, "type") == Some("tool_reference"))
                    .then(|| text_field(reference, "tool_name"))
                    .flatten()
            })
            .collect::<Option<_>>()?,
        _ => return None,
    };
    Some(if query.starts_with("select:") && !loaded.is_empty() {
        ToolSearch {
            title: format!("Loaded {}", loaded.join(", ")),
            found: Found::Picked(
                loaded
                    .iter()
                    .map(|name| LoadedTool {
                        name: (*name).to_string(),
                        source: mcp_source(provider, name),
                    })
                    .collect(),
            ),
        }
    } else {
        ToolSearch {
            title: query.to_string(),
            found: Found::Matched(loaded.len()),
        }
    })
}

fn unknown_title(provider: &str, call: &ToolCall) -> String {
    if let Some(search) = tool_search(provider, call) {
        return search.title;
    }
    if call.name != "AskUserQuestion" {
        return call.name.clone();
    }
    let questions = call
        .detail
        .pointer("/input/questions")
        .and_then(Value::as_array);
    match questions.map(Vec::as_slice) {
        Some([only]) => text_field(only, "question").unwrap_or("Asking for your input"),
        _ => "Asking for your input",
    }
    .to_string()
}

/// Paseo wraps a Claude tool's result as `{output: <result>}`; a result of another shape is kept whole.
fn unknown_output(detail: &Value) -> Option<&Value> {
    let output = detail.get("output")?;
    let result = output
        .as_object()
        .filter(|wrapper| wrapper.len() == 1)
        .and_then(|wrapper| wrapper.get("output"))
        .unwrap_or(output);
    Some(result).filter(|result| !result.is_null())
}

fn output_text(output: &Value) -> Option<String> {
    match output {
        Value::String(text) if text.is_empty() => None,
        Value::String(text) => Some(text.clone()),
        other => serde_json::to_string_pretty(other)
            .ok()
            .map(|json| format!("```json\n{json}\n```")),
    }
}

/// Lines count from 1, and ACP calls a `line` of 0 invalid.
fn line_field(detail: &Value, key: &str) -> Option<u32> {
    detail
        .get(key)?
        .as_u64()?
        .try_into()
        .ok()
        .filter(|line| *line > 0)
}

fn text_field<'a>(detail: &'a Value, key: &str) -> Option<&'a str> {
    detail.get(key).and_then(Value::as_str)
}

fn owned(detail: &Value, key: &str) -> Vec<String> {
    text_field(detail, key)
        .filter(|text| !text.is_empty())
        .map(str::to_string)
        .into_iter()
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::snapshot;
    use insta::assert_json_snapshot;
    use serde_json::json;

    fn item(value: Value) -> TimelineItem {
        serde_json::from_value(value).expect("timeline item")
    }

    fn blocks(content: &[v2::ContentBlock]) -> String {
        content
            .iter()
            .map(|block| match block {
                v2::ContentBlock::Text(text) => text.text.clone(),
                v2::ContentBlock::ResourceLink(link) => format!("[{}]", link.uri),
                other => format!("{other:?}"),
            })
            .collect()
    }

    fn texts(transcript: &Transcript) -> Vec<String> {
        transcript
            .entries()
            .iter()
            .map(|entry| match &entry.body {
                EntryBody::UserMessage(m) => {
                    format!(
                        "User:{}",
                        blocks(m.content.value().map_or(&[], Vec::as_slice))
                    )
                }
                EntryBody::SessionMessage(m) => {
                    format!(
                        "From:{}",
                        blocks(m.content.value().map_or(&[], Vec::as_slice))
                    )
                }
                EntryBody::AgentMessage(m) => {
                    format!(
                        "Agent:{}",
                        blocks(m.content.value().map_or(&[], Vec::as_slice))
                    )
                }
                EntryBody::AgentThought(m) => {
                    format!(
                        "thought:{}",
                        blocks(m.content.value().map_or(&[], Vec::as_slice))
                    )
                }
                EntryBody::ToolCallUpdate(_) => {
                    let body = wire(&entry.body);
                    format!("tool:{}:{}", body["title"], body["status"])
                }
                EntryBody::TurnEnd(end) => format!("end:{}", end.stop_reason),
                EntryBody::Error(error) => format!("error:{}", error.message),
                other => format!("{other:?}"),
            })
            .collect()
    }

    fn wire(body: &EntryBody) -> Value {
        serde_json::to_value(body).expect("a body serialises")
    }

    fn edit_call(path: &str, status: &str) -> TimelineItem {
        item(
            json!({"type":"tool_call","callId":"c1","name":"Edit","status":status,"error":null,
            "detail":{"type":"edit","filePath":path,"oldString":"a\n","newString":"b\n"}}),
        )
    }

    #[test]
    fn paseo_call_statuses_keep_cancelled_apart_from_failed_and_carry_unknowns() {
        assert_eq!(tool_status("running"), v2::ToolCallStatus::InProgress);
        assert_eq!(tool_status("completed"), v2::ToolCallStatus::Completed);
        assert_eq!(tool_status("failed"), v2::ToolCallStatus::Failed);
        assert_eq!(tool_status("canceled"), v2::ToolCallStatus::Cancelled);
        assert_eq!(
            tool_status("paused"),
            v2::ToolCallStatus::Other("paused".into())
        );
    }

    #[test]
    fn a_paseo_edit_folds_into_one_call_holding_a_git_patch_diff() {
        let mut transcript = Transcript::new("a".into(), Some(PathBuf::from("/repo")));
        transcript.apply(&edit_call("src/lib.rs", "completed"), Some("t1"), 1);

        assert_eq!(transcript.entries().len(), 1);
        let body = wire(&transcript.entries()[0].body);
        assert_eq!(body["sessionUpdate"], "tool_call_update");
        assert_eq!(body["kind"], "edit");
        let content = body["content"].as_array().expect("content");
        assert_eq!(content.len(), 1);
        assert_eq!(content[0]["type"], "diff");
        assert_eq!(
            content[0]["changes"][0],
            json!({"operation": "modify", "path": "/repo/src/lib.rs", "fileType": "text",
                "_meta": {"sh.uniji/diffChange": {"unplaced": true}}})
        );
        let patch = content[0]["patch"]["text"].as_str().expect("a patch");
        assert!(
            patch.starts_with("diff --git /repo/src/lib.rs /repo/src/lib.rs"),
            "{patch}"
        );
        assert_eq!(body["locations"], json!([{"path": "/repo/src/lib.rs"}]));
    }

    #[test]
    fn re_sending_the_call_patches_its_entry_rather_than_adding_one() {
        let mut transcript = Transcript::new("a".into(), Some(PathBuf::from("/repo")));
        transcript.apply(&edit_call("src/lib.rs", "running"), Some("t1"), 1);
        let update = transcript.apply(&edit_call("src/lib.rs", "completed"), Some("t1"), 2);

        assert_eq!(transcript.entries().len(), 1);
        let [(Event::TranscriptUpdate(params), Some(_))] = update.as_slice() else {
            panic!("one update, not {update:?}");
        };
        assert_eq!(params.entry_id, transcript.entries()[0].id);
        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(Value::Object(params.body.0.clone()));
        assert_eq!(transcript.entries()[0].updated_at, 2);
    }

    #[test]
    fn re_sending_an_unchanged_call_emits_nothing() {
        let mut transcript = Transcript::new("a".into(), Some(PathBuf::from("/repo")));
        transcript.apply(&edit_call("src/lib.rs", "running"), Some("t1"), 1);
        let seq = transcript.seq();
        let again = transcript.apply(&edit_call("src/lib.rs", "running"), Some("t1"), 2);

        assert_eq!(again, [] as [Emitted; 0]);
        assert_eq!(transcript.seq(), seq);
        assert_eq!(transcript.entries()[0].updated_at, 0);
    }

    fn base64(text: &str) -> String {
        data_encoding::BASE64.encode(text.as_bytes())
    }

    /// Sampled verbatim from a Codex agent's timeline under Paseo.
    fn codex_shell_call() -> TimelineItem {
        item(
            json!({"type":"tool_call","callId":"call_9","name":"shell","status":"completed",
            "error":null,"metadata":null,
            "detail":{"type":"shell","command":"echo \"marker=$WARP_SPAWN\"",
            "cwd":"/tmp/warp-live","output":"marker=1\n","exitCode":0}}),
        )
    }

    /// Sampled verbatim from a Claude agent's timeline under Paseo, output shortened.
    fn claude_shell_call(status: &str, output: &Value, error: &Value) -> TimelineItem {
        item(
            json!({"type":"tool_call","callId":"toolu_01","name":"Bash","status":status,
            "error":error,"metadata":null,
            "detail":{"type":"shell","command":"sed -n 1,40p timeline.ts","output":output}}),
        )
    }

    /// Sampled verbatim from a Claude agent's timeline under Paseo, content shortened.
    fn claude_read_call(detail: &Value) -> TimelineItem {
        item(
            json!({"type":"tool_call","callId":"toolu_01CS","name":"Read","status":"completed",
            "error":null,"detail":detail}),
        )
    }

    fn read_body(detail: &Value) -> Value {
        let mut transcript = Transcript::new("a".into(), None);
        transcript.apply(&claude_read_call(detail), Some("t1"), 1);
        wire(&transcript.entries()[0].body)
    }

    #[test]
    fn a_read_carries_the_text_it_read_and_the_line_it_started_at() {
        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(read_body(
            &json!({"type":"read","filePath":"/repo/crates/uniji-paseo/src/hub.rs",
                "content":"        }\n    }\n\n    pub async fn set_config_option(&self) -> Reply {",
                "offset":1590,"limit":16})
        ));
    }

    #[test]
    fn a_read_past_the_end_ends_at_the_last_line_it_returned() {
        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(read_body(
            &json!({"type":"read","filePath":"/repo/src/config.rs",
                "content":"use std::path::Path;\n\nfn main() {}\n","limit":40})
        ));
    }

    #[test]
    fn a_read_that_returned_no_text_names_no_last_line() {
        let mut transcript = Transcript::new("a".into(), None);
        for (call_id, status) in [("toolu_01", "running"), ("toolu_02", "failed")] {
            transcript.apply(
                &item(
                    json!({"type":"tool_call","callId":call_id,"name":"Read","status":status,
                    "error":null,"detail":{"type":"read","filePath":"/repo/src/config.rs",
                    "content":null,"offset":40,"limit":40}}),
                ),
                Some("t1"),
                1,
            );
        }

        for entry in transcript.entries() {
            assert_eq!(wire(&entry.body).get("_meta"), None);
        }
    }

    #[test]
    fn a_read_from_an_offset_without_a_limit_says_where_it_starts() {
        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(read_body(
            &json!({"type":"read","filePath":"/repo/src/config.rs","content":"}\n","offset":568})
        ));
    }

    #[test]
    fn a_read_from_offset_zero_names_no_line() {
        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(read_body(
            &json!({"type":"read","filePath":"/repo/src/config.rs",
                "content":"use std::path::Path;\n","offset":0})
        ));
    }

    #[test]
    fn a_whole_image_read_names_no_line_and_drops_paseos_placeholder() {
        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(read_body(
            &json!({"type":"read","filePath":"/tmp/lc-shots/stop-s.png","content":"[image]"})
        ));
    }

    #[test]
    fn a_text_file_reading_like_the_placeholder_keeps_its_text() {
        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(read_body(
            &json!({"type":"read","filePath":"/repo/notes.txt","content":"[image]"})
        ));
    }

    #[test]
    fn a_failed_read_shows_why() {
        let mut transcript = Transcript::new("a".into(), None);
        transcript.apply(
            &item(
                json!({"type":"tool_call","callId":"toolu_01Sg","name":"Read","status":"failed",
                "error":{"type":"tool_result","content":"File does not exist.","is_error":true,
                    "tool_use_id":"toolu_01Sg"},
                "metadata":null,
                "detail":{"type":"read","filePath":"/tmp/placeholder","content":null}}),
            ),
            Some("t1"),
            1,
        );

        let call = wire(&transcript.entries()[0].body);
        assert_eq!(call["status"], "failed");
        assert_eq!(
            call["content"],
            json!([{"type": "content", "content": {"type": "text", "text": "File does not exist."}}])
        );
    }

    /// Sampled verbatim from a Claude agent's timeline under Paseo, paths shortened.
    fn claude_file_call(name: &str, status: &str, error: &Value, detail: &Value) -> TimelineItem {
        item(
            json!({"type":"tool_call","callId":"toolu_01Ng","name":name,"status":status,
            "error":error,"detail":detail}),
        )
    }

    fn patch_of(call: &Value) -> &str {
        let diff = call["content"]
            .as_array()
            .and_then(|content| content.iter().find(|item| item["type"] == "diff"))
            .expect("a diff");
        diff["patch"]["text"].as_str().expect("a patch")
    }

    #[test]
    fn an_edit_diffs_its_snippets_as_whole_lines_not_the_files_end() {
        let mut transcript = Transcript::new("a".into(), None);
        transcript.apply(
            &claude_file_call(
                "Edit",
                "completed",
                &Value::Null,
                &json!({"type":"edit","filePath":"/repo/src/backends.ts",
                    "oldString":"        messages: [",
                    "newString":"        max_tokens: 400,\n        messages: ["}),
            ),
            Some("t1"),
            1,
        );

        let call = wire(&transcript.entries()[0].body);
        assert_eq!(call["title"], "Edit /repo/src/backends.ts");
        assert_eq!(
            patch_of(&call),
            "diff --git /repo/src/backends.ts /repo/src/backends.ts\n\
             --- /repo/src/backends.ts\n+++ /repo/src/backends.ts\n\
             @@ -1 +1,2 @@\n+        max_tokens: 400,\n         messages: [\n"
        );
    }

    #[test]
    fn an_edit_that_deletes_its_snippet_diffs_against_nothing() {
        let mut transcript = Transcript::new("a".into(), None);
        transcript.apply(
            &claude_file_call(
                "Edit",
                "completed",
                &Value::Null,
                &json!({"type":"edit","filePath":"/repo/apple/App/TranscriptView.swift",
                    "oldString":"import OSLog\n"}),
            ),
            Some("t1"),
            1,
        );

        let call = wire(&transcript.entries()[0].body);
        let path = "/repo/apple/App/TranscriptView.swift";
        assert_eq!(
            call["content"][0]["changes"][0],
            json!({"operation": "modify", "path": path, "fileType": "text",
                "_meta": {"sh.uniji/diffChange": {"unplaced": true}}})
        );
        assert_eq!(
            patch_of(&call),
            format!(
                "diff --git {path} {path}\n--- {path}\n+++ {path}\n@@ -1 +0,0 @@\n-import OSLog\n"
            )
        );
    }

    #[test]
    fn a_write_is_titled_as_one_and_adds_its_file() {
        let mut transcript = Transcript::new("a".into(), None);
        transcript.apply(
            &claude_file_call(
                "Write",
                "completed",
                &Value::Null,
                &json!({"type":"write","filePath":"/repo/packages/digest/src/cli.ts",
                    "content":"if (import.meta.main) {\n  process.exit(2);\n}\n"}),
            ),
            Some("t1"),
            1,
        );

        let call = wire(&transcript.entries()[0].body);
        assert_eq!(call["title"], "Write /repo/packages/digest/src/cli.ts");
        assert_eq!(call["kind"], "edit");
        assert_eq!(call["content"][0]["changes"][0]["operation"], json!("add"));
        assert!(
            patch_of(&call).contains("--- /dev/null\n"),
            "{}",
            patch_of(&call)
        );
    }

    #[test]
    fn a_failed_edit_shows_why_beside_the_change_it_proposed() {
        let mut transcript = Transcript::new("a".into(), None);
        transcript.apply(
            &claude_file_call(
                "Edit",
                "failed",
                &json!({"type":"tool_result",
                    "content":"<tool_use_error>String to replace not found in file.\nString:     UploadFileRequest,\n};</tool_use_error>",
                    "is_error":true,"tool_use_id":"toolu_01Ng"}),
                &json!({"type":"edit","filePath":"/repo/crates/uniji-paseo/src/map.rs",
                    "oldString":"    UploadFileRequest,\n};",
                    "newString":"    UploadFileRequest, upload_uri,\n};\nuse uniji_protocol::prompt::ResourceLink;"}),
            ),
            Some("t1"),
            1,
        );

        let call = wire(&transcript.entries()[0].body);
        assert_eq!(call["status"], "failed");
        assert_eq!(
            call["content"][0]["content"]["text"],
            "<tool_use_error>String to replace not found in file.\nString:     UploadFileRequest,\n};</tool_use_error>"
        );
        assert!(
            patch_of(&call).contains("+use uniji_protocol::prompt::ResourceLink;\n"),
            "{}",
            patch_of(&call)
        );
    }

    fn search_call(name: &str, detail: &Value) -> Value {
        let mut transcript = Transcript::new("a".into(), None);
        transcript.apply(
            &item(
                json!({"type":"tool_call","callId":"toolu_01Dk","name":name,"status":"completed",
                "error":null,"detail":detail}),
            ),
            Some("t1"),
            1,
        );
        wire(&transcript.entries()[0].body)
    }

    #[test]
    fn a_web_search_is_a_search_titled_with_its_query() {
        let call = search_call(
            "WebSearch",
            &json!({"type":"search","query":"Claude GitHub App features Claude Code 2026",
                "toolName":"web_search"}),
        );

        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(call);
    }

    #[test]
    fn a_grep_carries_its_pattern_as_its_query() {
        let call = search_call(
            "Grep",
            &json!({"type":"search","query":"MaskedView","toolName":"grep"}),
        );
        assert_eq!(
            call.pointer("/_meta/sh.uniji~1toolCall/query"),
            Some(&json!("MaskedView"))
        );
    }

    #[test]
    fn a_search_or_fetch_without_its_field_carries_none() {
        let search = search_call("Grep", &json!({"type":"search","toolName":"grep"}));
        assert_eq!(search.pointer("/_meta/sh.uniji~1toolCall/query"), None);
        let empty = search_call(
            "Grep",
            &json!({"type":"search","query":"","toolName":"grep"}),
        );
        assert_eq!(empty.pointer("/_meta/sh.uniji~1toolCall/query"), None);
        let fetch = search_call("WebFetch", &json!({"type":"fetch","prompt":"Summarize"}));
        assert_eq!(fetch.pointer("/_meta/sh.uniji~1toolCall/url"), None);
    }

    #[test]
    fn only_a_search_and_a_fetch_carry_a_query_or_url() {
        let read = search_call(
            "Read",
            &json!({"type":"read","filePath":"/w/a.rs","query":"x","url":"https://x"}),
        );
        assert_eq!(read.pointer("/_meta/sh.uniji~1toolCall/query"), None);
        assert_eq!(read.pointer("/_meta/sh.uniji~1toolCall/url"), None);
    }

    #[test]
    fn a_grep_is_titled_as_the_command_and_carries_its_output() {
        let bare = search_call(
            "grep",
            &json!({"type":"search","query":"(?i)search provider|web_search.*provider|oauth",
                "toolName":"grep"}),
        );
        assert_eq!(
            bare["title"],
            "grep \"(?i)search provider|web_search.*provider|oauth\""
        );
        assert_eq!(bare.get("content"), None);

        let found = search_call(
            "Grep",
            &json!({"type":"search","query":"MaskedView","toolName":"grep",
                "content":"Found 2 files\nsrc/foo.tsx\nsrc/bar.tsx",
                "filePaths":["src/foo.tsx","src/bar.tsx"],"numFiles":2}),
        );
        assert_eq!(
            found["content"],
            json!([{"type": "content", "content": {"type": "text",
                "text": "Found 2 files\nsrc/foo.tsx\nsrc/bar.tsx"}}])
        );
        assert_eq!(found.get("locations"), None);
    }

    #[test]
    fn a_glob_lists_the_files_it_found() {
        let call = search_call(
            "Glob",
            &json!({"type":"search","query":"**/*.swift","toolName":"glob",
                "filePaths":["apple/App/UnijiApp.swift","apple/App/Theme.swift"],
                "numFiles":2,"durationMs":12,"truncated":false}),
        );

        assert_eq!(call["title"], "Find **/*.swift");
        assert_eq!(
            call["content"][0]["content"]["text"],
            "apple/App/UnijiApp.swift\napple/App/Theme.swift"
        );
    }

    #[test]
    fn a_glob_cut_short_says_so() {
        let call = search_call(
            "Glob",
            &json!({"type":"search","query":"**/*.rs","toolName":"glob",
                "filePaths":["crates/uniji-paseo/src/fold.rs"],
                "numFiles":1,"durationMs":40,"truncated":true}),
        );

        assert_eq!(
            call["content"][0]["content"]["text"],
            "crates/uniji-paseo/src/fold.rs\n(Results are truncated.)"
        );
    }

    #[test]
    fn a_web_search_shows_its_hits_then_its_notes() {
        let call = search_call(
            "WebSearch",
            &json!({"type":"search","query":"acp tool kinds","toolName":"web_search",
                "webResults":[{"title":"Tool Calls","url":"https://agentclientprotocol.com/protocol/tool-calls"}],
                "annotations":["No further results."],"durationSeconds":1.4}),
        );

        assert_eq!(
            call["content"][0]["content"]["text"],
            "Tool Calls (https://agentclientprotocol.com/protocol/tool-calls)\nNo further results."
        );
    }

    #[test]
    fn a_fetch_is_titled_with_its_url_and_shows_its_prompt() {
        let call = search_call(
            "WebFetch",
            &json!({"type":"fetch","url":"https://cursor.com/docs/grok-bot/use-cases",
                "prompt":"List the official use cases with a one-line description each."}),
        );

        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(call);
    }

    #[test]
    fn a_fetch_that_answered_shows_the_answer_not_the_prompt() {
        let call = search_call(
            "WebFetch",
            &json!({"type":"fetch","url":"https://example.com","prompt":"Summarize",
                "result":"Summary text","code":200,"codeText":"OK","bytes":1024,"durationMs":15}),
        );

        assert_eq!(
            call["content"],
            json!([{"type": "content", "content": {"type": "text", "text": "Summary text"}}])
        );
        assert_eq!(call.get("locations"), None);
    }

    #[test]
    fn a_failed_fetch_keeps_its_error_on_a_line_after_its_answer_in_one_item() {
        let call = folded_call(json!({"type":"tool_call","callId":"toolu_01Dk",
            "name":"WebFetch","status":"failed","error":"Request failed",
            "detail":{"type":"fetch","url":"https://example.com","result":"partial result"}}));

        assert_eq!(
            call["content"],
            json!([{"type": "content", "content": {"type": "text",
                "text": "partial result\nRequest failed"}}])
        );
    }

    #[test]
    fn an_unlabelled_sub_agent_is_titled_by_its_tool_and_shows_its_log() {
        let log = "[Bash] git -C ~/src/agent-client-protocol log -1 --format='%h %ci'; ls -d ~/.cargo/registry/src/*/agent-client-protocol-schema-*; which claude-agent-acp codex-acp pi-...\n[Bash] fd -H -t d -d 6 'claude-agent-acp|claude-code-acp|codex-acp|pi-acp' ~/.bun ~/.npm ~/.local ~/src ~/.cache ~/Library/pnpm /opt/homebrew/lib/node_modules ~/.loca...";
        let call = search_call("Task", &json!({"type":"sub_agent","log":log,"actions":[]}));

        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(call);
    }

    #[test]
    fn a_sub_agent_is_titled_by_its_description_else_its_type() {
        let described = search_call(
            "Agent",
            &json!({"type":"sub_agent","subAgentType":"Explore",
                "description":"Map the fold's tool mapping","log":"","actions":[]}),
        );
        assert_eq!(described["title"], "Map the fold's tool mapping");
        assert_eq!(described.get("content"), None);

        let typed = search_call(
            "Agent",
            &json!({"type":"sub_agent","subAgentType":"Explore","log":"","actions":[]}),
        );
        assert_eq!(typed["title"], "Explore");
    }

    fn sub_agent(log: &str) -> Value {
        json!({"type":"tool_call","callId":"toolu_01Dk","name":"Agent","status":"running",
            "error":null,"detail":{"type":"sub_agent","subAgentType":"Explore",
                "description":"Map it","log":log,"actions":[]}})
    }

    fn steps_of(call: &Value) -> Option<&Value> {
        call.pointer("/_meta/sh.uniji~1toolCall/steps")
    }

    #[test]
    fn a_claude_sub_agent_sends_its_log_as_steps() {
        let call = folded_call(sub_agent("[Bash] git status\n[Read]\n[Grep] fn fold"));

        assert_eq!(call.get("content"), None);
        assert_eq!(
            steps_of(&call),
            Some(&json!([
                {"name":"Bash","kind":"execute","title":"git status","source":{"type":"builtin"}},
                {"name":"Read","kind":"read","source":{"type":"builtin"}},
                {"name":"Grep","kind":"search","title":"fn fold","source":{"type":"builtin"}},
            ]))
        );
    }

    #[test]
    fn a_failed_sub_agent_sends_its_error_beside_its_steps() {
        let mut call = sub_agent("[Read] a.rs");
        call["status"] = json!("failed");
        call["error"] = json!("Interrupted");
        let call = folded_call(call);

        assert!(steps_of(&call).is_some());
        assert_eq!(
            call["content"],
            json!([{"type": "content", "content": {"type": "text", "text": "Interrupted"}}])
        );
    }

    #[test]
    fn an_empty_log_sends_no_steps_and_no_content() {
        let call = folded_call(sub_agent(""));

        assert_eq!(steps_of(&call), None);
        assert_eq!(call.get("content"), None);
    }

    #[test]
    fn a_line_it_cannot_read_keeps_the_whole_log_as_text() {
        let log = "[Bash] ls\nnot a step";
        let call = folded_call(sub_agent(log));

        assert_eq!(steps_of(&call), None);
        assert_eq!(
            call["content"],
            json!([{"type": "content", "content": {"type": "text", "text": log}}])
        );
    }

    #[test]
    fn a_codex_sub_agent_keeps_its_log_as_text() {
        let log = "[Assistant] Findings.";
        let call = folded_call_on("codex", sub_agent(log));

        assert_eq!(steps_of(&call), None);
        assert_eq!(
            call["content"],
            json!([{"type": "content", "content": {"type": "text", "text": log}}])
        );
    }

    #[test]
    fn a_summary_with_brackets_names_the_tool_up_to_the_first_bracket() {
        let call = folded_call(sub_agent("[Bash] ls [a-z]*"));

        assert_eq!(
            steps_of(&call),
            Some(&json!([{"name":"Bash","kind":"execute","title":"ls [a-z]*",
                "source":{"type":"builtin"}}]))
        );
    }

    #[test]
    fn a_childs_mcp_call_carries_its_mcp_source() {
        let call = folded_call(sub_agent("[mcp__context7__resolve-library-id] react"));

        assert_eq!(
            steps_of(&call),
            Some(
                &json!([{"name":"mcp__context7__resolve-library-id","kind":"other",
                "title":"react",
                "source":{"type":"mcp","server":"context7","tool":"resolve-library-id"}}])
            )
        );
    }

    #[test]
    fn a_childs_skill_step_carries_its_skill_source() {
        let call = folded_call(sub_agent("[Skill] brainstorming\n[Skill]"));

        assert_eq!(
            steps_of(&call),
            Some(&json!([
                {"name":"Skill","kind":"other","title":"brainstorming",
                    "source":{"type":"skill","name":"brainstorming"}},
                {"name":"Skill","kind":"other","source":{"type":"builtin"}},
            ]))
        );
    }

    #[test]
    fn a_growing_log_resends_every_step() {
        let mut transcript = Transcript::new("a".into(), None).with_provider("claude");
        transcript.apply(&item(sub_agent("[Bash] ls")), Some("t1"), 1);
        transcript.apply(
            &item(sub_agent("[Bash] ls\n[Read] a.rs\n[Edit] a.rs")),
            Some("t1"),
            2,
        );

        assert_eq!(transcript.entries().len(), 1);
        let call = wire(&transcript.entries()[0].body);
        assert_eq!(
            steps_of(&call).and_then(Value::as_array).map(Vec::len),
            Some(3)
        );
    }

    fn folded_call(call: Value) -> Value {
        folded_call_on("claude", call)
    }

    fn folded_call_on(provider: &str, call: Value) -> Value {
        let mut transcript = Transcript::new("a".into(), None).with_provider(provider);
        transcript.apply(&item(call), Some("t1"), 1);
        wire(&transcript.entries()[0].body)
    }

    fn source_of(call: &Value) -> Option<&Value> {
        call.pointer("/_meta/sh.uniji~1toolCall/source")
    }

    fn unknown_call(name: &str, input: &Value) -> Value {
        json!({"type":"tool_call","callId":"toolu_01SwAyB5MjkBbSFZAQ2nPKMZ","name":name,
            "detail":{"type":"unknown","input":input,"output":null},
            "status":"completed","error":null})
    }

    #[test]
    fn an_mcp_call_names_its_server_and_tool() {
        let call = folded_call(unknown_call(
            "mcp__claude_ai_Gmail__get_message",
            &json!({"messageId":"19ecbe8cc76c0ec0","messageFormat":"MINIMAL"}),
        ));

        assert_eq!(
            source_of(&call),
            Some(&json!({"type": "mcp", "server": "claude_ai_Gmail", "tool": "get_message"}))
        );
    }

    #[test]
    fn a_plugins_mcp_call_names_the_same_server_and_its_plugin() {
        let plugin = folded_call(unknown_call(
            "mcp__plugin_xcode-integration_xcode__XcodeListWorkspaces",
            &json!({}),
        ));
        let direct = folded_call(unknown_call("mcp__xcode__XcodeListWorkspaces", &json!({})));

        assert_eq!(
            source_of(&plugin),
            Some(
                &json!({"type": "mcp", "server": "xcode", "tool": "XcodeListWorkspaces",
                "plugin": "xcode-integration"})
            )
        );
        assert_eq!(
            source_of(&direct),
            Some(&json!({"type": "mcp", "server": "xcode", "tool": "XcodeListWorkspaces"}))
        );
    }

    #[test]
    fn a_codex_mcp_call_is_read_from_paseos_dotted_name_on_codex_alone() {
        let call = unknown_call("xcode.XcodeListWorkspaces", &json!({}));

        assert_eq!(
            source_of(&folded_call_on("codex", call.clone())),
            Some(&json!({"type": "mcp", "server": "xcode", "tool": "XcodeListWorkspaces"}))
        );
        assert_eq!(
            source_of(&folded_call_on("claude", call)),
            Some(&json!({"type": "builtin"}))
        );
    }

    #[test]
    fn a_skill_names_the_skill_it_loads_whole() {
        let call = folded_call(
            json!({"type":"tool_call","callId":"toolu_01Eb44ikHm9CWZq4VMXMGTpD",
            "name":"Skill","detail":{"type":"plain_text","label":"acme:acme-tasks","icon":"sparkles"},
            "status":"completed","error":null}),
        );

        assert_eq!(
            source_of(&call),
            Some(&json!({"type": "skill", "name": "acme:acme-tasks"}))
        );
    }

    #[test]
    fn a_sub_agent_names_its_type_whole_when_it_has_one() {
        let typed = search_call(
            "Agent",
            &json!({"type":"sub_agent","subAgentType":"feature-dev:code-reviewer",
                "description":"Review context usage branch","log":"","actions":[]}),
        );
        let untyped = search_call("Task", &json!({"type":"sub_agent","log":"","actions":[]}));

        assert_eq!(
            source_of(&typed),
            Some(&json!({"type": "agent", "agentType": "feature-dev:code-reviewer"}))
        );
        assert_eq!(source_of(&untyped), Some(&json!({"type": "agent"})));
    }

    #[test]
    fn a_built_in_tool_names_its_source_as_builtin() {
        let builtin = json!({"type": "builtin"});
        assert_eq!(
            source_of(&folded_call(unknown_call("ToolSearch", &json!({})))),
            Some(&builtin)
        );
        assert_eq!(
            source_of(&folded_call(
                json!({"type":"tool_call","callId":"toolu_01Dk","name":"Read","status":"completed",
                "detail":{"type":"read","filePath":"/w/README.md"},"error":null})
            )),
            Some(&builtin)
        );
    }

    #[test]
    fn a_codex_built_in_names_its_source_as_builtin() {
        let call = folded_call_on("codex", unknown_call("shell", &json!({"command": "ls"})));
        assert_eq!(source_of(&call), Some(&json!({"type": "builtin"})));
    }

    fn tool_search_call(query: &str, output: &Value) -> Value {
        json!({"type":"tool_call","callId":"toolu_01TS","name":"ToolSearch",
            "detail":{"type":"unknown","input":{"query":query,"max_results":5},
                "output":{"output":output}},
            "status":"completed","error":null})
    }

    #[test]
    fn a_tool_search_that_picked_is_named_by_what_it_loaded() {
        let call = folded_call(tool_search_call(
            "select:WebSearch,WebFetch",
            &json!([{"type":"tool_reference","tool_name":"WebSearch"},
                {"type":"tool_reference","tool_name":"WebFetch"}]),
        ));

        assert_eq!(call["title"], "Loaded WebSearch, WebFetch");
        assert_eq!(
            role_of(&call),
            Some(&json!({"type": "tool_search",
                "loaded": [{"name": "WebSearch"}, {"name": "WebFetch"}]}))
        );
        assert_eq!(source_of(&call), Some(&json!({"type": "builtin"})));
    }

    fn picked(names: &[&str]) -> Value {
        let references: Vec<Value> = names
            .iter()
            .map(|name| json!({"type": "tool_reference", "tool_name": name}))
            .collect();
        folded_call(tool_search_call(
            &format!("select:{}", names.join(",")),
            &json!(references),
        ))
    }

    #[test]
    fn a_pick_of_an_mcp_tool_carries_its_source() {
        let call = picked(&["mcp__context7__resolve-library-id"]);

        assert_eq!(
            role_of(&call),
            Some(&json!({"type": "tool_search", "loaded": [
                {"name": "mcp__context7__resolve-library-id",
                 "source": {"type": "mcp", "server": "context7", "tool": "resolve-library-id"}}]}))
        );
    }

    #[test]
    fn a_mixed_pick_decodes_only_what_it_can() {
        let call = picked(&["WebSearch", "mcp__context7__query-docs", "mcp__context7"]);

        assert_eq!(
            role_of(&call),
            Some(&json!({"type": "tool_search", "loaded": [
                {"name": "WebSearch"},
                {"name": "mcp__context7__query-docs",
                 "source": {"type": "mcp", "server": "context7", "tool": "query-docs"}},
                {"name": "mcp__context7"}]}))
        );
    }

    #[test]
    fn a_pick_of_a_plugin_tool_names_its_plugin() {
        let call = picked(&["mcp__plugin_figma_figma__get_code"]);

        assert_eq!(
            role_of(&call),
            Some(&json!({"type": "tool_search", "loaded": [
                {"name": "mcp__plugin_figma_figma__get_code",
                 "source": {"type": "mcp", "server": "figma", "tool": "get_code", "plugin": "figma"}}]}))
        );
    }

    #[test]
    fn a_keyword_tool_search_is_named_by_its_query_and_counts_its_matches() {
        let call = folded_call(tool_search_call(
            "design canvas artboard",
            &json!([{"type":"tool_reference","tool_name":"DesignSync"},
                {"type":"tool_reference","tool_name":"EnterPlanMode"},
                {"type":"tool_reference","tool_name":"mcp__claude_ai_Notion__notion-get-teams"}]),
        ));

        assert_eq!(call["title"], "design canvas artboard");
        assert_eq!(
            role_of(&call),
            Some(&json!({"type": "tool_search", "matches": 3}))
        );
    }

    #[test]
    fn a_tool_search_that_matched_nothing_counts_none() {
        let call = folded_call(tool_search_call(
            "zzqx frobnicate",
            &json!("No matching deferred tools found"),
        ));

        assert_eq!(call["title"], "zzqx frobnicate");
        assert_eq!(
            role_of(&call),
            Some(&json!({"type": "tool_search", "matches": 0}))
        );
    }

    #[test]
    fn a_tool_search_whose_result_is_unreadable_keeps_todays_row() {
        let pick = |output: Value| tool_search_call("select:Monitor", &output);
        let mut failed = pick(Value::Null);
        failed["status"] = json!("failed");
        failed["error"] = json!({"message": "boom"});
        let running = json!({"type":"tool_call","callId":"toolu_01TS","name":"ToolSearch",
            "detail":{"type":"unknown","input":{"query":"select:Monitor"},"output":null},
            "status":"running","error":null});
        for call in [
            running,
            pick(json!({"matches": ["Monitor"]})),
            pick(json!("some other text")),
            pick(json!([{"type":"text","text":"Monitor"}])),
            pick(json!([{"type":"tool_reference"}])),
            failed,
        ] {
            let folded = folded_call(call.clone());
            assert_eq!(folded["title"], "ToolSearch", "{call}");
            assert_eq!(role_of(&folded), None, "{call}");
            assert_eq!(
                source_of(&folded),
                Some(&json!({"type": "builtin"})),
                "{call}"
            );
        }
    }

    #[test]
    fn a_tool_search_on_another_provider_has_no_role() {
        let call = folded_call_on(
            "gemini",
            tool_search_call(
                "select:Monitor",
                &json!([{"type":"tool_reference","tool_name":"Monitor"}]),
            ),
        );

        assert_eq!(call["title"], "ToolSearch");
        assert_eq!(role_of(&call), None);
    }

    #[test]
    fn a_pick_that_loaded_nothing_is_named_by_its_query_and_counts_none() {
        let call = folded_call(tool_search_call(
            "select:Nonexistent",
            &json!("No matching deferred tools found"),
        ));

        assert_eq!(call["title"], "select:Nonexistent");
        assert_eq!(
            role_of(&call),
            Some(&json!({"type": "tool_search", "matches": 0}))
        );
    }

    #[test]
    fn a_call_on_another_provider_carries_no_source() {
        let call = unknown_call("ToolSearch", &json!({}));
        assert_eq!(source_of(&folded_call_on("gemini", call.clone())), None);
        assert_eq!(source_of(&folded_call_on("", call)), None);
    }

    #[test]
    fn a_name_paseo_rewrote_from_an_mcp_tool_carries_no_source() {
        for provider in ["claude", "codex"] {
            let speak = unknown_call("speak", &json!({"text": "Done."}));
            assert_eq!(
                source_of(&folded_call_on(provider, speak)),
                None,
                "{provider}"
            );
        }
        let denied = json!({"type":"tool_call","callId":"permission-7c1e","name":"CodexMcpElicitation",
            "detail":{"type":"unknown","input":{"mode":"form"},"output":null},
            "metadata":{"permissionRequestId":"permission-7c1e","denied":true},
            "status":"failed","error":{"message":"Permission denied"}});
        assert_eq!(source_of(&folded_call_on("codex", denied)), None);
    }

    #[test]
    fn an_approved_plan_is_a_switch_mode_call_showing_the_plan() {
        let call = folded_call(
            json!({"type":"tool_call","callId":"toolu_01Q1NeHaDj86EHLbSHtG1biU",
            "name":"plan_approval",
            "detail":{"type":"plan","text":"## Plan\n\n1. Reply with the word done.\n2. Change nothing.\n"},
            "status":"completed","error":null,"metadata":{"approved":true}}),
        );

        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(call);
    }

    #[test]
    fn a_refused_plan_fails_showing_the_plan_then_the_refusal() {
        let call = folded_call(
            json!({"type":"tool_call","callId":"toolu_01AU88HTcAJGGHgeSVW2kBYA",
            "name":"ExitPlanMode",
            "detail":{"type":"plan","text":"## Plan\n\n1. Reply with the word done.\n"},
            "status":"failed",
            "error":{"type":"tool_result","content":"Refused for the test.","is_error":true,
                "tool_use_id":"toolu_01AU88HTcAJGGHgeSVW2kBYA"},
            "metadata":{"actionId":"reject","approved":false}}),
        );

        assert_eq!(call["title"], "Approve Plan");
        assert_eq!(call["status"], "failed");
        assert_eq!(
            call["content"],
            json!([{"type": "content", "content": {"type": "text",
                "text": "## Plan\n\n1. Reply with the word done.\n\nRefused for the test."}}])
        );
    }

    #[test]
    fn a_plan_awaiting_approval_asks_for_it_and_a_refusal_marked_completed_fails() {
        let plan = |status: &str, metadata: Value| {
            folded_call(
                json!({"type":"tool_call","callId":"toolu_01","name":"ExitPlanMode",
                "detail":{"type":"plan","text":"## Plan"},"status":status,"error":null,
                "metadata":metadata}),
            )
        };

        let awaiting = plan("running", Value::Null);
        assert_eq!(
            (&awaiting["title"], &awaiting["status"]),
            (&json!("Approve Plan"), &json!("in_progress"))
        );

        let refused = plan("completed", json!({"approved": false}));
        assert_eq!(
            (&refused["title"], &refused["status"]),
            (&json!("Approve Plan"), &json!("failed"))
        );
    }

    #[test]
    fn an_unknown_tool_shows_its_result_and_carries_its_raw_input_and_output() {
        let call = folded_call(
            json!({"type":"tool_call","callId":"toolu_01ESQZzLkvcR1zv5xXMR1aGM",
            "name":"mcp__context7__resolve-library-id",
            "detail":{"type":"unknown","input":{"libraryName":"croner","query":"croner nicknames"},
                "output":{"output":"Available Libraries:\n\n- Title: Croner"}},
            "status":"completed","error":null}),
        );

        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(call);
    }

    #[test]
    fn an_unknown_tools_structured_result_shows_as_json() {
        let call = folded_call(
            json!({"type":"tool_call","callId":"toolu_014Ynzqm5jhtNBA23AZDsqxC",
            "name":"mcp__paseo__archive_agent",
            "detail":{"type":"unknown","input":{"agentId":"315a8678-10df-4a51-9196-eb73f7e79f2a"},
                "output":{"output":{"success":true}}},
            "status":"completed","error":null}),
        );

        assert_eq!(
            call["content"],
            json!([{"type": "content", "content": {"type": "text",
                "text": "```json\n{\n  \"success\": true\n}\n```"}}])
        );
        assert_eq!(call["rawOutput"], json!({"success": true}));
    }

    #[test]
    fn a_refused_plan_sent_as_unknown_fails_showing_the_refusal() {
        let call = folded_call(
            json!({"type":"tool_call","callId":"toolu_01AU88HTcAJGGHgeSVW2kBYA",
            "name":"ExitPlanMode","detail":{"type":"unknown","input":{},"output":null},
            "status":"failed",
            "error":{"type":"tool_result","content":"Refused for the test.","is_error":true,
                "tool_use_id":"toolu_01AU88HTcAJGGHgeSVW2kBYA"}}),
        );

        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(call);
    }

    #[test]
    fn an_unknown_tool_that_failed_shows_its_error_and_has_no_raw_output() {
        let call = folded_call(
            json!({"type":"tool_call","callId":"toolu_01AU88HTcAJGGHgeSVW2kBYA",
            "name":"WebSearch","detail":{"type":"unknown","input":{},"output":null},
            "status":"failed",
            "error":{"type":"tool_result","content":"Refused for the test.","is_error":true,
                "tool_use_id":"toolu_01AU88HTcAJGGHgeSVW2kBYA"}}),
        );

        assert_eq!(
            call["content"],
            json!([{"type": "content", "content": {"type": "text", "text": "Refused for the test."}}])
        );
        assert_eq!(call["rawInput"], json!({}));
        assert_eq!(call.get("rawOutput"), None);
    }

    fn ask_call(questions: &Value) -> Value {
        json!({"type":"tool_call","callId":"toolu_01NHoUnPCSiAo1JqY2H8gh7f",
        "name":"AskUserQuestion","detail":{"type":"unknown",
            "input":{"questions":questions},"output":null},
        "status":"running","error":null})
    }

    fn question(text: &str) -> Value {
        json!({"question":text,"header":"Scroll","multiSelect":false,
            "options":[{"label":"Works","description":"The box stays above the fade."}]})
    }

    fn notification_call(text: &str) -> Value {
        json!({"type":"tool_call","callId":"task_notification_531ed812-b1e1-4faf-ba48-53f409aea746",
        "name":"task_notification",
        "detail":{"type":"plain_text","label":"Monitor event: \"iCloud placeholders\"","icon":"wrench","text":text},
        "metadata":{"synthetic":true,"source":"claude_task_notification","taskId":"bqq7hbjic"},
        "status":"completed","error":null})
    }

    fn role_of(call: &Value) -> Option<&Value> {
        call.pointer("/_meta/sh.uniji~1toolCall/role")
    }

    #[test]
    fn a_question_is_a_built_in_with_the_question_role() {
        let ask = folded_call(ask_call(&json!([question(
            "Does the line stay above the fade?"
        )])));

        assert_eq!(
            role_of(&ask).map(|role| &role["type"]),
            Some(&json!("question"))
        );
        assert_eq!(source_of(&ask), Some(&json!({"type": "builtin"})));
    }

    #[test]
    fn a_codex_question_is_a_built_in_with_the_question_role() {
        for name in ["request_user_input", "request_user_input_async"] {
            let call = folded_call_on(
                "codex",
                json!({"type":"tool_call","callId":"call_q1","name":name,
                "detail":{"type":"plain_text","icon":"brain","text":"Which database?"},
                "status":"completed","error":null}),
            );

            assert_eq!(role_of(&call), Some(&json!({"type": "question"})), "{name}");
            assert_eq!(
                source_of(&call),
                Some(&json!({"type": "builtin"})),
                "{name}"
            );
        }
    }

    #[test]
    fn a_task_notification_is_a_notice_with_no_source() {
        let notice = folded_call(notification_call("Monitor event: \"iCloud placeholders\""));

        assert_eq!(role_of(&notice), Some(&json!({"type": "task_report"})));
        assert_eq!(source_of(&notice), None);
    }

    const SUITE_CALL: &str = "toolu_01RMXGCPahUdPBWyK2Up5SSE";

    fn notice_reporting_on(origin: &str) -> Value {
        json!({"type":"tool_call","callId":"task_notification_b7x2k9q1m",
        "name":"task_notification",
        "detail":{"type":"plain_text","label":"Run the full UnijiModel suite with the fix","icon":"wrench"},
        "metadata":{"synthetic":true,"source":"claude_task_notification","taskId":"b7x2k9q1m",
            "toolUseId":origin,"status":"completed"},
        "status":"completed","error":null})
    }

    #[test]
    fn a_notice_names_the_call_it_reports_on() {
        let mut transcript = Transcript::new("a".into(), None).with_provider("claude");
        let suite = json!({"type":"tool_call","callId":SUITE_CALL,"name":"Bash",
            "detail":{"type":"shell","command":"swift test --package-path apple/UnijiModel"},
            "status":"completed","error":null});
        transcript.apply(&item(suite), Some("t1"), 1);
        transcript.apply(&item(notice_reporting_on(SUITE_CALL)), Some("t1"), 2);

        let notice = transcript
            .entries()
            .iter()
            .map(|entry| wire(&entry.body))
            .find(|call| call["name"] == "task_notification")
            .expect("the notice is an entry");
        assert_eq!(
            role_of(&notice),
            Some(&json!({"type": "task_report", "origin": SUITE_CALL}))
        );
    }

    #[test]
    fn a_notice_whose_origin_is_not_in_the_timeline_still_names_it() {
        let notice = folded_call(notice_reporting_on(SUITE_CALL));

        assert_eq!(
            role_of(&notice),
            Some(&json!({"type": "task_report", "origin": SUITE_CALL}))
        );
    }

    #[test]
    fn a_question_name_on_another_provider_has_no_role() {
        let call = folded_call_on("omp", unknown_call("AskUserQuestion", &json!({})));

        assert_eq!(role_of(&call), None);
    }

    #[test]
    fn a_single_question_titles_its_ask_and_several_ask_for_input() {
        let ask = |questions: Value| folded_call(ask_call(&questions));

        assert_eq!(
            ask(json!([question("Does the line stay above the fade?")]))["title"],
            "Does the line stay above the fade?"
        );
        assert_eq!(
            ask(json!([question("One?"), question("Two?")]))["title"],
            "Asking for your input"
        );
    }

    const ANSWERED: &str = "Your questions have been answered: ";
    const CONTINUE: &str = ". You can now continue with these answers in mind.";

    fn settled_ask(
        questions: &Value,
        status: &str,
        output: Option<&str>,
        error: Option<&str>,
    ) -> Value {
        let mut call = ask_call(questions);
        call["status"] = json!(status);
        call["detail"]["output"] = output.map_or(Value::Null, |text| json!({"output": text}));
        call["error"] = error.map_or(Value::Null, |text| {
            json!({"type":"tool_result","content":text,"is_error":true,
                "tool_use_id":"toolu_01NHoUnPCSiAo1JqY2H8gh7f"})
        });
        call
    }

    fn answered(questions: &Value, sentence: &str) -> Value {
        folded_call(settled_ask(questions, "completed", Some(sentence), None))
    }

    fn shell_call(status: &str, error: &Value) -> Value {
        json!({"type":"tool_call","callId":"toolu_01Rm","name":"Bash","status":status,"error":error,
            "detail":{"type":"shell","command":"rm -rf build","cwd":"/repo"}})
    }

    fn request(value: Value) -> PermissionRequest {
        serde_json::from_value(value).expect("a permission request")
    }

    fn asks(transcript: &Transcript) -> (Vec<ElicitationBody>, Vec<PermissionBody>) {
        let mut questions = Vec::new();
        let mut permissions = Vec::new();
        for entry in transcript.entries() {
            match &entry.body {
                EntryBody::Elicitation(body) => questions.push(body.clone()),
                EntryBody::Permission(body) => permissions.push(body.clone()),
                _ => {}
            }
        }
        (questions, permissions)
    }

    #[test]
    fn a_restarted_fold_recalls_the_answered_question_and_the_refusal() {
        let questions = json!([question("Does the line stay above the fade?")]);
        let asking = ask_call(&questions);
        let answered = settled_ask(
            &questions,
            "completed",
            Some(&format!(
                "{ANSWERED}\"Does the line stay above the fade?\"=\"Works\"{CONTINUE}"
            )),
            None,
        );
        let refused = shell_call("failed", &json!({"message": "Permission denied"}));
        let refused_by_claude = shell_call(
            "failed",
            &json!({"type":"tool_result","content":"Permission request denied","is_error":true}),
        );
        let history = [
            asking.clone(),
            answered.clone(),
            shell_call("running", &Value::Null),
            refused.clone(),
            refused_by_claude.clone(),
        ];

        let mut live =
            Transcript::new("a".into(), Some(PathBuf::from("/repo"))).with_provider("claude");
        live.apply(&item(asking), Some("t1"), 1);
        let question_request = request(
            json!({"id":"5d1e","name":"AskUserQuestion","kind":"question",
            "input":{"questions":[{"question":"Does the line stay above the fade?","header":"Scroll",
                "multiSelect":false,"allowOther":true,
                "options":[{"label":"Works","description":"The box stays above the fade."}]}]},
            "metadata":{"toolUseId":"toolu_01NHoUnPCSiAo1JqY2H8gh7f"}}),
        );
        let (schema, tool_call_id) = map::question(&question_request).expect("a question");
        live.record_elicitation(
            ElicitationBody::form(
                ElicitationId::new("elicitation-1"),
                tool_call_id,
                String::new(),
                schema.clone(),
                2,
            ),
            2,
        );
        let picked = json!({"behavior":"allow","updatedInput":{"answers":{"Scroll":"Works"}}});
        live.resolve_elicitation(
            &ElicitationId::new("elicitation-1"),
            map::question_outcome(&schema, &picked),
            3,
        );
        live.apply(&item(answered), Some("t1"), 4);
        live.apply(&item(shell_call("running", &Value::Null)), Some("t1"), 5);
        let shell_request = request(json!({"id":"7f0c","name":"Bash","kind":"tool",
            "detail":{"type":"shell","command":"rm -rf build","cwd":"/repo"},
            "metadata":{"toolUseId":"toolu_01Rm"}}));
        live.record_permission(
            &map::permission("a", &shell_request, Some(Path::new("/repo"))),
            6,
        );
        live.resolve_permission(
            "a/7f0c",
            &v2::RequestPermissionOutcome::Selected(v2::SelectedPermissionOutcome::new("deny")),
            7,
        );
        live.apply(&item(refused), Some("t1"), 8);
        live.apply(&item(refused_by_claude), Some("t1"), 9);

        let mut restarted =
            Transcript::new("a".into(), Some(PathBuf::from("/repo"))).with_provider("claude");
        restarted.seed(&timeline(&history, "t1"), false);

        let (asked_live, refused_live) = asks(&live);
        let (asked_again, refused_again) = asks(&restarted);
        assert_eq!(asked_again.len(), 1);
        assert_eq!(refused_again.len(), 1);
        let question = |body: &ElicitationBody| {
            (
                body.tool_call_id.clone(),
                serde_json::to_value(&body.requested_schema).expect("a schema"),
                serde_json::to_value(&body.response).expect("a response"),
            )
        };
        assert_eq!(question(&asked_again[0]), question(&asked_live[0]));
        assert_eq!(
            serde_json::to_value(&asked_again[0].response).expect("a response")["content"],
            json!({"q1": "Works"})
        );
        let refusal = |body: &PermissionBody| {
            serde_json::to_value((&body.title, &body.subject, &body.options, &body.outcome))
                .expect("a permission")
        };
        assert_eq!(refusal(&refused_again[0]), refusal(&refused_live[0]));
        assert!(refused_again[0].outcome.is_some());
    }

    fn call_rows(transcript: &Transcript) -> Vec<(String, Value)> {
        transcript
            .entries()
            .iter()
            .filter_map(|entry| match &entry.body {
                EntryBody::ToolCallUpdate(call) => Some((
                    call.tool_call_id.to_string(),
                    serde_json::to_value(&call.status).expect("a status"),
                )),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn a_permission_naming_its_call_leaves_one_row_per_operation() {
        for (provider, metadata, detail) in [
            (
                "claude",
                json!({"toolUseId": "op_1"}),
                json!({"type":"edit","filePath":"src/lib.rs","oldString":"a\n","newString":"b\n"}),
            ),
            (
                "claude",
                json!({"toolUseId": "op_1"}),
                json!({"type":"write","filePath":"/repo/a.txt","content":"a\n"}),
            ),
            (
                "codex",
                json!({"itemId": "op_1"}),
                json!({"type":"read","filePath":"/repo/a.txt"}),
            ),
        ] {
            let mut live =
                Transcript::new("a".into(), Some(PathBuf::from("/repo"))).with_provider(provider);
            live.apply(
                &item(json!({"type":"tool_call","callId":"op_1","name":"Edit",
                    "status":"running","error":null,"detail":detail})),
                Some("t1"),
                1,
            );
            let asked = request(json!({"id":"p1","name":"Edit","kind":"tool",
                "detail":detail,"metadata":metadata}));
            live.record_permission(&map::permission("a", &asked, Some(Path::new("/repo"))), 2);
            live.resolve_permission(
                "a/p1",
                &v2::RequestPermissionOutcome::Selected(v2::SelectedPermissionOutcome::new(
                    "allow",
                )),
                3,
            );

            assert_eq!(
                call_rows(&live),
                [("op_1".to_string(), json!("in_progress"))],
                "{detail}"
            );
        }
    }

    #[test]
    fn a_permission_naming_a_call_the_timeline_never_reports_ends_that_call() {
        for (choice, status) in [("allow", "completed"), ("deny", "cancelled")] {
            let mut live = Transcript::new("a".into(), Some(PathBuf::from("/repo")));
            let asked = request(json!({"id":"p1","name":"Write","kind":"tool",
                "detail":{"type":"write","filePath":"/repo/a.txt","content":"a\n"},
                "metadata":{"toolUseId":"op_1"}}));
            live.record_permission(&map::permission("a", &asked, None), 1);
            live.resolve_permission(
                "a/p1",
                &v2::RequestPermissionOutcome::Selected(v2::SelectedPermissionOutcome::new(choice)),
                2,
            );

            assert_eq!(call_rows(&live), [("op_1".to_string(), json!(status))]);
        }
    }

    #[test]
    fn a_permission_naming_no_call_ends_the_call_minted_for_it() {
        let mut live = Transcript::new("a".into(), Some(PathBuf::from("/repo")));
        let asked = request(json!({"id":"p1","name":"Write","kind":"tool",
            "detail":{"type":"write","filePath":"/repo/a.txt","content":"a\n"}}));
        live.record_permission(&map::permission("a", &asked, None), 1);
        live.resolve_permission(
            "a/p1",
            &v2::RequestPermissionOutcome::Selected(v2::SelectedPermissionOutcome::new("deny")),
            2,
        );

        assert_eq!(call_rows(&live), [("a/p1".to_string(), json!("cancelled"))]);
    }

    #[test]
    fn a_restart_recalls_how_an_unanswered_question_ended() {
        let questions = json!([question("One?")]);
        let response_of = |call: Value| {
            let mut transcript = Transcript::new("a".into(), None).with_provider("claude");
            transcript.seed(&timeline(&[call], "t1"), false);
            asks(&transcript)
                .0
                .first()
                .map(|asked| serde_json::to_value(&asked.response).expect("a response"))
        };

        let skipped = settled_ask(&questions, "completed", Some(NOT_ANSWERED), None);
        assert_eq!(response_of(skipped), Some(json!({"action": "decline"})));
        let dismissed = settled_ask(&questions, "failed", None, Some("Dismissed by user"));
        assert_eq!(response_of(dismissed), Some(json!({"action": "cancel"})));
        assert_eq!(response_of(ask_call(&questions)), None);
    }

    #[test]
    fn a_failure_that_no_deny_wrote_recalls_no_permission() {
        let mut transcript = Transcript::new("a".into(), None).with_provider("claude");
        let failed = shell_call(
            "failed",
            &json!({"type":"tool_result","content":"Exit code 1","is_error":true}),
        );
        let refused_with_a_reason = shell_call("failed", &json!({"message": "Not on main"}));
        transcript.seed(&timeline(&[failed, refused_with_a_reason], "t1"), false);

        assert_eq!(asks(&transcript).1, []);
    }

    fn answers_of(call: &Value) -> Vec<Option<&str>> {
        role_of(call)
            .and_then(|role| role["questions"].as_array())
            .map(|questions| {
                questions
                    .iter()
                    .map(|asked| asked["answer"].as_str())
                    .collect()
            })
            .unwrap_or_default()
    }

    fn declined_of(call: &Value) -> Option<&Value> {
        role_of(call).and_then(|role| role.get("declined"))
    }

    #[test]
    fn a_single_answered_question_carries_its_options_and_answer() {
        let call = answered(
            &json!([question("Does the line stay above the fade?")]),
            &format!("{ANSWERED}\"Does the line stay above the fade?\"=\"Works\"{CONTINUE}"),
        );

        assert_eq!(
            role_of(&call),
            Some(&json!({"type": "question", "questions": [
                {"question": "Does the line stay above the fade?", "header": "Scroll",
                 "options": [{"label": "Works", "description": "The box stays above the fade."}],
                 "answer": "Works"}]}))
        );
    }

    #[test]
    fn several_answered_questions_each_carry_their_answer_in_the_order_asked() {
        let mut several = question("One?");
        several["multiSelect"] = json!(true);
        let call = answered(
            &json!([several, question("Two?")]),
            "The user answered: \"One?\"=\"A, b\", \"Two?\"=\"Works\". Read the answers carefully — \
             they may request clarification, changes, or that you not proceed — and follow what \
             they actually say.",
        );

        assert_eq!(answers_of(&call), [Some("A, b"), Some("Works")]);
        let questions = &role_of(&call).expect("a role")["questions"];
        assert_eq!(questions[0]["multiSelect"], json!(true));
        assert_eq!(questions[1].get("multiSelect"), None);
        assert_eq!(declined_of(&call), None);
    }

    #[test]
    fn a_question_quoting_text_still_reads_its_answer() {
        let asked = "Mark \"💾 Check NAS\" done? x=\"y\", z";
        let call = answered(
            &json!([question(asked), question("Two?")]),
            &format!(
                "{ANSWERED}\"{asked}\"=\"Complete, \"new\" reminder\", \"Two?\"=\"No\"{CONTINUE}"
            ),
        );

        assert_eq!(
            answers_of(&call),
            [Some("Complete, \"new\" reminder"), Some("No")]
        );
    }

    #[test]
    fn a_question_left_out_of_the_sentence_carries_no_answer() {
        let call = answered(
            &json!([question("One?"), question("Two?")]),
            &format!("{ANSWERED}\"Two?\"=\"Works\"{CONTINUE}"),
        );

        assert_eq!(answers_of(&call), [None, Some("Works")]);
        assert_eq!(declined_of(&call), None);
    }

    #[test]
    fn a_declined_question_is_told_from_an_answered_one() {
        let asked = json!([question("One?")]);
        for call in [
            settled_ask(
                &asked,
                "failed",
                None,
                Some(
                    "The user doesn't want to proceed with this tool use. The tool use was rejected \
                 (eg. if it was a file edit, the new_string was NOT written to the file). STOP \
                 what you are doing and wait for the user to tell you how to proceed.",
                ),
            ),
            settled_ask(&asked, "failed", None, Some("Cancelled by user")),
            settled_ask(
                &asked,
                "completed",
                Some("The user did not answer the questions."),
                None,
            ),
        ] {
            let call = folded_call(call);
            assert_eq!(declined_of(&call), Some(&json!(true)), "{call}");
            assert_eq!(answers_of(&call), [None], "{call}");
        }

        let mut unlisted = settled_ask(&asked, "failed", None, Some("Dismissed by user"));
        unlisted["detail"]["input"] = json!({});
        assert_eq!(
            role_of(&folded_call(unlisted)),
            Some(&json!({"type": "question", "declined": true}))
        );
    }

    #[test]
    fn an_interrupted_or_unread_question_is_neither_answered_nor_declined() {
        let asked = json!([question("One?")]);
        for call in [
            settled_ask(
                &asked,
                "failed",
                None,
                Some(
                    "[Tool call interrupted: the session ended before this call's result was recorded]",
                ),
            ),
            settled_ask(
                &asked,
                "completed",
                Some("Answers: \"One?\"=\"Works\""),
                None,
            ),
            settled_ask(
                &asked,
                "failed",
                None,
                Some(
                    "<tool_use_error>InputValidationError: options must hold 2-4 items</tool_use_error>",
                ),
            ),
            settled_ask(&asked, "failed", None, None),
        ] {
            let call = folded_call(call);
            assert_eq!(declined_of(&call), None, "{call}");
            assert_eq!(answers_of(&call), [None], "{call}");
        }
    }

    #[test]
    fn a_pending_question_carries_its_questions_and_no_answer() {
        let call = folded_call(ask_call(&json!([question("One?")])));

        assert_eq!(answers_of(&call), [None]);
        assert_eq!(declined_of(&call), None);
    }

    #[test]
    fn an_answered_question_patches_its_role() {
        let asked = json!([question("One?")]);
        let mut transcript = Transcript::new("a".into(), None).with_provider("claude");
        transcript.apply(&item(ask_call(&asked)), Some("t1"), 1);
        let sentence = format!("{ANSWERED}\"One?\"=\"Works\"{CONTINUE}");
        let done = settled_ask(&asked, "completed", Some(&sentence), None);
        transcript.apply(&item(done), Some("t1"), 2);

        assert_eq!(transcript.entries().len(), 1);
        assert_eq!(
            answers_of(&wire(&transcript.entries()[0].body)),
            [Some("Works")]
        );
    }

    /// Paseo 0.20 `deriveClaudeQuestionDetail`: only the answered questions, in asking order.
    fn answered_as_text(label: &str, text: &str) -> Value {
        json!({"type":"tool_call","callId":"toolu_01NHoUnPCSiAo1JqY2H8gh7f",
        "name":"AskUserQuestion","detail":{"type":"plain_text","label":label,"text":text},
        "status":"completed","error":null})
    }

    #[test]
    fn an_answered_question_settled_as_text_keeps_its_questions_and_answers() {
        let mut several = question("One?");
        several["multiSelect"] = json!(true);
        let asked = json!([several, question("Two?"), question("Three?")]);
        let mut transcript = Transcript::new("a".into(), None).with_provider("claude");
        transcript.apply(&item(ask_call(&asked)), Some("t1"), 1);
        let done = answered_as_text("One?", "One?\nA, b\n\nThree?\nWorks\n\nand more");
        transcript.apply(&item(done), Some("t1"), 2);

        assert_eq!(transcript.entries().len(), 1);
        let call = wire(&transcript.entries()[0].body);
        assert_eq!(
            answers_of(&call),
            [Some("A, b"), None, Some("Works\n\nand more")]
        );
        let questions = &role_of(&call).expect("a role")["questions"];
        assert_eq!(questions[0]["multiSelect"], json!(true));
        assert_eq!(questions[1]["options"][0]["label"], json!("Works"));
        assert_eq!(declined_of(&call), None);
        assert_eq!(call["title"], "Asking for your input");
        assert_eq!(call["rawInput"], json!({"questions": asked}));
    }

    #[test]
    fn an_answered_question_settled_as_text_reads_it_whatever_it_says() {
        let settled = |asked: Value, text: &str| {
            let rows = [ask_call(&asked), answered_as_text("", text)];
            let mut live = Transcript::new("a".into(), None).with_provider("claude");
            for row in &rows {
                live.apply(&item(row.clone()), Some("t1"), 1);
            }
            let mut seeded = Transcript::new("a".into(), None).with_provider("claude");
            seeded.seed(&timeline(&rows, "t1"), false);
            let read = |transcript: &Transcript| {
                let call = wire(&transcript.entries()[0].body);
                let answers: Vec<Option<String>> = answers_of(&call)
                    .into_iter()
                    .map(|answer| answer.map(str::to_string))
                    .collect();
                (answers, declined_of(&call).cloned())
            };
            assert_eq!(read(&live), read(&seeded));
            read(&live)
        };

        assert_eq!(
            settled(
                json!([question("One?"), question("One?\nPlease explain.")]),
                "One?\nPlease explain.\nBecause it works",
            ),
            (vec![None, Some("Because it works".to_string())], None)
        );
        assert_eq!(
            settled(
                json!([question("One?\nPlease explain."), question("One?")]),
                "One?\nPlease explain.\nBecause it works\n\nOne?\nYes",
            ),
            (
                vec![
                    Some("Because it works".to_string()),
                    Some("Yes".to_string())
                ],
                None
            )
        );
        assert_eq!(
            settled(
                json!([question("One?"), question("Two?")]),
                "One?\nFirst line\n\n\nTwo?\nYes",
            ),
            (
                vec![Some("First line\n".to_string()), Some("Yes".to_string())],
                None
            )
        );
        assert_eq!(
            settled(json!([question("One?"), question("One?")]), "One?\nWorks",),
            (vec![Some("Works".to_string()), None], None)
        );
        assert_eq!(
            settled(
                json!([question("The user answered: what happened next?")]),
                "The user answered: what happened next?\nIt shipped",
            ),
            (vec![Some("It shipped".to_string())], None)
        );
    }

    #[test]
    fn an_answered_question_seeded_from_its_text_alone_reads_as_paseo_draws_it() {
        let text = "Which database?\nPostgres\n\nWhy?\nIt is there";
        let mut transcript = Transcript::new("a".into(), None).with_provider("claude");
        transcript.seed(
            &timeline(&[answered_as_text("Which database?", text)], "t1"),
            false,
        );

        let call = wire(&transcript.entries()[0].body);
        assert_eq!(call["title"], "Which database?");
        assert_eq!(
            call["content"],
            json!([{"type": "content", "content": {"type": "text", "text": text}}])
        );
        assert_eq!(role_of(&call), Some(&json!({"type": "question"})));
        assert_eq!(asks(&transcript).0.len(), 0);
    }

    #[test]
    fn a_skill_is_titled_with_the_skill_it_loads_and_shows_nothing() {
        let call = folded_call(
            json!({"type":"tool_call","callId":"toolu_012wrGN8F3NwqFD7KTP6x5HT","name":"Skill",
            "detail":{"type":"plain_text","label":"ship","icon":"sparkles","text":"Launching skill: ship"},
            "status":"completed","error":null}),
        );

        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(call);
    }

    #[test]
    fn a_task_notification_shows_its_event_or_result_not_its_envelope() {
        let notification = |text: &str| folded_call(notification_call(text));

        let event = notification(
            "<task-notification>\n<task-id>bqq7hbjic</task-id>\n<summary>Monitor event: \"iCloud placeholders\"</summary>\n<event>dataless=2594</event>\n</task-notification>",
        );
        assert_eq!(event["title"], "Monitor event: \"iCloud placeholders\"");
        assert_eq!(
            event["content"],
            json!([{"type": "content", "content": {"type": "text", "text": "dataless=2594"}}])
        );

        let result = notification(
            "<task-notification>\n<task-id>a579653dbf33ea2f0</task-id>\n<status>completed</status>\n<summary>Agent finished</summary>\n<note>It may notify more than once.</note>\n<result>## 1. Methods\n\nThe report.</result>\n<usage>tokens: 1</usage>\n</task-notification>",
        );
        assert_eq!(
            result["content"],
            json!([{"type": "content", "content": {"type": "text", "text": "## 1. Methods\n\nThe report."}}])
        );

        let bare = notification("Monitor event: \"iCloud placeholders\"");
        assert_eq!(bare.get("content"), None);
    }

    fn notice_titled(label: &str, text: &str) -> Value {
        folded_call(
            json!({"type":"tool_call","callId":"task_notification_bx4nq81lw",
            "name":"task_notification",
            "detail":{"type":"plain_text","label":label,"icon":"wrench","text":text},
            "metadata":{"synthetic":true,"source":"claude_task_notification","taskId":"bx4nq81lw"},
            "status":"completed","error":null}),
        )
    }

    #[test]
    fn a_notice_reads_its_title_and_text_unescaped() {
        let notice = notice_titled(
            "Background command \"cargo test 2&gt;&amp;1 | tail -5\" completed (exit code 0)",
            "<task-notification>\n<task-id>bx4nq81lw</task-id>\n<summary>Background command \"cargo test 2&gt;&amp;1 | tail -5\" completed (exit code 0)</summary>\n<event>&lt;ok&gt; &quot;12 passed&quot; &#39;0 failed&#39; &apos;1 skipped&apos; &amp;gt;</event>\n</task-notification>",
        );

        assert_eq!(
            notice["title"],
            "Background command \"cargo test 2>&1 | tail -5\" completed (exit code 0)"
        );
        assert_eq!(
            notice["content"],
            json!([{"type": "content", "content": {"type": "text",
                "text": "<ok> \"12 passed\" '0 failed' '1 skipped' &gt;"}}])
        );
    }

    #[test]
    fn a_notice_title_without_entities_passes_through() {
        let label = "Monitor event: \"R&D builds\" & more; a &unknown; one";
        let envelope =
            format!("<task-notification>\n<summary>{label}</summary>\n</task-notification>");

        assert_eq!(notice_titled(label, &envelope)["title"], label);
    }

    #[test]
    fn a_notice_title_from_a_system_record_keeps_its_literal_entities() {
        let notice = notice_titled(
            "Review &amp; output",
            "<task-notification>\n<summary>Review &amp;amp; output</summary>\n</task-notification>",
        );

        assert_eq!(notice["title"], "Review &amp; output");
    }

    #[test]
    fn plain_text_from_another_tool_is_titled_by_its_label_and_shows_its_text() {
        let call = folded_call(
            json!({"type":"tool_call","callId":"toolu_01AT3Y7fUq9x2WwuBbAYUe8D","name":"other",
            "detail":{"type":"plain_text","label":"Skill","text":"Launching skill: close","icon":"wrench"},
            "metadata":{"kind":"other","title":"Skill"},"status":"completed","error":null}),
        );

        assert_eq!(call["title"], "Skill");
        assert_eq!(
            call["content"],
            json!([{"type": "content", "content": {"type": "text", "text": "Launching skill: close"}}])
        );
    }

    #[test]
    fn a_shell_call_is_an_execute_call_showing_a_terminal_announced_before_it() {
        let mut transcript = Transcript::new("a".into(), None);
        transcript.apply(&codex_shell_call(), Some("t1"), 1);

        let [terminal, call] = transcript.entries() else {
            panic!("a terminal and its call, not {:?}", transcript.entries());
        };
        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!([wire(&terminal.body), wire(&call.body)]);
    }

    #[test]
    fn a_shell_call_without_a_cwd_or_exit_code_has_exited_with_neither() {
        let mut transcript = Transcript::new("a".into(), None);
        transcript.apply(
            &claude_shell_call("completed", &json!("ok\n"), &Value::Null),
            Some("t1"),
            1,
        );

        let terminal = wire(&transcript.entries()[0].body);
        assert_eq!(terminal.get("cwd"), None);
        assert_eq!(terminal["output"], json!({"data": base64("ok\n")}));
        assert_eq!(terminal["exitStatus"], json!({}));
        assert_eq!(wire(&transcript.entries()[1].body)["name"], "Bash");
    }

    #[test]
    fn a_failed_shell_calls_error_is_its_terminals_output() {
        let mut transcript = Transcript::new("a".into(), None);
        let error = json!({"type":"tool_result","content":"Exit code 2\nno such file",
            "is_error":true,"tool_use_id":"toolu_01"});
        transcript.apply(
            &claude_shell_call("failed", &Value::Null, &error),
            Some("t1"),
            1,
        );

        let terminal = wire(&transcript.entries()[0].body);
        assert_eq!(
            terminal["output"],
            json!({"data": base64("Exit code 2\nno such file")})
        );
        assert_eq!(terminal["exitStatus"], json!({}));
        let call = wire(&transcript.entries()[1].body);
        assert_eq!(call["status"], "failed");
        assert_eq!(
            call["content"],
            json!([{"type": "terminal", "terminalId": "toolu_01"}])
        );
    }

    #[test]
    fn a_failed_shell_call_with_output_keeps_its_error_after_it() {
        let mut transcript = Transcript::new("a".into(), None);
        transcript.apply(
            &claude_shell_call("failed", &json!("partial\n"), &json!("killed")),
            Some("t1"),
            1,
        );

        let terminal = wire(&transcript.entries()[0].body);
        assert_eq!(
            terminal["output"],
            json!({"data": base64("partial\nkilled")})
        );
    }

    #[test]
    fn a_running_shell_call_has_not_exited_and_its_completion_patches_its_terminal() {
        let mut transcript = Transcript::new("a".into(), None);
        transcript.apply(
            &claude_shell_call("running", &Value::Null, &Value::Null),
            Some("t1"),
            1,
        );
        assert_eq!(wire(&transcript.entries()[0].body).get("exitStatus"), None);

        let update = transcript.apply(
            &claude_shell_call("completed", &json!("ok\n"), &Value::Null),
            Some("t1"),
            2,
        );

        assert_eq!(transcript.entries().len(), 2);
        let [
            (Event::TranscriptUpdate(terminal), Some(_)),
            (Event::TranscriptUpdate(call), Some(_)),
        ] = update.as_slice()
        else {
            panic!("two updates, not {update:?}");
        };
        assert_eq!(terminal.entry_id, transcript.entries()[0].id);
        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(Value::Object(terminal.body.0.clone()));
        assert_eq!(call.entry_id, transcript.entries()[1].id);
    }

    #[test]
    fn every_call_carries_its_tool_name() {
        let mut transcript = Transcript::new("a".into(), Some(PathBuf::from("/repo")));
        transcript.apply(&edit_call("src/lib.rs", "completed"), Some("t1"), 1);
        assert_eq!(wire(&transcript.entries()[0].body)["name"], "Edit");
    }

    #[test]
    fn a_relative_path_without_a_cwd_loses_its_diff_and_location() {
        let mut transcript = Transcript::new("a".into(), None);
        transcript.apply(&edit_call("src/lib.rs", "completed"), Some("t1"), 1);

        let body = wire(&transcript.entries()[0].body);
        assert_eq!(body["title"], "Edit src/lib.rs");
        assert!(
            body["content"]
                .as_array()
                .is_none_or(|items| items.iter().all(|item| item["type"] != "diff")),
            "{body}"
        );
        assert!(
            body["locations"].as_array().is_none_or(Vec::is_empty),
            "{body}"
        );
    }

    #[test]
    fn an_absolute_path_is_kept_and_a_relative_one_joins_the_cwd() {
        let transcript = Transcript::new("a".into(), Some(PathBuf::from("/repo")));
        assert_eq!(transcript.absolute("/x/y"), Some(PathBuf::from("/x/y")));
        assert_eq!(
            transcript.absolute("src/lib.rs"),
            Some(PathBuf::from("/repo/src/lib.rs"))
        );
        assert_eq!(
            Transcript::new("a".into(), None).absolute("src/lib.rs"),
            None
        );
    }

    #[test]
    fn an_image_is_a_link_block_inside_its_message() {
        let mut transcript = Transcript::new("a".into(), None);
        transcript.apply(
            &item(json!({"type":"assistant_message","text":"see "})),
            Some("t1"),
            1,
        );
        let linked = transcript.apply(
            &item(json!({"type":"assistant_message","text":"![Image](file:///t/a.png)"})),
            Some("t1"),
            2,
        );

        assert!(matches!(
            linked.as_slice(),
            [(Event::TranscriptAppend(append), Some(_))] if append.content["type"] == "resource_link"
        ));
        assert_eq!(
            texts(&transcript),
            [format!("Agent:see [{}]", media("/t/a.png"))]
        );
        let body = wire(&transcript.entries()[0].body);
        assert_eq!(body["content"][1]["title"], "Image");
    }

    #[test]
    fn an_image_not_on_this_disk_is_sized_once_read_elsewhere() {
        let mut transcript = Transcript::new("a".into(), None);
        transcript.apply(
            &item(json!({"type":"assistant_message","text":"see ![Image](file:///t/a.png)"})),
            Some("t1"),
            1,
        );
        let id = media_id_for(Path::new("/t/a.png"));
        assert_eq!(
            transcript.take_unsized_media(),
            [(id.clone(), PathBuf::from("/t/a.png"))]
        );
        assert_eq!(transcript.take_unsized_media(), []);

        let sized = transcript.sized(&id, 42, Some((30, 20)), 2);

        assert!(matches!(
            sized.as_slice(),
            [(Event::TranscriptUpdate(update), Some(_))] if update.entry_id == 1
        ));
        let link = &wire(&transcript.entries()[0].body)["content"][1];
        assert_eq!(link["size"], 42);
        assert_eq!(
            link["_meta"]["sh.uniji/media"],
            json!({"width": 30, "height": 20})
        );
        assert_eq!(link["title"], "Image");
        assert!(
            transcript.sized(&id, 42, Some((30, 20)), 3).is_empty(),
            "a sized link is left alone"
        );
    }

    #[test]
    fn an_image_alone_opens_a_message_holding_only_its_link() {
        let mut transcript = Transcript::new("a".into(), None);
        transcript.apply(
            &item(json!({"type":"assistant_message","text":"![Image](file:///t/a.png)"})),
            Some("t1"),
            1,
        );
        assert_eq!(
            texts(&transcript),
            [format!("Agent:[{}]", media("/t/a.png"))]
        );
    }

    fn todo(items: Value) -> TimelineItem {
        let mut todo = json!({"type":"todo"});
        todo["items"] = items;
        item(todo)
    }

    #[test]
    fn a_revised_todo_patches_the_one_plan() {
        let _snapshots = snapshot::settings().bind_to_scope();
        let mut transcript = Transcript::new("a".into(), None);
        transcript.apply(
            &todo(json!([{"text":"a","completed":false}])),
            Some("t1"),
            1,
        );
        transcript.close_open_turn(END_TURN, 2);
        let revised = transcript.apply(
            &todo(json!([{"text":"a","completed":true},{"text":"b","status":"in_progress"}])),
            Some("t2"),
            3,
        );

        let plans: Vec<_> = transcript
            .entries()
            .iter()
            .filter(|entry| matches!(entry.body, EntryBody::PlanUpdate(_)))
            .collect();
        assert_eq!(plans.len(), 1);
        assert!(matches!(
            revised.as_slice(),
            [(Event::TranscriptUpdate(update), Some(_))] if update.entry_id == plans[0].id
        ));
        assert_json_snapshot!(wire(&plans[0].body)["plan"]);
    }

    #[test]
    fn an_agent_error_is_an_error_entry_not_a_message() {
        let mut transcript = Transcript::new("a".into(), None);
        transcript.apply(
            &item(json!({"type":"error","message":"Rate limit reached"})),
            Some("t1"),
            1,
        );
        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(wire(&transcript.entries()[0].body));
    }

    fn failed_history(turn_id: Option<&str>) -> Vec<TimelineEntry> {
        let row = |item: Value, turn: Option<&str>, at: &str| json!({"item": item, "turnId": turn, "timestamp": at, "seqStart": 1, "seqEnd": 1});
        serde_json::from_value(json!([
            row(json!({"type":"user_message","text":"go"}), turn_id, "2026-10-05T00:00:01Z"),
            row(json!({"type":"assistant_message","text":"on it"}), turn_id, "2026-10-05T00:00:02Z"),
            row(
                json!({"type":"assistant_message","text":"[System Error] Rate limit reached\n\ncode: 429"}),
                None,
                "2026-10-05T00:00:03Z",
            ),
        ]))
        .expect("history")
    }

    #[test]
    fn a_failed_turn_folds_live_as_it_seeds_with_one_error() {
        for turn_id in [Some("t1"), None] {
            let history = failed_history(turn_id);
            let mut live = Transcript::new("a".into(), None);
            for entry in &history {
                live.apply(
                    &entry.item,
                    entry.turn_id.as_deref(),
                    millis(&entry.timestamp),
                );
            }
            live.record_turn_failure(
                "Rate limit reached",
                Some("429"),
                millis("2026-10-05T00:00:03Z"),
            );
            let mut seeded = Transcript::new("a".into(), None);
            seeded.seed(&history, false);

            assert_eq!(live.entries(), seeded.entries(), "turn id {turn_id:?}");
            assert_eq!(
                texts(&live),
                [
                    "User:go",
                    "Agent:on it",
                    "error:Rate limit reached",
                    "end:error"
                ],
                "turn id {turn_id:?}"
            );
            assert_eq!(
                errors(&live),
                [ErrorBody {
                    message: "Rate limit reached".into(),
                    code: Some("429".into()),
                    failure: None,
                }],
                "turn id {turn_id:?}"
            );
        }
    }

    fn errors(transcript: &Transcript) -> Vec<ErrorBody> {
        transcript
            .entries()
            .iter()
            .filter_map(|entry| match &entry.body {
                EntryBody::Error(error) => Some(error.clone()),
                _ => None,
            })
            .collect()
    }

    fn system_error_row(text: &str) -> Vec<ErrorBody> {
        let mut transcript = Transcript::new("a".into(), None);
        transcript.apply(
            &item(json!({"type":"assistant_message","text":text})),
            None,
            1,
        );
        errors(&transcript)
    }

    #[test]
    fn a_system_error_row_without_a_code_keeps_its_whole_text() {
        assert_eq!(
            system_error_row("[System Error] Provider run failed\n\nsocket hang up"),
            [ErrorBody {
                message: "Provider run failed\n\nsocket hang up".into(),
                code: None,
                failure: None,
            }]
        );
    }

    #[test]
    fn a_system_error_row_lifts_its_code_and_keeps_the_diagnostic() {
        assert_eq!(
            system_error_row("[System Error] Rate limit reached\n\ncode: 429\n\nretry in 30s"),
            [ErrorBody {
                message: "Rate limit reached\n\nretry in 30s".into(),
                code: Some("429".into()),
                failure: None,
            }]
        );
    }

    #[test]
    fn a_multi_paragraph_error_keeps_its_code_and_folds_once() {
        let mut transcript = Transcript::new("a".into(), None);
        transcript.apply(
            &item(json!({"type":"assistant_message",
                "text":"[System Error] Request failed\n\nDetails\n\ncode: 429"})),
            None,
            1,
        );
        transcript.record_turn_failure("Request failed\n\nDetails", Some("429"), 2);
        assert_eq!(
            errors(&transcript),
            [ErrorBody {
                message: "Request failed\n\nDetails".into(),
                code: Some("429".into()),
                failure: None,
            }]
        );
    }

    #[test]
    fn a_failed_turn_ends_with_acps_error_carrying_paseos_code() {
        let mut transcript = Transcript::new("a".into(), None);
        transcript.apply(
            &item(json!({"type":"user_message","text":"go"})),
            Some("t1"),
            1,
        );
        let ended: Vec<StateUpdateNotification> = transcript
            .record_turn_failure("Rate limit reached", Some("429"), 2)
            .iter()
            .filter_map(|(event, _)| event.turn_end().cloned())
            .collect();
        assert_eq!(
            ended,
            [StateUpdateNotification::turn_ended(
                "a".into(),
                STOP_ERROR.into(),
                Some(RpcError {
                    code: error_code::INTERNAL_ERROR,
                    message: "Rate limit reached".into(),
                    data: Some(json!({"code": "429"})),
                }),
            )]
        );
    }

    #[test]
    fn a_turn_failure_after_its_turn_closed_does_not_fail_the_next() {
        let mut transcript = Transcript::new("a".into(), None);
        transcript.apply(
            &item(json!({"type":"user_message","text":"go"})),
            Some("t1"),
            1,
        );
        transcript.close_open_turn(END_TURN, 2);
        transcript.record_turn_failure("late", None, 3);
        transcript.apply(
            &item(json!({"type":"user_message","text":"again"})),
            Some("t2"),
            4,
        );
        transcript.close_open_turn(END_TURN, 5);
        assert_eq!(
            texts(&transcript).last().map(String::as_str),
            Some("end:end_turn")
        );
    }

    #[test]
    fn a_turn_failure_without_its_system_error_row_still_records_the_error() {
        let mut transcript = Transcript::new("a".into(), None);
        transcript.apply(
            &item(json!({"type":"user_message","text":"go"})),
            Some("t1"),
            1,
        );
        transcript.record_turn_failure("Rate limit reached", Some(" 429 "), 2);
        transcript.record_turn_failure("Rate limit reached", Some("429"), 3);
        assert_eq!(
            texts(&transcript),
            ["User:go", "error:Rate limit reached", "end:error"]
        );
        assert_eq!(
            errors(&transcript),
            [ErrorBody {
                message: "Rate limit reached".into(),
                code: Some("429".into()),
                failure: None,
            }]
        );
    }

    #[test]
    fn a_blank_failure_code_is_no_code() {
        let mut transcript = Transcript::new("a".into(), None);
        transcript.record_turn_failure("Rate limit reached", Some("  "), 1);
        assert_eq!(errors(&transcript)[0].code, None);
    }

    #[test]
    fn a_message_id_held_in_an_earlier_turn_is_minted_afresh() {
        let mut transcript = Transcript::new("a".into(), None);
        let said =
            |text: &str| item(json!({"type":"assistant_message","text":text,"messageId":"m1"}));
        transcript.apply(&said("one"), Some("t1"), 1);
        transcript.apply(&said("two"), Some("t2"), 2);

        let ids: Vec<_> = transcript
            .entries()
            .iter()
            .filter_map(|entry| entry.body.acp_id().map(|(_, id)| id))
            .collect();
        assert_eq!(ids, ["m1", "msg-3"]);
    }

    fn user_message_ids(transcript: &Transcript) -> Vec<String> {
        transcript
            .entries()
            .iter()
            .filter_map(|entry| match &entry.body {
                EntryBody::UserMessage(message) => Some(message.message_id.to_string()),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn a_user_message_keeps_paseos_client_message_id() {
        let mut transcript = Transcript::new("a".into(), None);
        transcript.apply(
            &item(json!({"type":"user_message","text":"go","clientMessageId":"uniji-1-0"})),
            Some("t1"),
            1,
        );
        assert_eq!(user_message_ids(&transcript), ["uniji-1-0"]);
    }

    #[test]
    fn a_hydrated_prompt_keeps_paseos_message_id() {
        let mut transcript = Transcript::new("a".into(), None);
        transcript.apply(
            &item(json!({"type":"user_message","text":"go","messageId":"prov-1"})),
            Some("t1"),
            1,
        );
        assert_eq!(user_message_ids(&transcript), ["prov-1"]);
    }

    #[test]
    fn a_reused_client_message_id_is_minted_afresh() {
        let mut transcript = Transcript::new("a".into(), None);
        let said = |text: &str| {
            item(json!({"type":"user_message","text":text,"clientMessageId":"uniji-1-0"}))
        };
        transcript.apply(&said("one"), Some("t1"), 1);
        transcript.apply(&said("two"), Some("t2"), 2);

        let ids = user_message_ids(&transcript);
        assert_eq!(ids[0], "uniji-1-0");
        assert!(ids[1].starts_with("msg-"), "{ids:?}");
    }

    #[test]
    fn a_message_keeps_an_id_a_thought_already_holds() {
        let mut transcript = Transcript::new("a".into(), None);
        transcript.apply(&item(reasoning("hmm")), Some("t1"), 1);
        let thought_id = transcript.entries()[0]
            .body
            .acp_id()
            .map(|(_, id)| id)
            .expect("a thought carries a messageId");
        transcript.apply(
            &item(json!({"type":"assistant_message","text":"said","messageId":thought_id})),
            Some("t2"),
            2,
        );

        let held: Vec<_> = transcript
            .entries()
            .iter()
            .filter_map(|entry| Some((entry.body.session_update(), entry.body.acp_id()?.1)))
            .collect();
        assert_eq!(
            held,
            [
                ("agent_thought", thought_id.clone()),
                ("agent_message", thought_id)
            ]
        );
    }

    #[test]
    fn a_message_id_resumed_past_a_tool_call_opens_a_minted_entry_below_it() {
        let mut transcript = Transcript::new("a".into(), None);
        let said =
            |text: &str| item(json!({"type":"assistant_message","text":text,"messageId":"m1"}));
        transcript.apply(&said("Read"), Some("t1"), 1);
        transcript.apply(&edit_call("/x.rs", "running"), Some("t1"), 2);
        transcript.apply(&said("ing"), Some("t1"), 3);

        assert_eq!(
            texts(&transcript),
            [
                "Agent:Read",
                "tool:\"Edit /x.rs\":\"in_progress\"",
                "Agent:ing"
            ]
        );
        let ids: Vec<_> = transcript
            .entries()
            .iter()
            .filter_map(|entry| entry.body.acp_id().map(|(_, id)| id))
            .collect();
        assert_eq!(ids, ["m1", "c1", "msg-3"]);
    }

    #[test]
    fn assistant_deltas_append_to_one_entry() {
        let mut transcript = Transcript::new("a".into(), None);
        transcript.apply(
            &item(json!({"type":"user_message","text":"hi"})),
            Some("t1"),
            1,
        );
        let first = transcript.apply(
            &item(json!({"type":"assistant_message","text":"Hel"})),
            Some("t1"),
            2,
        );
        let second = transcript.apply(
            &item(json!({"type":"assistant_message","text":"lo"})),
            Some("t1"),
            3,
        );
        assert!(matches!(first[0].0, Event::TranscriptEntry(_)));
        assert!(matches!(second[0].0, Event::TranscriptAppend(_)));
        assert_eq!(texts(&transcript), ["User:hi", "Agent:Hello"]);
        assert_eq!(transcript.seq(), 3);
    }

    #[test]
    fn two_assistant_chunks_of_one_message_are_two_blocks() {
        let mut transcript = Transcript::new("a".into(), None);
        for text in ["Hel", "lo"] {
            transcript.apply(
                &item(json!({"type":"assistant_message","text":text,"messageId":"m1"})),
                Some("t1"),
                1,
            );
        }
        let [entry] = transcript.entries() else {
            panic!("one message, got {:?}", transcript.entries());
        };
        assert_eq!(
            serde_json::to_value(&entry.body).expect("a body serialises")["content"],
            json!([{"type": "text", "text": "Hel"}, {"type": "text", "text": "lo"}])
        );
        assert_eq!(entry.body.text().as_deref(), Some("Hello"));
    }

    fn media(path: &str) -> String {
        uniji_protocol::prompt::media_uri(&crate::media::media_id_for(std::path::Path::new(path)))
    }

    #[test]
    fn merged_history_and_live_stream_fold_alike() {
        let mut live = Transcript::new("a".into(), None);
        for text in ["see ", "![Image](file:///t/a.png)", " done"] {
            live.apply(
                &item(json!({"type":"assistant_message","text":text})),
                Some("t1"),
                1,
            );
        }
        let mut seeded = Transcript::new("a".into(), None);
        let history: Vec<TimelineEntry> = serde_json::from_value(json!([
            {"item":{"type":"assistant_message","text":"see ![Image](file:///t/a.png) done"},
             "turnId":"t1","timestamp":"2026-10-03T00:00:00Z","seqStart":1,"seqEnd":3}
        ]))
        .expect("history");
        seeded.seed(&history, true);

        let expected = [format!("Agent:see [{}] done", media("/t/a.png"))];
        assert_eq!(texts(&live), expected);
        assert_eq!(texts(&seeded), expected);
        assert_eq!(live.entries()[0].body, seeded.entries()[0].body);
    }

    #[test]
    fn an_image_streamed_in_pieces_is_linked_live() {
        let mut live = Transcript::new("a".into(), None);
        for text in ["see ![be", "fore](/t/a", ".png) done"] {
            live.apply(
                &item(json!({"type":"assistant_message","text":text})),
                Some("t1"),
                1,
            );
        }
        assert_eq!(
            texts(&live),
            [format!("Agent:see [{}] done", media("/t/a.png"))]
        );
    }

    #[test]
    fn an_unclosed_image_is_released_by_the_next_item_or_turn_end() {
        let mut transcript = Transcript::new("a".into(), None);
        transcript.apply(
            &item(json!({"type":"assistant_message","text":"a ![b"})),
            Some("t1"),
            1,
        );
        assert_eq!(texts(&transcript), ["Agent:a "]);
        transcript.apply(&item(read_call("c1")), Some("t1"), 2);
        transcript.apply(
            &item(json!({"type":"assistant_message","text":"c ![d"})),
            Some("t1"),
            3,
        );
        transcript.close_open_turn(END_TURN, 4);
        assert_eq!(texts(&transcript)[0], "Agent:a ![b");
        assert_eq!(texts(&transcript)[2], "Agent:c ![d");
    }

    fn reasoning(text: &str) -> Value {
        json!({"type":"reasoning","text":text})
    }

    fn read_call(call_id: &str) -> Value {
        json!({"type":"tool_call","callId":call_id,"name":"Read",
            "detail":{"type":"read","filePath":"/t/a.rs"},"status":"completed","error":null})
    }

    fn progress_marks(transcript: &Transcript) -> Vec<bool> {
        transcript
            .entries()
            .iter()
            .filter(|entry| matches!(entry.body, EntryBody::AgentThought(_)))
            .map(|entry| {
                wire(&entry.body).pointer("/_meta/sh.uniji~1message/progressUpdate")
                    == Some(&json!(true))
            })
            .collect()
    }

    #[test]
    fn a_progress_update_is_marked_on_claudes_default_display() {
        let mut transcript = Transcript::new("a".into(), None)
            .with_provider("claude")
            .with_progress_updates(true);
        transcript.apply(&item(reasoning("Found it; editing next")), Some("t1"), 1);
        transcript.apply(&item(read_call("c1")), Some("t1"), 2);
        assert_eq!(progress_marks(&transcript), [true]);
    }

    #[test]
    fn reasoning_stays_a_plain_thought_under_summarized_display() {
        let mut transcript = Transcript::new("a".into(), None)
            .with_provider("claude")
            .with_progress_updates(false);
        transcript.apply(&item(reasoning("Weighing the two reads")), Some("t1"), 1);
        transcript.apply(&item(reasoning("Found it; editing next")), Some("t1"), 2);
        transcript.apply(&item(read_call("c1")), Some("t1"), 3);
        assert_eq!(progress_marks(&transcript), [false]);
        let thought = wire(&transcript.entries()[0].body);
        assert_eq!(
            thought.pointer("/_meta/sh.uniji~1message/progressUpdate"),
            None
        );
    }

    #[test]
    fn each_update_before_its_call_is_its_own_marked_thought() {
        let mut transcript = Transcript::new("a".into(), None)
            .with_provider("claude")
            .with_progress_updates(true);
        transcript.apply(&item(reasoning("Reading the fold")), Some("t1"), 1);
        transcript.apply(&item(read_call("c1")), Some("t1"), 2);
        transcript.apply(&item(reasoning("Now the hub")), Some("t1"), 3);
        transcript.apply(&item(read_call("c2")), Some("t1"), 4);
        let shape: Vec<String> = texts(&transcript)
            .into_iter()
            .map(|line| line.split(':').next().unwrap_or_default().to_string())
            .collect();
        assert_eq!(shape, ["thought", "tool", "thought", "tool"]);
        assert_eq!(progress_marks(&transcript), [true, true]);
    }

    #[test]
    fn a_changed_thinking_option_waits_for_the_next_turn() {
        let mut transcript = Transcript::new("a".into(), None)
            .with_provider("claude")
            .with_progress_updates(true);
        transcript.apply(&item(reasoning("Reading the fold")), Some("t1"), 1);
        transcript.apply(&item(read_call("c1")), Some("t1"), 2);
        transcript.set_progress_updates(false);
        transcript.apply(&item(reasoning("Now the hub")), Some("t1"), 3);
        transcript.apply(&item(read_call("c2")), Some("t1"), 4);
        transcript.apply(&item(reasoning("Weighing it")), Some("t2"), 5);
        assert_eq!(progress_marks(&transcript), [true, true, false]);
    }

    #[test]
    fn a_thinking_option_changed_between_turns_applies_at_once() {
        let mut transcript = Transcript::new("a".into(), None)
            .with_provider("claude")
            .with_progress_updates(false);
        transcript.apply(&item(reasoning("Weighing it")), Some("t1"), 1);
        transcript.close_open_turn(END_TURN, 2);
        transcript.set_progress_updates(true);
        transcript.apply(&item(reasoning("Reading the fold")), Some("t2"), 3);
        assert_eq!(progress_marks(&transcript), [false, true]);
    }

    #[test]
    fn seeded_and_live_progress_updates_fold_alike() {
        let items = [
            reasoning("Reading the fold"),
            read_call("c1"),
            reasoning("Now the hub"),
        ];
        let mut live = Transcript::new("a".into(), None)
            .with_provider("claude")
            .with_progress_updates(true);
        for (seq, value) in (1..).zip(&items) {
            live.apply(&item(value.clone()), Some("t1"), seq);
        }
        let mut seeded = Transcript::new("a".into(), None)
            .with_provider("claude")
            .with_progress_updates(true);
        let history: Vec<TimelineEntry> = serde_json::from_value(Value::Array(
            (1..)
                .zip(&items)
                .map(|(seq, value)| {
                    json!({"item":value,"turnId":"t1","timestamp":"2026-10-08T00:00:00Z","seqEnd":seq})
                })
                .collect(),
        ))
        .expect("history");
        seeded.seed(&history, true);

        assert_eq!(progress_marks(&live), [true, true]);
        let bodies = |transcript: &Transcript| -> Vec<Value> {
            transcript
                .entries()
                .iter()
                .map(|entry| wire(&entry.body))
                .collect()
        };
        assert_eq!(bodies(&live), bodies(&seeded));
    }

    #[test]
    fn a_new_message_id_starts_a_new_entry() {
        let mut transcript = Transcript::new("a".into(), None);
        let one = json!({"type":"assistant_message","text":"one","messageId":"m1"});
        let two = json!({"type":"assistant_message","text":"two","messageId":"m2"});
        transcript.apply(&item(one), Some("t1"), 1);
        transcript.apply(&item(two), Some("t1"), 2);
        assert_eq!(texts(&transcript), ["Agent:one", "Agent:two"]);
    }

    #[test]
    fn a_turn_id_change_closes_the_previous_turn() {
        let mut transcript = Transcript::new("a".into(), None);
        transcript.apply(
            &item(json!({"type":"assistant_message","text":"a"})),
            Some("t1"),
            1,
        );
        let out = transcript.apply(
            &item(json!({"type":"assistant_message","text":"b"})),
            Some("t2"),
            2,
        );
        assert!(
            out.iter()
                .any(|(event, seq)| event.turn_end().is_some() && seq.is_none())
        );
        assert_eq!(texts(&transcript), ["Agent:a", "end:end_turn", "Agent:b"]);
        assert_eq!(transcript.entries()[2].turn, 1);
    }

    /// Recorded 2026-10-18 from Paseo 0.12.0-beta.2's `claude` provider: a
    /// steer sent during a Bash call, delivered into the running turn.
    #[test]
    fn a_steer_paseo_delivers_into_the_running_turn_stays_in_it() {
        let mut transcript = Transcript::new("a".into(), None);
        let sample = include_str!("../tests/fixtures/steer-joins-turn.jsonl");
        for (at, line) in (1..).zip(sample.lines()) {
            let event: Value = serde_json::from_str(line).expect("a recorded event");
            match event["type"].as_str() {
                Some("timeline") => {
                    transcript.apply(&item(event["item"].clone()), event["turnId"].as_str(), at);
                }
                Some("turn_completed") => {
                    transcript.close_open_turn(END_TURN, at);
                }
                _ => {}
            }
        }
        let entries = transcript.entries();
        let users = entries
            .iter()
            .filter(|entry| matches!(entry.body, EntryBody::UserMessage(_)))
            .count();
        let ends = entries
            .iter()
            .filter(|entry| matches!(entry.body, EntryBody::TurnEnd(_)))
            .count();
        assert_eq!((users, ends), (2, 1));
        assert!(entries.iter().all(|entry| entry.turn == 0));
    }

    #[test]
    fn the_stop_reasons_a_turn_ends_with_are_spelled_as_acp_spells_them() {
        let read = |reason: &str| {
            serde_json::from_value::<v2::StopReason>(json!({ "stopReason": reason })).ok()
        };
        assert_eq!(read(END_TURN), Some(v2::StopReason::EndTurn));
        assert_eq!(read(CANCELLED), Some(v2::StopReason::Cancelled));
    }

    #[test]
    fn seeding_an_idle_agent_closes_its_last_turn() {
        let history: Vec<TimelineEntry> = serde_json::from_value(json!([
            {"item":{"type":"user_message","text":"q"},"turnId":"t1",
             "timestamp":"2026-09-28T14:39:24.418Z","seqStart":1,"seqEnd":1},
            {"item":{"type":"assistant_message","text":"a"},"turnId":"t1",
             "timestamp":"2026-09-28T14:39:25.000Z","seqStart":2,"seqEnd":9}
        ]))
        .expect("history");
        let mut transcript = Transcript::new("a".into(), None);
        transcript.seed(&history, false);
        assert_eq!(texts(&transcript), ["User:q", "Agent:a", "end:end_turn"]);
        assert_eq!(transcript.paseo_seq, 9);
        assert_eq!(transcript.entries()[0].recorded_at, 1_790_606_364_418);
    }

    #[test]
    fn a_call_still_running_when_its_agent_ended_is_cancelled_with_the_turn() {
        let history: Vec<TimelineEntry> = serde_json::from_value(json!([
            {"item":{"type":"user_message","text":"close"},"turnId":"t1",
             "timestamp":"2026-10-07T10:00:00.000Z","seqStart":1,"seqEnd":1},
            {"item":{"type":"tool_call","callId":"c1","name":"mcp__paseo__archive_workspace",
              "status":"running","error":null,
              "detail":{"type":"unknown","input":{"workspaceId":"wks_1"},"output":null}},
             "turnId":"t1","timestamp":"2026-10-07T10:00:01.000Z","seqStart":2,"seqEnd":2}
        ]))
        .expect("history");
        let mut transcript = Transcript::new("a".into(), None);
        transcript.seed(&history, false);
        let texts = texts(&transcript);
        let [.., call, end] = texts.as_slice() else {
            panic!("a call and a turn end");
        };
        assert_eq!(call, "tool:\"mcp__paseo__archive_workspace\":\"cancelled\"");
        assert_eq!(end, "end:end_turn");
    }

    #[test]
    fn a_call_that_finished_keeps_its_status_when_the_turn_closes() {
        let mut transcript = Transcript::new("a".into(), None);
        transcript.apply(&item(json!({"type":"user_message","text":"q"})), None, 1);
        transcript.apply(&edit_call("/x.rs", "completed"), None, 2);
        let closed = transcript.close_open_turn(CANCELLED, 3);
        assert_eq!(closed.len(), 2);
        assert_eq!(
            texts(&transcript),
            [
                "User:q",
                "tool:\"Edit /x.rs\":\"completed\"",
                "end:cancelled"
            ]
        );
    }

    #[test]
    fn text_leaking_after_a_cancel_opens_no_new_turn() {
        let mut transcript = Transcript::new("a".into(), None);
        transcript.apply(
            &item(json!({"type":"user_message","text":"recap"})),
            Some("t14"),
            1,
        );
        transcript.apply(
            &item(json!({"type":"assistant_message","text":"Sess"})),
            Some("t14"),
            2,
        );
        transcript.close_open_turn(CANCELLED, 3);
        let leaked = transcript.apply(
            &item(json!({"type":"assistant_message","text":"ion"})),
            None,
            4,
        );
        assert_eq!(
            leaked,
            [] as [(uniji_protocol::event::Event, Option<u64>); 0]
        );
        assert_eq!(
            texts(&transcript),
            ["User:recap", "Agent:Sess", "end:cancelled"]
        );
    }

    #[test]
    fn a_call_leaking_after_a_cancel_opens_no_new_turn() {
        let mut transcript = Transcript::new("a".into(), None);
        transcript.apply(
            &item(json!({"type":"user_message","text":"recap"})),
            Some("t14"),
            1,
        );
        transcript.close_open_turn(CANCELLED, 2);
        let leaked = transcript.apply(
            &item(
                json!({"type":"tool_call","callId":"c9","name":"Bash","status":"canceled",
              "error":null,"detail":{"type":"unknown","input":null,"output":null}}),
            ),
            None,
            3,
        );
        assert!(
            leaked.iter().all(|(event, _)| !matches!(
                event,
                Event::TranscriptEntry(TranscriptEntryNotification { entry, .. }) if entry.turn > 0
            )),
            "{leaked:?}"
        );
    }

    #[test]
    fn a_known_call_settling_after_a_cancel_still_lands() {
        let mut transcript = Transcript::new("a".into(), None);
        transcript.apply(
            &item(json!({"type":"user_message","text":"q"})),
            Some("t1"),
            1,
        );
        transcript.apply(&edit_call("/x.rs", "running"), Some("t1"), 2);
        transcript.close_open_turn(CANCELLED, 3);
        let settled = transcript.apply(&edit_call("/x.rs", "failed"), None, 4);
        assert!(
            matches!(settled.as_slice(), [(Event::TranscriptUpdate(_), _)]),
            "{settled:?}"
        );
    }

    #[test]
    fn a_call_turning_shell_after_a_cancel_opens_no_new_turn() {
        let call = |detail: Value| {
            item(
                json!({"type":"tool_call","callId":"c1","name":"Bash","status":"running",
              "error":null,"detail":detail}),
            )
        };
        let mut transcript = Transcript::new("a".into(), None);
        transcript.apply(
            &item(json!({"type":"user_message","text":"q"})),
            Some("t1"),
            1,
        );
        transcript.apply(&call(json!({"type":"unknown"})), Some("t1"), 2);
        transcript.close_open_turn(CANCELLED, 3);
        let late = transcript.apply(&call(json!({"type":"shell","command":"ls"})), None, 4);
        assert!(
            late.iter()
                .all(|(event, _)| !matches!(event, Event::TranscriptEntry(_))),
            "{late:?}"
        );
        assert!(!transcript.turn_is_open());
    }

    fn echoed(id: &str, echo: Echo) -> Transcript {
        let echoes = Echoes::default();
        echoes
            .lock()
            .expect("unpoisoned")
            .insert(id.to_string(), echo);
        Transcript::new("a".into(), None).with_echoes(echoes)
    }

    fn upload_link() -> uniji_protocol::prompt::ResourceLink {
        uniji_protocol::prompt::ResourceLink::new("a.pdf", uniji_protocol::prompt::upload_uri("u1"))
    }

    #[test]
    fn an_echoed_prompt_records_its_own_text_and_links() {
        let mut transcript = echoed(
            "uniji-1-0",
            Echo {
                text: "read this".into(),
                links: vec![upload_link()],
                sender: None,
            },
        );
        transcript.apply(
            &item(json!({"type":"user_message",
                "text":"read this\n\n/h/.paseo/uploads/upload_x/a.pdf",
                "clientMessageId":"uniji-1-0"})),
            Some("t1"),
            1,
        );
        assert_eq!(
            texts(&transcript),
            [format!(
                "User:read this[{}]",
                uniji_protocol::prompt::upload_uri("u1")
            )]
        );
    }

    #[test]
    fn an_image_only_prompt_records_no_empty_message() {
        let mut transcript = echoed(
            "uniji-1-1",
            Echo {
                text: String::new(),
                links: vec![upload_link()],
                sender: None,
            },
        );
        transcript.apply(
            &item(json!({"type":"user_message","text":"first"})),
            Some("t0"),
            1,
        );
        transcript.apply(
            &item(json!({"type":"user_message","text":"","clientMessageId":"uniji-1-1"})),
            Some("t1"),
            2,
        );
        assert_eq!(
            texts(&transcript),
            [
                "User:first".to_string(),
                "end:end_turn".to_string(),
                format!("User:[{}]", uniji_protocol::prompt::upload_uri("u1"))
            ]
        );
        assert_eq!(transcript.entries().last().map(|entry| entry.turn), Some(1));
    }

    #[test]
    fn an_unknown_client_message_id_keeps_paseos_text() {
        let mut transcript = echoed(
            "uniji-1-0",
            Echo {
                text: "mine".into(),
                links: Vec::new(),
                sender: None,
            },
        );
        transcript.apply(
            &item(json!({"type":"user_message","text":"theirs","clientMessageId":"other"})),
            Some("t1"),
            1,
        );
        assert_eq!(texts(&transcript), ["User:theirs"]);
    }

    #[test]
    fn an_agent_without_turn_ids_still_streams() {
        let mut transcript = Transcript::new("a".into(), None);
        transcript.apply(
            &item(json!({"type":"assistant_message","text":"a"})),
            None,
            1,
        );
        transcript.apply(
            &item(json!({"type":"assistant_message","text":"b"})),
            None,
            2,
        );
        assert_eq!(texts(&transcript), ["Agent:ab"]);
    }

    fn agent_message(event: &str, title: Option<&str>) -> Value {
        let mut sender = json!({"id": "a-parent"});
        if let Some(title) = title {
            sender["title"] = json!(title);
        }
        json!({"type":"tool_call","callId":"paseo-agent-message:m1","name":"agent_message",
            "status":"completed","error":null,
            "detail":{"type":"plain_text","text":"/start-task fix-login","icon":"bot"},
            "agentMessage":{"event":event,"sender":sender,"text":"/start-task fix-login"}})
    }

    fn sender_of(body: &EntryBody) -> Option<String> {
        let EntryBody::SessionMessage(message) = body else {
            return None;
        };
        message.sender_session_id.value().map(ToString::to_string)
    }

    fn timeline(items: &[Value], turn: &str) -> Vec<TimelineEntry> {
        serde_json::from_value(Value::Array(
            (1..)
                .zip(items)
                .map(|(seq, value)| {
                    json!({"item":value,"turnId":turn,"timestamp":"2026-10-22T00:00:00Z","seqEnd":seq})
                })
                .collect(),
        ))
        .expect("history")
    }

    #[test]
    fn an_agent_message_opens_the_turn_as_its_session_message() {
        let mut transcript = Transcript::new("a".into(), None).with_provider("claude");
        transcript.seed(
            &timeline(
                &[
                    agent_message("message", Some("Fix login")),
                    json!({"type":"assistant_message","text":"On it."}),
                ],
                "t1",
            ),
            false,
        );

        assert_eq!(
            texts(&transcript),
            ["From:/start-task fix-login", "Agent:On it.", "end:end_turn"]
        );
        let prompt = &transcript.entries()[0];
        assert_eq!(prompt.turn, 0);
        assert_eq!(wire(&prompt.body)["messageId"], "m1");
        assert_eq!(sender_of(&prompt.body).as_deref(), Some("a-parent"));
    }

    #[test]
    fn a_seeded_and_a_live_agent_message_fold_alike() {
        let items = [
            agent_message("message", Some("Fix login")),
            json!({"type":"assistant_message","text":"On it."}),
        ];
        let mut live = Transcript::new("a".into(), None).with_provider("claude");
        for (seq, value) in (1..).zip(&items) {
            live.apply(&item(value.clone()), Some("t1"), seq);
        }
        let mut seeded = Transcript::new("a".into(), None).with_provider("claude");
        seeded.seed(&timeline(&items, "t1"), true);

        let bodies = |transcript: &Transcript| -> Vec<Value> {
            transcript
                .entries()
                .iter()
                .map(|entry| wire(&entry.body))
                .collect()
        };
        assert_eq!(bodies(&live), bodies(&seeded));
    }

    #[test]
    fn an_agent_message_during_a_turn_is_a_steer() {
        let mut transcript = Transcript::new("a".into(), None).with_provider("claude");
        transcript.apply(
            &item(json!({"type":"user_message","text":"q"})),
            Some("t1"),
            1,
        );
        transcript.apply(
            &item(json!({"type":"assistant_message","text":"a"})),
            Some("t1"),
            2,
        );
        transcript.apply(&item(agent_message("message", None)), Some("t1"), 3);

        assert_eq!(
            texts(&transcript),
            ["User:q", "Agent:a", "From:/start-task fix-login"]
        );
        let last = transcript.entries().last().expect("the steer");
        assert!(sender_of(&last.body).is_some());
    }

    #[test]
    fn a_turnless_agent_message_after_a_cancel_is_kept() {
        let mut transcript = Transcript::new("a".into(), None).with_provider("claude");
        transcript.apply(
            &item(json!({"type":"user_message","text":"recap"})),
            Some("t14"),
            1,
        );
        transcript.close_open_turn(CANCELLED, 2);
        transcript.apply(&item(agent_message("message", None)), None, 3);

        assert_eq!(
            texts(&transcript),
            ["User:recap", "end:cancelled", "From:/start-task fix-login"]
        );
    }

    #[test]
    fn an_agent_message_without_a_title_names_its_session() {
        let mut transcript = Transcript::new("a".into(), None).with_provider("claude");
        transcript.apply(&item(agent_message("message", None)), Some("t1"), 1);

        assert_eq!(
            sender_of(&transcript.entries()[0].body).as_deref(),
            Some("a-parent")
        );
    }

    #[test]
    fn other_agent_message_events_stay_rows_titled_by_event_and_sender() {
        for (event, title, expected) in [
            ("finished", Some("Fix login"), "Agent finished: Fix login"),
            ("errored", Some("Fix login"), "Agent errored: Fix login"),
            (
                "permission-required",
                Some("Fix login"),
                "Agent needs permission: Fix login",
            ),
            ("closed", Some("Fix login"), "Agent closed: Fix login"),
            ("finished", None, "Agent finished: a-parent"),
            ("later", Some("Fix login"), "Agent message: Fix login"),
        ] {
            let call = folded_call(agent_message(event, title));
            assert_eq!(call["sessionUpdate"], "tool_call_update", "{event}");
            assert_eq!(call["title"], expected, "{event}");
            assert_eq!(call["kind"], "other", "{event}");
        }
    }

    #[test]
    fn an_acp_agents_own_title_and_kind_win_over_the_derived_ones() {
        let call = folded_call_on(
            "goose",
            json!({"type":"tool_call","callId":"toolu_01Um3XV1GxkCKQSeXWDd2ZDk","name":"read",
            "detail":{"type":"read","filePath":"skill_view: grounded-citations",
                "content":"**Skill loaded**\n\n- **Name:** `grounded-citations`"},
            "metadata":{"kind":"read","title":"skill_view: grounded-citations"},
            "status":"completed","error":null}),
        );
        assert_eq!(call["title"], "skill_view: grounded-citations");
        assert_eq!(call["kind"], "read");

        let call = folded_call_on(
            "goose",
            json!({"type":"tool_call","callId":"c1","name":"skill_view",
            "detail":{"type":"plain_text","label":"skill_view","text":"loaded"},
            "metadata":{"kind":"think","title":"Load grounded-citations"},
            "status":"completed","error":null}),
        );
        assert_eq!(call["title"], "Load grounded-citations");
        assert_eq!(call["kind"], "think");
    }

    #[test]
    fn a_call_without_metadata_keeps_its_derived_title_and_kind() {
        let call = folded_call(json!({"type":"tool_call","callId":"toolu_01","name":"Read",
            "detail":{"type":"read","filePath":"/tmp/a.rs","content":"fn main() {}"},
            "status":"completed","error":null}));
        assert_eq!(call["title"], "Read /tmp/a.rs");
        assert_eq!(call["kind"], "read");
    }

    #[test]
    fn a_lifecycle_notification_call_is_titled_by_event_and_sender() {
        for (name, expected) in [
            ("agent_finished", "Agent finished: Fix login"),
            ("agent_errored", "Agent errored: Fix login"),
            (
                "agent_needs_permission",
                "Agent needs permission: Fix login",
            ),
            ("agent_closed", "Agent closed: Fix login"),
        ] {
            let call = folded_call(json!({"type":"tool_call","callId":"c1","name":name,
                "status":"completed","error":null,
                "detail":{"type":"plain_text","label":"Fix login","text":"Done.","icon":"bot"}}));
            assert_eq!(call["title"], expected, "{name}");
            assert_eq!(call["kind"], "other", "{name}");
            assert_eq!(call["content"][0]["content"]["text"], "Done.", "{name}");
        }
    }

    #[test]
    fn a_tool_call_without_an_agent_message_folds_as_before() {
        let call = folded_call(
            json!({"type":"tool_call","callId":"paseo-agent-message:m1","name":"agent_message",
            "status":"completed","error":null,
            "detail":{"type":"plain_text","text":"From agent: a-parent\n\nhi","icon":"bot"}}),
        );
        assert_eq!(call["title"], "agent_message");
    }
}
