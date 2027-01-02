//! Folds ACP `session/update` notifications into a transcript.
//!
//! Written against [`TranscriptSink`], so any host that keeps a transcript can
//! drive it: the daemon over its shared state, a translator over its own.

use std::collections::{HashMap, HashSet};

use uniji_protocol::entry::EntryId;
use uniji_protocol::entry::{self, v2};

use crate::sink::{SessionChange, TranscriptSink};
use crate::source::{acp_call_source, acp_skill_source, carried_call_role, carried_call_source};
use uniji_protocol::tool_call::{ToolCallExplanation, ToolCallMeta, ToolCallSource};

mod call_output;
mod input;
mod v1;

pub use call_output::{append_capped_output, console_block, output_can_grow};
pub use input::{Chunk, FoldUpdate, ToolCallPatch};
pub use v1::update_variant;

/// What the fold remembers across one turn's updates.
///
/// One struct rather than several threaded parameters: every field is per-turn,
/// reset together, and adding the next one (a plan, a permission) should not
/// change [`handle_update`]'s signature again.
#[derive(Debug, Default)]
pub struct TurnState {
    /// (stream, message id, entry id) of the message streamed last: an idless
    /// chunk continues it only while no other entry has been recorded since.
    streaming: Option<(Stream, Option<String>, EntryId)>,
    /// The same, for reasoning — held separately so a thought landing between
    /// two message chunks does not end the message, which is the interleaving
    /// this fold exists to survive.
    thought: Option<(Stream, Option<String>, EntryId)>,
    /// Invariant: a session holds one entry per (kind, `messageId`), so an id
    /// is appended to within its turn and re-minted when a later turn reuses
    /// it for the same kind.
    messages: HashMap<(Stream, String), EntryId>,
    /// The last entry belonging to neither stream. Ids ascend, which is what
    /// makes "nothing recorded since" the comparison in [`Self::adjacent`].
    interposed: Option<EntryId>,
    /// Variants already warned about, so an unmapped kind costs one line per
    /// turn rather than one per chunk.
    warned: HashSet<String>,
    /// Whether the agent has recorded anything since the turn's prompt —
    /// what tells a relayed user message from an echo of that prompt.
    agent_spoke: bool,
}

impl TurnState {
    /// Whether this variant is worth warning about — true exactly once per
    /// variant.
    fn warn_once(&mut self, variant: &str) -> bool {
        self.warned.insert(variant.to_string())
    }

    fn remember(&mut self, stream: Stream, message_id: Option<&str>, entry_id: EntryId) {
        if let Some(message_id) = message_id {
            self.messages
                .insert((stream, message_id.to_string()), entry_id);
        }
    }

    /// Marks an entry the host recorded outside the fold, so an idless run
    /// does not continue past it.
    pub fn interpose(&mut self, entry_id: EntryId) {
        self.interposed = Some(entry_id);
    }

    fn last_run(&mut self, stream: Stream) -> &mut Option<(Stream, Option<String>, EntryId)> {
        match stream {
            Stream::User | Stream::Agent => &mut self.streaming,
            Stream::Thought => &mut self.thought,
        }
    }

    fn adjacent(&self, entry_id: EntryId) -> bool {
        self.interposed.is_none_or(|latest| entry_id > latest)
    }
}

/// The id given a message the agent sent without one, after the entry that holds it.
#[must_use]
pub fn minted_message_id(entry_id: EntryId) -> String {
    format!("msg-{entry_id}")
}

/// Text, links and a text resource are kept; every other block is dropped. Media
/// reaches the fold already linked by whoever stores it (the protocol specification's
/// *Transcript* page, § Media).
#[must_use]
pub fn is_kept_block(block: &v2::ContentBlock) -> bool {
    match block {
        v2::ContentBlock::Text(_) | v2::ContentBlock::ResourceLink(_) => true,
        v2::ContentBlock::Resource(resource) => matches!(
            resource.resource,
            v2::EmbeddedResourceResource::TextResourceContents(_)
        ),
        _ => false,
    }
}

fn kept(block: v2::ContentBlock) -> Option<v2::ContentBlock> {
    is_kept_block(&block).then_some(block)
}

fn kept_chunk(chunk: Chunk) -> Option<(Option<String>, v2::ContentBlock)> {
    Some((chunk.message_id, kept(chunk.block?)?))
}

/// Folds one update of an open turn into the transcript behind `sink`.
pub async fn handle_update<S: TranscriptSink>(sink: &S, update: FoldUpdate, turn: &mut TurnState) {
    turn.agent_spoke |= update.is_agent_output();
    match update {
        FoldUpdate::UserMessageChunk(chunk) => {
            relay_user_message(sink, chunk, turn).await;
        }
        FoldUpdate::AgentMessageChunk(chunk) => {
            if let Some((message_id, block)) = kept_chunk(chunk) {
                stream_chunk(sink, turn, Stream::Agent, message_id, block).await;
            }
        }
        FoldUpdate::AgentThoughtChunk(chunk) => {
            if let Some((message_id, block)) = kept_chunk(chunk) {
                stream_chunk(sink, turn, Stream::Thought, message_id, block).await;
            }
        }
        FoldUpdate::ToolCall(patch) => {
            let tool_call_id = patch.tool_call_id.clone();
            Box::pin(call_output::fold_call_terminal(sink, turn, &patch)).await;
            fold_call(sink, turn, &tool_call_id, |_| {
                call_output::patched_with_output(
                    v2::ToolCallUpdate::new(tool_call_id.clone()),
                    &patch,
                )
            })
            .await;
        }
        FoldUpdate::ToolCallUpdate(patch) => {
            Box::pin(call_output::fold_call_terminal(sink, turn, &patch)).await;
            fold_call(sink, turn, &patch.tool_call_id, |held| {
                call_output::patched_with_output(held, &patch)
            })
            .await;
        }
        FoldUpdate::Plan(entries) => {
            fold_plan(sink, turn, entries).await;
        }
        FoldUpdate::PlanUpdate(Some(update)) => fold_plan_update(sink, turn, update).await,
        FoldUpdate::PlanUpdate(None) => warn_unreadable(sink, turn, "plan_update"),
        FoldUpdate::PlanRemoved { plan_id } => {
            fold_plan_removed(sink, &plan_id).await;
        }
        // State, not history: a client reads it once and keeps it current. Config options
        // arrive whole, so they replace the held record rather than patch a field.
        FoldUpdate::SessionState(change) => {
            sink.change_session(change).await;
        }
        update @ (FoldUpdate::SessionInfo { .. }
        | FoldUpdate::Commands(_)
        | FoldUpdate::Notice(_)) => {
            fold_idle_update(sink, update).await;
        }
        FoldUpdate::CompactionUpdate(Some(update)) => fold_compaction(sink, turn, update).await,
        FoldUpdate::CompactionUpdate(None) => warn_unreadable(sink, turn, "compaction_update"),
        FoldUpdate::CompactionSummaryChunk {
            compaction_id,
            block,
        } => {
            append_summary(sink, turn, compaction_id, block.and_then(kept)).await;
        }
        FoldUpdate::Cursor => {}
        // A variant this vocabulary lacks is drift no compiler catches, so it is warned
        // about, once per variant per turn rather than once per chunk.
        FoldUpdate::Unmapped { variant } => {
            if turn.warn_once(&variant) {
                tracing::warn!(
                    session_id = %sink.session_id(),
                    %variant,
                    "no Uniji entry kind for this ACP session update; dropping it"
                );
            }
        }
    }
}

/// What a session takes from an update while no turn is open: its title, its
/// commands, its usage and a notice. Every other update is ignored.
pub async fn fold_idle_update<S: TranscriptSink>(sink: &S, update: FoldUpdate) {
    match update {
        FoldUpdate::SessionState(usage @ SessionChange::Usage { .. }) => {
            sink.change_session(usage).await;
        }
        FoldUpdate::SessionInfo { title: Some(title) } => {
            sink.change_session(SessionChange::AgentTitle(title)).await;
        }
        FoldUpdate::Commands(commands) => {
            sink.change_session(SessionChange::Commands(commands)).await;
        }
        FoldUpdate::Notice(Some(notice)) => {
            sink.change_session(SessionChange::Notice(notice)).await;
        }
        FoldUpdate::Notice(None) => {
            tracing::warn!(
                session_id = %sink.session_id(),
                "a notice Uniji cannot read; dropping it"
            );
        }
        _ => {}
    }
}

fn warn_unreadable<S: TranscriptSink>(sink: &S, turn: &mut TurnState, variant: &str) {
    if turn.warn_once(variant) {
        tracing::warn!(
            session_id = %sink.session_id(),
            %variant,
            "an ACP session update Uniji cannot read; dropping it"
        );
    }
}

/// One entry per `compactionId`, at the position its first update arrived.
async fn fold_compaction<S: TranscriptSink>(
    sink: &S,
    turn: &mut TurnState,
    mut update: v2::CompactionUpdate,
) {
    if let Some(summary) = update.summary.value() {
        let kept: Vec<v2::ContentBlock> = summary
            .iter()
            .filter(|block| is_kept_block(block))
            .cloned()
            .collect();
        update = update.summary(kept);
    }
    let compaction_id = update.compaction_id.to_string();
    let Some((entry_id, held)) = held_entry(sink, "compactionId", &compaction_id).await else {
        let entry_id = sink
            .record(move |_| entry::EntryBody::CompactionUpdate(update))
            .await;
        turn.interpose(entry_id);
        return;
    };
    let mut next = held;
    let Ok(serde_json::Value::Object(members)) =
        serde_json::to_value(entry::EntryBody::CompactionUpdate(update))
    else {
        return;
    };
    match next.patch(&entry::BodyPatch(members)) {
        Ok(()) => sink.update(entry_id, next).await,
        Err(refused) => tracing::warn!(
            session_id = %sink.session_id(),
            entry_id,
            %refused,
            "dropping a compaction update"
        ),
    }
}

/// ACP opens an in-progress compaction on a first-seen id, whether or not its block is kept.
async fn append_summary<S: TranscriptSink>(
    sink: &S,
    turn: &mut TurnState,
    compaction_id: String,
    block: Option<v2::ContentBlock>,
) {
    if let Some((entry_id, _)) = held_entry(sink, "compactionId", &compaction_id).await {
        if let Some(block) = block {
            append_block(sink, entry_id, &block).await;
        }
        return;
    }
    let opened = v2::CompactionUpdate::new(compaction_id)
        .status(v2::CompactionStatus::InProgress)
        .summary(block.into_iter().collect::<Vec<_>>());
    let entry_id = sink
        .record(move |_| entry::EntryBody::CompactionUpdate(opened))
        .await;
    turn.interpose(entry_id);
}

/// For a host that receives ACP v2's terminal items, which v1 has no variant for.
pub async fn fold_terminal_update<S: TranscriptSink>(
    sink: &S,
    turn: &mut TurnState,
    update: v2::TerminalUpdate,
) {
    let terminal_id = update.terminal_id.to_string();
    if let Some((entry_id, entry::EntryBody::TerminalUpdate(mut held))) =
        held_entry(sink, "terminalId", &terminal_id).await
    {
        held.apply_update(update);
        sink.update(entry_id, entry::EntryBody::TerminalUpdate(held))
            .await;
    } else {
        let entry_id = sink
            .record(move |_| entry::EntryBody::TerminalUpdate(update))
            .await;
        turn.interpose(entry_id);
    }
}

/// A chunk of a terminal not yet announced opens it, its other fields unknown.
pub async fn append_terminal_output<S: TranscriptSink>(
    sink: &S,
    turn: &mut TurnState,
    chunk: v2::TerminalOutputChunk,
) {
    let terminal_id = chunk.terminal_id.to_string();
    if let Some((entry_id, _)) = held_entry(sink, "terminalId", &terminal_id).await {
        sink.append(entry_id, serde_json::Value::String(chunk.data))
            .await;
        return;
    }
    let opened = v2::TerminalUpdate::new(terminal_id).output(v2::TerminalOutput::new(chunk.data));
    let entry_id = sink
        .record(move |_| entry::EntryBody::TerminalUpdate(opened))
        .await;
    turn.interpose(entry_id);
}

/// Folds a `terminal_update` or terminal output item a v1 host received raw. `false` when the
/// item is neither or cannot be read.
pub async fn fold_terminal_item<S: TranscriptSink>(
    sink: &S,
    turn: &mut TurnState,
    update: &serde_json::Value,
) -> bool {
    let kind = update
        .get("sessionUpdate")
        .and_then(serde_json::Value::as_str);
    let unreadable = match kind {
        Some("terminal_update") => match serde_json::from_value(update.clone()) {
            Ok(update) => {
                fold_terminal_update(sink, turn, update).await;
                return true;
            }
            Err(error) => error,
        },
        Some("terminal_output_chunk") => match serde_json::from_value(update.clone()) {
            Ok(chunk) => {
                append_terminal_output(sink, turn, chunk).await;
                return true;
            }
            Err(error) => error,
        },
        _ => return false,
    };
    tracing::debug!(session_id = %sink.session_id(), ?kind, %unreadable, "an unreadable terminal item");
    false
}

async fn held_entry<S: TranscriptSink>(
    sink: &S,
    key: &'static str,
    id: &str,
) -> Option<(EntryId, entry::EntryBody)> {
    sink.find_held(|entry| {
        (entry.body.acp_id() == Some((key, id.to_string()))).then(|| (entry.id, entry.body.clone()))
    })
    .await
}

/// Records an update of a kind this build does not know, whole, as an unknown entry.
pub async fn record_unknown<S: TranscriptSink>(sink: &S, update: serde_json::Value) -> EntryId {
    let body = entry::EntryBody::Unknown(entry::UnknownBody::relayed(update));
    sink.record(move |_| body).await
}

/// Records a user message the agent put on the wire mid-turn.
///
/// Before any agent output this turn it is the client's prompt echoed back, which the
/// host already recorded, so it is dropped. After agent output it is a message the agent
/// relays, recorded inside the running turn as a segment, as a steer is.
async fn relay_user_message<S: TranscriptSink>(sink: &S, chunk: Chunk, turn: &mut TurnState) {
    let Some((message_id, block)) = kept_chunk(chunk) else {
        return;
    };
    let continuing = matches!(turn.streaming, Some((Stream::User, ..)));
    if !continuing {
        if !turn.agent_spoke {
            if turn.warn_once("user_message_chunk") {
                tracing::warn!(
                    session_id = %sink.session_id(),
                    "dropping a user message echoed before any agent output"
                );
            }
            return;
        }
        // A thought continues past messages, so the reasoning that answers the relayed
        // message would otherwise append to a thought above it.
        turn.thought = None;
    }
    stream_chunk(sink, turn, Stream::User, message_id, block).await;
}

/// Opens or continues a streamed message or reasoning entry.
///
/// Without a `message_id` the run is keyed on (stream, turn) and bounded by
/// [`TurnState::adjacent`]: an append lands in an entry that keeps the position
/// it opened at, so continuing past an interposed tool call would put the prose
/// after that call *above* it. An id seen earlier in the turn has the adapter's
/// own claim that both chunks are one message, and continues regardless.
async fn stream_chunk<S: TranscriptSink>(
    sink: &S,
    turn: &mut TurnState,
    stream: Stream,
    message_id: Option<String>,
    block: v2::ContentBlock,
) {
    let last = turn
        .last_run(stream)
        .as_ref()
        .filter(|(prev, ..)| *prev == stream)
        .map(|(_, prev_id, entry_id)| (prev_id.is_none(), *entry_id));
    let entry_id = match place_chunk(sink, turn, stream, message_id.as_deref(), last).await {
        Placement::Append(entry_id) => {
            append_block(sink, entry_id, &block).await;
            entry_id
        }
        Placement::Open(named) => {
            let opened = move |id| {
                let message_id = named.unwrap_or_else(|| minted_message_id(id));
                match stream {
                    Stream::User => entry::EntryBody::UserMessage(
                        v2::UserMessage::new(message_id).content(vec![block]),
                    ),
                    Stream::Agent => entry::EntryBody::AgentMessage(
                        v2::AgentMessage::new(message_id).content(vec![block]),
                    ),
                    Stream::Thought => entry::EntryBody::AgentThought(
                        v2::AgentThought::new(message_id).content(vec![block]),
                    ),
                }
            };
            sink.record(opened).await
        }
    };
    turn.remember(stream, message_id.as_deref(), entry_id);
    *turn.last_run(stream) = Some((stream, message_id, entry_id));
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Stream {
    User,
    Agent,
    Thought,
}

impl Stream {
    fn session_update(self) -> &'static str {
        match self {
            Self::User => "user_message",
            Self::Agent => "agent_message",
            Self::Thought => "agent_thought",
        }
    }
}

enum Placement {
    Append(EntryId),
    /// The `messageId` to open under; `None` mints one from the entry id.
    Open(Option<String>),
}

/// `last` is the stream's previous entry and whether it was idless: an idless
/// chunk, or one whose id is fresh this turn, may only continue an adjacent run.
async fn place_chunk<S: TranscriptSink>(
    sink: &S,
    turn: &TurnState,
    stream: Stream,
    message_id: Option<&str>,
    last: Option<(bool, EntryId)>,
) -> Placement {
    let Some(message_id) = message_id else {
        return match last {
            Some((true, entry_id)) if turn.adjacent(entry_id) => Placement::Append(entry_id),
            _ => Placement::Open(None),
        };
    };
    if let Some(&entry_id) = turn.messages.get(&(stream, message_id.to_string())) {
        return Placement::Append(entry_id);
    }
    if let Some((_, entry_id)) = last.filter(|&(_, entry_id)| turn.adjacent(entry_id)) {
        return Placement::Append(entry_id);
    }
    if message_id_held(sink, stream, message_id).await {
        Placement::Open(None)
    } else {
        Placement::Open(Some(message_id.to_string()))
    }
}

async fn message_id_held<S: TranscriptSink>(sink: &S, stream: Stream, message_id: &str) -> bool {
    sink.find_held(|entry| {
        (entry.body.session_update() == stream.session_update()
            && entry
                .body
                .acp_id()
                .is_some_and(|(key, id)| key == "messageId" && id == message_id))
        .then_some(())
    })
    .await
    .is_some()
}

async fn append_block<S: TranscriptSink>(sink: &S, entry_id: EntryId, block: &v2::ContentBlock) {
    match serde_json::to_value(block) {
        Ok(chunk) => sink.append(entry_id, chunk).await,
        Err(err) => tracing::warn!(
            session_id = %sink.session_id(),
            entry_id,
            %err,
            "dropping an unencodable chunk"
        ),
    }
}

/// Applies a `tool_call_update` already in ACP v2's shape, such as a permission subject's
/// `toolCall`, recording the call when its id is first seen.
pub async fn apply_call<S: TranscriptSink>(
    sink: &S,
    call: &v2::ToolCallUpdate,
    turn: &mut TurnState,
) {
    turn.agent_spoke = true;
    fold_call(sink, turn, &call.tool_call_id.to_string(), |held| {
        let described = marks(&held).and_then(|held| held.description);
        let next = updated_call(held, call);
        match described {
            Some(held) if marks(&next).is_none_or(|next| next.description.is_none()) => {
                described_as(next, held)
            }
            _ => next,
        }
    })
    .await;
}

/// `held` with `update` applied by ACP v2's patch semantics.
#[must_use]
pub fn updated_call(held: v2::ToolCallUpdate, update: &v2::ToolCallUpdate) -> v2::ToolCallUpdate {
    let update = entry::EntryBody::ToolCallUpdate(update.clone());
    let Ok(serde_json::Value::Object(members)) = serde_json::to_value(update) else {
        return held;
    };
    let mut body = entry::EntryBody::ToolCallUpdate(held.clone());
    match (body.patch(&entry::BodyPatch(members)), body) {
        (Ok(()), entry::EntryBody::ToolCallUpdate(call)) => call,
        (refused, _) => {
            tracing::warn!(?refused, "a tool call update that does not apply");
            held
        }
    }
}

/// Looked up in the transcript rather than per turn, so a call updated in a
/// later turn patches the entry it already has.
async fn fold_call<S: TranscriptSink>(
    sink: &S,
    turn: &mut TurnState,
    tool_call_id: &str,
    next: impl FnOnce(v2::ToolCallUpdate) -> v2::ToolCallUpdate,
) {
    if let Some((entry_id, held)) = held_call(sink, tool_call_id).await {
        let body = entry::EntryBody::ToolCallUpdate(next(held));
        sink.update(entry_id, body).await;
    } else {
        let body = entry::EntryBody::ToolCallUpdate(next(v2::ToolCallUpdate::new(
            tool_call_id.to_string(),
        )));
        let entry_id = sink.record(move |_| body).await;
        turn.interpose(entry_id);
    }
}

/// For a backend that reads what a call is from somewhere other than an ACP
/// update, which a v1 update cannot say. A call not held stays unheld.
pub async fn amend_held_call<S: TranscriptSink>(
    sink: &S,
    tool_call_id: &str,
    next: impl FnOnce(v2::ToolCallUpdate) -> v2::ToolCallUpdate,
) {
    if let Some((entry_id, held)) = held_call(sink, tool_call_id).await {
        let amended = next(held.clone());
        if amended != held {
            sink.update(entry_id, entry::EntryBody::ToolCallUpdate(amended))
                .await;
        }
    }
}

/// Opens a terminal named after a held call and shows it in that call's content,
/// for output a backend reads from somewhere other than ACP's terminal items.
pub async fn open_call_terminal<S: TranscriptSink>(sink: &S, tool_call_id: &str) {
    fold_terminal_update(
        sink,
        &mut TurnState::default(),
        v2::TerminalUpdate::new(tool_call_id),
    )
    .await;
    amend_held_call(sink, tool_call_id, |held| show_terminal(held, tool_call_id)).await;
}

/// Whether a tool-call entry is held for `tool_call_id`.
pub async fn holds_call<S: TranscriptSink>(sink: &S, tool_call_id: &str) -> bool {
    held_entry(sink, "toolCallId", tool_call_id).await.is_some()
}

/// Whether a compaction entry is held for `compaction_id`.
pub async fn holds_compaction<S: TranscriptSink>(sink: &S, compaction_id: &str) -> bool {
    held_entry(sink, "compactionId", compaction_id)
        .await
        .is_some()
}

/// Whether a terminal entry is held for `terminal_id`.
pub async fn holds_terminal<S: TranscriptSink>(sink: &S, terminal_id: &str) -> bool {
    matches!(
        held_entry(sink, "terminalId", terminal_id).await,
        Some((_, entry::EntryBody::TerminalUpdate(_)))
    )
}

/// `held` with the terminal `terminal_id` among its content, unless already shown.
#[must_use]
pub fn show_terminal(held: v2::ToolCallUpdate, terminal_id: &str) -> v2::ToolCallUpdate {
    let mut content = held.content.clone().take().unwrap_or_default();
    let shown = content.iter().any(|item| {
        matches!(item, v2::ToolCallContent::Terminal(terminal) if terminal.terminal_id.to_string() == terminal_id)
    });
    if shown {
        return held;
    }
    content.push(v2::Terminal::new(terminal_id).into());
    held.content(content)
}

/// `call` marked as one a client can cancel, or with that mark cleared.
#[must_use]
pub fn cancellable(call: v2::ToolCallUpdate, cancellable: bool) -> v2::ToolCallUpdate {
    if cancellable {
        call.capabilities(
            v2::ToolCallCapabilities::new().cancel(v2::ToolCallCancelCapabilities::new()),
        )
    } else if call.capabilities.is_undefined() {
        call
    } else {
        // `null`, not an omitted key: omitting leaves a client's held value in place.
        call.capabilities(None)
    }
}

/// What Uniji marks on the call held for `tool_call_id`, when it carries a description, but for the
/// explanation, which stays with the call.
pub(crate) async fn described_marks<S: TranscriptSink>(
    sink: &S,
    tool_call_id: &str,
) -> Option<serde_json::Value> {
    let (_, held) = held_call(sink, tool_call_id).await?;
    marks(&held)?.description?;
    let mut marks = held
        .meta
        .value()?
        .get(uniji_protocol::meta::key::TOOL_CALL)
        .cloned()?;
    if let Some(marks) = marks.as_object_mut() {
        marks.remove(EXPLANATION);
    }
    Some(marks)
}

/// What the agent says the call's command is for.
#[must_use]
pub fn description(call: &v2::ToolCallUpdate) -> Option<String> {
    marks(call)?.description
}

/// The member of `sh.uniji/toolCall` a model's account of the command is under.
const EXPLANATION: &str = "explanation";

/// What a model says the call's command does, once a client asked.
#[must_use]
pub fn explanation(call: &v2::ToolCallUpdate) -> Option<ToolCallExplanation> {
    marks(call)?.explanation
}

/// `call` with `explanation` in place of any it had.
#[must_use]
pub fn explained(
    call: v2::ToolCallUpdate,
    explanation: &ToolCallExplanation,
) -> v2::ToolCallUpdate {
    match serde_json::to_value(explanation) {
        Ok(explanation) => told(call, EXPLANATION, explanation),
        Err(_) => call,
    }
}

/// `call` without what a model says its command does.
#[must_use]
pub fn unexplained(mut call: v2::ToolCallUpdate) -> v2::ToolCallUpdate {
    if explanation(&call).is_none() {
        return call;
    }
    let mut meta = std::mem::take(&mut call.meta).take().unwrap_or_default();
    if let Some(marks) = meta
        .get_mut(uniji_protocol::meta::key::TOOL_CALL)
        .and_then(serde_json::Value::as_object_mut)
    {
        marks.remove(EXPLANATION);
    }
    call.meta(meta)
}

async fn held_call<S: TranscriptSink>(
    sink: &S,
    tool_call_id: &str,
) -> Option<(EntryId, v2::ToolCallUpdate)> {
    sink.find_held(|entry| match &entry.body {
        entry::EntryBody::ToolCallUpdate(call) if call.tool_call_id.to_string() == tool_call_id => {
            Some((entry.id, call.clone()))
        }
        _ => None,
    })
    .await
}

/// A member the patch does not name carries forward from `held`.
#[must_use]
pub fn patched_call(held: v2::ToolCallUpdate, patch: &ToolCallPatch) -> v2::ToolCallUpdate {
    let mut call = held;
    if let Some(title) = &patch.title {
        call = call.title(title.clone());
    }
    if let Some(kind) = &patch.kind {
        call = call.kind(kind.clone());
    }
    if let Some(status) = &patch.status {
        call = call.status(status.clone());
    }
    if let Some(content) = &patch.content {
        call = call.content(content.clone());
    }
    if let Some(locations) = &patch.locations {
        call = call.locations(locations.clone());
    }
    let call = named(call, patch.name.as_ref(), patch.meta.as_ref());
    // Trusted by the held source, since claude-agent-acp names the tool once. An agent naming no
    // source may put there why it asks, which is not its account of the command.
    match &patch.input_description {
        Some(description) if is_builtin(&call) => described_as(call, description.clone()),
        _ => call,
    }
}

/// `call` carrying `description`, when it runs a command.
fn described_as(call: v2::ToolCallUpdate, description: String) -> v2::ToolCallUpdate {
    if call.kind.value() == Some(&v2::ToolKind::Execute) {
        told(call, "description", description.into())
    } else {
        call
    }
}

/// Keeps every other `_meta` key, such as a review the daemon annotated.
fn named(
    mut call: v2::ToolCallUpdate,
    name: Option<&String>,
    meta: Option<&v2::Meta>,
) -> v2::ToolCallUpdate {
    if let Some(name) = name {
        call = call.name(name.clone());
    }
    if let Some(source) = carried_call_source(meta) {
        call = told(call, "source", source);
    } else if let Some(source) = acp_call_source(meta) {
        call = sourced(call, source);
    }
    if let Some(role) = carried_call_role(meta) {
        call = told(call, "role", role);
    }
    if is_builtin(&call)
        && let Some(skill) = acp_skill_source(
            call.name.value().map(String::as_str),
            call.title.value().map(String::as_str),
        )
    {
        call = sourced(call, skill);
    }
    call
}

fn marks(call: &v2::ToolCallUpdate) -> Option<ToolCallMeta> {
    uniji_protocol::meta::get(call.meta.value(), uniji_protocol::meta::key::TOOL_CALL)
}

fn is_builtin(call: &v2::ToolCallUpdate) -> bool {
    matches!(
        marks(call).and_then(|held| held.source),
        Some(ToolCallSource::Builtin {})
    )
}

fn sourced(call: v2::ToolCallUpdate, source: ToolCallSource) -> v2::ToolCallUpdate {
    match serde_json::to_value(source) {
        Ok(source) => told(call, "source", source),
        Err(_) => call,
    }
}

fn told(
    mut call: v2::ToolCallUpdate,
    member: &str,
    value: serde_json::Value,
) -> v2::ToolCallUpdate {
    let mut held = std::mem::take(&mut call.meta).take().unwrap_or_default();
    let mut object = match held.remove(uniji_protocol::meta::key::TOOL_CALL) {
        Some(serde_json::Value::Object(object)) => object,
        _ => serde_json::Map::new(),
    };
    object.insert(member.to_string(), value);
    held.insert(
        uniji_protocol::meta::key::TOOL_CALL.to_string(),
        object.into(),
    );
    call.meta(held)
}

/// One plan per session, patched in place by each revision.
async fn fold_plan<S: TranscriptSink>(sink: &S, turn: &mut TurnState, entries: Vec<v2::PlanEntry>) {
    if let Some((entry_id, plan_id)) = held_plan(sink).await {
        sink.update(entry_id, plan_body(plan_id, entries)).await;
    } else {
        let entry_id = sink
            .record(move |id| plan_body(minted_plan_id(id), entries))
            .await;
        turn.interpose(entry_id);
    }
}

/// An ACP `plan_update`: the entry for its `planId`, opened where the plan was
/// first announced and replaced by each revision, whatever its content type.
async fn fold_plan_update<S: TranscriptSink>(
    sink: &S,
    turn: &mut TurnState,
    update: v2::PlanUpdate,
) {
    let held = match plan_id_of(&update.plan) {
        Some(plan_id) => held_plan_entry(sink, &plan_id).await,
        None => None,
    };
    let body = entry::EntryBody::PlanUpdate(update);
    if let Some(entry_id) = held {
        sink.update(entry_id, body).await;
    } else {
        let entry_id = sink.record(move |_| body).await;
        turn.interpose(entry_id);
    }
}

/// An ACP `plan_removed`: the plan emptied, then the removal relayed live.
async fn fold_plan_removed<S: TranscriptSink>(sink: &S, plan_id: &str) {
    if empty_plan(sink, plan_id).await {
        sink.change_session(SessionChange::PlanRemoved(plan_id.to_string()))
            .await;
    }
}

/// A transcript only grows, so a removed plan's entry stays and holds an empty
/// items plan. Whether the session held a plan under `plan_id`.
pub async fn empty_plan<S: TranscriptSink>(sink: &S, plan_id: &str) -> bool {
    let Some(entry_id) = held_plan_entry(sink, plan_id).await else {
        return false;
    };
    sink.update(entry_id, plan_body(plan_id.to_string(), Vec::new()))
        .await;
    true
}

fn plan_id_of(content: &v2::PlanUpdateContent) -> Option<String> {
    match content {
        v2::PlanUpdateContent::Items(items) => Some(items.plan_id.to_string()),
        v2::PlanUpdateContent::Markdown(markdown) => Some(markdown.plan_id.to_string()),
        v2::PlanUpdateContent::Other(other) => Some(other.plan_id.to_string()),
        _ => None,
    }
}

async fn held_plan_entry<S: TranscriptSink>(sink: &S, plan_id: &str) -> Option<EntryId> {
    sink.find_held(|entry| match &entry.body {
        entry::EntryBody::PlanUpdate(update)
            if plan_id_of(&update.plan).as_deref() == Some(plan_id) =>
        {
            Some(entry.id)
        }
        _ => None,
    })
    .await
}

/// The session's one plan of a backend that sends none an id: the entry whose
/// `planId` is the one [`fold_plan`] minted, so an agent's own plans, and a
/// removed one, are never taken for it.
async fn held_plan<S: TranscriptSink>(sink: &S) -> Option<(EntryId, String)> {
    sink.find_held(|entry| match &entry.body {
        entry::EntryBody::PlanUpdate(v2::PlanUpdate {
            plan: v2::PlanUpdateContent::Items(items),
            ..
        }) if items.plan_id.to_string() == minted_plan_id(entry.id) => {
            Some((entry.id, items.plan_id.to_string()))
        }
        _ => None,
    })
    .await
}

fn minted_plan_id(entry_id: EntryId) -> String {
    format!("plan-{entry_id}")
}

fn plan_body(plan_id: String, entries: Vec<v2::PlanEntry>) -> entry::EntryBody {
    entry::EntryBody::PlanUpdate(v2::PlanUpdate::new(v2::PlanUpdateContent::Items(
        v2::PlanItems::new(plan_id, entries),
    )))
}

#[cfg(test)]
mod tests {
    use agent_client_protocol::v1::schema::{
        AvailableCommand, AvailableCommandInput, AvailableCommandsUpdate, CompactionStatus,
        CompactionSummaryChunk, CompactionUpdate, ConfigOptionUpdate, ContentBlock, ContentChunk,
        Cost, CurrentModeUpdate, Meta, Notice, NoticeSeverity, Plan as AcpPlan,
        PlanEntry as AcpPlanEntry, PlanEntryPriority, PlanEntryStatus, SessionInfoUpdate,
        SessionUpdate, ToolCall as AcpToolCall, ToolCallStatus,
        ToolCallUpdate as AcpToolCallUpdate, ToolCallUpdateFields, UnstructuredCommandInput,
        UsageUpdate,
    };
    use tokio::sync::Mutex;
    use uniji_protocol::entry::{EntryBody, TranscriptEntry};

    use super::*;

    #[derive(Default)]
    struct HeldSink {
        entries: Mutex<Vec<TranscriptEntry>>,
        changes: Mutex<Vec<SessionChange>>,
    }

    impl TranscriptSink for HeldSink {
        fn session_id(&self) -> &'static str {
            "held"
        }

        async fn find_held<T: Send>(
            &self,
            pick: impl FnMut(&TranscriptEntry) -> Option<T> + Send,
        ) -> Option<T> {
            self.entries.lock().await.iter().rev().find_map(pick)
        }

        async fn record(&self, body: impl FnOnce(EntryId) -> EntryBody + Send) -> EntryId {
            let mut entries = self.entries.lock().await;
            let id = entries.len() as EntryId + 1;
            entries.push(TranscriptEntry {
                id,
                turn: 0,
                recorded_at: 0,
                updated_at: 0,
                body: body(id),
            });
            id
        }

        async fn append(&self, entry_id: EntryId, chunk: serde_json::Value) {
            let mut entries = self.entries.lock().await;
            if let Some(entry) = entries.iter_mut().find(|entry| entry.id == entry_id) {
                entry.body.grow(&chunk).expect("the chunk grows its entry");
            }
        }

        async fn update(&self, entry_id: EntryId, body: EntryBody) {
            let mut entries = self.entries.lock().await;
            if let Some(entry) = entries.iter_mut().find(|entry| entry.id == entry_id) {
                entry.body = body;
            }
        }

        async fn change_session(&self, change: SessionChange) {
            self.changes.lock().await.push(change);
        }
    }

    async fn fold_with(
        sink: &HeldSink,
        turn: &mut TurnState,
        updates: Vec<SessionUpdate>,
    ) -> Vec<TranscriptEntry> {
        for update in updates {
            handle_update(sink, update.into(), turn).await;
        }
        sink.entries.lock().await.clone()
    }

    #[tokio::test]
    async fn an_output_can_grow_while_its_terminal_is_held_and_uncut() {
        let sink = HeldSink::default();
        let mut turn = TurnState::default();
        assert!(!output_can_grow(&sink, "t").await, "no terminal is held");

        open_call_terminal(&sink, "t").await;
        assert!(output_can_grow(&sink, "t").await);
        append_capped_output(&sink, &mut turn, "t", &vec![b'x'; 1 << 20]).await;
        assert!(output_can_grow(&sink, "t").await, "full, with nothing cut");
        append_capped_output(&sink, &mut turn, "t", b"x").await;
        assert!(!output_can_grow(&sink, "t").await, "cut");

        let emptied = v2::TerminalUpdate::new("t").output(v2::TerminalOutput::new(String::new()));
        fold_terminal_update(&sink, &mut turn, emptied).await;
        assert!(
            output_can_grow(&sink, "t").await,
            "emptied to be read again"
        );

        sink.entries.lock().await.clear();
        assert!(!output_can_grow(&sink, "t").await, "dropped by a rewind");
    }

    async fn folded(updates: Vec<SessionUpdate>) -> Vec<TranscriptEntry> {
        fold_with(&HeldSink::default(), &mut TurnState::default(), updates).await
    }

    fn compacting(id: &'static str, status: CompactionStatus) -> SessionUpdate {
        SessionUpdate::CompactionUpdate(CompactionUpdate::new(id, status))
    }

    fn chunk(text: &str, message_id: &'static str) -> ContentChunk {
        ContentChunk::new(text.to_string().into()).message_id(message_id)
    }

    /// A dropped echo *uses* the gate: two chunks leave one name recorded.
    ///
    /// Driven through `handle_update` rather than [`TurnState::warn_once`]
    /// directly, because what needs pinning is the wiring — a drop that warned
    /// unconditionally would satisfy the unit test below and still flood a log
    /// once per chunk.
    #[tokio::test]
    async fn a_dropped_echo_warns_through_the_turn_s_own_gate() {
        let mut turn = TurnState::default();
        let entries = fold_with(
            &HeldSink::default(),
            &mut turn,
            vec![
                SessionUpdate::UserMessageChunk(chunk("hi", "u1")),
                SessionUpdate::UserMessageChunk(chunk("hi again", "u1")),
            ],
        )
        .await;

        assert!(entries.is_empty(), "an echo records nothing");
        assert!(
            !turn.warn_once("user_message_chunk"),
            "the fold armed this variant, so it is no longer worth warning about"
        );
        assert_eq!(turn.warned.len(), 1);
    }

    fn summary_chunk(compaction_id: &str, text: &str) -> SessionUpdate {
        SessionUpdate::CompactionSummaryChunk(CompactionSummaryChunk::new(
            compaction_id.to_string(),
            text.to_string().into(),
        ))
    }

    fn compaction(entries: &[TranscriptEntry]) -> Vec<serde_json::Value> {
        entries
            .iter()
            .map(|entry| serde_json::to_value(&entry.body).unwrap())
            .collect()
    }

    fn acp_update(value: serde_json::Value) -> SessionUpdate {
        serde_json::from_value(value).expect("an ACP session update")
    }

    fn plans(entries: &[TranscriptEntry]) -> Vec<serde_json::Value> {
        entries
            .iter()
            .map(|entry| serde_json::to_value(&entry.body).unwrap()["plan"].clone())
            .collect()
    }

    #[tokio::test]
    async fn a_markdown_plan_is_one_entry_its_revisions_replace() {
        let markdown = |content: &str| {
            acp_update(serde_json::json!({
                "sessionUpdate": "plan_update",
                "plan": {"type": "markdown", "planId": "p1", "content": content},
            }))
        };
        let entries = folded(vec![markdown("# Draft"), markdown("# Final")]).await;
        assert_eq!(
            plans(&entries),
            [serde_json::json!({"type": "markdown", "planId": "p1", "content": "# Final"})]
        );
    }

    #[tokio::test]
    async fn a_legacy_plan_stays_the_sessions_one_plan_past_a_removed_markdown_plan() {
        let legacy = |status| {
            SessionUpdate::Plan(AcpPlan::new(vec![AcpPlanEntry::new(
                "write the test",
                PlanEntryPriority::High,
                status,
            )]))
        };
        let entries = folded(vec![
            legacy(PlanEntryStatus::Pending),
            acp_update(serde_json::json!({
                "sessionUpdate": "plan_update",
                "plan": {"type": "markdown", "planId": "plan-mode", "content": "# Plan"},
            })),
            acp_update(serde_json::json!({"sessionUpdate": "plan_removed", "planId": "plan-mode"})),
            legacy(PlanEntryStatus::Completed),
        ])
        .await;
        assert_eq!(
            plans(&entries),
            [
                serde_json::json!({"type": "items", "planId": "plan-1", "entries": [
                    {"content": "write the test", "priority": "high", "status": "completed"},
                ]}),
                serde_json::json!({"type": "items", "planId": "plan-mode", "entries": []}),
            ]
        );
    }

    #[tokio::test]
    async fn two_plan_ids_are_two_entries() {
        let markdown = |plan_id: &str| {
            acp_update(serde_json::json!({
                "sessionUpdate": "plan_update",
                "plan": {"type": "markdown", "planId": plan_id, "content": plan_id},
            }))
        };
        let entries = folded(vec![markdown("a"), markdown("b"), markdown("a")]).await;
        assert_eq!(entries.len(), 2);
    }

    #[tokio::test]
    async fn a_removed_plan_leaves_its_entry_holding_an_empty_plan() {
        let sink = HeldSink::default();
        let entries = fold_with(
            &sink,
            &mut TurnState::default(),
            vec![
                acp_update(serde_json::json!({
                    "sessionUpdate": "plan_update",
                    "plan": {"type": "markdown", "planId": "p1", "content": "# Plan"},
                })),
                acp_update(serde_json::json!({"sessionUpdate": "plan_removed", "planId": "p1"})),
                acp_update(
                    serde_json::json!({"sessionUpdate": "plan_removed", "planId": "unseen"}),
                ),
            ],
        )
        .await;
        assert_eq!(
            plans(&entries),
            [serde_json::json!({"type": "items", "planId": "p1", "entries": []})]
        );
        assert_eq!(
            *sink.changes.lock().await,
            [SessionChange::PlanRemoved("p1".to_string())],
            "a removal of a plan never announced sends nothing"
        );
    }

    #[tokio::test]
    async fn a_compaction_is_one_entry_its_chunks_grow_and_its_updates_patch() {
        let entries = folded(vec![
            compacting("cmp_1", CompactionStatus::InProgress),
            summary_chunk("cmp_1", "Kept "),
            summary_chunk("cmp_1", "the plan."),
            compacting("cmp_1", CompactionStatus::Completed),
        ])
        .await;

        assert_eq!(
            compaction(&entries),
            [serde_json::json!({
                "sessionUpdate": "compaction_update", "compactionId": "cmp_1",
                "status": "completed",
                "summary": [{"type": "text", "text": "Kept "}, {"type": "text", "text": "the plan."}]
            })]
        );
    }

    #[tokio::test]
    async fn a_compaction_names_its_id_and_ends_only_on_a_final_status() {
        let opened = FoldUpdate::from(compacting("cmp_1", CompactionStatus::InProgress));
        let chunk = FoldUpdate::from(summary_chunk("cmp_1", "Kept"));
        assert_eq!(opened.compaction_id().as_deref(), Some("cmp_1"));
        assert_eq!(chunk.compaction_id().as_deref(), Some("cmp_1"));
        assert!(!opened.ends_compaction());
        assert!(!chunk.ends_compaction());
        for status in [
            CompactionStatus::Completed,
            CompactionStatus::Failed,
            CompactionStatus::Cancelled,
        ] {
            let update = FoldUpdate::from(compacting("cmp_1", status));
            assert!(update.ends_compaction());
        }

        let sink = HeldSink::default();
        assert!(!holds_compaction(&sink, "cmp_1").await);
        handle_update(&sink, opened, &mut TurnState::default()).await;
        assert!(holds_compaction(&sink, "cmp_1").await);
        assert!(!holds_compaction(&sink, "cmp_2").await);
    }

    #[tokio::test]
    async fn a_first_summary_chunk_whose_block_is_dropped_still_opens_its_compaction() {
        let image = SessionUpdate::CompactionSummaryChunk(CompactionSummaryChunk::new(
            "cmp_1".to_string(),
            ContentBlock::Image(agent_client_protocol::v1::schema::ImageContent::new(
                "aGk=",
                "image/png",
            )),
        ));
        let entries = folded(vec![image]).await;
        assert_eq!(
            compaction(&entries),
            [serde_json::json!({
                "sessionUpdate": "compaction_update", "compactionId": "cmp_1",
                "status": "in_progress", "summary": []
            })]
        );
    }

    #[tokio::test]
    async fn a_compaction_summary_keeps_only_text_and_links_as_every_fold_path_does() {
        let image: ContentBlock = serde_json::from_value(
            serde_json::json!({"type": "image", "data": "aGk=", "mimeType": "image/png"}),
        )
        .unwrap();
        let summary = || {
            vec![
                ContentBlock::from("Kept the plan.".to_string()),
                image.clone(),
            ]
        };
        let entries = folded(vec![
            SessionUpdate::CompactionUpdate(
                CompactionUpdate::new("cmp_1", CompactionStatus::InProgress).summary(summary()),
            ),
            compacting("cmp_2", CompactionStatus::InProgress),
            SessionUpdate::CompactionUpdate(
                CompactionUpdate::new("cmp_2", CompactionStatus::Completed).summary(summary()),
            ),
        ])
        .await;

        let kept = serde_json::json!([{"type": "text", "text": "Kept the plan."}]);
        assert_eq!(
            compaction(&entries)
                .iter()
                .map(|body| body["summary"].clone())
                .collect::<Vec<_>>(),
            [kept.clone(), kept]
        );
    }

    #[tokio::test]
    async fn compaction_meta_patches_by_key_as_acp_has_it() {
        let meta = |value: serde_json::Value| -> serde_json::Map<String, serde_json::Value> {
            serde_json::from_value(value).unwrap()
        };
        let entries = folded(vec![
            SessionUpdate::CompactionUpdate(
                CompactionUpdate::new("cmp_1", CompactionStatus::InProgress)
                    .meta(meta(serde_json::json!({"a": 1, "b": 2}))),
            ),
            SessionUpdate::CompactionUpdate(
                CompactionUpdate::new("cmp_1", CompactionStatus::Completed)
                    .meta(meta(serde_json::json!({"a": null, "c": 3}))),
            ),
        ])
        .await;

        assert_eq!(
            compaction(&entries)[0]["_meta"],
            serde_json::json!({"b": 2, "c": 3})
        );
    }

    #[tokio::test]
    async fn a_null_summary_clears_it_as_acp_patches() {
        let entries = folded(vec![
            summary_chunk("cmp_1", "Kept the plan."),
            SessionUpdate::CompactionUpdate(
                CompactionUpdate::new("cmp_1", CompactionStatus::Failed)
                    .summary(None::<Vec<ContentBlock>>),
            ),
        ])
        .await;

        assert_eq!(
            compaction(&entries),
            [serde_json::json!({
                "sessionUpdate": "compaction_update", "compactionId": "cmp_1", "status": "failed"
            })]
        );
    }

    #[tokio::test]
    async fn a_summary_chunk_of_an_unseen_compaction_opens_one_in_progress() {
        let entries = folded(vec![summary_chunk("cmp_2", "Kept the plan.")]).await;

        assert_eq!(
            compaction(&entries),
            [serde_json::json!({
                "sessionUpdate": "compaction_update", "compactionId": "cmp_2",
                "status": "in_progress",
                "summary": [{"type": "text", "text": "Kept the plan."}]
            })]
        );
    }

    #[tokio::test]
    async fn a_notice_is_relayed_and_records_nothing() {
        let sink = HeldSink::default();
        let entries = fold_with(
            &sink,
            &mut TurnState::default(),
            vec![SessionUpdate::Notice(
                Notice::new(NoticeSeverity::Warning, "MCP server unavailable")
                    .description("Continuing without it."),
            )],
        )
        .await;

        assert!(entries.is_empty(), "a notice is not history");
        assert_eq!(
            *sink.changes.lock().await,
            [SessionChange::Notice(
                v2::Notice::new(v2::NoticeSeverity::Warning, "MCP server unavailable")
                    .description("Continuing without it.")
            )]
        );
    }

    #[tokio::test]
    async fn terminal_output_appends_to_its_terminal_and_an_update_patches_it() {
        let sink = HeldSink::default();
        let mut turn = TurnState::default();
        fold_terminal_update(
            &sink,
            &mut turn,
            v2::TerminalUpdate::new("term_1").command("ls".to_string()),
        )
        .await;
        append_terminal_output(
            &sink,
            &mut turn,
            v2::TerminalOutputChunk::new("term_1", "aGk="),
        )
        .await;
        append_terminal_output(
            &sink,
            &mut turn,
            v2::TerminalOutputChunk::new("term_2", "eW8="),
        )
        .await;
        fold_terminal_update(
            &sink,
            &mut turn,
            v2::TerminalUpdate::new("term_1")
                .exit_status(v2::TerminalExitStatus::new().exit_code(0)),
        )
        .await;

        assert_eq!(
            compaction(&sink.entries.lock().await),
            [
                serde_json::json!({
                    "sessionUpdate": "terminal_update", "terminalId": "term_1",
                    "command": "ls", "output": {"data": "aGk="}, "exitStatus": {"exitCode": 0}
                }),
                serde_json::json!({
                    "sessionUpdate": "terminal_update", "terminalId": "term_2",
                    "output": {"data": "eW8="}
                }),
            ]
        );
    }

    #[tokio::test]
    async fn only_a_readable_terminal_item_is_folded() {
        let sink = HeldSink::default();
        let mut turn = TurnState::default();
        let hologram = serde_json::json!({"sessionUpdate": "hologram"});
        let unreadable = serde_json::json!({"sessionUpdate": "terminal_output_chunk"});

        assert!(!fold_terminal_item(&sink, &mut turn, &hologram).await);
        assert!(!fold_terminal_item(&sink, &mut turn, &unreadable).await);
        assert!(sink.entries.lock().await.is_empty());
    }

    /// A variant this build does not map warns *once* per variant per turn,
    /// rather than returning silently or flooding a log once per chunk.
    #[test]
    fn a_cursor_is_no_unmapped_update() {
        let wire = serde_json::json!({"sessionUpdate": "cursor_update", "cursorId": "c"});
        let update: SessionUpdate = serde_json::from_value(wire).expect("an ACP update");
        assert!(matches!(FoldUpdate::from(update), FoldUpdate::Cursor));
    }

    #[test]
    fn an_unmapped_update_warns_once_per_variant() {
        let mut turn = TurnState::default();
        assert!(turn.warn_once("plan"), "the first is worth saying");
        assert!(!turn.warn_once("plan"), "the second is noise");
        assert!(turn.warn_once("usage_update"), "a different variant is not");
    }

    /// The name warned about is the schema's own tag, not a hand-kept table.
    #[test]
    fn the_warned_variant_is_the_schema_s_own_tag() {
        let update = SessionUpdate::AgentMessageChunk(ContentChunk::new("hi".to_string().into()));
        assert_eq!(update_variant(&update), "agent_message_chunk");
    }

    #[tokio::test]
    async fn session_state_updates_become_session_changes() {
        let sink = HeldSink::default();
        let entries = fold_with(
            &sink,
            &mut TurnState::default(),
            vec![
                SessionUpdate::CurrentModeUpdate(CurrentModeUpdate::new("plan")),
                SessionUpdate::ConfigOptionUpdate(ConfigOptionUpdate::new(vec![])),
                SessionUpdate::UsageUpdate(UsageUpdate::new(10, 100)),
                SessionUpdate::AvailableCommandsUpdate(AvailableCommandsUpdate::new(vec![])),
                SessionUpdate::SessionInfoUpdate(SessionInfoUpdate::new().title("Fix the build")),
            ],
        )
        .await;

        assert!(entries.is_empty(), "session state is not history");
        assert_eq!(
            *sink.changes.lock().await,
            vec![
                SessionChange::Mode("plan".to_string()),
                SessionChange::ConfigOptions(vec![]),
                SessionChange::Usage {
                    used: 10,
                    size: 100,
                    cost: None,
                },
                SessionChange::Commands(v2::AvailableCommandsUpdate::new(vec![])),
                SessionChange::AgentTitle("Fix the build".to_string()),
            ]
        );
    }

    #[tokio::test]
    async fn a_usage_update_keeps_its_cost_when_it_has_one() {
        let sink = HeldSink::default();
        fold_with(
            &sink,
            &mut TurnState::default(),
            vec![
                SessionUpdate::UsageUpdate(UsageUpdate::new(10, 100).cost(Cost::new(0.42, "USD"))),
                SessionUpdate::UsageUpdate(UsageUpdate::new(20, 100)),
            ],
        )
        .await;

        assert_eq!(
            *sink.changes.lock().await,
            vec![
                SessionChange::Usage {
                    used: 10,
                    size: 100,
                    cost: Some(uniji_protocol::session::SessionCost {
                        amount: 0.42,
                        currency: "USD".to_string(),
                    }),
                },
                SessionChange::Usage {
                    used: 20,
                    size: 100,
                    cost: None,
                },
            ]
        );
    }

    #[tokio::test]
    async fn idle_updates_change_the_session_and_record_nothing() {
        let sink = HeldSink::default();
        for update in [
            SessionUpdate::SessionInfoUpdate(SessionInfoUpdate::new().title("t")),
            SessionUpdate::AvailableCommandsUpdate(AvailableCommandsUpdate::new(vec![])),
            SessionUpdate::UsageUpdate(UsageUpdate::new(10, 100)),
            SessionUpdate::CurrentModeUpdate(CurrentModeUpdate::new("plan")),
            SessionUpdate::AgentMessageChunk(ContentChunk::new("hi".to_string().into())),
        ] {
            fold_idle_update(&sink, update.into()).await;
        }

        assert!(sink.entries.lock().await.is_empty());
        assert_eq!(
            *sink.changes.lock().await,
            vec![
                SessionChange::AgentTitle("t".to_string()),
                SessionChange::Commands(v2::AvailableCommandsUpdate::new(vec![])),
                SessionChange::Usage {
                    used: 10,
                    size: 100,
                    cost: None,
                },
            ]
        );
    }

    #[tokio::test]
    async fn an_agent_s_commands_reach_the_session() {
        let sink = HeldSink::default();
        let commands = vec![
            AvailableCommand::new("compact", "Summarise").input(
                AvailableCommandInput::Unstructured(UnstructuredCommandInput::new("focus on")),
            ),
            AvailableCommand::new("clear", "Start over"),
        ];
        fold_idle_update(
            &sink,
            SessionUpdate::AvailableCommandsUpdate(AvailableCommandsUpdate::new(commands)).into(),
        )
        .await;

        assert_eq!(
            *sink.changes.lock().await,
            vec![SessionChange::Commands(v2::AvailableCommandsUpdate::new(
                vec![
                    v2::AvailableCommand::Command(v2::Command::new("compact", "Summarise").input(
                        v2::AvailableCommandInput::Text(v2::TextCommandInput::new("focus on")),
                    )),
                    v2::AvailableCommand::Command(v2::Command::new("clear", "Start over")),
                ]
            ))]
        );
    }

    fn claude_meta(tool_name: &str) -> Meta {
        serde_json::json!({"claudeCode": {"toolName": tool_name}})
            .as_object()
            .cloned()
            .unwrap_or_default()
    }

    #[tokio::test]
    async fn a_claude_mcp_call_names_its_source_and_keeps_it_through_updates() {
        let sink = HeldSink::default();
        let mut turn = TurnState::default();
        let tool = "mcp__safari__evaluate_javascript";
        fold_with(
            &sink,
            &mut turn,
            vec![SessionUpdate::ToolCall(
                AcpToolCall::new("toolu_1", tool)
                    .name(tool.to_string())
                    .meta(claude_meta(tool)),
            )],
        )
        .await;
        if let Some(EntryBody::ToolCallUpdate(call)) = sink
            .entries
            .lock()
            .await
            .first_mut()
            .map(|entry| &mut entry.body)
        {
            let mut meta = std::mem::take(&mut call.meta).take().unwrap_or_default();
            meta.insert("sh.uniji/review".into(), serde_json::json!({"id": "rv_1"}));
            *call = call.clone().meta(meta);
        }

        let entries = fold_with(
            &sink,
            &mut turn,
            vec![SessionUpdate::ToolCallUpdate(
                AcpToolCallUpdate::new(
                    "toolu_1",
                    ToolCallUpdateFields::new().status(ToolCallStatus::Completed),
                )
                .meta(claude_meta(tool)),
            )],
        )
        .await;

        let wire = serde_json::to_value(&entries[0].body).expect("an entry serializes");
        assert_eq!(wire["name"], tool);
        assert_eq!(
            wire["_meta"],
            serde_json::json!({
                "sh.uniji/toolCall": {
                    "source": {"type": "mcp", "server": "safari", "tool": "evaluate_javascript"},
                },
                "sh.uniji/review": {"id": "rv_1"},
            })
        );
    }

    #[tokio::test]
    async fn a_source_a_translator_named_itself_reaches_the_wire() {
        let sink = HeldSink::default();
        let mut turn = TurnState::default();
        let source =
            serde_json::json!({"type": "mcp", "server": "safari", "tool": "evaluate_javascript"});
        let meta = serde_json::json!({"sh.uniji/toolCall": {"source": source.clone()}})
            .as_object()
            .cloned()
            .unwrap_or_default();
        let entries = fold_with(
            &sink,
            &mut turn,
            vec![SessionUpdate::ToolCall(
                AcpToolCall::new("toolu_1", "Run it")
                    .name("mcp__safari__evaluate_javascript".to_string())
                    .meta(meta),
            )],
        )
        .await;

        let wire = serde_json::to_value(&entries[0].body).expect("an entry serializes");
        assert_eq!(wire["_meta"]["sh.uniji/toolCall"]["source"], source);
    }

    #[tokio::test]
    async fn what_a_translator_carries_is_relayed_whole_beside_a_member_that_does_not_read() {
        let sink = HeldSink::default();
        let mut turn = TurnState::default();
        let source = serde_json::json!({"type": "mcp", "server": "s", "tool": "t", "later": 1});
        let role = serde_json::json!({"type": "question", "questions": [{"later": 2}]});
        let meta = serde_json::json!({"sh.uniji/toolCall":
            {"source": source.clone(), "role": role.clone(), "lastLine": "12"}})
        .as_object()
        .cloned()
        .unwrap_or_default();
        let entries = fold_with(
            &sink,
            &mut turn,
            vec![SessionUpdate::ToolCall(
                AcpToolCall::new("toolu_1", "Run it").meta(meta),
            )],
        )
        .await;

        let wire = serde_json::to_value(&entries[0].body).expect("an entry serializes");
        assert_eq!(wire["_meta"]["sh.uniji/toolCall"]["source"], source);
        assert_eq!(wire["_meta"]["sh.uniji/toolCall"]["role"], role);
    }

    #[tokio::test]
    async fn an_update_that_drops_unchanged_meta_keeps_the_calls_source() {
        let sink = HeldSink::default();
        let mut turn = TurnState::default();
        let tool = "mcp__safari__evaluate_javascript";
        let entries = fold_with(
            &sink,
            &mut turn,
            vec![
                SessionUpdate::ToolCall(
                    AcpToolCall::new("toolu_1", tool)
                        .name(tool.to_string())
                        .meta(claude_meta(tool)),
                ),
                SessionUpdate::ToolCallUpdate(AcpToolCallUpdate::new(
                    "toolu_1",
                    ToolCallUpdateFields::new().status(ToolCallStatus::Completed),
                )),
            ],
        )
        .await;

        let wire = serde_json::to_value(&entries[0].body).expect("an entry serializes");
        assert_eq!(wire["status"], "completed");
        assert_eq!(
            wire["_meta"]["sh.uniji/toolCall"]["source"],
            serde_json::json!({"type": "mcp", "server": "safari", "tool": "evaluate_javascript"})
        );
    }

    #[tokio::test]
    async fn a_skill_call_gains_its_skill_source_when_an_update_names_it() {
        let sink = HeldSink::default();
        let mut turn = TurnState::default();
        let opened = fold_with(
            &sink,
            &mut turn,
            vec![SessionUpdate::ToolCall(
                AcpToolCall::new("toolu_1", "Load skill")
                    .name("Skill".to_string())
                    .meta(claude_meta("Skill")),
            )],
        )
        .await;
        let wire = serde_json::to_value(&opened[0].body).expect("an entry serializes");
        assert_eq!(
            wire["_meta"]["sh.uniji/toolCall"]["source"]["type"],
            "builtin"
        );

        let entries = fold_with(
            &sink,
            &mut turn,
            vec![
                SessionUpdate::ToolCallUpdate(AcpToolCallUpdate::new(
                    "toolu_1",
                    ToolCallUpdateFields::new().title("Load skill: acme:acme-tasks".to_string()),
                )),
                SessionUpdate::ToolCallUpdate(
                    AcpToolCallUpdate::new(
                        "toolu_1",
                        ToolCallUpdateFields::new().status(ToolCallStatus::Completed),
                    )
                    .meta(claude_meta("Skill")),
                ),
            ],
        )
        .await;

        let wire = serde_json::to_value(&entries[0].body).expect("an entry serializes");
        assert_eq!(
            wire["_meta"]["sh.uniji/toolCall"]["source"],
            serde_json::json!({"type": "skill", "name": "acme:acme-tasks"})
        );
    }

    #[tokio::test]
    async fn a_skill_title_from_an_unknown_agent_carries_no_source() {
        let sink = HeldSink::default();
        let entries = fold_with(
            &sink,
            &mut TurnState::default(),
            vec![SessionUpdate::ToolCall(
                AcpToolCall::new("call_1", "Load skill: proofread").name("Skill".to_string()),
            )],
        )
        .await;

        let wire = serde_json::to_value(&entries[0].body).expect("an entry serializes");
        assert!(wire.get("_meta").is_none());
    }

    #[tokio::test]
    async fn a_call_without_claude_code_s_tool_name_carries_no_source() {
        let sink = HeldSink::default();
        let entries = fold_with(
            &sink,
            &mut TurnState::default(),
            vec![SessionUpdate::ToolCall(
                AcpToolCall::new("call_1", "mcp__a__b").name("mcp__a__b".to_string()),
            )],
        )
        .await;

        let wire = serde_json::to_value(&entries[0].body).expect("an entry serializes");
        assert_eq!(wire["name"], "mcp__a__b");
        assert!(wire.get("_meta").is_none());
    }

    async fn told_after(updates: Vec<serde_json::Value>) -> serde_json::Value {
        let entries = folded(updates.into_iter().map(acp_update).collect()).await;
        let wire = serde_json::to_value(&entries[0].body).expect("an entry serializes");
        wire["_meta"]["sh.uniji/toolCall"].clone()
    }

    fn opened(kind: &str, meta: &serde_json::Value) -> serde_json::Value {
        serde_json::json!({"sessionUpdate": "tool_call", "toolCallId": "c", "title": "Terminal",
            "kind": kind, "rawInput": {}, "_meta": meta})
    }

    fn given(input: &serde_json::Value) -> serde_json::Value {
        serde_json::json!({"sessionUpdate": "tool_call_update", "toolCallId": "c",
            "rawInput": input})
    }

    #[tokio::test]
    async fn a_claude_shell_call_keeps_its_description_past_its_output() {
        let claude = serde_json::json!({"claudeCode": {"toolName": "Bash"}});
        let input = serde_json::json!({"command": "make", "description": "Build it"});
        let told = told_after(vec![
            opened("execute", &claude),
            given(&input),
            serde_json::json!({"sessionUpdate": "tool_call_update", "toolCallId": "c",
                "status": "completed", "_meta": claude,
                "content": [{"type": "content", "content": {"type": "text", "text": "built"}}]}),
        ])
        .await;
        assert_eq!(
            told,
            serde_json::json!({"source": {"type": "builtin"}, "description": "Build it"})
        );
    }

    #[tokio::test]
    async fn a_description_is_read_under_either_name_claude_gives_it() {
        let claude = serde_json::json!({"claudeCode": {"toolName": "Bash"}});
        for (input, said) in [
            (
                serde_json::json!({"command_description": "Build it"}),
                "Build it",
            ),
            (
                serde_json::json!({"command_description": "b", "description": "a"}),
                "a",
            ),
        ] {
            let told = told_after(vec![opened("execute", &claude), given(&input)]).await;
            assert_eq!(told["description"], said, "{input}");
        }
    }

    #[tokio::test]
    async fn only_a_shell_call_of_a_known_agent_that_says_something_carries_a_description() {
        let claude = serde_json::json!({"claudeCode": {"toolName": "Bash"}});
        let unknown = serde_json::json!({"other": 1});
        for (kind, meta, description) in [
            ("think", &claude, serde_json::json!("Map the parser")),
            ("execute", &unknown, serde_json::json!("recursive delete")),
            ("execute", &claude, serde_json::json!("  ")),
            ("execute", &claude, serde_json::json!(3)),
            ("execute", &claude, serde_json::Value::Null),
        ] {
            let input = serde_json::json!({"command": "make", "description": description});
            let told = told_after(vec![opened(kind, meta), given(&input)]).await;
            assert!(told.get("description").is_none(), "{kind} {input}: {told}");
        }
    }

    #[test]
    fn the_terminal_joins_the_calls_content_once() {
        let held = v2::ToolCallUpdate::new("call_1").content(vec![v2::ToolCallContent::from(
            "Command running in background",
        )]);
        let shown = show_terminal(held, "call_1");
        assert_eq!(shown.content.clone().take().map(|c| c.len()), Some(2));
        assert_eq!(show_terminal(shown.clone(), "call_1"), shown);
    }

    #[test]
    fn a_call_that_cannot_stop_clears_only_a_capability_it_advertised() {
        let open = cancellable(v2::ToolCallUpdate::new("call_1"), true);
        assert!(open.capabilities.value().is_some());
        let closed = cancellable(open, false);
        assert!(closed.capabilities.is_null());
        assert!(
            cancellable(v2::ToolCallUpdate::new("call_2"), false)
                .capabilities
                .is_undefined()
        );
    }
}
