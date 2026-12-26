use std::collections::VecDeque;

use agent_client_protocol::v1::schema::{
    ContentChunk, Diff as AcpDiff, PermissionOption as AcpPermissionOption,
    PermissionOptionKind as AcpPermissionOptionKind, Plan as AcpPlan, PlanEntry as AcpPlanEntry,
    PlanEntryPriority, PlanEntryStatus, SessionId as AcpSessionId, SessionNotification,
    SessionUpdate, StopReason, ToolCall as AcpToolCall, ToolCallContent, ToolCallLocation,
    ToolCallStatus as AcpToolCallStatus, ToolCallUpdate, ToolCallUpdateFields, ToolKind,
};
use uniji_server::fold::update_variant;

use serde_json::{Value, json};

use super::{asks::*, sink::*, titles::*, turn::*};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use agent_client_protocol::v1::schema::{self as v1, ContentBlock, RequestPermissionRequest};
use anyhow::Result;
use futures::future::BoxFuture;
use tokio::sync::mpsc;

use uniji_protocol::entry::{self, TranscriptEntry, v2};
use uniji_protocol::{event::Event, permission::PermissionRequestedNotification};
use uniji_server::fold::{TurnState, handle_update};
use uniji_server::own_turn::{OwnTurns, ends_unprompted_turn};

use crate::channel::CancelHandle;
use crate::channel::{SessionChannel, TurnUpdate};
use crate::elicitation::OrderedForm;
use crate::pending_steers::PendingSteers;
use crate::session_file::Transcript;
use crate::state::{Handoff, PromptAnswer, QueuedReply};

mod chunks;
mod message_ids;
mod permissions;
mod tool_calls;
mod turn_ends;
mod updates;

fn no_steers() -> PendingSteers {
    PendingSteers::new(mpsc::unbounded_channel().1)
}
use crate::testing::{failing_runner, harness, said};

fn agent(message_id: &str, text: &str) -> entry::EntryBody {
    entry::EntryBody::AgentMessage(v2::AgentMessage::new(message_id).content(vec![text.into()]))
}

fn blocks(chunks: &[&str]) -> Vec<v2::ContentBlock> {
    chunks.iter().map(|&chunk| chunk.into()).collect()
}

fn agent_chunks(message_id: &str, chunks: &[&str]) -> entry::EntryBody {
    entry::EntryBody::AgentMessage(v2::AgentMessage::new(message_id).content(blocks(chunks)))
}

fn thought_chunks(message_id: &str, chunks: &[&str]) -> entry::EntryBody {
    entry::EntryBody::AgentThought(v2::AgentThought::new(message_id).content(blocks(chunks)))
}

fn user_chunks(message_id: &str, chunks: &[&str]) -> entry::EntryBody {
    entry::EntryBody::UserMessage(v2::UserMessage::new(message_id).content(blocks(chunks)))
}

fn thought(message_id: &str, text: &str) -> entry::EntryBody {
    entry::EntryBody::AgentThought(v2::AgentThought::new(message_id).content(vec![text.into()]))
}

fn turn_end(stop_reason: &str) -> entry::EntryBody {
    entry::EntryBody::TurnEnd(entry::TurnEndBody {
        stop_reason: stop_reason.to_string(),
    })
}

fn wire(entry: &TranscriptEntry) -> Value {
    serde_json::to_value(&entry.body).expect("a body serialises")
}

fn is_call(entry: &TranscriptEntry) -> bool {
    matches!(entry.body, entry::EntryBody::ToolCallUpdate(_))
}

/// The session updates of a committed tape, in order.
fn updates_of(tape: &str) -> Vec<SessionUpdate> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/acp")
        .join(tape);
    std::fs::read_to_string(path)
        .expect("the fixture is checked in")
        .lines()
        .skip(1)
        .map(|line| serde_json::from_str::<Value>(line).expect("a tape line is JSON"))
        .filter(|line| line["method"] == "session/update")
        .map(|line| {
            serde_json::from_value::<SessionNotification>(line["payload"]["params"].clone())
                .expect("the SDK decodes the recorded update")
                .update
        })
        .collect()
}

/// Drives a list of ACP updates through the fold and hands back the
/// transcript they produced.
async fn folded(updates: Vec<SessionUpdate>) -> Vec<TranscriptEntry> {
    fold_with(&mut TurnState::default(), updates).await
}

/// [`folded`], against a caller-held [`TurnState`] — for the assertions
/// about what the fold *remembered*, which the state has to outlive the
/// call to make.
async fn fold_with(turn: &mut TurnState, updates: Vec<SessionUpdate>) -> Vec<TranscriptEntry> {
    fold_publishing(turn, updates).await.0
}

/// [`fold_with`], also handing back every event the fold published.
async fn fold_publishing(
    turn: &mut TurnState,
    updates: Vec<SessionUpdate>,
) -> (Vec<TranscriptEntry>, Vec<Event>) {
    let (state, mut events) = harness(vec![("stub".to_string(), failing_runner())]);
    let session_id = "stub:fold";
    let transcript = Arc::new(Transcript::held(Vec::new()));
    let sink = DaemonSink {
        session_id,
        transcript: &transcript,
        state: &state,
    };

    for update in updates {
        handle_update(&sink, update.into(), turn).await;
    }

    let mut published = Vec::new();
    while let Ok(sequenced) = events.try_recv() {
        published.push(sequenced.event);
    }
    let entries = transcript.lock().await.clone();
    (entries, published)
}

fn chunk(text: &str, message_id: &'static str) -> ContentChunk {
    ContentChunk::new(text.to_string().into()).message_id(message_id)
}

fn idless(text: &str) -> ContentChunk {
    ContentChunk::new(text.to_string().into())
}

/// A session channel that hands `run_turn` a fixed script.
///
/// The whole point is to reach `run_turn` itself: the arm that ends a turn
/// is unreachable through [`handle_update`], so a fold-level fixture
/// cannot observe what a turn's end records.
struct ScriptedSession(VecDeque<TurnUpdate>);

impl ScriptedSession {
    fn new(script: Vec<TurnUpdate>) -> Self {
        Self(script.into())
    }

    fn ended(stop_reason: StopReason) -> TurnUpdate {
        TurnUpdate::Ended(stop_reason)
    }

    fn says(update: SessionUpdate) -> TurnUpdate {
        TurnUpdate::Notification(SessionNotification::new(AcpSessionId::new("acp-1"), update))
    }
}

impl SessionChannel for ScriptedSession {
    fn send_prompt(
        &mut self,
        _prompt: Vec<ContentBlock>,
    ) -> Result<(), agent_client_protocol::Error> {
        Ok(())
    }

    fn read_update(&mut self) -> BoxFuture<'_, Result<TurnUpdate, agent_client_protocol::Error>> {
        Box::pin(async move { Ok(self.0.pop_front().expect("the script has another update")) })
    }

    fn cancel_handle(&self) -> CancelHandle {
        unreachable!("`run_turn` never cancels the session it drives")
    }
}

/// A hosted session whose connection closed and whose exit report never comes.
struct HungUp(Option<TurnUpdate>);

impl SessionChannel for HungUp {
    fn send_prompt(
        &mut self,
        _prompt: Vec<ContentBlock>,
    ) -> Result<(), agent_client_protocol::Error> {
        Ok(())
    }

    fn read_update(&mut self) -> BoxFuture<'_, Result<TurnUpdate, agent_client_protocol::Error>> {
        let next = self.0.take();
        Box::pin(async move {
            match next {
                Some(update) => Ok(update),
                None => std::future::pending().await,
            }
        })
    }

    fn cancel_handle(&self) -> CancelHandle {
        unreachable!("`run_turn` never cancels the session it drives")
    }

    fn is_hosted(&self) -> bool {
        true
    }
}

/// A turn no cancel stops and whose agent never goes away, noting whether it was answered.
#[derive(Default)]
struct Answering(std::sync::atomic::AtomicBool);

impl TurnGate for Answering {
    fn hand_over_then(
        &self,
        send: &mut dyn FnMut() -> Result<(), agent_client_protocol::Error>,
    ) -> Result<Handoff, agent_client_protocol::Error> {
        send().map(|()| Handoff::Sent)
    }

    fn gone(&self) -> BoxFuture<'_, ()> {
        Box::pin(std::future::pending())
    }

    fn answered(&self) {
        self.0.store(true, Ordering::SeqCst);
    }

    fn hand_steer(&self, _: &QueuedReply) -> Option<PromptAnswer> {
        None
    }

    fn steer_settled(&self) -> bool {
        true
    }

    fn steer_handed_back(&self, _: &QueuedReply, _: PromptAnswer) -> bool {
        false
    }
}

/// Runs one prompted turn per `Ended` in the script, through `run_turn`.
async fn turns(script: Vec<TurnUpdate>) -> Vec<TranscriptEntry> {
    let (state, _events) = harness(vec![("stub".to_string(), failing_runner())]);
    let transcript = Arc::new(Transcript::held(Vec::new()));
    let count = script
        .iter()
        .filter(|update| matches!(update, TurnUpdate::Ended(_)))
        .count();
    let mut session = ScriptedSession::new(script);
    for _ in 0..count {
        let reason = run_turn(
            &DaemonSink {
                session_id: "stub:turns",
                transcript: &transcript,
                state: &state,
            },
            &mut session,
            &[v2::ContentBlock::from("go")],
            &mut no_steers(),
            &mut OwnTurns::default(),
            &Answering::default(),
            state.shutdown.admitting(),
        )
        .await
        .expect("the scripted turn runs to its end");
        crate::turn_end::record_ending(
            &state,
            "stub:turns",
            &transcript,
            &crate::turn_end::Ending::Stopped(reason),
        )
        .await;
    }
    transcript.lock().await.clone()
}

/// Real ACP JSON, in ACP's own camelCase, exactly as an adapter puts it on
/// the wire — decoded through the SDK's own `Deserialize`, never
/// hand-built in Rust. A fixture built in Rust would test the daemon's
/// understanding of ACP, not ACP itself.
fn acp_fixture_updates() -> Vec<SessionUpdate> {
    let raw = std::fs::read_to_string(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/acp/tool-call-lifecycle.json"),
    )
    .expect("the fixture is checked in");
    serde_json::from_str(&raw).expect("the SDK decodes its own wire format")
}
