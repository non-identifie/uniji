//! What the daemon holds while it runs: the session list, each session's turn
//! control, and the channels every connection reads.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use tokio::sync::{Mutex, broadcast, mpsc, oneshot};

use crate::lifecycle::Lifecycle;
use uniji_protocol::entry::{TranscriptEntry, v2};
use uniji_protocol::{
    RpcError,
    event::Event,
    prompt::{ContentBlock, IdempotencyKey, PromptCapabilities},
    sequence::{Seq, Topic},
    session::{PendingArchive, SessionId, SessionMark, SessionUsage},
    session_options::{InitialSessionConfigOption, SessionConfigOption},
};

use crate::adapter::AdapterRegistry;
use crate::asks::{AskScope, Asks};
use crate::channel::{CallQueue, CancelHandle, ConfigHandle, SteerHandle};
use crate::config::SessionConfig;
use crate::extension::ConnectionId;
use crate::sequence::{SequencedEvent, Sequences};
use crate::session_file::Transcript;

mod titles;

pub use titles::{LabelOrigin, TitleRequests};

/// The stream every connection reads: each event numbered in send order, so
/// that a replay can name the last one it reflects.
#[derive(Debug)]
pub struct NumberedStream {
    number: std::sync::Mutex<u64>,
    pub(crate) tx: broadcast::Sender<uniji_server::backend::Numbered>,
}

impl Default for NumberedStream {
    fn default() -> Self {
        Self::with_depth(256)
    }
}

impl NumberedStream {
    /// A stream holding up to `depth` events a slow connection has not read.
    #[must_use]
    pub fn with_depth(depth: usize) -> Self {
        Self {
            number: std::sync::Mutex::default(),
            tx: broadcast::channel(depth).0,
        }
    }

    fn locked(&self) -> std::sync::MutexGuard<'_, u64> {
        self.number
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// A receiver of every event sent from now on.
    pub(crate) fn subscribe(&self) -> broadcast::Receiver<uniji_server::backend::Numbered> {
        self.tx.subscribe()
    }

    /// The number of the last event sent, which a replay taken now reflects.
    pub(crate) fn last(&self) -> u64 {
        *self.locked()
    }

    /// Sends under the counter's lock, so numbers leave in the order taken.
    fn publish(&self, source: &SequencedEvent) {
        let mut number = self.locked();
        *number += 1;
        let _ = self.tx.send(uniji_server::backend::Numbered {
            number: *number,
            emitted: (source.event.clone(), source.seq),
            via: source.via.clone(),
        });
    }
}

/// How long the daemon waits for a `trusted` connection to accept one write
/// before giving up on the connection.
///
/// The bound is not what keeps a turn moving: nothing on a turn's path awaits a
/// connection. Without it, a connection that has stopped reading would leave the
/// daemon's write pending forever, holding a task and a socket.
pub const TRUSTED_WRITE_TIMEOUT: Duration = Duration::from_secs(5);

/// The generation of a session restored from disk, which belongs to no live
/// adapter connection. Live connections number from 1, so the sentinel is what
/// keeps `fail_adapter_sessions` — keyed on adapter name *and* generation —
/// from marking a restored session dead on behalf of a connection it was never
/// on.
pub(crate) const RESTORED_GENERATION: u64 = 0;

/// One session in the list: what it is called, where it runs, the agent behind
/// it when one is bound, and its transcript.
#[allow(clippy::struct_excessive_bools)]
pub struct SessionEntry {
    /// What the session list shows for it.
    pub label: String,
    /// Where [`Self::label`] came from, which decides what may replace it.
    pub label_origin: LabelOrigin,
    /// Live state, not persisted: a restart drops what was being generated.
    pub title_requests: TitleRequests,
    /// The ordinal `label` was minted from, carried so a restart can resume
    /// numbering past the highest restored session instead of minting a second
    /// "Session 1".
    pub label_n: u64,
    /// Which adapter this session lives on. Sessions outlive the adapter
    /// process, so the name is stored rather than looked up through a live
    /// connection.
    pub adapter: String,
    /// Which connection of that adapter minted this session. An adapter that
    /// dies and respawns leaves its old sessions on the old generation, so a
    /// late cleanup cannot mark the replacement's sessions dead.
    pub generation: u64,
    /// When the session was minted, in Unix epoch milliseconds.
    pub created_at: u64,
    /// The agent's own id for this session, when one is known — what
    /// `session/load` is keyed on. `None` for a session restored from a
    /// transcript written before the id was persisted.
    pub acp_session_id: Option<String>,
    /// The directory this session was created in, which `session/load` must be
    /// given rather than wherever the daemon happens to be running now.
    pub cwd: Option<PathBuf>,
    /// The name of the git repository `cwd` belongs to — see [`uniji_server::repo`].
    ///
    /// Resolved once, where `cwd` is decided, rather than per session list:
    /// answering it costs a `git` invocation, and the answer cannot change
    /// while the session lives because `cwd` cannot. `None` whenever git had
    /// no answer, which a client reads as "fall back to the path".
    ///
    /// Derived rather than persisted. It is a pure function of `cwd`, which
    /// the transcript header already carries, so writing it down would be a
    /// second source of truth that a repository renamed between restarts would
    /// immediately contradict.
    pub repo: Option<String>,
    /// The worktree the daemon made for this session, whose path is `cwd`.
    pub worktree: Option<crate::worktree::ManagedWorktree>,
    /// For a fork, the worktree it was made in, which its source owns.
    pub source_worktree: Option<crate::worktree::SourceWorktree>,
    /// Set when this session's adapter process exited under it.
    pub errored: bool,
    /// `None` for a session restored from disk, or one whose adapter exited
    /// under it: it has a transcript and an identity but no ACP session behind
    /// it. The next prompt binds one.
    pub prompt_tx: Option<PromptTx>,
    /// Held across the bind so two clients prompting an unbound session
    /// concurrently produce one ACP session rather than two racing agents
    /// appending to the same transcript.
    pub binding: Arc<Mutex<()>>,
    /// Read from a prompt's admission through its send; written for a whole
    /// rewind, so no prompt reaches the turn driver a rewind is replacing.
    pub admission: Arc<tokio::sync::RwLock<()>>,
    /// How this session's running turn is stopped. `None` for exactly the
    /// sessions `prompt_tx` is `None` for — there is no turn to stop until
    /// something has bound an ACP session behind it.
    pub turn: Option<TurnControl>,
    /// The session's entries.
    pub transcript: Arc<Transcript>,
    /// When this session's last transcript entry was recorded, or `None` for a
    /// session that has recorded none — and for one restored from a transcript
    /// written before entries carried a time.
    ///
    /// Cached here rather than derived per session list read: deriving it would mean
    /// taking every session's transcript lock inside `list_sessions`, and the
    /// value is already in hand at every site that appends under that lock.
    pub last_activity_at: Option<u64>,
    /// The message from this session's most recent failed turn, or `None` when
    /// its last turn succeeded — or when it has not had one.
    ///
    /// Its own field rather than a case of the session's status, because health
    /// is a separate axis: a bound session can be failing every turn, and a
    /// working one can be retrying after a failure. An enum covering both would
    /// be a cross product nobody can read.
    ///
    /// **Live state, cleared by a restart.** Nothing persists agent errors —
    /// `broadcast_error` publishes without writing, and `EntryBody` has no
    /// error variant — so this is as durable as `errored` is, which is to say
    /// not at all.
    pub last_error: Option<String>,
    /// What this session's agent declared it can be configured with, and where
    /// each option currently stands.
    ///
    /// A session restored from disk holds the last set its file recorded, with
    /// the values as they were, until the next bind replaces it with what the
    /// agent declares then.
    pub config: SessionConfig,
    /// How this session's options are changed, when there is an ACP session to
    /// change them on. `None` for exactly the sessions `prompt_tx` is `None`
    /// for — nothing to configure until something has bound an agent.
    pub config_handle: Option<ConfigHandle>,
    /// How a message is injected into this session's running turn, when its
    /// adapter offers that at all.
    ///
    /// `None` for every session `prompt_tx` is `None` for, **and** for a bound
    /// session whose adapter did not advertise the extension — so its
    /// presence is what [`uniji_protocol::session::SessionInfoCapabilities::steer`] reports, and
    /// there is no separate flag to drift from it.
    pub steer_handle: Option<SteerHandle>,
    /// `None` exactly when `steer_handle` would be for an unbound session.
    pub prompt_capabilities: Option<PromptCapabilities>,
    /// Whether the bound adapter forks verbatim (`crate::fork::reads_cut_point`).
    pub forks: bool,
    /// Sent on every bind. Live state, not persisted: a restored session binds without it.
    pub system_prompt: Option<Box<uniji_protocol::session::SystemPrompt>>,
    /// What the bound adapter offers for `system_prompt`; read only while bound.
    pub system_prompt_offer: Option<uniji_protocol::session::SessionSystemPromptCapabilities>,
    /// The client's servers and roots, sent on every bind after the daemon's own.
    /// Live state, not persisted: their `env` and headers can hold secrets.
    pub client_setup: crate::client_setup::ClientSetup,
    /// What the bound adapter takes of `client_setup`; read only while bound.
    pub setup_offer: uniji_protocol::session::SetupOffer,
    /// Whether the starting values this session was created with went out on
    /// `session/new`, so no `session/set_config_option` follows them.
    pub started_with_config: bool,
    /// When the session was archived, persisted as an `archived` record; `None`
    /// while it is active.
    pub archived_at: Option<u64>,
    /// Live state, not persisted: a restart forgets it until the next reading.
    pub usage: Option<SessionUsage>,
    /// Live state, not persisted: empty until the agent announces its slash
    /// commands, and a restart forgets them until it announces again.
    pub available_commands: Vec<v2::AvailableCommand>,
    /// A refused load's reason, until a turn records it as `context_lost`.
    /// Persisted on the `rebound` record, so a bind with no prompt behind it
    /// (a config set, a close, a restart) does not drop it.
    pub pending_context_lost: Option<String>,
    /// Live state, not persisted: the branch a resume recut, until a turn
    /// records it as `worktree_recut`.
    pub pending_worktree_recut: Option<String>,
    /// Live state, not persisted: the archive snapshot a resume's rebuilt worktree
    /// lacks, until a turn records it as `worktree_unrestored`.
    pub pending_worktree_unrestored: Option<crate::worktree::Unapplied>,
    /// Persisted as an `unread` record. Cleared by `mark_read` and by a close.
    pub unread_since: Option<u64>,
    /// Persisted as a `marked` record. Unmarked whenever `archived_at` is set.
    pub mark: SessionMark,
    /// What the running turn settles. Persisted as an `archive_armed` record while armed; a
    /// check is live state, which a restart forgets.
    pub pending_archive: Option<PendingArchive>,
    /// Counts the arms, so an archive scheduled for one never settles a later one.
    pub archive_arm: u64,
    /// The word the parent asked for of how the first prompt's turn ends. Persisted as a
    /// `finish_notice` record, until the parent has it.
    pub finish_notice: Option<crate::finish_notice::FinishNotice>,
    /// Read back from the transcript's last message from a person.
    pub last_prompt_at: Option<u64>,
    /// Persisted as a `needs_user` record: a restart does not answer it.
    pub attention: crate::attention::Attention,
    /// Whether this session may reach a phone. Kept in the session's header.
    pub notify: bool,
    /// A program started the session, not a person. Kept in the session's header.
    pub scripted: bool,
    /// Nobody watches it until it needs a person. Kept in the session's header.
    pub unattended: bool,
    /// The session this one sits under. Kept in the session's header.
    pub parent: Option<SessionId>,
    /// The session this one came from. Kept in the session's header.
    pub origin: Option<uniji_protocol::session::SessionOrigin>,
    /// `SessionHeader::inherits_through`
    pub inherits_through: Option<String>,
    /// Live state, not persisted: a dead adapter cannot report its tasks' ends.
    pub async_tasks: crate::air_tasks::AsyncTasks,
    /// Live state, not persisted: an agent predicts for the session it is running.
    pub prompt_suggestions: crate::air_suggestions::Predicted,
    /// Live state, not persisted: a restart forgets them, and a rewind then forks.
    pub agent_cursors: crate::agent_cursors::AgentCursors,
    /// Live state, not persisted: the count of the last prompt or steer its agent took.
    /// `crate::message_hops`
    pub message_hops: u32,
}

/// Stopping the turn on one bound session: whether there is one, and how to end
/// it.
///
/// The two travel together because neither is usable alone — cancelling with no
/// turn running is the case that has to be refused rather than forwarded, and a
/// flag nobody can act on says nothing. Cloneable so the session list's copy and the
/// task driving the turns share one truth about what is outstanding.
#[derive(Clone)]
pub struct TurnControl {
    /// Turns this session has accepted and not yet finished.
    ///
    /// A **count, raised at acceptance rather than at the start**, and both
    /// halves of that are load-bearing. `prompt` is accepted before the task
    /// driving the session picks it up, and answered once it is inserted — a
    /// client that offers a stop control the moment its prompt is answered
    /// would otherwise be told there is nothing running, for
    /// a turn that is about to start. And prompts queue, so a flag cleared at
    /// the end of one turn would report idle with another already waiting.
    outstanding: Arc<std::sync::atomic::AtomicUsize>,
    phase: Arc<std::sync::Mutex<TurnPhase>>,
    queued: Arc<std::sync::Mutex<Vec<std::sync::Weak<ReplySlot>>>>,
    gone: Arc<tokio::sync::watch::Sender<bool>>,
    ended_by_teardown: Arc<std::sync::atomic::AtomicBool>,
    cancel: CancelHandle,
    cancel_forwarded: Arc<std::sync::atomic::AtomicBool>,
    lowered: Arc<tokio::sync::Notify>,
    ask_settled: Arc<tokio::sync::Notify>,
    steers: PromptTx,
    calls: Option<CallQueue>,
    subagents: Option<crate::air_subagents::SubagentRoutes>,
    /// The compaction the agent started on its own that the running turn holds alone.
    upkeep: Arc<std::sync::Mutex<Option<String>>>,
    /// A `Stop` hook's prompt is accepted and its turn has not ended: that turn is a hook's.
    hook_chain: Arc<std::sync::atomic::AtomicBool>,
}

impl std::fmt::Debug for TurnControl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TurnControl")
            .field("outstanding", &self.outstanding)
            .field("phase", &self.phase)
            .finish_non_exhaustive()
    }
}

impl TurnControl {
    #[must_use]
    pub(crate) fn new(
        outstanding: Arc<std::sync::atomic::AtomicUsize>,
        cancel: CancelHandle,
        steers: PromptTx,
    ) -> Self {
        Self {
            outstanding,
            phase: Arc::default(),
            queued: Arc::default(),
            gone: Arc::new(tokio::sync::watch::Sender::new(false)),
            ended_by_teardown: Arc::default(),
            cancel,
            cancel_forwarded: Arc::default(),
            lowered: Arc::new(tokio::sync::Notify::new()),
            ask_settled: Arc::new(tokio::sync::Notify::new()),
            steers,
            calls: None,
            subagents: None,
            upkeep: Arc::default(),
            hook_chain: Arc::default(),
        }
    }

    pub(crate) fn mark_hook_chain(&self) {
        self.hook_chain
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Whether the turn ending was started by a hook's prompt; the next one starts unmarked.
    pub(crate) fn take_hook_chain(&self) -> bool {
        self.hook_chain
            .swap(false, std::sync::atomic::Ordering::SeqCst)
    }

    #[must_use]
    pub(crate) fn queueing_calls(mut self, calls: Option<CallQueue>) -> Self {
        self.calls = calls;
        self
    }

    pub(crate) fn routing_subagents(
        mut self,
        subagents: Option<crate::air_subagents::SubagentRoutes>,
    ) -> Self {
        self.subagents = subagents;
        self
    }

    /// ACP's `session/cancel` for a sub-agent's child session, on the session's connection.
    pub(crate) fn cancel_child(&self, agent_id: &str) -> Result<(), agent_client_protocol::Error> {
        self.cancel.cancel_other(agent_id)
    }

    /// The sub-agents' child sessions the session's channel takes the updates of.
    #[must_use]
    pub(crate) fn subagent_routes(&self) -> Option<&crate::air_subagents::SubagentRoutes> {
        self.subagents.as_ref()
    }

    /// [`CallQueue::queue`] on the session's queue.
    pub(crate) fn queue_call(
        &self,
        call: v2::ToolCallUpdate,
    ) -> Option<tokio::sync::oneshot::Receiver<()>> {
        self.calls.as_ref()?.queue(call)
    }

    /// Hands an accepted steer to the task driving the turns, unless it is gone.
    pub(crate) fn steer(&self, steer: HandedPrompt) -> bool {
        self.steers.send(steer).is_ok()
    }

    /// Takes a steer's answer while the agent decides whether the message joins its turn, unless
    /// it was withdrawn first. A withdrawal meanwhile holds for a steer the agent hands back.
    pub(crate) fn hand_steer(&self, reply: &QueuedReply) -> Option<PromptAnswer> {
        let _phase = self.phase();
        let mut slot = locked(&reply.0);
        match std::mem::replace(&mut *slot, Reply::Taken) {
            Reply::Held(answer) => {
                *slot = Reply::Handing { withdrawn: false };
                Some(answer)
            }
            other => {
                *slot = other;
                None
            }
        }
    }

    /// Records a steer the agent took, or that failed, which opens no turn of its own. Answers
    /// whether a turn is still outstanding.
    pub(crate) fn steer_settled(&self) -> bool {
        let left = {
            let _phase = self.phase();
            self.lower()
        };
        self.lowered.notify_waiters();
        left > 0
    }

    /// Holds the answer of a steer the agent handed back, whether its turn is still to run: one
    /// withdrawn meanwhile is answered `-32800` instead.
    pub(crate) fn steer_handed_back(&self, reply: &QueuedReply, answer: PromptAnswer) -> bool {
        {
            let _phase = self.phase();
            let mut slot = locked(&reply.0);
            if !matches!(*slot, Reply::Handing { withdrawn: true }) {
                *slot = Reply::Held(answer);
                return true;
            }
            *slot = Reply::Taken;
            self.lower();
        }
        self.lowered.notify_waiters();
        false
    }

    /// Stores a permit, so a settlement landing between two polls still wakes
    /// [`Self::next_ask_settled`].
    pub(crate) fn ask_settled(&self) {
        self.ask_settled.notify_one();
    }

    pub(crate) async fn next_ask_settled(&self) {
        self.ask_settled.notified().await;
    }

    /// Withdraws every prompt not yet inserted, then cancels the running turn.
    pub(crate) fn cancel_all(&self) -> Result<(), agent_client_protocol::Error> {
        {
            let _phase = self.phase();
            while self.withdraw_next() {}
        }
        self.lowered.notify_waiters();
        self.cancel()
    }

    /// Resolves once no turn is outstanding, cancelling any the agent starts meanwhile.
    pub(crate) async fn stopped(&self) -> Result<(), agent_client_protocol::Error> {
        loop {
            let lowered = self.lowered.notified();
            tokio::pin!(lowered);
            lowered.as_mut().enable();
            if !self.is_running() {
                return Ok(());
            }
            lowered.await;
            self.cancel()?;
        }
    }

    /// Whether a turn is running or queued to run.
    #[must_use]
    pub fn is_running(&self) -> bool {
        self.outstanding.load(std::sync::atomic::Ordering::SeqCst) > 0
    }

    /// How many prompts are accepted and not over, the running one among them.
    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn accepted_turns(&self) -> usize {
        self.outstanding.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Records a turn this session has accepted. Called where the prompt is
    /// accepted, not where the turn starts — see `Self::outstanding`.
    pub(crate) fn accepted(&self) {
        self.outstanding
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }

    /// Records an accepted prompt, which a cancel can withdraw as soon as it is counted.
    pub(crate) fn accepted_prompt(&self, reply: &QueuedReply) {
        let _phase = self.phase();
        self.track_queued(&reply.0);
        self.accepted();
    }

    /// Takes the next prompt's answer for its insertion, unless it was withdrawn first. Held
    /// with the phase, so a cancel either withdraws the prompt or stops its turn.
    pub(crate) fn insert(&self, reply: &QueuedReply) -> Option<PromptAnswer> {
        let mut phase = self.phase();
        let answer = take_reply(&reply.0)?;
        *phase = TurnPhase::Inserted;
        Some(answer)
    }

    /// Answers the earliest prompt not yet inserted `-32800` and lowers the count, if there is
    /// one. Called with the phase held.
    fn withdraw_next(&self) -> bool {
        let withdrawn = self
            .queued
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .filter_map(std::sync::Weak::upgrade)
            .map(|slot| withdraw(&slot))
            .find(|withdrawn| *withdrawn != Withdrawn::No);
        if withdrawn == Some(Withdrawn::Answered) {
            self.lower();
        }
        withdrawn.is_some()
    }

    /// Records a turn that has finished, however it finished.
    pub(crate) fn finished(&self) {
        {
            let mut phase = self.phase();
            if self.lower() == 0 {
                *phase = TurnPhase::Waiting;
            }
        }
        self.lowered.notify_waiters();
    }

    /// Lowers the count by one, answering what is left. Called with the phase
    /// held, so a cancel never reads a count and a phase from different moments.
    fn lower(&self) -> usize {
        // Saturating: an unmatched `finished` must not wrap to `usize::MAX`, a session busy
        // forever. `fetch_update` is deprecated and its `try_update` rename postdates the MSRV.
        let mut count = self.outstanding.load(std::sync::atomic::Ordering::SeqCst);
        while let Err(current) = self.outstanding.compare_exchange_weak(
            count,
            count.saturating_sub(1),
            std::sync::atomic::Ordering::SeqCst,
            std::sync::atomic::Ordering::SeqCst,
        ) {
            count = current;
        }
        count.saturating_sub(1)
    }

    /// Records every outstanding turn as over at once, answering whether there
    /// were any.
    ///
    /// For the one end that is not a turn finishing: the adapter went away, so
    /// the turn in flight and every prompt queued behind it are over together
    /// and nothing will ever report them one by one. [`Self::finished`] called
    /// once would leave a queue behind, reporting the session busy forever on
    /// the strength of turns that can no longer run.
    ///
    /// Answers whether the agent held a turn, which the caller then ends; a
    /// turn not yet handed over is ended by the task that took its prompt.
    pub(crate) fn abandoned(&self) -> bool {
        let handed = {
            let mut phase = self.phase();
            let handed = *phase == TurnPhase::Handed;
            *phase = TurnPhase::Waiting;
            self.outstanding
                .store(0, std::sync::atomic::Ordering::SeqCst);
            self.cancel_forwarded
                .store(false, std::sync::atomic::Ordering::SeqCst);
            self.gone.send_replace(true);
            self.ended_by_teardown
                .store(handed, std::sync::atomic::Ordering::SeqCst);
            handed
        };
        self.lowered.notify_waiters();
        handed
    }

    /// Takes the end of the running turn for its own ending, answering false when an adapter's
    /// exit already took it. Under the phase lock [`Self::abandoned`] reads, so only one ends it.
    #[must_use]
    pub(crate) fn claim_end(&self) -> bool {
        let mut phase = self.phase();
        if self.ended_by_teardown() {
            return false;
        }
        *phase = TurnPhase::Ending;
        true
    }

    /// Whether [`Self::abandoned`] found a turn the agent held, which its
    /// caller ends rather than the task driving the turn.
    #[must_use]
    pub(crate) fn ended_by_teardown(&self) -> bool {
        self.ended_by_teardown
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Answers every prompt still waiting on its hand-over `-32800`, counting
    /// them. For an adapter's exit, after [`Self::abandoned`] zeroed the count.
    pub(crate) fn withdraw_queued(&self) -> usize {
        let slots = std::mem::take(
            &mut *self
                .queued
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        slots
            .iter()
            .filter_map(std::sync::Weak::upgrade)
            .filter(|slot| take_reply(slot).is_some())
            .count()
    }

    fn track_queued(&self, slot: &Arc<ReplySlot>) {
        let mut queued = self
            .queued
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        queued.retain(|held| held.strong_count() > 0);
        queued.push(Arc::downgrade(slot));
    }

    /// Resolves once [`Self::abandoned`] has run: the agent behind this turn is gone.
    pub(crate) async fn gone(&self) {
        let mut gone = self.gone.subscribe();
        // The sender lives as long as `self`, so the wait cannot fail.
        let _ = gone.wait_for(|gone| *gone).await;
    }

    /// Sends `session/cancel` to the agent for a turn it holds — see
    /// [`CancelHandle::cancel`]. A turn inserted and not yet sent is stopped at
    /// its send; with no turn inserted, the next prompt is withdrawn.
    // docs/protocol/cancellation.md § Which turn a cancel stops
    pub(crate) fn cancel(&self) -> Result<(), agent_client_protocol::Error> {
        let mut phase = self.phase();
        match *phase {
            TurnPhase::Handed => {
                self.cancel.cancel()?;
                self.cancel_forwarded
                    .store(true, std::sync::atomic::Ordering::SeqCst);
            }
            TurnPhase::Inserted => *phase = TurnPhase::CancelPending,
            // A cancel that lost the race to its turn's end stops nothing.
            TurnPhase::CancelPending | TurnPhase::Ending => {}
            TurnPhase::Waiting => {
                if self.withdraw_next() {
                    self.lowered.notify_waiters();
                }
            }
        }
        Ok(())
    }

    /// Hands the next turn to the agent through `send`, unless a cancel already
    /// stopped it or the agent is gone. `send` runs with the phase held, so a
    /// cancel is either held for this hand-over or sent after the prompt.
    pub(crate) fn hand_over_then(
        &self,
        send: impl FnOnce() -> Result<(), agent_client_protocol::Error>,
    ) -> Result<Handoff, agent_client_protocol::Error> {
        let mut phase = self.phase();
        if *self.gone.borrow() {
            return Ok(Handoff::Gone);
        }
        if *phase == TurnPhase::CancelPending {
            *phase = TurnPhase::Ending;
            return Ok(Handoff::Cancelled);
        }
        *phase = TurnPhase::Handed;
        send()?;
        Ok(Handoff::Sent)
    }

    /// Whether the agent holds the turn, as opposed to it waiting on its hand-over.
    #[must_use]
    pub fn is_handed(&self) -> bool {
        *self.phase() == TurnPhase::Handed
    }

    /// Records a turn the agent started, which it holds from its first update.
    pub(crate) fn agent_started(&self) {
        *self.phase() = TurnPhase::Handed;
    }

    /// Records a cancel the previous daemon sent for the turn the agent holds.
    pub(crate) fn inherit_cancel(&self) {
        self.cancel_forwarded
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Counts a turn no prompt of this daemon's started.
    pub(crate) fn agent_started_alone(&self) {
        self.accepted();
        self.agent_started();
    }

    /// Marks the running turn as upkeep for `compaction_id`, or as work (`None`) once the
    /// agent says anything. Upkeep ends unread and unpushed.
    // docs/protocol/prompt-turn.md § A compaction between turns
    pub(crate) fn set_upkeep(&self, compaction_id: Option<String>) {
        *self.upkeep() = compaction_id;
    }

    /// The compaction the running turn holds alone, when it is upkeep.
    #[must_use]
    pub(crate) fn upkeep_compaction(&self) -> Option<String> {
        self.upkeep().clone()
    }

    /// Whether the running turn holds only a compaction the agent started on its own.
    #[must_use]
    pub fn is_upkeep(&self) -> bool {
        self.upkeep().is_some()
    }

    fn upkeep(&self) -> std::sync::MutexGuard<'_, Option<String>> {
        self.upkeep
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Whether a cancel was sent to the agent for the running turn.
    #[must_use]
    pub(crate) fn cancel_sent(&self) -> bool {
        self.cancel_forwarded
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    #[cfg(test)]
    pub(crate) fn cancel_handle(&self) -> CancelHandle {
        self.cancel.clone()
    }

    /// Records that the agent's answer is in and the task driving the turn ends it: an adapter
    /// exiting now ends nothing.
    pub(crate) fn answered(&self) {
        *self.phase() = TurnPhase::Ending;
    }

    /// Records the turn the agent holds as ending, answering whether a cancel was sent to the
    /// agent for it. A cancel from now on stops nothing, and the turn's end forgets the one sent.
    #[must_use]
    pub(crate) fn ending_cancelled(&self) -> bool {
        let mut phase = self.phase();
        if *phase == TurnPhase::Handed {
            *phase = TurnPhase::Ending;
        }
        self.cancel_forwarded
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Records a turn that ended, however it ended, so a cancel before the
    /// next hand-over waits for it.
    pub(crate) fn turn_ended(&self) {
        {
            let mut phase = self.phase();
            *phase = TurnPhase::Waiting;
            self.cancel_forwarded
                .store(false, std::sync::atomic::Ordering::SeqCst);
            *self.upkeep() = None;
            self.lower();
        }
        self.lowered.notify_waiters();
    }

    fn phase(&self) -> std::sync::MutexGuard<'_, TurnPhase> {
        self.phase
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// See [`CancelHandle::stop_async_task`].
    pub(crate) async fn stop_async_task(
        &self,
        async_task_id: String,
    ) -> Result<bool, agent_client_protocol::Error> {
        self.cancel.stop_async_task(async_task_id).await
    }

    pub(crate) async fn cancel_terminal(
        &self,
        terminal_id: String,
    ) -> Result<(), agent_client_protocol::Error> {
        self.cancel.cancel_terminal(terminal_id).await
    }
}

/// What became of a turn at its hand-over.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Handoff {
    Sent,
    Cancelled,
    Gone,
}

/// Where the session's current turn stands.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum TurnPhase {
    /// No turn; accepted prompts may wait for theirs.
    #[default]
    Waiting,
    /// The prompt is recorded and answered, and not yet sent.
    Inserted,
    /// The agent holds the turn.
    Handed,
    /// Inserted, and cancelled before the send.
    CancelPending,
    /// The turn is over and its end not yet counted.
    Ending,
}

/// Where a prompt's answer goes: its message id once inserted, or why a steer was not.
pub(crate) type PromptAnswer = oneshot::Sender<Result<v2::MessageId, RpcError>>;

type ReplySlot = std::sync::Mutex<Reply>;

#[derive(Debug)]
enum Reply {
    Held(PromptAnswer),
    /// The agent is deciding whether the steer joins its turn.
    Handing {
        withdrawn: bool,
    },
    Taken,
}

/// A queued prompt's answer, taken once: by its hand-over, or by a
/// [`Withdrawal`]. Dropping it unanswered answers the client `-32800`.
#[derive(Debug)]
pub(crate) struct QueuedReply(Arc<ReplySlot>);

impl QueuedReply {
    #[must_use]
    pub(crate) fn new() -> (Self, oneshot::Receiver<Result<v2::MessageId, RpcError>>) {
        let (reply, answered) = oneshot::channel();
        let slot = std::sync::Mutex::new(Reply::Held(reply));
        (Self(Arc::new(slot)), answered)
    }

    /// How a client withdraws this prompt. Holds no answer itself, so a
    /// dropped prompt is still answered `-32800`.
    #[must_use]
    pub(crate) fn withdrawal(&self, turn: TurnControl) -> Withdrawal {
        Withdrawal {
            reply: Arc::downgrade(&self.0),
            turn,
        }
    }
}

fn locked(slot: &ReplySlot) -> std::sync::MutexGuard<'_, Reply> {
    slot.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn take_reply(slot: &ReplySlot) -> Option<PromptAnswer> {
    let mut slot = locked(slot);
    match std::mem::replace(&mut *slot, Reply::Taken) {
        Reply::Held(answer) => Some(answer),
        other => {
            *slot = other;
            None
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Withdrawn {
    Answered,
    /// Answered if the agent hands the steer back.
    Asked,
    No,
}

fn withdraw(slot: &ReplySlot) -> Withdrawn {
    if take_reply(slot).is_some() {
        return Withdrawn::Answered;
    }
    match &mut *locked(slot) {
        Reply::Handing { withdrawn } if !*withdrawn => {
            *withdrawn = true;
            Withdrawn::Asked
        }
        _ => Withdrawn::No,
    }
}

/// Withdraws a queued prompt before its hand-over.
#[derive(Clone, Debug)]
pub struct Withdrawal {
    reply: std::sync::Weak<ReplySlot>,
    turn: TurnControl,
}

impl Withdrawal {
    /// Answers the prompt `-32800` and lowers the turn count, unless it was
    /// handed over already.
    pub(crate) fn withdraw(&self) -> bool {
        let withdrawn = self
            .reply
            .upgrade()
            .is_some_and(|slot| withdraw(&slot) == Withdrawn::Answered);
        if withdrawn {
            self.turn.finished();
        }
        withdrawn
    }
}

/// A prompt on its way to the task that hands it to the agent.
#[derive(Debug)]
pub struct HandedPrompt {
    pub(crate) prompt: Vec<ContentBlock>,
    pub(crate) key: Option<IdempotencyKey>,
    pub(crate) sender: Option<uniji_server::sender::Sender>,
    /// `crate::message_hops`
    pub(crate) hops: u32,
    /// The `_meta` keys an extension marks the recorded message with, beside `sh.uniji/message`.
    pub(crate) extension_meta: serde_json::Map<String, serde_json::Value>,
    pub(crate) reply: QueuedReply,
    /// How to ask the agent whether its running turn takes the message.
    pub(crate) steer: Option<SteerHandle>,
}

pub(crate) type PromptTx = mpsc::UnboundedSender<HandedPrompt>;

impl std::fmt::Debug for SessionEntry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionEntry")
            .field("label", &self.label)
            .field("adapter", &self.adapter)
            .field("generation", &self.generation)
            .field("acp_session_id", &self.acp_session_id)
            .finish_non_exhaustive()
    }
}

impl SessionEntry {
    pub(crate) fn is_a_side_chat(&self) -> bool {
        self.origin
            .as_ref()
            .is_some_and(|origin| origin.kind == uniji_protocol::session::OriginKind::SideChat)
    }

    /// Whether one of the session's sub-agents runs in the child session `child`.
    pub(crate) fn routes_child(&self, child: &str) -> bool {
        self.turn
            .as_ref()
            .and_then(TurnControl::subagent_routes)
            .is_some_and(|routes| routes.top_of(child).is_some())
    }

    /// Whether the session archives when its turn ends.
    #[must_use]
    pub fn is_archive_armed(&self) -> bool {
        self.pending_archive == Some(PendingArchive::Armed)
    }

    /// Each field cleared here is `None` exactly when `prompt_tx` is; the
    /// declared options stay for a later bind.
    pub(crate) fn release_binding(&mut self) -> bool {
        self.turn = None;
        self.pending_archive = None;
        self.config_handle = None;
        self.steer_handle = None;
        self.prompt_capabilities = None;
        self.prompt_tx.take().is_some()
    }

    /// The channel driving this session's turns, if it is bound to a live ACP
    /// session. A closed channel counts as unbound — the session task behind
    /// it is gone, so a prompt would be dropped rather than answered.
    pub(crate) fn live_prompt_tx(&self) -> Option<PromptTx> {
        self.prompt_tx.clone().filter(|tx| !tx.is_closed())
    }
}

/// Set when a client has asked the daemon to stop, so `serve` can leave its
/// accept loop. A flag plus a notify rather than either alone: the flag makes
/// the request observable in a test without racing the loop.
#[derive(Debug, Default)]
pub struct Shutdown {
    triggered: std::sync::atomic::AtomicBool,
    draining: std::sync::atomic::AtomicBool,
    admitting: std::sync::atomic::AtomicUsize,
    notify: tokio::sync::Notify,
    triggered_at: std::sync::OnceLock<tokio::time::Instant>,
}

/// A prompt on its way in, counted while it is admitted and again from its
/// dequeue until it reaches the agent's host or is refused.
#[derive(Debug)]
pub struct Admitting<'a>(&'a std::sync::atomic::AtomicUsize);

impl Drop for Admitting<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

impl Shutdown {
    /// Marks the daemon as leaving: from here a new turn is refused, so the
    /// admissions being waited on can only shrink.
    pub(crate) fn begin_drain(&self) {
        self.draining
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Counted before `Shutdown::is_draining` is read, so a prompt is either
    /// refused or visible to `Shutdown::admissions` once draining has begun.
    #[must_use]
    pub fn admitting(&self) -> Admitting<'_> {
        self.admitting
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Admitting(&self.admitting)
    }

    #[must_use]
    pub(crate) fn admissions(&self) -> usize {
        self.admitting.load(std::sync::atomic::Ordering::SeqCst)
    }

    #[must_use]
    pub(crate) fn is_draining(&self) -> bool {
        self.draining.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Asks the daemon to stop, waking whatever already waits on [`Self::wait`].
    pub fn trigger(&self) {
        self.triggered_at.get_or_init(tokio::time::Instant::now);
        self.triggered
            .store(true, std::sync::atomic::Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    /// Whether [`Self::trigger`] has been called.
    #[must_use]
    pub fn is_triggered(&self) -> bool {
        self.triggered.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Registers interest in the shutdown signal, *before* anything reads the
    /// flag. Splitting registration from waiting is the fix, not a
    /// convenience: `notify_waiters` retains no permit for a waiter that
    /// arrives later, so a `wait` that read the flag first would lose a
    /// `trigger` landing in between — the accept loop then blocking forever
    /// with the flag already true. Registered first, that window is empty: a
    /// trigger either precedes the registration, and [`ShutdownWaiter::wait`]
    /// reads it off the flag, or follows it and wakes a waiter already there.
    ///
    /// The guarantee relied on is `Notified::enable`: it registers the waiter
    /// where it is called rather than at the first poll, so the ordering holds
    /// even though nothing has polled the future yet. Registration is what has
    /// to happen here — not merely the eventual await — because
    /// `notify_waiters` reaches only what is already registered.
    fn waiter(&self) -> ShutdownWaiter<'_> {
        let mut notified = Box::pin(self.notify.notified());
        notified.as_mut().enable();
        ShutdownWaiter {
            triggered: &self.triggered,
            notified,
        }
    }

    /// Resolves once [`Shutdown::trigger`] has been called — whether that
    /// happened before this future existed or while it was pending.
    pub async fn wait(&self) {
        self.waiter().wait().await;
    }

    /// Resolves `after` past the moment [`Shutdown::trigger`] was first called.
    pub(crate) async fn wait_past(&self, after: Duration) {
        self.wait().await;
        if let Some(&at) = self.triggered_at.get() {
            tokio::time::sleep_until(at + after).await;
        }
    }
}

/// A registered interest in the shutdown signal. Holding one means a
/// [`Shutdown::trigger`] from any thread reaches it, whether it is being polled
/// yet or not.
struct ShutdownWaiter<'a> {
    triggered: &'a std::sync::atomic::AtomicBool,
    notified: std::pin::Pin<Box<tokio::sync::futures::Notified<'a>>>,
}

impl ShutdownWaiter<'_> {
    async fn wait(self) {
        if self.triggered.load(std::sync::atomic::Ordering::SeqCst) {
            return;
        }
        self.notified.await;
    }
}

/// How many session lists were answered, and the rows they held: each answer is built whole.
#[derive(Debug, Default)]
pub struct ListsAnswered {
    lists: AtomicU64,
    rows: AtomicU64,
}

impl ListsAnswered {
    pub(crate) fn note(&self, rows: usize) {
        self.lists.fetch_add(1, Ordering::Relaxed);
        self.rows
            .fetch_add(u64::try_from(rows).unwrap_or(u64::MAX), Ordering::Relaxed);
    }

    /// The lists and rows since the last take.
    pub(crate) fn take(&self) -> (u64, u64) {
        (
            self.lists.swap(0, Ordering::Relaxed),
            self.rows.swap(0, Ordering::Relaxed),
        )
    }
}

/// Everything the daemon shares between its connections and session tasks.
pub struct SharedState {
    /// **Global lock order: this, before any one session's own
    /// `SessionEntry::transcript`, never the reverse.** `open_session` takes
    /// both, in that order, inside one critical section — a caller that locks
    /// a transcript first and then reaches for this one, while both are held,
    /// deadlocks against it. [`crate::session_file::record_entry`] locks this
    /// *after* dropping its transcript guard for exactly that reason, and
    /// documents the caller-side half of the same rule: nothing may hold this
    /// lock when it is called.
    pub sessions: Mutex<HashMap<SessionId, SessionEntry>>,
    /// Sessions deleted since start, so a write still in flight for one cannot
    /// recreate its file.
    pub deleted: std::sync::Mutex<std::collections::HashSet<SessionId>>,
    /// The sessions a hook's side chat runs on: they publish nothing, persist nothing and raise
    /// no hooks, and are not in the session list. Never cleared, since a deleted side chat's
    /// cancelled turn still ends after its delete.
    pub side_chats: std::sync::Mutex<std::collections::HashSet<SessionId>>,
    /// Carries a [`SequencedEvent`] rather than a bare [`Event`]: a sequence
    /// number is minted where the record is written, and a connection reading
    /// off this channel has no way to recover it after the fact.
    pub events_tx: broadcast::Sender<SequencedEvent>,
    /// Every event in send order, numbered, for the connections that replay.
    pub numbered: NumberedStream,
    /// The session lists answered since the last minute's memory line.
    pub lists_answered: ListsAnswered,
    /// Per session, the last event number the options of its latest set-up result reflect.
    pub answered_config: std::sync::Mutex<HashMap<SessionId, u64>>,
    /// Folds each session's turn events into the state a client is sent.
    pub state_follower: std::sync::Mutex<uniji_server::state::StateFollower>,
    /// What happens to the sessions — see [`Lifecycle`].
    pub lifecycle_tx: broadcast::Sender<Lifecycle>,
    /// How long a single write to a `trusted` connection may take before the
    /// connection is dropped. A field rather than a bare constant so a test can
    /// exercise the drop without a five-second sleep; production builds it from
    /// [`TRUSTED_WRITE_TIMEOUT`].
    pub trusted_write_timeout: Duration,
    /// Permissions and elicitations waiting for a client to answer them. The daemon holds
    /// each agent's responder open against an entry here and selects nothing itself — see
    /// [`crate::asks`].
    pub asks: Asks,
    /// The sub-agents served as sessions of their own, beside [`Self::sessions`].
    pub subagents: crate::subagent_sessions::Subagents,
    /// Hands each connection an identity the command registry can key on.
    /// Numbered from 1 so a zero is never a live connection.
    pub next_connection_id: AtomicU64,
    /// Where each session's transcript file is written.
    pub sessions_dir: PathBuf,
    /// Whether those files are written, and whether one that is not fails the session.
    pub persistence: Persistence,
    /// The devices to notify, and what is sent them.
    pub push: crate::push::Push,
    /// What the extensions linked into this daemon serve.
    pub extensions: crate::extension::Extensions,
    /// The servers this daemon relays beside its own sessions.
    pub relays: crate::hub::Relayed,
    /// The ordinal the next minted `Session <n>` label takes.
    pub next_label: AtomicU64,
    /// The adapters this daemon was started with, and their live connections.
    pub adapters: AdapterRegistry,
    /// What each adapter is declared with now, for the handshake to advertise:
    /// what this daemon was started with, as a reload last changed it.
    pub adapter_specs: std::sync::RwLock<Vec<uniji_protocol::initialize::AdvertisedAgent>>,
    /// Where a reload rereads the adapters from — see [`crate::agent_reload`].
    pub agent_source: crate::agent_reload::Source,
    /// The `_meta` each adapter's `session/new` carries — see [`crate::session_meta`].
    pub session_meta: crate::session_meta::SessionMeta,
    /// The sessions whose turn a host this daemon cannot attach to still runs.
    pub drains: crate::drain::Drains,
    /// The directories `_sh.uniji/directory/list` may look in, and the only ones it
    /// may — see [`crate::browse`]. Canonical, resolved once at startup.
    pub roots: crate::browse::Roots,
    /// The name index of each vault a wikilink resolves in — see [`crate::vault`].
    pub vaults: crate::vault::Vaults,
    /// What `config.toml` declares to run at the points of a session's life.
    pub hooks: crate::hooks::Hooks,
    /// What its adapters inherit, by which a session whose agent would skip the hooks on tool
    /// calls is refused. None checks nothing.
    pub shims: Option<Arc<crate::shim::Shims>>,
    /// Whether a worktree the daemon makes is kept out of backups.
    pub worktrees_excluded_from_backups: bool,
    /// How long after an archive a process only sitting in the session's worktree keeps it.
    pub worktree_idle_grace: std::time::Duration,
    /// Every topic's sequence counter — see [`crate::sequence`].
    pub sequences: Sequences,
    /// What each new session declared at creation; `session/options` answers
    /// from it.
    pub config_previews: std::sync::Mutex<crate::preview::ConfigPreviews>,
    /// What `session/options` lists as `availableCommands`, kept across restarts.
    pub command_record: std::sync::Mutex<uniji_server::command_record::CommandRecord>,
    /// The keys that make a repeated session start return the first.
    pub start_keys: crate::start_keys::StartKeys,
    /// The prompts sent with an `idempotencyKey` and not answered yet.
    pub submissions: uniji_server::submissions::Submissions<uniji_server::backend::Withdraw>,
    /// Set when a client asks the daemon to stop.
    pub shutdown: Shutdown,
    /// The accounts read from usage sources on this host — see [`crate::usage`].
    pub usage: crate::usage::Usage,
    /// The Uniji release this daemon ships in, which the handshake reports: the
    /// binary's version, not this crate's.
    pub product_version: semver::Version,
    /// The id it takes after its host, listed with a suffix while a declared server holds it.
    pub own_id: String,
    /// The test-only seams armed against this state — see `crate::stall`.
    /// A field rather than a `static` so that tests, which share one process
    /// and run in parallel, cannot reach each other's.
    #[cfg(test)]
    pub(crate) stalls: crate::stall::Stalls,
    /// What a test arms against this daemon — see [`crate::fixtures`].
    pub fixtures: crate::fixtures::Fixtures,
}

impl std::fmt::Debug for SharedState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SharedState")
            .field("sessions_dir", &self.sessions_dir)
            .finish_non_exhaustive()
    }
}

/// Whether a daemon keeps its sessions' files.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Persistence {
    /// Every file is kept, and a session whose header cannot be written is refused.
    Required,
    /// Nothing is written, whatever the sessions directory holds.
    Off,
    /// Kept while the sessions directory exists, as a test harness may leave it out.
    WhileTheDirectoryExists,
}

impl Persistence {
    /// Whether a session whose header did not land is refused.
    pub(crate) fn required(self, sessions_dir: &std::path::Path) -> bool {
        match self {
            Self::Required => true,
            Self::Off => false,
            Self::WhileTheDirectoryExists => sessions_dir.is_dir(),
        }
    }
}

/// What one daemon's state is built from, beyond what every daemon starts empty.
#[derive(Debug)]
#[allow(clippy::exhaustive_structs)]
pub struct Parts {
    /// Becomes [`SharedState::sessions_dir`].
    pub sessions_dir: PathBuf,
    /// Becomes [`SharedState::persistence`].
    pub persistence: Persistence,
    /// Becomes [`SharedState::adapters`].
    pub adapters: AdapterRegistry,
    /// Becomes [`SharedState::adapter_specs()`].
    pub adapter_specs: Vec<uniji_protocol::initialize::AdvertisedAgent>,
    /// Becomes [`SharedState::push`].
    pub push: crate::push::Push,
    /// Becomes [`SharedState::product_version`].
    pub product_version: semver::Version,
    /// Becomes [`SharedState::own_id`].
    pub own_id: String,
    /// Becomes [`SharedState::extensions`].
    pub extensions: crate::extension::Extensions,
    /// Becomes [`SharedState::command_record`].
    pub command_record: uniji_server::command_record::CommandRecord,
    /// Becomes [`SharedState::sessions`].
    pub sessions: HashMap<SessionId, SessionEntry>,
    /// Becomes [`SharedState::next_label`].
    pub next_label: u64,
    /// Becomes [`SharedState::sequences`].
    pub sequences: Sequences,
    /// Becomes [`SharedState::config_previews`].
    pub config_previews: crate::preview::ConfigPreviews,
    /// Becomes [`SharedState::session_meta`].
    pub session_meta: crate::session_meta::SessionMeta,
    /// Becomes [`SharedState::roots`].
    pub roots: crate::browse::Roots,
    /// Becomes [`SharedState::hooks`].
    pub hooks: crate::hooks::Hooks,
    /// Becomes [`SharedState::shims`].
    pub shims: Option<Arc<crate::shim::Shims>>,
    /// Becomes [`SharedState::worktrees_excluded_from_backups`].
    pub worktrees_excluded_from_backups: bool,
    /// Becomes [`SharedState::worktree_idle_grace`].
    pub worktree_idle_grace: std::time::Duration,
}

impl Parts {
    /// A daemon with nothing restored, whose command record and extensions keep
    /// nothing on disk.
    #[must_use]
    pub fn new(
        sessions_dir: PathBuf,
        adapters: AdapterRegistry,
        adapter_specs: Vec<uniji_protocol::initialize::AdvertisedAgent>,
        push: crate::push::Push,
        product_version: semver::Version,
    ) -> Self {
        Self {
            sessions_dir,
            persistence: Persistence::WhileTheDirectoryExists,
            adapters,
            adapter_specs,
            push,
            product_version,
            own_id: "uniji-daemon".to_string(),
            extensions: crate::extension::Extensions::default(),
            command_record: uniji_server::command_record::CommandRecord::default(),
            sessions: HashMap::new(),
            next_label: 1,
            sequences: Sequences::default(),
            config_previews: crate::preview::ConfigPreviews::default(),
            session_meta: crate::session_meta::SessionMeta::default(),
            roots: crate::browse::Roots::default(),
            hooks: crate::hooks::Hooks::default(),
            shims: None,
            worktrees_excluded_from_backups: false,
            worktree_idle_grace: idle_grace(&uniji_config::Worktrees::default()),
        }
    }
}

/// `[worktrees] idle-process-grace-minutes` as a duration.
#[must_use]
pub fn idle_grace(worktrees: &uniji_config::Worktrees) -> std::time::Duration {
    std::time::Duration::from_secs(worktrees.idle_process_grace_minutes.saturating_mul(60))
}

impl SharedState {
    /// The id the daemon lists itself under in `sh.uniji/backends`, which its agents'
    /// `backend` names: [`Self::own_id`], suffixed while a declared server holds it.
    pub(crate) fn listed_id(&self) -> String {
        let mut id = self.own_id.clone();
        while self.relays.declares(&id) {
            id.push_str("-daemon");
        }
        id
    }

    /// What each adapter is declared with, in declaration order.
    #[must_use]
    pub fn adapter_specs(&self) -> Vec<uniji_protocol::initialize::AdvertisedAgent> {
        self.read_specs().clone()
    }

    /// The command an adapter is configured to start with.
    pub(crate) fn adapter_command(&self, adapter: &str) -> Option<String> {
        self.read_specs()
            .iter()
            .find(|spec| spec.name == adapter)
            .map(|spec| spec.command.clone())
    }

    /// Advertises `declared` from now on, in its order.
    pub(crate) fn redeclare(&self, declared: Vec<uniji_protocol::initialize::AdvertisedAgent>) {
        *self
            .adapter_specs
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = declared;
    }

    fn read_specs(
        &self,
    ) -> std::sync::RwLockReadGuard<'_, Vec<uniji_protocol::initialize::AdvertisedAgent>> {
        self.adapter_specs
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The one constructor every daemon, ephemeral core and test harness uses.
    #[must_use]
    pub fn new(parts: Parts) -> Arc<Self> {
        let Parts {
            sessions_dir,
            persistence,
            adapters,
            adapter_specs,
            push,
            product_version,
            own_id,
            extensions,
            command_record,
            sessions,
            next_label,
            sequences,
            config_previews,
            session_meta,
            roots,
            hooks,
            shims,
            worktrees_excluded_from_backups,
            worktree_idle_grace,
        } = parts;
        let (events_tx, _) = broadcast::channel(256);
        let (lifecycle_tx, _) = broadcast::channel(256);
        Arc::new(Self {
            sessions: Mutex::new(sessions),
            deleted: std::sync::Mutex::default(),
            side_chats: std::sync::Mutex::default(),
            events_tx,
            numbered: NumberedStream::default(),
            lists_answered: ListsAnswered::default(),
            answered_config: std::sync::Mutex::default(),
            state_follower: std::sync::Mutex::default(),
            lifecycle_tx,
            trusted_write_timeout: TRUSTED_WRITE_TIMEOUT,
            asks: Asks::default(),
            subagents: crate::subagent_sessions::Subagents::default(),
            next_connection_id: AtomicU64::new(1),
            sessions_dir,
            persistence,
            push,
            hooks: hooks.with_contributors(extensions.contributors()),
            extensions,
            relays: crate::hub::Relayed::default(),
            next_label: AtomicU64::new(next_label),
            adapters,
            adapter_specs: std::sync::RwLock::new(adapter_specs),
            agent_source: crate::agent_reload::Source::default(),
            session_meta,
            drains: crate::drain::Drains::default(),
            roots,
            vaults: crate::vault::Vaults::default(),
            shims,
            worktrees_excluded_from_backups,
            worktree_idle_grace,
            sequences,
            config_previews: std::sync::Mutex::new(config_previews),
            command_record: std::sync::Mutex::new(command_record),
            start_keys: crate::start_keys::StartKeys::default(),
            submissions: uniji_server::submissions::Submissions::forgetful(),
            shutdown: Shutdown::default(),
            usage: crate::usage::Usage::default(),
            product_version,
            own_id,
            #[cfg(test)]
            stalls: crate::stall::Stalls::default(),
            fixtures: crate::fixtures::Fixtures::default(),
        })
    }

    pub(crate) fn mark_deleted(&self, session_id: &str) {
        self.deleted
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(session_id.to_string());
    }

    /// Whether a record for `session_id` may be written.
    #[must_use]
    pub(crate) fn records(&self, session_id: &str) -> bool {
        self.persistence != Persistence::Off
            && !self.is_deleted(session_id)
            && !self.is_side_chat(session_id)
    }

    pub(crate) fn mark_side_chat(&self, session_id: &str) {
        self.side_chats
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(session_id.to_string());
    }

    /// Whether `session_id` is the session of a hook's side chat.
    #[must_use]
    pub(crate) fn is_side_chat(&self, session_id: &str) -> bool {
        self.side_chats
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains(session_id)
    }

    fn concerns_side_chat(&self, event: &Event) -> bool {
        match event {
            Event::SessionChanged(changed) => self.is_side_chat(&changed.session.id),
            Event::SessionDeleted(deleted) => self.is_side_chat(&deleted.session_id),
            other => other
                .topic()
                .is_some_and(|topic| topic.session_id().is_some_and(|id| self.is_side_chat(id))),
        }
    }

    #[must_use]
    pub(crate) fn is_deleted(&self, session_id: &str) -> bool {
        self.deleted
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains(session_id)
    }

    /// The options a set-up's result carries. Read under the session-list lock, under which
    /// every option change is published, so the number noted is exactly the last one they reflect.
    pub(crate) fn answered_options(
        &self,
        session_id: &str,
        entry: &SessionEntry,
    ) -> Vec<uniji_protocol::session_options::SessionConfigOption> {
        self.answered_config
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(session_id.to_owned(), self.numbered.last());
        entry.config.presented()
    }

    /// Takes the number [`SharedState::answered_options`] noted for `session_id`.
    pub(crate) fn take_answered_config(&self, session_id: &str) -> Option<u64> {
        self.answered_config
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(session_id)
    }

    /// Broadcasts an event that is not backed by a persisted record.
    ///
    /// Session-list events are numbered here, off its own counter; a session
    /// event describing a moment rather than a record — a permission, a turn
    /// ending, an adapter failing — goes out with no sequence number at all,
    /// because there is nothing on disk a replay could reproduce it from.
    ///
    /// Fire-and-forget for [`Self::emit_lifecycle`]'s reason: a broadcast send never
    /// awaits and never fails on a missing receiver.
    pub fn publish(&self, event: Event) {
        if self.concerns_side_chat(&event) {
            return;
        }
        // Held across the numbering and both sends: a session's state follows the
        // event it was read from, and `sessions` numbers go out in the order taken.
        let mut follower = self
            .state_follower
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let state = follower.follow(&event);
        let via = self.subagent_root(&event);
        let sequenced = match event.topic() {
            Some(Topic::Sessions) => SequencedEvent::at(event, self.sequences.next_session_list()),
            Some(Topic::Auth) => SequencedEvent::at(event, self.sequences.next_auth()),
            _ => SequencedEvent::unsequenced(event).via(via),
        };
        self.numbered.publish(&sequenced);
        let _ = self.events_tx.send(sequenced);
        if let Some(state) = state {
            let via = self.subagent_root(&state);
            let sequenced = SequencedEvent::unsequenced(state).via(via);
            self.numbered.publish(&sequenced);
            let _ = self.events_tx.send(sequenced);
        }
    }

    fn subagent_root(&self, event: &Event) -> Option<SessionId> {
        let topic = event.topic()?;
        crate::subagent_sessions::root_of(self, topic.session_id()?)
    }

    /// The session list's current sequence number, read under the lock
    /// [`Self::publish`] numbers and sends under, so no number read here is
    /// still waiting to be sent.
    pub(crate) fn session_list_seq(&self) -> Seq {
        let _numbering = self
            .state_follower
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.sequences.session_list()
    }

    /// [`Self::session_list_seq`] for the `auth` topic.
    pub(crate) fn auth_seq(&self) -> Seq {
        let _numbering = self
            .state_follower
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.sequences.auth()
    }

    /// Broadcasts an event at the sequence number its record was written under.
    ///
    /// Called only from the persist paths, which are the only places that know
    /// the number: it is handed out inside the write, so nothing downstream can
    /// recover it.
    pub(crate) fn publish_at(&self, event: Event, seq: Seq) {
        let via = self.subagent_root(&event);
        let sequenced = SequencedEvent::at(event, seq).via(via);
        self.numbered.publish(&sequenced);
        let _ = self.events_tx.send(sequenced);
    }

    /// Publishes one lifecycle event. **Fire-and-forget by construction**: a
    /// broadcast send never awaits and never fails on a missing or lagging
    /// receiver, so no caller on a turn's path can be held up by a reader that
    /// is slow, wedged, or gone.
    ///
    /// That is why every emission site can call this inline rather than
    /// spawning: there is nothing here to block on.
    pub fn emit_lifecycle(&self, event: Lifecycle) {
        let id = match &event {
            Lifecycle::SessionStarted(started) => started.envelope.session_id.as_deref(),
            Lifecycle::SessionClosed { session_id, .. } => Some(session_id.as_str()),
            Lifecycle::TurnEnded(turn) => Some(turn.envelope.session_id.as_str()),
            Lifecycle::SessionArchived(archived) => Some(archived.envelope.session_id.as_str()),
        };
        if id.is_some_and(|id| self.is_side_chat(id)) {
            return;
        }
        let _ = self.lifecycle_tx.send(event);
    }

    pub(crate) fn has_pending_asks(&self, session_id: &str) -> bool {
        self.has_asks(session_id, None)
    }

    pub(crate) fn blocks_turn(&self, session_id: &str) -> bool {
        self.has_asks(session_id, Some(AskScope::Turn))
    }

    pub(crate) fn has_background_ask(&self, session_id: &str) -> bool {
        self.has_asks(session_id, Some(AskScope::Background))
    }

    /// An ask raised just before the agent's own turn opens is read as that turn's: the
    /// request can be handled before the output that opened the turn.
    pub(crate) fn adopt_asks_into_turn(&self, session_id: &str) {
        self.asks.adopt_into_turn(session_id);
    }

    fn has_asks(&self, session_id: &str, only: Option<AskScope>) -> bool {
        self.asks.has_pending_for(session_id, only)
    }

    /// Drops the asks a turn raised and announces each one as cancelled; background
    /// work's stay pending (docs/protocol/cancellation.md).
    ///
    /// Called from two places, and needs to be: a `cancel` sweeps immediately so
    /// the cards clear while the client is still looking at them, and the turn's
    /// own end sweeps again because a request can be registered *after* that
    /// first sweep — the agent's in-flight `session/request_permission` or
    /// `elicitation/create` is a separate JSON-RPC request, and cancelling the
    /// prompt does not cancel it. A turn that has ended can have no legitimately
    /// pending ask behind it, since nothing is left to act on the answer.
    ///
    /// Idempotent by construction: `withdraw_session` announces only what was
    /// still pending, so the second sweep announces nothing the first already
    /// did, and neither races a lease's own `Drop`.
    pub(crate) fn resolve_turn_asks(&self, session_id: &str) {
        self.withdraw_asks(session_id, Some(AskScope::Turn));
    }

    /// Every ask, background work's included: for a session losing its agent.
    pub(crate) fn resolve_pending_asks(&self, session_id: &str) {
        self.withdraw_asks(session_id, None);
    }

    fn withdraw_asks(&self, session_id: &str, only: Option<AskScope>) {
        self.asks
            .withdraw_session(session_id, only, |event| self.publish(event));
    }

    /// Mints the next connection identity.
    pub(crate) fn next_connection_id(&self) -> ConnectionId {
        self.next_connection_id
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
    }
}

/// A connection's tenure, which the extensions hear the end of.
///
/// Held by the connection loop for its whole life and ended on `Drop`, so an
/// extension hears of *every* way a connection can end: a clean close, a dropped
/// socket, a task unwinding.
pub(crate) struct ConnectionLease {
    state: Arc<SharedState>,
    id: ConnectionId,
}

impl ConnectionLease {
    #[must_use]
    pub(crate) fn new(state: Arc<SharedState>) -> Self {
        let id = state.next_connection_id();
        Self { state, id }
    }

    #[must_use]
    pub(crate) fn id(&self) -> ConnectionId {
        self.id
    }
}

impl Drop for ConnectionLease {
    fn drop(&mut self) {
        crate::extension::disconnected(&self.state, self.id);
    }
}

/// A turn the previous daemon left running on an adapter host.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum InheritedTurn {
    /// Ends on the host's `_sh.uniji/turn_ended`.
    Prompted,
    /// The agent started it on its own, so it ends as such a turn does.
    Unprompted,
    /// As [`Self::Unprompted`], the previous daemon having sent a cancel for it.
    Cancelled,
}

/// What a connection asks of an adapter's connection task.
// Whatever stands in for an adapter's connection task answers every command,
// so a new one must fail its build.
#[allow(clippy::exhaustive_enums)]
#[derive(Debug)]
pub enum DaemonCommand {
    /// `_sh.uniji/resume` to an adapter host this daemon re-attached to, once its
    /// held sessions are bound.
    ResumeHost {
        /// The last update the daemon acknowledges having read.
        acked: u64,
    },
    /// Reads the agent's sign-in, or signs it in or out.
    Auth(crate::agent_auth::AuthCommand),
    /// ACP `session/close`, sent only to an adapter that advertises it.
    CloseAcpSession {
        /// The agent's id for the session.
        acp_session_id: String,
    },
    /// ACP `session/delete`, sent only to an adapter that advertises it.
    DeleteAcpSession {
        /// The agent's id for the session.
        acp_session_id: String,
    },
    /// ACP `session/archive`, or `session/close` to an adapter that cannot archive.
    ArchiveAcpSession {
        /// The agent's id for the session.
        acp_session_id: String,
    },
    /// ACP `session/unarchive`, sent only to an adapter that advertises archive.
    UnarchiveAcpSession {
        /// The agent's id for the session.
        acp_session_id: String,
    },
    /// ACP `session/new`, minting a session in the list.
    NewSession {
        /// Where to run the session, already validated by the caller. `None`
        /// means the daemon's own directory — what every session got before a
        /// client could say otherwise.
        cwd: Option<PathBuf>,
        /// Made for this session; `cwd` is its path.
        worktree: Option<crate::worktree::ManagedWorktree>,
        /// `NewSessionRequest::notify`, with its default applied.
        notify: bool,
        /// `NewSessionRequest::scripted`, with its default applied.
        scripted: bool,
        /// `NewSessionRequest::unattended`, with its default applied.
        unattended: bool,
        /// A hook's side chat: the session is hidden from the list, the bus and the hooks.
        side_chat: bool,
        /// Where the session comes from, as its hooks are told: a fork with nothing before
        /// its cut is opened as a new one.
        source: uniji_config::StartSource,
        /// The session this one comes from.
        origin: Option<uniji_protocol::session::SessionOrigin>,
        /// Set as a person sets it, before the session is first published.
        title: Option<String>,
        /// `NewSessionRequest::config`, sent as `config_options` to an adapter
        /// that advertises `session/options`.
        config: Vec<InitialSessionConfigOption>,
        /// Refused unless the adapter takes it.
        system_prompt: Option<Box<uniji_protocol::session::SystemPrompt>>,
        /// Refused unless the adapter takes it.
        setup: crate::client_setup::ClientSetup,
        /// Answered with the new session.
        reply: oneshot::Sender<Result<crate::hooks::Opened, RpcError>>,
    },
    /// ACP `session/options` for `cwd`, answered `None` by an adapter that does
    /// not advertise it, or whose answer is empty or an error.
    SessionOptions {
        /// The directory the preview is for.
        cwd: PathBuf,
        /// The client's roots, already held to what the adapter takes.
        roots: Vec<PathBuf>,
        /// Answered with the options, or `None`.
        reply: oneshot::Sender<Option<Vec<SessionConfigOption>>>,
    },
    /// What the adapter offers for `systemPrompt`, servers and roots, and whether
    /// it still holds `acp_session_id` from before a restart, which a bind cannot
    /// instruct anew.
    BindOffer {
        /// The agent's id for the session about to bind.
        acp_session_id: Option<String>,
        /// Answered with the offers and whether the session is held.
        reply: oneshot::Sender<(
            Option<uniji_protocol::session::SessionSystemPromptCapabilities>,
            uniji_protocol::session::SetupOffer,
            bool,
        )>,
    },
    /// ACP `session/fork` of `acp_session_id`, cut after the agent message
    /// `cut` names, the new session starting from `seed`.
    ForkSession {
        /// The session forked, and how.
        origin: uniji_protocol::session::SessionOrigin,
        /// `SessionHeader::inherits_through`
        inherits_through: Option<String>,
        /// The agent's id for the session forked.
        acp_session_id: String,
        /// Where the fork runs.
        cwd: PathBuf,
        /// The id of the agent message the fork is cut after.
        cut: String,
        /// The entries the fork's transcript starts with.
        seed: Vec<TranscriptEntry>,
        /// Set as a person sets it, before the fork is first published.
        title: Option<String>,
        /// Refused unless the adapter takes it.
        system_prompt: Option<Box<uniji_protocol::session::SystemPrompt>>,
        /// Refused unless the adapter takes it.
        setup: crate::client_setup::ClientSetup,
        /// A hook's side chat: the fork is hidden from the list, the bus and the hooks.
        side_chat: bool,
        /// Answered with the fork.
        reply: oneshot::Sender<Result<crate::hooks::Opened, RpcError>>,
    },
    /// Rebind `session_id` to a fork of `acp_session_id` cut at `cut`,
    /// or to a fresh ACP session when `cut` is `None`,
    /// dropping its transcript from entry `from` on.
    RebindRewound {
        /// The session rewound.
        session_id: SessionId,
        /// The agent's id for the session rewound.
        acp_session_id: String,
        /// Where the session runs.
        cwd: PathBuf,
        /// Where the fork is cut.
        cut: Option<crate::fork::AgentCut>,
        /// The first entry dropped.
        from: uniji_protocol::entry::EntryId,
        /// For a `both` rewind, restored once the fork is open.
        files: Option<crate::checkpoint::Restore>,
        /// Answered once the session is rebound.
        reply: oneshot::Sender<Result<(), RpcError>>,
    },
    /// Bind an ACP session to a Uniji session that already exists — a session
    /// restored from disk, or one whose adapter died under it.
    ///
    /// The Uniji session id is *kept*, which is what makes new entries append
    /// to the transcript file the session already has instead of starting a
    /// second one.
    ///
    /// The ACP session behind it is the agent's own, resumed with
    /// `session/load` or else `session/resume`, whenever the adapter advertises
    /// either and `acp_session_id` is known. Otherwise — and if the rebind fails —
    /// a fresh ACP session is started, which is what the daemon did unconditionally
    /// before: the transcript reads continuous while the agent starts from
    /// empty context.
    ResumeSession {
        /// The session to bind.
        session_id: SessionId,
        /// The agent's id for this session, if it was persisted. Carried on the
        /// command rather than looked up on the adapter side, which holds no
        /// session list of its own.
        acp_session_id: Option<String>,
        /// The directory the session was created in, for the same reason.
        cwd: Option<PathBuf>,
        /// The worktree the daemon made for the session.
        worktree: Option<crate::worktree::ManagedWorktree>,
        /// The session's entries.
        transcript: Arc<Transcript>,
        /// A turn the previous daemon left running, which the bind takes over.
        inherited_turn: Option<InheritedTurn>,
        /// Refused unless the adapter takes it.
        system_prompt: Option<Box<uniji_protocol::session::SystemPrompt>>,
        /// Refused unless the adapter takes it.
        setup: crate::client_setup::ClientSetup,
        /// Answered with the channel that drives the session's turns.
        reply: oneshot::Sender<Result<PromptTx, RpcError>>,
    },
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn only_a_harness_reads_a_missing_sessions_directory_as_not_kept() {
        let missing = std::path::Path::new("/nonexistent/uniji-sessions");
        assert!(Persistence::Required.required(missing));
        assert!(!Persistence::WhileTheDirectoryExists.required(missing));
        assert!(!Persistence::Off.required(std::env::temp_dir().as_path()));
    }

    #[test]
    fn sessions_events_are_sent_in_the_order_they_are_numbered() {
        const THREADS: usize = 8;
        const EACH: usize = 30;
        let (state, mut events) =
            crate::testing::harness(vec![("stub".to_string(), crate::testing::failing_runner())]);
        std::thread::scope(|scope| {
            for thread in 0..THREADS {
                let state = &state;
                scope.spawn(move || {
                    for n in 0..EACH {
                        state.publish(Event::SessionDeleted(
                            uniji_protocol::session::SessionDeletedNotification {
                                session_id: format!("s{thread}-{n}"),
                            },
                        ));
                    }
                });
            }
        });

        let mut seqs = Vec::new();
        while let Ok(sent) = events.try_recv() {
            seqs.extend(sent.seq);
        }
        assert_eq!(seqs.len(), THREADS * EACH);
        assert!(
            seqs.windows(2).all(|pair| pair[0] < pair[1]),
            "sent out of order: {seqs:?}"
        );
    }

    #[tokio::test]
    async fn a_trigger_before_the_wait_is_seen() {
        let shutdown = Shutdown::default();
        shutdown.trigger();

        tokio::time::timeout(Duration::from_secs(5), shutdown.wait())
            .await
            .expect("a shutdown asked for before anyone waited is not lost");
    }

    #[tokio::test]
    async fn a_trigger_while_waiting_wakes_the_waiter() {
        let shutdown = Arc::new(Shutdown::default());
        let waiter = tokio::spawn({
            let shutdown = shutdown.clone();
            async move { shutdown.wait().await }
        });

        // Let the waiter reach its await before the trigger lands, which is
        // the ordinary case the accept loop runs in.
        tokio::task::yield_now().await;
        shutdown.trigger();

        tokio::time::timeout(Duration::from_secs(5), waiter)
            .await
            .expect("the waiter must be woken")
            .expect("the waiter task");
    }

    /// The lost-wakeup race, closed by construction.
    ///
    /// After `waiter()`, a `trigger` reaches the notification on its own, with no help from the
    /// flag. Awaits `notified`, not `wait()`, which would short-circuit on the flag.
    #[tokio::test]
    async fn a_waiter_is_registered_before_anything_reads_the_flag() {
        let shutdown = Shutdown::default();
        let waiter = shutdown.waiter();

        shutdown.trigger();

        tokio::time::timeout(Duration::from_secs(5), waiter.notified)
            .await
            .expect("a trigger after `waiter()` must reach a waiter already registered");
    }
}
