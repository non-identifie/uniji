//! An open session: its main chat mirrored from the host's snapshot and actions, and the
//! transcript folded from it.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use ahp::reducers::apply_action_to_chat;
use ahp_types::state::{ChatState, SnapshotState};
use ahp_types::{ActionEnvelope, StateAction};
use tokio::sync::{Mutex, broadcast, oneshot};
use uniji_protocol::entry::{EntryBody, EntryId, TranscriptReplacedNotification, v2};
use uniji_protocol::envelope::RpcError;
use uniji_protocol::event::Event;
use uniji_server::backend::Emitted;
use uniji_server::fold::TurnState;
use uniji_server::transcript::{Origin, Sink, Transcript};

use crate::files;
use crate::links::Linker;
use crate::options::Held;
use crate::question::Question;
use crate::terminal;
use crate::translate::{self, Applied, Ask, Asking, Questioning, Said};
use crate::workers;
use uniji_protocol::elicitation::ElicitationRequestedNotification;
use uniji_protocol::permission::PermissionRequestedNotification;
use uniji_protocol::session::SessionState;
use uniji_server::state::bound_status;

pub(crate) struct Live {
    pub session_id: String,
    pub chat: String,
    /// Each person's message once recorded, by the turn or steering message it came with.
    inserted: broadcast::Sender<(String, EntryId)>,
    asking: Asking,
    questioning: Questioning,
    /// The prompts queued on the host from here, oldest first, each with what discards it.
    queued: std::sync::Mutex<VecDeque<(String, oneshot::Sender<()>)>>,
    mirror: Mutex<Mirror>,
    /// Each person's message id with the turn or steering message it came with, oldest first.
    prompts: std::sync::Mutex<Vec<(String, String)>>,
    /// Held for writing while the transcript is rebuilt, so no reader sees it half done.
    rebuilding: tokio::sync::RwLock<()>,
    /// Set once the actions heard while the chat opened are applied; the live feed waits on it,
    /// so it never applies a newer action ahead of them.
    ready: tokio::sync::watch::Sender<bool>,
    /// Set once the host no longer serves the chat.
    gone: tokio::sync::watch::Sender<bool>,
    pub transcript: Mutex<Transcript>,
    /// The agent the session runs, by provider.
    pub provider: Option<String>,
    pub held: std::sync::Mutex<Held>,
    uploads: files::Store,
    linker: Linker,
    /// Counts the refolds, each of which drops the terminals read so far.
    refolds: AtomicU64,
}

struct Mirror {
    chat: ChatState,
    said: Said,
    turn: TurnState,
    /// The `serverSeq` the snapshot already reflects; an envelope at or below it is not applied.
    from_seq: u64,
    /// The steer a turn was started from, by the turn's id: its message answers that steer.
    steered: HashMap<String, String>,
}

impl Live {
    /// The session folded from its chat's snapshot, as history: nothing of it is announced.
    pub(crate) async fn read(
        session_id: String,
        chat: String,
        snapshot: ChatState,
        from_seq: u64,
        (provider, held, uploads, linker): (Option<String>, Held, files::Store, Linker),
    ) -> Arc<Self> {
        let live = Arc::new(Self {
            session_id,
            chat,
            inserted: broadcast::channel(64).0,
            asking: Asking::default(),
            questioning: Questioning::default(),
            queued: std::sync::Mutex::default(),
            mirror: Mutex::new(Mirror {
                chat: snapshot,
                said: Said::default(),
                turn: TurnState::default(),
                from_seq,
                steered: HashMap::new(),
            }),
            prompts: std::sync::Mutex::default(),
            rebuilding: tokio::sync::RwLock::new(()),
            ready: tokio::sync::watch::channel(false).0,
            gone: tokio::sync::watch::channel(false).0,
            transcript: Mutex::default(),
            provider,
            held: std::sync::Mutex::new(held),
            uploads,
            linker,
            refolds: AtomicU64::new(0),
        });
        live.fold(&broadcast::channel(1).0, false).await;
        live
    }

    /// The requests a client is shown for the asks still open, oldest first.
    pub(crate) fn pending(&self) -> Vec<PermissionRequestedNotification> {
        translate::held(&self.asking)
            .iter()
            .map(|(_, request)| request.clone())
            .collect()
    }

    /// The forms a client is shown for the questions still open, oldest first.
    pub(crate) fn pending_questions(&self) -> Vec<ElicitationRequestedNotification> {
        translate::questions(&self.questioning)
            .iter()
            .map(|(_, request)| request.clone())
            .collect()
    }

    /// Whether the session waits on the person: an ask or a form is open.
    pub(crate) fn waits(&self) -> bool {
        !translate::held(&self.asking).is_empty()
            || !translate::questions(&self.questioning).is_empty()
    }

    /// The question `elicitation_id` names, while it is open.
    pub(crate) fn question(&self, elicitation_id: &str) -> Option<Question> {
        translate::questions(&self.questioning)
            .iter()
            .find(|(question, _)| question.elicitation_id == elicitation_id)
            .map(|(question, _)| question.clone())
    }

    /// The ask `permission_id` names, while it is open.
    pub(crate) fn ask(&self, permission_id: &str) -> Option<Ask> {
        translate::held(&self.asking)
            .iter()
            .find(|(ask, _)| ask.permission_id == permission_id)
            .map(|(ask, _)| ask.clone())
    }

    pub(crate) fn held(&self) -> std::sync::MutexGuard<'_, Held> {
        self.held
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Holds `key` as queued; the receiver resolves once a cancel discards it.
    pub(crate) fn queue(&self, key: &str) -> oneshot::Receiver<()> {
        let (discard, discarded) = oneshot::channel();
        self.queued_prompts().push_back((key.to_string(), discard));
        discarded
    }

    pub(crate) fn unqueue(&self, key: &str) {
        self.queued_prompts().retain(|(held, _)| held != key);
    }

    /// Discards the prompt queued first, returning its key.
    pub(crate) fn discard_oldest(&self) -> Option<String> {
        let (key, discard) = self.queued_prompts().pop_front()?;
        let _ = discard.send(());
        Some(key)
    }

    fn queued_prompts(&self) -> std::sync::MutexGuard<'_, VecDeque<(String, oneshot::Sender<()>)>> {
        self.queued
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Notes that `option` was answered from here, for a host that records it without naming it.
    pub(crate) fn answering(&self, permission_id: &str, option: &str) {
        if let Some((ask, _)) = translate::held(&self.asking)
            .iter_mut()
            .find(|(ask, _)| ask.permission_id == permission_id)
        {
            ask.answered = Some(option.to_string());
        }
    }

    pub(crate) fn leave(&self) {
        self.gone.send_replace(true);
    }

    /// Resolves once the host no longer serves the chat.
    pub(crate) fn gone(&self) -> impl Future<Output = ()> + Send + use<> {
        let mut gone = self.gone.subscribe();
        async move {
            let _ = gone.wait_for(|gone| *gone).await;
        }
    }

    pub(crate) fn linker(&self) -> Linker {
        self.linker.clone()
    }

    pub(crate) fn inserted(&self) -> broadcast::Receiver<(String, EntryId)> {
        self.inserted.subscribe()
    }

    /// The running turn's id and when it started, as the host last said.
    pub(crate) async fn running_turn(&self) -> Option<(String, String)> {
        let mirror = self.mirror.lock().await;
        mirror
            .chat
            .active_turn
            .as_ref()
            .map(|turn| (turn.id.clone(), turn.started_at.clone()))
    }

    /// The session folded again from a fresh snapshot, replacing everything said of it.
    pub(crate) async fn reread(
        &self,
        snapshot: ChatState,
        from_seq: u64,
        events: &broadcast::Sender<Emitted>,
    ) {
        {
            let mut mirror = self.mirror.lock().await;
            mirror.chat = snapshot;
            mirror.from_seq = from_seq;
        }
        self.refold(events).await;
    }

    /// Waits out a rebuild, holding the next one off while the guard lives.
    pub(crate) async fn settled(&self) -> tokio::sync::RwLockReadGuard<'_, ()> {
        self.rebuilding.read().await
    }

    /// Folds the chat afresh, out of sight: what the rebuild records reaches no client, which
    /// reads the whole of it after `TranscriptReplaced`.
    async fn refold(&self, events: &broadcast::Sender<Emitted>) {
        let _rebuilding = self.rebuilding.write().await;
        self.refolds.fetch_add(1, Ordering::AcqRel);
        {
            let mut mirror = self.mirror.lock().await;
            mirror.said = Said::default();
            mirror.turn = TurnState::default();
            mirror.steered.clear();
        }
        translate::held(&self.asking).clear();
        translate::questions(&self.questioning).clear();
        self.prompt_keys().clear();
        let read = self.read_terminals().await;
        self.transcript.lock().await.forget_history();
        let quiet = broadcast::channel(1).0;
        self.fold(&quiet, false).await;
        for terminal in read {
            self.keep_terminal(terminal, &quiet).await;
        }
        let _ = events.send((
            Event::TranscriptReplaced(TranscriptReplacedNotification {
                session_id: self.session_id.clone(),
            }),
            None,
        ));
    }

    fn prompt_keys(&self) -> std::sync::MutexGuard<'_, Vec<(String, String)>> {
        self.prompts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The turn to keep through so the session returns to before the prompt `message_id`: `None`
    /// for the first turn.
    ///
    /// # Errors
    ///
    /// `noForkPoint` for a prompt the session lacks, or one sent as a steer, inside a turn.
    pub(crate) async fn kept_before(&self, message_id: &str) -> Result<Option<String>, RpcError> {
        let key = self
            .prompt_keys()
            .iter()
            .find(|(id, _)| id == message_id)
            .map(|(_, key)| key.clone())
            .ok_or_else(|| {
                RpcError::no_fork_point(format!("no prompt {message_id} in this session"), None)
            })?;
        let mirror = self.mirror.lock().await;
        let turns: Vec<&str> = mirror
            .chat
            .turns
            .iter()
            .map(|turn| turn.id.as_str())
            .chain(mirror.chat.active_turn.iter().map(|turn| turn.id.as_str()))
            .collect();
        let at = turns.iter().position(|turn| *turn == key).ok_or_else(|| {
            RpcError::no_fork_point(
                format!("{message_id} was sent into a running turn, which AHP cannot cut inside"),
                None,
            )
        })?;
        Ok(at.checked_sub(1).map(|before| turns[before].to_string()))
    }

    /// The turn a fork is cut after: the one before the prompt `message_id`, else the newest
    /// completed one, or the running one when `running` is taken, as a side chat takes it.
    ///
    /// # Errors
    ///
    /// `noForkPoint` for a prompt the chat lacks, one sent as a steer, the first prompt, which no
    /// turn precedes, or a chat with no turn to cut after.
    pub(crate) async fn fork_point(
        &self,
        message_id: Option<&str>,
        running: bool,
    ) -> Result<String, RpcError> {
        let turn = if let Some(message_id) = message_id {
            self.kept_before(message_id).await?
        } else {
            let mirror = self.mirror.lock().await;
            let active = mirror.chat.active_turn.as_ref().filter(|_| running);
            active
                .map(|turn| turn.id.clone())
                .or_else(|| mirror.chat.turns.last().map(|turn| turn.id.clone()))
        };
        turn.ok_or_else(|| {
            RpcError::no_fork_point(
                "AHP forks after a completed turn, and none precedes this point",
                None,
            )
        })
    }

    /// How much of the chat's work runs in the background, and the worker chats it names.
    pub(crate) async fn workers(&self) -> (u32, Vec<workers::Named>) {
        let mirror = self.mirror.lock().await;
        (
            workers::background(&mirror.chat),
            workers::named(&mirror.chat),
        )
    }

    pub(crate) async fn state(&self) -> SessionState {
        let running = self.transcript.lock().await.running;
        bound_status(self.waits(), running)
    }

    /// Whether the chat holds what was sent under `key`: a turn, the running turn's steer, or a
    /// queued message.
    pub(crate) async fn holds(&self, key: &str) -> bool {
        let mirror = self.mirror.lock().await;
        let chat = &mirror.chat;
        chat.turns.iter().any(|turn| turn.id == key)
            || chat.active_turn.as_ref().is_some_and(|turn| turn.id == key)
            || chat
                .steering_message
                .as_ref()
                .is_some_and(|steer| steer.id == key)
            || chat
                .queued_messages
                .iter()
                .flatten()
                .any(|queued| queued.id == key)
    }

    /// How many times the transcript was folded afresh, each time without its terminals.
    pub(crate) fn refolds(&self) -> u64 {
        self.refolds.load(Ordering::Acquire)
    }

    /// The terminals the running turn's calls name while they run.
    pub(crate) async fn running_terminals(&self) -> Vec<String> {
        translate::running_terminals(&self.mirror.lock().await.chat)
    }

    /// What was read of each terminal, which a refold's settled calls would only preview.
    async fn read_terminals(&self) -> Vec<v2::TerminalUpdate> {
        self.transcript
            .lock()
            .await
            .entries()
            .iter()
            .filter_map(|entry| match &entry.body {
                EntryBody::TerminalUpdate(terminal) if terminal.output.is_value() => {
                    Some(terminal.clone())
                }
                _ => None,
            })
            .collect()
    }

    async fn keep_terminal(&self, read: v2::TerminalUpdate, events: &broadcast::Sender<Emitted>) {
        let sink = Sink {
            session_id: &self.session_id,
            transcript: &self.transcript,
            events,
            origin: Origin::default(),
        };
        let id = read.terminal_id.to_string();
        if uniji_server::fold::holds_terminal(&sink, &id).await {
            let kept = v2::TerminalUpdate::new(id)
                .output(read.output)
                .exit_status(read.exit_status);
            self.record_terminal(terminal::Change::Patch(Box::new(kept)), events)
                .await;
        }
    }

    /// A terminal's change, recorded in its `terminal_update` entry.
    pub(crate) async fn terminal(
        &self,
        change: terminal::Change,
        events: &broadcast::Sender<Emitted>,
    ) {
        let _settled = self.settled().await;
        self.record_terminal(change, events).await;
    }

    async fn record_terminal(&self, change: terminal::Change, events: &broadcast::Sender<Emitted>) {
        let sink = Sink {
            session_id: &self.session_id,
            transcript: &self.transcript,
            events,
            origin: Origin::default(),
        };
        let mut turn = TurnState::default();
        match change {
            terminal::Change::Patch(update) => {
                uniji_server::fold::fold_terminal_update(&sink, &mut turn, *update).await;
            }
            terminal::Change::Append(chunk) => {
                uniji_server::fold::append_terminal_output(&sink, &mut turn, chunk).await;
            }
        }
    }

    /// Marks the backlog applied, letting the live feed through.
    pub(crate) fn opened(&self) {
        self.ready.send_replace(true);
    }

    /// An action from the live feed, applied once the backlog is.
    pub(crate) async fn heard_live(
        &self,
        envelope: &ActionEnvelope,
        events: &broadcast::Sender<Emitted>,
    ) {
        let _ = self.ready.subscribe().wait_for(|ready| *ready).await;
        self.heard(envelope, events).await;
    }

    pub(crate) async fn heard(
        &self,
        envelope: &ActionEnvelope,
        events: &broadcast::Sender<Emitted>,
    ) {
        {
            let mut mirror = self.mirror.lock().await;
            if envelope.server_seq <= mirror.from_seq {
                return;
            }
            mirror.from_seq = envelope.server_seq;
            if let StateAction::ChatTurnStarted(started) = &envelope.action
                && let Some(steer) = &started.queued_message_id
            {
                mirror
                    .steered
                    .insert(started.turn_id.clone(), steer.clone());
            }
            let _ = apply_action_to_chat(&mut mirror.chat, &envelope.action);
        }
        let reread = match &envelope.action {
            StateAction::ChatTruncated(_) => true,
            StateAction::ChatTurnsLoaded(loaded) => !loaded.turns.is_empty(),
            _ => false,
        };
        if reread {
            self.refold(events).await;
            return;
        }
        self.fold(events, true).await;
    }

    async fn fold(&self, events: &broadcast::Sender<Emitted>, live: bool) {
        let mut mirror = self.mirror.lock().await;
        let Mirror {
            chat,
            said,
            turn,
            steered,
            ..
        } = &mut *mirror;
        let items = translate::translate(said, chat, steered);
        let sink = Sink {
            session_id: &self.session_id,
            transcript: &self.transcript,
            events,
            origin: Origin {
                // A history part's time is unknown: AHP stamps only a turn's start and length.
                recorded_at: (!live).then_some(0),
                ..Origin::default()
            },
        };
        for item in items {
            let applied = translate::apply(
                &sink,
                turn,
                (&self.asking, &self.questioning, &self.uploads, &self.linker),
                item,
                live,
            )
            .await;
            match applied {
                Some(Applied::Prompt(key, entry)) => {
                    self.prompt_keys()
                        .push((uniji_server::fold::minted_message_id(entry), key.clone()));
                    let key = steered.get(&key).cloned().unwrap_or(key);
                    let _ = self.inserted.send((key, entry));
                }
                Some(Applied::Unread(item)) => said.read_again(*item),
                None => {}
            }
        }
        self.transcript.lock().await.running = chat.active_turn.is_some();
    }
}

/// The chat state a `subscribe` answered, or why it holds none.
pub(crate) fn chat_of(
    snapshot: Option<ahp_types::state::Snapshot>,
) -> Result<(ChatState, u64), RpcError> {
    match snapshot {
        Some(ahp_types::state::Snapshot {
            state: SnapshotState::Chat(chat),
            from_seq,
            ..
        }) => Ok((*chat, u64::try_from(from_seq).unwrap_or_default())),
        _ => Err(RpcError::internal_error("the host answered no chat state")),
    }
}
