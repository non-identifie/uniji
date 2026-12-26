//! One connection to an AHP host, and what the translator holds of it.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use ahp::{Client, ClientError, ClientEvent, SubscriptionEvent};
use ahp_types::ROOT_RESOURCE_URI;
use ahp_types::actions::{
    ChatPendingMessageRemovedAction, ChatPendingMessageSetAction, ChatToolCallConfirmedAction,
    ChatToolCallResultConfirmedAction, ChatTurnCancelledAction, ChatTurnStartedAction,
};
use ahp_types::actions::{
    ChatTruncatedAction, SessionIsArchivedChangedAction, SessionIsReadChangedAction,
    SessionTitleChangedAction,
};
use ahp_types::commands::{
    CreateChatParams, CreateSessionParams, DisposeChatParams, DisposeSessionParams,
    ListSessionsParams, ListSessionsResult, ResolveSessionConfigParams, ResolveSessionConfigResult,
};
use ahp_types::errors::ahp_error_codes::{NOT_FOUND, SESSION_ALREADY_EXISTS, SESSION_NOT_FOUND};
use ahp_types::errors::json_rpc_error_codes::INVALID_PARAMS;
use ahp_types::state::{
    AgentInfo, ChatInteractivity, ChatOrigin, ChatSummary, ConfirmationOptionKind, Message,
    MessageKind, MessageOrigin, ModelSelection, PendingMessageKind, SessionConfigState,
    SessionState, SessionStatus, SessionSummary, Snapshot, SnapshotState,
    ToolCallCancellationReason, ToolCallConfirmationReason,
};
use ahp_types::{ActionEnvelope, StateAction};
use data_encoding::HEXLOWER;
use serde_json::json;
use tokio::sync::broadcast;
use uniji_protocol::entry::v2;
use uniji_protocol::envelope::{RpcError, error_code};
use uniji_protocol::event::Event;
use uniji_protocol::file::{FetchFileRequest, UploadFileRequest};
use uniji_protocol::permission::RespondPermissionRequest;
use uniji_protocol::prompt::{
    CancelSessionNotification, PromptDelivery, PromptRequest, PromptRequestExt, PromptResponse,
};
use uniji_protocol::session::{
    DeleteSessionRequest, DeleteSessionResponse, ForkCapability, ForkHistory, ForkSessionRequest,
    ListSessionsRequest, ListSessionsRequestExt, ListSessionsResponse, MarkReadRequest,
    MarkReadResponse, NewSessionRequest, NewSessionResponse, OpenSessionRequest,
    OpenSessionResponse, PageRequest, PageResponse, ResumeSessionRequest, ResumeSessionResponse,
    RewindRequest, RewindResponse, SessionChangedNotification, SessionCost,
    SessionDeletedNotification, SessionInfo, SessionUsage, SessionUsageChangedNotification,
    SetSessionTitleRequest,
};
use uniji_protocol::time::now_ms;
use uniji_server::backend::{Emitted, History, Reply, Withdraw, Withdrawal};
use uniji_server::fold;
use uniji_server::held::{Upload, fetch_answer};
use uniji_server::snapshot::SnapshotHold;
use uniji_server::state::bound_status;
use uniji_server::submissions::Submissions;
use uniji_server::upload::MAX_UPLOAD;

use crate::connect::{self, Dial, Error, Login};
use crate::files;
use crate::fork;
use crate::links::Linker;
use crate::list;
use crate::live::{self, Live};
use crate::options::{self, Choice, Held, Target};
use crate::question;
use crate::reader::Reader;
use crate::usage;
use crate::workers::{self, Kind, Worker};
use uniji_protocol::elicitation::{RespondElicitationRequest, RespondElicitationResponse};
use uniji_protocol::session_options::{SessionOptionsRequest, SessionOptionsResponse};

mod closing;
mod config;
mod directory;
mod drafts;
mod outcome;
use outcome::Verdict;
mod resume;
pub(crate) mod signin;
mod terminals;

/// A translator for one AHP host: its session list, the chats it holds open and their
/// transcripts, served through `uniji-server`'s `Backend`.
pub struct Hub {
    client: Arc<Mutex<Client>>,
    client_id: String,
    dial: Option<Dial>,
    /// What the host's agents are signed in with, by their protected resources.
    signing: signin::Signing,
    /// The newest `serverSeq` heard on any channel, which a `reconnect` resumes from.
    last_seq: AtomicU64,
    /// Set once the host refuses a redial, which no retry will get past.
    refused: tokio::sync::watch::Sender<bool>,
    pub(crate) host: Option<(String, Option<String>)>,
    rows: Mutex<HashMap<String, SessionSummary>>,
    /// Sessions made here, which the host may list only once their first turn runs.
    made: Mutex<HashMap<String, SessionSummary>>,
    /// The host's agents, in its order, which a session is made under.
    agents: Mutex<Vec<AgentInfo>>,
    pub(crate) default_cwd: Option<String>,
    reader: Reader,
    list_seq: AtomicU64,
    minted: AtomicU64,
    /// Open sessions, by session URI.
    live: tokio::sync::Mutex<HashMap<String, Arc<Live>>>,
    /// The session each open chat belongs to, by chat URI.
    chats: Mutex<HashMap<String, Arc<Live>>>,
    /// Open sessions again, for the pump, which must not wait on `live`.
    sessions: Mutex<HashMap<String, Arc<Live>>>,
    /// The terminals a running call names, by terminal URI.
    terminals: terminals::Followings,
    /// The model chosen by a new session's starting values, until it is opened.
    starting: Mutex<HashMap<String, Choice>>,
    events: broadcast::Sender<Emitted>,
    pub(crate) submissions: Submissions<Withdraw>,
    person_titles: uniji_server::title::PersonTitles,
    uploads: files::Store,
    /// Each session's latest context reading, by session URI.
    usages: Mutex<HashMap<String, SessionUsage>>,
    /// How much of each open session's work runs in the background, by session URI.
    backgrounds: Mutex<HashMap<String, u32>>,
    /// The sub-agents an open chat named, by worker chat URI, which is each one's session id.
    workers: Mutex<HashMap<String, Worker>>,
    /// Dispatches from here waiting on the host's echo.
    outcomes: Mutex<outcome::Outcomes>,
    /// The listings waiting on their pages, and what the root said meanwhile.
    root_log: Mutex<(usize, Vec<(String, RootHeard)>)>,
    /// Each start key's session, made once however many starts ask for it.
    starts: tokio::sync::Mutex<HashMap<String, Arc<tokio::sync::OnceCell<String>>>>,
}

impl std::fmt::Debug for Hub {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Hub")
            .field("client_id", &self.client_id)
            .finish_non_exhaustive()
    }
}

impl Hub {
    /// # Errors
    ///
    /// When the host cannot be reached, refuses, or speaks no version this build knows.
    pub async fn connect(login: Login) -> Result<Arc<Self>, Error> {
        let signing = signin::Signing::new(login.resource_token.clone(), &login.url);
        Self::dialled(connect::dialling(&login), signing).await
    }

    /// A hub over what `dial` opens, dialling again whenever the connection drops.
    pub(crate) async fn dialled(dial: Dial, signing: signin::Signing) -> Result<Arc<Self>, Error> {
        let client = dial().await?;
        Self::start(client, Some(dial), signing).await
    }

    /// A hub over an already-open transport, which ends with it.
    ///
    /// # Errors
    ///
    /// As [`Hub::connect`], past dialling.
    #[cfg(any(test, feature = "testing"))]
    pub async fn over<T: ahp::Transport>(transport: T) -> Result<Arc<Self>, Error> {
        let signing = signin::Signing::new(None, "");
        Self::start(connect::open(transport).await?, None, signing).await
    }

    async fn start(
        client: Client,
        dial: Option<Dial>,
        signing: signin::Signing,
    ) -> Result<Arc<Self>, Error> {
        let client_id = format!(
            "{}-{}",
            connect::CLIENT_ID,
            jiff::Timestamp::now().as_nanosecond()
        );
        let initialized = connect::initialize(&client, &client_id).await?;
        let (events, _) = broadcast::channel(1024);
        let host = initialized
            .server_info
            .as_ref()
            .map(|info| (info.name.clone(), info.version.clone()));
        let heard = client.events();
        let default_cwd = initialized
            .default_directory
            .as_deref()
            .and_then(list::path)
            .map(|path| path.to_string_lossy().into_owned());
        let agents = initialized
            .snapshots
            .into_iter()
            .find_map(|snapshot| match snapshot.state {
                SnapshotState::Root(root) => Some(root.agents),
                _ => None,
            })
            .unwrap_or_default();
        let client = Arc::new(Mutex::new(client));
        let reader = Reader::new(
            Arc::clone(&client),
            default_cwd.as_deref().map(PathBuf::from),
        );
        let hub = Arc::new(Self {
            client,
            reader,
            client_id,
            dial,
            signing,
            last_seq: AtomicU64::new(u64::try_from(initialized.server_seq).unwrap_or_default()),
            refused: tokio::sync::watch::channel(false).0,
            host,
            rows: Mutex::default(),
            made: Mutex::default(),
            agents: Mutex::new(agents),
            default_cwd,
            list_seq: AtomicU64::new(0),
            minted: AtomicU64::new(0),
            live: tokio::sync::Mutex::default(),
            chats: Mutex::default(),
            sessions: Mutex::default(),
            terminals: Arc::default(),
            starting: Mutex::default(),
            events,
            submissions: Submissions::remembering(),
            person_titles: uniji_server::title::PersonTitles::default(),
            uploads: files::Store::default(),
            usages: Mutex::default(),
            backgrounds: Mutex::default(),
            workers: Mutex::default(),
            starts: tokio::sync::Mutex::default(),
            root_log: Mutex::default(),
            outcomes: Mutex::default(),
        });
        hub.sign_in(None).await;
        resume::pump(Arc::downgrade(&hub), heard);
        Ok(hub)
    }

    fn client(&self) -> Client {
        locked(&self.client).clone()
    }

    /// Resolves once the host has refused a redial.
    pub fn refused(&self) -> impl Future<Output = ()> + Send + use<> {
        let mut refused = self.refused.subscribe();
        async move {
            let _ = refused.wait_for(|refused| *refused).await;
        }
    }

    /// What each open session says, as it is said.
    pub fn events(&self) -> broadcast::Receiver<Emitted> {
        self.events.subscribe()
    }

    async fn heard(&self, event: ClientEvent) {
        match event.event {
            SubscriptionEvent::SessionAdded(added) => {
                self.log_root(
                    &added.summary.resource,
                    RootHeard::Listed(Box::new(added.summary.clone())),
                );
                let resource = added.summary.resource.clone();
                self.listed(added.summary);
                locked(&self.made).remove(&resource);
            }
            SubscriptionEvent::SessionRemoved(removed) => {
                self.log_root(&removed.session, RootHeard::Removed);
                self.forget_session(&removed.session).await;
                self.removed(&removed.session);
            }
            SubscriptionEvent::SessionSummaryChanged(changed) => {
                if let Ok(changes) = serde_json::to_value(&changed.changes) {
                    self.log_root(&changed.session, RootHeard::Changed(changes));
                }
                self.summary_changed(&changed.session, &changed.changes);
            }
            SubscriptionEvent::Action(envelope) => {
                self.last_seq
                    .fetch_max(envelope.server_seq, Ordering::AcqRel);
                if envelope.rejection_reason.is_none() {
                    self.applied(&event.channel, &envelope).await;
                }
                self.settle(&envelope);
            }
            _ => {}
        }
    }

    /// Announces a new reading of `session_id`'s context, or of its cost, laid over the last.
    fn read_usage(&self, session_id: &str, context: Option<(u64, u64)>, cost: Option<SessionCost>) {
        let mut usages = locked(&self.usages);
        let kept = usages.get(session_id);
        let Some((used, size)) = context.or_else(|| kept.map(|kept| (kept.used, kept.size))) else {
            return;
        };
        let at = now_ms();
        let Some(reading) = uniji_server::usage::changed(kept, used, size, cost, at) else {
            return;
        };
        usages.insert(session_id.to_string(), reading.clone());
        drop(usages);
        let _ = self.events.send((
            Event::SessionUsageChanged(SessionUsageChangedNotification {
                session_id: session_id.to_string(),
                usage: reading,
            }),
            None,
        ));
    }

    fn row(&self, summary: &SessionSummary) -> SessionInfo {
        let mut row = list::row(summary);
        row.uniji.capabilities.fork = fork::grant(self.agent_of(&summary.provider).as_ref());
        row.uniji.usage = locked(&self.usages).get(&summary.resource).cloned();
        row.uniji.background = locked(&self.backgrounds).get(&summary.resource).copied();
        row
    }

    /// An action the host accepted, applied to what is held of its channel.
    async fn applied(&self, channel: &str, envelope: &ActionEnvelope) {
        if self.follows_terminal(channel) {
            return;
        }
        if let StateAction::RootAgentsChanged(changed) = &envelope.action {
            locked(&self.agents).clone_from(&changed.agents);
            return;
        }
        match &envelope.action {
            StateAction::SessionChatAdded(added) => {
                self.chat_added(channel, &added.summary).await;
                return;
            }
            StateAction::SessionChatRemoved(removed) => {
                self.chat_removed(&removed.chat).await;
                return;
            }
            StateAction::SessionChatUpdated(updated) => {
                if let Some(title) = &updated.changes.title {
                    self.chat_retitled(&updated.chat, title);
                }
                return;
            }
            StateAction::SessionCreationFailed(failed) => {
                self.creation_failed(channel, &failed.error).await;
                return;
            }
            _ => {}
        }
        if let StateAction::SessionMetaChanged(changed) = &envelope.action {
            self.read_usage(channel, usage::context(changed.meta.as_ref()), None);
            return;
        }
        if let StateAction::ChatUsage(reported) = &envelope.action
            && let Some(live) = locked(&self.chats).get(channel).cloned()
        {
            self.read_usage(&live.session_id, None, usage::cost(&reported.usage));
        }
        let session = locked(&self.sessions).get(channel).cloned();
        if let (Some(live), StateAction::SessionConfigChanged(changed)) =
            (session, &envelope.action)
        {
            self.config_changed(live, changed).await;
            return;
        }
        let live = locked(&self.chats).get(channel).cloned();
        if let Some(live) = live {
            live.heard_live(envelope, &self.events).await;
            self.followed(&live).await;
        }
    }

    /// A chat another client made on the open session `channel`, followed as the catalog read
    /// does; a session not open reads it with its catalog on open.
    async fn chat_added(&self, channel: &str, summary: &ChatSummary) {
        let main = locked(&self.sessions)
            .get(channel)
            .map(|live| live.chat.clone());
        if let Some(main) = main {
            let fresh = self.adopted_chats(channel, &main, std::slice::from_ref(summary));
            self.open_chats(fresh).await;
        }
    }

    /// A chat another client removed: its row is deleted, with the rows hanging under it.
    async fn chat_removed(&self, chat: &str) {
        let followed = locked(&self.workers)
            .get(chat)
            .is_some_and(|worker| worker.kind == Kind::Chat);
        if followed {
            self.reparent_children(chat);
            self.forget_session(chat).await;
            self.drop_worker(chat);
        }
    }

    /// Hangs the chats under `chat` from the parent of `chat`, which is going.
    fn reparent_children(&self, chat: &str) {
        let mut workers = locked(&self.workers);
        let Some(parent) = workers.get(chat).map(|worker| worker.parent.clone()) else {
            return;
        };
        for worker in workers.values_mut().filter(|worker| worker.parent == chat) {
            worker.parent.clone_from(&parent);
        }
    }

    fn listed(&self, summary: SessionSummary) {
        let session = self.row(&summary);
        locked(&self.rows).insert(summary.resource.clone(), summary);
        self.emit_list(Event::SessionChanged(SessionChangedNotification {
            session,
        }));
    }

    /// `changes` laid over the held summary; a session not held yet waits for the next listing.
    fn summary_changed(&self, resource: &str, changes: &impl serde::Serialize) {
        let held = locked(&self.rows).get(resource).cloned();
        let merged = held.and_then(|held| merged(&held, &serde_json::to_value(changes).ok()?));
        if let Some(summary) = merged {
            self.listed(summary);
        }
    }

    /// Keeps what the root says while a listing waits on its pages, to lay over them.
    fn log_root(&self, resource: &str, heard: RootHeard) {
        let mut log = locked(&self.root_log);
        if log.0 > 0 {
            log.1.push((resource.to_string(), heard));
        }
    }

    fn removed(&self, resource: &str) {
        locked(&self.rows).remove(resource);
        locked(&self.made).remove(resource);
        self.emit_list(Event::SessionDeleted(SessionDeletedNotification {
            session_id: resource.to_string(),
        }));
    }

    fn emit_list(&self, event: Event) {
        let seq = self.list_seq.fetch_add(1, Ordering::AcqRel) + 1;
        let _ = self.events.send((event, Some(seq)));
    }

    /// Serves `session/list` from the host's sessions and those made here it does not list yet.
    ///
    /// # Errors
    ///
    /// `cwdUnavailable` for a relative `cwd`, and `unreachable` when the host cannot be
    /// listed.
    pub async fn list_sessions(&self, params: ListSessionsRequest) -> Reply {
        uniji_server::check_list_sessions(&params)?;
        let seq = self.list_seq.load(Ordering::Acquire);
        let since = {
            let mut log = locked(&self.root_log);
            log.0 += 1;
            log.1.len()
        };
        let listed = self.every_session().await;
        let heard = {
            let mut log = locked(&self.root_log);
            log.0 -= 1;
            let heard = log.1[since..].to_vec();
            if log.0 == 0 {
                log.1.clear();
            }
            heard
        };
        let mut summaries = listed?;
        for (resource, heard) in heard {
            let at = summaries
                .iter()
                .position(|summary| summary.resource == resource);
            match (heard, at) {
                (RootHeard::Listed(summary), Some(at)) => summaries[at] = *summary,
                (RootHeard::Listed(summary), None) => summaries.push(*summary),
                (RootHeard::Removed, Some(at)) => {
                    summaries.remove(at);
                }
                (RootHeard::Changed(changes), Some(at)) => {
                    if let Some(summary) = merged(&summaries[at], &changes) {
                        summaries[at] = summary;
                    }
                }
                (RootHeard::Removed | RootHeard::Changed(_), None) => {}
            }
        }
        {
            let mut made = locked(&self.made);
            made.retain(|resource, _| {
                summaries
                    .iter()
                    .all(|summary| summary.resource != *resource)
            });
            summaries.extend(made.values().cloned());
        }
        let admits = params.admits();
        let mut sessions: Vec<_> = summaries
            .iter()
            .map(|summary| self.row(summary))
            .filter(|row| admits(row))
            .collect();
        {
            let mut rows = locked(&self.rows);
            rows.clear();
            rows.extend(
                summaries
                    .into_iter()
                    .map(|summary| (summary.resource.clone(), summary)),
            );
        }
        sessions.extend(self.listed_workers().into_iter().filter(|row| admits(row)));
        uniji_server::most_recent_first(&mut sessions);
        serde_json::to_value(ListSessionsResponse::new(sessions, seq))
            .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    async fn every_session(&self) -> Result<Vec<SessionSummary>, RpcError> {
        let mut summaries = Vec::new();
        let mut cursor = None;
        loop {
            let page: ListSessionsResult = self
                .client()
                .request(
                    "listSessions",
                    ListSessionsParams {
                        channel: ROOT_RESOURCE_URI.to_string(),
                        meta: None,
                        limit: None,
                        cursor,
                    },
                )
                .await
                .map_err(|error| RpcError::unreachable(error.to_string()))?;
            summaries.extend(page.items);
            match page.next_cursor {
                Some(next) => cursor = Some(next),
                None => return Ok(summaries),
            }
        }
    }

    /// Serves `_sh.uniji/session/open`: the session's transcript, its chat subscribed to on first open.
    ///
    /// # Errors
    ///
    /// `INVALID_PARAMS` on a `limit` of 0, or when the session cannot be opened.
    pub async fn open_session(&self, params: OpenSessionRequest, hold: &SnapshotHold) -> Reply {
        uniji_server::page::refuse_empty(params.limit)?;
        let live = self.live(&params.session_id).await?;
        let _settled = live.settled().await;
        let transcript = live.transcript.lock().await;
        hold.begin();
        let page = uniji_server::page::newest(transcript.entries(), params.limit);
        let opened = OpenSessionResponse {
            cursors: Vec::new(),
            session_id: params.session_id,
            transcript: page.entries,
            pending_permissions: live.pending(),
            pending_elicitations: live.pending_questions(),
            state: bound_status(live.waits(), transcript.running),
            seq: transcript.seq(),
            config_options: uniji_server::model_config::present(&transcript.config_options),
            available_commands: transcript.commands.clone(),
            prompt_suggestions: Vec::new(),
            earlier: page.earlier,
        };
        serde_json::to_value(opened).map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// Serves `_sh.uniji/session/page`: the entries before a point of an open transcript.
    ///
    /// # Errors
    ///
    /// `INVALID_PARAMS` on a `limit` of 0, or when the session cannot be opened.
    pub async fn page(&self, params: PageRequest, hold: &SnapshotHold) -> Reply {
        uniji_server::page::refuse_empty(Some(params.limit))?;
        let live = self.live(&params.session_id).await?;
        let _settled = live.settled().await;
        let transcript = live.transcript.lock().await;
        hold.begin();
        let page = uniji_server::page::before(transcript.entries(), params.before, params.limit);
        serde_json::to_value(PageResponse {
            cursors: Vec::new(),
            session_id: params.session_id,
            transcript: page.entries,
            earlier: page.earlier,
            seq: transcript.seq(),
        })
        .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// The session's turn state now, as a replayed `state_update`.
    ///
    /// # Errors
    ///
    /// When the session cannot be opened.
    pub async fn current_state(&self, session_id: &str) -> Result<History, RpcError> {
        let live = self.live(session_id).await?;
        let _settled = live.settled().await;
        let transcript = live.transcript.lock().await;
        let status = bound_status(live.waits(), transcript.running);
        Ok((
            uniji_server::replay::state(&session_id.to_string(), &status, None),
            0,
        ))
    }

    /// The open session `session_id`, subscribed to and read the first time it is asked for.
    pub(crate) async fn live(&self, session_id: &str) -> Result<Arc<Live>, RpcError> {
        let (live, opened) = self.held_or_opened(session_id).await?;
        if let Some(chats) = opened {
            self.followed(&live).await;
            self.open_chats(chats).await;
        }
        Ok(live)
    }

    /// Follows each of `chats`, dropping one the host does not serve.
    async fn open_chats(&self, chats: Vec<String>) {
        for chat in chats {
            if let Err(error) = Box::pin(self.live(&chat)).await {
                tracing::debug!(chat, %error, "a chat beside the main one did not open");
                locked(&self.workers).remove(&chat);
            }
        }
    }

    /// The open session `session_id`, and, when it was opened just now, the chats of its catalog
    /// to follow beside it.
    async fn held_or_opened(
        &self,
        session_id: &str,
    ) -> Result<(Arc<Live>, Option<Vec<String>>), RpcError> {
        let mut held = self.live.lock().await;
        if let Some(live) = held.get(session_id) {
            return Ok((Arc::clone(live), None));
        }
        let worker = locked(&self.workers).get(session_id).cloned();
        if let Some(worker) = worker {
            let parent = held.get(&worker.parent).cloned().ok_or_else(|| {
                RpcError::unreachable("the sub-agent's parent session is not open")
            })?;
            let provider = worker.provider.clone().or_else(|| parent.provider.clone());
            let config = worker
                .takes_input()
                .then(|| parent.held().config.clone())
                .flatten();
            let (live, early) = self
                .read_chat(
                    session_id,
                    session_id,
                    (provider, None, config, parent.linker()),
                )
                .await?;
            if worker.takes_input() {
                let options = live.held().options(self.agent(&live).as_ref(), true);
                live.transcript.lock().await.config_options = options;
            }
            held.insert(session_id.to_string(), Arc::clone(&live));
            self.registered(&live, early).await;
            return Ok((live, Some(Vec::new())));
        }
        let session = self.session_state(session_id).await?;
        if let Some(error) = &session.creation_error {
            let _ = self.client().unsubscribe(session_id.to_string()).await;
            self.withdraw_made(session_id).await;
            return Err(RpcError::invalid_params(error.message.clone()));
        }
        let chat = main_chat(session_id, &session)?;
        self.read_usage(session_id, usage::context(session.meta.as_ref()), None);
        let linker = Linker {
            reader: self.reader.clone(),
            cwd: session
                .working_directories
                .as_ref()
                .and_then(|directories| directories.first())
                .and_then(|uri| list::path(uri)),
        };
        let starting = locked(&self.starting).get(session_id).cloned();
        let (live, early) = self
            .read_chat(
                session_id,
                &chat,
                (Some(session.provider), starting, session.config, linker),
            )
            .await?;
        locked(&self.starting).remove(session_id);
        let options = live.held().options(self.agent(&live).as_ref(), true);
        live.transcript.lock().await.config_options = options;
        locked(&self.sessions).insert(session_id.to_string(), Arc::clone(&live));
        held.insert(session_id.to_string(), Arc::clone(&live));
        self.registered(&live, early).await;
        let beside = self.adopted_chats(session_id, &chat, &session.chats);
        Ok((live, Some(beside)))
    }

    /// `chat` subscribed to and folded as `session_id`'s transcript, every older window loaded.
    /// With no choice held, the model is the one the chat's newest message was sent with.
    async fn read_chat(
        &self,
        session_id: &str,
        chat: &str,
        (provider, choice, config, linker): (
            Option<String>,
            Option<Choice>,
            Option<SessionConfigState>,
            Linker,
        ),
    ) -> Result<(Arc<Live>, ahp::SessionSubscription), RpcError> {
        let (subscribed, mut early) = self
            .client()
            .subscribe(chat.to_string())
            .await
            .map_err(|error| RpcError::unreachable(error.to_string()))?;
        let (snapshot, from_seq) = live::chat_of(subscribed.snapshot)?;
        let (snapshot, from_seq) = self
            .older_turns(chat, snapshot, from_seq, &mut early)
            .await?;
        self.last_seq.fetch_max(from_seq, Ordering::AcqRel);
        let configured = Held {
            choice: choice.unwrap_or_else(|| Choice::of_turns(&snapshot.turns)),
            config,
        };
        let live = Live::read(
            session_id.to_string(),
            chat.to_string(),
            snapshot,
            from_seq,
            (provider, configured, Arc::clone(&self.uploads), linker),
        )
        .await;
        Ok((live, early))
    }

    /// Lets the pump reach `live`'s chat, applying first what it heard while the chat opened.
    async fn registered(&self, live: &Arc<Live>, mut early: ahp::SessionSubscription) {
        locked(&self.chats).insert(live.chat.clone(), Arc::clone(live));
        // The pump drops what it hears for this chat until it is registered just above; the
        // subscription, attached before the request went out, kept those actions.
        while let Ok(Some(event)) = tokio::time::timeout(Duration::ZERO, early.recv()).await {
            if let SubscriptionEvent::Action(envelope) = event {
                self.last_seq
                    .fetch_max(envelope.server_seq, Ordering::AcqRel);
                if envelope.rejection_reason.is_none() {
                    live.heard(&envelope, &self.events).await;
                }
            }
        }
        live.opened();
    }

    /// What a chat's state says beyond its transcript: the session's background work, the
    /// sub-agents it names, for a sub-agent its row, and the terminals its running calls name.
    pub(crate) async fn followed(&self, live: &Arc<Live>) {
        self.follow_terminals(live).await;
        let (background, named) = live.workers().await;
        let is_worker = locked(&self.workers).contains_key(&live.session_id);
        if !is_worker {
            let moved = locked(&self.backgrounds).insert(live.session_id.clone(), background)
                != Some(background);
            if moved {
                self.announce(&live.session_id);
            }
        }
        // A worker's own row goes first: a sub-agent it names is announced under it.
        if is_worker {
            let state = live.state().await;
            self.publish_worker(&live.session_id, &state);
        }
        let fresh = self.adopted(&live.session_id, named);
        self.open_chats(fresh).await;
    }

    /// Announces a sub-agent's row when its state moves; one never listed stays unannounced
    /// until it works or asks.
    fn publish_worker(&self, chat: &str, state: &uniji_protocol::session::SessionState) {
        let moved = locked(&self.workers).get_mut(chat).is_some_and(|worker| {
            let was = worker.published.replace(state.clone());
            was.as_ref() != Some(state) && (was.is_some() || workers::is_listed(worker, state))
        });
        if moved {
            self.announce(chat);
        }
    }

    /// Stops following a chat, so a later naming follows it afresh: a sub-agent is announced
    /// ended, and any other chat, listed whatever its state, deleted.
    fn drop_worker(&self, chat: &str) {
        let kind = locked(&self.workers).get(chat).map(|worker| worker.kind);
        match kind {
            Some(Kind::Subagent) => {
                self.publish_worker(chat, &uniji_protocol::session::SessionState::Idle);
            }
            Some(Kind::Chat) => self.emit_list(Event::SessionDeleted(SessionDeletedNotification {
                session_id: chat.to_string(),
            })),
            None => {}
        }
        locked(&self.workers).remove(chat);
    }

    /// The worker chats in `named` not followed yet, now held as `parent`'s sub-agents.
    fn adopted(&self, parent: &str, named: Vec<workers::Named>) -> Vec<String> {
        let mut workers = locked(&self.workers);
        let at = now_ms();
        let mut fresh = Vec::new();
        for named in named {
            if named.chat == parent || workers.contains_key(&named.chat) {
                continue;
            }
            workers.insert(
                named.chat.clone(),
                Worker {
                    kind: Kind::Subagent,
                    read_only: true,
                    provider: None,
                    parent: parent.to_string(),
                    title: named.title,
                    created_at: at,
                    published: None,
                },
            );
            fresh.push(named.chat);
        }
        fresh
    }

    /// The chats of `session_id`'s catalog beside its `main` one, not followed yet, now held as
    /// sessions under the session of the chat each came from. A worker chat is left to the tool
    /// call that names it.
    fn adopted_chats(&self, session_id: &str, main: &str, chats: &[ChatSummary]) -> Vec<String> {
        let mut workers = locked(&self.workers);
        let at = now_ms();
        let mut fresh = Vec::new();
        for chat in chats {
            if chat.resource == main
                || matches!(chat.origin, Some(ChatOrigin::Tool { .. }))
                || chat.interactivity == Some(ChatInteractivity::Hidden)
                || workers.contains_key(&chat.resource)
            {
                continue;
            }
            let from = match &chat.origin {
                Some(
                    ChatOrigin::Fork { chat: from, .. } | ChatOrigin::SideChat { chat: from, .. },
                ) if from != main
                    && (chats.iter().any(|known| known.resource == *from)
                        || workers.contains_key(from)) =>
                {
                    from.clone()
                }
                _ => session_id.to_string(),
            };
            workers.insert(
                chat.resource.clone(),
                Worker {
                    kind: Kind::Chat,
                    read_only: chat.interactivity == Some(ChatInteractivity::ReadOnly),
                    provider: chat.provider.clone(),
                    parent: from,
                    title: chat.title.clone(),
                    created_at: at,
                    published: None,
                },
            );
            fresh.push(chat.resource.clone());
        }
        let depth = |chat: &String| {
            let (mut depth, mut at) = (0, chat.clone());
            while let Some(worker) = workers.get(&at) {
                at.clone_from(&worker.parent);
                depth += 1;
            }
            depth
        };
        fresh.sort_by_key(depth);
        fresh
    }

    fn announce(&self, session_id: &str) {
        if let Some(session) = self.session_row(session_id) {
            self.emit_list(Event::SessionChanged(SessionChangedNotification {
                session,
            }));
        }
    }

    /// The row `session_id` reads as: a listed session's, or a followed sub-agent's.
    fn session_row(&self, session_id: &str) -> Option<SessionInfo> {
        let worker = locked(&self.workers).get(session_id).cloned();
        if let Some(worker) = worker {
            let parent = self.session_row(&worker.parent)?;
            let state = worker.published.clone()?;
            let mut row = workers::row(session_id, &worker, &parent, state);
            if let Some(provider) = worker.provider.as_ref().filter(|_| worker.takes_input()) {
                row.uniji.adapter.clone_from(provider);
                row.uniji.capabilities.fork = fork::grant(self.agent_of(provider).as_ref());
            }
            return Some(row);
        }
        let listed = locked(&self.rows).get(session_id).cloned();
        let summary = listed.or_else(|| locked(&self.made).get(session_id).cloned())?;
        Some(self.row(&summary))
    }

    /// `snapshot` with every older window of turns the host holds loaded ahead of it, so the
    /// transcript is whole from its first turn: `fetchTurns` dispatches `chat/turnsLoaded`
    /// before it answers.
    async fn older_turns(
        &self,
        chat: &str,
        mut snapshot: ahp_types::state::ChatState,
        mut from_seq: u64,
        early: &mut ahp::SessionSubscription,
    ) -> Result<(ahp_types::state::ChatState, u64), RpcError> {
        while let Some(cursor) = snapshot.turns_next_cursor.clone() {
            self.client()
                .request::<_, serde_json::Value>(
                    "fetchTurns",
                    ahp_types::commands::FetchTurnsParams {
                        channel: chat.to_string(),
                        meta: None,
                        cursor: Some(cursor.clone()),
                    },
                )
                .await
                .map_err(|error| RpcError::unreachable(error.to_string()))?;
            while let Ok(Some(event)) = tokio::time::timeout(Duration::ZERO, early.recv()).await {
                if let SubscriptionEvent::Action(envelope) = event {
                    let seq = envelope.server_seq;
                    if seq > from_seq {
                        from_seq = seq;
                        let _ =
                            ahp::reducers::apply_action_to_chat(&mut snapshot, &envelope.action);
                    }
                }
            }
            if snapshot.turns_next_cursor.as_ref() == Some(&cursor) {
                break;
            }
        }
        Ok((snapshot, from_seq))
    }

    async fn session_state(&self, session_id: &str) -> Result<SessionState, RpcError> {
        let (subscribed, _) = self
            .client()
            .subscribe(session_id.to_string())
            .await
            .map_err(|error| {
                if matches!(error, ClientError::Rpc(_)) && !connect::cut_off(&error) {
                    RpcError::unknown_session(session_id)
                } else {
                    RpcError::unreachable(error.to_string())
                }
            })?;
        decoded_session(subscribed.snapshot).ok_or_else(|| RpcError::unknown_session(session_id))
    }

    fn agent(&self, live: &Live) -> Option<AgentInfo> {
        self.agent_of(live.provider.as_deref()?)
    }

    fn agent_of(&self, provider: &str) -> Option<AgentInfo> {
        self.agents()
            .into_iter()
            .find(|agent| agent.provider == provider)
    }

    /// A new session's options, previewed from the agent's models and the config the host
    /// resolves for its directory; or an open session's own.
    ///
    /// # Errors
    ///
    /// For an open session, when it cannot be opened. For a new one, `cwdUnavailable` for a
    /// relative `cwd`, and `INVALID_PARAMS` for an agent the host lacks, or when it has none.
    pub async fn session_options(&self, params: SessionOptionsRequest) -> Reply {
        let options = if let Some(session_id) = &params.session_id {
            let live = self.live(session_id).await?;
            live.transcript.lock().await.config_options.clone()
        } else {
            let meta = params.uniji();
            let cwd = params
                .cwd
                .clone()
                .or_else(|| self.default_cwd.clone().map(PathBuf::from));
            if let Some(cwd) = &cwd {
                uniji_server::check_cwd(cwd)?;
            }
            let agent = self.agent_named(meta.adapter.as_deref())?;
            let mut held = Held {
                choice: Choice::default(),
                config: self.resolved(&agent, cwd.as_deref()).await,
            };
            held.start(Some(&agent), &meta.config_options);
            held.options(Some(&agent), false)
        };
        serde_json::to_value(
            SessionOptionsResponse::new()
                .config_options(uniji_server::model_config::present(&options)),
        )
        .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// The agent `adapter` names, or the host's first.
    fn agent_named(&self, adapter: Option<&str>) -> Result<AgentInfo, RpcError> {
        let agents = self.agents();
        match adapter {
            Some(adapter) => agents
                .into_iter()
                .find(|agent| agent.provider == adapter)
                .ok_or_else(|| {
                    RpcError::invalid_params(format!("the AHP host has no agent {adapter}"))
                }),
            None => agents
                .into_iter()
                .next()
                .ok_or_else(|| RpcError::invalid_params("the AHP host offers no agent")),
        }
    }

    /// The session config the host would start `agent` with in `cwd`; none when it cannot say.
    async fn resolved(&self, agent: &AgentInfo, cwd: Option<&Path>) -> Option<SessionConfigState> {
        let resolved: ResolveSessionConfigResult = self
            .client()
            .request(
                "resolveSessionConfig",
                ResolveSessionConfigParams {
                    channel: format!("{}:/{}", agent.provider, self.mint_id()),
                    meta: None,
                    provider: Some(agent.provider.clone()),
                    working_directory: cwd.map(list::file_uri),
                    config: None,
                },
            )
            .await
            .ok()?;
        Some(SessionConfigState {
            schema: resolved.schema,
            values: resolved.values,
        })
    }

    /// Serves `session/prompt`: a turn started on the host, a steer, or a queued message.
    ///
    /// # Errors
    ///
    /// For a sub-agent or a read-only chat, content the translator does not take, a session
    /// that cannot be opened, `uploadGone`, a turn or message the host rejects, loses or cannot
    /// be sent, and a prompt discarded or withdrawn before it is inserted.
    pub async fn prompt(
        &self,
        params: PromptRequest,
        delivery: Option<PromptDelivery>,
        mut withdrawal: Withdrawal,
    ) -> Reply {
        self.refuse_subagent(&params.session_id.0)?;
        uniji_protocol::prompt::check_prompt(&params.prompt, &list::prompt_capabilities())?;
        let live = self.live(&params.session_id.0).await?;
        let selection = live.held().selection(self.agent(&live).as_ref());
        let (attachments, uploads) = files::attachments(
            &files::locked(&self.uploads),
            &live.session_id,
            &params.prompt,
        )?;
        let mut message = person(params.text_of(), selection);
        message.attachments = (!attachments.is_empty()).then_some(attachments);
        let key = self.mint_id();
        let kind = match (live.running_turn().await, delivery) {
            (None, _) => None,
            (Some(_), Some(PromptDelivery::Steer)) => Some(PendingMessageKind::Steering),
            (Some(_), _) => Some(PendingMessageKind::Queued),
        };
        let action = match kind {
            None => StateAction::ChatTurnStarted(ChatTurnStartedAction {
                turn_id: key.clone(),
                started_at: jiff::Timestamp::now().to_string(),
                message,
                queued_message_id: None,
                meta: None,
            }),
            Some(kind) => StateAction::ChatPendingMessageSet(ChatPendingMessageSetAction {
                kind,
                id: key.clone(),
                message,
            }),
        };
        let mut inserted = live.inserted();
        let queued = kind == Some(PendingMessageKind::Queued);
        let discarded = queued.then(|| live.queue(&key));
        let answer = async {
            let discarded = async {
                if let Some(discarded) = discarded
                    && discarded.await.is_ok()
                {
                    return;
                }
                std::future::pending::<()>().await;
            };
            tokio::pin!(discarded);
            let gone = live.gone();
            tokio::pin!(gone);
            let verdict = self.dispatch_watched(live.chat.clone(), action).await?;
            let refused = async {
                match verdict.await {
                    Ok(Verdict::Rejected(reason)) => return outcome::refused(&reason),
                    Ok(Verdict::Lost) if !live.holds(&key).await => return outcome::lost(),
                    _ => {}
                }
                std::future::pending().await
            };
            tokio::pin!(refused);
            files::locked(&self.uploads).sent(&uploads);
            if kind.is_some()
                && let Some(signal) = withdrawal.queued()
            {
                let _ = signal.send(());
            }
            loop {
                tokio::select! {
                    heard = inserted.recv() => match heard {
                        Ok((heard, entry)) if heard == key => {
                            return serde_json::to_value(PromptResponse::new(fold::minted_message_id(entry)))
                                .map_err(|error| RpcError::internal_error(error.to_string()));
                        }
                        Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => {}
                        Err(broadcast::error::RecvError::Closed) => {
                            return Err(RpcError::unreachable("the AHP host closed the session"));
                        }
                    },
                    () = &mut gone => {
                        return Err(RpcError::unreachable("the AHP host no longer serves the session"));
                    }
                    refusal = &mut refused => return Err(refusal),
                    () = &mut discarded => {
                        return Err(RpcError::request_cancelled("a cancel discarded the queued prompt"));
                    }
                    () = withdrawal.requested() => {
                        if queued {
                            self.remove_queued(&live, &key).await?;
                            return Err(RpcError::request_cancelled("the queued prompt was withdrawn"));
                        }
                        return Err(RpcError::invalid_params("the prompt was withdrawn"));
                    }
                }
            }
        };
        let answered = answer.await;
        live.unqueue(&key);
        answered
    }

    async fn remove_queued(&self, live: &Live, key: &str) -> Result<(), RpcError> {
        self.client()
            .dispatch(
                live.chat.clone(),
                StateAction::ChatPendingMessageRemoved(ChatPendingMessageRemovedAction {
                    kind: PendingMessageKind::Queued,
                    id: key.to_string(),
                }),
            )
            .await
            .map(|_| ())
            .map_err(|error| RpcError::unreachable(error.to_string()))
    }

    /// Serves `session/cancel`, cancelling the running turn or discarding a queued prompt.
    ///
    /// # Errors
    ///
    /// For a sub-agent or a read-only chat, a session that cannot be opened, or `unreachable`
    /// when the cancel cannot be sent. It does not wait for the host to accept it.
    pub async fn cancel(&self, params: CancelSessionNotification) -> Reply {
        self.refuse_subagent(&params.session_id.0)?;
        let live = self.live(&params.session_id.0).await?;
        if let Some((turn_id, started_at)) = live.running_turn().await {
            let duration = started_at
                .parse::<jiff::Timestamp>()
                .ok()
                .and_then(|at| i64::try_from((jiff::Timestamp::now() - at).as_millis()).ok())
                .unwrap_or_default();
            self.client()
                .dispatch(
                    live.chat.clone(),
                    StateAction::ChatTurnCancelled(ChatTurnCancelledAction {
                        turn_id,
                        duration,
                        meta: None,
                    }),
                )
                .await
                .map_err(|error| RpcError::unreachable(error.to_string()))?;
        } else if let Some(key) = live.discard_oldest() {
            self.remove_queued(&live, &key).await?;
        }
        Ok(json!({}))
    }

    /// Serves `_sh.uniji/session/rewind`, truncating the chat on the host.
    ///
    /// # Errors
    ///
    /// For a sub-agent or a read-only chat, a session that cannot be opened, a mode other than
    /// conversation, `noForkPoint` for a prompt the chat cannot be cut before, and a truncation
    /// the host rejects or does not confirm.
    pub async fn rewind(&self, params: RewindRequest) -> Reply {
        self.refuse_subagent(&params.session_id)?;
        let live = self.live(&params.session_id).await?;
        let running = live.transcript.lock().await.running;
        uniji_server::rewind::admit(&params, Some(&list::rewind_capability()), running)?;
        let kept = live.kept_before(&params.message_id).await?;
        let gone = live.gone();
        let verdict = self
            .dispatch_watched(
                live.chat.clone(),
                StateAction::ChatTruncated(ChatTruncatedAction { turn_id: kept }),
            )
            .await?;
        tokio::select! {
            verdict = verdict => match verdict {
                Ok(Verdict::Accepted) => serde_json::to_value(RewindResponse {})
                    .map_err(|error| RpcError::internal_error(error.to_string())),
                Ok(Verdict::Rejected(reason)) => Err(outcome::refused(&reason)),
                Ok(Verdict::Lost) => Err(outcome::lost()),
                Err(_) => Err(RpcError::unreachable("the AHP host did not confirm the rewind")),
            },
            () = gone => Err(RpcError::unreachable("the AHP host no longer serves the session")),
        }
    }

    /// The forks the agent of `session_id` grants.
    ///
    /// # Errors
    ///
    /// When the session cannot be opened.
    pub async fn fork_capability(
        &self,
        session_id: &str,
    ) -> Result<Option<ForkCapability>, RpcError> {
        let live = self.live(session_id).await?;
        Ok(fork::grant(self.agent(&live).as_ref()))
    }

    /// Serves `session/fork` as `createChat` on the session that holds the source chat: a `fork`
    /// source for verbatim history, a `sideChat` source for context. The new chat is a session of
    /// its own under the source's. It runs where its source does, and starts with the source's
    /// values.
    ///
    /// # Errors
    ///
    /// `forkUnsupported` when the agent grants no such fork, `noForkPoint` when the host or the
    /// cut leaves no completed turn to fork after, or when the host cannot be reached.
    pub async fn fork(&self, params: ForkSessionRequest) -> Reply {
        let params = uniji_server::fork::at_cursor(params)?;
        let source = params.session_id.clone();
        self.refuse_subagent(&source)?;
        let live = self.live(&source).await?;
        let grant = fork::grant(self.agent(&live).as_ref());
        uniji_server::fork::admit(&params, grant.as_ref())?;
        let grant =
            grant.ok_or_else(|| RpcError::fork_unsupported(&source, "it grants no fork"))?;
        let uniji = params.uniji();
        let prompt = uniji.prompt.filter(|prompt| !prompt.is_empty());
        let history = fork::carried(&grant, uniji.history.as_ref(), prompt.is_some());
        if let Some(prompt) = &prompt {
            uniji_protocol::prompt::check_prompt(prompt, &list::prompt_capabilities())?;
        }
        let source_cwd = self.session_row(&source).and_then(|row| row.cwd);
        if let Some(cwd) = params.cwd.as_deref()
            && source_cwd.as_deref() != Some(Path::new(cwd))
        {
            return Err(RpcError::invalid_params(
                "an AHP fork runs where its source does",
            ));
        }
        let agent = self.agent(&live);
        let mut started = live.held().clone();
        started.start(agent.as_ref(), &params.config_options);
        let turn_id = live
            .fork_point(uniji.message_id.as_deref(), history == ForkHistory::Context)
            .await?;
        let initial_message = prompt
            .map(|prompt| {
                let selection = started.selection(agent.as_ref());
                let (attachments, uploads) =
                    files::attachments(&files::locked(&self.uploads), &live.session_id, &prompt)?;
                let request = uniji_protocol::prompt::PromptRequest::new(source.clone(), prompt);
                let mut message = person(request.text_of(), selection);
                message.attachments = (!attachments.is_empty()).then_some(attachments);
                Ok::<_, RpcError>((message, uploads))
            })
            .transpose()?;
        let chat = format!("ahp-chat:/{}", self.mint_id());
        let title = self.session_row(&source).map(|row| row.title);
        self.create_chat(CreateChatParams {
            channel: self.owning_session(&source),
            meta: None,
            chat: chat.clone(),
            initial_message: initial_message.as_ref().map(|(message, _)| message.clone()),
            source: Some(fork::source(&history, &live.chat, turn_id)),
            working_directories: None,
            title: title.clone(),
            provider: None,
        })
        .await?;
        if let Some((_, uploads)) = &initial_message {
            files::locked(&self.uploads).sent(uploads);
        }
        locked(&self.workers).entry(chat.clone()).or_insert(Worker {
            kind: Kind::Chat,
            read_only: false,
            provider: live.provider.clone(),
            parent: source,
            title: title.unwrap_or_default(),
            created_at: now_ms(),
            published: None,
        });
        let forked = self.opened_fork(&chat).await?;
        forked.held().choice = started.choice;
        let options = self.reconfigured(&forked).await;
        serde_json::to_value(
            uniji_protocol::session::forked(chat, history)
                .config_options(uniji_server::model_config::present(&options)),
        )
        .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// Asks the host for a chat; a turn it rejects is no fork point.
    async fn create_chat(&self, params: CreateChatParams) -> Result<(), RpcError> {
        match self
            .client()
            .request::<_, serde_json::Value>("createChat", params)
            .await
        {
            Ok(_) => Ok(()),
            Err(ClientError::Rpc(error)) if [INVALID_PARAMS, NOT_FOUND].contains(&error.code) => {
                Err(RpcError::no_fork_point(error.message, None))
            }
            Err(ClientError::Rpc(error)) => Err(RpcError::agent_failed(error.message, None)),
            Err(error) => Err(RpcError::unreachable(error.to_string())),
        }
    }

    /// The fork `chat` followed, or disposed on the host when it cannot be opened.
    async fn opened_fork(&self, chat: &str) -> Result<Arc<Live>, RpcError> {
        match self.live(chat).await {
            Ok(forked) => Ok(forked),
            Err(error) => {
                locked(&self.workers).remove(chat);
                let disposed = self
                    .client()
                    .request::<_, serde_json::Value>(
                        "disposeChat",
                        DisposeChatParams {
                            channel: chat.to_string(),
                            meta: None,
                        },
                    )
                    .await
                    .map_err(|error| RpcError::unreachable(error.to_string()));
                Err(uniji_server::fork::discarded(error, chat, disposed))
            }
        }
    }

    /// The AHP session that holds `session_id`'s chat: itself, or the session a chat hangs under.
    fn owning_session(&self, session_id: &str) -> String {
        let workers = locked(&self.workers);
        let mut owner = session_id.to_string();
        while let Some(worker) = workers.get(&owner) {
            owner.clone_from(&worker.parent);
        }
        owner
    }

    /// Answers an open question with the form the person filled in.
    ///
    /// # Errors
    ///
    /// `INVALID_PARAMS` when the elicitation is not pending, and `unreachable` when the answer
    /// cannot be sent.
    pub async fn respond_elicitation(&self, params: RespondElicitationRequest) -> Reply {
        let elicitation_id = params.elicitation_id.to_string();
        let lives: Vec<Arc<Live>> = self.live.lock().await.values().cloned().collect();
        let Some((live, question)) = lives.into_iter().find_map(|live| {
            live.question(&elicitation_id)
                .map(|question| (live, question))
        }) else {
            return Err(RpcError::invalid_params(format!(
                "elicitation {elicitation_id} is not pending"
            )));
        };
        self.client()
            .dispatch(
                live.chat.clone(),
                StateAction::ChatInputCompleted(question::completion(&question, &params.response)),
            )
            .await
            .map_err(|error| RpcError::unreachable(error.to_string()))?;
        serde_json::to_value(RespondElicitationResponse {})
            .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// Answers an open permission with the option the person chose.
    ///
    /// # Errors
    ///
    /// `INVALID_PARAMS` when the permission is not pending or has no such option, and
    /// `unreachable` when the answer cannot be sent.
    pub async fn respond_permission(&self, params: RespondPermissionRequest) -> Reply {
        let permission_id = params.permission_id.clone();
        let lives: Vec<Arc<Live>> = self.live.lock().await.values().cloned().collect();
        let Some((live, ask)) = lives
            .into_iter()
            .find_map(|live| live.ask(&permission_id).map(|ask| (live, ask)))
        else {
            return Err(RpcError::invalid_params(format!(
                "permission {permission_id} is not pending"
            )));
        };
        let picked = match &params.outcome {
            v2::RequestPermissionOutcome::Selected(selected) => {
                let id = selected.option_id.to_string();
                Some(
                    ask.options
                        .iter()
                        .find(|option| option.id == id)
                        .cloned()
                        .ok_or_else(|| {
                            RpcError::invalid_params(format!(
                                "permission {permission_id} has no option {id}"
                            ))
                        })?,
                )
            }
            _ => None,
        };
        let approved = picked
            .as_ref()
            .is_some_and(|option| option.kind == ConfirmationOptionKind::Approve);
        if let Some(option) = &picked {
            live.answering(&permission_id, &option.id);
        }
        if ask.result {
            self.client()
                .dispatch(
                    live.chat.clone(),
                    StateAction::ChatToolCallResultConfirmed(ChatToolCallResultConfirmedAction {
                        turn_id: ask.turn_id,
                        tool_call_id: ask.tool_call_id,
                        meta: None,
                        approved,
                    }),
                )
                .await
                .map_err(|error| RpcError::unreachable(error.to_string()))?;
            return Ok(json!({}));
        }
        let action = ChatToolCallConfirmedAction {
            turn_id: ask.turn_id,
            tool_call_id: ask.tool_call_id,
            meta: None,
            approved,
            confirmed: approved.then_some(ToolCallConfirmationReason::UserAction),
            reason: (!approved).then_some(ToolCallCancellationReason::Denied),
            edited_tool_input: None,
            user_suggestion: None,
            reason_message: None,
            selected_option_id: picked.map(|option| option.id),
        };
        self.client()
            .dispatch(
                live.chat.clone(),
                StateAction::ChatToolCallConfirmed(action),
            )
            .await
            .map_err(|error| RpcError::unreachable(error.to_string()))?;
        Ok(json!({}))
    }

    /// Dispatches `action` on the session's own channel, subscribed to first.
    async fn on_session(&self, session_id: &str, action: StateAction) -> Result<(), RpcError> {
        self.refuse_worker(session_id)?;
        self.live(session_id).await?;
        self.dispatch_confirmed(session_id.to_string(), action)
            .await
    }

    /// Serves `session/set_title`, renaming the session on the host.
    ///
    /// # Errors
    ///
    /// For a blank or overlong title, a sub-agent or a chat beside the main one, a session that
    /// cannot be opened, or a change the host rejects or does not confirm.
    pub async fn rename(&self, params: SetSessionTitleRequest) -> Reply {
        let title = uniji_server::title::checked(&params.title)?;
        let mut person_titles = self.person_titles.lock().await;
        if let Some(kept) = person_titles.kept(&params) {
            return kept;
        }
        self.on_session(
            &params.session_id.0,
            StateAction::SessionTitleChanged(SessionTitleChangedAction {
                title: title.to_string(),
            }),
        )
        .await?;
        person_titles.record(&params, title);
        uniji_server::title::persisted(title)
    }

    /// Binds the session to this connection, unarchiving it first when the host holds it
    /// archived, and applies its starting values.
    ///
    /// # Errors
    ///
    /// When the session cannot be unarchived or opened, or `unreachable` when the host does not
    /// confirm a starting value. A value the session does not take is left out.
    pub async fn resume(&self, params: ResumeSessionRequest) -> Reply {
        let id = params.session_id.clone();
        let archived = locked(&self.rows).get(&id).is_some_and(|row| {
            SessionStatus::from_bits(row.status).bits() & SessionStatus::IsArchived.bits() != 0
        });
        if archived {
            self.set_archived(&id, false).await?;
        }
        let live = self.live(&id).await?;
        let agent = self.agent(&live);
        for starting in &params.config_options {
            let value = options::plain(&starting.value);
            let target =
                live.held()
                    .choose(agent.as_ref(), &starting.config_id.0, value.clone(), true);
            let taken = match target {
                Ok(Target::Session(key, value)) => self.configure(&live, key, value).await,
                held => held.map(drop),
            };
            match taken {
                Err(error) if error.code == error_code::INVALID_PARAMS => tracing::info!(
                    session_id = %id,
                    option = %starting.config_id.0,
                    %value,
                    %error,
                    "left out a starting value the session does not take"
                ),
                taken => taken?,
            }
        }
        let options = self.reconfigured(&live).await;
        let transcript = live.transcript.lock().await;
        serde_json::to_value(
            ResumeSessionResponse::new()
                .config_options(uniji_server::model_config::present(&options))
                .available_commands(transcript.commands.clone()),
        )
        .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// Sets or clears the session's archived bit on the host.
    ///
    /// # Errors
    ///
    /// For a sub-agent or a chat beside the main one, a session that cannot be opened, or a
    /// change the host rejects or does not confirm.
    pub async fn set_archived(&self, session_id: &str, is_archived: bool) -> Result<(), RpcError> {
        self.on_session(
            session_id,
            StateAction::SessionIsArchivedChanged(SessionIsArchivedChangedAction { is_archived }),
        )
        .await
    }

    /// Serves `_sh.uniji/session/mark_read`, setting the session's read bit on the host.
    ///
    /// # Errors
    ///
    /// For a sub-agent or a chat beside the main one, a session that cannot be opened, or a
    /// change the host rejects or does not confirm.
    pub async fn mark_read(&self, params: MarkReadRequest) -> Reply {
        self.on_session(
            &params.session_id,
            StateAction::SessionIsReadChanged(SessionIsReadChangedAction { is_read: true }),
        )
        .await?;
        serde_json::to_value(MarkReadResponse::default())
            .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// Serves `session/delete`, disposing of the session on the host.
    ///
    /// # Errors
    ///
    /// `INVALID_PARAMS` for a sub-agent or a dispose the host refuses, and `unreachable` when it
    /// cannot be sent.
    pub async fn delete(&self, params: DeleteSessionRequest) -> Reply {
        let session_id = params.session_id.0.to_string();
        let kind = locked(&self.workers)
            .get(&session_id)
            .map(|worker| worker.kind);
        match kind {
            Some(Kind::Subagent) => self.refuse_subagent(&session_id)?,
            Some(Kind::Chat) => {
                self.stop_turn(&session_id).await;
                let disposed = self
                    .client()
                    .request::<_, serde_json::Value>(
                        "disposeChat",
                        DisposeChatParams {
                            channel: session_id.clone(),
                            meta: None,
                        },
                    )
                    .await;
                Self::gone(disposed)?;
                self.chat_removed(&session_id).await;
            }
            None => {
                self.stop_turn(&session_id).await;
                let disposed = self
                    .client()
                    .request::<_, serde_json::Value>(
                        "disposeSession",
                        DisposeSessionParams {
                            channel: session_id.clone(),
                            meta: None,
                        },
                    )
                    .await;
                Self::gone(disposed)?;
                self.log_root(&session_id, RootHeard::Removed);
                self.forget_session(&session_id).await;
                self.removed(&session_id);
            }
        }
        serde_json::to_value(DeleteSessionResponse::new())
            .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// What the host answered a dispose: one naming nothing it has is gone already.
    fn gone(disposed: Result<serde_json::Value, ClientError>) -> Result<(), RpcError> {
        match disposed {
            Ok(_) => Ok(()),
            // why: a session made here that never started is gone once the host drops its draft.
            Err(ClientError::Rpc(error))
                if [SESSION_NOT_FOUND, NOT_FOUND].contains(&error.code) =>
            {
                Ok(())
            }
            Err(ClientError::Rpc(error)) => Err(RpcError::invalid_params(error.message)),
            Err(error) => Err(RpcError::unreachable(error.to_string())),
        }
    }

    fn mint_id(&self) -> String {
        let n = self.minted.fetch_add(1, Ordering::Relaxed);
        format!("uniji-{}-{n}", jiff::Timestamp::now().as_nanosecond())
    }

    pub(crate) fn lists(&self, session_id: &str) -> bool {
        locked(&self.rows).contains_key(session_id)
            || locked(&self.made).contains_key(session_id)
            || locked(&self.workers).contains_key(session_id)
    }

    /// The followed chats listed now: each sub-agent still working or waiting on a person, and
    /// every other chat.
    fn listed_workers(&self) -> Vec<SessionInfo> {
        let held: Vec<(String, Worker)> = locked(&self.workers)
            .iter()
            .map(|(id, worker)| (id.clone(), worker.clone()))
            .collect();
        held.iter()
            .filter(|(_, worker)| {
                worker
                    .published
                    .as_ref()
                    .is_some_and(|state| workers::is_listed(worker, state))
            })
            .filter_map(|(id, _)| self.session_row(id))
            .collect()
    }

    /// Refuses what a sub-agent takes from nobody: a prompt, a cancel or a rewind; AHP grants a
    /// sub-agent no cancel. A chat beside the main one takes them.
    fn refuse_subagent(&self, session_id: &str) -> Result<(), RpcError> {
        let worker = locked(&self.workers).get(session_id).cloned();
        match worker {
            Some(worker) if worker.kind == Kind::Subagent => {
                Err(RpcError::invalid_params(format!(
                    "{session_id} is a sub-agent, which takes no prompt, cancel, rename, archive or delete"
                )))
            }
            Some(worker) if !worker.takes_input() => Err(RpcError::invalid_params(format!(
                "{session_id} is a chat the host marks read-only, which takes no prompt, cancel or rewind"
            ))),
            _ => Ok(()),
        }
    }

    /// Refuses a followed chat what AHP keeps on the session, not the chat: a rename, an archive
    /// or a read mark. `delete` disposes of a chat beside the main one without asking this.
    fn refuse_worker(&self, session_id: &str) -> Result<(), RpcError> {
        let worker = locked(&self.workers).get(session_id).cloned();
        match worker.map(|worker| worker.kind) {
            None => Ok(()),
            Some(Kind::Subagent) => self.refuse_subagent(session_id),
            Some(Kind::Chat) => Err(RpcError::invalid_params(format!(
                "{session_id} is a chat beside its session's main one, which takes no rename, archive or read mark"
            ))),
        }
    }

    pub(crate) fn agents(&self) -> Vec<AgentInfo> {
        locked(&self.agents).clone()
    }

    /// A session made on the host under the agent asked for, or the host's first. A start retried
    /// under its key gets the session already known here, else asks for the same id again.
    ///
    /// # Errors
    ///
    /// `INVALID_PARAMS` for a worktree, a missing `cwd`, no agent, or a session the host refuses;
    /// `cwdUnavailable` for a relative `cwd`; `signedOut` for an agent not signed in to;
    /// `unreachable`, or when the session made cannot be opened.
    pub async fn new_session(&self, params: NewSessionRequest) -> Reply {
        let uniji = params.uniji();
        if uniji.worktree.is_some() {
            return Err(RpcError::invalid_params(
                "the AHP translator maps no worktree; where the host offers a `target` option, set it to `worktree`",
            ));
        }
        let cwd = params
            .cwd
            .clone()
            .or_else(|| self.default_cwd.clone().map(PathBuf::from))
            .ok_or_else(|| RpcError::invalid_params("an AHP session needs a cwd"))?;
        uniji_server::check_cwd(&cwd)?;
        let channel = if let Some(key) = uniji.start_key {
            let id = HEXLOWER.encode(key.to_string().as_bytes());
            let start = Arc::clone(self.starts.lock().await.entry(id.clone()).or_default());
            start
                .get_or_try_init(|| async {
                    if let Some(channel) = self.known_under(&id) {
                        return Ok(channel);
                    }
                    self.create(&params, uniji.adapter, &cwd, &id).await
                })
                .await?
                .clone()
        } else {
            let id = self.mint_id();
            self.create(&params, uniji.adapter, &cwd, &id).await?
        };
        let live = self.live(&channel).await?;
        let options = live.transcript.lock().await.config_options.clone();
        serde_json::to_value(
            NewSessionResponse::new(channel)
                .config_options(uniji_server::model_config::present(&options)),
        )
        .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// A session the host already lists, or that was made here, whose id is `id`, under any agent.
    fn known_under(&self, id: &str) -> Option<String> {
        let suffix = format!(":/{id}");
        let rows = locked(&self.rows);
        let made = locked(&self.made);
        rows.keys()
            .chain(made.keys())
            .find(|channel| channel.ends_with(&suffix))
            .cloned()
    }

    /// Makes the session `<provider>:/<id>` on the host, and answers its channel.
    async fn create(
        &self,
        params: &NewSessionRequest,
        adapter: Option<String>,
        cwd: &Path,
        id: &str,
    ) -> Result<String, RpcError> {
        let provider = match adapter {
            Some(adapter) => adapter,
            None => self
                .agents()
                .first()
                .map(|agent| agent.provider.clone())
                .ok_or_else(|| RpcError::invalid_params("the AHP host offers no agent"))?,
        };
        self.sign_in(Some(&provider)).await;
        self.signed_out(&provider)?;
        let channel = format!("{provider}:/{id}");
        let provider_name = provider.clone();
        let agent = self.agent_named(Some(&provider)).ok();
        let mut held = Held::default();
        let config = held.start(agent.as_ref(), &params.config_options);
        let created: Result<serde_json::Value, _> = self
            .client()
            .request(
                "createSession",
                CreateSessionParams {
                    channel: channel.clone(),
                    meta: None,
                    provider: Some(provider),
                    working_directories: Some(vec![list::file_uri(cwd)]),
                    config: (!config.is_empty()).then_some(config),
                    active_client: None,
                    progress_token: None,
                },
            )
            .await;
        match created {
            Ok(_) => {}
            Err(ClientError::Rpc(error)) if error.code == SESSION_ALREADY_EXISTS => {}
            Err(ClientError::Rpc(error)) => return Err(RpcError::invalid_params(error.message)),
            Err(error) => return Err(RpcError::unreachable(error.to_string())),
        }
        if let Some(summary) = drafts::draft(&channel, &provider_name, cwd) {
            self.drafted(&summary);
        }
        locked(&self.starting).insert(channel.clone(), held.choice);
        Ok(channel)
    }
}

impl Hub {
    /// Serves `_sh.uniji/file/upload`, holding the file until a prompt attaches it.
    ///
    /// # Errors
    ///
    /// `INVALID_PARAMS` for a MIME type that is not `type/subtype` or data that is not base64,
    /// and `tooLarge` past the size an upload may be. The host is not asked.
    pub fn upload(&self, params: UploadFileRequest) -> Reply {
        let bytes = uniji_server::upload::decode_upload(&params, MAX_UPLOAD)?;
        let id = files::locked(&self.uploads).keep(Upload::new(
            params.session_id.clone(),
            params.mime_type.clone(),
            params.data,
        ));
        Ok(uniji_server::upload::uploaded_link(
            &params.name,
            &params.mime_type,
            bytes.len(),
            &id,
        ))
    }

    /// Serves `_sh.uniji/file/fetch` of a file in the browsable root or one a transcript links.
    ///
    /// # Errors
    ///
    /// `INVALID_PARAMS` for a URI this server did not issue or a preview of no size,
    /// `RESOURCE_NOT_FOUND` for a file not held, linked or readable as asked, `tooLarge` past the
    /// size a fetch may be, `noPreview` for a preview it cannot draw, and `unreachable` when the
    /// host cannot be read.
    pub async fn fetch(&self, params: &FetchFileRequest) -> Reply {
        if let Some(path) = uniji_protocol::prompt::file_path(&params.uri) {
            return self.fetch_path(params, &path).await;
        }
        if uniji_protocol::prompt::media_id(&params.uri).is_some() {
            return self.fetch_linked(params).await;
        }
        let held = files::locked(&self.uploads).fetched(&params.uri)?;
        let fetched = fetch_answer(&params.uri, held, params.preview, MAX_UPLOAD)?;
        serde_json::to_value(fetched).map_err(|error| RpcError::internal_error(error.to_string()))
    }
}

fn decoded_session(snapshot: Option<Snapshot>) -> Option<SessionState> {
    match snapshot?.state {
        SnapshotState::Session(session) => Some(*session),
        // The SDK reads a snapshot's type off its URI's scheme, and a host may name a session
        // by its provider's (`claude-acp:/…`), so its state arrives undecoded.
        SnapshotState::Unknown(state) => serde_json::from_value(state).ok(),
        _ => None,
    }
}

/// A root notification about one session.
#[derive(Clone)]
enum RootHeard {
    Listed(Box<SessionSummary>),
    Removed,
    Changed(serde_json::Value),
}

/// `changes` laid over `summary`, a null leaving its field as it was.
fn merged(summary: &SessionSummary, changes: &serde_json::Value) -> Option<SessionSummary> {
    let mut summary = serde_json::to_value(summary).ok()?;
    if let (Some(summary), Some(changes)) = (summary.as_object_mut(), changes.as_object()) {
        summary.extend(
            changes
                .iter()
                .filter(|(_, value)| !value.is_null())
                .map(|(key, value)| (key.clone(), value.clone())),
        );
    }
    serde_json::from_value(summary).ok()
}

fn person(text: String, model: Option<ModelSelection>) -> Message {
    Message {
        text,
        origin: MessageOrigin {
            kind: MessageKind::User,
            extra: serde_json::Map::new(),
        },
        attachments: None,
        model,
        agent: None,
        meta: None,
        extra: serde_json::Map::new(),
    }
}

fn main_chat(session_id: &str, session: &SessionState) -> Result<String, RpcError> {
    session
        .default_chat
        .clone()
        .or_else(|| session.chats.first().map(|chat| chat.resource.clone()))
        .ok_or_else(|| RpcError::internal_error(format!("session {session_id} has no chat")))
}

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}
