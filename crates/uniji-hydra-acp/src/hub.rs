//! The sessions the translator holds, kept current from hydra's frames.

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use tokio::time::Instant;

use agent_client_protocol::v1::schema::{SessionNotification, SessionUpdate};
use serde_json::{Value, json};
use tokio::sync::{Mutex, broadcast, oneshot};
use uniji_protocol::entry::TranscriptReplacedNotification;
use uniji_protocol::entry::{EntryBody, lift_v1, v2};
use uniji_protocol::envelope::{NoDefault, TooLarge, TooLargeOf};
use uniji_protocol::envelope::{RpcError, error_code};
use uniji_protocol::event::Event;
use uniji_protocol::file::{FetchFileRequest, UploadFileRequest};
use uniji_protocol::initialize::{AdvertisedAgent, UpstreamCapability};
use uniji_protocol::permission::{
    PermissionAnswer, PermissionRequestedNotification, RespondPermissionRequest,
};
use uniji_protocol::prompt::{CancelSessionNotification, PromptRequest, PromptResponse, upload_id};
use uniji_protocol::session::{
    ArchiveSessionRequest, CloseSessionRequest, CloseSessionResponse, DeleteSessionRequest,
    DeleteSessionResponse, ForkCapability, ForkSessionRequest, ListSessionsRequest,
    ListSessionsRequestExt, MarkReadRequest, NewSessionRequest, NewSessionResponse,
    OpenSessionRequest, OpenSessionResponse, ResumeSessionRequest, ResumeSessionResponse,
    RewindRequest, SessionState, SetSessionTitleRequest,
};
use uniji_protocol::session_options::SessionConfigOption;
use uniji_protocol::session_options::{
    InitialSessionConfigOption, SessionOptionsRequest, SessionOptionsResponse,
    SetSessionConfigOptionRequest, SetSessionConfigOptionResponse,
};
use uniji_server::asks::AskScope;
use uniji_server::asks::Asks;
use uniji_server::config::Declaration;
use uniji_server::fold::{self, TurnState};
use uniji_server::questions;
use uniji_server::sink::{SessionChange, TranscriptSink};
use uniji_server::state::bound_status;

use uniji_server::backend::{Emitted, Reply, Withdraw, Withdrawal};
use uniji_server::hand_over::HandOvers;
use uniji_server::sender;
use uniji_server::serve::EVENT_BACKLOG;
use uniji_server::submissions::Submissions;
use uniji_server::upload;

use crate::agents;
use crate::archive::Archive;
use crate::fork::{self, Cut};
use crate::list::{self, FULL_PAGE, SessionList};
use crate::rest::path_segment;
use crate::rest::{Refusal, Rest};
use crate::signal;
use uniji_server::time::now_ms;
use uniji_server::transcript::{END_TURN, config_changed};

use crate::transcript::{Attachment, Origin, Rewind, Sink, Transcript, end_turn, fail_turn};
use crate::upstream::{Closed, Failure, Frame, Frames, Hello, Liveness, Pending, Upstream};
use uniji_protocol::backend::BackendLink;
use uniji_server::held::{Upload, Uploads, fetch_answer};
use uniji_server::snapshot::SnapshotHold;
use uniji_server::upstream_link::UpstreamLinkGauge;

/// The most a prompt may be as hydra hears it: hydra echoes a prompt whole,
/// and its echo must fit one 64 MiB message, envelope included.
const MAX_PROMPT: u64 = 60 * 1024 * 1024;

const RECONNECT_FIRST: Duration = Duration::from_millis(100);
const RECONNECT_MOST: Duration = Duration::from_secs(5);
/// hydra's own federation refreshes a peer's list every 5 s; a phone showing
/// busy and awaiting-input wants it sooner.
const POLL_EVERY: Duration = Duration::from_secs(2);
const LATER_THAN_ANY_SEQ: u64 = 9_999_999_999_999;
const FORK_SEED_WAIT: Duration = Duration::from_secs(120);

/// hydra's own codes.
const HYDRA_SESSION_NOT_FOUND: i64 = -32001;
const HYDRA_PERMISSION_DENIED: i64 = -32011;
const HYDRA_ALREADY_ATTACHED: i64 = -32012;

const UPSTREAM_LOST: &str = "The connection to hydra-acp was lost during the turn";

type Held = Arc<Mutex<Transcript>>;

/// A translator for one hydra daemon: the session list, the transcripts it holds
/// and the attachment each open session keeps, served through `uniji-server`'s `Backend`.
pub struct Hub {
    person_titles: uniji_server::title::PersonTitles,
    url: String,
    token: String,
    liveness: Liveness,
    upstream: std::sync::RwLock<Arc<Upstream>>,
    pub(crate) upstream_link: UpstreamLinkGauge,
    hello: Hello,
    sessions: Mutex<HashMap<String, Held>>,
    hand_overs: HandOvers,
    pub(crate) submissions: Submissions<Withdraw>,
    /// Attach requests in flight, by request id: a session's frames ahead of
    /// its attach reply are history, not live traffic.
    attaching: std::sync::Mutex<HashMap<u64, String>>,
    /// Turns a dropped connection was carrying, by session, with when the drop
    /// was noticed: each stays open until a re-attach says whether hydra still
    /// runs it.
    cut_off: std::sync::Mutex<HashMap<String, Instant>>,
    events: broadcast::Sender<Emitted>,
    opening: Mutex<()>,
    rest: Rest,
    list: Mutex<SessionList>,
    archive_changed: Option<ArchiveChanged>,
    prompts: std::sync::Mutex<Prompts>,
    /// hydra's `session/request_permission`s waiting on a Uniji client, by
    /// the permission id Uniji names them with.
    permissions: Asks<Asking, v2::RequestPermissionOutcome>,
    permissions_asked: AtomicU64,
    roster: Mutex<agents::Roster>,
    /// Requests whose reply the pump adopts before it resolves, by request id.
    awaiting: std::sync::Mutex<HashMap<u64, Awaiting>>,
    /// What a session declared when created, by [`preview_key`].
    previews: Mutex<HashMap<String, Vec<SessionConfigOption>>>,
    /// Where a session this hub made runs, known before hydra's list carries it.
    made_in: std::sync::Mutex<HashMap<String, PathBuf>>,
    /// One throwaway session at a time, so a repeated preview finds the record.
    previewing: Mutex<()>,
    /// `GET /v1/config`'s `defaultCwd`, when absolute.
    default_cwd: std::sync::Mutex<Option<String>>,
    uploads: std::sync::Mutex<Uploads>,
}

enum Awaiting {
    Created,
    Configured(String),
    Steered {
        session_id: String,
        prompt: Vec<v2::ContentBlock>,
        sent: Value,
        /// Taken by the turn hydra opens for a steer it amends with.
        accepted: Option<oneshot::Sender<Result<String, RpcError>>>,
    },
    Rewound {
        session_id: String,
        keep_through: Option<String>,
    },
}

struct Asking {
    request: Value,
    tool_call_id: Option<String>,
    asked: PermissionRequestedNotification,
}

/// The prompts this translator sent, from `session/prompt` to their turn's end.
#[derive(Default)]
struct Prompts {
    /// By session, oldest first, until `prompt_queue/added` names them.
    unnamed: HashMap<String, VecDeque<Asked>>,
    /// By hydra's `messageId`, until `prompt_queue/removed`.
    named: HashMap<String, Asked>,
    /// `session/prompt` requests by id: hydra answers each at its turn's end.
    turns: HashMap<u64, String>,
}

struct Asked {
    /// `None` for a steer hydra queued as a turn of its own, which answers no
    /// `session/prompt`.
    request: Option<u64>,
    prompt: Vec<v2::ContentBlock>,
    sender: Option<uniji_server::sender::Sender>,
    /// `prompt` as hydra heard it, which is what `prompt_queue/added` echoes.
    sent: Value,
    accepted: oneshot::Sender<Result<String, RpcError>>,
    /// Sent on a connection since dropped: hydra echoes it here as another
    /// client's prompt, so its start records nothing of its own.
    echoed: bool,
    /// Withdrawn before `prompt_queue/added` named it.
    withdrawn: bool,
    /// A `session/cancel` asked for it to be withdrawn: started first, its turn is stopped.
    cancelled: bool,
    /// Fired by `prompt_queue/added`, so the serve loop answers what follows.
    queued: Option<oneshot::Sender<()>>,
}

impl Prompts {
    /// The connection that sent every prompt here is gone. A named one is
    /// still queued in hydra and keeps waiting to start; an unnamed one may
    /// never have arrived, and no request of the old connection is answered.
    fn orphan(&mut self) {
        self.unnamed.clear();
        self.turns.clear();
        for asked in self.named.values_mut() {
            asked.request = None;
            asked.echoed = true;
        }
    }

    /// Marks the session's oldest prompt not yet started as cancelled, answering its request.
    fn cancel_unstarted(&mut self, session_id: &str) -> Option<u64> {
        let turns = &self.turns;
        let oldest = self
            .unnamed
            .get_mut(session_id)
            .into_iter()
            .flatten()
            .chain(self.named.values_mut())
            .filter(|asked| !asked.cancelled)
            .filter_map(|asked| Some((asked.request?, asked)))
            .filter(|(request, _)| turns.get(request).is_some_and(|of| of == session_id))
            .min_by_key(|(request, _)| *request);
        let (request, asked) = oldest?;
        asked.cancelled = true;
        Some(request)
    }

    /// A prompt hydra answered before starting it, which it does when it
    /// refuses one outright.
    fn take_unstarted(&mut self, request: u64) -> Option<Asked> {
        for queue in self.unnamed.values_mut() {
            if let Some(at) = queue
                .iter()
                .position(|asked| asked.request == Some(request))
            {
                return queue.remove(at);
            }
        }
        let named = self
            .named
            .iter()
            .find_map(|(id, asked)| (asked.request == Some(request)).then(|| id.clone()))?;
        self.named.remove(&named)
    }
}

/// Per session, what the fold carries from one frame to the next.
#[derive(Default)]
struct Fold {
    turn: TurnState,
    /// The prompt being read since `prompt_received`, until the agent answers.
    prompt: Option<Prompt>,
}

impl Fold {
    fn received(update: &Value) -> Self {
        Self {
            prompt: Some(Prompt {
                sender: hydra_sender(update),
                ..Prompt::default()
            }),
            ..Self::default()
        }
    }
}

#[derive(Default)]
struct Prompt {
    message_id: Option<String>,
    entry_id: Option<uniji_protocol::entry::EntryId>,
    /// hydra's `sentBy` on `prompt_received`, which the prompt's record carries.
    sender: Option<uniji_server::sender::Sender>,
}

/// Told the whole archive record on each change.
pub type ArchiveChanged = Arc<dyn Fn(String) + Send + Sync>;

/// The record of which sessions Uniji closed, kept by whoever embeds the
/// translator: `record` to start from, `changed` told the whole record on each
/// change.
pub struct Archived {
    /// The record an earlier run kept, if any.
    pub record: Option<String>,
    /// Called with the whole record on each change.
    pub changed: ArchiveChanged,
}

impl std::fmt::Debug for Hub {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Hub")
            .field("url", &self.url)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for Archived {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Archived")
            .field("record", &self.record)
            .finish_non_exhaustive()
    }
}

impl Hub {
    /// Connects to the hydra daemon at `url` with its token, at the default liveness and
    /// with no archive.
    ///
    /// # Errors
    ///
    /// When hydra is out of reach, refuses the token, or is older than
    /// `MINIMUM_VERSION`.
    pub async fn connect(url: &str, token: &str) -> anyhow::Result<Arc<Self>> {
        Self::connect_with(url, token, Liveness::default()).await
    }

    /// [`Hub::connect`], telling a dead hydra from a quiet one by `liveness`.
    ///
    /// # Errors
    ///
    /// As [`Hub::connect`].
    pub async fn connect_with(
        url: &str,
        token: &str,
        liveness: Liveness,
    ) -> anyhow::Result<Arc<Self>> {
        Self::connect_archived(url, token, liveness, None).await
    }

    /// [`Hub::connect_with`], starting from the record `archived` holds and keeping it.
    ///
    /// # Errors
    ///
    /// As [`Hub::connect`].
    pub async fn connect_archived(
        url: &str,
        token: &str,
        liveness: Liveness,
        archived: Option<Archived>,
    ) -> anyhow::Result<Arc<Self>> {
        let (archive, archive_changed) = match archived {
            Some(Archived { record, changed }) => (
                record.as_deref().map(starting_archive).unwrap_or_default(),
                Some(changed),
            ),
            None => (Archive::default(), None),
        };
        let rest = Rest::new(url, token)?;
        let (upstream, frames, hello) = Upstream::connect(url, token, liveness).await?;
        let (events, _) = broadcast::channel(EVENT_BACKLOG);
        let list = SessionList::with_archive(archive)
            .rewinding(hello.rewinds)
            .forking(fork::grant(hello.fork));
        let hub = Arc::new(Self {
            person_titles: uniji_server::title::PersonTitles::default(),
            url: url.to_string(),
            token: token.to_string(),
            liveness,
            upstream: std::sync::RwLock::new(upstream),
            upstream_link: UpstreamLinkGauge::default(),
            hello,
            sessions: Mutex::new(HashMap::new()),
            hand_overs: HandOvers::default(),
            submissions: Submissions::remembering(),
            attaching: std::sync::Mutex::new(HashMap::new()),
            cut_off: std::sync::Mutex::new(HashMap::new()),
            events,
            opening: Mutex::new(()),
            rest,
            list: Mutex::new(list),
            archive_changed,
            prompts: std::sync::Mutex::new(Prompts::default()),
            permissions: Asks::default(),
            permissions_asked: AtomicU64::new(0),
            roster: Mutex::new(agents::Roster::default()),
            awaiting: std::sync::Mutex::new(HashMap::new()),
            previews: Mutex::new(HashMap::new()),
            made_in: std::sync::Mutex::new(HashMap::new()),
            previewing: Mutex::new(()),
            default_cwd: std::sync::Mutex::default(),
            uploads: std::sync::Mutex::new(Uploads::default()),
        });
        tokio::spawn(pump(Arc::downgrade(&hub), frames));
        if let Err(error) = hub.reread_sessions().await {
            tracing::warn!("reading hydra's session list: {error:#}");
        }
        tokio::spawn(poll(Arc::downgrade(&hub)));
        tokio::spawn(poll_signals(Arc::downgrade(&hub)));
        Ok(hub)
    }

    /// One `GET /v1/sessions` from the cursor the last one returned, its
    /// changes sent on the `sessions` stream.
    ///
    /// # Errors
    ///
    /// When hydra's session listing cannot be read.
    pub async fn poll_sessions(&self) -> anyhow::Result<()> {
        let mut list = self.list.lock().await;
        let page = self.rest.get(&list.query()).await?;
        let merged = list.merge(&page);
        self.publish(&mut list, merged);
        Ok(())
    }

    /// hydra drops the cause of a close, so a session's own `archive` is read
    /// back from its last turn.
    pub async fn read_signals(&self) {
        let unread = self.list.lock().await.take_unread_turns();
        for (id, ended) in unread {
            let path = format!(
                "/v1/sessions/{}/history/page?beforeSeq={LATER_THAN_ANY_SEQ}&turns=1",
                path_segment(&id)
            );
            match self.rest.get(&path).await {
                Ok(page) => {
                    if let Some(signal_at) = signal::archive_signal(&page) {
                        self.with_list(|list| list.signalled_archive(&id, ended, signal_at))
                            .await;
                    }
                }
                Err(error) => {
                    tracing::warn!(session_id = %id, "reading a last turn: {error:#}");
                    self.list.lock().await.unread(&id, ended);
                }
            }
        }
    }

    /// Read afresh at each handshake, since an agent's install state moves
    /// while hydra runs; an unreadable list keeps the last one read.
    pub async fn adapters(&self) -> Vec<AdvertisedAgent> {
        self.roster().await.advertised
    }

    async fn roster(&self) -> agents::Roster {
        let mut roster = self.roster.lock().await;
        match self.read_roster().await {
            Ok(read) => *roster = read,
            Err(error) => tracing::warn!("reading hydra's agents: {error:#}"),
        }
        roster.clone()
    }

    async fn read_roster(&self) -> anyhow::Result<agents::Roster> {
        let listed = self.rest.get("/v1/agents").await?;
        let default_agent = match self.rest.get("/v1/config").await {
            Ok(config) => {
                *self.lock_default_cwd() = absolute_text(&config, "defaultCwd");
                config
                    .get("defaultAgent")
                    .and_then(Value::as_str)
                    .map(ToString::to_string)
            }
            Err(error) => {
                tracing::debug!("no default agent from hydra's config: {error:#}");
                None
            }
        };
        let in_use = self.list.lock().await.adapters();
        Ok(agents::adapters(listed, default_agent.as_deref(), &in_use)?)
    }

    /// One cursorless `GET /v1/sessions`, replacing the held list.
    ///
    /// # Errors
    ///
    /// When hydra's session listing cannot be read.
    pub async fn reread_sessions(&self) -> anyhow::Result<()> {
        let mut list = self.list.lock().await;
        let page = self.rest.get(FULL_PAGE).await?;
        let replaced = list.replace(&page)?;
        self.publish(&mut list, replaced);
        Ok(())
    }

    /// A record the embedder heard from elsewhere, such as another device; one
    /// that does not parse leaves the held record as it was.
    pub async fn archive_arrived(&self, record: &str) {
        match Archive::parse(record) {
            Ok(arrived) => {
                let mut list = self.list.lock().await;
                let merged = list.merge_archive(arrived);
                self.publish(&mut list, merged);
            }
            Err(error) => tracing::warn!("ignoring an archive record: {error:#}"),
        }
    }

    /// Every change to the list goes out through here, so that the embedder
    /// hears each change to the archive with it.
    fn publish(&self, list: &mut SessionList, events: Vec<Emitted>) {
        for event in events {
            let _ = self.events.send(event);
        }
        if let (Some(record), Some(changed)) = (list.take_archive_change(), &self.archive_changed) {
            changed(record);
        }
    }

    async fn with_list(&self, change: impl FnOnce(&mut SessionList) -> Vec<Emitted>) {
        let mut list = self.list.lock().await;
        let events = change(&mut list);
        self.publish(&mut list, events);
    }

    async fn vouch(
        &self,
        named: Option<String>,
    ) -> Result<Option<uniji_server::sender::Sender>, RpcError> {
        let Some(id) = named else { return Ok(None) };
        let listed = self.list.lock().await.title_of(&id);
        sender::vouch(id, listed).map(Some)
    }

    /// A session made since the last poll is not a row yet, so an id is refused as unknown only
    /// once hydra's list has been read again.
    /// Read from the attachment the resume holds, never reattaching: hydra's polled list may not
    /// hold a session attached since its last poll, nor the turn the attachment already knows of.
    ///
    /// # Errors
    ///
    /// `unknown_session` when no resume holds the session.
    pub async fn current_state(
        &self,
        id: &str,
    ) -> Result<uniji_server::backend::History, RpcError> {
        let held = self.sessions.lock().await.get(id).cloned();
        let transcript = held.ok_or_else(|| RpcError::unknown_session(id))?;
        let transcript = transcript.lock().await;
        let blocking = self
            .permissions
            .holds(AskScope::Turn, |asking| asking.asked.session_id == id);
        let status = bound_status(blocking, transcript.running);
        Ok((
            uniji_server::replay::state(&id.to_string(), &status, None),
            0,
        ))
    }

    /// Whether `id` names a session hydra lists or Uniji closed, polling hydra once
    /// before refusing it.
    ///
    /// # Errors
    ///
    /// `unknown_session` for neither, or `unreachable` when the poll fails.
    pub async fn known_session(&self, id: &str) -> Result<(), RpcError> {
        if self.list.lock().await.closed(id).is_some() {
            return Ok(());
        }
        self.poll_sessions()
            .await
            .map_err(|error| RpcError::unreachable(format!("{error:#}")))?;
        match self.list.lock().await.closed(id) {
            Some(_) => Ok(()),
            None => Err(RpcError::unknown_session(id)),
        }
    }

    /// Serves `session/list` from the held list, re-read first when the request asks.
    ///
    /// # Errors
    ///
    /// The `RpcError` the client is answered with.
    pub async fn list_sessions(&self, params: ListSessionsRequest) -> Reply {
        uniji_server::check_list_sessions(&params)?;
        if params.uniji().rereads()
            && let Err(error) = self.reread_sessions().await
        {
            tracing::warn!("re-reading hydra's session list: {error:#}");
        }
        let listed = self.list.lock().await.listed(&params);
        serde_json::to_value(listed).map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// The working directory hydra names for new sessions, once read.
    pub fn default_cwd(&self) -> Option<String> {
        self.lock_default_cwd().clone()
    }

    fn lock_made_in(&self) -> std::sync::MutexGuard<'_, HashMap<String, PathBuf>> {
        self.made_in
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn lock_default_cwd(&self) -> std::sync::MutexGuard<'_, Option<String>> {
        self.default_cwd
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The daemon this translator fronts, as `initialize` advertises it.
    pub fn upstream_capability(&self) -> UpstreamCapability {
        UpstreamCapability {
            name: self.hello.name.clone().unwrap_or_else(|| "hydra".into()),
            version: self.hello.version.clone(),
            hostname: None,
        }
    }

    /// Subscribes to what the hub emits for its clients.
    pub fn events(&self) -> broadcast::Receiver<Emitted> {
        self.events.subscribe()
    }

    fn upstream(&self) -> Arc<Upstream> {
        Arc::clone(
            &self
                .upstream
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }

    fn pending_permissions(&self, session_id: &str) -> Vec<PermissionRequestedNotification> {
        self.permissions
            .waiting(|asking| (asking.asked.session_id == session_id).then(|| asking.asked.clone()))
    }

    /// What `session_id` holds pending, read without asking hydra anything.
    pub(crate) fn pending_questions(&self, session_id: &str) -> questions::Pending {
        questions::Pending {
            permissions: self.pending_permissions(session_id),
            elicitations: Vec::new(),
        }
    }

    /// hydra asks every attached client, and the request is raised as the session's question.
    async fn permission_asked(
        &self,
        request: Value,
        params: &Value,
        folds: &mut HashMap<String, Fold>,
    ) {
        let Some(session_id) = params.get("sessionId").and_then(Value::as_str) else {
            return;
        };
        let Some(transcript) = self.sessions.lock().await.get(session_id).cloned() else {
            return;
        };
        let options: Vec<v2::PermissionOption> = params
            .get("options")
            .and_then(|options| lift_v1(options).ok())
            .unwrap_or_default();
        if !uniji_server::permission::raisable(&options) {
            let _ = self.upstream().fail(
                request,
                error_code::INVALID_PARAMS,
                "a permission request must offer at least one option",
            );
            return;
        }
        let asked_so_far = self.permissions_asked.fetch_add(1, Ordering::Relaxed) + 1;
        let tool_call = params.get("toolCall");
        let tool_call_id = tool_call
            .and_then(|call| call.get("toolCallId"))
            .and_then(Value::as_str)
            .map(ToString::to_string);
        let subject = tool_call.and_then(|call| {
            let mut linked = self.link_agent_media(session_id, json!({"update": call}));
            serde_json::from_value(linked["update"].take()).ok()
        });
        let dir = self.agent_dir(session_id).await;
        let asked = PermissionRequestedNotification {
            session_id: session_id.to_string(),
            permission_id: uniji_server::question_id::of(
                session_id,
                &format!("hydra-permission-{asked_so_far}"),
            ),
            title: tool_call
                .and_then(|call| call.get("title"))
                .and_then(Value::as_str)
                .unwrap_or("Permission requested")
                .to_string(),
            description: None,
            subject: subject.map(|call| uniji_server::permission::subject(call, dir.as_deref())),
            options,
            meta: params.get("_meta").and_then(Value::as_object).cloned(),
        };
        let scope = AskScope::arriving(transcript.lock().await.running);
        let sink = Sink {
            session_id,
            transcript: &transcript,
            events: &self.events,
            origin: Origin::default(),
        };
        let fold = folds.entry(session_id.to_string()).or_default();
        if uniji_server::permission::subject_call(asked.subject.as_ref()).is_some() {
            fold.prompt = None;
        }
        uniji_server::permission::raise(&sink, &self.events, &asked, &mut fold.turn, || {
            self.permissions.hold(
                &asked.permission_id,
                Asking {
                    request,
                    tool_call_id,
                    asked: asked.clone(),
                },
                scope,
            );
        })
        .await;
    }

    /// Answers the hydra permission request a client responds to.
    ///
    /// # Errors
    ///
    /// The `RpcError` the client is answered with.
    pub async fn respond_permission(&self, params: RespondPermissionRequest) -> Reply {
        let outcome = match params.answer()? {
            PermissionAnswer::Selected(option_id) => uniji_server::permission::selected(&option_id),
            PermissionAnswer::Dismissed => uniji_server::permission::cancelled(),
        };
        let id = &params.permission_id;
        let settled = self.permissions.settle(id, |asking| {
            if let v2::RequestPermissionOutcome::Selected(picked) = &outcome {
                let mut offered = asking.asked.options.iter();
                if !offered.any(|option| option.option_id == picked.option_id) {
                    return Err(RpcError::invalid_params(format!(
                        "option {} was not offered",
                        picked.option_id
                    )));
                }
            }
            self.upstream()
                .answer(asking.request.clone(), json!({"outcome": outcome}))
                .map_err(|error| RpcError::unreachable(format!("{error:#}")))?;
            uniji_server::permission::announce(&self.events, &asking.asked, &outcome);
            Ok(outcome)
        })?;
        let Some((asking, outcome)) = settled else {
            let resolution = self.permissions.resolution(id);
            return Err(RpcError::unknown_permission(id, resolution.as_ref()));
        };
        self.permission_decided(&asking.asked, &outcome).await;
        Ok(json!({}))
    }

    /// Another of hydra's clients answered first: hydra's `permission_resolved`
    /// names the tool call, and the ask is withdrawn here.
    async fn permission_withdrawn(&self, session_id: &str, update: &Value) {
        let tool_call_id = update.get("toolCallId").and_then(Value::as_str);
        let Some(id) = self.permissions.find(|asking| {
            asking.asked.session_id == session_id && asking.tool_call_id.as_deref() == tool_call_id
        }) else {
            return;
        };
        let outcome = match update.pointer("/outcome/kind").and_then(Value::as_str) {
            Some("selected") => update
                .pointer("/outcome/optionId")
                .and_then(Value::as_str)
                .map_or_else(
                    uniji_server::permission::cancelled,
                    uniji_server::permission::selected,
                ),
            _ => uniji_server::permission::cancelled(),
        };
        let settled = self.permissions.settle(&id, |asking| {
            uniji_server::permission::announce(&self.events, &asking.asked, &outcome);
            Ok::<_, std::convert::Infallible>(outcome.clone())
        });
        if let Ok(Some((asking, outcome))) = settled {
            self.permission_decided(&asking.asked, &outcome).await;
        }
    }

    async fn permission_decided(
        &self,
        asked: &PermissionRequestedNotification,
        outcome: &v2::RequestPermissionOutcome,
    ) {
        let Some(transcript) = self.sessions.lock().await.get(&asked.session_id).cloned() else {
            return;
        };
        let sink = Sink {
            session_id: &asked.session_id,
            transcript: &transcript,
            events: &self.events,
            origin: Origin::default(),
        };
        uniji_server::permission::decide(&sink, asked, outcome).await;
    }

    /// Opens a session for a connection, attaching to it on hydra; `hold` keeps the
    /// snapshot the reply is built from.
    ///
    /// # Errors
    ///
    /// The `RpcError` the client is answered with.
    pub async fn open_session(&self, params: OpenSessionRequest, hold: &SnapshotHold) -> Reply {
        let id = params.session_id;
        let transcript = self.attached(&id).await?;
        let cold = self.list.lock().await.cold(&id);
        let transcript = transcript.lock().await;
        hold.begin();
        let pending_permissions = self.pending_permissions(&id);
        let blocking = self.permissions.holds(AskScope::Turn, |asking| {
            asking.asked.session_id == id.as_str()
        });
        let status = match bound_status(blocking, transcript.running) {
            SessionState::Idle if cold => SessionState::Asleep,
            status => status,
        };
        let opened = OpenSessionResponse {
            cursors: Vec::new(),
            session_id: id,
            transcript: transcript.entries().to_vec(),
            pending_permissions,
            pending_elicitations: Vec::new(),
            state: status,
            seq: transcript.seq(),
            config_options: uniji_server::model_config::present(&transcript.config_options),
            available_commands: transcript.commands.clone(),
            prompt_suggestions: Vec::new(),
            earlier: None,
        };
        serde_json::to_value(opened).map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// Read-only on a session hydra lists cold, or Uniji closed, so that
    /// opening it does not resurrect its agent.
    async fn attached(&self, id: &str) -> Result<Held, RpcError> {
        let wanted = if self.list.lock().await.dormant(id) {
            Attachment::Viewer
        } else {
            Attachment::Live
        };
        self.attached_as(id, wanted).await
    }

    /// A prompt on a closed session resumes it first, as the Uniji protocol has it.
    async fn live(&self, id: &str) -> Result<Held, RpcError> {
        let was_dormant = self.list.lock().await.dormant(id);
        let transcript = self.attached_as(id, Attachment::Live).await?;
        if was_dormant {
            self.with_list(|list| list.reopen(id)).await;
            self.refresh_list("a resume").await;
        }
        Ok(transcript)
    }

    async fn attached_as(&self, id: &str, wanted: Attachment) -> Result<Held, RpcError> {
        let _opening = self.opening.lock().await;
        let held = self.sessions.lock().await.get(id).cloned();
        let Some(transcript) = held else {
            return self.attach_new(id, wanted).await;
        };
        let current = transcript.lock().await.own.attachment;
        if current == Attachment::None
            || (current, wanted) == (Attachment::Viewer, Attachment::Live)
        {
            self.attach(id, &transcript, wanted).await?;
        }
        Ok(transcript)
    }

    async fn attach_new(&self, id: &str, wanted: Attachment) -> Result<Held, RpcError> {
        let transcript = Held::default();
        self.sessions
            .lock()
            .await
            .insert(id.to_string(), Arc::clone(&transcript));
        if let Err(error) = self.attach(id, &transcript, wanted).await {
            self.sessions.lock().await.remove(id);
            return Err(error);
        }
        Ok(transcript)
    }

    /// Attaches from the hydra frame the session's newest Uniji `seq` was
    /// minted from, or from the start when no frame minted one.
    async fn attach(
        &self,
        id: &str,
        transcript: &Held,
        wanted: Attachment,
    ) -> Result<(), RpcError> {
        let after = {
            let held = transcript.lock().await;
            held.upstream_seq_at(held.seq())
        };
        let mut params = json!({
            "sessionId": id,
            "historyPolicy": "full",
            "clientInfo": {"name": "uniji-hydra", "version": env!("CARGO_PKG_VERSION")},
        });
        if let Some(after) = after {
            params["historyPolicy"] = json!("after_message");
            params["afterSeq"] = json!(after);
        }
        if wanted == Attachment::Viewer {
            params["_meta"] = json!({"hydra-acp": {"readonly": true}});
        }
        let pending = {
            let mut attaching = self
                .attaching
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let pending = self
                .upstream()
                .start("session/attach", params)
                .map_err(|error| RpcError::unreachable(format!("{error:#}")))?;
            attaching.insert(pending.id, id.to_string());
            pending
        };
        let attached = pending
            .answer()
            .await
            .map_err(|error| refusal(id, &error))?;
        if after.is_some() && attached.get("historyPolicy") == Some(&json!("full")) {
            tracing::info!(session_id = %id, "hydra no longer holds the resume point; it replayed everything");
        }
        transcript.lock().await.own.attachment = wanted;
        Ok(())
    }

    async fn refresh_list(&self, after: &str) {
        if let Err(error) = self.poll_sessions().await {
            tracing::warn!("reading hydra's session list after {after}: {error:#}");
        }
    }

    /// hydra's close stops the agent and leaves the session cold and listed; a session
    /// already dormant has no agent to stop, and hydra refuses a close on the read-only
    /// attachment it is opened with.
    ///
    /// # Errors
    ///
    /// The `RpcError` the client is answered with.
    pub async fn close(&self, params: CloseSessionRequest) -> Reply {
        let id = params.session_id;
        let dormant = self.list.lock().await.dormant(&id.0);
        if !dormant && let Err(error) = self.stop(&id.0).await {
            tracing::warn!(session = %id, %error, "hydra did not stop the agent; closing anyway");
            self.detach(&id.0).await;
        }
        serde_json::to_value(CloseSessionResponse::new())
            .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// A close that also files the session in Uniji's own record, since hydra keeps no archive.
    ///
    /// # Errors
    ///
    /// The `RpcError` the client is answered with.
    pub async fn archive(&self, params: ArchiveSessionRequest) -> Reply {
        let id = params.session_id;
        let (closed, cold) = {
            let list = self.list.lock().await;
            (list.closed(&id.0) == Some(true), list.cold(&id.0))
        };
        if !closed {
            if !cold {
                self.stop(&id.0).await?;
            }
            self.with_list(|list| list.close(&id.0, now_ms())).await;
        }
        self.lock_uploads().forget_session(&id.0);
        serde_json::to_value(CloseSessionResponse::new())
            .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    async fn stop(&self, id: &str) -> Result<(), RpcError> {
        self.upstream()
            .start("session/close", json!({"sessionId": id}))
            .map_err(|error| RpcError::unreachable(format!("{error:#}")))?
            .answer()
            .await
            .map_err(|error| refusal(id, &error))?;
        self.detach(id).await;
        self.refresh_list("a close").await;
        Ok(())
    }

    /// Out of the archive without starting the agent; the next prompt starts it.
    ///
    /// # Errors
    ///
    /// The `RpcError` the client is answered with.
    pub async fn resume(&self, params: ResumeSessionRequest) -> Reply {
        let id = &params.session_id;
        let transcript = self.attached(id).await?;
        self.with_list(|list| list.reopen(id)).await;
        self.take_starting_values(id, &params.config_options).await;
        let held = transcript.lock().await;
        serde_json::to_value(
            ResumeSessionResponse::new()
                .config_options(uniji_server::model_config::present(&held.config_options))
                .available_commands(held.commands.clone()),
        )
        .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// hydra attaches the creator itself, so the session is held live with no
    /// `session/attach`.
    ///
    /// # Errors
    ///
    /// The `RpcError` the client is answered with.
    pub async fn new_session(&self, params: NewSessionRequest) -> Reply {
        let uniji = params.uniji();
        let (agent_id, cwd) = self
            .target(uniji.adapter.as_deref(), params.cwd.as_deref())
            .await?;
        // The translator answers no `elicitation/create`, so an agent offered forms
        // would ask questions hydra cancels.
        let mut asked =
            json!({"agentId": agent_id, "interactive": true, "elicitationForms": false});
        if uniji.worktree.is_some() {
            asked["workspace"] = json!({
                "label": uniji_server::worktree::new_branch(),
                "required": true,
            });
        }
        let created = self
            .ask_awaiting(
                "",
                "session/new",
                json!({"cwd": cwd, "mcpServers": [], "_meta": {"hydra-acp": asked}}),
                Awaiting::Created,
            )
            .await
            .map_err(|error| not_created(&cwd, error))?;
        let id = created
            .get("sessionId")
            .and_then(Value::as_str)
            .ok_or_else(|| RpcError::internal_error("hydra's session/new named no session"))?
            .to_string();
        self.lock_made_in()
            .entry(id.clone())
            .or_insert_with(|| PathBuf::from(&cwd));
        self.with_list(|list| list.record(&id)).await;
        let transcript = self
            .sessions
            .lock()
            .await
            .get(&id)
            .cloned()
            .ok_or_else(|| RpcError::internal_error("the new session was not held"))?;
        self.refresh_list("a new session").await;
        let declared = transcript.lock().await.config_options.clone();
        self.record_preview(&agent_id, &cwd, &[], declared).await;
        self.take_starting_values(&id, &params.config_options).await;
        let held = transcript.lock().await;
        if !params.config_options.is_empty() {
            self.record_preview(
                &agent_id,
                &cwd,
                &params.config_options,
                held.config_options.clone(),
            )
            .await;
        }
        serde_json::to_value(
            NewSessionResponse::new(id)
                .config_options(uniji_server::model_config::present(&held.config_options))
                .available_commands(held.commands.clone()),
        )
        .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// The configuration options a session, or a new one's agent, offers.
    ///
    /// # Errors
    ///
    /// The `RpcError` the client is answered with.
    pub async fn session_options(&self, params: SessionOptionsRequest) -> Reply {
        let uniji = params.uniji();
        let (agent_id, cwd) = self
            .target(uniji.adapter.as_deref(), params.cwd.as_deref())
            .await?;
        let _previewing = self.previewing.lock().await;
        let key = preview_key(&agent_id, &cwd, &uniji.config_options);
        let recorded = self.previews.lock().await.get(&key).cloned();
        let config_options = if let Some(options) = recorded {
            options
        } else {
            let options = tokio::spawn(throwaway_preview(
                self.upstream(),
                agent_id,
                cwd,
                uniji.config_options,
            ))
            .await
            .map_err(|error| RpcError::internal_error(error.to_string()))??;
            self.previews.lock().await.insert(key, options.clone());
            options
        };
        serde_json::to_value(
            SessionOptionsResponse::new()
                .config_options(uniji_server::model_config::present(&config_options)),
        )
        .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    async fn record_preview(
        &self,
        agent_id: &str,
        cwd: &str,
        config: &[InitialSessionConfigOption],
        options: Vec<SessionConfigOption>,
    ) {
        self.previews
            .lock()
            .await
            .insert(preview_key(agent_id, cwd, config), options);
    }

    async fn target(
        &self,
        adapter: Option<&str>,
        cwd: Option<&Path>,
    ) -> Result<(String, String), RpcError> {
        let agent_id = match adapter {
            Some(name) => {
                let roster = self.roster().await;
                if roster.advertised.iter().any(|adapter| adapter.name == name) {
                    name.to_string()
                } else if let Some(remedy) = roster.remedy(name) {
                    return Err(RpcError::cannot_run(
                        name,
                        format!("{name} cannot run: {remedy}"),
                        Some(&remedy),
                    ));
                } else {
                    let available: Vec<String> = roster
                        .advertised
                        .iter()
                        .map(|adapter| adapter.name.clone())
                        .collect();
                    return Err(RpcError::unknown_agent(
                        name,
                        format!("{name} is not one of hydra's agents"),
                        Some(&available),
                    ));
                }
            }
            None => self.config_text("defaultAgent").await.ok_or_else(|| {
                RpcError::no_default(NoDefault::Agent, "hydra names no default agent")
            })?,
        };
        let cwd = match cwd {
            Some(cwd) => {
                uniji_server::check_cwd(cwd)?;
                cwd.to_string_lossy().into_owned()
            }
            None => self.default_directory().await?,
        };
        Ok((agent_id, cwd))
    }

    async fn default_directory(&self) -> Result<String, RpcError> {
        let named = self.config_text("defaultCwd").await.ok_or_else(|| {
            RpcError::no_default(NoDefault::Cwd, "hydra names no default directory")
        })?;
        if !Path::new(&named).is_absolute() {
            return Err(RpcError::no_default(
                NoDefault::Cwd,
                format!(
                    "hydra's default directory is {named}, which it does not expand for a session; name a full path"
                ),
            ));
        }
        Ok(named)
    }

    /// On the pump, before the reply resolves: hydra sends the new session's
    /// replay right behind it, and those frames must find the session held.
    async fn adopt_created(&self, created: &Value) {
        let Some(id) = created.get("sessionId").and_then(Value::as_str) else {
            return;
        };
        let mut transcript = Transcript::default();
        transcript.own.attachment = Attachment::Live;
        transcript.own.client_id = created
            .pointer("/_meta/hydra-acp/clientId")
            .and_then(Value::as_str)
            .map(ToString::to_string);
        if let Some(declared) = declared_options(created.get("modes"), created) {
            transcript.config_options = declared;
        }
        let declared = transcript.config_options.clone();
        if let Some(cwd) = created
            .pointer("/_meta/hydra-acp/cwd")
            .and_then(Value::as_str)
        {
            self.made_in(id, Path::new(cwd));
        }
        self.sessions
            .lock()
            .await
            .insert(id.to_string(), Arc::new(Mutex::new(transcript)));
        self.with_list(|list| list.declare(id, declared)).await;
    }

    async fn config_text(&self, key: &str) -> Option<String> {
        match self.rest.get("/v1/config").await {
            Ok(config) => config
                .get(key)
                .and_then(Value::as_str)
                .map(ToString::to_string),
            Err(error) => {
                tracing::debug!("no {key} from hydra's config: {error:#}");
                None
            }
        }
    }

    /// hydra's delete is soft: a tombstone that undelete reverses, which ACP
    /// permits.
    ///
    /// # Errors
    ///
    /// The `RpcError` the client is answered with.
    pub async fn delete(&self, params: DeleteSessionRequest) -> Reply {
        let id = params.session_id;
        let deleted = self
            .upstream()
            .start("session/delete", json!({"sessionId": id}))
            .map_err(|error| RpcError::unreachable(format!("{error:#}")))?
            .answer()
            .await;
        if let Err(error) = deleted
            && !session_gone(&error)
        {
            return Err(refusal(&id.0, &error));
        }
        self.sessions.lock().await.remove(&*id.0);
        self.lock_made_in().remove(&*id.0);
        self.lock_uploads().forget_session(&id.0);
        self.with_list(|list| list.remove(&id.0).into_iter().collect())
            .await;
        serde_json::to_value(DeleteSessionResponse::new())
            .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// The turn ends through the paths any turn ends by: our prompt's reply,
    /// or `turn_complete` for another client's.
    ///
    /// # Errors
    ///
    /// The `RpcError` the client is answered with.
    pub async fn cancel(&self, params: CancelSessionNotification) -> Reply {
        let id = params.session_id;
        match self.running(&id.0).await {
            Ok(_) => {
                self.ask(&id.0, "session/cancel", json!({"sessionId": id}))
                    .await?;
                self.withdraw_permissions(&id.0).await;
            }
            Err(error)
                if error.code == error_code::NO_TURN_RUNNING && self.cancel_unstarted(&id.0) => {}
            Err(error) => return Err(error),
        }
        Ok(json!({}))
    }

    /// Withdraws the oldest prompt hydra has not started, if there is one. A prompt that starts
    /// first is cancelled as it does.
    fn cancel_unstarted(&self, session_id: &str) -> bool {
        let mut prompts = self.lock_prompts();
        let Some(request) = prompts.cancel_unstarted(session_id) else {
            return self.hand_overs.cancel(session_id);
        };
        drop(prompts);
        self.withdraw(session_id, request);
        true
    }

    /// Adds a prompt to the running turn; `withdrawal` can take it back while it waits.
    ///
    /// # Errors
    ///
    /// The `RpcError` the client is answered with.
    pub async fn steer(&self, params: PromptRequest, mut withdrawal: Withdrawal) -> Reply {
        let id = params.session_id.0.clone();
        match self.running(&id).await {
            Ok(_) => {}
            Err(error) if error.code == error_code::NO_TURN_RUNNING => {
                return self.prompt_withdrawable(params, withdrawal).await;
            }
            Err(error) => return Err(error),
        }
        self.vouch(sender::named_on_prompt(&params)).await?;
        let (blocks, uploads) = self.inline_uploads(&id, &params.prompt)?;
        let recorded = self.keep_inline_media(&id, params.prompt.clone());
        let (accepted, started) = oneshot::channel();
        let pending = self.start_awaiting(
            "_session/steering",
            json!({"sessionId": id, "prompt": blocks}),
            Awaiting::Steered {
                session_id: id.to_string(),
                prompt: recorded,
                sent: blocks.clone(),
                accepted: Some(accepted),
            },
        )?;
        let answered =
            pending
                .answer()
                .await
                .map_err(|error| match error.downcast_ref::<Failure>() {
                    Some(_) => refusal(&id, &error),
                    None => RpcError::unanswered(format!("{error:#}")),
                })?;
        match answered.get("outcome").and_then(Value::as_str) {
            Some("injected") => {}
            Some("startedNewTurn") => {
                if let Some(queued) = withdrawal.queued() {
                    let _ = queued.send(());
                }
            }
            Some("promptRequired") => return self.prompt_withdrawable(params, withdrawal).await,
            outcome => {
                return Err(RpcError::agent_failed(
                    format!(
                        "hydra could not steer the turn: {}",
                        outcome.unwrap_or("no outcome")
                    ),
                    None,
                ));
            }
        }
        self.lock_uploads().sent(&uploads);
        let message_id = started.await.unwrap_or_else(|_| {
            Err(RpcError::unanswered(
                "hydra took the steer and never recorded it here",
            ))
        })?;
        serde_json::to_value(PromptResponse::new(message_id))
            .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// The cut and the push happen on the pump when hydra answers, so a client
    /// that drops its request still leaves every other one told to re-read.
    /// Unanswered, it is read as done without guessing the cut: a closed
    /// connection is settled on the pump (`Self::forget_unanswered_rewinds`),
    /// and a timeout leaves the request registered for a late reply.
    /// A running turn is refused by hydra, not stopped, so the session lists
    /// `duringTurn: "refuse"`.
    ///
    /// # Errors
    ///
    /// The `RpcError` the client is answered with.
    pub async fn rewind(&self, params: RewindRequest) -> Reply {
        let grant = list::rewind_capability(self.hello.rewinds);
        let transcript = self.attached(&params.session_id).await?;
        let running = transcript.lock().await.running;
        uniji_server::rewind::admit(&params, grant.as_ref(), running)?;
        let id = params.session_id;
        let keep_through = transcript.lock().await.keep_through(&params.message_id)?;
        let pending = self.start_awaiting(
            "hydra-acp/session/rewind",
            json!({"sessionId": id, "keepThrough": keep_through}),
            Awaiting::Rewound {
                session_id: id.clone(),
                keep_through: keep_through.clone(),
            },
        )?;
        match pending.answer().await {
            Ok(_) => Ok(json!({})),
            Err(error) if error.downcast_ref::<Failure>().is_some() => {
                Err(rewind_refusal(&id, &error))
            }
            Err(error) => {
                if error.downcast_ref::<Closed>().is_none() {
                    self.transcript_replaced(&id);
                }
                Err(RpcError::unanswered(format!(
                    "hydra's rewind went unanswered, so it is read as done: {error:#}"
                )))
            }
        }
    }

    /// Whether hydra forks sessions, and from where.
    pub fn fork_capability(&self) -> Option<ForkCapability> {
        fork::grant(self.hello.fork)
    }

    /// hydra binds this connection to the fork and replays it ahead of the
    /// reply, before the fork can be held, so it is attached afresh after.
    ///
    /// # Errors
    ///
    /// The `RpcError` the client is answered with.
    pub async fn fork(&self, params: ForkSessionRequest) -> Reply {
        let source = params.session_id.as_str();
        let grant = self
            .fork_capability()
            .ok_or_else(|| RpcError::fork_unsupported(source, "hydra advertises no fork"))?;
        let uniji = params.uniji();
        let cut = match &uniji.message_id {
            None => Cut::Now,
            Some(target) => {
                let transcript = self.attached(source).await?;
                let kept = transcript.lock().await.keep_through(target)?;
                kept.map_or(Cut::Nothing, Cut::Through)
            }
        };
        if cut == Cut::Nothing && !self.hello.rewinds {
            return Err(RpcError::fork_unsupported(
                source,
                "hydra forks from before the first prompt only by a rewind, which it does not advertise",
            ));
        }
        let first = uniji
            .prompt
            .filter(|prompt| !prompt.is_empty())
            .map(|prompt| self.resolve_uploads(source, &prompt))
            .transpose()?;
        let history = fork::carried(&grant, &cut, uniji.history.as_ref());
        let request = fork::request(source, &history, &cut, params.cwd.as_deref())?;
        let source_dir = self.agent_dir(source).await;
        let made_in = request["cwd"]
            .as_str()
            .map(PathBuf::from)
            .or(source_dir.clone());
        let forked = self
            .ask(source, "hydra-acp/session/fork", request)
            .await?
            .get("sessionId")
            .and_then(Value::as_str)
            .ok_or_else(|| RpcError::internal_error("hydra's fork named no session"))?
            .to_string();
        if let Some(source_dir) = &source_dir {
            self.made_in(&forked, source_dir);
        }
        let settled = self
            .settle_fork(
                &forked,
                &cut,
                &params.config_options,
                first,
                made_in.as_deref(),
            )
            .await;
        let (config_options, commands) = match settled {
            Ok(settled) => settled,
            Err(error) => return Err(self.discard_fork(&forked, error).await),
        };
        self.refresh_list("a fork").await;
        serde_json::to_value(
            uniji_protocol::session::forked(forked, history)
                .config_options(uniji_server::model_config::present(&config_options))
                .available_commands(commands),
        )
        .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// `first` carries the source's uploads inline, since none can be made
    /// against a fork before its id is known. `made_in` is where the fork
    /// runs, taken once its copied history, made in the source's, is folded.
    async fn settle_fork(
        &self,
        forked: &str,
        cut: &Cut,
        config: &[InitialSessionConfigOption],
        first: Option<(Vec<v2::ContentBlock>, Vec<String>)>,
        made_in: Option<&Path>,
    ) -> Result<(Vec<SessionConfigOption>, Vec<v2::AvailableCommand>), RpcError> {
        if *cut == Cut::Nothing {
            self.rewind_fork_to_nothing(forked).await?;
        }
        self.with_list(|list| list.record(forked)).await;
        let transcript = self.attached(forked).await?;
        if let Some(made_in) = made_in {
            self.made_in(forked, made_in);
        }
        self.take_starting_values(forked, config).await;
        if let Some((prompt, uploads)) = first {
            self.prompt(PromptRequest::new(forked.to_string(), prompt))
                .await?;
            self.lock_uploads().sent(&uploads);
        }
        let held = transcript.lock().await;
        Ok((held.config_options.clone(), held.commands.clone()))
    }

    async fn take_starting_values(&self, id: &str, values: &[InitialSessionConfigOption]) {
        for starting in values.iter().cloned() {
            let config_id = starting.config_id.clone();
            let set = SetSessionConfigOptionRequest::new(
                id.to_string(),
                starting.config_id,
                starting.value,
            );
            if let Err(error) = self.set_option(set).await {
                tracing::warn!(session_id = %id, %config_id, ?error, "hydra refused a starting value");
            }
        }
    }

    /// hydra seeds a fork's agent with an internal prompt as it resurrects it
    /// (`Session.seedFromFork`), and refuses a rewind until that settles.
    async fn rewind_fork_to_nothing(&self, forked: &str) -> Result<(), RpcError> {
        let deadline = Instant::now() + FORK_SEED_WAIT;
        let mut wait = Duration::from_millis(100);
        loop {
            let asked = self
                .ask(
                    forked,
                    "hydra-acp/session/rewind",
                    json!({"sessionId": forked, "keepThrough": null}),
                )
                .await;
            match asked {
                Err(error) if not_settled_yet(&error) && Instant::now() + wait < deadline => {
                    tokio::time::sleep(wait).await;
                    wait = (wait * 2).min(Duration::from_secs(2));
                }
                asked => return asked.map(|_| ()),
            }
        }
    }

    /// A fork that could not become what was asked is deleted, so a refused
    /// fork leaves no session.
    async fn discard_fork(&self, forked: &str, refused: RpcError) -> RpcError {
        if let Err(error) = self.delete(DeleteSessionRequest::new(forked)).await {
            tracing::warn!(session_id = %forked, ?error, "could not delete a refused fork");
            self.lock_made_in().remove(forked);
        }
        refused
    }

    fn rewinding(&self, session_id: &str, keep_through: Option<&str>) -> bool {
        self.lock_awaiting().values().any(|awaiting| {
            matches!(
                awaiting,
                Awaiting::Rewound { session_id: rewound, keep_through: kept }
                    if rewound == session_id && kept.as_deref() == keep_through
            )
        })
    }

    async fn adopt_rewind_reply(
        &self,
        session_id: &str,
        keep_through: Option<&str>,
        folds: &mut HashMap<String, Fold>,
    ) {
        if let Some(transcript) = self.sessions.lock().await.get(session_id).cloned() {
            transcript.lock().await.cut_after_turn(keep_through);
        }
        folds.remove(session_id);
        self.transcript_replaced(session_id);
        self.refresh_headline(session_id).await;
    }

    /// hydra may have cut on a rewind the dropped connection never answered,
    /// so the reconnect replays the whole history in place of a guess.
    async fn forget_unanswered_rewinds(&self, folds: &mut HashMap<String, Fold>) {
        let rewound: Vec<String> = self
            .lock_awaiting()
            .values()
            .filter_map(|awaiting| match awaiting {
                Awaiting::Rewound { session_id, .. } => Some(session_id.clone()),
                _ => None,
            })
            .collect();
        for session_id in rewound {
            if let Some(transcript) = self.sessions.lock().await.get(&session_id).cloned() {
                transcript.lock().await.forget_history();
            }
            folds.remove(&session_id);
            self.transcript_replaced(&session_id);
        }
    }

    fn transcript_replaced(&self, session_id: &str) {
        let _ = self.events.send((
            Event::TranscriptReplaced(TranscriptReplacedNotification {
                session_id: session_id.to_string(),
            }),
            None,
        ));
    }

    /// On the pump, before the reply resolves, so the agent's output after
    /// it folds below the message, in its own entry.
    async fn adopt_steer_reply(
        &self,
        session_id: &str,
        prompt: Vec<v2::ContentBlock>,
        answered: &Value,
        folds: &mut HashMap<String, Fold>,
    ) -> Option<String> {
        let detached = answered.get("detached") == Some(&json!(true));
        let recorded = match answered.get("outcome").and_then(Value::as_str) {
            Some("injected") => true,
            Some("startedNewTurn") => detached,
            _ => false,
        };
        if !recorded {
            return None;
        }
        let transcript = self.sessions.lock().await.get(session_id).cloned()?;
        let sink = Sink {
            session_id,
            transcript: &transcript,
            events: &self.events,
            origin: Origin::default(),
        };
        let entry_id = sink
            .record(move |entry_id| {
                EntryBody::UserMessage(
                    v2::UserMessage::new(fold::minted_message_id(entry_id)).content(prompt),
                )
            })
            .await;
        folds
            .entry(session_id.to_string())
            .or_default()
            .turn
            .interpose(entry_id);
        Some(fold::minted_message_id(entry_id))
    }

    async fn adopt_config_reply(&self, session_id: &str, answered: &Value) {
        let Some(transcript) = self.sessions.lock().await.get(session_id).cloned() else {
            return;
        };
        let declared = declared_options(None, answered);
        let mut held = transcript.lock().await;
        if let Some(declared) = declared
            && declared != held.config_options
        {
            held.config_options = declared;
            let _ = self.events.send((
                config_changed(session_id.to_string(), &held.config_options),
                None,
            ));
        }
        let declared = held.config_options.clone();
        drop(held);
        self.with_list(|list| list.declare(session_id, declared))
            .await;
    }

    fn lock_awaiting(&self) -> std::sync::MutexGuard<'_, HashMap<u64, Awaiting>> {
        self.awaiting
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Registered before the request can be answered, so the pump finds it.
    async fn ask_awaiting(
        &self,
        session_id: &str,
        method: &str,
        params: Value,
        awaiting: Awaiting,
    ) -> Result<Value, RpcError> {
        self.start_awaiting(method, params, awaiting)?
            .answer()
            .await
            .map_err(|error| refusal(session_id, &error))
    }

    fn start_awaiting(
        &self,
        method: &str,
        params: Value,
        awaiting: Awaiting,
    ) -> Result<Pending, RpcError> {
        let mut registered = self.lock_awaiting();
        let pending = self
            .upstream()
            .start(method, params)
            .map_err(|error| RpcError::unreachable(format!("{error:#}")))?;
        registered.insert(pending.id, awaiting);
        Ok(pending)
    }

    /// Serves `session/set_config_option`.
    ///
    /// # Errors
    ///
    /// The `RpcError` the client is answered with.
    pub async fn set_config_option(&self, params: SetSessionConfigOptionRequest) -> Reply {
        let config_options = self.set_option(params).await?;
        serde_json::to_value(SetSessionConfigOptionResponse::new(
            uniji_server::model_config::present(&config_options),
        ))
        .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    async fn set_option(
        &self,
        mut params: SetSessionConfigOptionRequest,
    ) -> Result<Vec<SessionConfigOption>, RpcError> {
        let id = params.session_id.0.to_string();
        let transcript = self.live(&id).await?;
        params.value = uniji_server::model_config::upstream_value(
            &transcript.lock().await.config_options,
            &params.config_id.0,
            &params.value,
        );
        let request = serde_json::to_value(&params)
            .map_err(|error| RpcError::invalid_params(error.to_string()))?;
        self.ask_awaiting(
            &id,
            "session/set_config_option",
            request,
            Awaiting::Configured(id.clone()),
        )
        .await
        .map_err(|error| {
            if error.code == error_code::INVALID_PARAMS && error.reason().is_none() {
                RpcError::option_refused(error.message.clone(), Some(&error.message))
            } else {
                error
            }
        })?;
        Ok(transcript.lock().await.config_options.clone())
    }

    /// hydra settles no permission on a cancel, and Uniji's cancel resolves the
    /// stopped turn's as cancelled.
    async fn withdraw_permissions(&self, session_id: &str) {
        let withdrawn = self.permissions.settle_each(
            |asking, scope| asking.asked.session_id == session_id && scope == AskScope::Turn,
            |asking| {
                if let Err(error) = self.upstream().answer(
                    asking.request.clone(),
                    json!({"outcome": {"outcome": "cancelled"}}),
                ) {
                    tracing::warn!(%session_id, "answering hydra's permission request: {error:#}");
                }
                self.announce_cancelled(asking)
            },
        );
        for (asking, outcome) in withdrawn {
            self.permission_decided(&asking.asked, &outcome).await;
        }
    }

    fn announce_cancelled(&self, asking: &Asking) -> v2::RequestPermissionOutcome {
        let outcome = uniji_server::permission::cancelled();
        uniji_server::permission::announce(&self.events, &asking.asked, &outcome);
        outcome
    }

    /// hydra sends what still waits again, as a new request, once the link is back.
    async fn forget_permissions(&self) {
        let dropped = self
            .permissions
            .settle_each(|_, _| true, |asking| self.announce_cancelled(asking));
        for (asking, outcome) in dropped {
            self.permission_decided(&asking.asked, &outcome).await;
        }
    }

    /// A closed session runs no turn, and is not woken to say so.
    async fn running(&self, id: &str) -> Result<Held, RpcError> {
        if self.list.lock().await.dormant(id) {
            return Err(RpcError::no_turn_running(id));
        }
        let transcript = self.live(id).await?;
        if !transcript.lock().await.running {
            return Err(RpcError::no_turn_running(id));
        }
        Ok(transcript)
    }

    async fn ask(&self, session_id: &str, method: &str, params: Value) -> Result<Value, RpcError> {
        ask_upstream(&self.upstream(), session_id, method, params).await
    }

    /// Serves `session/set_title`.
    ///
    /// # Errors
    ///
    /// The `RpcError` the client is answered with.
    pub async fn rename(&self, params: SetSessionTitleRequest) -> Reply {
        let title = uniji_server::title::checked(&params.title)?;
        let mut person_titles = self.person_titles.lock().await;
        if let Some(kept) = person_titles.kept(&params) {
            return kept;
        }
        self.patch(&params.session_id.0, json!({"title": title}))
            .await?;
        person_titles.record(&params, title);
        uniji_server::title::persisted(title)
    }

    /// Marks a session read.
    ///
    /// # Errors
    ///
    /// The `RpcError` the client is answered with.
    pub async fn mark_read(&self, params: MarkReadRequest) -> Reply {
        self.patch(&params.session_id, json!({"read": true})).await
    }

    /// Read back at once, so the change goes out without waiting for the poll.
    async fn patch(&self, session_id: &str, body: Value) -> Reply {
        self.rest
            .patch_session(session_id, &body)
            .await
            .map_err(|error| match error.downcast_ref::<Refusal>() {
                Some(Refusal::NotFound) => RpcError::unknown_session(session_id),
                Some(_) => RpcError::agent_failed(format!("{error:#}"), None),
                None => RpcError::unreachable(format!("{error:#}")),
            })?;
        self.refresh_list("a session patch").await;
        Ok(json!({}))
    }

    async fn detach(&self, session_id: &str) {
        if let Some(transcript) = self.sessions.lock().await.get(session_id).cloned() {
            transcript.lock().await.own.attachment = Attachment::None;
        }
    }

    /// On the pump, before the reply resolves: a frame hydra sent behind the
    /// reply is newer than the reply's snapshot, and must fold after it.
    async fn adopt_attach_reply(&self, session_id: &str, attached: &Value) {
        let Some(transcript) = self.sessions.lock().await.get(session_id).cloned() else {
            return;
        };
        let declared = Declaration::loaded(
            attached.get("modes"),
            attached
                .get("configOptions")
                .and_then(Value::as_array)
                .map(Vec::as_slice),
        );
        let mut held = transcript.lock().await;
        held.running = attached
            .pointer("/_meta/hydra-acp/busy")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        held.own.client_id = attached
            .get("clientId")
            .and_then(Value::as_str)
            .map(ToString::to_string);
        if let Some(declared) = declared
            && declared.options != held.config_options
        {
            held.config_options = declared.options;
            let _ = self.events.send((
                config_changed(session_id.to_string(), &held.config_options),
                None,
            ));
        }
        let declared = held.config_options.clone();
        drop(held);
        self.with_list(|list| list.declare(session_id, declared))
            .await;
    }

    /// Answered with the `messageId` of `prompt_queue/removed {reason:
    /// "started"}`, never `added`.
    ///
    /// # Errors
    ///
    /// The `RpcError` the client is answered with.
    pub async fn prompt(&self, params: PromptRequest) -> Reply {
        self.prompt_withdrawable(params, Withdrawal::never()).await
    }

    /// [`Hub::prompt`], whose waiting prompt `withdrawal` can take back.
    ///
    /// # Errors
    ///
    /// The `RpcError` the client is answered with.
    pub async fn prompt_withdrawable(
        &self,
        params: PromptRequest,
        mut withdrawal: Withdrawal,
    ) -> Reply {
        let sender = self.vouch(sender::named_on_prompt(&params)).await?;
        let id = params.session_id;
        let (blocks, uploads) = self.inline_uploads(&id.0, &params.prompt)?;
        self.live(&id.0).await?;
        let recorded = self.keep_inline_media(&id.0, params.prompt);
        let hand_over = self.hand_overs.accept(&id.0);
        let (accepted, mut started) = oneshot::channel();
        let mut asking = json!({"sessionId": id, "prompt": blocks.clone()});
        if let Some(sender) = &sender {
            asking["_meta"] = json!({"hydra-acp": {"sentBy": {"sessionId": sender.session_id}}});
        }
        let request = {
            let mut prompts = self.lock_prompts();
            hand_over.send()?;
            let pending = self
                .upstream()
                .start("session/prompt", asking)
                .map_err(|error| RpcError::unreachable(format!("{error:#}")))?;
            prompts.turns.insert(pending.id, id.clone().to_string());
            prompts
                .unnamed
                .entry(id.clone().to_string())
                .or_default()
                .push_back(Asked {
                    request: Some(pending.id),
                    prompt: recorded,
                    sender,
                    sent: blocks,
                    accepted,
                    echoed: false,
                    withdrawn: false,
                    cancelled: false,
                    queued: withdrawal.queued(),
                });
            drop(hand_over);
            pending.id
        };
        let started = tokio::select! {
            started = &mut started => started,
            () = withdrawal.requested() => {
                self.withdraw(&id.0, request);
                started.await
            }
        };
        let message_id = started.map_err(|_| {
            RpcError::unreachable("the hydra connection closed before the prompt started")
        })??;
        self.lock_uploads().sent(&uploads);
        serde_json::to_value(PromptResponse::new(message_id))
            .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// hydra withdraws a queued prompt by the `messageId` `prompt_queue/added`
    /// names; one not yet named is withdrawn when it is.
    fn withdraw(&self, session_id: &str, request: u64) {
        let mut prompts = self.lock_prompts();
        let named = prompts
            .named
            .iter()
            .find_map(|(message_id, asked)| (asked.request == Some(request)).then_some(message_id));
        if let Some(message_id) = named {
            self.cancel_queued(session_id, message_id);
            return;
        }
        let unnamed = prompts.unnamed.get_mut(session_id).and_then(|queue| {
            queue
                .iter_mut()
                .find(|asked| asked.request == Some(request))
        });
        if let Some(asked) = unnamed {
            asked.withdrawn = true;
        }
    }

    /// Answered by `prompt_queue/removed {reason: "cancelled"}`, or by the
    /// prompt starting first.
    fn cancel_queued(&self, session_id: &str, message_id: &str) {
        let cancel = json!({"sessionId": session_id, "messageId": message_id});
        if let Err(error) = self.upstream().start("hydra-acp/prompt/cancel", cancel) {
            tracing::debug!("withdrawing a queued prompt: {error:#}");
        }
    }

    /// The prompt as its transcript records it: inline bytes become a link
    /// to a copy `_sh.uniji/file/fetch` serves, as an upload does once sent.
    fn keep_inline_media(
        &self,
        session_id: &str,
        prompt: Vec<v2::ContentBlock>,
    ) -> Vec<v2::ContentBlock> {
        let mut uploads = self.lock_uploads();
        let mut images = 0;
        prompt
            .into_iter()
            .map(|block| {
                let Some(media) = serde_json::to_value(&block)
                    .ok()
                    .as_ref()
                    .and_then(upload::inline_media)
                else {
                    return block;
                };
                if data_encoding::BASE64.decode(media.data.as_bytes()).is_err() {
                    return block;
                }
                let name = if matches!(block, v2::ContentBlock::Image(_)) {
                    images += 1;
                    format!("image-{images}.{}", upload::extension_for(&media.mime_type))
                } else {
                    media.name
                };
                serde_json::from_value(uploads.keep_sent(
                    session_id,
                    &name,
                    &media.mime_type,
                    media.data,
                ))
                .unwrap_or(block)
            })
            .collect()
    }

    fn inline_uploads(
        &self,
        session_id: &str,
        prompt: &[v2::ContentBlock],
    ) -> Result<(Value, Vec<String>), RpcError> {
        let (blocks, used) = self.resolve_uploads(session_id, prompt)?;
        let blocks = serde_json::to_value(&blocks)
            .map_err(|error| RpcError::internal_error(error.to_string()))?;
        let size = serde_json::to_vec(&blocks).map_or(u64::MAX, |sent| {
            u64::try_from(sent.len()).unwrap_or(u64::MAX)
        });
        if size > MAX_PROMPT {
            return Err(RpcError::too_large(
                &TooLarge {
                    what: TooLargeOf::Prompt,
                    limit: MAX_PROMPT,
                    size: Some(size),
                    name: None,
                },
                format!(
                    "this prompt is {size} bytes with its images inline, over the {MAX_PROMPT} hydra can echo back"
                ),
            ));
        }
        Ok((blocks, used))
    }

    fn resolve_uploads(
        &self,
        session_id: &str,
        prompt: &[v2::ContentBlock],
    ) -> Result<(Vec<v2::ContentBlock>, Vec<String>), RpcError> {
        let uploads = self.lock_uploads();
        let mut used: Vec<String> = Vec::new();
        let mut blocks = Vec::with_capacity(prompt.len());
        for block in prompt {
            let id = match block {
                v2::ContentBlock::ResourceLink(link) => upload_id(&link.uri).map(|id| (id, link)),
                _ => None,
            };
            let Some((id, link)) = id else {
                blocks.push(block.clone());
                continue;
            };
            let held = uploads
                .unsent(session_id, id)
                .ok_or_else(|| RpcError::upload_gone(&link.name))?;
            if !used.iter().any(|seen| seen == id) {
                used.push(id.to_string());
            }
            blocks.push(v2::ContentBlock::Image(v2::ImageContent::new(
                held.base64.clone(),
                held.mime_type.clone(),
            )));
        }
        Ok((blocks, used))
    }

    ///
    /// # Errors
    ///
    /// The `RpcError` the client is answered with.
    pub fn upload(&self, params: UploadFileRequest) -> Reply {
        upload::check_image_type(&params.name, &params.mime_type)?;
        let bytes = upload::decode_upload(&params, upload::MAX_UPLOAD)?;
        let id = self.lock_uploads().keep(Upload::new(
            params.session_id.clone(),
            params.mime_type.clone(),
            params.data,
        ));
        Ok(upload::uploaded_link(
            &params.name,
            &params.mime_type,
            bytes.len(),
            &id,
        ))
    }

    ///
    /// # Errors
    ///
    /// The `RpcError` the client is answered with.
    pub fn fetch(&self, params: &FetchFileRequest) -> Reply {
        let held = self.lock_uploads().fetched(&params.uri)?;
        let fetched = fetch_answer(&params.uri, held, params.preview, upload::MAX_UPLOAD)?;
        serde_json::to_value(fetched).map_err(|error| RpcError::internal_error(error.to_string()))
    }

    fn lock_uploads(&self) -> std::sync::MutexGuard<'_, Uploads> {
        self.uploads
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn lock_prompts(&self) -> std::sync::MutexGuard<'_, Prompts> {
        self.prompts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn is_steering(&self, session_id: &str) -> bool {
        self.lock_awaiting().values().any(
            |awaiting| matches!(awaiting, Awaiting::Steered { session_id: steered, .. } if steered == session_id),
        )
    }

    /// hydra's amend queues a steer under the steerer's `clientId`, ahead of the
    /// steering reply (`Session.steer`); it is recorded when it starts, as a prompt is.
    fn steer_born(&self, session_id: &str, params: &Value) -> Asked {
        let sent = params.get("prompt").cloned().unwrap_or(Value::Null);
        let mut awaiting = self.lock_awaiting();
        let matched = awaiting.values_mut().find_map(|awaiting| match awaiting {
            Awaiting::Steered {
                session_id: steered,
                prompt,
                sent: steer,
                accepted,
            } if steered == session_id && *steer == sent && accepted.is_some() => {
                Some((prompt.clone(), accepted.take()))
            }
            _ => None,
        });
        drop(awaiting);
        let (prompt, accepted) = matched.unwrap_or_else(|| {
            let prompt = sent
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|block| lift_v1::<_, v2::ContentBlock>(block).ok())
                .collect();
            (prompt, None)
        });
        Asked {
            request: None,
            prompt,
            sender: None,
            sent,
            accepted: accepted.unwrap_or_else(|| oneshot::channel().0),
            echoed: false,
            withdrawn: false,
            cancelled: false,
            queued: None,
        }
    }

    async fn queued(&self, params: &Value) {
        let text = |pointer: &str| params.pointer(pointer).and_then(Value::as_str);
        let (Some(session_id), Some(message_id)) = (text("/sessionId"), text("/messageId")) else {
            return;
        };
        let Some(transcript) = self.sessions.lock().await.get(session_id).cloned() else {
            return;
        };
        let ours = transcript.lock().await.own.client_id.as_deref() == text("/originator/clientId");
        if !ours {
            return;
        }
        let amending = params.pointer("/_meta/hydra-acp/amending").is_some();
        let steering = self.is_steering(session_id);
        let mut prompts = self.lock_prompts();
        let unnamed = prompts.unnamed.entry(session_id.to_string()).or_default();
        let same_prompt = unnamed
            .iter()
            .position(|asked| Some(&asked.sent) == params.get("prompt"));
        let asked = match same_prompt {
            _ if amending => Some(self.steer_born(session_id, params)),
            Some(at) => unnamed.remove(at),
            None if steering => Some(self.steer_born(session_id, params)),
            None => unnamed.pop_front(),
        };
        if let Some(mut asked) = asked {
            if asked.withdrawn {
                self.cancel_queued(session_id, message_id);
            }
            if let Some(queued) = asked.queued.take() {
                let _ = queued.send(());
            }
            prompts.named.insert(message_id.to_string(), asked);
        }
    }

    /// hydra sends a prompt's sender no `prompt_received` or
    /// `user_message_chunk`.
    async fn dequeued(&self, params: &Value, folds: &mut HashMap<String, Fold>) {
        let text = |pointer: &str| params.pointer(pointer).and_then(Value::as_str);
        let (Some(session_id), Some(message_id)) = (text("/sessionId"), text("/messageId")) else {
            return;
        };
        let started = text("/reason") == Some("started");
        if started && self.lock_prompts().named.contains_key(message_id) {
            // Ahead of the removal, so a cancel finds the prompt or its turn.
            if let Some(transcript) = self.sessions.lock().await.get(session_id).cloned() {
                transcript.lock().await.running = true;
            }
        }
        let Some(asked) = self.lock_prompts().named.remove(message_id) else {
            return;
        };
        if !started {
            if let Some(request) = asked.request {
                // hydra answers the discarded prompt's request after this; it ends no turn.
                self.lock_prompts().turns.remove(&request);
            }
            let reason = text("/reason").unwrap_or("removed");
            let _ = asked.accepted.send(Err(RpcError::request_cancelled(format!(
                "hydra {reason} the prompt before it started"
            ))));
            return;
        }
        if asked.echoed {
            let _ = asked.accepted.send(Ok(message_id.to_string()));
            return;
        }
        let Some(transcript) = self.sessions.lock().await.get(session_id).cloned() else {
            return;
        };
        let sink = Sink {
            session_id,
            transcript: &transcript,
            events: &self.events,
            origin: Origin::default(),
        };
        let named = message_id.to_string();
        let (prompt, sender) = (asked.prompt, asked.sender);
        let entry_id = sink
            .record(move |_| {
                EntryBody::prompt(
                    v2::UserMessage::new(named).content(prompt),
                    sender.map(|sender| sender.session_id),
                )
            })
            .await;
        let mut fresh = Fold::default();
        fresh.turn.interpose(entry_id);
        folds.insert(session_id.to_string(), fresh);
        let _ = asked.accepted.send(Ok(message_id.to_string()));
        if asked.cancelled
            && let Err(error) = self
                .upstream()
                .start("session/cancel", json!({"sessionId": session_id}))
        {
            tracing::warn!(%session_id, "cancelling a prompt as it started: {error:#}");
        }
    }

    /// The sender's `session/prompt` reply stands in for the `turn_complete`
    /// hydra sends everyone else.
    async fn turn_answered(
        &self,
        session_id: &str,
        outcome: &Result<Value, Failure>,
        folds: &mut HashMap<String, Fold>,
    ) {
        let Some(transcript) = self.sessions.lock().await.get(session_id).cloned() else {
            return;
        };
        if !transcript.lock().await.turn_open() {
            return;
        }
        let sink = Sink {
            session_id,
            transcript: &transcript,
            events: &self.events,
            origin: Origin::default(),
        };
        match outcome {
            Ok(result) => {
                let stop_reason = result
                    .get("stopReason")
                    .and_then(Value::as_str)
                    .unwrap_or(END_TURN)
                    .to_string();
                end_turn(&sink, stop_reason, true).await;
            }
            Err(failure) => {
                let error = RpcError {
                    code: failure.code,
                    message: failure.message.clone(),
                    data: failure.data.clone(),
                };
                fail_turn(&sink, error, true).await;
            }
        }
        folds.insert(session_id.to_string(), Fold::default());
    }

    /// hydra runs a turn on with no client attached, so a dropped connection
    /// says nothing of whether it ended: it stays open until settled.
    async fn cut_off_turns(&self) {
        let held: Vec<(String, Held)> = self
            .sessions
            .lock()
            .await
            .iter()
            .map(|(id, transcript)| (id.clone(), Arc::clone(transcript)))
            .collect();
        let now = Instant::now();
        for (id, transcript) in held {
            let open = {
                let held = transcript.lock().await;
                held.running && held.turn_open()
            };
            if open {
                self.lock_cut_off().entry(id).or_insert(now);
            }
        }
    }

    fn lock_cut_off(&self) -> std::sync::MutexGuard<'_, HashMap<String, Instant>> {
        self.cut_off
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn is_cut_off(&self, session_id: &str) -> bool {
        self.lock_cut_off().contains_key(session_id)
    }

    /// On the attach reply, after its replay: a `turn_complete` in it has
    /// already ended the turn, and hydra's `busy` says whether it runs on.
    async fn settle_cut_off(
        &self,
        session_id: &str,
        attached: bool,
        folds: &mut HashMap<String, Fold>,
    ) {
        if self.lock_cut_off().remove(session_id).is_none() {
            return;
        }
        let Some(transcript) = self.sessions.lock().await.get(session_id).cloned() else {
            return;
        };
        let lost = {
            let held = transcript.lock().await;
            held.turn_open() && !(attached && held.running)
        };
        if lost {
            self.end_lost_turn(session_id, &transcript, folds).await;
        }
    }

    async fn end_unresumed(&self, folds: &mut HashMap<String, Fold>) {
        let bound = self.liveness.resume_within;
        let expired: Vec<String> = {
            let mut cut_off = self.lock_cut_off();
            let expired = cut_off
                .iter()
                .filter(|(_, since)| since.elapsed() >= bound)
                .map(|(id, _)| id.clone())
                .collect::<Vec<_>>();
            for id in &expired {
                cut_off.remove(id);
            }
            expired
        };
        for id in expired {
            let Some(transcript) = self.sessions.lock().await.get(&id).cloned() else {
                continue;
            };
            if transcript.lock().await.turn_open() {
                self.end_lost_turn(&id, &transcript, folds).await;
            }
        }
    }

    fn unresumed_at(&self) -> Option<Instant> {
        let bound = self.liveness.resume_within;
        self.lock_cut_off()
            .values()
            .min()
            .map(|since| *since + bound)
    }

    async fn end_lost_turn(
        &self,
        session_id: &str,
        transcript: &Held,
        folds: &mut HashMap<String, Fold>,
    ) {
        let sink = Sink {
            session_id,
            transcript,
            events: &self.events,
            origin: Origin::default(),
        };
        fail_turn(&sink, RpcError::agent_unavailable(UPSTREAM_LOST), true).await;
        folds.insert(session_id.to_string(), Fold::default());
    }

    async fn after_reconnect(&self) {
        if let Err(error) = self.reread_sessions().await {
            tracing::warn!("rereading hydra's session list after reconnecting: {error:#}");
        }
        self.reattach_all().await;
    }

    async fn reattach_all(&self) {
        let held: Vec<(String, Held)> = self
            .sessions
            .lock()
            .await
            .iter()
            .map(|(id, transcript)| (id.clone(), Arc::clone(transcript)))
            .collect();
        for (id, transcript) in held {
            let attachment = transcript.lock().await.own.attachment;
            if attachment == Attachment::None {
                continue;
            }
            if let Err(error) = self.attach(&id, &transcript, attachment).await {
                tracing::warn!(session_id = %id, ?error, "could not reattach after reconnecting");
            }
        }
    }

    fn replaying(&self, session_id: &str) -> bool {
        self.attaching
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .any(|attaching| attaching == session_id)
    }

    async fn answered(
        &self,
        id: u64,
        outcome: Result<Value, Failure>,
        folds: &mut HashMap<String, Fold>,
    ) {
        let attaching = self
            .attaching
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&id);
        if let Some(session_id) = attaching {
            if let Ok(attached) = &outcome {
                self.adopt_attach_reply(&session_id, attached).await;
            }
            self.settle_cut_off(&session_id, outcome.is_ok(), folds)
                .await;
        }
        let awaiting = self.lock_awaiting().remove(&id);
        if let (Some(awaiting), Ok(answered)) = (awaiting, &outcome) {
            match awaiting {
                Awaiting::Created => self.adopt_created(answered).await,
                Awaiting::Configured(session_id) => {
                    self.adopt_config_reply(&session_id, answered).await;
                }
                Awaiting::Steered {
                    session_id,
                    prompt,
                    accepted,
                    ..
                } => {
                    let recorded = self
                        .adopt_steer_reply(&session_id, prompt, answered, folds)
                        .await;
                    if let (Some(message_id), Some(accepted)) = (recorded, accepted) {
                        let _ = accepted.send(Ok(message_id));
                    }
                }
                Awaiting::Rewound {
                    session_id,
                    keep_through,
                } => {
                    self.adopt_rewind_reply(&session_id, keep_through.as_deref(), folds)
                        .await;
                }
            }
        }
        let (turn, unstarted) = {
            let mut prompts = self.lock_prompts();
            (prompts.turns.remove(&id), prompts.take_unstarted(id))
        };
        match (turn, unstarted) {
            (Some(session_id), Some(asked)) => {
                let refused = match &outcome {
                    Err(failure) => rejection(&session_id, failure),
                    Ok(_) => {
                        RpcError::request_cancelled("hydra ended the prompt before starting it")
                    }
                };
                let _ = asked.accepted.send(Err(refused));
            }
            (Some(session_id), None) => self.turn_answered(&session_id, &outcome, folds).await,
            (None, _) => {}
        }
        self.upstream().resolve(id, outcome);
    }

    async fn refresh_headline(&self, session_id: &str) {
        let Some(transcript) = self.sessions.lock().await.get(session_id).cloned() else {
            return;
        };
        let headline = uniji_server::headline::headline(transcript.lock().await.entries());
        if let Some(event) = self.list.lock().await.set_headline(session_id, headline) {
            let _ = self.events.send(event);
        }
    }

    /// The fold keeps no block that carries bytes, so an agent's becomes a link to a
    /// held copy `_sh.uniji/file/fetch` serves.
    fn link_agent_media(&self, session_id: &str, mut params: Value) -> Value {
        let held = upload::update_media(&mut params);
        if held.is_empty() {
            return params;
        }
        let mut uploads = self.lock_uploads();
        for (block, media) in held {
            *block = uploads.keep_sent(session_id, &media.name, &media.mime_type, media.data);
        }
        params
    }

    fn made_in(&self, session_id: &str, cwd: &Path) {
        self.lock_made_in()
            .insert(session_id.to_string(), cwd.to_path_buf());
    }

    /// Where the session's agent runs: as this hub made it, else as hydra lists it.
    async fn agent_dir(&self, session_id: &str) -> Option<PathBuf> {
        let made_in = self.lock_made_in().get(session_id).cloned();
        match made_in {
            Some(cwd) => Some(cwd),
            None => self.list.lock().await.cwd_of(session_id),
        }
    }

    /// `update` with its paths resolved against the directory the session's agent runs in.
    async fn lifted(&self, session_id: &str, mut update: SessionUpdate) -> fold::FoldUpdate {
        let dir = self.agent_dir(session_id).await;
        uniji_server::agent_path::resolve_update(&mut update, dir.as_deref());
        fold::FoldUpdate::from(update)
    }

    async fn fold_update(&self, params: Value, folds: &mut HashMap<String, Fold>) {
        let Some(session_id) = params.get("sessionId").and_then(Value::as_str) else {
            return;
        };
        let Some(transcript) = self.sessions.lock().await.get(session_id).cloned() else {
            return;
        };
        let meta = params.pointer("/_meta/hydra-acp");
        let read = |key: &str| meta.and_then(|meta| meta.get(key)).and_then(Value::as_u64);
        let origin = Origin {
            seq: read("seq"),
            recorded_at: read("recordedAt"),
        };
        if let Some(seq) = origin.seq
            && transcript.lock().await.holds(seq)
        {
            return;
        }
        let session_id = session_id.to_string();
        let live = !self.replaying(&session_id) || self.is_cut_off(&session_id);
        let fold = folds.entry(session_id.clone()).or_default();
        let sink = Sink {
            session_id: &session_id,
            transcript: &transcript,
            events: &self.events,
            origin,
        };
        let kind = params
            .pointer("/update/sessionUpdate")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let between_turns = is_synthetic(&params["update"]) && !transcript.lock().await.turn_open();
        match kind.as_str() {
            "agent_message_chunk" if between_turns => {
                synthetic_notice(&sink, &params["update"]).await;
            }
            "prompt_received" => {
                *fold = Fold::received(&params["update"]);
                transcript.lock().await.running = true;
            }
            "turn_complete" => {
                let stop_reason = params
                    .pointer("/update/stopReason")
                    .and_then(Value::as_str)
                    .unwrap_or(END_TURN)
                    .to_string();
                let open = transcript.lock().await.turn_open();
                if open {
                    end_turn(&sink, stop_reason, live).await;
                }
                folds.insert(session_id.clone(), Fold::default());
            }
            // The notice of our own rewind is left to hydra's reply, which cuts.
            "_hydra_history_truncated" => {
                let keep_through = params
                    .pointer("/update/keepThrough")
                    .and_then(Value::as_str);
                if !self.rewinding(&session_id, keep_through)
                    && transcript.lock().await.cut_after_turn(keep_through)
                {
                    *fold = Fold::default();
                    self.transcript_replaced(&session_id);
                }
            }
            "permission_resolved" => {
                self.permission_withdrawn(&session_id, &params["update"])
                    .await;
            }
            "user_message_chunk" if fold.prompt.is_some() => {
                let params = self.link_agent_media(&session_id, params);
                read_prompt(&sink, fold, &params["update"]).await;
            }
            // ACP: a notice is not history, so hydra's replay of one is not relayed.
            "notice" if !live => {}
            "plan_removed" if !live => replayed_plan_removal(&sink, fold, &params["update"]).await,
            "terminal_update" | "terminal_output_chunk" => {
                fold.prompt = None;
                let update = without_terminal_capabilities(&params["update"]);
                fold::fold_terminal_item(&sink, &mut fold.turn, &update).await;
            }
            _ => match serde_json::from_value::<SessionNotification>(
                self.link_agent_media(&session_id, params),
            ) {
                Ok(notification) => {
                    let update = self.lifted(&session_id, notification.update).await;
                    if update.is_agent_output() {
                        fold.prompt = None;
                    }
                    fold::handle_update(&sink, update, &mut fold.turn).await;
                }
                Err(_) => {
                    tracing::debug!(%session_id, kind, "no Uniji reading of this hydra update");
                }
            },
        }
        if let Some(seq) = origin.seq {
            transcript.lock().await.folded(seq);
        }
    }
}

/// hydra's `broadcastSyntheticText`: daemon text it never records, such as
/// the workspace drift notice it sends after `turn_complete`.
fn is_synthetic(update: &Value) -> bool {
    update.pointer("/_meta/hydra-acp/synthetic") == Some(&Value::Bool(true))
}

/// Outside a turn, as an agent message it would open one nothing ends.
async fn synthetic_notice(sink: &Sink<'_>, update: &Value) {
    let text = update
        .pointer("/content/text")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .trim();
    if text.is_empty() {
        return;
    }
    let notice = v2::Notice::new(v2::NoticeSeverity::Info, text);
    sink.change_session(SessionChange::Notice(notice)).await;
}

/// The plan emptied, as live, with no removal relayed: a notice is not history either.
async fn replayed_plan_removal(sink: &Sink<'_>, fold: &mut Fold, update: &Value) {
    fold.prompt = None;
    if let Some(plan_id) = update.get("planId").and_then(Value::as_str) {
        fold::empty_plan(sink, plan_id).await;
    }
}

/// The fold drops a user message heard before any agent output, as the echo
/// of a prompt its host recorded; here no host did, so the prompt is read here.
async fn read_prompt(sink: &Sink<'_>, fold: &mut Fold, update: &Value) {
    let Some(prompt) = fold.prompt.as_mut() else {
        return;
    };
    let Some(block) = update
        .get("content")
        .and_then(|content| lift_v1::<_, v2::ContentBlock>(content).ok())
        .filter(fold::is_kept_block)
    else {
        return;
    };
    let message_id = update
        .get("messageId")
        .and_then(Value::as_str)
        .map(ToString::to_string);
    let continuing = prompt.entry_id.filter(|_| prompt.message_id == message_id);
    if let Some(entry_id) = continuing {
        if let Ok(chunk) = serde_json::to_value(&block) {
            sink.append(entry_id, chunk).await;
        }
        return;
    }
    let named = message_id.clone();
    let sender = prompt.sender.take();
    let entry_id = sink
        .record(move |id| {
            let message_id = named.unwrap_or_else(|| fold::minted_message_id(id));
            let message = v2::UserMessage::new(message_id).content(vec![block]);
            EntryBody::prompt(message, sender.map(|sender| sender.session_id))
        })
        .await;
    fold.turn.interpose(entry_id);
    *prompt = Prompt {
        message_id,
        entry_id: Some(entry_id),
        sender: None,
    };
}

/// hydra's `sentBy` names a session only once it has checked hydra lists it
/// (`daemon/sent-by.ts` `normalizeSentBy`).
fn hydra_sender(update: &Value) -> Option<uniji_server::sender::Sender> {
    let sent_by = update.get("sentBy")?;
    let session_id = sent_by.get("fromSession")?.as_str()?;
    Some(uniji_server::sender::Sender {
        session_id: session_id.to_string(),
        title: sent_by
            .get("fromSessionTitle")
            .and_then(Value::as_str)
            .filter(|title| !title.is_empty())
            .map(str::to_string),
    })
}

async fn ask_upstream(
    upstream: &Upstream,
    session_id: &str,
    method: &str,
    params: Value,
) -> Result<Value, RpcError> {
    upstream
        .start(method, params)
        .map_err(|error| RpcError::unreachable(format!("{error:#}")))?
        .answer()
        .await
        .map_err(|error| refusal(session_id, &error))
}

/// Spawned by its caller, since a client that disconnects aborts its request's
/// future; unlisted, unadopted, and deleted whatever happened.
async fn throwaway_preview(
    upstream: Arc<Upstream>,
    agent_id: String,
    cwd: String,
    config: Vec<InitialSessionConfigOption>,
) -> Result<Vec<SessionConfigOption>, RpcError> {
    let created = ask_upstream(
        &upstream,
        "",
        "session/new",
        json!({
            "cwd": cwd,
            "mcpServers": [],
            "_meta": {"hydra-acp": {"agentId": agent_id}},
        }),
    )
    .await
    .map_err(|error| unstartable(&cwd, error))?;
    let id = created
        .get("sessionId")
        .and_then(Value::as_str)
        .ok_or_else(|| RpcError::internal_error("hydra's session/new named no session"))?
        .to_string();
    let mut options = declared_options(created.get("modes"), &created).unwrap_or_default();
    for starting in config {
        let config_id = starting.config_id.clone();
        let value = uniji_server::model_config::upstream_value(
            &options,
            &starting.config_id.0,
            &starting.value,
        );
        let set = SetSessionConfigOptionRequest::new(id.clone(), starting.config_id, value);
        let Ok(request) = serde_json::to_value(&set) else {
            continue;
        };
        match ask_upstream(&upstream, &id, "session/set_config_option", request).await {
            Ok(answered) => {
                if let Some(declared) = declared_options(None, &answered) {
                    options = declared;
                }
            }
            Err(error) => {
                tracing::debug!(session_id = %id, %config_id, ?error, "hydra refused a previewed value");
            }
        }
    }
    if let Err(error) =
        ask_upstream(&upstream, &id, "session/delete", json!({"sessionId": id})).await
    {
        return Err(RpcError::agent_failed(
            format!("deleting hydra's preview session {id}: {error:?}"),
            None,
        )
        .with_member("cleanupSessionId", &id));
    }
    Ok(options)
}

fn absolute_text(config: &Value, key: &str) -> Option<String> {
    config
        .get(key)
        .and_then(Value::as_str)
        .filter(|text| Path::new(text).is_absolute())
        .map(ToString::to_string)
}

/// hydra 0.1.207 reports a missing `cwd` as the agent's command missing,
/// since Node's `spawn` says ENOENT for either.
/// hydra 0.1.207 answers a `required` workspace it cannot make with -32603
/// (`session-manager.ts` `resolveWorkspace`).
fn not_created(cwd: &str, error: RpcError) -> RpcError {
    match error
        .message
        .split_once("isolation required but unavailable: ")
    {
        Some((_, reason)) => refused_workspace(cwd, reason),
        None => unstartable(cwd, error),
    }
}

/// The reasons are hydra 0.1.222's (`git-provider.ts` `createWorkspace`).
fn refused_workspace(cwd: &str, reason: &str) -> RpcError {
    let message = format!("hydra cannot make a worktree: {reason}");
    if reason.contains("is not a git repository (or git is unavailable)") {
        RpcError::not_a_repository(cwd, message)
    } else if reason.contains("has no commits yet") {
        RpcError::no_commits(cwd, message)
    } else {
        RpcError::worktree_failed(cwd, message, Some(reason))
    }
}

fn unstartable(cwd: &str, error: RpcError) -> RpcError {
    if !(error.message.contains("failed to start: spawn") && error.message.contains("ENOENT")) {
        return error;
    }
    let reported = error.message.lines().next().unwrap_or_default();
    RpcError {
        message: format!(
            "{cwd} does not exist on hydra's host, or hydra cannot start the agent there ({reported})"
        ),
        ..error
    }
}

fn preview_key(agent_id: &str, cwd: &str, config: &[InitialSessionConfigOption]) -> String {
    json!([agent_id, cwd, config]).to_string()
}

fn declared_options(modes: Option<&Value>, reply: &Value) -> Option<Vec<SessionConfigOption>> {
    Declaration::loaded(
        modes,
        reply
            .get("configOptions")
            .and_then(Value::as_array)
            .map(Vec::as_slice),
    )
    .map(|declared| declared.options)
}

fn refusal(session_id: &str, error: &anyhow::Error) -> RpcError {
    match error.downcast_ref::<Failure>() {
        Some(failure) => rejection(session_id, failure),
        None => RpcError::unreachable(format!("{error:#}")),
    }
}

/// hydra answers -32600 to a rewind of a session at work, on a turn or a compaction, and -32602
/// to a prompt it does not hold (`session-manager.ts` `rewindSession`).
fn rewind_refusal(session_id: &str, error: &anyhow::Error) -> RpcError {
    let refused = refusal(session_id, error);
    match refused.code {
        error_code::INVALID_REQUEST => RpcError::new(error_code::TURN_RUNNING, refused.message),
        error_code::INVALID_PARAMS if refused.reason().is_none() => {
            RpcError::no_fork_point(refused.message.clone(), Some(&refused.message))
        }
        _ => refused,
    }
}

fn session_gone(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<Failure>()
        .is_some_and(|failure| failure.code == HYDRA_SESSION_NOT_FOUND)
}

/// What hydra may answer a fork's rewind while `Session.seedFromFork` runs.
fn not_settled_yet(error: &RpcError) -> bool {
    error.code == error_code::INVALID_REQUEST || error.reason() == Some("sessionReadOnly")
}

/// hydra's own codes collide with Uniji's, so each is mapped by meaning and none
/// passes through.
fn rejection(session_id: &str, failure: &Failure) -> RpcError {
    match failure.code {
        HYDRA_SESSION_NOT_FOUND => RpcError::unknown_session(session_id),
        HYDRA_PERMISSION_DENIED | HYDRA_ALREADY_ATTACHED => RpcError::session_read_only(
            format!("hydra refused the request: {}", failure.message),
            Some(&failure.message),
        ),
        error_code::PARSE_ERROR
        | error_code::INVALID_REQUEST
        | error_code::METHOD_NOT_FOUND
        | error_code::INVALID_PARAMS => RpcError::new(failure.code, failure.message.clone()),
        _ => RpcError::agent_failed(failure.to_string(), Some(&failure.message)),
    }
}

async fn poll(hub: Weak<Hub>) {
    let mut ticks = tokio::time::interval(POLL_EVERY);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ticks.tick().await;
    loop {
        ticks.tick().await;
        let Some(hub) = hub.upgrade() else { return };
        if let Err(error) = hub.poll_sessions().await {
            tracing::debug!("polling hydra's session list: {error:#}");
        }
    }
}

/// Beside [`poll`], not in it: a page holds a whole turn, whose download must
/// not hold up the list.
async fn poll_signals(hub: Weak<Hub>) {
    let mut ticks = tokio::time::interval(POLL_EVERY);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ticks.tick().await;
    loop {
        ticks.tick().await;
        let Some(hub) = hub.upgrade() else { return };
        hub.read_signals().await;
    }
}

async fn pump(hub: Weak<Hub>, mut frames: Frames) {
    let mut folds = HashMap::new();
    loop {
        loop {
            let Some(received) = expiring(&hub, &mut folds, frames.recv()).await else {
                return;
            };
            let Some(frame) = received else { break };
            let Some(hub) = hub.upgrade() else { return };
            match frame {
                Frame::Response { id, outcome } => hub.answered(id, outcome, &mut folds).await,
                Frame::Notification { method, params } => match method.as_str() {
                    "session/update" => {
                        let id = params
                            .get("sessionId")
                            .and_then(Value::as_str)
                            .map(str::to_string);
                        hub.fold_update(params, &mut folds).await;
                        if let Some(id) = id {
                            hub.refresh_headline(&id).await;
                        }
                    }
                    "hydra-acp/prompt_queue/added" => hub.queued(&params).await,
                    "hydra-acp/prompt_queue/removed" => hub.dequeued(&params, &mut folds).await,
                    "hydra-acp/session/closed" => {
                        if let Some(id) = params.get("sessionId").and_then(Value::as_str) {
                            hub.detach(id).await;
                        }
                    }
                    _ => tracing::debug!(%method, "no Uniji reading of this hydra notification"),
                },
                Frame::Request { id, method, params } => match method.as_str() {
                    "session/request_permission" => {
                        hub.permission_asked(id, &params, &mut folds).await;
                    }
                    _ => {
                        let _ = hub
                            .upstream()
                            .refuse(id, error_code::METHOD_NOT_FOUND, &method);
                    }
                },
            }
        }
        {
            let Some(hub) = hub.upgrade() else { return };
            hub.forget_unanswered_rewinds(&mut folds).await;
            hub.upstream().abandon();
            hub.lock_prompts().orphan();
            hub.forget_permissions().await;
            hub.lock_awaiting().clear();
            hub.attaching
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clear();
            hub.cut_off_turns().await;
            hub.upstream_link
                .lost(BackendLink::Reconnecting, "connection to hydra closed");
        }
        let Some((hub, reconnected)) = reconnect(&hub, &mut folds).await else {
            return;
        };
        frames = reconnected;
        tokio::spawn(async move { hub.after_reconnect().await });
    }
}

/// Holds the hub only between attempts' reads, so a hub dropped while its
/// host is down ends the retries rather than being kept alive by them.
async fn reconnect(
    hub: &Weak<Hub>,
    folds: &mut HashMap<String, Fold>,
) -> Option<(Arc<Hub>, Frames)> {
    let mut wait = RECONNECT_FIRST;
    loop {
        expiring(hub, folds, tokio::time::sleep(wait)).await?;
        let (url, token, liveness) = {
            let hub = hub.upgrade()?;
            (hub.url.clone(), hub.token.clone(), hub.liveness)
        };
        let connecting = Box::pin(Upstream::connect(&url, &token, liveness));
        match expiring(hub, folds, connecting).await? {
            Ok((upstream, frames, _)) => {
                let hub = hub.upgrade()?;
                *hub.upstream
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = upstream;
                hub.upstream_link.live();
                return Some((hub, frames));
            }
            Err(error) => {
                tracing::warn!("reconnecting to hydra: {error:#}");
                wait = (wait * 2).min(RECONNECT_MOST);
            }
        }
    }
}

/// Every wait of the pump's, so a cut-off turn no re-attach settles ends on
/// time whether the link is up, down or mid-attempt.
async fn expiring<T>(
    hub: &Weak<Hub>,
    folds: &mut HashMap<String, Fold>,
    waiting: impl Future<Output = T>,
) -> Option<T> {
    tokio::pin!(waiting);
    loop {
        let due = hub.upgrade()?.unresumed_at();
        // An overdue turn ends ahead of a frame ready alongside it, which may
        // be the attach reply that would otherwise settle it.
        tokio::select! {
            biased;
            () = until(due) => hub.upgrade()?.end_unresumed(folds).await,
            done = &mut waiting => return Some(done),
        }
    }
}

async fn until(due: Option<Instant>) {
    match due {
        Some(due) => tokio::time::sleep_until(due).await,
        None => std::future::pending().await,
    }
}

fn starting_archive(record: &str) -> Archive {
    Archive::parse(record).unwrap_or_else(|error| {
        tracing::warn!("leaving the stored archive as it is: {error:#}");
        Archive::unreadable()
    })
}

/// Hydra cannot stop a terminal, so an agent's `capabilities.cancel` is not passed on.
fn without_terminal_capabilities(update: &Value) -> Value {
    let mut update = update.clone();
    if let Some(fields) = update.as_object_mut() {
        fields.remove("capabilities");
    }
    update
}

#[cfg(test)]
mod refusal_tests {
    use super::*;

    fn failure(code: i64) -> Failure {
        Failure {
            code,
            message: "said".into(),
            data: None,
        }
    }

    #[test]
    fn a_session_hydra_will_not_let_this_connection_drive_is_read_only() {
        for code in [HYDRA_PERMISSION_DENIED, HYDRA_ALREADY_ATTACHED] {
            let refused = rejection("s", &failure(code));
            assert_eq!(refused.code, error_code::INVALID_PARAMS);
            assert_eq!(refused.reason(), Some("sessionReadOnly"));
            assert!(not_settled_yet(&refused));
        }
    }

    #[test]
    fn hydras_own_failure_is_agent_failed_and_a_lost_answer_unreachable() {
        let failed = rejection("s", &failure(-32603));
        assert_eq!(failed.code, error_code::AGENT_UNAVAILABLE);
        assert_eq!(failed.reason(), Some("agentFailed"));
        assert!(!not_settled_yet(&failed));

        let lost = refusal("s", &anyhow::Error::new(crate::upstream::Closed));
        assert_eq!(lost.code, error_code::AGENT_UNAVAILABLE);
        assert_eq!(lost.reason(), Some("unreachable"));
    }

    #[test]
    fn a_fork_still_waits_on_hydras_passed_through_invalid_request() {
        assert!(not_settled_yet(&rejection(
            "s",
            &failure(error_code::INVALID_REQUEST)
        )));
        assert!(!not_settled_yet(&rejection(
            "s",
            &failure(error_code::INVALID_PARAMS)
        )));
    }
}
