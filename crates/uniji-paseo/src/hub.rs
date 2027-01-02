//! The translator's state: Paseo's agents as Uniji sessions, the transcripts
//! folded so far, and the verbs a Uniji client calls against them.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use anyhow::{Context, Result};
use serde_json::{Value, json};
use tokio::sync::{Mutex, broadcast, mpsc, oneshot, watch};
use tokio::time::Instant;
use uniji_protocol::IndexMap;
use uniji_protocol::directory::{DirectoryListing, ListDirectoryRequest};
use uniji_protocol::elicitation::{
    CreateElicitationResponse, ElicitationAction, ElicitationId, ElicitationRequestedNotification,
    ElicitationResolvedNotification, ElicitationSchema, RespondElicitationRequest,
    RespondElicitationResponse,
};
use uniji_protocol::entry::v2;
use uniji_protocol::entry::{ElicitationBody, EntryBody, TranscriptEntry, TurnIndex};
use uniji_protocol::envelope::{NoDefault, TooLarge, TooLargeOf};
use uniji_protocol::envelope::{RpcError, error_code};
use uniji_protocol::event::Event;
use uniji_protocol::file::UploadFileRequest;
use uniji_protocol::file::{FetchFileRequest, PreviewSize};
use uniji_protocol::initialize::{AdvertisedAgent, UpstreamCapability};
use uniji_protocol::permission::{PermissionResolvedNotification, RespondPermissionRequest};
use uniji_protocol::prompt::{
    BlobResourceContents, ContentBlock, file_path, media_id, media_uri, upload_id,
};
use uniji_protocol::prompt::{CancelSessionNotification, PromptRequest, check_prompt};
use uniji_protocol::sequence::Seq;
use uniji_protocol::session::{
    ArchiveSessionRequest, ArchiveSessionResponse, DeleteSessionRequest, DeleteSessionResponse,
    ForkCapability, ForkHistory, ForkSessionRequest, ListSessionsRequest, ListSessionsRequestExt,
    ListSessionsResponse, MarkReadRequest, MarkReadResponse, NewSessionRequest, NewSessionResponse,
    OpenSessionRequest, OpenSessionResponse, PageRequest, PageResponse, ResumeSessionRequest,
    ResumeSessionResponse, RewindMode, RewindRequest, SessionChangedNotification,
    SessionCommandsChangedNotification, SessionDeletedNotification, SessionInfo, SessionState,
    SessionUsageChangedNotification, UnarchiveSessionRequest, UnarchiveSessionResponse,
};
use uniji_protocol::session_options::{
    InitialSessionConfigOption, SessionConfigChangedNotification, SessionConfigOption,
    SessionOptionsMeta, SessionOptionsRequest, SessionOptionsResponse,
    SetSessionConfigOptionRequest, SetSessionConfigOptionResponse,
};
use uniji_server::asks::Resolutions;
use uniji_server::backend::{Numbered, Withdraw, encoded};
use uniji_server::file_links::{self, Found, sniff};
use uniji_server::hand_over::HandOvers;
use uniji_server::question_id;
use uniji_server::questions::Pending;
use uniji_server::sender;
use uniji_server::serve::EVENT_BACKLOG;
use uniji_server::snapshot::SnapshotHold;
use uniji_server::submissions::Submissions;
use uniji_server::sync::locked;
use uniji_server::transcript::transcript_replaced;
use uniji_server::upload;

use uniji_protocol::account::AccountListResponse;

use crate::accounts;
use crate::file_links::Lookup;
use crate::fold::{self, CANCELLED, END_TURN, Echo, Emitted, Transcript, millis};
use crate::held::HeldFiles;
use crate::kept::{Kept, KeptImage, SentImage};
use crate::map::{self, PaseoPrompt};
use crate::media;
use crate::recall::Recall;
use crate::upstream::{self, Pushes, Refused, ServerInfo, Upstream};
use crate::wire::{
    self, AgentProfile, AgentSnapshot, AgentStream, AgentUpdate, CheckoutStatus, ExplorerDirectory,
    ModelDefinition, PermissionRequest, ProfileLaunch, Project, ProviderEntry, Request,
    StreamEvent, SubagentDescriptor, SubagentUpdate, TimelinePage, UsageReportEntry,
};
use uniji_server::accounts::Accounts;
use uniji_server::command_record::CommandRecord;

mod deletion;
mod session;
mod title;
use session::{Fold, Headline, Session, transcript_mut};

pub(crate) type Broadcast = broadcast::Sender<Emitted>;

/// why: `headline` walks back past turn ends and finished plans, so the last
/// row alone can have nothing to say.
const HEADLINE_TAIL: u64 = 20;

#[derive(Default)]
struct Inner {
    /// By agent id; [`Hub::remove`] forgets a session by dropping its record.
    sessions: HashMap<String, Session>,
    /// Whether the last read of Paseo's list reached its last page.
    whole: bool,
    /// What `session/options` lists, by provider and directory.
    command_record: CommandRecord,
    command_tickets: u64,
    permissions: IndexMap<String, PendingPermission>,
    outcomes: Resolutions<v2::RequestPermissionOutcome>,
    elicitations: HashMap<String, PendingElicitation>,
    responses: Resolutions<CreateElicitationResponse>,
    answers_begun: Attempt,
    elicitations_raised: u64,
    /// why: Paseo's agent snapshots can still list a permission after its
    /// resolution arrived, and re-announcing it strands the client's sheet.
    resolved: HashSet<String>,
    /// Requests a snapshot withdrew, whose entry Paseo's late resolution amends.
    withdrawn: HashMap<String, Withdrawal>,
    withdrawals_noted: u64,
    /// When each pending request reached the translator, by Paseo's request id.
    arrived: HashMap<String, u64>,
    models: HashMap<String, Vec<ModelDefinition>>,
    adapters: Vec<AdvertisedAgent>,
    sessions_seq: Seq,
    /// Paseo's `uploaded_file` for each `uniji://upload/<id>`, the images people
    /// sent inline, which Paseo keeps nowhere, and each prompt's echo.
    kept: Kept,
    accounts: Accounts,
    /// By `cwd`, once asked for; `None` when Paseo could not answer.
    checkouts: HashMap<String, Option<CheckoutStatus>>,
    /// The last hub's readings, standing in for a `cwd` this one has not read.
    recalled_checkouts: HashMap<String, CheckoutStatus>,
    recall: Arc<Recall>,
    /// While a re-read's pages are in flight, every agent a push wrote, whose
    /// state is then newer than the pages'.
    reread_touched: Option<HashSet<String>>,
}

impl Inner {
    fn agents(&self) -> impl Iterator<Item = &AgentSnapshot> {
        self.sessions
            .values()
            .filter_map(|session| session.agent.as_ref())
    }

    fn agent(&self, id: &str) -> Option<&AgentSnapshot> {
        self.sessions.get(id)?.agent.as_ref()
    }

    fn summary(&self, id: &str) -> Option<&SessionInfo> {
        self.sessions.get(id)?.summary.as_ref()
    }

    fn transcript(&self, id: &str) -> Option<&Transcript> {
        self.sessions.get(id)?.transcript()
    }
}

struct PendingPermission {
    agent_id: String,
    request: PermissionRequest,
    answering: Option<PermissionAnswer>,
    answer_refused: watch::Sender<()>,
}

struct PermissionAnswer {
    attempt: Attempt,
    option_id: String,
    response: Value,
    settled: oneshot::Sender<PermissionSettled>,
}

impl PermissionAnswer {
    /// Whether Paseo's resolution is this answer's, rather than another client's. Paseo echoes
    /// the action picked, and the behavior alone when a request offers no action.
    fn is_the_one_in(&self, resolution: &Value) -> bool {
        ["selectedActionId", "behavior"]
            .into_iter()
            .filter_map(|key| Some((resolution.get(key)?, self.response.get(key)?)))
            .all(|(resolved, sent)| resolved == sent)
            && selected_action(resolution).is_some()
    }
}

#[derive(Debug, PartialEq, Eq)]
enum PermissionSettled {
    Accepted,
    AnsweredElsewhere,
    Refused(String),
}

enum PermissionBegun {
    Sent(SentAnswer<PermissionSettled>),
    InFlight(InFlight),
}

struct PendingElicitation {
    agent_id: String,
    request: PermissionRequest,
    params: ElicitationRequestedNotification,
    ordinal: u64,
    requested_at: u64,
    answering: Option<Answering>,
    answer_refused: watch::Sender<()>,
}

struct Withdrawal {
    agent_id: String,
    question: Option<(ElicitationId, ElicitationSchema)>,
    ordinal: u64,
}

/// Paseo sends the resolution right behind the snapshot, so only the newest
/// withdrawals can still be answered; one never answered is evicted here.
const WITHDRAWALS_KEPT: usize = 64;

struct Answering {
    attempt: Attempt,
    response: CreateElicitationResponse,
    settled: oneshot::Sender<Result<(), String>>,
}

enum Begun {
    Sent(SentAnswer<Result<(), String>>),
    InFlight(InFlight),
}

/// One answer sent to a request, which may be refused and followed by another.
type Attempt = u64;

/// The answer another has to wait behind.
struct InFlight {
    request_id: String,
    attempt: Attempt,
    refused: watch::Receiver<()>,
}

#[derive(Debug)]
struct SentAnswer<S> {
    agent_id: String,
    request_id: String,
    attempt: Attempt,
    response: Value,
    confirmed: oneshot::Receiver<S>,
}

const ANSWER_TIMEOUT: Duration = Duration::from_secs(30);

fn elicitation_body(asked: &PendingElicitation) -> ElicitationBody {
    let params = &asked.params;
    ElicitationBody::form(
        params.elicitation_id.clone(),
        params.tool_call_id.clone(),
        params.message.clone(),
        params.requested_schema.clone(),
        asked.requested_at,
    )
}

pub(crate) struct Hub {
    me: Weak<Self>,
    pub(crate) upstream: Arc<Upstream>,
    person_titles: uniji_server::title::PersonTitles,
    inner: Mutex<Inner>,
    opening: Mutex<()>,
    rereading: Mutex<()>,
    events: Broadcast,
    numbered: broadcast::Sender<Numbered>,
    /// The number of the last [`Numbered`] sent, which a replay names.
    sent: std::sync::Mutex<u64>,
    /// why: Paseo keeps a receipt per `messageId` on disk and refuses a reused
    /// one, so ids must stay unique across translator restarts.
    booted_at: u64,
    messages_sent: AtomicU64,
    hand_overs: HandOvers,
    pub(crate) submissions: Submissions<Withdraw>,
    info: ServerInfo,
    clients: watch::Sender<usize>,
    host: Host,
    sizing: mpsc::UnboundedSender<(String, PathBuf)>,
    held: std::sync::Mutex<HeldFiles>,
    /// How the first read of every agent ended, once it has.
    listed: watch::Sender<Option<Result<(), String>>>,
}

/// Paseo caches each usage report for five minutes, so reading more often
/// returns the same report. `packages/server/src/server/plugins/usage-sources/index.ts`
const ACCOUNTS_REFRESH: Duration = Duration::from_secs(300);
/// How long a prompt's answer waits for its user entry, matching the upstream
/// request timeout.
const RECORD_WAIT: Duration = Duration::from_secs(5);
/// Well inside the embedded open's deadline, which a home is not worth failing.
const HOME_WAIT: Duration = Duration::from_secs(3);
/// A preview or a `session/new` with `config` waits this long on each catalog
/// request, not the upstream's whole request timeout, before offering what answered.
const CATALOG_TIMEOUT: Duration = Duration::from_secs(10);
/// Bounds the checkouts read behind the open, so a client's own requests are not queued behind them.
const CHECKOUT_READS: usize = 4;
const USAGE_REPORTS: &str = "usage.list_reports.request";
const USAGE_REPORTS_END: &str = "usage.list_reports.response";

/// What the translator knows of the machine Paseo runs on: its own home and
/// directory when it runs there, else only the home Paseo's answers imply.
#[derive(Debug, Clone, Default)]
pub(crate) struct Host {
    pub home: Option<String>,
    pub default_cwd: Option<PathBuf>,
    pub files: HostFiles,
}

/// Where a path on Paseo's host is read.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum HostFiles {
    #[default]
    ThroughPaseo,
    OnThisDisk,
}

impl Host {
    pub(crate) fn local() -> Self {
        Self {
            home: std::env::var("HOME").ok(),
            default_cwd: std::env::current_dir().ok(),
            files: HostFiles::OnThisDisk,
        }
    }

    /// Paseo's wire names no home, but roots a `~/` query with no `cwd` there and
    /// answers it with absolute paths.
    async fn learned_through(self, upstream: &Upstream) -> Self {
        if self.files != HostFiles::ThroughPaseo || self.home.is_some() {
            return self;
        }
        let suggested = upstream.request(
            "directory_suggestions_request",
            json!({ "query": "~/", "includeFiles": true, "limit": 1 }),
        );
        let home = tokio::time::timeout(HOME_WAIT, suggested)
            .await
            .unwrap_or_else(|_| Err(anyhow::anyhow!("no answer within {HOME_WAIT:?}")))
            .map(|payload| {
                let path = payload["entries"][0]["path"]
                    .as_str()
                    .map(Path::new)
                    .filter(|path| path.is_absolute())?;
                Some(path.parent()?.to_str()?.to_owned())
            })
            .inspect_err(|error| tracing::debug!("no home: {error:#}"))
            .ok()
            .flatten();
        Self {
            default_cwd: home.as_ref().map(PathBuf::from),
            home,
            ..self
        }
    }
}

/// A connected client; accounts are read only while one is held.
pub(crate) struct Client(watch::Sender<usize>);

impl Drop for Client {
    fn drop(&mut self) {
        self.0.send_modify(|clients| *clients -= 1);
    }
}

type Reply = Result<Value, RpcError>;

/// Half the `image` crate's default allocation limit, which decoding must fit under.
/// <https://docs.rs/image/0.25.10/image/struct.Limits.html>
const MAX_PREVIEW_SOURCE: u64 = 256 * 1024 * 1024;
/// The most a file link's lookup reads through Paseo to type a file.
const LOOKUP_READ: u64 = 4 * 1024 * 1024;
const PREVIEW_READS: &str = "a preview reads";
const HELD_BUDGET: usize = 64 * 1024 * 1024;

enum Source {
    File {
        path: PathBuf,
        mime_type: String,
    },
    /// On this disk, wherever Paseo runs.
    Kept {
        path: PathBuf,
        mime_type: String,
    },
    Held {
        bytes: Arc<[u8]>,
        mime_type: String,
    },
}

struct History {
    entries: Vec<crate::wire::TimelineEntry>,
    epoch: Option<String>,
}

/// Paseo stamps `epoch` only beside a `seq`, on the rows it numbers; a frame
/// without one says nothing about the count.
fn other_epoch(held: Option<&str>, stream: &AgentStream) -> bool {
    matches!((held, stream.epoch.as_deref()), (Some(held), Some(row)) if held != row)
}

/// Paseo answering with a failure is `agentFailed`; a timeout or a lost
/// connection, with no answer to read, is `unreachable`.
fn upstream_failure(error: &anyhow::Error) -> RpcError {
    let message = format!("{error:#}");
    match error.downcast_ref::<Refused>() {
        Some(Refused { message: said, .. }) => RpcError::agent_failed(message, Some(said)),
        None => RpcError::unreachable(message),
    }
}

/// A lost connection is `unanswered` when Paseo may have acted on the request.
fn unanswered_or_refused(error: &anyhow::Error) -> RpcError {
    let failed = upstream_failure(error);
    if failed.reason() == Some("unreachable") {
        RpcError::unanswered(failed.message)
    } else {
        failed
    }
}

fn refused_or_unavailable(error: &anyhow::Error) -> RpcError {
    match error.downcast_ref::<Refused>() {
        Some(Refused { message, .. }) => RpcError::option_refused(message.clone(), Some(message)),
        None => RpcError::unreachable(format!("{error:#}")),
    }
}

fn too_large(limit: u64, reads: &str, size: Option<u64>, message: String) -> RpcError {
    let what = if reads == PREVIEW_READS {
        TooLargeOf::Preview
    } else {
        TooLargeOf::Fetch
    };
    RpcError::too_large(
        &TooLarge {
            what,
            limit,
            size,
            name: None,
        },
        message,
    )
}

fn over_limit(uri: &str, size: u64, limit: u64, reads: &str) -> RpcError {
    let message = format!("{uri} is {size} bytes, over the {limit} {reads}");
    too_large(limit, reads, Some(size), message)
}

/// The cursors an agent listing has followed, so a Paseo that repeats one, or
/// says more follow and gives none, ends the listing instead of paging it forever.
#[derive(Default)]
struct Pager {
    followed: HashSet<String>,
    cut_short: bool,
}

impl Pager {
    fn follow(&mut self, more: bool, next: Option<String>) -> Option<String> {
        if !more {
            return None;
        }
        let Some(next) = next else {
            tracing::warn!("Paseo said more agents follow but gave no cursor; listing stops here");
            self.cut_short = true;
            return None;
        };
        if self.followed.insert(next.clone()) {
            return Some(next);
        }
        tracing::warn!(cursor = %next, "Paseo repeated an agent page cursor; listing stops here");
        self.cut_short = true;
        None
    }
}

/// What the pages of Paseo's agent list held, and what is left to read about their agents.
#[derive(Default)]
struct AgentRead {
    listed: HashSet<String>,
    /// An entry had no id, so an agent missing from `listed` may be that one.
    unnamed: bool,
    cut_short: bool,
    /// Each agent whose headline is due, with the `updatedAt` to read it at.
    due: Vec<(String, u64)>,
    /// Each agent whose account is unknown, with its provider.
    unresolved: Vec<(String, String)>,
}

fn snapshots(entries: Vec<Value>) -> Vec<AgentSnapshot> {
    entries
        .into_iter()
        .filter_map(|mut entry| serde_json::from_value(entry.get_mut("agent")?.take()).ok())
        .collect()
}

/// Returns once `message_id`'s prompt is recorded.
async fn recorded(events: &mut broadcast::Receiver<Emitted>, session_id: &str, message_id: &str) {
    loop {
        match events.recv().await {
            Ok((Event::TranscriptEntry(params), _))
                if params.session_id == session_id
                    && params
                        .entry
                        .body
                        .prompt_message_id()
                        .is_some_and(|id| id.to_string() == message_id) =>
            {
                return;
            }
            Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => {}
            Err(broadcast::error::RecvError::Closed) => return,
        }
    }
}

/// Where Paseo's links go: the agent's fold, and the store a restart reads.
struct Folded<'h> {
    hub: &'h Hub,
    agent_id: &'h str,
}

impl file_links::Gains for Folded<'_> {
    async fn gain(&self, linked: Vec<file_links::Linked>) {
        let mut inner = self.hub.inner.lock().await;
        let Some(transcript) = transcript_mut(&mut inner.sessions, self.agent_id) else {
            return;
        };
        let out = transcript.link(&linked, now());
        inner.kept.keep_links(self.agent_id, &linked);
        self.hub.send(out);
    }
}

impl Hub {
    pub(crate) fn home(&self) -> Option<&str> {
        self.host.home.as_deref()
    }

    pub(crate) fn default_cwd(&self) -> Option<&str> {
        self.host.default_cwd.as_deref().and_then(Path::to_str)
    }

    #[cfg(test)]
    pub(crate) async fn start(upstream: Arc<Upstream>, info: ServerInfo) -> Result<Arc<Self>> {
        Self::start_hosted(upstream, info, Host::local(), Kept::default()).await
    }

    pub(crate) async fn start_hosted(
        upstream: Arc<Upstream>,
        info: ServerInfo,
        host: Host,
        kept: Kept,
    ) -> Result<Arc<Self>> {
        let hub = Self::open_hosted(upstream, info, host, kept, Arc::default()).await;
        hub.read_agents().await.map_err(anyhow::Error::msg)?;
        Ok(hub)
    }

    /// A hub that holds no agent until [`Hub::read_agents`] has read them.
    pub(crate) async fn open_hosted(
        upstream: Arc<Upstream>,
        info: ServerInfo,
        host: Host,
        kept: Kept,
        recall: Arc<Recall>,
    ) -> Arc<Self> {
        let recalled = recall.recalled();
        let sessions = recalled
            .headlines
            .into_iter()
            .map(|(id, (as_of, phrase))| {
                let headline = Headline {
                    requested: as_of,
                    as_of,
                    phrase,
                    fetching: false,
                };
                let session = Session {
                    headline,
                    ..Session::default()
                };
                (id, session)
            })
            .collect();
        let host = host.learned_through(&upstream).await;
        let (events, _) = broadcast::channel(EVENT_BACKLOG);
        let (numbered, _) = broadcast::channel(EVENT_BACKLOG);
        let (sizing, unsized_media) = mpsc::unbounded_channel();
        let hub = Arc::new_cyclic(|me| Self {
            me: me.clone(),
            upstream,
            person_titles: uniji_server::title::PersonTitles::default(),
            inner: Mutex::new(Inner {
                command_record: kept.dir().map_or_else(CommandRecord::default, |dir| {
                    CommandRecord::open(dir.join("commands.json"))
                }),
                kept,
                sessions,
                recalled_checkouts: recalled.checkouts,
                recall,
                ..Inner::default()
            }),
            opening: Mutex::new(()),
            rereading: Mutex::new(()),
            events,
            numbered,
            sent: std::sync::Mutex::default(),
            booted_at: now(),
            messages_sent: AtomicU64::new(0),
            hand_overs: HandOvers::default(),
            submissions: Submissions::remembering(),
            info,
            clients: watch::Sender::new(0),
            host,
            sizing,
            held: std::sync::Mutex::new(HeldFiles::new(HELD_BUDGET)),
            listed: watch::Sender::new(None),
        });
        tokio::spawn(Self::size_media(Arc::downgrade(&hub), unsized_media));
        hub.subscribe_checkouts().await;
        hub.refresh_adapters().await;
        hub
    }

    /// Reads every agent once, publishing each page as it lands; a later call
    /// returns how that read ended.
    pub(crate) async fn read_agents(self: &Arc<Self>) -> Result<(), String> {
        let _rereading = self.rereading.lock().await;
        if let Some(listed) = self.listed.borrow().clone() {
            return listed;
        }
        let mut read = AgentRead::default();
        let ended = self.read_agent_pages(true, &mut read).await;
        {
            let mut inner = self.inner.lock().await;
            inner.reread_touched = None;
            inner.whole = ended.is_ok() && !read.cut_short;
        }
        let listed = match ended {
            Ok(()) => {
                self.seed_subagents().await;
                let reading = Arc::clone(self);
                tokio::spawn(async move { reading.read_listed_checkouts().await });
                self.follow_due(read);
                Ok(())
            }
            Err(error) => Err(format!("reading Paseo's agents: {error:#}")),
        };
        self.listed.send_replace(Some(listed.clone()));
        listed
    }

    /// Reads every page of Paseo's agent list, publishing each as it lands. The caller takes
    /// `reread_touched` once done.
    async fn read_agent_pages(&self, subscribe: bool, read: &mut AgentRead) -> Result<()> {
        self.inner.lock().await.reread_touched = Some(HashSet::new());
        let mut pager = Pager::default();
        let mut cursor = None;
        loop {
            let (entries, more, next) =
                self.fetch_agents_page(cursor.as_deref(), subscribe).await?;
            let mut out = Vec::new();
            let mut inner = self.inner.lock().await;
            self.take_page(&mut inner, entries, subscribe, read, &mut out);
            self.send(out);
            drop(inner);
            cursor = pager.follow(more, next);
            if cursor.is_none() {
                read.cut_short = pager.cut_short;
                return Ok(());
            }
        }
    }

    fn take_page(
        &self,
        inner: &mut Inner,
        entries: Vec<Value>,
        is_first_read: bool,
        read: &mut AgentRead,
        out: &mut Vec<Emitted>,
    ) {
        for entry in &entries {
            match entry.pointer("/agent/id").and_then(Value::as_str) {
                Some(id) => {
                    read.listed.insert(id.to_owned());
                }
                None => read.unnamed = true,
            }
        }
        for agent in snapshots(entries) {
            if inner
                .reread_touched
                .as_ref()
                .is_some_and(|touched| touched.contains(&agent.id))
            {
                continue;
            }
            if agent.archived_at.is_none()
                && let Some(as_of) = Self::due_headline(inner, &agent)
            {
                read.due.push((agent.id.clone(), as_of));
            }
            read.unresolved.extend(self.account_due(inner, &agent));
            tracing::debug!(agent = %agent.id, "agent listed");
            let was_listed = inner
                .sessions
                .get(&agent.id)
                .is_some_and(|session| session.summary.is_some());
            let mut changes = Vec::new();
            Self::upsert(inner, agent, &mut changes);
            // The archive can hold thousands of rows, and a list answered before this read ends
            // is partial, so a client that wants them asks again.
            if is_first_read && !was_listed {
                changes.retain(|(event, _)| !map::lists_an_archived_session(event));
            }
            out.append(&mut changes);
        }
    }

    fn follow_due(self: &Arc<Self>, read: AgentRead) {
        let AgentRead {
            due, unresolved, ..
        } = read;
        let refreshing = Arc::clone(self);
        tokio::spawn(async move {
            for (id, as_of) in due {
                Arc::clone(&refreshing).refresh_headline(id, as_of).await;
            }
        });
        let resolving = Arc::clone(self);
        tokio::spawn(async move {
            for (id, provider) in unresolved {
                resolving.resolve_account(id, provider).await;
            }
        });
    }

    /// Updates arrive only on change, so a sub-agent already open at start is
    /// learnt here, for running agents too: they may idle with it still open.
    async fn seed_subagents(&self) {
        let active: Vec<String> = {
            let inner = self.inner.lock().await;
            inner
                .agents()
                .filter(|agent| {
                    agent.archived_at.is_none()
                        && !matches!(
                            map::status(agent),
                            SessionState::Asleep | SessionState::Lost
                        )
                })
                .map(|agent| agent.id.clone())
                .collect()
        };
        let listed = futures::future::join_all(active.into_iter().map(|id| async move {
            let reply = self
                .upstream
                .request(
                    "agent.provider_subagents.list.request",
                    json!({ "parentAgentId": id }),
                )
                .await;
            (id, reply)
        }))
        .await;
        let mut inner = self.inner.lock().await;
        let mut out = Vec::new();
        for (id, reply) in listed {
            let subagents = reply.and_then(|payload| {
                Ok(serde_json::from_value::<Vec<SubagentDescriptor>>(
                    payload.get("subagents").cloned().unwrap_or_default(),
                )?)
            });
            match subagents {
                Ok(subagents) => {
                    for subagent in subagents {
                        Self::subagents_changed(
                            &mut inner,
                            SubagentUpdate::Upsert { subagent },
                            &mut out,
                        );
                    }
                }
                Err(error) => tracing::warn!(agent = %id, "no sub-agents listed: {error:#}"),
            }
        }
        Self::forget_unlisted_subagents(&mut inner);
        self.send(out);
    }

    /// Paseo pushes `checkout_status_update` for every workspace it observes,
    /// and none for a directory it does not.
    async fn subscribe_checkouts(&self) {
        if let Err(error) = self
            .upstream
            .request(
                "session.events.set_subscription.request",
                json!({ "events": ["checkout_status_update"] }),
            )
            .await
        {
            tracing::warn!("no checkout updates: {error:#}");
        }
    }

    /// The baseline a `cwd`'s pushes then move. Read once, on first use, so
    /// every row already published on that `cwd` is republished with it.
    async fn ensure_checkout(&self, cwd: &str) {
        if self.inner.lock().await.checkouts.contains_key(cwd) {
            return;
        }
        let status = self.read_checkout(cwd).await;
        let mut out = Vec::new();
        {
            let mut inner = self.inner.lock().await;
            if inner.checkouts.contains_key(cwd) {
                return;
            }
            inner.checkouts.insert(cwd.to_owned(), None);
            if let Some(status) = status {
                let status = CheckoutStatus {
                    cwd: cwd.to_owned(),
                    ..status
                };
                Self::checkout_changed(&mut inner, status, &mut out);
            }
        }
        self.send(out);
    }

    /// Newest first, since those are the rows a client draws and offers first.
    /// An archived agent's worktree may be gone, which Paseo reads as outside git.
    async fn read_listed_checkouts(&self) {
        let cwds: Vec<String> = {
            let inner = self.inner.lock().await;
            let mut agents: Vec<&AgentSnapshot> = inner
                .agents()
                .filter(|agent| agent.archived_at.is_none())
                .collect();
            agents.sort_by_key(|agent| std::cmp::Reverse(millis(&agent.created_at)));
            let mut seen = HashSet::new();
            agents
                .into_iter()
                .filter(|agent| seen.insert(agent.cwd.as_str()))
                .map(|agent| agent.cwd.clone())
                .collect()
        };
        futures::StreamExt::for_each_concurrent(
            futures::stream::iter(cwds),
            CHECKOUT_READS,
            |cwd| async move { self.ensure_checkout(&cwd).await },
        )
        .await;
    }

    async fn read_checkout(&self, cwd: &str) -> Option<CheckoutStatus> {
        self.upstream
            .request("checkout_status_request", json!({ "cwd": cwd }))
            .await
            .and_then(|payload| {
                serde_json::from_value::<CheckoutStatus>(payload).context("checkout status")
            })
            .inspect_err(|error| tracing::debug!(cwd, "no checkout status: {error:#}"))
            .ok()
    }

    async fn refresh_adapters(&self) {
        let entries = self
            .upstream
            .request("get_providers_snapshot_request", json!({}))
            .await
            .and_then(|payload| {
                serde_json::from_value::<Vec<ProviderEntry>>(
                    payload.get("entries").cloned().unwrap_or_default(),
                )
                .context("providers snapshot")
            });
        match entries {
            Ok(entries) => {
                let mut out = Vec::new();
                Self::providers_changed(&mut *self.inner.lock().await, &entries, &mut out);
                self.send(out);
            }
            Err(error) => tracing::warn!("no providers snapshot: {error:#}"),
        }
    }

    pub(crate) async fn adapters(&self) -> Vec<AdvertisedAgent> {
        self.inner.lock().await.adapters.clone()
    }

    async fn fetch_agents_page(
        &self,
        cursor: Option<&str>,
        subscribe: bool,
    ) -> Result<(Vec<Value>, bool, Option<String>)> {
        // Paseo's default order is `updatedAt` descending, so an agent updated
        // between two pages would jump behind the cursor (session.ts `agentsPager`).
        // Newest first: an embedded client fills its list from these pages as they land.
        let mut request = json!({
            "filter": { "includeArchived": true },
            "sort": [{ "key": "created_at", "direction": "desc" }],
            "page": { "limit": 200 },
        });
        match cursor {
            Some(cursor) => request["page"]["cursor"] = Value::from(cursor),
            None if subscribe => request["subscribe"] = json!({}),
            None => {}
        }
        let mut payload = self
            .upstream
            .request("fetch_agents_request", request)
            .await?;
        let entries = match payload.get_mut("entries").map(Value::take) {
            Some(Value::Array(entries)) => entries,
            _ => Vec::new(),
        };
        let has_more = payload
            .pointer("/pageInfo/hasMore")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let next = payload
            .pointer("/pageInfo/nextCursor")
            .and_then(Value::as_str)
            .map(str::to_string);
        Ok((entries, has_more, next))
    }

    /// What a push needs read from Paseo before it is folded under `inner`.
    async fn before_folding(&self, kind: &str, payload: &Value) {
        if kind == "agent_update"
            && let Some(cwd) = payload.pointer("/agent/cwd").and_then(Value::as_str)
        {
            self.ensure_checkout(cwd).await;
        }
        if kind == "agent_stream"
            && let Some(agent_id) = self.closing_turn(payload).await
        {
            self.link_open_turn(&agent_id).await;
        }
    }

    /// The agent whose open turn `payload` ends, by a turn event or by an item [`Self::apply`]
    /// would close it on.
    async fn closing_turn(&self, payload: &Value) -> Option<String> {
        let stream = serde_json::from_value::<AgentStream>(payload.clone()).ok()?;
        let closes = match &stream.event {
            StreamEvent::TurnCompleted
            | StreamEvent::TurnCanceled
            | StreamEvent::TurnFailed { .. } => true,
            StreamEvent::Timeline { item, turn_id } => {
                let inner = self.inner.lock().await;
                inner
                    .transcript(&stream.agent_id)
                    .filter(|transcript| stream.seq.is_none_or(|seq| seq > transcript.paseo_seq))
                    .is_some_and(|transcript| transcript.item_closes_turn(item, turn_id.as_deref()))
            }
            _ => false,
        };
        closes.then_some(stream.agent_id)
    }

    pub(crate) async fn pump(self: Arc<Self>, mut pushes: Pushes) -> Result<()> {
        while let Some(message) = pushes.recv().await {
            let kind = message
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            let payload = message.get("payload").cloned().unwrap_or(Value::Null);
            let mut out = Vec::new();
            let mut due = None;
            let mut unresolved = None;
            self.before_folding(&kind, &payload).await;
            let mut inner = self.inner.lock().await;
            match kind.as_str() {
                "agent_update" => match serde_json::from_value::<AgentUpdate>(payload) {
                    Ok(AgentUpdate::Upsert { agent }) => {
                        if agent.archived_at.is_none() {
                            due = Self::due_headline(&mut inner, &agent)
                                .map(|as_of| (agent.id.clone(), as_of));
                        }
                        unresolved = self.account_due(&mut inner, &agent);
                        Self::upsert(&mut inner, *agent, &mut out);
                    }
                    Ok(AgentUpdate::Remove { agent_id }) => {
                        Self::remove(&mut inner, &agent_id, &mut out);
                    }
                    Err(error) => tracing::warn!(%error, "undecodable agent_update"),
                },
                "agent_stream" => match serde_json::from_value::<AgentStream>(payload) {
                    Ok(stream) => self.stream_pushed(&mut inner, stream, &mut out),
                    Err(error) => tracing::warn!(%error, "undecodable agent_stream"),
                },
                "agent_permission_request" => {
                    let agent_id = payload
                        .get("agentId")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_string();
                    if let Some(request) = payload.get("request").cloned()
                        && let Ok(request) = serde_json::from_value::<PermissionRequest>(request)
                    {
                        Self::permission_requested(&mut inner, &agent_id, request, &mut out);
                    }
                }
                "agent_permission_resolved" => {
                    Self::permission_resolved_push(&mut inner, &payload, &mut out);
                }
                "rpc_error"
                    if payload.get("requestType").and_then(Value::as_str)
                        == Some("agent_permission_response") =>
                {
                    Self::reply_refused(&mut inner, &payload);
                }
                "providers_snapshot_update" => {
                    if let Some(entries) = payload.get("entries").cloned()
                        && let Ok(entries) = serde_json::from_value::<Vec<ProviderEntry>>(entries)
                    {
                        Self::providers_changed(&mut inner, &entries, &mut out);
                    }
                }
                "checkout_status_update" => match serde_json::from_value(payload) {
                    Ok(status) => Self::checkout_changed(&mut inner, status, &mut out),
                    Err(error) => tracing::warn!(%error, "undecodable checkout_status_update"),
                },
                "agent.provider_subagents.update" => match serde_json::from_value(payload) {
                    Ok(update) => Self::subagents_changed(&mut inner, update, &mut out),
                    Err(error) => tracing::warn!(%error, "undecodable provider_subagents.update"),
                },
                "agent.timeline.replacement" => {
                    if let Some(agent_id) = payload.get("agentId").and_then(Value::as_str) {
                        tracing::info!(agent = agent_id, "timeline replaced; dropping the fold");
                        Self::transcript_replaced(&mut inner, agent_id, &mut out);
                    }
                }
                _ => {}
            }
            self.relist_where_turns_ended(&out);
            self.send(out);
            drop(inner);
            if let Some((id, as_of)) = due {
                tokio::spawn(Arc::clone(&self).refresh_headline(id, as_of));
            }
            if let Some((id, provider)) = unresolved {
                let hub = Arc::clone(&self);
                tokio::spawn(async move { hub.resolve_account(id, provider).await });
            }
        }
        anyhow::bail!(
            self.upstream
                .ended()
                .unwrap_or_else(|| "paseo connection closed".into())
        )
    }

    pub(crate) fn advertises_accounts(&self) -> bool {
        self.info.usage_sources
    }

    pub(crate) fn upstream(&self) -> Option<UpstreamCapability> {
        self.info.upstream()
    }

    pub(crate) fn connected(&self) -> Client {
        self.clients.send_modify(|clients| *clients += 1);
        Client(self.clients.clone())
    }

    #[cfg(test)]
    pub(crate) fn client_count(&self) -> usize {
        *self.clients.borrow()
    }

    /// Everything a client hears from now on.
    pub(crate) fn greet(&self) -> broadcast::Receiver<Numbered> {
        self.numbered.subscribe()
    }

    /// Changes are sent under `inner`, so `hold` covers every one above the list's `seq`.
    pub(crate) async fn list_accounts(&self, hold: &SnapshotHold) -> AccountListResponse {
        let inner = self.inner.lock().await;
        hold.begin();
        inner.accounts.list()
    }

    pub(crate) async fn read_accounts(self: Arc<Self>) {
        if !self.advertises_accounts() {
            return;
        }
        let mut clients = self.clients.subscribe();
        while clients.wait_for(|clients| *clients > 0).await.is_ok() {
            self.refresh_accounts().await;
            tokio::time::sleep(ACCOUNTS_REFRESH).await;
        }
    }

    async fn refresh_accounts(&self) {
        let read = match self.usage_reports(json!({})).await {
            Ok(read) => read,
            Err(error) => {
                tracing::warn!("no usage reports: {error:#}");
                return;
            }
        };
        let mut inner = self.inner.lock().await;
        let mut events = Vec::new();
        inner
            .accounts
            .replace(read.iter().map(accounts::account).collect(), &mut events);
        let removed: HashSet<String> = events
            .iter()
            .filter_map(|(event, _)| match event {
                Event::AccountRemoved(params) => Some(params.account_id.clone()),
                _ => None,
            })
            .collect();
        Self::forget_accounts(&mut inner, &removed, &mut events);
        self.send(events);
    }

    /// Sessions on a removed account go back to unresolved, to be asked again.
    fn forget_accounts(inner: &mut Inner, removed: &HashSet<String>, out: &mut Vec<Emitted>) {
        let mut orphaned = Vec::new();
        for session in inner.sessions.values_mut() {
            if session
                .account
                .take_if(|account| removed.contains(account))
                .is_some()
            {
                orphaned.extend(session.summary.clone());
            }
        }
        for mut summary in orphaned {
            summary.uniji.account = None;
            Self::publish(inner, summary, out);
        }
    }

    /// A frame that does not decode fails the whole read, since a read missing
    /// a report would remove its account.
    async fn usage_reports(&self, fields: Value) -> Result<Vec<UsageReportEntry>> {
        let frames = self
            .upstream
            .request_collecting(USAGE_REPORTS, fields, USAGE_REPORTS_END)
            .await?;
        frames
            .into_iter()
            .map(|frame| {
                serde_json::from_value(frame.get("report").cloned().unwrap_or_default())
                    .context("undecodable usage report")
            })
            .collect()
    }

    fn account_due(&self, inner: &mut Inner, agent: &AgentSnapshot) -> Option<(String, String)> {
        if !self.advertises_accounts() || agent.archived_at.is_some() {
            return None;
        }
        let session = inner.sessions.entry(agent.id.clone()).or_default();
        let settled = session.account.is_some()
            || session
                .account_asked
                .is_some_and(|asked| asked.elapsed() < ACCOUNTS_REFRESH);
        if settled {
            return None;
        }
        session.account_asked = Some(Instant::now());
        Some((agent.id.clone(), agent.provider.clone()))
    }

    async fn resolve_account(&self, agent_id: String, provider: String) {
        let read = match self.usage_reports(json!({ "agentId": agent_id })).await {
            Ok(read) => read,
            Err(error) => {
                tracing::debug!(agent = %agent_id, "no account: {error:#}");
                return;
            }
        };
        let named = read
            .iter()
            .find(|entry| entry.source_id == provider)
            .or(read.first())
            .map(|entry| entry.id.clone());
        let mut inner = self.inner.lock().await;
        let mut out = Vec::new();
        for entry in &read {
            inner.accounts.update(accounts::account(entry), &mut out);
        }
        if let Some(account) = named
            && let Some(session) = inner.sessions.get_mut(&agent_id)
            && session.agent.is_some()
        {
            session.account_asked = None;
            session.account = Some(account.clone());
            if let Some(mut summary) = session.summary.clone() {
                summary.uniji.account = Some(account);
                Self::publish(&mut inner, summary, &mut out);
            }
        }
        self.send(out);
    }

    fn reply_refused(inner: &mut Inner, payload: &Value) {
        let request_id = payload
            .get("requestId")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let reason = payload
            .get("error")
            .and_then(Value::as_str)
            .unwrap_or("refused");
        tracing::warn!(request = request_id, "paseo refused a reply: {reason}");
        Self::answer_rejected(inner, request_id, reason);
    }

    fn permission_resolved_push(inner: &mut Inner, payload: &Value, out: &mut Vec<Emitted>) {
        let field = |key: &str| {
            payload
                .get(key)
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string()
        };
        let resolution = payload.get("resolution").cloned().unwrap_or(Value::Null);
        Self::permission_resolved(
            inner,
            &field("agentId"),
            &field("requestId"),
            &resolution,
            out,
        );
    }

    fn providers_changed(inner: &mut Inner, entries: &[ProviderEntry], out: &mut Vec<Emitted>) {
        inner.adapters = map::adapters(entries);
        Self::take_catalogs(inner, entries, out);
    }

    fn take_catalogs(inner: &mut Inner, entries: &[ProviderEntry], out: &mut Vec<Emitted>) {
        let mut relabelled = HashSet::new();
        for entry in entries.iter().filter(|entry| !entry.models.is_empty()) {
            inner
                .models
                .insert(entry.provider.clone(), entry.models.clone());
            relabelled.insert(entry.provider.as_str());
        }
        let agents: Vec<AgentSnapshot> = inner
            .agents()
            .filter(|agent| relabelled.contains(agent.provider.as_str()))
            .cloned()
            .collect();
        for agent in &agents {
            Self::refresh_row(inner, agent, out);
        }
    }

    /// A `cwd` no session was ever asked about is not one Paseo's pushes can move.
    fn checkout_changed(inner: &mut Inner, status: CheckoutStatus, out: &mut Vec<Emitted>) {
        if !inner.checkouts.contains_key(&status.cwd) {
            return;
        }
        let cwd = status.cwd.clone();
        inner.recall.checkout(&status);
        inner.checkouts.insert(cwd.clone(), Some(status));
        let agents: Vec<AgentSnapshot> = inner
            .agents()
            .filter(|agent| agent.cwd == cwd)
            .cloned()
            .collect();
        for agent in &agents {
            Self::refresh_row(inner, agent, out);
        }
    }

    fn summary_of(
        inner: &Inner,
        session: &Session,
        agent: &AgentSnapshot,
        config: &[SessionConfigOption],
    ) -> SessionInfo {
        let checkout = inner
            .checkouts
            .get(&agent.cwd)
            .and_then(Option::as_ref)
            .or_else(|| inner.recalled_checkouts.get(&agent.cwd));
        let mut summary = map::summary(
            agent,
            checkout,
            session.current_headline(),
            session.usage.clone(),
            config,
        );
        summary.uniji.account.clone_from(&session.account);
        if summary.uniji.last_error.is_none() && map::status(agent).has_turn() {
            // Paseo clears it as a turn starts
            summary.uniji.last_error = session
                .summary
                .as_ref()
                .and_then(|held| held.uniji.last_error.clone());
        }
        if agent.archived_at.is_some()
            && let Some(reason) = &session.handback_kept
            && let Some(checkout) = summary.uniji.checkout.as_deref_mut()
        {
            checkout.kept = Some(reason.clone());
        }
        summary.uniji.background = session.background();
        summary.uniji.capabilities.fork = Some(map::fork_capability());
        summary
    }

    fn subagents_changed(inner: &mut Inner, update: SubagentUpdate, out: &mut Vec<Emitted>) {
        let parent = match update {
            SubagentUpdate::Upsert { subagent } => {
                inner
                    .sessions
                    .entry(subagent.parent_agent_id.clone())
                    .or_default()
                    .subagents
                    .insert(subagent.id, subagent.status);
                subagent.parent_agent_id
            }
            SubagentUpdate::Remove {
                parent_agent_id,
                subagent_id,
            } => {
                if let Some(session) = inner.sessions.get_mut(&parent_agent_id) {
                    session.subagents.remove(&subagent_id);
                }
                parent_agent_id
            }
            SubagentUpdate::Other => return,
        };
        if let Some(agent) = inner.agent(&parent).cloned() {
            Self::refresh_row(inner, &agent, out);
        }
    }

    /// Only once the first listing is in: before it, an unlisted parent may just be unread.
    fn forget_unlisted_subagents(inner: &mut Inner) {
        for session in inner.sessions.values_mut() {
            if session.agent.is_none() {
                session.subagents.clear();
            }
        }
    }

    fn upsert(inner: &mut Inner, agent: AgentSnapshot, out: &mut Vec<Emitted>) {
        let id = agent.id.clone();
        Self::touched_mid_reread(inner, &id);
        for request in &agent.pending_permissions {
            Self::permission_requested(inner, &id, request.clone(), out);
        }
        let pending: BTreeSet<&str> = agent
            .pending_permissions
            .iter()
            .map(|request| request.id.as_str())
            .collect();
        // A snapshot can predate a request streamed in after it, so its absence
        // withdraws only what arrived by then.
        let taken = millis(&agent.updated_at);
        let settled = !map::status(&agent).has_turn();
        if settled && let Some(session) = inner.sessions.get_mut(&id) {
            session.turn_sent.take_if(|sent| taken >= *sent);
        }
        let arrived = &inner.arrived;
        let predates = |id: &str| arrived.get(id).is_some_and(|at| *at > taken);
        let withdrawn: Vec<String> = inner
            .permissions
            .iter()
            .filter(|(permission, asked)| {
                asked.agent_id == id
                    && asked.answering.is_none()
                    && !pending.contains(permission.as_str())
            })
            .map(|(permission, _)| permission.clone())
            .chain(
                inner
                    .elicitations
                    .values()
                    .filter(|asked| {
                        asked.agent_id == id && !pending.contains(asked.request.id.as_str())
                    })
                    .map(|asked| asked.request.id.clone()),
            )
            .filter(|id| !predates(id))
            .collect();
        for permission in withdrawn {
            Self::settle(
                inner,
                &id,
                &permission,
                Ending::Withdrawn { snapshot_at: taken },
                out,
            );
        }

        Self::read_usage(inner, &agent, out);
        Self::refresh_row(inner, &agent, out);
        let session = inner.sessions.entry(id).or_default();
        if let Some(transcript) = session.transcript_mut() {
            transcript.set_progress_updates(map::progress_updates(&agent));
        }
        session.agent = Some(agent);
    }

    /// Recomputes what `agent` derives without re-reading its permissions, so a
    /// held snapshot cannot withdraw one that streamed in after it.
    fn refresh_row(inner: &mut Inner, agent: &AgentSnapshot, out: &mut Vec<Emitted>) {
        let models = inner
            .models
            .get(&agent.provider)
            .cloned()
            .unwrap_or_default();
        let config = map::config_options(agent, &models);
        inner.sessions.entry(agent.id.clone()).or_default();
        let summary = Self::summary_of(inner, &inner.sessions[&agent.id], agent, &config);
        Self::publish(inner, summary, out);
        let session = inner.sessions.entry(agent.id.clone()).or_default();
        if session.transcript().is_some() && session.config != config {
            out.push((
                Event::SessionConfigChanged(SessionConfigChangedNotification {
                    session_id: agent.id.clone(),
                    config_options: config.clone(),
                }),
                None,
            ));
        }
        session.config = config;
    }

    /// A snapshot with no reading keeps the last one: Paseo clears `lastUsage`
    /// on reload.
    fn read_usage(inner: &mut Inner, agent: &AgentSnapshot, out: &mut Vec<Emitted>) {
        let Some((context_used, context_size)) = map::context_reading(agent) else {
            return;
        };
        let session = inner.sessions.entry(agent.id.clone()).or_default();
        let Some(usage) = uniji_server::usage::changed(
            session.usage.as_ref(),
            context_used,
            context_size,
            None,
            millis(&agent.updated_at),
        ) else {
            return;
        };
        session.usage = Some(usage.clone());
        out.push((
            Event::SessionUsageChanged(SessionUsageChangedNotification {
                session_id: agent.id.clone(),
                usage,
            }),
            None,
        ));
    }

    fn touched_mid_reread(inner: &mut Inner, id: &str) {
        if let Some(touched) = &mut inner.reread_touched {
            touched.insert(id.to_owned());
        }
    }

    fn publish(inner: &mut Inner, summary: SessionInfo, out: &mut Vec<Emitted>) {
        let session = inner.sessions.entry(summary.id.clone()).or_default();
        if session.summary.as_ref() == Some(&summary) {
            return;
        }
        session.summary = Some(summary.clone());
        inner.sessions_seq += 1;
        let seq = inner.sessions_seq;
        out.push((
            Event::SessionChanged(SessionChangedNotification { session: summary }),
            Some(seq),
        ));
    }

    fn cwd_of(inner: &Inner, id: &str) -> Option<PathBuf> {
        inner.agent(id).and_then(session_cwd)
    }

    fn due_headline(inner: &mut Inner, agent: &AgentSnapshot) -> Option<u64> {
        let session = inner.sessions.entry(agent.id.clone()).or_default();
        if session.transcript().is_some() {
            return None;
        }
        let updated = millis(&agent.updated_at);
        let headline = &mut session.headline;
        if headline.requested >= updated {
            return None;
        }
        headline.requested = updated;
        if headline.fetching {
            return None;
        }
        headline.fetching = true;
        Some(updated)
    }

    /// The `updatedAt` to fetch next when updates arrived during the fetch at
    /// `as_of`; `None` ends the fetching.
    fn headline_settled(inner: &mut Inner, id: &str, as_of: u64) -> Option<u64> {
        let session = inner.sessions.get_mut(id)?;
        let opened = session.transcript().is_some();
        let headline = &mut session.headline;
        if headline.requested > as_of && !opened {
            return Some(headline.requested);
        }
        headline.fetching = false;
        None
    }

    fn fresh_fold(
        inner: &mut Inner,
        id: uniji_protocol::session::SessionId,
        cwd: Option<PathBuf>,
        host: &Host,
        agent: &AgentSnapshot,
    ) -> Transcript {
        let floor = inner.sessions.get_mut(&id).map_or(0, Session::take_floor);
        Transcript::new(id, cwd)
            .with_home(host.home.as_deref().map(PathBuf::from))
            .with_echoes(inner.kept.echoes())
            .with_provider(&agent.provider)
            .with_progress_updates(map::progress_updates(agent))
            .numbered_after(floor)
    }

    fn transcript_replaced(inner: &mut Inner, id: &str, out: &mut Vec<Emitted>) {
        if let Some(session) = inner.sessions.get_mut(id) {
            session.drop_fold();
        }
        out.push((transcript_replaced(id), None));
    }

    async fn tail(&self, agent_id: &str) -> Result<Vec<crate::wire::TimelineEntry>> {
        let payload = self
            .upstream
            .request(
                "fetch_agent_timeline_request",
                json!({ "agentId": agent_id, "direction": "tail", "limit": HEADLINE_TAIL }),
            )
            .await?;
        let page: TimelinePage = serde_json::from_value(payload).context("timeline page")?;
        Ok(page.entries)
    }

    async fn refresh_headline(self: Arc<Self>, agent_id: String, mut as_of: u64) {
        loop {
            let fetched = self.tail(&agent_id).await;
            let mut inner = self.inner.lock().await;
            match fetched {
                Ok(history) => {
                    let mut out = Vec::new();
                    let phrase = fold::headline(&history);
                    Self::headline_fetched(&mut inner, &agent_id, as_of, phrase, &mut out);
                    self.send(out);
                }
                Err(error) => tracing::warn!(agent = %agent_id, "no headline: {error:#}"),
            }
            match Self::headline_settled(&mut inner, &agent_id, as_of) {
                Some(next) => as_of = next,
                None => return,
            }
        }
    }

    fn sent(&self) -> std::sync::MutexGuard<'_, u64> {
        locked(&self.sent)
    }

    /// Callers hold `inner`: the `sessions` topic's clients drop a `seq` at or
    /// below one already seen, so rows must leave in the order they were numbered.
    pub(crate) fn send(&self, out: Vec<Emitted>) {
        let mut sent = self.sent();
        for emitted in out {
            *sent += 1;
            let _ = self.numbered.send(Numbered {
                number: *sent,
                emitted: emitted.clone(),
                via: None,
            });
            let _ = self.events.send(emitted);
        }
    }

    fn headline_fetched(
        inner: &mut Inner,
        id: &str,
        as_of: u64,
        phrase: Option<String>,
        out: &mut Vec<Emitted>,
    ) {
        let listed = inner.sessions.get_mut(id);
        let Some(session) = listed.filter(|session| session.agent.is_some()) else {
            return;
        };
        let headline = &mut session.headline;
        if headline.as_of > as_of {
            return;
        }
        headline.as_of = as_of;
        headline.phrase.clone_from(&phrase);
        inner.recall.headline(id, as_of, phrase);
        let session = &inner.sessions[id];
        if let Some(agent) = &session.agent {
            let summary = Self::summary_of(inner, session, agent, &session.config);
            Self::publish(inner, summary, out);
        }
    }

    fn stream_pushed(&self, inner: &mut Inner, stream: AgentStream, out: &mut Vec<Emitted>) {
        let agent_id = stream.agent_id.clone();
        Self::stream(inner, stream, out);
        if let Some(transcript) = transcript_mut(&mut inner.sessions, &agent_id) {
            self.queue_sizing(transcript);
        }
        for (event, _) in out.iter() {
            if let Some(ended) = event.turn_end()
                && let Some(session) = inner.sessions.get_mut(&ended.session_id)
            {
                session.turn_sent = None;
            }
        }
    }

    fn stream(inner: &mut Inner, stream: AgentStream, out: &mut Vec<Emitted>) {
        let agent_id = stream.agent_id.clone();
        match stream.event {
            StreamEvent::PermissionRequested { request } => {
                Self::permission_requested(inner, &agent_id, *request, out);
                return;
            }
            StreamEvent::PermissionResolved {
                request_id,
                resolution,
            } => {
                Self::permission_resolved(inner, &agent_id, &request_id, &resolution, out);
                return;
            }
            _ => {}
        }
        let transcript = match inner.sessions.get_mut(&agent_id).map(|held| &mut held.fold) {
            Some(Fold::Held(transcript)) => transcript,
            Some(Fold::Reading { buffered, .. }) => {
                buffered.push(stream);
                return;
            }
            Some(Fold::Unread { .. }) | None => return,
        };
        if other_epoch(transcript.paseo_epoch.as_deref(), &stream) {
            tracing::info!(agent = agent_id, "timeline renumbered; dropping the fold");
            Self::transcript_replaced(inner, &agent_id, out);
            return;
        }
        Self::apply(transcript, &stream, out);
    }

    fn apply(transcript: &mut Transcript, stream: &AgentStream, out: &mut Vec<Emitted>) {
        if let Some(seq) = stream.seq {
            if seq <= transcript.paseo_seq {
                return;
            }
            transcript.paseo_seq = seq;
        }
        let at = millis(&stream.timestamp);
        match &stream.event {
            StreamEvent::Timeline { item, turn_id } => {
                out.extend(transcript.apply(item, turn_id.as_deref(), at));
            }
            StreamEvent::TurnCompleted => out.extend(transcript.close_open_turn(END_TURN, at)),
            StreamEvent::TurnCanceled => out.extend(transcript.close_open_turn(CANCELLED, at)),
            StreamEvent::TurnFailed { error, code } => {
                out.extend(transcript.record_turn_failure(error, code.as_deref(), at));
            }
            _ => {}
        }
    }

    fn permission_requested(
        inner: &mut Inner,
        agent_id: &str,
        request: PermissionRequest,
        out: &mut Vec<Emitted>,
    ) {
        if inner.permissions.contains_key(&request.id)
            || inner.resolved.contains(&request.id)
            || Self::elicitation_for(inner, &request.id).is_some()
        {
            return;
        }
        inner.arrived.insert(request.id.clone(), now());
        if let Some((schema, tool_call_id)) = map::question(&request) {
            Self::elicitation_requested(inner, agent_id, request, schema, tool_call_id, out);
            return;
        }
        tracing::info!(permission = %request.id, session = %agent_id, "permission requested");
        Self::announce_permission(inner, agent_id, request, out);
    }

    fn announce_permission(
        inner: &mut Inner,
        agent_id: &str,
        request: PermissionRequest,
        out: &mut Vec<Emitted>,
    ) {
        let params = map::permission(agent_id, &request, Self::cwd_of(inner, agent_id).as_deref());
        if let Some(transcript) = transcript_mut(&mut inner.sessions, agent_id) {
            out.extend(transcript.record_permission(&params, now()));
        }
        out.push((Event::PermissionRequested(params), None));
        inner.permissions.insert(
            request.id.clone(),
            PendingPermission {
                agent_id: agent_id.to_string(),
                request,
                answering: None,
                answer_refused: watch::channel(()).0,
            },
        );
    }

    fn permission_resolved(
        inner: &mut Inner,
        agent_id: &str,
        permission_id: &str,
        resolution: &Value,
        out: &mut Vec<Emitted>,
    ) {
        Self::settle(
            inner,
            agent_id,
            permission_id,
            Ending::Resolved(resolution),
            out,
        );
    }

    fn settle(
        inner: &mut Inner,
        agent_id: &str,
        permission_id: &str,
        ending: Ending<'_>,
        out: &mut Vec<Emitted>,
    ) {
        let resolution = match ending {
            Ending::Resolved(resolution) => resolution,
            Ending::Withdrawn { .. } => &Value::Null,
        };
        if matches!(ending, Ending::Resolved(_))
            && let Some(withdrawal) = inner.withdrawn.remove(permission_id)
        {
            Self::amend_withdrawal(inner, permission_id, withdrawal, resolution, out);
            return;
        }
        if let Some(elicitation_id) = Self::elicitation_for(inner, permission_id) {
            let response = inner.elicitations.get(&elicitation_id).map_or_else(
                || CreateElicitationResponse::new(ElicitationAction::Cancel),
                |asked| map::question_outcome(&asked.params.requested_schema, resolution),
            );
            Self::elicitation_resolved(inner, &elicitation_id, response, ending, out);
            return;
        }
        let Some(asked) = inner.permissions.shift_remove(permission_id) else {
            return;
        };
        inner.resolved.insert(permission_id.to_string());
        let arrived = inner.arrived.remove(permission_id);
        let selected = selected_action(resolution);
        let mut outcome = permission_outcome(resolution);
        if let Some(answer) = asked.answering {
            let settled = if answer.is_the_one_in(resolution) {
                outcome = uniji_server::permission::selected(&answer.option_id);
                PermissionSettled::Accepted
            } else {
                PermissionSettled::AnsweredElsewhere
            };
            let _ = answer.settled.send(settled);
        }
        match ending {
            Ending::Resolved(_) => tracing::info!(
                permission = %permission_id,
                session = %agent_id,
                outcome = %selected.unwrap_or("cancelled"),
                "permission resolved"
            ),
            Ending::Withdrawn { snapshot_at } => {
                tracing::info!(
                    permission = %permission_id,
                    session = %agent_id,
                    snapshot_updated_at = snapshot_at,
                    arrived_at = ?arrived,
                    "permission withdrawn"
                );
                Self::note_withdrawal(inner, permission_id, agent_id, None);
            }
        }
        let wire = question_id::of(agent_id, permission_id);
        inner.outcomes.keep(&wire, outcome.clone());
        // Before the entry's update.
        out.push((
            Event::PermissionResolved(PermissionResolvedNotification {
                session_id: agent_id.to_string(),
                permission_id: wire.clone(),
                outcome: outcome.clone(),
            }),
            None,
        ));
        if let Some(transcript) = transcript_mut(&mut inner.sessions, agent_id) {
            out.extend(transcript.resolve_permission(&wire, &outcome, now()));
        }
    }

    fn note_withdrawal(
        inner: &mut Inner,
        request_id: &str,
        agent_id: &str,
        question: Option<(ElicitationId, ElicitationSchema)>,
    ) {
        inner.withdrawals_noted += 1;
        inner.withdrawn.insert(
            request_id.to_string(),
            Withdrawal {
                agent_id: agent_id.to_string(),
                question,
                ordinal: inner.withdrawals_noted,
            },
        );
        if inner.withdrawn.len() > WITHDRAWALS_KEPT
            && let Some(oldest) = inner
                .withdrawn
                .iter()
                .min_by_key(|(_, withdrawal)| withdrawal.ordinal)
                .map(|(id, _)| id.clone())
        {
            inner.withdrawn.remove(&oldest);
        }
    }

    /// `_sh.uniji/elicitation/resolved` and `_sh.uniji/permission/resolved` already went out as
    /// the withdrawal, and go out once, so only the entry takes the answer.
    fn amend_withdrawal(
        inner: &mut Inner,
        permission_id: &str,
        withdrawal: Withdrawal,
        resolution: &Value,
        out: &mut Vec<Emitted>,
    ) {
        tracing::info!(
            permission = %permission_id,
            session = %withdrawal.agent_id,
            outcome = %selected_action(resolution).unwrap_or("cancelled"),
            "withdrawn request resolved"
        );
        let Some(transcript) = transcript_mut(&mut inner.sessions, &withdrawal.agent_id) else {
            return;
        };
        match withdrawal.question {
            Some((elicitation_id, schema)) => out.extend(transcript.resolve_elicitation(
                &elicitation_id,
                map::question_outcome(&schema, resolution),
                now(),
            )),
            None => out.extend(transcript.resolve_permission(
                &question_id::of(&withdrawal.agent_id, permission_id),
                &permission_outcome(resolution),
                now(),
            )),
        }
    }

    fn elicitation_for(inner: &Inner, request_id: &str) -> Option<String> {
        inner
            .elicitations
            .iter()
            .find(|(_, asked)| asked.request.id == request_id)
            .map(|(elicitation_id, _)| elicitation_id.clone())
    }

    fn elicitation_requested(
        inner: &mut Inner,
        agent_id: &str,
        request: PermissionRequest,
        requested_schema: ElicitationSchema,
        tool_call_id: Option<String>,
        out: &mut Vec<Emitted>,
    ) {
        inner.elicitations_raised += 1;
        let ordinal = inner.elicitations_raised;
        let key = question_id::of(agent_id, &format!("elicitation-{ordinal}"));
        tracing::info!(
            elicitation = %key,
            session = %agent_id,
            request = %request.id,
            "elicitation requested"
        );
        let params = ElicitationRequestedNotification {
            session_id: agent_id.to_string(),
            elicitation_id: ElicitationId::new(key.as_str()),
            tool_call_id,
            message: String::new(),
            requested_schema,
            url: None,
            deadline_at: None,
            meta: None,
            mode: uniji_protocol::elicitation::RaisedMode::Form,
        };
        let asked = PendingElicitation {
            agent_id: agent_id.to_string(),
            request,
            params,
            ordinal,
            requested_at: now(),
            answering: None,
            answer_refused: watch::channel(()).0,
        };
        if let Some(transcript) = transcript_mut(&mut inner.sessions, agent_id) {
            out.push(transcript.record_elicitation(elicitation_body(&asked), asked.requested_at));
        }
        out.push((Event::ElicitationRequested(asked.params.clone()), None));
        inner.elicitations.insert(key, asked);
    }

    fn record_pending_permissions(inner: &mut Inner, agent_id: &str) {
        let cwd = Self::cwd_of(inner, agent_id);
        let Some(transcript) = transcript_mut(&mut inner.sessions, agent_id) else {
            return;
        };
        for asked in inner.permissions.values() {
            if asked.agent_id == agent_id {
                let params = map::permission(agent_id, &asked.request, cwd.as_deref());
                transcript.record_permission(&params, now());
            }
        }
    }

    fn record_pending_elicitations(inner: &mut Inner, agent_id: &str) {
        let Some(transcript) = transcript_mut(&mut inner.sessions, agent_id) else {
            return;
        };
        let mut asked: Vec<&PendingElicitation> = inner
            .elicitations
            .values()
            .filter(|asked| asked.agent_id == agent_id)
            .collect();
        asked.sort_by_key(|asked| asked.ordinal);
        for asked in asked {
            transcript.record_elicitation(elicitation_body(asked), asked.requested_at);
        }
    }

    /// A response Uniji sent wins over Paseo's echo of it, which cannot tell a
    /// decline from an empty answer.
    fn elicitation_resolved(
        inner: &mut Inner,
        elicitation_id: &str,
        echoed: CreateElicitationResponse,
        ending: Ending<'_>,
        out: &mut Vec<Emitted>,
    ) {
        let Some(asked) = inner.elicitations.remove(elicitation_id) else {
            return;
        };
        let arrived = inner.arrived.remove(&asked.request.id);
        if matches!(ending, Ending::Withdrawn { .. }) && asked.answering.is_none() {
            Self::note_withdrawal(
                inner,
                &asked.request.id,
                &asked.agent_id,
                Some((
                    asked.params.elicitation_id.clone(),
                    asked.params.requested_schema.clone(),
                )),
            );
        }
        inner.resolved.insert(asked.request.id);
        let response = match asked.answering {
            Some(answering) => {
                let _ = answering.settled.send(Ok(()));
                answering.response
            }
            None => echoed,
        };
        match ending {
            Ending::Resolved(_) => tracing::info!(
                elicitation = %elicitation_id,
                session = %asked.agent_id,
                action = %action_name(&response.action),
                "elicitation resolved"
            ),
            Ending::Withdrawn { snapshot_at } => tracing::info!(
                elicitation = %elicitation_id,
                session = %asked.agent_id,
                snapshot_updated_at = snapshot_at,
                arrived_at = ?arrived,
                "elicitation withdrawn"
            ),
        }
        let id = asked.params.elicitation_id;
        inner.responses.keep(elicitation_id, response.clone());
        // Before the entry's update.
        out.push((
            Event::ElicitationResolved(ElicitationResolvedNotification {
                session_id: asked.agent_id.clone(),
                elicitation_id: id.clone(),
                response: response.clone(),
            }),
            None,
        ));
        if let Some(transcript) = transcript_mut(&mut inner.sessions, &asked.agent_id)
            && let Some(emitted) = transcript.resolve_elicitation(&id, response, now())
        {
            out.push(emitted);
        }
    }

    /// A respond that finds another in flight waits on it: the first answer wins
    /// if Paseo settles it, and the elicitation is answerable again if not.
    fn begin_or_wait(
        inner: &mut Inner,
        params: &RespondElicitationRequest,
    ) -> Result<Begun, RpcError> {
        let in_flight = inner
            .elicitations
            .get(params.elicitation_id.0.as_ref())
            .and_then(|asked| {
                Some(InFlight {
                    request_id: asked.request.id.clone(),
                    attempt: asked.answering.as_ref()?.attempt,
                    refused: asked.answer_refused.subscribe(),
                })
            });
        match in_flight {
            Some(in_flight) => Ok(Begun::InFlight(in_flight)),
            None => Self::begin_answer(inner, params).map(Begun::Sent),
        }
    }

    /// Validated before anything changes, so a refused response leaves the
    /// elicitation pending; an accepted one stays pending until Paseo settles it.
    fn begin_answer(
        inner: &mut Inner,
        params: &RespondElicitationRequest,
    ) -> Result<SentAnswer<Result<(), String>>, RpcError> {
        let elicitation_id = params.elicitation_id.0.as_ref();
        let asked = inner.elicitations.get_mut(elicitation_id).ok_or_else(|| {
            let response = inner.responses.of(elicitation_id);
            RpcError::unknown_elicitation(elicitation_id, response)
        })?;
        if asked.answering.is_some() {
            return Err(RpcError::internal_error(format!(
                "elicitation {elicitation_id} is already being answered"
            )));
        }
        let schema = &asked.params.requested_schema;
        uniji_protocol::elicitation::validate(schema, &params.response)
            .map_err(|unfit| unfit.refusal(elicitation_id))?;
        if let ElicitationAction::Accept(accepted) = &params.response.action
            && let Some(key) =
                map::unanswered_required(schema, &accepted.content.clone().unwrap_or_default())
        {
            return Err(RpcError::answer_required(
                key,
                format!("{key:?} in elicitation {elicitation_id} requires an answer"),
            ));
        }
        let response = map::question_response(&asked.request, schema, &params.response);
        let (settled, confirmed) = oneshot::channel();
        inner.answers_begun += 1;
        let attempt = inner.answers_begun;
        asked.answering = Some(Answering {
            attempt,
            response: params.response.clone(),
            settled,
        });
        Ok(SentAnswer {
            agent_id: asked.agent_id.clone(),
            request_id: asked.request.id.clone(),
            attempt,
            response,
            confirmed,
        })
    }

    /// [`Self::begin_or_wait`] for a permission.
    fn begin_permission_or_wait(
        inner: &mut Inner,
        permission_id: &str,
        option_id: &str,
    ) -> Result<PermissionBegun, RpcError> {
        let Some(asked) = inner
            .permissions
            .iter_mut()
            .find_map(|(request_id, asked)| {
                (question_id::of(&asked.agent_id, request_id) == permission_id).then_some(asked)
            })
        else {
            let outcome = inner.outcomes.of(permission_id);
            return Err(RpcError::unknown_permission(permission_id, outcome));
        };
        if let Some(answer) = &asked.answering {
            return Ok(PermissionBegun::InFlight(InFlight {
                request_id: asked.request.id.clone(),
                attempt: answer.attempt,
                refused: asked.answer_refused.subscribe(),
            }));
        }
        let response = map::permission_response(&asked.request, option_id).ok_or_else(|| {
            RpcError::invalid_params(format!("option {option_id} was not offered"))
        })?;
        let (settled, confirmed) = oneshot::channel();
        inner.answers_begun += 1;
        let attempt = inner.answers_begun;
        asked.answering = Some(PermissionAnswer {
            attempt,
            option_id: option_id.to_string(),
            response: response.clone(),
            settled,
        });
        Ok(PermissionBegun::Sent(SentAnswer {
            agent_id: asked.agent_id.clone(),
            request_id: asked.request.id.clone(),
            attempt,
            response,
            confirmed,
        }))
    }

    /// Leaves the request answerable, unless the answer in flight is a later one. Whoever still
    /// waits on this one is told nothing came.
    fn abandon_answer(inner: &mut Inner, request_id: &str, attempt: Attempt) {
        if let Some(asked) = inner.permissions.get_mut(request_id)
            && asked
                .answering
                .take_if(|answer| answer.attempt == attempt)
                .is_some()
        {
            asked.answer_refused.send_replace(());
        }
        if let Some(elicitation_id) = Self::elicitation_for(inner, request_id)
            && let Some(asked) = inner.elicitations.get_mut(&elicitation_id)
            && asked
                .answering
                .take_if(|answer| answer.attempt == attempt)
                .is_some()
        {
            asked.answer_refused.send_replace(());
        }
    }

    fn permission_answer_rejected(inner: &mut Inner, permission_id: &str, reason: &str) {
        let Some(asked) = inner.permissions.get_mut(permission_id) else {
            return;
        };
        let Some(answer) = asked.answering.take() else {
            return;
        };
        tracing::warn!(
            permission = permission_id,
            option = answer.option_id,
            "paseo refused an answer: {reason}"
        );
        let _ = answer
            .settled
            .send(PermissionSettled::Refused(reason.to_string()));
        asked.answer_refused.send_replace(());
    }

    fn answer_rejected(inner: &mut Inner, request_id: &str, reason: &str) {
        Self::permission_answer_rejected(inner, request_id, reason);
        let Some(elicitation_id) = Self::elicitation_for(inner, request_id) else {
            return;
        };
        if let Some(answering) = inner
            .elicitations
            .get_mut(&elicitation_id)
            .and_then(|asked| asked.answering.take())
        {
            tracing::warn!(%elicitation_id, "paseo refused an answer: {reason}");
            let _ = answering.settled.send(Err(reason.to_string()));
            if let Some(asked) = inner.elicitations.get(&elicitation_id) {
                asked.answer_refused.send_replace(());
            }
        }
    }

    fn pending_permissions(
        inner: &Inner,
        agent_id: &str,
    ) -> Vec<uniji_protocol::permission::PermissionRequestedNotification> {
        inner
            .permissions
            .values()
            .filter(|asked| asked.agent_id == agent_id)
            .map(|asked| {
                let cwd = Self::cwd_of(inner, &asked.agent_id);
                map::permission(&asked.agent_id, &asked.request, cwd.as_deref())
            })
            .collect()
    }

    /// What `agent_id` holds pending, read without asking Paseo anything.
    pub(crate) async fn pending_questions(&self, agent_id: &str) -> Pending {
        let inner = self.inner.lock().await;
        Pending {
            permissions: Self::pending_permissions(&inner, agent_id),
            elicitations: Self::pending_elicitations(&inner, agent_id),
        }
    }

    fn pending_elicitations(
        inner: &Inner,
        agent_id: &str,
    ) -> Vec<ElicitationRequestedNotification> {
        let mut asked: Vec<&PendingElicitation> = inner
            .elicitations
            .values()
            .filter(|asked| asked.agent_id == agent_id)
            .collect();
        asked.sort_by_key(|asked| asked.ordinal);
        asked
            .into_iter()
            .map(|asked| asked.params.clone())
            .collect()
    }

    pub(crate) async fn list_sessions(&self, params: ListSessionsRequest) -> Reply {
        uniji_server::check_list_sessions(&params)?;
        if params.uniji().rereads() {
            let listed = self.listed.borrow().is_some();
            if !listed {
                // The read in flight began at open, so it is already a whole one.
                let _ = self.listed.subscribe().wait_for(Option::is_some).await;
            } else if let Some(hub) = self.me.upgrade() {
                // Detached: uniji-server aborts an answer whose connection drops, and an
                // agent `due_headline` marked would then never have its headline read.
                let reread = tokio::spawn(async move { hub.reread_agents().await });
                if let Err(error) = reread.await.map_err(Into::into).flatten() {
                    tracing::warn!("re-reading Paseo's agent list: {error:#}");
                }
            }
        }
        let inner = self.inner.lock().await;
        let result = Self::list_of(&inner, &params).with_partial(!inner.whole);
        drop(inner);
        encoded(&result)
    }

    async fn reread_agents(self: &Arc<Self>) -> Result<()> {
        let _rereading = self.rereading.lock().await;
        let mut read = AgentRead::default();
        let ended = self.read_agent_pages(false, &mut read).await;
        let mut inner = self.inner.lock().await;
        let touched = inner.reread_touched.take().unwrap_or_default();
        let mut out = Vec::new();
        let reread =
            ended.and_then(|()| Self::drop_unlisted(&mut inner, &read, &touched, &mut out));
        inner.whole = reread.is_ok();
        self.send(out);
        drop(inner);
        // A failed read too: `due_headline` marked its agents as being fetched.
        self.follow_due(read);
        reread
    }

    fn drop_unlisted(
        inner: &mut Inner,
        read: &AgentRead,
        touched: &HashSet<String>,
        out: &mut Vec<Emitted>,
    ) -> Result<()> {
        anyhow::ensure!(!read.cut_short, "Paseo's agent pages ended early");
        anyhow::ensure!(!read.unnamed, "an agent entry with no id");
        let dropped: Vec<String> = inner
            .agents()
            .map(|agent| &agent.id)
            .filter(|id| !read.listed.contains(*id) && !touched.contains(*id))
            .cloned()
            .collect();
        for id in dropped {
            Self::remove(inner, &id, out);
        }
        Ok(())
    }

    fn list_of(inner: &Inner, params: &ListSessionsRequest) -> ListSessionsResponse {
        let admits = params.admits();
        let mut sessions: Vec<SessionInfo> = inner
            .sessions
            .values()
            .filter_map(|session| session.summary.as_ref())
            .filter(|session| admits(session))
            .cloned()
            .collect();
        uniji_server::most_recent_first(&mut sessions);
        ListSessionsResponse::new(sessions, inner.sessions_seq)
    }

    pub(crate) async fn archive(&self, params: ArchiveSessionRequest) -> Reply {
        let agent = self.known(&params.session_id.0).await?;
        if agent.archived_at.is_none() {
            self.upstream
                .request("archive_agent_request", json!({ "agentId": agent.id }))
                .await
                .map_err(|error| upstream_failure(&error))?;
            self.hand_back_worktree(&agent).await;
        }
        encoded(&ArchiveSessionResponse::new())
    }

    /// Asks Paseo to archive the worktree it made for an agent just archived, unless another
    /// unarchived agent works there: Paseo archives every agent in the workspace it removes.
    async fn hand_back_worktree(&self, agent: &AgentSnapshot) {
        let owned_alone = {
            let inner = self.inner.lock().await;
            let owned = inner
                .checkouts
                .get(&agent.cwd)
                .and_then(Option::as_ref)
                .is_some_and(|status| status.is_paseo_owned_worktree);
            let shared = inner.agents().any(|other| {
                other.id != agent.id && other.cwd == agent.cwd && other.archived_at.is_none()
            });
            owned && !shared
        };
        if !owned_alone {
            return;
        }
        let archived = self
            .upstream
            .request(
                "paseo_worktree_archive_request",
                json!({ "worktreePath": agent.cwd }),
            )
            .await;
        let kept = match archived {
            Ok(reply) if reply["success"] != json!(false) => None,
            Ok(reply) => {
                tracing::info!(agent = %agent.id, cwd = %agent.cwd, error = %reply["error"], "Paseo kept an archived agent's worktree");
                let message = reply["error"]["message"]
                    .as_str()
                    .unwrap_or("no reason given");
                Some(format!("Paseo refused to remove it: {message}"))
            }
            Err(error) => {
                tracing::warn!(agent = %agent.id, cwd = %agent.cwd, %error, "could not hand an archived agent's worktree back to Paseo");
                Some(format!("Paseo could not be asked to remove it: {error}"))
            }
        };
        let mut out = Vec::new();
        {
            let mut inner = self.inner.lock().await;
            if let Some(session) = inner.sessions.get_mut(&agent.id) {
                session.handback_kept = kept;
            }
            if let Some(current) = inner.agent(&agent.id).cloned() {
                Self::refresh_row(&mut inner, &current, &mut out);
            }
        }
        self.send(out);
    }

    /// Paseo's reply to the clear carries no row; the `agent_update` it emits clears ours.
    pub(crate) async fn mark_read(&self, params: MarkReadRequest) -> Reply {
        let agent = self.known(&params.session_id).await?;
        self.upstream
            .request("clear_agent_attention", json!({ "agentId": agent.id }))
            .await
            .map_err(|error| upstream_failure(&error))?;
        encoded(&MarkReadResponse::default())
    }

    /// The Paseo backend page § D108
    pub(crate) async fn resume(&self, params: ResumeSessionRequest) -> Reply {
        let agent = self.known(&params.session_id).await?;
        if agent.archived_at.is_some() {
            return Err(uniji_server::placement::archived(&params.session_id));
        }
        self.ensure_checkout(&agent.cwd).await;
        self.take_starting_values(&params.session_id, &params.config_options)
            .await;
        let (available_commands, config_options) = tokio::join!(
            self.listed_commands(&agent.id),
            self.refreshed_config(agent.clone())
        );
        encoded(
            &ResumeSessionResponse::new()
                .config_options(config_options)
                .available_commands(available_commands),
        )
    }

    /// Paseo unarchives an agent only as it loads it, before that can fail, and announces neither.
    pub(crate) async fn unarchive(&self, params: UnarchiveSessionRequest) -> Reply {
        let agent = self.known(&params.session_id.0).await?;
        if agent.archived_at.is_some() {
            let load = json!({ "agentId": agent.id });
            let loaded = self.upstream.request("refresh_agent_request", load).await;
            self.adopt(&agent.id).await;
            if self.known(&agent.id).await?.archived_at.is_some() {
                loaded.map_err(|error| upstream_failure(&error))?;
            }
        }
        encoded(&UnarchiveSessionResponse::new())
    }

    async fn take_starting_values(
        &self,
        session_id: &uniji_protocol::session::SessionId,
        values: &[InitialSessionConfigOption],
    ) {
        if values.is_empty() {
            return;
        }
        let Ok(agent) = self.known(session_id).await else {
            return;
        };
        let mut options = self.refreshed_config(agent).await;
        for starting in values {
            if !uniji_server::starting_values::fits(&options, starting) {
                tracing::info!(%session_id, config_id = %starting.config_id, "a starting value names no option of its type");
                continue;
            }
            let set = SetSessionConfigOptionRequest::new(
                session_id.clone(),
                starting.config_id.clone(),
                starting.value.clone(),
            );
            match self.set_config_option(set).await {
                Ok(set) => {
                    if let Ok(set) = serde_json::from_value::<SetSessionConfigOptionResponse>(set) {
                        options = set.config_options;
                    }
                }
                Err(error) => {
                    tracing::info!(%session_id, ?error, "Paseo did not take a starting value");
                }
            }
        }
    }

    async fn adopt(&self, id: &str) {
        let Some(agent) = self
            .upstream
            .request("fetch_agent_request", json!({ "agentId": id }))
            .await
            .ok()
            .and_then(|payload| payload.get("agent").cloned())
            .and_then(|agent| serde_json::from_value::<AgentSnapshot>(agent).ok())
        else {
            return;
        };
        self.ensure_checkout(&agent.cwd).await;
        let mut out = Vec::new();
        let mut inner = self.inner.lock().await;
        // The session was held when this was asked for, so one gone since was deleted.
        if inner.agent(id).is_some() {
            Self::upsert(&mut inner, agent, &mut out);
        }
        self.send(out);
    }

    async fn agent_profiles(&self) -> Vec<AgentProfile> {
        let profiles = self
            .upstream
            .request("get_daemon_config_request", json!({}))
            .await
            .and_then(|payload| {
                serde_json::from_value::<Vec<AgentProfile>>(
                    payload
                        .pointer("/config/agentProfiles")
                        .cloned()
                        .unwrap_or_else(|| json!([])),
                )
                .context("agent profiles")
            });
        profiles.unwrap_or_else(|error| {
            tracing::warn!("no agent profiles: {error:#}");
            Vec::new()
        })
    }

    async fn models(&self, agent: &AgentSnapshot) -> Vec<ModelDefinition> {
        if let Some(models) = self.inner.lock().await.models.get(&agent.provider) {
            return models.clone();
        }
        let fetched = self
            .upstream
            .request(
                "list_provider_models_request",
                json!({ "provider": agent.provider, "cwd": agent.cwd }),
            )
            .await
            .ok()
            .and_then(|payload| payload.get("models").cloned())
            .and_then(|models| serde_json::from_value::<Vec<ModelDefinition>>(models).ok())
            .unwrap_or_default();
        if !fetched.is_empty() {
            self.inner
                .lock()
                .await
                .models
                .insert(agent.provider.clone(), fetched.clone());
        }
        fetched
    }

    async fn history(&self, agent_id: &str) -> Result<History> {
        let payload = self
            .upstream
            .request(
                "fetch_agent_timeline_request",
                json!({ "agentId": agent_id, "direction": "tail", "limit": 0 }),
            )
            .await?;
        let mut page: TimelinePage = serde_json::from_value(payload).context("timeline page")?;
        let mut entries = std::mem::take(&mut page.entries);
        while page.has_newer {
            let Some(cursor) = &page.end_cursor else {
                break;
            };
            let payload = self
                .upstream
                .request(
                    "fetch_agent_timeline_request",
                    json!({ "agentId": agent_id, "direction": "after", "cursor": { "epoch": cursor.epoch, "seq": cursor.seq }, "limit": 0 }),
                )
                .await?;
            page = serde_json::from_value(payload).context("timeline page")?;
            entries.append(&mut page.entries);
        }
        Ok(History {
            entries,
            epoch: page.epoch,
        })
    }

    async fn timeline_subscription(&self) -> Result<()> {
        let agent_ids: Vec<String> = {
            let inner = self.inner.lock().await;
            inner
                .sessions
                .iter()
                .filter(|(_, session)| !matches!(session.fold, Fold::Unread { .. }))
                .map(|(id, _)| id.clone())
                .collect()
        };
        self.upstream
            .request(
                "agent.timeline.set_subscription.request",
                json!({ "agentIds": agent_ids }),
            )
            .await?;
        Ok(())
    }

    pub(crate) async fn open_session(
        &self,
        params: OpenSessionRequest,
        hold: &SnapshotHold,
    ) -> Reply {
        uniji_server::page::refuse_empty(params.limit)?;
        let id = params.session_id;
        let opening = self.opening.lock().await;
        let agent = self.known(&id).await?;
        let models = self.models(&agent).await;
        if let Some(transcript) = self.inner.lock().await.transcript(&id) {
            self.release_held(transcript);
        }
        self.seed(&id, &agent).await?;
        drop(opening);
        let available_commands = self.commands_for_open(&id).await;
        let mut inner = self.inner.lock().await;
        hold.begin();
        let config = map::config_options(&agent, &models);
        if let Some(session) = inner.sessions.get_mut(&id) {
            session.config.clone_from(&config);
        }
        let pending_permissions = Self::pending_permissions(&inner, &id);
        let status = inner
            .summary(&id)
            .map_or_else(|| map::status(&agent), |summary| summary.status().clone());
        let transcript = inner
            .transcript(&id)
            .ok_or_else(|| RpcError::unknown_session(&id))?;
        let page = uniji_server::page::newest(transcript.entries(), params.limit);
        encoded(&OpenSessionResponse {
            cursors: Vec::new(),
            session_id: id.clone(),
            transcript: page.entries,
            pending_permissions,
            pending_elicitations: Self::pending_elicitations(&inner, &id),
            state: status,
            seq: transcript.seq(),
            config_options: config,
            available_commands,
            prompt_suggestions: Vec::new(),
            earlier: page.earlier,
        })
    }

    pub(crate) async fn page(&self, params: PageRequest, hold: &SnapshotHold) -> Reply {
        uniji_server::page::refuse_empty(Some(params.limit))?;
        let id = params.session_id;
        let opening = self.opening.lock().await;
        let agent = self.known(&id).await?;
        self.seed(&id, &agent).await?;
        drop(opening);
        let inner = self.inner.lock().await;
        hold.begin();
        let transcript = inner
            .transcript(&id)
            .ok_or_else(|| RpcError::unknown_session(&id))?;
        let page = uniji_server::page::before(transcript.entries(), params.before, params.limit);
        encoded(&PageResponse {
            cursors: Vec::new(),
            session_id: id,
            transcript: page.entries,
            earlier: page.earlier,
            seq: transcript.seq(),
        })
    }

    /// Folds `id`'s history from Paseo unless a fold is already held. Callers
    /// hold `opening`, so two opens cannot both seed.
    async fn seed(&self, id: &str, agent: &AgentSnapshot) -> Result<(), RpcError> {
        if self.inner.lock().await.transcript(id).is_some() {
            return Ok(());
        }
        let (mut inner, buffered, history) = loop {
            if let Some(session) = self.inner.lock().await.sessions.get_mut(id) {
                session.begin_reading();
            }
            let fetched = async {
                self.timeline_subscription().await?;
                self.history(id).await
            }
            .await;
            let mut inner = self.inner.lock().await;
            let buffered = inner.sessions.get_mut(id).and_then(Session::end_reading);
            if inner.agent(id).is_none() {
                return Err(RpcError::unknown_session(id));
            }
            let history = fetched.map_err(|error| upstream_failure(&error))?;
            if let Some(buffered) = buffered
                && !buffered
                    .iter()
                    .any(|stream| other_epoch(history.epoch.as_deref(), stream))
            {
                break (inner, buffered, history);
            }
        };
        let running = inner
            .summary(id)
            .is_some_and(|summary| summary.status().has_turn());
        let mut transcript = Self::fresh_fold(
            &mut inner,
            id.to_string(),
            session_cwd(agent),
            &self.host,
            agent,
        );
        transcript.seed(&history.entries, running);
        transcript.paseo_epoch = history.epoch;
        let ended_in_history = transcript.turns_ended();
        let mut ignored = Vec::new();
        for stream in &buffered {
            Self::apply(&mut transcript, stream, &mut ignored);
        }
        let ended_while_fetching = transcript.turns_ended() > ended_in_history;
        transcript.relink(inner.kept.links(id), now());
        self.release_held(&transcript);
        self.queue_sizing(&mut transcript);
        if let Some(session) = inner.sessions.get_mut(id) {
            session.fold = Fold::Held(Box::new(transcript));
        }
        Self::record_pending_permissions(&mut inner, id);
        Self::record_pending_elicitations(&mut inner, id);
        drop(inner);
        if ended_while_fetching {
            self.link_seeded_turns(id, ended_in_history).await;
        }
        Ok(())
    }

    /// Fetches `id`'s history if no fold holds it, so [`Self::replay`] has one.
    pub(crate) async fn seed_known(&self, id: &str) -> Result<(), RpcError> {
        let _opening = self.opening.lock().await;
        let agent = self.known(id).await?;
        self.seed(id, &agent).await
    }

    /// `session/resume`'s `replayFrom: {type: "start"}`, and the number of the
    /// last [`Numbered`] it already reflects.
    pub(crate) async fn replay(
        &self,
        id: &str,
    ) -> Result<uniji_server::backend::History, RpcError> {
        let inner = self.inner.lock().await;
        let transcript = inner
            .transcript(id)
            .ok_or_else(|| RpcError::unknown_session(id))?;
        let history = uniji_server::replay::history(
            &id.to_string(),
            transcript.entries(),
            Vec::new(),
            inner.summary(id),
        );
        Ok((history, *self.sent()))
    }

    /// Where a new session would run, on what, and what its profile launches.
    async fn draft(
        &self,
        adapter: Option<&str>,
        cwd: Option<PathBuf>,
    ) -> Result<(String, PathBuf, ProfileLaunch), RpcError> {
        let cwd = match cwd {
            Some(cwd) => self.validated_cwd(cwd).await?,
            None => self.host.default_cwd.clone().ok_or_else(|| {
                RpcError::no_default(
                    NoDefault::Cwd,
                    "a cwd is required: this translator does not run on Paseo's host",
                )
            })?,
        };
        let provider = map::provider_for(adapter, &self.adapters().await)?;
        let launch = map::profile_launch(&provider, &self.agent_profiles().await);
        Ok((provider, cwd, launch))
    }

    /// A catalog request Paseo answers with an error, as it does for a
    /// provider still loading, or does not answer in time, reads as offering nothing.
    async fn listed<T: serde::de::DeserializeOwned>(
        &self,
        kind: &'static str,
        fields: Value,
        key: &str,
    ) -> Vec<T> {
        tokio::time::timeout(CATALOG_TIMEOUT, self.upstream.request(kind, fields))
            .await
            .ok()
            .and_then(Result::ok)
            .and_then(|payload| payload.get(key).cloned())
            .and_then(|listed| serde_json::from_value(listed).ok())
            .unwrap_or_default()
    }

    async fn starting(
        &self,
        provider: &str,
        cwd: &Path,
        base: ProfileLaunch,
        values: &[InitialSessionConfigOption],
    ) -> (ProfileLaunch, map::Catalog) {
        let where_ = json!({ "provider": provider, "cwd": cwd });
        let (entries, models, agent_modes) = tokio::join!(
            self.listed::<ProviderEntry>(
                "get_providers_snapshot_request",
                json!({ "cwd": cwd }),
                "entries",
            ),
            self.listed("list_provider_models_request", where_.clone(), "models"),
            self.listed("list_provider_modes_request", where_, "modes"),
        );
        let mut catalog = map::Catalog {
            models,
            modes: agent_modes,
            default_mode: entries
                .into_iter()
                .find(|entry| entry.provider == provider)
                .and_then(|entry| entry.default_mode_id),
            features: Vec::new(),
        };
        let draft = map::launch_with(base.clone(), values, &catalog);
        catalog.features = self
            .listed(
                "list_provider_features_request",
                json!({ "draftConfig": map::draft_config(provider, cwd, &draft) }),
                "features",
            )
            .await;
        (map::launch_with(base, values, &catalog), catalog)
    }

    pub(crate) async fn session_options(&self, params: SessionOptionsRequest) -> Reply {
        if let Some(session_id) = &params.session_id {
            return self.current_options(session_id).await;
        }
        let SessionOptionsMeta {
            adapter,
            config_options: starting,
        } = params.uniji();
        let (provider, cwd, base) = self.draft(adapter.as_deref(), params.cwd).await?;
        let (launch, catalog) = self.starting(&provider, &cwd, base, &starting).await;
        let available_commands = self
            .inner
            .lock()
            .await
            .command_record
            .answer(&provider, Some(&cwd));
        encoded(
            &SessionOptionsResponse::new()
                .config_options(map::preview(&launch, &catalog))
                .available_commands(available_commands),
        )
    }

    /// `session/options` naming a session: its set as `session/open` reads it.
    async fn current_options(&self, id: &str) -> Reply {
        let agent = self.known(id).await?;
        let models = self.models(&agent).await;
        let available_commands = self.commands_for_open(id).await;
        encoded(
            &SessionOptionsResponse::new()
                .config_options(map::config_options(&agent, &models))
                .available_commands(available_commands),
        )
    }

    pub(crate) async fn new_session(&self, params: NewSessionRequest) -> Reply {
        let uniji = params.uniji();
        let title = uniji_server::title::asked(&params, uniji_server::title::LIMIT)?;
        let (provider, cwd, base) = self
            .draft(uniji.adapter.as_deref(), params.cwd.clone())
            .await?;
        let worktree = if uniji.worktree.is_some() {
            self.refuse_outside_a_repository(&cwd).await?;
            Some(uniji_server::worktree::new_branch())
        } else {
            None
        };
        let create = |launch: &ProfileLaunch| {
            let create = map::create_agent(&provider, &cwd, launch);
            let create = map::titled(create, title.as_deref());
            match &worktree {
                Some(branch) => map::in_new_worktree(create, branch),
                None => create,
            }
        };
        let payload = self
            .create_starting(&provider, &cwd, base, &params.config_options, create)
            .await
            .map_err(|error| upstream_failure(&error))?;
        let agent = payload
            .get("agent")
            .cloned()
            .and_then(|agent| serde_json::from_value::<AgentSnapshot>(agent).ok())
            .ok_or_else(|| RpcError::internal_error("agent_created carried no agent"))?;
        let session_id = agent.id.clone();
        self.person_titles.started_with(&session_id, title).await;
        let models = self.models(&agent).await;
        let config_options = map::config_options(&agent, &models);
        let mut out = Vec::new();
        self.ensure_checkout(&agent.cwd).await;
        let mut inner = self.inner.lock().await;
        Self::upsert(&mut inner, agent, &mut out);
        self.send(out);
        drop(inner);
        let available_commands = self.listed_commands(&session_id).await;
        encoded(
            &NewSessionResponse::new(session_id)
                .config_options(config_options)
                .available_commands(available_commands),
        )
    }

    /// Creates an agent at `values`, or at `base` alone when Paseo refuses them.
    async fn create_starting(
        &self,
        provider: &str,
        cwd: &Path,
        base: ProfileLaunch,
        values: &[InitialSessionConfigOption],
        create: impl Fn(&ProfileLaunch) -> Value,
    ) -> anyhow::Result<Value> {
        let launch = if values.is_empty() {
            None
        } else {
            let (launch, _) = self.starting(provider, cwd, base.clone(), values).await;
            Some(launch)
        };
        let created = self
            .upstream
            .request(
                "create_agent_request",
                create(launch.as_ref().unwrap_or(&base)),
            )
            .await;
        match created {
            // Only a refusal: a create that timed out may have made the agent.
            Err(error) if launch.is_some() && error.downcast_ref::<Refused>().is_some() => {
                tracing::info!("starting values refused, creating without them: {error:#}");
                self.upstream
                    .request("create_agent_request", create(&base))
                    .await
            }
            created => created,
        }
    }

    async fn refuse_outside_a_repository(&self, cwd: &Path) -> Result<(), RpcError> {
        let cwd = cwd.to_string_lossy();
        // Read fresh: a cached reading is not pushed for a directory outside every
        // Paseo workspace, so a `git init` since would never reach it.
        let Some(status) = self.read_checkout(&cwd).await else {
            return Ok(());
        };
        let is_git = status.is_git;
        self.inner
            .lock()
            .await
            .checkouts
            .insert(cwd.clone().into_owned(), Some(status));
        // An unreadable status leaves the call to Paseo, whose refusal reads as
        // AGENT_UNAVAILABLE rather than INVALID_PARAMS.
        if is_git == Some(false) {
            return Err(RpcError::not_a_repository(
                &cwd,
                format!("{cwd} is not in a git repository, so it has no worktree to make"),
            ));
        }
        Ok(())
    }

    pub(crate) async fn list_directory(&self, params: ListDirectoryRequest) -> Reply {
        if let Some(path) = params.path.as_deref() {
            uniji_server::directory::admit(path)?;
        }
        let payload = self
            .upstream
            .request("project.list.request", json!({}))
            .await
            .map_err(|error| upstream_failure(&error))?;
        let projects: Vec<Project> =
            serde_json::from_value(payload.get("projects").cloned().unwrap_or_default())
                .map_err(|error| RpcError::internal_error(format!("project list: {error}")))?;
        let mut listing = match params.path.as_deref() {
            None => match projects.as_slice() {
                [only] => self
                    .explore(Path::new(&only.project_root_path), None)
                    .await
                    .unwrap_or_else(|_| map::root_set(&projects)),
                _ => map::root_set(&projects),
            },
            Some(path) => {
                let refused = || RpcError::path_not_browsable(path.display());
                let root = map::project_root(&projects, path).ok_or_else(refused)?;
                self.explore(root, Some(path))
                    .await
                    .map_err(|_| refused())?
            }
        };
        if let Some(path) = &listing.path {
            listing.is_git = self
                .read_checkout(&path.to_string_lossy())
                .await
                .and_then(|status| status.is_git);
        }
        encoded(&listing)
    }

    async fn explore(&self, root: &Path, path: Option<&Path>) -> Result<DirectoryListing> {
        let payload = self
            .upstream
            .request(
                "file_explorer_request",
                json!({
                    "cwd": root.to_string_lossy(),
                    "path": path.map_or_else(|| ".".into(), Path::to_string_lossy),
                    "mode": "list",
                }),
            )
            .await?;
        let directory: ExplorerDirectory = serde_json::from_value(
            payload
                .get("directory")
                .cloned()
                .context("file_explorer_response carried no directory")?,
        )?;
        Ok(map::listing(root, &directory))
    }

    /// The spec's `INVALID_PARAMS` for a missing `cwd`; Paseo's own check on
    /// `create_agent_request` would surface as `AGENT_UNAVAILABLE`.
    async fn validated_cwd(&self, cwd: PathBuf) -> Result<PathBuf, RpcError> {
        absolute(&cwd)?;
        self.upstream
            .request(
                "file_explorer_request",
                json!({ "cwd": cwd.to_string_lossy(), "mode": "list" }),
            )
            .await
            .map_err(|error| {
                RpcError::cwd_unavailable(
                    cwd.display(),
                    format!(
                        "cwd is not a readable directory: {} ({error:#})",
                        cwd.display()
                    ),
                    None,
                )
            })?;
        Ok(cwd)
    }

    /// Numbered through the last event sent while `inner` is held, as [`Self::replay`] is.
    pub(crate) async fn current_state(
        &self,
        id: &str,
    ) -> Result<uniji_server::backend::History, RpcError> {
        let inner = self.inner.lock().await;
        let summary = inner
            .summary(id)
            .ok_or_else(|| RpcError::unknown_session(id))?;
        Ok((
            uniji_server::replay::current(&id.to_string(), summary),
            *self.sent(),
        ))
    }

    pub(crate) async fn known_session(&self, id: &str) -> Result<(), RpcError> {
        self.known(id).await.map(drop)
    }

    /// A session a client remembers may not be listed yet, so an id is refused
    /// as unknown only once every agent has been read.
    pub(crate) async fn known(&self, id: &str) -> Result<AgentSnapshot, RpcError> {
        if let Some(agent) = self.held(id).await {
            return Ok(agent);
        }
        let _ = self.listed.subscribe().wait_for(Option::is_some).await;
        self.held(id)
            .await
            .ok_or_else(|| RpcError::unknown_session(id))
    }

    async fn vouch(
        &self,
        named: Option<String>,
    ) -> Result<Option<uniji_server::sender::Sender>, RpcError> {
        let Some(id) = named else { return Ok(None) };
        let listed = self
            .known(&id)
            .await
            .ok()
            .map(|agent| agent.title.unwrap_or_default());
        sender::vouch(id, listed).map(Some)
    }

    async fn held(&self, id: &str) -> Option<AgentSnapshot> {
        self.inner.lock().await.agent(id).cloned()
    }

    async fn turn_running(&self, id: &str) -> Result<(), RpcError> {
        let sent = self
            .inner
            .lock()
            .await
            .sessions
            .get(id)
            .is_some_and(|session| session.turn_sent.is_some());
        match map::status(&self.known(id).await?) {
            status if status.has_turn() => Ok(()),
            _ if sent => Ok(()),
            _ => Err(RpcError::no_turn_running(id)),
        }
    }

    async fn send_message(
        &self,
        agent_id: &str,
        prompt: &PaseoPrompt,
        behavior: Option<&str>,
        echo: Option<(Echo, Vec<SentImage>)>,
    ) -> anyhow::Result<String> {
        let sent = self.messages_sent.fetch_add(1, Ordering::Relaxed);
        let message_id = map::message_id(self.booted_at, sent);
        let echoed = echo.is_some();
        // Before the request: Paseo can push the user entry before it answers.
        if let Some((echo, images)) = echo {
            self.inner.lock().await.kept.keep(&message_id, echo, images);
        }
        let requested = self
            .upstream
            .request(
                "send_agent_message_request",
                map::send_message(agent_id, prompt, behavior, &message_id),
            )
            .await;
        if let Err(error) = requested {
            // A timeout or a lost connection may follow a send Paseo recorded.
            if echoed && error.downcast_ref::<Refused>().is_some() {
                self.inner.lock().await.kept.release(&message_id);
            }
            return Err(error);
        }
        let now = jiff::Timestamp::now()
            .as_millisecond()
            .max(0)
            .unsigned_abs();
        if let Some(session) = self.inner.lock().await.sessions.get_mut(agent_id) {
            session.turn_sent = Some(now);
        }
        Ok(message_id)
    }

    pub(crate) async fn prompt(&self, params: PromptRequest) -> Reply {
        self.known(&params.session_id.0).await?;
        check_prompt(&params.prompt, &map::prompt_capabilities())?;
        let hand_over = self.hand_overs.accept(&params.session_id.0);
        let sender = self.vouch(sender::named_on_prompt(&params)).await?;
        let (prompt, echo) = {
            let mut inner = self.inner.lock().await;
            let session_id = &params.session_id.0;
            let prompt = map::paseo_prompt(&params.prompt, |id| {
                inner.kept.upload_of(session_id, id).cloned()
            })?;
            let (mut echo, images) = Self::echo(&mut inner.kept, &params.prompt, self.booted_at)?;
            echo.sender = sender;
            (prompt, (echo, images))
        };
        // Before the send: Paseo can push the user entry before it answers.
        let mut events = self.events.subscribe();
        hand_over.send()?;
        let sent = self
            .send_message(&params.session_id.0, &prompt, None, Some(echo))
            .await
            .map_err(|error| upstream_failure(&error))?;
        if hand_over.taken()
            && let Err(error) = self.interrupt(&params.session_id.0).await
        {
            tracing::warn!(session = %params.session_id, ?error, "could not stop a turn cancelled as it was handed over");
        }
        self.until_recorded(&mut events, &params.session_id.0, &sent)
            .await;
        encoded(&uniji_protocol::prompt::PromptResponse::new(sent))
    }

    fn echo(
        kept: &mut Kept,
        prompt: &[ContentBlock],
        booted_at: u64,
    ) -> Result<(Echo, Vec<SentImage>), RpcError> {
        let mut texts = Vec::new();
        let mut links = Vec::new();
        let mut images = Vec::new();
        for block in prompt {
            match block {
                ContentBlock::Text(text) => texts.push(text.text.clone()),
                ContentBlock::ResourceLink(link) => links.push(link.clone()),
                ContentBlock::Image(image) => {
                    let bytes = data_encoding::BASE64
                        .decode(image.data.as_bytes())
                        .map_err(|_| RpcError::invalid_params("an image's data is not base64"))?;
                    let id = kept.image_id(booted_at);
                    let name = format!(
                        "image-{}.{}",
                        images.len() + 1,
                        upload::extension_for(image.mime_type.as_ref())
                    );
                    links.push(media::link(
                        &name,
                        media_uri(&id),
                        image.mime_type.as_ref(),
                        u64::try_from(bytes.len()).ok(),
                        media::dimensions(&bytes),
                    ));
                    images.push(SentImage {
                        id,
                        mime_type: image.mime_type.to_string(),
                        bytes: bytes.into(),
                    });
                }
                _ => {}
            }
        }
        Ok((
            Echo {
                text: texts.join("\n\n"),
                links,
                sender: None,
            },
            images,
        ))
    }

    pub(crate) async fn fetch(&self, params: FetchFileRequest) -> Reply {
        if let Some(path) = file_path(&params.uri) {
            return self.fetch_path(&params, &path).await;
        }
        let resolved = {
            let inner = self.inner.lock().await;
            if let Some((path, mime_type)) = Self::linked_host_file(&inner, &params) {
                drop(inner);
                let source = self
                    .linked_within_project(&params, &path, mime_type)
                    .await?;
                return Self::answer(params, source).await;
            }
            Self::resolve(&inner, &params.uri, params.session_id.as_deref())?
        };
        let source = match resolved {
            Source::File { path, mime_type } if self.host.files == HostFiles::ThroughPaseo => {
                let (limit, reads) = Self::read_limit(params.preview);
                let bytes = self
                    .read_through_paseo(&path, limit)
                    .await
                    .map_err(|error| Self::read_refused(&params.uri, limit, reads, &error))?;
                Source::Held { bytes, mime_type }
            }
            source => source,
        };
        Self::answer(params, source).await
    }

    async fn answer(params: FetchFileRequest, source: Source) -> Reply {
        let fetched =
            tokio::task::spawn_blocking(move || Self::fetched(&params.uri, source, params.preview))
                .await
                .map_err(|error| RpcError::internal_error(error.to_string()))??;
        encoded(&fetched)
    }

    /// A message's link to a host file resolves only in the session whose transcript holds it.
    fn linked_host_file(inner: &Inner, params: &FetchFileRequest) -> Option<(PathBuf, String)> {
        let transcript = inner.transcript(params.session_id.as_deref()?)?;
        file_links::linked_host_file(transcript.entries(), &params.uri)
    }

    /// A linked file is read again under the project holding it, since a symlink may have moved
    /// since it was linked.
    async fn linked_within_project(
        &self,
        params: &FetchFileRequest,
        path: &Path,
        mime_type: String,
    ) -> Result<Source, RpcError> {
        let uri = params.uri.as_str();
        let not_found = || RpcError::resource_not_found(uri);
        let roots = self
            .project_roots()
            .await
            .map_err(|error| upstream_failure(&error))?;
        match self.host.files {
            HostFiles::OnThisDisk => match canonical_within_any(&roots, path).await {
                Some(path) if is_regular(&path).await => Ok(Source::File { path, mime_type }),
                _ => Err(not_found()),
            },
            HostFiles::ThroughPaseo => {
                let root = innermost(&roots, path).ok_or_else(not_found)?;
                let (limit, reads) = Self::read_limit(params.preview);
                let bytes = self
                    .read_within(root, path, limit)
                    .await
                    .map_err(|error| scoped_read_refused(uri, limit, reads, &error))?;
                Ok(Source::Held { bytes, mime_type })
            }
        }
    }

    async fn fetch_path(&self, params: &FetchFileRequest, path: &Path) -> Reply {
        let uri = params.uri.as_str();
        let not_found = || RpcError::resource_not_found(uri);
        let roots = self
            .project_roots()
            .await
            .map_err(|error| upstream_failure(&error))?;
        let (limit, reads) = Self::read_limit(params.preview);
        let (path, bytes, mime_type) = match self.host.files {
            HostFiles::OnThisDisk => {
                let path = canonical_within_any(&roots, path)
                    .await
                    .ok_or_else(not_found)?;
                let mime_type = sniff::media_type_of(&path).await.map_err(|_| not_found())?;
                if !sniff::is_served_by_path(&mime_type) {
                    return Err(not_found());
                }
                let metadata = tokio::fs::metadata(&path).await.map_err(|_| not_found())?;
                if metadata.len() > limit {
                    return Err(over_limit(uri, metadata.len(), limit, reads));
                }
                let bytes = read_regular(&path, limit + 1).await.ok_or_else(not_found)?;
                // The file may grow while it is read.
                let read = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
                if read > limit {
                    return Err(over_limit(uri, read, limit, reads));
                }
                (path, bytes, mime_type)
            }
            HostFiles::ThroughPaseo => {
                let path = file_links::lexical(path).ok_or_else(not_found)?;
                let root = innermost(&roots, &path).ok_or_else(not_found)?;
                let bytes = match self.read_within(root, &path, limit).await {
                    Ok(bytes) => bytes.to_vec(),
                    Err(error) if refused_too_large(&error) && !may_be_served(&path) => {
                        return Err(not_found());
                    }
                    Err(error) => return Err(scoped_read_refused(uri, limit, reads, &error)),
                };
                let mime_type = sniff::media_type(&bytes, &path);
                if !sniff::is_served_by_path(&mime_type) {
                    return Err(not_found());
                }
                (path, bytes, mime_type)
            }
        };
        let mut lookup = Lookup {
            hub: self,
            cwd: path.parent().map(Path::to_path_buf),
            roots: roots.clone(),
        };
        uniji_server::fetch::text(uri, bytes, mime_type, params.preview, &mut lookup).await
    }

    /// Paseo's projects, the only roots its explorer reads under.
    async fn project_roots(&self) -> Result<Vec<PathBuf>> {
        let payload = self
            .upstream
            .request("project.list.request", json!({}))
            .await?;
        let projects: Vec<Project> =
            serde_json::from_value(payload.get("projects").cloned().unwrap_or_default())?;
        Ok(projects
            .into_iter()
            .map(|project| PathBuf::from(project.project_root_path))
            .collect())
    }

    /// The file at `path` inside the project at `root`, typed by its first bytes. Through Paseo,
    /// a file over [`LOOKUP_READ`] is typed by its name: Paseo has no partial read.
    /// The file `path` names inside one of `roots`. On this disk its `..` parts are resolved after
    /// the symlinks before them; through Paseo, lexically, as Paseo's explorer does.
    pub(crate) async fn file_in_project(&self, roots: &[PathBuf], path: &Path) -> Option<Found> {
        match self.host.files {
            HostFiles::OnThisDisk => {
                let canonical = canonical_within_any(roots, path).await?;
                let mime_type = sniff::media_type_of(&canonical).await.ok()?;
                Some(Found::at(canonical, mime_type))
            }
            HostFiles::ThroughPaseo => {
                let path = file_links::lexical(path)?;
                let root = innermost(roots, &path)?;
                match self.read_within(root, &path, LOOKUP_READ).await {
                    Ok(bytes) => Some(Found::at(&path, sniff::media_type(&bytes, &path))),
                    Err(error) if refused_too_large(&error) => {
                        Some(Found::at(&path, upload::mime_for(&path)))
                    }
                    Err(_) => None,
                }
            }
        }
    }

    /// Never answered from what is held, which a read outside `root` may have filled; what it
    /// reads is held for a later fetch.
    async fn read_within(&self, root: &Path, path: &Path, limit: u64) -> Result<Arc<[u8]>> {
        let bytes: Arc<[u8]> = self
            .upstream
            .read_file_within(&root.to_string_lossy(), &path.to_string_lossy(), limit)
            .await?
            .into();
        self.held_files().hold(path, Arc::clone(&bytes));
        Ok(bytes)
    }

    /// Links the open turn's entries before the event that closes it is folded.
    async fn link_open_turn(&self, agent_id: &str) {
        let (entries, cwd) = {
            let inner = self.inner.lock().await;
            let Some(transcript) = inner.transcript(agent_id) else {
                return;
            };
            if !transcript.turn_is_open() {
                return;
            }
            (
                file_links::open_turn(transcript.entries()).to_vec(),
                Self::cwd_of(&inner, agent_id),
            )
        };
        self.link_entries(agent_id, &entries, cwd).await;
    }

    /// Links each turn after the first `ended_in_history`, which ended in the pushes held while
    /// `agent_id`'s history was fetched, before the session it opens is replayed.
    async fn link_seeded_turns(&self, agent_id: &str, ended_in_history: usize) {
        let (turns, cwd) = {
            let inner = self.inner.lock().await;
            let Some(transcript) = inner.transcript(agent_id) else {
                return;
            };
            let turns: Vec<Vec<TranscriptEntry>> = transcript
                .entries()
                .split_inclusive(|entry| matches!(entry.body, EntryBody::TurnEnd(_)))
                .filter(|turn| {
                    matches!(
                        turn.last().map(|end| &end.body),
                        Some(EntryBody::TurnEnd(_))
                    )
                })
                .skip(ended_in_history)
                .map(|turn| &turn[..turn.len() - 1])
                .map(<[TranscriptEntry]>::to_vec)
                .collect();
            (turns, Self::cwd_of(&inner, agent_id))
        };
        for turn in turns {
            self.link_entries(agent_id, &turn, cwd.clone()).await;
        }
    }

    /// Links the turn `entries` ends on, and keeps what it gained for a later fold.
    async fn link_entries(
        &self,
        agent_id: &str,
        entries: &[TranscriptEntry],
        cwd: Option<PathBuf>,
    ) {
        let lookup = async {
            let roots = self
                .project_roots()
                .await
                .inspect_err(|error| {
                    tracing::warn!(
                        agent = agent_id,
                        "no project list to link files under: {error:#}"
                    );
                })
                .ok()?;
            Some(Lookup {
                hub: self,
                cwd,
                roots,
            })
        };
        let gains = Folded {
            hub: self,
            agent_id,
        };
        file_links::link_ending(entries, lookup, &gains).await;
    }

    /// A host file an agent's message shows resolves only in the session whose transcript holds it.
    fn resolve(inner: &Inner, uri: &str, session_id: Option<&str>) -> Result<Source, RpcError> {
        if let Some(id) = upload_id(uri) {
            let file = inner
                .kept
                .upload(id)
                .ok_or_else(|| RpcError::resource_not_found(uri))?;
            let path = file
                .get("path")
                .and_then(Value::as_str)
                .ok_or_else(|| RpcError::resource_not_found(uri))?;
            let mime_type = file
                .get("mimeType")
                .and_then(Value::as_str)
                .unwrap_or("application/octet-stream");
            return Ok(Source::File {
                path: PathBuf::from(path),
                mime_type: mime_type.to_string(),
            });
        }
        if let Some(id) = media_id(uri) {
            match inner.kept.image(id) {
                Some(KeptImage::Held { bytes, mime_type }) => {
                    return Ok(Source::Held { bytes, mime_type });
                }
                Some(KeptImage::OnDisk { path, mime_type }) => {
                    return Ok(Source::Kept { path, mime_type });
                }
                None => {}
            }
            let path = session_id
                .and_then(|session| inner.transcript(session))
                .and_then(|transcript| transcript.linked(id))
                .ok_or_else(|| RpcError::resource_not_found(uri))?;
            return Ok(Source::File {
                path: path.to_path_buf(),
                mime_type: upload::mime_for(path).to_string(),
            });
        }
        Err(RpcError::invalid_params(format!(
            "{uri} is not a URI this server issued"
        )))
    }

    fn fetched(
        uri: &str,
        source: Source,
        preview: Option<PreviewSize>,
    ) -> Result<BlobResourceContents, RpcError> {
        let (limit, reads) = Self::read_limit(preview);
        let (bytes, mime_type) = match source {
            Source::File { path, mime_type } | Source::Kept { path, mime_type } => {
                (Self::read_file(uri, &path, limit, reads)?, mime_type)
            }
            Source::Held { bytes, mime_type } => (bytes.to_vec(), mime_type),
        };
        uniji_server::fetch::blob(uri, bytes, mime_type, preview)
    }

    /// Sends what `transcript` linked but could not size to be read through
    /// Paseo; a translator reading its own disk already tried that disk.
    fn queue_sizing(&self, transcript: &mut Transcript) {
        let media = transcript.take_unsized_media();
        if self.host.files == HostFiles::ThroughPaseo {
            for media in media {
                let _ = self.sizing.send(media);
            }
        }
    }

    /// One read at a time, so a seed linking many images does not flood the relay.
    async fn size_media(hub: Weak<Self>, mut queue: mpsc::UnboundedReceiver<(String, PathBuf)>) {
        while let Some((id, path)) = queue.recv().await {
            let Some(hub) = hub.upgrade() else { return };
            let Some(facts) = hub.read_media_facts(&path).await else {
                continue;
            };
            let mut inner = hub.inner.lock().await;
            let at = now();
            let out = inner
                .sessions
                .values_mut()
                .filter_map(Session::transcript_mut)
                .flat_map(|transcript| transcript.sized(&id, facts.0, facts.1, at))
                .collect();
            hub.send(out);
        }
    }

    /// A media file's size and, for an image, its dimensions.
    async fn read_media_facts(&self, path: &Path) -> Option<(u64, Option<(u32, u32)>)> {
        let bytes = self
            .read_through_paseo(path, MAX_PREVIEW_SOURCE)
            .await
            .inspect_err(|error| tracing::debug!(?path, "media not sized: {error:#}"))
            .ok()?;
        let size = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
        Some((size, media::dimensions(&bytes)))
    }

    /// A held file over `limit` is read again, so Paseo's refusal of it stays the answer.
    async fn read_through_paseo(&self, path: &Path, limit: u64) -> Result<Arc<[u8]>> {
        let held = self.held_files().get(path);
        if let Some(bytes) =
            held.filter(|bytes| u64::try_from(bytes.len()).is_ok_and(|length| length <= limit))
        {
            return Ok(bytes);
        }
        let bytes: Arc<[u8]> = self
            .upstream
            .read_file(&path.to_string_lossy(), limit)
            .await?
            .into();
        self.held_files().hold(path, Arc::clone(&bytes));
        Ok(bytes)
    }

    /// An open reads its links afresh, since an agent may have rewritten a
    /// path since it was held.
    fn release_held(&self, transcript: &Transcript) {
        let mut held = self.held_files();
        for path in transcript.linked_paths() {
            held.release(path);
        }
    }

    fn held_files(&self) -> std::sync::MutexGuard<'_, HeldFiles> {
        locked(&self.held)
    }

    fn read_limit(preview: Option<PreviewSize>) -> (u64, &'static str) {
        match preview {
            Some(_) => (MAX_PREVIEW_SOURCE, PREVIEW_READS),
            None => (upload::MAX_UPLOAD, "a fetch returns"),
        }
    }

    /// Paseo names a missing file only in Node's message, so `ENOENT`, `ENOTDIR`
    /// and a path that is not a file read as not found (`-32002`).
    fn read_refused(uri: &str, limit: u64, reads: &str, error: &anyhow::Error) -> RpcError {
        let refusal = error
            .downcast_ref::<upstream::Refused>()
            .map(|refused| refused.message.as_str());
        match refusal {
            Some(message)
                if message.starts_with("ENOENT")
                    || message.starts_with("ENOTDIR")
                    || message == NOT_A_FILE =>
            {
                RpcError::resource_not_found(uri)
            }
            Some(upstream::TOO_LARGE) => too_large(
                limit,
                reads,
                None,
                format!("{uri} is over the {limit} {reads}"),
            ),
            _ => upstream_failure(error),
        }
    }

    fn read_file(uri: &str, path: &Path, limit: u64, reads: &str) -> Result<Vec<u8>, RpcError> {
        let gone = |error: std::io::Error| {
            if error.kind() == std::io::ErrorKind::NotFound {
                RpcError::resource_not_found(uri)
            } else {
                RpcError::internal_error(error.to_string())
            }
        };
        let size = std::fs::metadata(path).map_err(gone)?.len();
        if size > limit {
            return Err(over_limit(uri, size, limit, reads));
        }
        std::fs::read(path).map_err(gone)
    }

    pub(crate) async fn upload(&self, params: UploadFileRequest) -> Reply {
        let bytes = upload::decode_upload(&params, upload::MAX_UPLOAD)?;
        let modified_at = jiff::Timestamp::now().to_string();
        let payload = self
            .upstream
            .request_with_frames(
                "file.upload.request",
                json!({
                    "fileName": params.name,
                    "mimeType": params.mime_type,
                    "size": bytes.len(),
                    "modifiedAt": modified_at,
                }),
                |request_id| {
                    wire::file_frames(
                        request_id,
                        &params.name,
                        &params.mime_type,
                        &bytes,
                        &modified_at,
                    )
                },
            )
            .await
            .map_err(|error| upstream_failure(&error))?;
        let file = payload
            .get("file")
            .filter(|file| file.is_object())
            .cloned()
            .ok_or_else(|| RpcError::internal_error("Paseo stored no file"))?;
        let id = file
            .get("id")
            .and_then(Value::as_str)
            .ok_or_else(|| RpcError::internal_error("Paseo's uploaded file has no id"))?
            .to_string();
        let mut inner = self.inner.lock().await;
        if inner.agent(&params.session_id).is_none() {
            return Err(RpcError::unknown_session(&params.session_id));
        }
        inner.kept.keep_upload(&params.session_id, id.clone(), file);
        Ok(upload::uploaded_link(
            &params.name,
            &params.mime_type,
            bytes.len(),
            &id,
        ))
    }

    /// A steer with no turn running is a prompt.
    pub(crate) async fn steer(&self, params: PromptRequest) -> Reply {
        let id = params.session_id.0.clone();
        match self.turn_running(&id).await {
            Ok(()) => {}
            Err(error) if error.code == error_code::NO_TURN_RUNNING => {
                return self.prompt(params).await;
            }
            Err(error) => return Err(error),
        }
        check_prompt(&params.prompt, &map::prompt_capabilities())?;
        let sender = self.vouch(sender::named_on_prompt(&params)).await?;
        let (prompt, echo) = {
            let mut inner = self.inner.lock().await;
            let session_id = &params.session_id.0;
            let prompt = map::paseo_prompt(&params.prompt, |id| {
                inner.kept.upload_of(session_id, id).cloned()
            })?;
            let echo = match sender {
                Some(sender) => {
                    let (mut echo, images) =
                        Self::echo(&mut inner.kept, &params.prompt, self.booted_at)?;
                    echo.sender = Some(sender);
                    Some((echo, images))
                }
                None => None,
            };
            (prompt, echo)
        };
        let mut events = self.events.subscribe();
        let sent = self
            .send_message(&id, &prompt, Some("steer"), echo)
            .await
            .map_err(|error| unanswered_or_refused(&error))?;
        self.until_recorded(&mut events, &id, &sent).await;
        encoded(&uniji_protocol::prompt::PromptResponse::new(sent))
    }

    /// Waits for the fold to record `sent`, where a client has the session open.
    async fn until_recorded(
        &self,
        events: &mut broadcast::Receiver<Emitted>,
        session_id: &str,
        sent: &str,
    ) {
        let folded = self.inner.lock().await.transcript(session_id).is_some();
        if folded
            && tokio::time::timeout(RECORD_WAIT, recorded(events, session_id, sent))
                .await
                .is_err()
        {
            tracing::warn!(session = %session_id, "paseo never echoed the message");
        }
    }

    pub(crate) async fn cancel(&self, params: CancelSessionNotification) -> Reply {
        let id = &params.session_id.0;
        match self.turn_running(id).await {
            Ok(()) => self.interrupt(id).await?,
            Err(error)
                if error.code == error_code::NO_TURN_RUNNING && self.hand_overs.cancel(id) => {}
            Err(error) => return Err(error),
        }
        Ok(json!({}))
    }

    async fn interrupt(&self, id: &str) -> Result<(), RpcError> {
        self.upstream
            .request("cancel_agent_request", json!({ "agentId": id }))
            .await
            .map(drop)
            .map_err(|error| upstream_failure(&error))
    }

    /// Paseo cancels a running turn itself before rewinding, so no turn gate here.
    pub(crate) async fn rewind(&self, params: RewindRequest) -> Reply {
        let agent = self.known(&params.session_id).await?;
        uniji_server::rewind::admit(
            &params,
            map::rewind_capability(&agent.capabilities).as_ref(),
            map::status(&agent).has_turn(),
        )?;
        let hub = self
            .me
            .upgrade()
            .ok_or_else(|| RpcError::unreachable("the translator is stopping"))?;
        // Detached: uniji-server aborts an answer whose connection drops, and Paseo
        // never echoes the replacement to the connection that asked for it.
        tokio::spawn(async move { hub.rewind_detached(params).await })
            .await
            .map_err(|error| RpcError::internal_error(format!("{error}")))?
    }

    async fn rewind_detached(&self, params: RewindRequest) -> Reply {
        let rewound = self
            .upstream
            .request(
                "agent.rewind.request",
                json!({
                    "agentId": params.session_id,
                    "messageId": params.message_id,
                    "mode": params.mode,
                }),
            )
            .await;
        let refused = match &rewound {
            Ok(reply) => reply.get("ok") != Some(&Value::Bool(true)),
            Err(error) => error.downcast_ref::<crate::upstream::Refused>().is_some(),
        };
        if !refused && params.mode != RewindMode::Files {
            let mut inner = self.inner.lock().await;
            let from = inner
                .transcript(&params.session_id)
                .and_then(|transcript| prompt_turn(transcript.entries(), &params.message_id));
            inner.kept.forget_links_from(&params.session_id, from);
            let mut out = Vec::new();
            Self::transcript_replaced(&mut inner, &params.session_id, &mut out);
            self.send(out);
        }
        match rewound {
            Ok(_) if !refused => Ok(json!({})),
            Ok(_) => Err(RpcError::agent_failed("paseo did not rewind", None)),
            Err(error) => Err(unanswered_or_refused(&error)),
        }
    }

    pub(crate) async fn fork_capability(
        &self,
        session_id: &str,
    ) -> Result<Option<ForkCapability>, RpcError> {
        self.known(session_id).await?;
        Ok(Some(map::fork_capability()))
    }

    pub(crate) async fn fork(&self, params: ForkSessionRequest) -> Reply {
        let source = self.known(&params.session_id).await?;
        let uniji = params.uniji();
        let blocks = uniji.prompt.unwrap_or_default();
        check_prompt(&blocks, &map::prompt_capabilities())?;
        let cwd = match params.cwd.clone() {
            Some(cwd) => Some(self.validated_cwd(PathBuf::from(cwd)).await?),
            None => None,
        };
        let boundary = match &uniji.message_id {
            None => Some(json!({})),
            Some(message_id) => {
                let ordinal = self
                    .inner
                    .lock()
                    .await
                    .transcript(&source.id)
                    .and_then(|transcript| transcript.prompt_ordinal(message_id));
                let history = self
                    .history(&source.id)
                    .await
                    .map_err(|error| upstream_failure(&error))?;
                map::fork_boundary(
                    &history.entries,
                    history.epoch.as_deref(),
                    message_id,
                    ordinal,
                )?
            }
        };
        let history = match boundary {
            Some(boundary) => Some(self.fork_context(&source.id, boundary).await?),
            None => None,
        };
        let message_id = map::message_id(
            self.booted_at,
            self.messages_sent.fetch_add(1, Ordering::Relaxed),
        );
        let prompt = {
            let mut inner = self.inner.lock().await;
            let prompt =
                map::paseo_prompt(&blocks, |id| inner.kept.upload_of(&source.id, id).cloned())?;
            let (echo, images) = Self::echo(&mut inner.kept, &blocks, self.booted_at)?;
            inner.kept.keep(&message_id, echo, images);
            prompt
        };
        let create = |launch: &ProfileLaunch| {
            let history = history.clone();
            map::create_fork(
                &source,
                launch,
                cwd.as_deref(),
                &prompt,
                history,
                &message_id,
            )
        };
        let runs_in = cwd.as_deref().unwrap_or(Path::new(&source.cwd));
        let created = self
            .create_starting(
                &source.provider,
                runs_in,
                map::fork_launch(&source),
                &params.config_options,
                create,
            )
            .await;
        let payload = match created {
            Ok(payload) => payload,
            Err(error) => {
                if error.downcast_ref::<Refused>().is_some() {
                    self.inner.lock().await.kept.release(&message_id);
                }
                return Err(upstream_failure(&error));
            }
        };
        let agent = payload
            .get("agent")
            .cloned()
            .and_then(|agent| serde_json::from_value::<AgentSnapshot>(agent).ok())
            .ok_or_else(|| RpcError::internal_error("agent_created carried no agent"))?;
        let session_id = agent.id.clone();
        let models = self.models(&agent).await;
        let config_options = map::config_options(&agent, &models);
        self.ensure_checkout(&agent.cwd).await;
        let mut out = Vec::new();
        let mut inner = self.inner.lock().await;
        Self::upsert(&mut inner, agent, &mut out);
        self.send(out);
        drop(inner);
        let available_commands = self.listed_commands(&session_id).await;
        encoded(
            &uniji_protocol::session::forked(session_id, ForkHistory::Context)
                .config_options(config_options)
                .available_commands(available_commands),
        )
    }

    /// Paseo's chat history up to `boundary`, as the attachment it answers with.
    async fn fork_context(&self, agent_id: &str, boundary: Value) -> Result<Value, RpcError> {
        let mut fields = json!({ "agentId": agent_id });
        if let (Some(fields), Value::Object(boundary)) = (fields.as_object_mut(), boundary) {
            fields.extend(boundary);
        }
        let payload = self
            .upstream
            .request("agent.fork_context.request", fields)
            .await
            .map_err(|error| upstream_failure(&error))?;
        payload
            .get("attachment")
            .filter(|attachment| attachment.is_object())
            .cloned()
            .ok_or_else(|| RpcError::agent_failed("Paseo returned no history to fork", None))
    }

    pub(crate) async fn respond_permission(&self, params: RespondPermissionRequest) -> Reply {
        let option_id = params.selected_option()?;
        let id = &params.permission_id;
        let sent = loop {
            let begun =
                Self::begin_permission_or_wait(&mut *self.inner.lock().await, id, &option_id)?;
            match begun {
                PermissionBegun::Sent(sent) => break sent,
                PermissionBegun::InFlight(in_flight) => self.wait_behind(in_flight).await,
            }
        };
        let unconfirmed = format!("the answer to permission {id} went unconfirmed");
        if let Err(error) = self.send_answer(&sent) {
            self.give_up_on(&sent.request_id, sent.attempt).await;
            return Err(RpcError::unreachable(format!("{unconfirmed}: {error:#}")));
        }
        match tokio::time::timeout(ANSWER_TIMEOUT, sent.confirmed).await {
            Ok(Ok(PermissionSettled::Accepted)) => {
                self.published().await;
                Ok(json!({}))
            }
            Ok(Ok(PermissionSettled::AnsweredElsewhere)) => {
                let inner = self.inner.lock().await;
                Err(RpcError::unknown_permission(id, inner.outcomes.of(id)))
            }
            Ok(Ok(PermissionSettled::Refused(reason))) => Err(RpcError::agent_failed(
                format!("Paseo refused the answer to permission {id}: {reason}"),
                Some(&reason),
            )),
            Ok(Err(_)) => Err(RpcError::unanswered(unconfirmed)),
            Err(_) => {
                self.give_up_on(&sent.request_id, sent.attempt).await;
                Err(RpcError::unanswered(unconfirmed))
            }
        }
    }

    fn send_answer<S>(&self, sent: &SentAnswer<S>) -> Result<()> {
        self.upstream.send(&Request::new(
            "agent_permission_response",
            json!({
                "agentId": sent.agent_id,
                "requestId": sent.request_id,
                "response": sent.response,
            }),
        ))
    }

    /// Whatever settled under the lock was sent under it too.
    async fn published(&self) {
        drop(self.inner.lock().await);
    }

    async fn give_up_on(&self, request_id: &str, attempt: Attempt) {
        Self::abandon_answer(&mut *self.inner.lock().await, request_id, attempt);
    }

    /// Bounded, since the client that sent the answer in flight may be gone and nobody else
    /// gives up on it.
    async fn wait_behind(&self, mut in_flight: InFlight) {
        if tokio::time::timeout(ANSWER_TIMEOUT, in_flight.refused.changed())
            .await
            .is_err()
        {
            self.give_up_on(&in_flight.request_id, in_flight.attempt)
                .await;
        }
    }

    pub(crate) async fn respond_elicitation(&self, params: RespondElicitationRequest) -> Reply {
        let id = &params.elicitation_id;
        let sent = loop {
            let begun = Self::begin_or_wait(&mut *self.inner.lock().await, &params)?;
            match begun {
                Begun::Sent(sent) => break sent,
                Begun::InFlight(in_flight) => self.wait_behind(in_flight).await,
            }
        };
        let unconfirmed = |reason: String| {
            RpcError::unanswered(format!(
                "the answer to elicitation {id} went unconfirmed: {reason}"
            ))
        };
        let (settled, still_in_flight) = match self.send_answer(&sent) {
            Err(error) => {
                let message = format!("the answer to elicitation {id} was not sent: {error:#}");
                (Err(RpcError::unreachable(message)), true)
            }
            Ok(()) => match tokio::time::timeout(ANSWER_TIMEOUT, sent.confirmed).await {
                Ok(Ok(settled)) => (
                    settled.map_err(|reason| {
                        RpcError::answer_refused(
                            format!("Paseo refused the answer to elicitation {id}: {reason}"),
                            Some(&reason),
                        )
                    }),
                    false,
                ),
                Ok(Err(_)) => (
                    Err(unconfirmed("the answer was dropped".to_string())),
                    false,
                ),
                Err(_) => (
                    Err(unconfirmed("Paseo did not confirm the answer".to_string())),
                    true,
                ),
            },
        };
        match settled {
            Ok(()) => {
                self.published().await;
                encoded(&RespondElicitationResponse {})
            }
            Err(failed) => {
                if still_in_flight {
                    self.give_up_on(&sent.request_id, sent.attempt).await;
                }
                Err(failed)
            }
        }
    }

    pub(crate) async fn set_config_option(&self, params: SetSessionConfigOptionRequest) -> Reply {
        let agent = self.known(&params.session_id.0).await?;
        let (kind, mut fields) = map::config_request(&params.config_id.0, &params.value);
        fields["agentId"] = Value::from(agent.id.clone());
        self.upstream
            .request(kind, fields)
            .await
            .map_err(|error| refused_or_unavailable(&error))?;
        let config_options = self.refreshed_config(agent).await;
        encoded(&SetSessionConfigOptionResponse::new(config_options))
    }

    /// Paseo loads an unloaded agent to answer a listing, and `session/open`
    /// must not start an adapter, so a `closed` agent keeps its last list.
    async fn commands_for_open(&self, id: &str) -> Vec<v2::AvailableCommand> {
        let kept = {
            let inner = self.inner.lock().await;
            let loaded = inner.agent(id).is_some_and(|a| a.status != "closed");
            (!loaded).then(|| {
                inner
                    .sessions
                    .get(id)
                    .map(|session| session.commands.1.clone())
                    .unwrap_or_default()
            })
        };
        match kept {
            Some(kept) => kept,
            None => self.listed_commands(id).await,
        }
    }

    /// Listings can finish out of order, so a ticket taken before asking lets
    /// a stale one yield to the newer list already kept.
    async fn listed_commands(&self, id: &str) -> Vec<v2::AvailableCommand> {
        let ticket = {
            let mut inner = self.inner.lock().await;
            inner.command_tickets += 1;
            inner.command_tickets
        };
        let commands = map::available_commands(&self.upstream.list_commands(id).await);
        let mut inner = self.inner.lock().await;
        let Inner {
            sessions,
            command_record,
            ..
        } = &mut *inner;
        let Some(session) = sessions.get_mut(id) else {
            return commands;
        };
        let Some(agent) = &session.agent else {
            return commands;
        };
        let (newest, kept) = &session.commands;
        if *newest > ticket {
            return kept.clone();
        }
        command_record.record(&agent.provider, Some(Path::new(&agent.cwd)), &commands);
        if *kept != commands && session.transcript().is_some() {
            self.send(vec![(
                Event::SessionCommandsChanged(SessionCommandsChangedNotification {
                    session_id: id.to_string(),
                    update: v2::AvailableCommandsUpdate::new(commands.clone()),
                }),
                None,
            )]);
        }
        session.commands = (ticket, commands.clone());
        commands
    }

    fn relist_where_turns_ended(self: &Arc<Self>, out: &[Emitted]) {
        for (event, _) in out {
            if let Some(ended) = event.turn_end() {
                tokio::spawn(Arc::clone(self).relist_commands(ended.session_id.clone()));
            }
        }
    }

    /// Paseo pushes no command change, so the translator re-lists on turn end.
    async fn relist_commands(self: Arc<Self>, id: String) {
        self.listed_commands(&id).await;
    }

    async fn refreshed_config(&self, agent: AgentSnapshot) -> Vec<SessionConfigOption> {
        let refreshed = self
            .upstream
            .request("fetch_agent_request", json!({ "agentId": agent.id }))
            .await
            .ok()
            .and_then(|payload| payload.get("agent").cloned())
            .and_then(|agent| serde_json::from_value::<AgentSnapshot>(agent).ok())
            .unwrap_or(agent);
        let models = self.models(&refreshed).await;
        map::config_options(&refreshed, &models)
    }
}

/// The turn the prompt `message_id` names opens.
fn prompt_turn(entries: &[TranscriptEntry], message_id: &str) -> Option<TurnIndex> {
    entries
        .iter()
        .find(|entry| {
            entry
                .body
                .prompt_message_id()
                .is_some_and(|id| id.to_string() == message_id)
        })
        .map(|entry| entry.turn)
}

pub(crate) fn innermost<'a>(roots: &'a [PathBuf], path: &Path) -> Option<&'a Path> {
    roots
        .iter()
        .filter(|root| path.starts_with(root))
        .max_by_key(|root| root.components().count())
        .map(PathBuf::as_path)
}

/// Paseo's refusals of a directory, and of a path whose target leaves the `cwd` it was read in.
/// `packages/server/src/server/file-explorer/service.ts`
const NOT_A_FILE: &str = "Requested path is not a file";
const OUTSIDE_WORKSPACE: &str = "Access outside of workspace is not allowed";

/// [`Hub::read_refused`] for a read confined to a project, where a target outside it is absent.
fn scoped_read_refused(uri: &str, limit: u64, reads: &str, error: &anyhow::Error) -> RpcError {
    let outside = error
        .downcast_ref::<Refused>()
        .is_some_and(|refused| refused.message == OUTSIDE_WORKSPACE);
    if outside {
        return RpcError::resource_not_found(uri);
    }
    Hub::read_refused(uri, limit, reads, error)
}

fn refused_too_large(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<Refused>()
        .is_some_and(|refused| refused.message == upstream::TOO_LARGE)
}

/// Paseo refuses a file over its `maxBytes` unread, so such a file's name is all there is to type
/// it by: one that names no media type may be text.
fn may_be_served(path: &Path) -> bool {
    let named = upload::mime_for(path);
    named == "application/octet-stream" || sniff::is_served_by_path(named)
}

async fn canonical_within_any(roots: &[PathBuf], path: &Path) -> Option<PathBuf> {
    let canonical = tokio::fs::canonicalize(path).await.ok()?;
    for root in roots {
        if let Ok(root) = tokio::fs::canonicalize(root).await
            && canonical.starts_with(&root)
        {
            return Some(canonical);
        }
    }
    None
}

/// Opening a FIFO or a device blocks, so only a regular file is opened.
async fn is_regular(path: &Path) -> bool {
    tokio::fs::metadata(path)
        .await
        .is_ok_and(|metadata| metadata.is_file())
}

async fn read_regular(path: &Path, limit: u64) -> Option<Vec<u8>> {
    use tokio::io::AsyncReadExt;
    if !is_regular(path).await {
        return None;
    }
    let mut bytes = Vec::new();
    tokio::fs::File::open(path)
        .await
        .ok()?
        .take(limit)
        .read_to_end(&mut bytes)
        .await
        .ok()?;
    Some(bytes)
}

use uniji_server::check_cwd as absolute;
use uniji_server::time::now_ms as now;

#[derive(Clone, Copy)]
enum Ending<'a> {
    Resolved(&'a Value),
    Withdrawn { snapshot_at: u64 },
}

fn selected_action(resolution: &Value) -> Option<&str> {
    resolution
        .get("selectedActionId")
        .or_else(|| resolution.get("behavior"))
        .and_then(Value::as_str)
}

fn permission_outcome(resolution: &Value) -> v2::RequestPermissionOutcome {
    selected_action(resolution).map_or(
        v2::RequestPermissionOutcome::Cancelled(v2::CancelledPermissionOutcome::new()),
        |option| v2::RequestPermissionOutcome::Selected(v2::SelectedPermissionOutcome::new(option)),
    )
}

/// An accepted answer's content is what the person typed, which stays out of the log.
fn action_name(action: &ElicitationAction) -> &'static str {
    match action {
        ElicitationAction::Accept(_) => "accept",
        ElicitationAction::Decline => "decline",
        ElicitationAction::Cancel => "cancel",
        _ => "other",
    }
}

fn session_cwd(agent: &AgentSnapshot) -> Option<PathBuf> {
    (!agent.cwd.is_empty()).then(|| PathBuf::from(&agent.cwd))
}

#[cfg(test)]
mod deletion_tests;

#[cfg(test)]
mod tests;

#[cfg(test)]
mod file_link_tests;
