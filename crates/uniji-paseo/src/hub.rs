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
use uniji_protocol::entry::{
    ElicitationBody, EntryBody, TranscriptEntry, TranscriptReplacedNotification, TurnIndex,
};
use uniji_protocol::envelope::{NoDefault, TooLarge, TooLargeOf};
use uniji_protocol::envelope::{RpcError, error_code};
use uniji_protocol::event::Event;
use uniji_protocol::file::UploadFileRequest;
use uniji_protocol::file::{FetchFileRequest, PreviewSize};
use uniji_protocol::file_link::set_blob_links;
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
    SessionUsage, SessionUsageChangedNotification, SetSessionTitleRequest,
};
use uniji_protocol::session_options::{
    InitialSessionConfigOption, SessionConfigChangedNotification, SessionConfigOption,
    SessionOptionsMeta, SessionOptionsRequest, SessionOptionsResponse,
    SetSessionConfigOptionRequest, SetSessionConfigOptionResponse,
};
use uniji_server::asks::Resolutions;
use uniji_server::backend::{Numbered, Withdraw};
use uniji_server::file_links::{self, Found, sniff};
use uniji_server::hand_over::HandOvers;
use uniji_server::question_id;
use uniji_server::questions::Pending;
use uniji_server::sender;
use uniji_server::serve::EVENT_BACKLOG;
use uniji_server::snapshot::SnapshotHold;
use uniji_server::submissions::Submissions;
use uniji_server::upload;

use uniji_protocol::account::AccountListResponse;

use crate::accounts;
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
    StreamEvent, SubagentDescriptor, SubagentStatus, SubagentUpdate, TimelinePage,
    UsageReportEntry,
};
use uniji_server::accounts::Accounts;
use uniji_server::command_record::CommandRecord;

pub(crate) type Broadcast = broadcast::Sender<Emitted>;

/// why: `headline` walks back past turn ends and finished plans, so the last
/// row alone can have nothing to say.
const HEADLINE_TAIL: u64 = 20;

#[derive(Default)]
struct Inner {
    agents: HashMap<String, AgentSnapshot>,
    /// When a message Paseo accepted was sent, until a turn end folds or a
    /// newer snapshot reads idle: the snapshot's status can lag the reply.
    turns_sent: HashMap<String, u64>,
    summaries: HashMap<String, SessionInfo>,
    configs: HashMap<String, Vec<SessionConfigOption>>,
    /// Each session's last list, with the ticket of the listing that read it.
    commands: HashMap<String, (u64, Vec<v2::AvailableCommand>)>,
    /// What `session/options` lists, by provider and directory.
    command_record: CommandRecord,
    command_tickets: u64,
    transcripts: HashMap<String, Transcript>,
    /// A dropped fold's last `seq`, which its rebuild numbers above.
    dropped_seqs: HashMap<String, Seq>,
    buffered: HashMap<String, Vec<AgentStream>>,
    /// Sessions whose history fetch in flight predates a replacement.
    stale_seeds: HashSet<String>,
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
    headlines: HashMap<String, Headline>,
    usages: HashMap<String, SessionUsage>,
    /// Paseo's `uploaded_file` for each `uniji://upload/<id>`, the images people
    /// sent inline, which Paseo keeps nowhere, and each prompt's echo.
    kept: Kept,
    accounts: Accounts,
    /// Each session's account id, once an `agentId`-scoped read named one.
    session_accounts: HashMap<String, String>,
    /// When each unresolved session's account was last asked for.
    account_asked: HashMap<String, Instant>,
    /// By `cwd`, once asked for; `None` when Paseo could not answer.
    checkouts: HashMap<String, Option<CheckoutStatus>>,
    /// The last hub's readings, standing in for a `cwd` this one has not read.
    recalled_checkouts: HashMap<String, CheckoutStatus>,
    /// By agent, why Paseo kept the worktree handed back when it was archived.
    handbacks_kept: HashMap<String, String>,
    recall: Arc<Recall>,
    /// By parent agent, then sub-agent id; kept for an agent not yet listed,
    /// until the start-up seed drops what the listing never named.
    subagents: HashMap<String, HashMap<String, SubagentStatus>>,
    /// While a re-read's pages are in flight, every agent a push wrote, whose
    /// state is then newer than the pages'.
    reread_touched: Option<HashSet<String>>,
    fork: Option<ForkCapability>,
}

/// An unopened session's headline, read off a tail of Paseo's timeline.
/// Both instants are the agent's `updatedAt`, in milliseconds.
#[derive(Default)]
struct Headline {
    requested: u64,
    as_of: u64,
    phrase: Option<String>,
    fetching: bool,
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

fn value<T: serde::Serialize>(result: &T) -> Reply {
    serde_json::to_value(result).map_err(|error| RpcError::internal_error(error.to_string()))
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
        let headlines = recalled
            .headlines
            .into_iter()
            .map(|(id, (as_of, phrase))| {
                let headline = Headline {
                    requested: as_of,
                    as_of,
                    phrase,
                    fetching: false,
                };
                (id, headline)
            })
            .collect();
        let host = host.learned_through(&upstream).await;
        let (events, _) = broadcast::channel(EVENT_BACKLOG);
        let (numbered, _) = broadcast::channel(EVENT_BACKLOG);
        let (sizing, unsized_media) = mpsc::unbounded_channel();
        let fork = map::fork_capability(info.features);
        let hub = Arc::new_cyclic(|me| Self {
            me: me.clone(),
            upstream,
            person_titles: uniji_server::title::PersonTitles::default(),
            inner: Mutex::new(Inner {
                command_record: kept.dir().map_or_else(CommandRecord::default, |dir| {
                    CommandRecord::open(dir.join("commands.json"))
                }),
                kept,
                headlines,
                recalled_checkouts: recalled.checkouts,
                recall,
                fork,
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
        self.inner.lock().await.reread_touched = Some(HashSet::new());
        let read = self.read_agent_pages().await;
        self.inner.lock().await.reread_touched = None;
        let listed = match read {
            Ok((due, unresolved)) => {
                self.follow_listing(due, unresolved).await;
                Ok(())
            }
            Err(error) => Err(format!("reading Paseo's agents: {error:#}")),
        };
        self.listed.send_replace(Some(listed.clone()));
        listed
    }

    async fn read_agent_pages(&self) -> Result<(Vec<(String, u64)>, Vec<(String, String)>)> {
        let mut due = Vec::new();
        let mut unresolved = Vec::new();
        let mut pager = Pager::default();
        let mut cursor = None;
        loop {
            let (entries, more, next) = self.fetch_agents_page(cursor.as_deref(), true).await?;
            let mut out = Vec::new();
            let mut inner = self.inner.lock().await;
            for agent in snapshots(entries) {
                if inner
                    .reread_touched
                    .as_ref()
                    .is_some_and(|touched| touched.contains(&agent.id))
                {
                    continue;
                }
                let id = agent.id.clone();
                if agent.archived_at.is_none()
                    && let Some(as_of) = Self::due_headline(&mut inner, &agent)
                {
                    due.push((id.clone(), as_of));
                }
                unresolved.extend(self.account_due(&mut inner, &agent));
                Self::upsert(&mut inner, agent, &mut out);
                tracing::debug!(agent = %id, "agent listed");
            }
            self.send(out);
            drop(inner);
            cursor = pager.follow(more, next);
            if cursor.is_none() {
                return Ok((due, unresolved));
            }
        }
    }

    async fn follow_listing(
        self: &Arc<Self>,
        due: Vec<(String, u64)>,
        unresolved: Vec<(String, String)>,
    ) {
        self.seed_subagents().await;
        let reading = Arc::clone(self);
        tokio::spawn(async move { reading.read_listed_checkouts().await });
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
                .agents
                .values()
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
                .agents
                .values()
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

    async fn fetch_every_agent(&self, subscribe: bool) -> Result<Vec<Value>> {
        let mut entries = Vec::new();
        let mut pager = Pager::default();
        let mut cursor: Option<String> = None;
        loop {
            let (page, more, next) = self.fetch_agents_page(cursor.as_deref(), subscribe).await?;
            entries.extend(page);
            cursor = pager.follow(more, next);
            if cursor.is_none() {
                // A re-read drops every agent its pages omit, so a cut-short one must fail.
                anyhow::ensure!(!pager.cut_short, "Paseo's agent pages ended early");
                return Ok(entries);
            }
        }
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
                    .transcripts
                    .get(&stream.agent_id)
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
        self.info.features.usage_sources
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
        let orphaned: Vec<String> = inner
            .session_accounts
            .iter()
            .filter(|(_, account)| removed.contains(*account))
            .map(|(session, _)| session.clone())
            .collect();
        for session in orphaned {
            inner.session_accounts.remove(&session);
            if let Some(mut summary) = inner.summaries.get(&session).cloned() {
                summary.uniji.account = None;
                Self::publish(inner, summary, out);
            }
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
        let settled = !self.advertises_accounts()
            || agent.archived_at.is_some()
            || inner.session_accounts.contains_key(&agent.id)
            || inner
                .account_asked
                .get(&agent.id)
                .is_some_and(|asked| asked.elapsed() < ACCOUNTS_REFRESH);
        if settled {
            return None;
        }
        inner.account_asked.insert(agent.id.clone(), Instant::now());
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
            && inner.agents.contains_key(&agent_id)
        {
            inner.account_asked.remove(&agent_id);
            inner
                .session_accounts
                .insert(agent_id.clone(), account.clone());
            if let Some(mut summary) = inner.summaries.get(&agent_id).cloned() {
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
            .agents
            .values()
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
            .agents
            .values()
            .filter(|agent| agent.cwd == cwd)
            .cloned()
            .collect();
        for agent in &agents {
            Self::refresh_row(inner, agent, out);
        }
    }

    fn summary_of(
        inner: &Inner,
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
            Self::headline_of(inner, &agent.id),
            inner.usages.get(&agent.id).cloned(),
            config,
        );
        summary.uniji.account = inner.session_accounts.get(&agent.id).cloned();
        if summary.uniji.last_error.is_none() && map::status(agent).has_turn() {
            // Paseo clears it as a turn starts
            summary.uniji.last_error = inner
                .summaries
                .get(&agent.id)
                .and_then(|held| held.uniji.last_error.clone());
        }
        if agent.archived_at.is_some()
            && let Some(reason) = inner.handbacks_kept.get(&agent.id)
            && let Some(checkout) = summary.uniji.checkout.as_deref_mut()
        {
            checkout.kept = Some(reason.clone());
        }
        summary.uniji.background = Self::background(inner, &agent.id);
        summary.uniji.capabilities.fork.clone_from(&inner.fork);
        summary
    }

    fn background(inner: &Inner, id: &str) -> Option<u32> {
        let running = inner
            .subagents
            .get(id)?
            .values()
            .filter(|status| **status == SubagentStatus::Running)
            .count();
        u32::try_from(running).ok().filter(|count| *count > 0)
    }

    fn subagents_changed(inner: &mut Inner, update: SubagentUpdate, out: &mut Vec<Emitted>) {
        let parent = match update {
            SubagentUpdate::Upsert { subagent } => {
                inner
                    .subagents
                    .entry(subagent.parent_agent_id.clone())
                    .or_default()
                    .insert(subagent.id, subagent.status);
                subagent.parent_agent_id
            }
            SubagentUpdate::Remove {
                parent_agent_id,
                subagent_id,
            } => {
                if let Some(subagents) = inner.subagents.get_mut(&parent_agent_id) {
                    subagents.remove(&subagent_id);
                }
                parent_agent_id
            }
            SubagentUpdate::Other => return,
        };
        if let Some(agent) = inner.agents.get(&parent).cloned() {
            Self::refresh_row(inner, &agent, out);
        }
    }

    /// Only once the first listing is in: before it, an unlisted parent may just be unread.
    fn forget_unlisted_subagents(inner: &mut Inner) {
        let Inner {
            agents, subagents, ..
        } = inner;
        subagents.retain(|parent, _| agents.contains_key(parent));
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
        if settled && inner.turns_sent.get(&id).is_some_and(|sent| taken >= *sent) {
            inner.turns_sent.remove(&id);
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
        if let Some(transcript) = inner.transcripts.get_mut(&id) {
            transcript.set_progress_updates(map::progress_updates(&agent));
        }
        inner.agents.insert(id, agent);
    }

    /// Recomputes what `agent` derives without re-reading its permissions, so a
    /// held snapshot cannot withdraw one that streamed in after it.
    fn refresh_row(inner: &mut Inner, agent: &AgentSnapshot, out: &mut Vec<Emitted>) {
        let id = agent.id.clone();
        let models = inner
            .models
            .get(&agent.provider)
            .cloned()
            .unwrap_or_default();
        let config = map::config_options(agent, &models);
        let summary = Self::summary_of(inner, agent, &config);
        Self::publish(inner, summary, out);
        if inner.transcripts.contains_key(&id) && inner.configs.get(&id) != Some(&config) {
            out.push((
                Event::SessionConfigChanged(SessionConfigChangedNotification {
                    session_id: id.clone(),
                    config_options: config.clone(),
                }),
                None,
            ));
        }
        inner.configs.insert(id, config);
    }

    /// A snapshot with no reading keeps the last one: Paseo clears `lastUsage`
    /// on reload.
    fn read_usage(inner: &mut Inner, agent: &AgentSnapshot, out: &mut Vec<Emitted>) {
        let Some((context_used, context_size)) = map::context_reading(agent) else {
            return;
        };
        let Some(usage) = uniji_server::usage::changed(
            inner.usages.get(&agent.id),
            context_used,
            context_size,
            None,
            millis(&agent.updated_at),
        ) else {
            return;
        };
        inner.usages.insert(agent.id.clone(), usage.clone());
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

    fn remove(inner: &mut Inner, id: &str, out: &mut Vec<Emitted>) {
        Self::touched_mid_reread(inner, id);
        inner.agents.remove(id);
        inner.turns_sent.remove(id);
        inner.commands.remove(id);
        inner.headlines.remove(id);
        inner.recall.forget(id);
        inner.usages.remove(id);
        inner.session_accounts.remove(id);
        inner.account_asked.remove(id);
        inner.subagents.remove(id);
        inner
            .withdrawn
            .retain(|_, withdrawal| withdrawal.agent_id != id);
        if inner.summaries.remove(id).is_some() {
            inner.sessions_seq += 1;
            out.push((
                Event::SessionDeleted(SessionDeletedNotification {
                    session_id: id.to_string(),
                }),
                Some(inner.sessions_seq),
            ));
        }
    }

    fn publish(inner: &mut Inner, summary: SessionInfo, out: &mut Vec<Emitted>) {
        if inner.summaries.get(&summary.id) == Some(&summary) {
            return;
        }
        inner.sessions_seq += 1;
        let seq = inner.sessions_seq;
        inner.summaries.insert(summary.id.clone(), summary.clone());
        out.push((
            Event::SessionChanged(SessionChangedNotification { session: summary }),
            Some(seq),
        ));
    }

    fn headline_of(inner: &Inner, id: &str) -> Option<String> {
        match inner.transcripts.get(id) {
            Some(transcript) => uniji_server::headline::headline(transcript.entries()),
            None => inner
                .headlines
                .get(id)
                .and_then(|headline| headline.phrase.clone()),
        }
    }

    fn cwd_of(inner: &Inner, id: &str) -> Option<PathBuf> {
        inner.agents.get(id).and_then(session_cwd)
    }

    fn due_headline(inner: &mut Inner, agent: &AgentSnapshot) -> Option<u64> {
        if inner.transcripts.contains_key(&agent.id) {
            return None;
        }
        let updated = millis(&agent.updated_at);
        let headline = inner.headlines.entry(agent.id.clone()).or_default();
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
        let opened = inner.transcripts.contains_key(id);
        let headline = inner.headlines.get_mut(id)?;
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
        let floor = inner.dropped_seqs.remove(&id).unwrap_or(0);
        Transcript::new(id, cwd)
            .with_home(host.home.as_deref().map(PathBuf::from))
            .with_echoes(inner.kept.echoes())
            .with_provider(&agent.provider)
            .with_progress_updates(map::progress_updates(agent))
            .numbered_after(floor)
    }

    fn drop_fold(inner: &mut Inner, id: &str) {
        if let Some(transcript) = inner.transcripts.remove(id) {
            inner.dropped_seqs.insert(id.to_string(), transcript.seq());
            inner.headlines.entry(id.to_string()).or_default().phrase =
                uniji_server::headline::headline(transcript.entries());
        }
    }

    fn transcript_replaced(inner: &mut Inner, id: &str, out: &mut Vec<Emitted>) {
        Self::drop_fold(inner, id);
        if inner.buffered.contains_key(id) {
            inner.stale_seeds.insert(id.to_string());
        }
        out.push((
            Event::TranscriptReplaced(TranscriptReplacedNotification {
                session_id: id.to_string(),
            }),
            None,
        ));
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
        self.sent
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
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
        if !inner.agents.contains_key(id) {
            return;
        }
        let headline = inner.headlines.entry(id.to_string()).or_default();
        if headline.as_of > as_of {
            return;
        }
        headline.as_of = as_of;
        headline.phrase.clone_from(&phrase);
        inner.recall.headline(id, as_of, phrase);
        let summary = Self::summary_of(
            inner,
            &inner.agents[id],
            inner.configs.get(id).map_or(&[], Vec::as_slice),
        );
        Self::publish(inner, summary, out);
    }

    fn stream_pushed(&self, inner: &mut Inner, stream: AgentStream, out: &mut Vec<Emitted>) {
        let agent_id = stream.agent_id.clone();
        Self::stream(inner, stream, out);
        if let Some(transcript) = inner.transcripts.get_mut(&agent_id) {
            self.queue_sizing(transcript);
        }
        for (event, _) in out.iter() {
            if let Some(ended) = event.turn_end() {
                inner.turns_sent.remove(&ended.session_id);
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
        if let Some(buffer) = inner.buffered.get_mut(&agent_id) {
            buffer.push(stream);
            return;
        }
        let Some(transcript) = inner.transcripts.get_mut(&agent_id) else {
            return;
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
        if let Some(transcript) = inner.transcripts.get_mut(agent_id) {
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
        if let Some(transcript) = inner.transcripts.get_mut(agent_id) {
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
        let Some(transcript) = inner.transcripts.get_mut(&withdrawal.agent_id) else {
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
        if let Some(transcript) = inner.transcripts.get_mut(agent_id) {
            out.push(transcript.record_elicitation(elicitation_body(&asked), asked.requested_at));
        }
        out.push((Event::ElicitationRequested(asked.params.clone()), None));
        inner.elicitations.insert(key, asked);
    }

    fn record_pending_permissions(inner: &mut Inner, agent_id: &str) {
        let cwd = Self::cwd_of(inner, agent_id);
        let Some(transcript) = inner.transcripts.get_mut(agent_id) else {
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
        let Inner {
            elicitations,
            transcripts,
            ..
        } = inner;
        let Some(transcript) = transcripts.get_mut(agent_id) else {
            return;
        };
        let mut asked: Vec<&PendingElicitation> = elicitations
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
        if let Some(transcript) = inner.transcripts.get_mut(&asked.agent_id)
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
        // Read before the rows: `listed` is set only after the last page is upserted.
        let listed = self.listed.borrow().is_some();
        let whole = if !params.uniji().rereads() {
            listed
        } else if !listed {
            // The read in flight began at open, so it is already a whole one.
            let mut listing = self.listed.subscribe();
            matches!(
                listing.wait_for(Option::is_some).await.as_deref(),
                Ok(Some(Ok(())))
            )
        } else {
            if let Err(error) = self.reread_agents().await {
                tracing::warn!("re-reading Paseo's agent list: {error:#}");
            }
            true
        };
        let result = Self::list_of(&*self.inner.lock().await, &params).with_partial(!whole);
        value(&result)
    }

    async fn reread_agents(&self) -> Result<()> {
        let _rereading = self.rereading.lock().await;
        self.inner.lock().await.reread_touched = Some(HashSet::new());
        let entries = self.fetch_every_agent(false).await;
        let mut inner = self.inner.lock().await;
        let touched = inner.reread_touched.take().unwrap_or_default();
        let mut out = Vec::new();
        Self::reread(&mut inner, entries?, &touched, &mut out)?;
        self.send(out);
        Ok(())
    }

    fn reread(
        inner: &mut Inner,
        entries: Vec<Value>,
        touched: &HashSet<String>,
        out: &mut Vec<Emitted>,
    ) -> Result<()> {
        let listed = entries
            .iter()
            .map(|entry| {
                entry
                    .pointer("/agent/id")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                    .context("an agent entry with no id")
            })
            .collect::<Result<HashSet<String>>>()?;
        for agent in snapshots(entries) {
            if !touched.contains(&agent.id) {
                Self::upsert(inner, agent, out);
            }
        }
        let dropped: Vec<String> = inner
            .agents
            .keys()
            .filter(|id| !listed.contains(*id) && !touched.contains(*id))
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
            .summaries
            .values()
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
        value(&ArchiveSessionResponse::new())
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
            let shared = inner.agents.values().any(|other| {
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
            match kept {
                Some(reason) => inner.handbacks_kept.insert(agent.id.clone(), reason),
                None => inner.handbacks_kept.remove(&agent.id),
            };
            if let Some(current) = inner.agents.get(&agent.id).cloned() {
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
        value(&MarkReadResponse::default())
    }

    pub(crate) async fn resume(&self, params: ResumeSessionRequest) -> Reply {
        let agent = self.known(&params.session_id).await?;
        self.ensure_checkout(&agent.cwd).await;
        if agent.archived_at.is_none() {
            self.take_starting_values(&params.session_id, &params.config_options)
                .await;
            let (available_commands, config_options) = tokio::join!(
                self.listed_commands(&agent.id),
                self.refreshed_config(agent.clone())
            );
            return value(
                &ResumeSessionResponse::new()
                    .config_options(config_options)
                    .available_commands(available_commands),
            );
        }
        let refreshed = self
            .upstream
            .request("refresh_agent_request", json!({ "agentId": agent.id }))
            .await;
        // Paseo unarchives before a refresh can fail, and announces neither.
        self.adopt(&agent.id).await;
        refreshed.map_err(|error| upstream_failure(&error))?;
        self.take_starting_values(&params.session_id, &params.config_options)
            .await;
        let (available_commands, config_options) = tokio::join!(
            self.listed_commands(&agent.id),
            self.refreshed_config(agent.clone())
        );
        value(
            &ResumeSessionResponse::new()
                .config_options(config_options)
                .available_commands(available_commands),
        )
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
        Self::upsert(&mut *self.inner.lock().await, agent, &mut out);
        self.send(out);
    }

    pub(crate) async fn delete(&self, params: DeleteSessionRequest) -> Reply {
        if self.known(&params.session_id.0).await.is_ok() {
            self.upstream
                .request(
                    "delete_agent_request",
                    json!({ "agentId": params.session_id }),
                )
                .await
                .map_err(|error| upstream_failure(&error))?;
        }
        value(&DeleteSessionResponse::new())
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
                .transcripts
                .keys()
                .chain(inner.buffered.keys())
                .cloned()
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
        if let Some(transcript) = self.inner.lock().await.transcripts.get(&id) {
            self.release_held(transcript);
        }
        self.seed(&id, &agent).await?;
        drop(opening);
        let available_commands = self.commands_for_open(&id).await;
        let mut inner = self.inner.lock().await;
        hold.begin();
        let config = map::config_options(&agent, &models);
        inner.configs.insert(id.clone(), config.clone());
        let pending_permissions = Self::pending_permissions(&inner, &id);
        let status = inner
            .summaries
            .get(&id)
            .map_or_else(|| map::status(&agent), |summary| summary.status().clone());
        let transcript = inner
            .transcripts
            .get(&id)
            .ok_or_else(|| RpcError::unknown_session(&id))?;
        let page = uniji_server::page::newest(transcript.entries(), params.limit);
        value(&OpenSessionResponse {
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
            .transcripts
            .get(&id)
            .ok_or_else(|| RpcError::unknown_session(&id))?;
        let page = uniji_server::page::before(transcript.entries(), params.before, params.limit);
        value(&PageResponse {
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
        if self.inner.lock().await.transcripts.contains_key(id) {
            return Ok(());
        }
        let (mut inner, buffered, history) = loop {
            self.inner
                .lock()
                .await
                .buffered
                .insert(id.to_string(), Vec::new());
            let fetched = async {
                self.timeline_subscription().await?;
                self.history(id).await
            }
            .await;
            let mut inner = self.inner.lock().await;
            let buffered = inner.buffered.remove(id).unwrap_or_default();
            let history = fetched.map_err(|error| upstream_failure(&error))?;
            let renumbered = buffered
                .iter()
                .any(|stream| other_epoch(history.epoch.as_deref(), stream));
            if !inner.stale_seeds.remove(id) && !renumbered {
                break (inner, buffered, history);
            }
        };
        let running = inner
            .summaries
            .get(id)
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
        inner.transcripts.insert(id.to_string(), transcript);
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
            .transcripts
            .get(id)
            .ok_or_else(|| RpcError::unknown_session(id))?;
        let history = uniji_server::replay::history(
            &id.to_string(),
            transcript.entries(),
            Vec::new(),
            inner.summaries.get(id),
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
        value(
            &SessionOptionsResponse::new()
                .config_options(map::preview(&launch, &catalog))
                .available_commands(available_commands),
        )
    }

    /// `session/options` naming a session: its set as `session/open` reads it.
    pub(crate) async fn current_options(&self, id: &str) -> Reply {
        let agent = self.known(id).await?;
        let models = self.models(&agent).await;
        let available_commands = self.commands_for_open(id).await;
        value(
            &SessionOptionsResponse::new()
                .config_options(map::config_options(&agent, &models))
                .available_commands(available_commands),
        )
    }

    pub(crate) async fn new_session(&self, params: NewSessionRequest) -> Reply {
        let uniji = params.uniji();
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
        let models = self.models(&agent).await;
        let config_options = map::config_options(&agent, &models);
        let mut out = Vec::new();
        self.ensure_checkout(&agent.cwd).await;
        let mut inner = self.inner.lock().await;
        Self::upsert(&mut inner, agent, &mut out);
        self.send(out);
        drop(inner);
        let available_commands = self.listed_commands(&session_id).await;
        value(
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
        value(&listing)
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
            .summaries
            .get(id)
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
    async fn known(&self, id: &str) -> Result<AgentSnapshot, RpcError> {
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
        self.inner.lock().await.agents.get(id).cloned()
    }

    async fn turn_running(&self, id: &str) -> Result<(), RpcError> {
        let sent = self.inner.lock().await.turns_sent.contains_key(id);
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
        self.inner
            .lock()
            .await
            .turns_sent
            .insert(agent_id.to_string(), now);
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
        value(&uniji_protocol::prompt::PromptResponse::new(sent))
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
        serde_json::to_value(fetched).map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// A message's link to a host file resolves only in the session whose transcript holds it.
    fn linked_host_file(inner: &Inner, params: &FetchFileRequest) -> Option<(PathBuf, String)> {
        let transcript = inner.transcripts.get(params.session_id.as_deref()?)?;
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
        let (path, bytes, mime_type) = match self.host.files {
            HostFiles::OnThisDisk => {
                let path = canonical_within_any(&roots, path)
                    .await
                    .ok_or_else(not_found)?;
                let bytes = read_regular(&path, upload::MAX_UPLOAD + 1)
                    .await
                    .ok_or_else(not_found)?;
                let mime_type = sniff::media_type(&bytes, &path);
                if !sniff::is_text(&mime_type) {
                    return Err(not_found());
                }
                let size = match tokio::fs::metadata(&path).await {
                    Ok(metadata) => metadata.len(),
                    Err(_) => u64::try_from(bytes.len()).unwrap_or(u64::MAX),
                };
                uniji_server::fetch::within(uri, size, upload::MAX_UPLOAD)?;
                (path, bytes, mime_type)
            }
            HostFiles::ThroughPaseo => {
                let path = file_links::lexical(path).ok_or_else(not_found)?;
                let root = innermost(&roots, &path).ok_or_else(not_found)?;
                let bytes = match self.read_within(root, &path, upload::MAX_UPLOAD).await {
                    Ok(bytes) => bytes.to_vec(),
                    Err(error) if refused_too_large(&error) && !named_as_text(&path) => {
                        return Err(not_found());
                    }
                    Err(error) => {
                        return Err(scoped_read_refused(
                            uri,
                            upload::MAX_UPLOAD,
                            "a fetch returns",
                            &error,
                        ));
                    }
                };
                let mime_type = sniff::media_type(&bytes, &path);
                if !sniff::is_text(&mime_type) {
                    return Err(not_found());
                }
                (path, bytes, mime_type)
            }
        };
        let links = match (&params.preview, std::str::from_utf8(&bytes)) {
            (None, Ok(text)) if mime_type == "text/markdown" => {
                let mut lookup = crate::file_links::Lookup::new(
                    self,
                    path.parent().map(Path::to_path_buf),
                    roots.clone(),
                );
                file_links::markdown_file_links(text, &mut lookup, file_links::DEADLINE).await
            }
            _ => Vec::new(),
        };
        let (uri, preview) = (params.uri.clone(), params.preview);
        let mut blob = tokio::task::spawn_blocking(move || {
            uniji_server::fetch::blob(&uri, bytes, mime_type, preview)
        })
        .await
        .map_err(|error| RpcError::internal_error(error.to_string()))??;
        set_blob_links(&mut blob, &links);
        serde_json::to_value(blob).map_err(|error| RpcError::internal_error(error.to_string()))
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
                        Some(Found::at(&path, media::mime_for(&path)))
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
            if inner.buffered.contains_key(agent_id) {
                return;
            }
            let Some(transcript) = inner.transcripts.get(agent_id) else {
                return;
            };
            if !transcript.turn_is_open() || !file_links::turn_names_files(transcript.entries()) {
                return;
            }
            (
                transcript.entries().to_vec(),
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
            let Some(transcript) = inner.transcripts.get(agent_id) else {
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
                .filter(|turn| file_links::turn_names_files(turn))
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
        let until = tokio::time::Instant::now() + file_links::DEADLINE;
        let roots = match tokio::time::timeout_at(until, self.project_roots()).await {
            Ok(Ok(roots)) => roots,
            Ok(Err(error)) => {
                tracing::warn!(
                    agent = agent_id,
                    "no project list to link files under: {error:#}"
                );
                return;
            }
            Err(_) => {
                tracing::warn!(
                    agent = agent_id,
                    "no project list in time to link files under"
                );
                return;
            }
        };
        let mut lookup = crate::file_links::Lookup::new(self, cwd, roots);
        let linked = file_links::link_turn(entries, &mut lookup, until).await;
        if linked.is_empty() {
            return;
        }
        let mut inner = self.inner.lock().await;
        let Some(transcript) = inner.transcripts.get_mut(agent_id) else {
            return;
        };
        let out = transcript.link(&linked, now());
        inner.kept.keep_links(agent_id, &linked);
        self.send(out);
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
                .and_then(|session| inner.transcripts.get(session))
                .and_then(|transcript| transcript.linked(id))
                .ok_or_else(|| RpcError::resource_not_found(uri))?;
            return Ok(Source::File {
                path: path.to_path_buf(),
                mime_type: media::mime_for(path).to_string(),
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
                .transcripts
                .values_mut()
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
        self.held
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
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
            return Err(too_large(
                limit,
                reads,
                Some(size),
                format!("{uri} is {size} bytes, over the {limit} {reads}"),
            ));
        }
        std::fs::read(path).map_err(gone)
    }

    pub(crate) async fn upload(&self, params: UploadFileRequest) -> Reply {
        self.known(&params.session_id).await?;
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
        self.inner
            .lock()
            .await
            .kept
            .keep_upload(&params.session_id, id.clone(), file);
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
        value(&uniji_protocol::prompt::PromptResponse::new(sent))
    }

    /// Waits for the fold to record `sent`, where a client has the session open.
    async fn until_recorded(
        &self,
        events: &mut broadcast::Receiver<Emitted>,
        session_id: &str,
        sent: &str,
    ) {
        let folded = self.inner.lock().await.transcripts.contains_key(session_id);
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
                .transcripts
                .get(&params.session_id)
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
        Ok(self.inner.lock().await.fork.clone())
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
                    .transcripts
                    .get(&source.id)
                    .and_then(|transcript| transcript.prompt_ordinal(message_id));
                let history = self
                    .history(&source.id)
                    .await
                    .map_err(|error| upstream_failure(&error))?;
                map::fork_boundary(
                    &history.entries,
                    history.epoch.as_deref(),
                    &source.id,
                    message_id,
                    ordinal,
                    self.info.features.fork_context_cursor,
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
        value(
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

    pub(crate) async fn rename(&self, params: SetSessionTitleRequest) -> Reply {
        let title = uniji_server::title::checked(&params.title)?;
        self.known(&params.session_id.0).await?;
        let mut person_titles = self.person_titles.lock().await;
        if let Some(kept) = person_titles.kept(&params) {
            return kept;
        }
        self.upstream
            .request(
                "update_agent_request",
                json!({ "agentId": params.session_id, "name": title }),
            )
            .await
            .map_err(|error| upstream_failure(&error))?;
        person_titles.record(&params, title);
        uniji_server::title::persisted(title)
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
                value(&RespondElicitationResponse {})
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
        value(&SetSessionConfigOptionResponse::new(config_options))
    }

    /// Paseo loads an unloaded agent to answer a listing, and `session/open`
    /// must not start an adapter, so a `closed` agent keeps its last list.
    async fn commands_for_open(&self, id: &str) -> Vec<v2::AvailableCommand> {
        let kept = {
            let inner = self.inner.lock().await;
            let loaded = inner.agents.get(id).is_some_and(|a| a.status != "closed");
            (!loaded).then(|| {
                inner
                    .commands
                    .get(id)
                    .map(|(_, kept)| kept.clone())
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
        if !inner.agents.contains_key(id) {
            return commands;
        }
        let kept = inner.commands.get(id);
        if let Some((newer, kept)) = kept
            && *newer > ticket
        {
            return kept.clone();
        }
        let changed = kept.map_or(&[][..], |(_, kept)| kept.as_slice()) != commands.as_slice();
        if let Some(agent) = inner.agents.get(id) {
            let (provider, cwd) = (agent.provider.clone(), PathBuf::from(&agent.cwd));
            inner
                .command_record
                .record(&provider, Some(&cwd), &commands);
        }
        if changed && inner.transcripts.contains_key(id) {
            self.send(vec![(
                Event::SessionCommandsChanged(SessionCommandsChangedNotification {
                    session_id: id.to_string(),
                    update: v2::AvailableCommandsUpdate::new(commands.clone()),
                }),
                None,
            )]);
        }
        inner
            .commands
            .insert(id.to_string(), (ticket, commands.clone()));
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
fn named_as_text(path: &Path) -> bool {
    media::mime_for(path) == "application/octet-stream"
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
mod tests {
    use insta::assert_json_snapshot;
    use uniji_protocol::entry::EntryBody;
    use uniji_protocol::prompt::PromptRequestExt;
    use uniji_protocol::session::SessionArchiveFilter;

    use super::*;
    use crate::snapshot;

    #[tokio::test(start_paused = true)]
    async fn the_relays_own_reason_for_ending_is_the_pumps() {
        use tokio_tungstenite::tungstenite::{self, Message};

        let (paseo, stream) = futures::channel::mpsc::unbounded();
        let server_info = json!({"type": "session", "message": {"type": "status", "payload": {
            "status": "server_info",
        }}});
        paseo
            .unbounded_send(Ok(Message::text(server_info.to_string())))
            .expect("open");
        let hello = crate::upstream::Hello {
            client_id: "client-test".into(),
            client_type: "mobile",
            password: None,
        };
        let (upstream, pushes, info) =
            Upstream::connect_over(futures::sink::drain(), stream, &hello, None, None)
                .await
                .expect("connects");
        let hub = Hub::open_hosted(
            upstream,
            info,
            Host::default(),
            Kept::default(),
            Arc::default(),
        )
        .await;
        paseo
            .unbounded_send(Err(tungstenite::Error::Io(std::io::Error::other(
                crate::relay::LinkEnded("the relay stopped answering".into()),
            ))))
            .expect("open");

        let ended = tokio::time::timeout(Duration::from_secs(5), hub.pump(pushes))
            .await
            .expect("ended in time")
            .expect_err("ended with a reason");
        assert_eq!(ended.to_string(), "the relay stopped answering");
    }

    fn request() -> PermissionRequest {
        serde_json::from_value(json!({
            "id": "permission-1", "provider": "claude", "name": "Bash", "kind": "tool",
        }))
        .expect("request")
    }

    fn requested(out: &[Emitted]) -> usize {
        out.iter()
            .filter(|(event, _)| matches!(event, Event::PermissionRequested(_)))
            .count()
    }

    fn agent(id: &str, updated_at: &str) -> AgentSnapshot {
        serde_json::from_value(json!({
            "id": id, "provider": "claude", "cwd": "/w", "createdAt": "2026-09-28T14:00:00Z",
            "updatedAt": updated_at, "status": "idle",
        }))
        .expect("agent")
    }

    fn headlines(out: &[Emitted]) -> Vec<(Option<String>, Option<Seq>)> {
        out.iter()
            .filter_map(|(event, seq)| match event {
                Event::SessionChanged(changed) => {
                    Some((changed.session.uniji.headline.clone(), *seq))
                }
                _ => None,
            })
            .collect()
    }

    fn archived(id: &str) -> AgentSnapshot {
        AgentSnapshot {
            archived_at: Some("2026-09-28T15:00:00Z".to_string()),
            ..agent(id, "2026-09-28T14:01:00Z")
        }
    }

    fn changed_rows(out: &[Emitted]) -> Vec<SessionInfo> {
        out.iter()
            .filter_map(|(event, _)| match event {
                Event::SessionChanged(changed) => Some(changed.session.clone()),
                _ => None,
            })
            .collect()
    }

    fn listed_under(inner: &Inner, filter: SessionArchiveFilter) -> Vec<String> {
        Hub::list_of(inner, &ListSessionsRequest::default().archived(filter))
            .sessions
            .into_iter()
            .map(|session| session.id)
            .collect()
    }

    fn agent_with(id: &str, extra: Value) -> AgentSnapshot {
        let mut value = json!({
            "id": id, "provider": "claude", "cwd": "/w", "createdAt": "2026-09-28T14:00:00Z",
            "updatedAt": "2026-09-28T14:01:00Z", "status": "idle",
        });
        if let (Some(base), Value::Object(extra)) = (value.as_object_mut(), extra) {
            base.extend(extra);
        }
        serde_json::from_value(value).expect("agent")
    }

    fn model_reading(row: &SessionInfo) -> Option<uniji_protocol::session::SettingValue> {
        row.uniji
            .settings
            .as_ref()?
            .iter()
            .find(|reading| reading.name == "Model")
            .map(|reading| reading.value.clone())
    }

    fn opus_entries() -> Vec<ProviderEntry> {
        serde_json::from_value(json!([{
            "provider": "claude", "status": "ready",
            "models": [{"id": "claude-opus-5-5", "label": "Opus 5.5"}],
        }]))
        .expect("entries")
    }

    fn checkout_status(cwd: &str, branch: &str) -> CheckoutStatus {
        serde_json::from_value(json!({
            "cwd": cwd, "isGit": true, "isPaseoOwnedWorktree": false, "repoRoot": cwd,
            "mainRepoRoot": null, "currentBranch": branch, "isDirty": false,
        }))
        .expect("checkout status")
    }

    fn held_on(inner: &mut Inner, id: &str, cwd: &str) {
        inner
            .checkouts
            .entry(cwd.to_string())
            .or_insert_with(|| Some(checkout_status(cwd, "main")));
        Hub::upsert(inner, agent_with(id, json!({"cwd": cwd})), &mut Vec::new());
    }

    fn branch_of(row: &SessionInfo) -> Option<String> {
        row.uniji.checkout.as_ref()?.branch.clone()
    }

    #[test]
    fn a_checkout_push_updates_every_row_on_its_cwd() {
        let mut inner = Inner::default();
        held_on(&mut inner, "a1", "/w");
        held_on(&mut inner, "a2", "/w");
        held_on(&mut inner, "a3", "/v");
        let mut out = Vec::new();
        Hub::checkout_changed(&mut inner, checkout_status("/w", "feat/x"), &mut out);

        let mut rows: Vec<(String, Option<String>)> = changed_rows(&out)
            .iter()
            .map(|row| (row.id.clone(), branch_of(row)))
            .collect();
        rows.sort();
        assert_eq!(
            rows,
            [
                ("a1".to_string(), Some("feat/x".to_string())),
                ("a2".to_string(), Some("feat/x".to_string())),
            ]
        );
    }

    fn resolved(out: &[Emitted]) -> usize {
        out.iter()
            .filter(|(event, _)| matches!(event, Event::PermissionResolved(_)))
            .count()
    }

    #[test]
    fn a_checkout_push_leaves_a_streamed_permission_pending() {
        let mut inner = Inner::default();
        held_on(&mut inner, "a1", "/w");
        Hub::permission_requested(&mut inner, "a1", request(), &mut Vec::new());
        let mut out = Vec::new();
        Hub::checkout_changed(&mut inner, checkout_status("/w", "feat/x"), &mut out);

        assert_eq!(resolved(&out), 0);
        assert!(inner.permissions.contains_key("permission-1"));
    }

    #[test]
    fn a_catalog_leaves_a_streamed_permission_pending() {
        let mut inner = Inner::default();
        listed(&mut inner, "a1");
        Hub::permission_requested(&mut inner, "a1", request(), &mut Vec::new());
        let mut out = Vec::new();
        Hub::take_catalogs(&mut inner, &opus_entries(), &mut out);

        assert_eq!(resolved(&out), 0);
        assert!(inner.permissions.contains_key("permission-1"));
    }

    #[test]
    fn a_push_for_an_unheld_cwd_is_ignored() {
        let mut inner = Inner::default();
        held_on(&mut inner, "a1", "/w");
        let mut out = Vec::new();
        Hub::checkout_changed(&mut inner, checkout_status("/elsewhere", "x"), &mut out);
        assert_eq!(changed_rows(&out), []);
        assert!(!inner.checkouts.contains_key("/elsewhere"));
    }

    #[test]
    fn a_checkout_without_pushes_keeps_its_baseline() {
        let mut inner = Inner::default();
        held_on(&mut inner, "a1", "/w");
        Hub::upsert(
            &mut inner,
            agent_with("a1", json!({"cwd": "/w", "title": "renamed"})),
            &mut Vec::new(),
        );
        assert_eq!(branch_of(&inner.summaries["a1"]), Some("main".to_string()));
        assert_eq!(inner.summaries["a1"].repo(), Some("w"));
    }

    #[test]
    fn a_checkout_that_stops_being_git_clears_the_repo() {
        let mut inner = Inner::default();
        held_on(&mut inner, "a1", "/w");
        let gone: CheckoutStatus =
            serde_json::from_value(json!({"cwd": "/w", "isGit": false, "repoRoot": null}))
                .expect("checkout status");
        let mut out = Vec::new();
        Hub::checkout_changed(&mut inner, gone, &mut out);

        let rows = changed_rows(&out);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].repo(), None);
        assert_eq!(
            rows[0].uniji.checkout.as_ref().map(|c| c.is_git),
            Some(false)
        );
    }

    #[tokio::test]
    async fn a_refused_checkout_subscription_is_not_fatal() {
        let (upstream, requested) =
            crate::upstream::fake(
                |request| match request["type"].as_str().unwrap_or_default() {
                    "fetch_agents_request" => {
                        vec![json!({"type": "fetch_agents_response", "payload": {
                            "entries": [], "pageInfo": {"hasMore": false},
                        }})]
                    }
                    "session.events.set_subscription.request" => vec![json!({
                        "type": "rpc_error", "payload": {"error": "unknown request"},
                    })],
                    _ => vec![json!({"type": "reply", "payload": {"entries": []}})],
                },
            );
        Hub::start(upstream, ServerInfo::default())
            .await
            .expect("started");
        assert!(
            requested
                .lock()
                .expect("unpoisoned")
                .iter()
                .any(|kind| kind == "session.events.set_subscription.request")
        );
    }

    /// A Paseo whose agent pages answer `hasMore` with `next_cursor` on every
    /// page after the first, and the count of agent pages it was asked for.
    async fn paged_hub(next_cursor: Option<&'static str>) -> (Arc<Hub>, impl Fn() -> usize) {
        let (upstream, requested) = crate::upstream::fake(move |request| {
            match request["type"].as_str().unwrap_or_default() {
                "fetch_agents_request" => {
                    let cursor = request["page"]["cursor"].as_str();
                    let next = match cursor {
                        None => Some("c1"),
                        Some(_) => next_cursor,
                    };
                    vec![json!({"type": "fetch_agents_response", "payload": {
                        "entries": [{"page": cursor}],
                        "pageInfo": {"hasMore": true, "nextCursor": next},
                    }})]
                }
                _ => vec![json!({"type": "reply", "payload": {"entries": []}})],
            }
        });
        let hub = tokio::time::timeout(
            Duration::from_secs(5),
            Hub::start(upstream, ServerInfo::default()),
        )
        .await
        .expect("startup's listing ends")
        .expect("started");
        let pages = move || {
            requested
                .lock()
                .expect("unpoisoned")
                .iter()
                .filter(|kind| *kind == "fetch_agents_request")
                .count()
        };
        (hub, pages)
    }

    #[tokio::test]
    async fn listing_agents_stops_on_a_repeated_cursor() {
        let (hub, pages) = paged_hub(Some("c1")).await;
        let before = pages();

        let listed = tokio::time::timeout(Duration::from_secs(5), hub.fetch_every_agent(false))
            .await
            .expect("the listing ends");

        assert!(listed.is_err(), "a listing cut short is not a whole one");
        assert_eq!(
            pages() - before,
            2,
            "the first page and the one at `c1`, once"
        );
    }

    #[tokio::test]
    async fn listing_agents_stops_on_a_missing_cursor() {
        let (hub, pages) = paged_hub(None).await;
        let before = pages();

        let listed = tokio::time::timeout(Duration::from_secs(5), hub.fetch_every_agent(false))
            .await
            .expect("the listing ends");

        assert!(listed.is_err(), "a listing cut short is not a whole one");
        assert_eq!(pages() - before, 2, "the first page and the one at `c1`");
    }

    #[tokio::test]
    async fn a_reread_cut_short_keeps_the_agents_it_never_reached() {
        let cut_short = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let cutting = Arc::clone(&cut_short);
        let agent = |id: &str| {
            json!({"agent": {
                "id": id, "provider": "claude", "cwd": "/w", "createdAt": "2026-09-28T14:00:00Z",
                "updatedAt": "2026-09-28T14:01:00Z", "status": "idle",
            }})
        };
        let (upstream, _requested) = crate::upstream::fake(move |request| {
            match request["type"].as_str().unwrap_or_default() {
                "fetch_agents_request" => {
                    let payload = match request["page"]["cursor"].as_str() {
                        None => json!({
                            "entries": [agent("a1")],
                            "pageInfo": {"hasMore": true, "nextCursor": "c1"},
                        }),
                        Some(_) if cutting.load(std::sync::atomic::Ordering::SeqCst) => json!({
                            "entries": [],
                            "pageInfo": {"hasMore": true, "nextCursor": "c1"},
                        }),
                        Some(_) => json!({
                            "entries": [agent("a2")],
                            "pageInfo": {"hasMore": false},
                        }),
                    };
                    vec![json!({"type": "fetch_agents_response", "payload": payload})]
                }
                _ => vec![json!({"type": "reply", "payload": {"entries": []}})],
            }
        });
        let hub = Hub::start(upstream, ServerInfo::default())
            .await
            .expect("started");
        assert!(hub.inner.lock().await.summaries.contains_key("a2"));
        cut_short.store(true, std::sync::atomic::Ordering::SeqCst);

        let reread = tokio::time::timeout(Duration::from_secs(5), hub.reread_agents())
            .await
            .expect("the re-read ends");

        assert!(reread.is_err(), "a re-read cut short fails");
        assert!(
            hub.inner.lock().await.summaries.contains_key("a2"),
            "an agent past the pages read is not deleted"
        );
    }

    #[test]
    fn a_catalog_arriving_relabels_listed_sessions() {
        let mut inner = Inner::default();
        Hub::upsert(
            &mut inner,
            agent_with("a1", json!({"model": "qwen3.8-27b"})),
            &mut Vec::new(),
        );
        assert_eq!(
            model_reading(&inner.summaries["a1"]),
            Some(uniji_protocol::session::SettingValue::Label(
                "qwen3.8-27b".to_string()
            ))
        );

        let entries: Vec<ProviderEntry> = serde_json::from_value(json!([{
            "provider": "claude", "status": "ready",
            "models": [{"id": "qwen3.8-27b", "label": "Qwen 3.8 27B"}],
        }]))
        .expect("entries");
        let mut out = Vec::new();
        Hub::take_catalogs(&mut inner, &entries, &mut out);

        let rows = changed_rows(&out);
        assert_eq!(rows.len(), 1);
        assert_eq!(
            model_reading(&rows[0]),
            Some(uniji_protocol::session::SettingValue::Label(
                "Qwen 3.8 27B".to_string()
            ))
        );
    }

    #[test]
    fn an_unchanged_catalog_pushes_nothing() {
        let mut inner = Inner::default();
        Hub::upsert(
            &mut inner,
            agent_with("a1", json!({"model": "claude-opus-5-5"})),
            &mut Vec::new(),
        );
        Hub::take_catalogs(&mut inner, &opus_entries(), &mut Vec::new());
        let mut out = Vec::new();
        Hub::take_catalogs(&mut inner, &opus_entries(), &mut out);
        assert_eq!(changed_rows(&out), []);
    }

    #[test]
    fn a_mode_change_pushes_the_new_reading() {
        let modes = json!([{"id": "auto", "label": "Auto"}, {"id": "plan", "label": "Plan"}]);
        let mut inner = Inner::default();
        Hub::upsert(
            &mut inner,
            agent_with(
                "a1",
                json!({"currentModeId": "auto", "availableModes": modes}),
            ),
            &mut Vec::new(),
        );
        let mut out = Vec::new();
        Hub::upsert(
            &mut inner,
            agent_with(
                "a1",
                json!({"currentModeId": "plan", "availableModes": modes}),
            ),
            &mut out,
        );

        let rows = changed_rows(&out);
        assert_eq!(rows.len(), 1);
        let settings = rows[0].uniji.settings.clone().expect("settings");
        assert_eq!(
            settings[0].value,
            uniji_protocol::session::SettingValue::Label("Plan".to_string())
        );
    }

    #[test]
    fn a_turn_starting_pushes_its_start() {
        let mut inner = Inner::default();
        listed(&mut inner, "a1");
        let mut out = Vec::new();
        Hub::upsert(
            &mut inner,
            agent_with(
                "a1",
                json!({"status": "running", "activeTurn": {"turnId": "t", "startedAt": "2026-09-28T14:02:00Z"}}),
            ),
            &mut out,
        );

        let rows = changed_rows(&out);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].uniji.turn_started_at, Some(1_790_604_120_000));
        assert_eq!(rows[0].uniji.state, Some(SessionState::Running));

        let mut out = Vec::new();
        Hub::upsert(&mut inner, agent("a1", "2026-09-28T14:03:00Z"), &mut out);
        let rows = changed_rows(&out);
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0].uniji.state,
            Some(SessionState::Idle),
            "the turn's end"
        );
    }

    #[test]
    fn an_archived_agent_is_listed_as_closed() {
        let mut inner = Inner::default();
        Hub::upsert(&mut inner, archived("a1"), &mut Vec::new());
        listed(&mut inner, "a2");

        assert_eq!(listed_under(&inner, SessionArchiveFilter::Exclude), ["a2"]);
        assert_eq!(listed_under(&inner, SessionArchiveFilter::Only), ["a1"]);
        let mut every = listed_under(&inner, SessionArchiveFilter::Include);
        every.sort();
        assert_eq!(every, ["a1", "a2"]);
        let plain: Vec<String> = Hub::list_of(&inner, &ListSessionsRequest::default())
            .sessions
            .into_iter()
            .map(|row| row.id)
            .collect();
        assert_eq!(plain, ["a2"]);
    }

    #[test]
    fn an_agent_archived_upstream_pushes_its_closed_row() {
        let mut inner = Inner::default();
        listed(&mut inner, "a1");
        let mut out = Vec::new();
        Hub::upsert(&mut inner, archived("a1"), &mut out);

        let rows = changed_rows(&out);
        assert_eq!(rows.len(), 1);
        assert!(rows[0].uniji.archived_at.is_some());
    }

    fn subagent(parent: &str, id: &str, status: &str) -> Value {
        json!({
            "kind": "upsert",
            "subagent": {
                "id": id, "parentAgentId": parent, "provider": "claude", "title": null,
                "description": null, "status": status, "createdAt": "2026-10-11T12:00:00Z",
                "updatedAt": "2026-10-11T12:00:00Z", "toolCallId": null,
            },
        })
    }

    fn subagent_update(inner: &mut Inner, payload: Value) -> Vec<Emitted> {
        let update = serde_json::from_value(payload).expect("an update");
        let mut out = Vec::new();
        Hub::subagents_changed(inner, update, &mut out);
        out
    }

    fn hello(password: Option<&str>) -> Value {
        crate::wire::hello(&crate::wire::Hello {
            client_id: "x".into(),
            client_type: "cli",
            password: password.map(str::to_string),
        })
    }

    #[test]
    fn the_hello_asks_for_provider_subagents() {
        assert_eq!(
            hello(None)["capabilities"]["provider_subagents"],
            json!(true)
        );
    }

    #[test]
    fn the_hello_carries_a_password_only_when_given() {
        assert_eq!(hello(None).get("auth"), None);
        assert_eq!(
            hello(Some("pw"))["auth"],
            json!({"kind": "password", "password": "pw"})
        );
    }

    #[test]
    fn a_running_subagent_upsert_counts_as_background() {
        let mut inner = Inner::default();
        listed(&mut inner, "a1");
        let out = subagent_update(&mut inner, subagent("a1", "s1", "running"));
        let rows = changed_rows(&out);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].uniji.background, Some(1));
    }

    #[test]
    fn nested_subagents_are_counted() {
        let mut inner = Inner::default();
        listed(&mut inner, "a1");
        subagent_update(&mut inner, subagent("a1", "s1", "running"));
        let mut nested = subagent("a1", "s2", "running");
        nested["subagent"]["parentSubagentId"] = json!("s1");
        let out = subagent_update(&mut inner, nested);
        assert_eq!(changed_rows(&out)[0].uniji.background, Some(2));
    }

    #[test]
    fn a_finished_subagent_leaves_background() {
        let mut inner = Inner::default();
        listed(&mut inner, "a1");
        for id in ["s1", "s2", "s3"] {
            subagent_update(&mut inner, subagent("a1", id, "running"));
        }
        subagent_update(&mut inner, subagent("a1", "s1", "completed"));
        subagent_update(&mut inner, subagent("a1", "s2", "failed"));
        let out = subagent_update(
            &mut inner,
            json!({"kind": "remove", "parentAgentId": "a1", "subagentId": "s3"}),
        );
        assert_eq!(changed_rows(&out)[0].uniji.background, None);
    }

    #[test]
    fn an_unchanged_count_publishes_nothing() {
        let mut inner = Inner::default();
        listed(&mut inner, "a1");
        subagent_update(&mut inner, subagent("a1", "s1", "running"));
        let out = subagent_update(&mut inner, subagent("a1", "s1", "running"));
        assert_eq!(changed_rows(&out), []);
    }

    #[test]
    fn a_subagent_before_its_agent_is_kept_for_it() {
        let mut inner = Inner::default();
        let out = subagent_update(&mut inner, subagent("b1", "s1", "running"));
        assert_eq!(out.len(), 0);
        let mut out = Vec::new();
        Hub::upsert(&mut inner, agent("b1", "2026-09-28T14:01:00Z"), &mut out);
        assert_eq!(changed_rows(&out)[0].uniji.background, Some(1));
    }

    #[test]
    fn a_removed_agent_forgets_its_subagents() {
        let mut inner = Inner::default();
        listed(&mut inner, "a1");
        subagent_update(&mut inner, subagent("a1", "s1", "running"));
        Hub::remove(&mut inner, "a1", &mut Vec::new());
        let mut out = Vec::new();
        Hub::upsert(&mut inner, agent("a1", "2026-09-28T14:01:00Z"), &mut out);
        assert_eq!(changed_rows(&out)[0].uniji.background, None);
    }

    #[test]
    fn a_subagent_whose_parent_was_never_listed_is_forgotten() {
        let mut inner = Inner::default();
        listed(&mut inner, "a1");
        subagent_update(&mut inner, subagent("a1", "s1", "running"));
        subagent_update(&mut inner, subagent("b1", "s2", "running"));

        Hub::forget_unlisted_subagents(&mut inner);

        assert_eq!(Hub::background(&inner, "a1"), Some(1));
        let mut out = Vec::new();
        Hub::upsert(&mut inner, agent("b1", "2026-09-28T14:01:00Z"), &mut out);
        assert_eq!(changed_rows(&out)[0].uniji.background, None);
    }

    #[test]
    fn a_timeline_frame_is_ignored() {
        let mut inner = Inner::default();
        listed(&mut inner, "a1");
        let out = subagent_update(
            &mut inner,
            json!({"kind": "timeline", "parentAgentId": "a1", "subagentId": "s1",
                   "provider": "claude", "item": {}, "timestamp": "x", "seq": 0, "epoch": "e"}),
        );
        assert_eq!(out.len(), 0);
    }

    #[test]
    fn an_attention_cleared_upstream_pushes_the_row_without_unread() {
        let finished = json!({
            "requiresAttention": true, "attentionReason": "finished",
            "attentionTimestamp": "2026-09-28T14:01:00Z",
        });
        let mut inner = Inner::default();
        let mut out = Vec::new();
        Hub::upsert(&mut inner, agent_with("a1", finished), &mut out);
        assert!(changed_rows(&out)[0].uniji.unread_since.is_some());

        let mut out = Vec::new();
        let read = json!({"requiresAttention": false});
        Hub::upsert(&mut inner, agent_with("a1", read), &mut out);
        assert_eq!(changed_rows(&out)[0].uniji.unread_since, None);
    }

    #[test]
    fn an_unarchived_agent_returns_to_the_active_list() {
        let mut inner = Inner::default();
        Hub::upsert(&mut inner, archived("a1"), &mut Vec::new());
        let mut out = Vec::new();
        Hub::upsert(&mut inner, agent("a1", "2026-09-28T16:00:00Z"), &mut out);

        assert_eq!(changed_rows(&out)[0].uniji.archived_at, None);
        assert_eq!(listed_under(&inner, SessionArchiveFilter::Exclude), ["a1"]);
    }

    #[test]
    fn an_agent_removed_upstream_pushes_session_deleted() {
        let mut inner = Inner::default();
        listed(&mut inner, "a1");
        let before = inner.sessions_seq;
        let mut out = Vec::new();
        Hub::remove(&mut inner, "a1", &mut out);

        assert!(matches!(
            out.as_slice(),
            [(Event::SessionDeleted(deleted), Some(seq))]
                if deleted.session_id == "a1" && *seq == before + 1
        ));
        assert_eq!(
            listed_under(&inner, SessionArchiveFilter::Include),
            [] as [String; 0]
        );
    }

    #[test]
    fn removing_an_unknown_agent_pushes_nothing() {
        let mut inner = Inner::default();
        let mut out = Vec::new();
        Hub::remove(&mut inner, "a1", &mut out);
        assert_eq!(out, [] as [Emitted; 0]);
    }

    #[test]
    fn what_pushes_write_during_a_reread_outlasts_the_pages_read() {
        let mut inner = Inner::default();
        for id in ["a1", "a2", "a4"] {
            listed(&mut inner, id);
        }
        inner.reread_touched = Some(HashSet::new());
        Hub::upsert(
            &mut inner,
            agent("a3", "2026-09-28T14:02:00Z"),
            &mut Vec::new(),
        );
        Hub::remove(&mut inner, "a2", &mut Vec::new());
        let touched = inner.reread_touched.take().unwrap_or_default();
        let pages = ["a1", "a2"].map(page_entry);
        let mut out = Vec::new();
        Hub::reread(&mut inner, pages.into(), &touched, &mut out).expect("re-read");

        let mut held = listed_under(&inner, SessionArchiveFilter::Include);
        held.sort();
        assert_eq!(
            held,
            ["a1", "a3"],
            "a3 created and a2 deleted mid-read stand"
        );
        assert!(matches!(
            out.as_slice(),
            [(Event::SessionDeleted(deleted), Some(_))] if deleted.session_id == "a4"
        ));
    }

    #[test]
    fn a_reread_drops_no_agent_whose_entry_it_cannot_read() {
        let mut inner = Inner::default();
        listed(&mut inner, "a1");
        listed(&mut inner, "a2");
        let undecodable = json!({"agent": {"id": "a2", "status": 7}});
        let mut out = Vec::new();
        Hub::reread(
            &mut inner,
            vec![page_entry("a1"), undecodable],
            &HashSet::new(),
            &mut out,
        )
        .expect("re-read");
        let mut held = listed_under(&inner, SessionArchiveFilter::Include);
        held.sort();
        assert_eq!(held, ["a1", "a2"], "an unreadable a2 is still listed");

        let anonymous = json!({"agent": {"status": "idle"}});
        Hub::reread(&mut inner, vec![anonymous], &HashSet::new(), &mut out)
            .expect_err("an entry with no id could be any agent");
        let mut held = listed_under(&inner, SessionArchiveFilter::Include);
        held.sort();
        assert_eq!(held, ["a1", "a2"], "a failed re-read drops nothing");
    }

    fn page_entry(id: &str) -> Value {
        json!({"agent": {
            "id": id, "provider": "claude", "cwd": "/w", "createdAt": "2026-09-28T14:00:00Z",
            "updatedAt": "2026-09-28T14:01:00Z", "status": "idle",
        }})
    }

    fn listed(inner: &mut Inner, id: &str) {
        Hub::upsert(inner, agent(id, "2026-09-28T14:01:00Z"), &mut Vec::new());
    }

    #[test]
    fn a_fetched_headline_republishes_the_row_with_no_subscriber() {
        let mut inner = Inner::default();
        listed(&mut inner, "a1");
        let mut out = Vec::new();
        Hub::headline_fetched(
            &mut inner,
            "a1",
            100,
            Some("Reading Cargo.toml".into()),
            &mut out,
        );
        Hub::headline_fetched(
            &mut inner,
            "a1",
            200,
            Some("Opened PR #57".into()),
            &mut out,
        );

        let published = headlines(&out);
        assert_eq!(published.len(), 2);
        assert_eq!(published[0].0.as_deref(), Some("Reading Cargo.toml"));
        assert_eq!(published[1].0.as_deref(), Some("Opened PR #57"));
        assert!(published[1].1 > published[0].1);
    }

    #[test]
    fn a_headline_is_requested_once_per_update() {
        let mut inner = Inner::default();
        let first = agent("a1", "2026-09-28T14:01:00Z");
        let asked = Hub::due_headline(&mut inner, &first).expect("first update is due");
        assert_eq!(Hub::due_headline(&mut inner, &first), None);
        assert_eq!(Hub::headline_settled(&mut inner, "a1", asked), None);

        let later = agent("a1", "2026-09-28T14:02:00Z");
        let again = Hub::due_headline(&mut inner, &later).expect("a newer update is due");
        assert!(again > asked);
        assert_eq!(Hub::headline_settled(&mut inner, "a1", again), None);

        inner
            .transcripts
            .insert("a1".into(), Transcript::new("a1".into(), None));
        assert_eq!(
            Hub::due_headline(&mut inner, &agent("a1", "2026-09-28T14:03:00Z")),
            None
        );
    }

    #[test]
    fn updates_during_a_fetch_coalesce_into_one_more() {
        let mut inner = Inner::default();
        let first = Hub::due_headline(&mut inner, &agent("a1", "2026-09-28T14:01:00Z"))
            .expect("first update is due");
        for minute in ["02", "03", "04"] {
            let update = agent("a1", &format!("2026-09-28T14:{minute}:00Z"));
            assert_eq!(Hub::due_headline(&mut inner, &update), None);
        }

        let newest = millis("2026-09-28T14:04:00Z");
        assert_eq!(Hub::headline_settled(&mut inner, "a1", first), Some(newest));
        assert_eq!(Hub::headline_settled(&mut inner, "a1", newest), None);
        assert!(Hub::due_headline(&mut inner, &agent("a1", "2026-09-28T14:05:00Z")).is_some());
    }

    fn opened_over_a_stale_headline() -> Inner {
        let mut inner = Inner::default();
        listed(&mut inner, "a1");
        Hub::headline_fetched(&mut inner, "a1", 100, Some("stale".into()), &mut Vec::new());
        let mut transcript = Transcript::new("a1".into(), None);
        let item = serde_json::from_value(json!({"type":"user_message","text":"fix the build"}))
            .expect("item");
        transcript.apply(&item, Some("t1"), 1);
        inner.transcripts.insert("a1".into(), transcript);
        inner
    }

    #[test]
    fn a_replaced_timeline_keeps_the_headline_its_fold_last_read() {
        let mut inner = opened_over_a_stale_headline();
        Hub::drop_fold(&mut inner, "a1");

        assert!(!inner.transcripts.contains_key("a1"));
        assert_eq!(
            Hub::headline_of(&inner, "a1").as_deref(),
            Some("fix the build")
        );
    }

    #[test]
    fn an_agent_update_with_an_effort_stops_marking_progress_updates() {
        let mut inner = Inner::default();
        let with_option = |option: Value| {
            let mut agent = agent("a1", "2026-10-08T08:00:00Z");
            agent.thinking_option_id = option.as_str().map(str::to_string);
            agent.model = Some("claude-opus-5-5".into());
            agent
        };
        let reasoning = |text: &str| -> crate::wire::TimelineItem {
            serde_json::from_value(json!({"type":"reasoning","text":text})).expect("item")
        };
        let read: crate::wire::TimelineItem = serde_json::from_value(json!({
            "type":"tool_call","callId":"c1","name":"Read",
            "detail":{"type":"read","filePath":"/w/a.rs"},"status":"completed","error":null
        }))
        .expect("item");

        let fold = Hub::fresh_fold(
            &mut inner,
            "a1".into(),
            None,
            &Host::default(),
            &with_option(Value::Null),
        );
        inner.transcripts.insert("a1".into(), fold);
        Hub::upsert(&mut inner, with_option(Value::Null), &mut Vec::new());
        let fold = inner.transcripts.get_mut("a1").expect("a fold");
        fold.apply(&reasoning("Reading the fold"), Some("t1"), 1);
        fold.apply(&read, Some("t1"), 2);
        Hub::upsert(&mut inner, with_option(json!("medium")), &mut Vec::new());
        let fold = inner.transcripts.get_mut("a1").expect("a fold");
        fold.apply(&reasoning("Weighing it"), Some("t2"), 3);

        let marks: Vec<bool> = inner.transcripts["a1"]
            .entries()
            .iter()
            .filter(|entry| matches!(entry.body, EntryBody::AgentThought(_)))
            .map(|entry| {
                serde_json::to_value(&entry.body)
                    .expect("serialises")
                    .pointer("/_meta/sh.uniji~1message/progressUpdate")
                    == Some(&json!(true))
            })
            .collect();
        assert_eq!(marks, [true, false]);
    }

    #[test]
    fn a_rebuilt_fold_numbers_above_the_one_it_replaced() {
        let mut inner = opened_over_a_stale_headline();
        let before = inner.transcripts["a1"].seq();
        Hub::drop_fold(&mut inner, "a1");

        let claude = agent("a1", "2026-09-28T14:01:00Z");
        let mut rebuilt = Hub::fresh_fold(&mut inner, "a1".into(), None, &Host::default(), &claude);
        let item =
            serde_json::from_value(json!({"type":"user_message","text":"again"})).expect("item");
        rebuilt.apply(&item, Some("t2"), 1);

        assert!(
            rebuilt.seq() > before,
            "a rebuilt fold numbered {} under {before}",
            rebuilt.seq()
        );
        assert_eq!(
            Hub::fresh_fold(&mut inner, "a1".into(), None, &Host::default(), &claude).seq(),
            0,
            "the floor is spent by the rebuild it was kept for"
        );
    }

    #[test]
    fn a_stale_headline_fetch_is_dropped() {
        let mut inner = Inner::default();
        listed(&mut inner, "a1");
        let mut out = Vec::new();
        Hub::headline_fetched(&mut inner, "a1", 200, Some("new".into()), &mut out);
        Hub::headline_fetched(&mut inner, "a1", 100, Some("old".into()), &mut out);

        assert_eq!(headlines(&out).len(), 1);
        assert_eq!(inner.summaries["a1"].uniji.headline.as_deref(), Some("new"));
    }

    #[test]
    fn a_headline_for_a_removed_session_publishes_nothing() {
        let mut inner = Inner::default();
        listed(&mut inner, "a1");
        Hub::remove(&mut inner, "a1", &mut Vec::new());
        let mut out = Vec::new();
        Hub::headline_fetched(&mut inner, "a1", 100, Some("late".into()), &mut out);

        assert_eq!(out, [] as [(uniji_protocol::event::Event, Option<u64>); 0]);
        assert!(!inner.summaries.contains_key("a1"));
    }

    #[test]
    fn an_opened_session_reads_its_headline_from_its_transcript() {
        let mut inner = opened_over_a_stale_headline();
        let mut out = Vec::new();
        Hub::upsert(&mut inner, agent("a1", "2026-09-28T14:02:00Z"), &mut out);

        assert_eq!(
            headlines(&out)
                .into_iter()
                .map(|(headline, _)| headline)
                .collect::<Vec<_>>(),
            [Some("fix the build".to_string())]
        );
    }

    #[test]
    fn a_relative_cwd_is_refused_before_paseo_is_asked() {
        assert!(absolute(Path::new("/w/uniji")).is_ok());
        assert_eq!(
            absolute(Path::new("relative")).expect_err("refused").code,
            RpcError::invalid_params("").code
        );
    }

    #[test]
    fn a_permissions_own_call_is_recorded_ahead_of_it_and_ends_with_its_answer() {
        let edit: PermissionRequest = serde_json::from_value(json!({
            "id": "permission-1", "provider": "claude", "name": "Edit", "kind": "tool",
            "detail": {"type": "edit", "filePath": "/w/a.rs", "oldString": "a", "newString": "b"},
        }))
        .expect("request");
        for (behavior, status) in [("allow", "completed"), ("deny", "cancelled")] {
            let mut inner = Inner::default();
            inner
                .transcripts
                .insert("a1".into(), Transcript::new("a1".into(), None));
            let recorded = |inner: &Inner| -> Vec<serde_json::Value> {
                inner.transcripts["a1"]
                    .entries()
                    .iter()
                    .map(|entry| {
                        let body = serde_json::to_value(&entry.body).expect("a body");
                        json!([body["sessionUpdate"], body["toolCallId"], body["status"]])
                    })
                    .collect()
            };
            let mut out = Vec::new();
            Hub::permission_requested(&mut inner, "a1", edit.clone(), &mut out);
            assert_eq!(
                recorded(&inner),
                [
                    json!(["tool_call_update", "a1/permission-1", null]),
                    json!(["_sh.uniji/permission", null, null]),
                ]
            );

            Hub::permission_resolved(
                &mut inner,
                "a1",
                "permission-1",
                &json!({"behavior": behavior}),
                &mut out,
            );

            assert_eq!(
                recorded(&inner)[0],
                json!(["tool_call_update", "a1/permission-1", status]),
                "{behavior}"
            );
        }
    }

    #[test]
    fn a_stale_snapshot_does_not_reannounce_a_resolved_permission() {
        let mut inner = Inner::default();
        inner
            .transcripts
            .insert("a1".into(), Transcript::new("a1".into(), None));
        let mut out = Vec::new();
        Hub::permission_requested(&mut inner, "a1", request(), &mut out);
        Hub::permission_resolved(
            &mut inner,
            "a1",
            "permission-1",
            &json!({"behavior": "allow"}),
            &mut out,
        );
        Hub::permission_requested(&mut inner, "a1", request(), &mut out);

        assert_eq!(requested(&out), 1);
        assert!(inner.permissions.is_empty());
        let permission_entries = inner.transcripts["a1"]
            .entries()
            .iter()
            .filter(|entry| matches!(entry.body, EntryBody::Permission(_)))
            .count();
        assert_eq!(permission_entries, 1);
    }

    /// Paseo sends requests one by one and snapshots in between; one taken
    /// before the third request must not withdraw it.
    #[test]
    fn a_snapshot_taken_before_a_request_does_not_withdraw_it() {
        let shell = |id: &str| -> PermissionRequest {
            serde_json::from_value(json!({
                "id": id, "provider": "codex", "name": "CodexBash", "kind": "tool",
            }))
            .expect("request")
        };
        let mut inner = Inner::default();
        listed(&mut inner, "a1");
        let mut out = Vec::new();
        for id in ["p1", "p2", "p3"] {
            Hub::permission_requested(&mut inner, "a1", shell(id), &mut out);
        }
        let mut snapshot = agent("a1", "2026-09-28T14:02:00Z");
        snapshot.status = "running".into();
        snapshot.pending_permissions = vec![shell("p1"), shell("p2")];
        let mut out = Vec::new();
        Hub::upsert(&mut inner, snapshot, &mut out);

        assert!(
            !out.iter()
                .any(|(event, _)| matches!(event, Event::PermissionResolved(_))),
            "{out:?}"
        );
        assert!(inner.permissions.contains_key("p3"));
    }

    /// A snapshot taken after a request arrived, and still omitting it, is a
    /// withdrawal even while the turn runs.
    #[test]
    fn a_later_snapshot_omitting_a_request_withdraws_it_mid_turn() {
        let mut inner = Inner::default();
        listed(&mut inner, "a1");
        let mut out = Vec::new();
        Hub::permission_requested(&mut inner, "a1", request(), &mut out);
        let mut snapshot = agent("a1", "2099-01-01T00:00:00Z");
        snapshot.status = "running".into();
        let mut out = Vec::new();
        Hub::upsert(&mut inner, snapshot, &mut out);

        assert!(
            out.iter()
                .any(|(event, _)| matches!(event, Event::PermissionResolved(_))),
            "{out:?}"
        );
        assert!(inner.permissions.is_empty());
    }

    fn question(id: &str) -> PermissionRequest {
        serde_json::from_value(json!({
            "id": id, "provider": "claude", "name": "AskUserQuestion", "kind": "question",
            "metadata": {"toolUseId": "toolu_01"},
            "input": {"questions": [
                {"question": "Which store?", "header": "Store", "multiSelect": false,
                 "options": [{"label": "Postgres"}, {"label": "SQLite"}], "allowOther": true},
                {"question": "Which targets?", "header": "Targets", "multiSelect": true,
                 "options": [{"label": "iOS"}, {"label": "macOS"}], "allowEmpty": true},
            ]},
        }))
        .expect("question")
    }

    fn opened() -> Inner {
        let mut inner = Inner::default();
        inner
            .transcripts
            .insert("a1".into(), Transcript::new("a1".into(), None));
        inner
    }

    fn asked() -> Inner {
        let mut inner = opened();
        Hub::permission_requested(&mut inner, "a1", question("permission-q"), &mut Vec::new());
        inner
    }

    fn resolve(inner: &mut Inner, resolution: &Value) -> Vec<Emitted> {
        let mut out = Vec::new();
        Hub::permission_resolved(inner, "a1", "permission-q", resolution, &mut out);
        out
    }

    fn elicitation_entries(inner: &Inner) -> Vec<ElicitationBody> {
        inner.transcripts["a1"]
            .entries()
            .iter()
            .filter_map(|entry| match &entry.body {
                EntryBody::Elicitation(body) => Some(body.clone()),
                _ => None,
            })
            .collect()
    }

    fn resolutions(out: &[Emitted]) -> Vec<ElicitationResolvedNotification> {
        out.iter()
            .filter_map(|(event, _)| match event {
                Event::ElicitationResolved(params) => Some(params.clone()),
                _ => None,
            })
            .collect()
    }

    fn respond(
        elicitation_id: &str,
        response: CreateElicitationResponse,
    ) -> RespondElicitationRequest {
        RespondElicitationRequest {
            elicitation_id: ElicitationId::new(elicitation_id),
            response,
        }
    }

    fn accept(content: Value) -> CreateElicitationResponse {
        let mut response = json!({"action": "accept"});
        response["content"] = content;
        serde_json::from_value(response).expect("an ACP response")
    }

    fn answer(elicitation_id: &str, content: Value) -> RespondElicitationRequest {
        respond(elicitation_id, accept(content))
    }

    fn decline() -> CreateElicitationResponse {
        CreateElicitationResponse::new(ElicitationAction::Decline)
    }

    fn cancel() -> CreateElicitationResponse {
        CreateElicitationResponse::new(ElicitationAction::Cancel)
    }

    #[test]
    fn a_paseo_question_is_raised_as_an_elicitation_not_a_permission() {
        let mut inner = opened();
        let mut out = Vec::new();
        Hub::permission_requested(&mut inner, "a1", question("permission-q"), &mut out);
        Hub::permission_requested(&mut inner, "a1", question("permission-q"), &mut out);

        assert_eq!(requested(&out), 0);
        assert!(inner.permissions.is_empty());
        let raised: Vec<_> = out
            .iter()
            .filter_map(|(event, _)| match event {
                Event::ElicitationRequested(params) => Some(params.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(raised.len(), 1);
        assert_eq!(
            raised[0].elicitation_id,
            ElicitationId::new("a1/elicitation-1")
        );
        assert_eq!(raised[0].tool_call_id.as_deref(), Some("toolu_01"));
        assert_eq!(raised[0].deadline_at, None);
        assert_eq!(Hub::pending_elicitations(&inner, "a1"), raised);
        assert_eq!(
            Hub::pending_elicitations(&inner, "a2"),
            [] as [uniji_protocol::elicitation::ElicitationRequestedNotification; 0]
        );
        let entries = elicitation_entries(&inner);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].elicitation_id, raised[0].elicitation_id);
        assert_eq!(entries[0].response, None);
    }

    #[test]
    fn an_elicitation_recorded_into_a_later_transcript_keeps_when_it_was_asked() {
        let mut inner = Inner::default();
        Hub::permission_requested(&mut inner, "a1", question("permission-q"), &mut Vec::new());
        let asked_at = inner.elicitations["a1/elicitation-1"].requested_at;
        if let Some(asked) = inner.elicitations.get_mut("a1/elicitation-1") {
            asked.requested_at = asked_at - 60_000;
        }
        inner
            .transcripts
            .insert("a1".into(), Transcript::new("a1".into(), None));
        Hub::record_pending_elicitations(&mut inner, "a1");
        let entries = elicitation_entries(&inner);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].requested_at, asked_at - 60_000);
    }

    fn unknown_elicitation() -> i64 {
        RpcError::unknown_elicitation("", None).code
    }

    #[test]
    fn an_answer_resolves_once_paseo_confirms_it() {
        let mut inner = asked();
        let params = answer("a1/elicitation-1", json!({"q1": "SQLite"}));

        let sent = Hub::begin_answer(&mut inner, &params).expect("a valid answer");
        assert_eq!(
            (sent.agent_id.as_str(), sent.request_id.as_str()),
            ("a1", "permission-q")
        );
        assert_eq!(sent.response["behavior"], "allow");
        assert_eq!(
            sent.response["updatedInput"]["answers"],
            json!({"Store": "SQLite"})
        );
        assert_eq!(
            Hub::pending_elicitations(&inner, "a1").len(),
            1,
            "still pending until Paseo confirms"
        );
        assert!(matches!(
            Hub::begin_or_wait(&mut inner, &params),
            Ok(Begun::InFlight(..))
        ));

        let mut out = resolve(
            &mut inner,
            &json!({"behavior": "allow", "updatedInput": {"answers": {"Which store?": "SQLite"}}}),
        );
        out.extend(resolve(&mut inner, &Value::Null));
        Hub::permission_requested(&mut inner, "a1", question("permission-q"), &mut out);

        let resolved = resolutions(&out);
        assert_eq!(resolved.len(), 1);
        assert_eq!(resolved[0].response, params.response);
        assert_eq!(
            elicitation_entries(&inner)[0].response,
            Some(params.response.clone())
        );
        let mut confirmed = sent.confirmed;
        assert_eq!(confirmed.try_recv(), Ok(Ok(())));
        assert_eq!(
            Hub::pending_elicitations(&inner, "a1"),
            [] as [uniji_protocol::elicitation::ElicitationRequestedNotification; 0]
        );
        assert_eq!(
            Hub::begin_answer(&mut inner, &params)
                .expect_err("answered")
                .code,
            unknown_elicitation()
        );
    }

    fn methods(out: &[Emitted]) -> Vec<&'static str> {
        out.iter()
            .map(|(event, _)| match event {
                Event::ElicitationResolved(_) => "_sh.uniji/elicitation/resolved",
                Event::PermissionResolved(_) => "permission_resolved",
                Event::TranscriptUpdate(_) => "_sh.uniji/transcript/update",
                _ => "other",
            })
            .collect()
    }

    #[test]
    fn a_permission_resolves_before_its_entry_takes_the_outcome() {
        let mut inner = opened();
        Hub::permission_requested(&mut inner, "a1", request(), &mut Vec::new());

        let mut out = Vec::new();
        Hub::permission_resolved(
            &mut inner,
            "a1",
            "permission-1",
            &json!({"behavior": "allow"}),
            &mut out,
        );

        assert_eq!(
            methods(&out),
            ["permission_resolved", "_sh.uniji/transcript/update"]
        );
        let decided = inner.transcripts["a1"]
            .entries()
            .iter()
            .find_map(|entry| match &entry.body {
                EntryBody::Permission(body) => Some(body.clone()),
                _ => None,
            })
            .expect("a permission entry");
        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(serde_json::to_value(&decided.outcome).expect("serialises"));
        assert!(decided.decided_at.is_some());
    }

    #[test]
    fn a_failed_turn_records_its_error_before_closing() {
        let mut transcript = Transcript::new("a1".into(), None);
        let stream = |event: Value| -> AgentStream {
            serde_json::from_value(json!({
                "agentId": "a1", "event": event, "timestamp": "2026-10-05T00:00:00Z",
            }))
            .expect("a stream event")
        };
        let mut out = Vec::new();
        Hub::apply(
            &mut transcript,
            &stream(json!({"type": "timeline", "turnId": "t1",
                "item": {"type": "user_message", "text": "go"}})),
            &mut out,
        );
        Hub::apply(
            &mut transcript,
            &stream(json!({"type": "turn_failed", "error": "Rate limit reached"})),
            &mut out,
        );

        let bodies: Vec<Value> = transcript
            .entries()
            .iter()
            .map(|entry| serde_json::to_value(&entry.body).expect("serialises"))
            .collect();
        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(bodies[1]);
        assert_eq!(bodies[2]["sessionUpdate"], "_sh.uniji/turn_end");
        let errors: Vec<_> = out
            .iter()
            .filter_map(|(event, _)| event.turn_end()?.error.as_ref())
            .map(|error| error.message.as_str())
            .collect();
        assert_eq!(errors, ["Rate limit reached"]);
        assert!(!out.iter().any(|(event, _)| event.method() == "agent_error"));
    }

    #[test]
    fn a_failed_turn_carries_its_code_into_the_error() {
        let mut transcript = Transcript::new("a1".into(), None);
        let failed: AgentStream = serde_json::from_value(json!({
            "agentId": "a1", "timestamp": "2026-10-05T00:00:00Z",
            "event": {"type": "turn_failed", "error": "Rate limit reached", "code": "429"},
        }))
        .expect("a stream event");
        Hub::apply(&mut transcript, &failed, &mut Vec::new());

        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(
            serde_json::to_value(&transcript.entries()[0].body).expect("serialises")
        );
    }

    #[test]
    fn declining_and_cancelling_reach_paseo_and_outlast_its_echo() {
        for response in [decline(), cancel()] {
            let mut inner = asked();
            let sent =
                Hub::begin_answer(&mut inner, &respond("a1/elicitation-1", response.clone()))
                    .expect("valid");
            assert_eq!(sent.response["behavior"], "deny");
            let echo = json!({"behavior": "deny", "message": "Dismissed by user"});
            assert_eq!(
                resolutions(&resolve(&mut inner, &echo))[0].response,
                response
            );
        }
    }

    #[test]
    fn a_second_answer_waits_and_can_answer_once_paseo_refuses_the_first() {
        let mut inner = asked();
        let first = answer("a1/elicitation-1", json!({"q1": "SQLite"}));
        let second = answer("a1/elicitation-1", json!({"q1": "Postgres"}));
        Hub::begin_answer(&mut inner, &first).expect("valid");

        let Ok(Begun::InFlight(InFlight {
            refused: waiting, ..
        })) = Hub::begin_or_wait(&mut inner, &second)
        else {
            panic!("the second answer waits behind the first");
        };
        assert_eq!(waiting.has_changed().ok(), Some(false));

        Hub::answer_rejected(
            &mut inner,
            "permission-q",
            "Answer Question 2 before submitting",
        );

        assert_eq!(waiting.has_changed().ok(), Some(true));
        assert!(matches!(
            Hub::begin_or_wait(&mut inner, &second),
            Ok(Begun::Sent(_))
        ));
    }

    #[test]
    fn a_second_answer_is_unknown_once_the_first_settles() {
        let mut inner = asked();
        let params = answer("a1/elicitation-1", json!({"q1": "SQLite"}));
        Hub::begin_answer(&mut inner, &params).expect("valid");
        let Ok(Begun::InFlight(InFlight {
            refused: waiting, ..
        })) = Hub::begin_or_wait(&mut inner, &params)
        else {
            panic!("the second answer waits behind the first");
        };

        resolve(
            &mut inner,
            &json!({"behavior": "allow", "updatedInput": {"answers": {"Which store?": "SQLite"}}}),
        );

        assert!(waiting.has_changed().is_err(), "the entry is gone");
        assert_eq!(
            Hub::begin_or_wait(&mut inner, &params)
                .err()
                .expect("answered")
                .code,
            unknown_elicitation()
        );
    }

    #[test]
    fn a_reply_paseo_rejects_leaves_the_elicitation_answerable() {
        let mut inner = asked();
        let params = answer("a1/elicitation-1", json!({"q1": "SQLite"}));
        let sent = Hub::begin_answer(&mut inner, &params).expect("valid");

        let mut out = Vec::new();
        Hub::answer_rejected(
            &mut inner,
            "permission-q",
            "Request failed: Answer Question 2 before submitting",
        );
        Hub::permission_requested(&mut inner, "a1", question("permission-q"), &mut out);

        let mut confirmed = sent.confirmed;
        assert_eq!(
            confirmed.try_recv(),
            Ok(Err(
                "Request failed: Answer Question 2 before submitting".to_string()
            ))
        );
        assert!(out.is_empty(), "nothing announced");
        assert_eq!(Hub::pending_elicitations(&inner, "a1").len(), 1);
        assert_eq!(elicitation_entries(&inner)[0].response, None);
        assert!(
            Hub::begin_answer(&mut inner, &params).is_ok(),
            "answerable again"
        );
    }

    #[test]
    fn an_unanswered_required_field_is_named_and_a_misfit_answer_refused() {
        let mut inner = asked();
        let unanswered = Hub::begin_answer(&mut inner, &answer("a1/elicitation-1", json!({})))
            .expect_err("refused");
        assert_eq!(unanswered.reason(), Some("answerRequired"));
        assert!(unanswered.data.expect("data").get("key").is_some());

        let misfit = Hub::begin_answer(&mut inner, &answer("a1/elicitation-1", json!({"q9": "x"})))
            .expect_err("refused");
        assert_eq!(misfit.reason(), Some("answerRefused"));
        assert_eq!(misfit.data.expect("data")["key"], "q9");
    }

    #[test]
    fn an_answer_that_does_not_fit_is_refused_and_leaves_it_pending() {
        let mut inner = asked();
        let invalid = RpcError::invalid_params("").code;
        for refused in [
            json!({"q9": "SQLite"}),
            json!({"q1": "MySQL"}),
            json!({"q1": ["SQLite", "Postgres"]}),
            json!({"q2": ["iOS"], "q2_other": "Android"}),
            json!({"q2": ["iOS"]}),
            json!({"q1_other": "  ", "q2": ["iOS"]}),
        ] {
            let params = answer("a1/elicitation-1", refused.clone());
            assert_eq!(
                Hub::begin_answer(&mut inner, &params)
                    .expect_err("refused")
                    .code,
                invalid,
                "{refused}"
            );
        }
        assert_eq!(Hub::pending_elicitations(&inner, "a1").len(), 1);
        let typed_alone = Hub::begin_answer(
            &mut inner,
            &answer("a1/elicitation-1", json!({"q1_other": "DuckDB"})),
        )
        .expect("a typed answer stands on its own");
        assert_eq!(
            typed_alone.response["updatedInput"]["answers"],
            json!({"Store": "DuckDB"})
        );
    }

    #[test]
    fn an_unknown_action_is_sent_as_a_cancel() {
        let sent = |action: &str| {
            let params = respond(
                "a1/elicitation-1",
                serde_json::from_value(json!({"action": action})).expect("decodes"),
            );
            Hub::begin_answer(&mut asked(), &params)
                .expect("relayed")
                .response
        };
        assert_eq!(sent("defer"), sent("cancel"));
    }

    #[test]
    fn an_elicitation_resolved_in_paseo_is_resolved_in_uniji_before_its_entry() {
        let mut inner = asked();
        let out = resolve(
            &mut inner,
            &json!({"behavior": "allow", "updatedInput": {"answers": {"Targets": "macOS, iOS"}}}),
        );
        let expected = accept(json!({"q2": ["macOS", "iOS"]}));
        assert_eq!(
            methods(&out),
            [
                "_sh.uniji/elicitation/resolved",
                "_sh.uniji/transcript/update"
            ]
        );
        assert_eq!(resolutions(&out)[0].response, expected);
        assert_eq!(elicitation_entries(&inner)[0].response, Some(expected));
    }

    #[test]
    fn an_elicitation_withdrawn_from_the_snapshot_resolves_cancelled() {
        let mut inner = opened();
        let agent = |pending: Value| -> AgentSnapshot {
            serde_json::from_value(json!({
                "id": "a1", "provider": "claude", "cwd": "/w", "status": "running",
                "createdAt": "2026-09-30T10:00:00Z", "updatedAt": "2099-01-01T00:00:00Z",
                "pendingPermissions": pending,
            }))
            .expect("agent")
        };
        let listed = serde_json::to_value(json!([{
            "id": "permission-q", "provider": "claude", "name": "AskUserQuestion",
            "kind": "question", "input": {"questions": [
                {"question": "Which store?", "header": "Store", "options": [{"label": "SQLite"}]}
            ]},
        }]))
        .expect("listed");
        let mut out = Vec::new();
        Hub::upsert(&mut inner, agent(listed), &mut out);
        assert_eq!(Hub::pending_elicitations(&inner, "a1").len(), 1);
        assert_eq!(
            *inner.summaries["a1"].status(),
            SessionState::RequiresAction,
            "a pending elicitation blocks the session"
        );

        let mut out = Vec::new();
        Hub::upsert(&mut inner, agent(json!([])), &mut out);
        let resolved = resolutions(&out);
        assert_eq!(resolved.len(), 1);
        assert_eq!(resolved[0].response, cancel());
        assert_eq!(
            Hub::pending_elicitations(&inner, "a1"),
            [] as [uniji_protocol::elicitation::ElicitationRequestedNotification; 0]
        );
    }

    /// Paseo's `AgentManager.respondToPermission` emits the agent's state
    /// before the resolution it buffered, so a peer client's answer reaches
    /// this translator as a withdrawing snapshot first.
    #[test]
    fn an_answer_from_another_client_survives_the_snapshot_sent_before_it() {
        let mut inner = asked();
        let mut snapshot = agent("a1", "2099-01-01T00:00:00Z");
        snapshot.status = "running".into();
        Hub::upsert(&mut inner, snapshot, &mut Vec::new());
        let out = resolve(
            &mut inner,
            &json!({"behavior": "allow", "updatedInput": {"answers": {"Store": "SQLite"}}}),
        );

        assert_eq!(methods(&out), ["_sh.uniji/transcript/update"]);
        assert_eq!(
            elicitation_entries(&inner)[0].response,
            Some(accept(json!({"q1": "SQLite"})))
        );
    }

    #[test]
    fn withdrawals_never_answered_are_bounded_and_go_with_their_session() {
        let mut inner = opened();
        for n in 0..=WITHDRAWALS_KEPT {
            Hub::note_withdrawal(&mut inner, &format!("p{n}"), "a1", None);
        }
        Hub::note_withdrawal(&mut inner, "q", "a2", None);
        assert_eq!(inner.withdrawn.len(), WITHDRAWALS_KEPT);
        assert!(!inner.withdrawn.contains_key("p0"));
        assert!(!inner.withdrawn.contains_key("p1"));

        Hub::remove(&mut inner, "a1", &mut Vec::new());
        assert_eq!(inner.withdrawn.keys().collect::<Vec<_>>(), ["q"]);
    }

    #[test]
    fn a_permission_allowed_by_another_client_survives_the_snapshot_sent_before_it() {
        let mut inner = opened();
        Hub::permission_requested(&mut inner, "a1", request(), &mut Vec::new());
        let mut snapshot = agent("a1", "2099-01-01T00:00:00Z");
        snapshot.status = "running".into();
        Hub::upsert(&mut inner, snapshot, &mut Vec::new());
        let mut out = Vec::new();
        Hub::permission_resolved(
            &mut inner,
            "a1",
            "permission-1",
            &json!({"behavior": "allow", "selectedActionId": "allow_once"}),
            &mut out,
        );

        assert_eq!(methods(&out), ["_sh.uniji/transcript/update"]);
        let outcome =
            inner.transcripts["a1"]
                .entries()
                .iter()
                .find_map(|entry| match &entry.body {
                    EntryBody::Permission(body) => body.outcome.clone(),
                    _ => None,
                });
        assert_eq!(
            outcome,
            Some(v2::RequestPermissionOutcome::Selected(
                v2::SelectedPermissionOutcome::new("allow_once")
            ))
        );
    }

    #[derive(Clone, Default)]
    struct Captured(Arc<std::sync::Mutex<Vec<u8>>>);

    /// Workaround: with one dispatcher registered, a callsite another test's thread reaches first
    /// caches `never` for every thread. tracing-core 0.1.36 src/callsite.rs `Dispatchers::rebuilder`
    static SECOND_DISPATCH: std::sync::LazyLock<tracing::Dispatch> =
        std::sync::LazyLock::new(|| {
            tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default())
        });

    impl std::io::Write for Captured {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().expect("log").extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl Captured {
        /// Holds while the guard lives, on this thread only.
        fn start() -> (Self, tracing::subscriber::DefaultGuard) {
            std::sync::LazyLock::force(&SECOND_DISPATCH);
            let captured = Self::default();
            let writer = captured.clone();
            let subscriber = tracing_subscriber::fmt()
                .with_ansi(false)
                .without_time()
                .with_max_level(tracing::Level::INFO)
                .with_writer(move || writer.clone())
                .finish();
            (captured, tracing::subscriber::set_default(subscriber))
        }

        fn lines(&self) -> Vec<String> {
            let bytes = self.0.lock().expect("log").clone();
            String::from_utf8(bytes)
                .expect("utf-8")
                .lines()
                .map(str::to_owned)
                .collect()
        }
    }

    fn logged(run: impl FnOnce()) -> Vec<String> {
        let (captured, guard) = Captured::start();
        run();
        drop(guard);
        captured.lines()
    }

    fn lines_about<'a>(log: &'a [String], field: &str) -> Vec<&'a str> {
        log.iter()
            .map(String::as_str)
            .filter(|line| line.split_whitespace().any(|token| token == field))
            .collect()
    }

    fn saying<'a>(lines: &[&'a str], message: &str) -> Vec<&'a str> {
        lines
            .iter()
            .copied()
            .filter(|line| line.contains(message))
            .collect()
    }

    #[test]
    fn each_permission_logs_its_arrival_and_exactly_one_ending() {
        let tool = |id: &str| -> PermissionRequest {
            serde_json::from_value(json!({
                "id": id, "provider": "claude", "name": "Bash", "kind": "tool",
            }))
            .expect("request")
        };
        let withdrawn_at = "2099-01-01T00:00:00Z";
        let log = logged(|| {
            let mut inner = Inner::default();
            listed(&mut inner, "a1");
            let mut out = Vec::new();
            for id in ["p1", "p2", "p3"] {
                Hub::permission_requested(&mut inner, "a1", tool(id), &mut out);
            }
            Hub::permission_resolved(
                &mut inner,
                "a1",
                "p1",
                &json!({"behavior": "allow"}),
                &mut out,
            );
            Hub::permission_resolved(&mut inner, "a1", "p2", &Value::Null, &mut out);
            let mut snapshot = agent("a1", withdrawn_at);
            snapshot.status = "running".into();
            Hub::upsert(&mut inner, snapshot, &mut out);
            Hub::upsert(&mut inner, agent("a1", withdrawn_at), &mut out);
        });

        for id in ["p1", "p2", "p3"] {
            let lines = lines_about(&log, &format!("permission={id}"));
            assert_eq!(
                saying(&lines, "permission requested").len(),
                1,
                "{id}: {log:#?}"
            );
            let ended = [
                saying(&lines, "permission resolved"),
                saying(&lines, "permission withdrawn"),
            ]
            .concat();
            assert_eq!(ended.len(), 1, "{id}: {log:#?}");
            assert!(ended[0].contains("session=a1"), "{}", ended[0]);
        }
        let resolved =
            |id: &str| saying(&lines_about(&log, &format!("permission={id}")), "resolved");
        assert!(resolved("p1")[0].contains("outcome=allow"), "{log:#?}");
        assert!(resolved("p2")[0].contains("outcome=cancelled"), "{log:#?}");
        let withdrawn = saying(&lines_about(&log, "permission=p3"), "permission withdrawn");
        let snapshot_field = format!("snapshot_updated_at={}", millis(withdrawn_at));
        assert!(withdrawn[0].contains(&snapshot_field), "{}", withdrawn[0]);
        assert!(
            withdrawn[0].contains("arrived_at=Some("),
            "{}",
            withdrawn[0]
        );
    }

    #[test]
    fn each_elicitation_logs_its_arrival_and_exactly_one_ending() {
        let log = logged(|| {
            let mut inner = opened();
            let mut out = Vec::new();
            Hub::permission_requested(&mut inner, "a1", question("q1"), &mut out);
            Hub::permission_requested(&mut inner, "a1", question("q2"), &mut out);
            Hub::permission_resolved(
                &mut inner,
                "a1",
                "q1",
                &json!({"behavior": "deny"}),
                &mut out,
            );
            let mut snapshot = agent("a1", "2099-01-01T00:00:00Z");
            snapshot.status = "running".into();
            Hub::upsert(&mut inner, snapshot, &mut out);
        });

        for (id, request, ending) in [
            ("a1/elicitation-1", "q1", "elicitation resolved"),
            ("a1/elicitation-2", "q2", "elicitation withdrawn"),
        ] {
            let lines = lines_about(&log, &format!("elicitation={id}"));
            let requested = saying(&lines, "elicitation requested");
            assert_eq!(requested.len(), 1, "{id}: {log:#?}");
            assert!(
                requested[0].contains(&format!("request={request}")),
                "{}",
                requested[0]
            );
            let ended = [
                saying(&lines, "elicitation resolved"),
                saying(&lines, "elicitation withdrawn"),
            ]
            .concat();
            assert_eq!(ended.len(), 1, "{id}: {log:#?}");
            assert!(ended[0].contains(ending), "{}", ended[0]);
        }
        assert!(
            log.iter()
                .all(|line| !line.contains("permission requested")),
            "a question is not logged as a permission: {log:#?}"
        );
    }

    #[test]
    fn a_home_image_resolves_under_paseos_home_rather_than_this_process() {
        const PASEO_HOME: &str = "/Users/demo/paseo-host";
        assert_ne!(std::env::var("HOME").ok().as_deref(), Some(PASEO_HOME));
        let host = Host {
            home: Some(PASEO_HOME.into()),
            ..Host::default()
        };
        let mut inner = Inner::default();
        let mut fold = Hub::fresh_fold(
            &mut inner,
            "a1".into(),
            None,
            &host,
            &agent("a1", "2026-10-08T08:00:00Z"),
        );
        fold.apply(
            &serde_json::from_value(
                json!({"type": "assistant_message", "text": "![shot](~/shot.png)"}),
            )
            .expect("item"),
            Some("t1"),
            1,
        );
        inner.transcripts.insert("a1".into(), fold);

        let under_paseos_home = Path::new(PASEO_HOME).join("shot.png");
        let uri =
            uniji_protocol::prompt::media_uri(&crate::media::media_id_for(&under_paseos_home));
        assert!(
            Hub::resolve(&inner, &uri, Some("a1")).is_ok(),
            "not linked at {uri}"
        );
    }

    fn with_agent_image(path: &Path) -> (Inner, String) {
        let mut transcript = Transcript::new("a1".into(), None);
        let markdown = format!("![Image](file://{})", path.display());
        transcript.apply(
            &serde_json::from_value(json!({"type": "assistant_message", "text": markdown}))
                .expect("item"),
            Some("t1"),
            1,
        );
        let mut inner = Inner::default();
        inner.transcripts.insert("a1".into(), transcript);
        (
            inner,
            uniji_protocol::prompt::media_uri(&crate::media::media_id_for(path)),
        )
    }

    fn fetch(
        inner: &Inner,
        uri: &str,
    ) -> Result<uniji_protocol::prompt::BlobResourceContents, RpcError> {
        Hub::fetched(uri, Hub::resolve(inner, uri, Some("a1"))?, None)
    }

    #[test]
    fn fetch_returns_a_linked_file_whole() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let path = dir.path().join("a.png");
        image::RgbImage::new(3, 2).save(&path).expect("writes");
        let (inner, uri) = with_agent_image(&path);

        let fetched = fetch(&inner, &uri).expect("fetched");

        let blob = data_encoding::BASE64
            .decode(fetched.blob.as_bytes())
            .expect("base64");
        assert_eq!(blob, std::fs::read(&path).expect("written"));
        assert_eq!(
            fetched.mime_type.as_ref().map(AsRef::as_ref),
            Some("image/png")
        );
        assert_eq!(fetched.uri, uri);
    }

    #[test]
    fn an_image_a_message_shows_resolves_only_in_its_session() {
        let (inner, uri) = with_agent_image(Path::new("/w/a.png"));

        for session in [None, Some("a2")] {
            let refused = Hub::resolve(&inner, &uri, session).err();
            assert_eq!(
                refused.map(|refused| refused.code),
                Some(error_code::RESOURCE_NOT_FOUND)
            );
        }
    }

    #[test]
    fn only_a_whole_fetch_is_held_to_max_size() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let path = dir.path().join("big.png");
        std::fs::File::create(&path)
            .and_then(|file| file.set_len(upload::MAX_UPLOAD + 1))
            .expect("a sparse file");
        let (inner, uri) = with_agent_image(&path);
        let source = || Hub::resolve(&inner, &uri, Some("a1")).expect("resolved");

        let whole = Hub::fetched(&uri, source(), None).expect_err("over the limit");
        let preview = Hub::fetched(
            &uri,
            source(),
            Some(PreviewSize {
                width: 64,
                height: 64,
            }),
        )
        .expect_err("not a decodable image");

        assert!(whole.message.contains("over the"), "{}", whole.message);
        assert!(!preview.message.contains("over the"), "{}", preview.message);
    }

    #[test]
    fn fetch_of_a_deleted_file_is_resource_not_found() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let (inner, uri) = with_agent_image(&dir.path().join("gone.png"));

        let refused = fetch(&inner, &uri).expect_err("gone");

        assert_eq!(
            refused.code,
            uniji_protocol::envelope::error_code::RESOURCE_NOT_FOUND
        );
    }

    #[test]
    fn fetch_refuses_a_uri_it_never_issued() {
        let refused = fetch(&Inner::default(), "file:///etc/passwd").expect_err("not ours");
        assert_eq!(
            refused.code,
            uniji_protocol::envelope::error_code::INVALID_PARAMS
        );
    }

    #[test]
    fn fetch_of_an_unknown_upload_or_media_is_resource_not_found() {
        for uri in [
            uniji_protocol::prompt::upload_uri("u9"),
            uniji_protocol::prompt::media_uri("m9"),
        ] {
            let refused = fetch(&Inner::default(), &uri).expect_err("not held");
            assert_eq!(
                refused.code,
                uniji_protocol::envelope::error_code::RESOURCE_NOT_FOUND
            );
        }
    }

    #[test]
    fn a_sent_image_id_never_repeats_across_restarts() {
        let prompt = [uniji_protocol::prompt::ContentBlock::Image(
            uniji_protocol::prompt::ImageContent::new("aGk=", "image/png"),
        )];
        let (before, _) = Hub::echo(&mut Kept::default(), &prompt, 1).expect("echoed");
        let (after, _) = Hub::echo(&mut Kept::default(), &prompt, 2).expect("echoed");
        assert_ne!(before.links[0].uri, after.links[0].uri);
    }

    #[test]
    fn a_prompts_images_are_kept_echoed_and_fetchable() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let path = dir.path().join("a.png");
        image::RgbImage::new(3, 2).save(&path).expect("writes");
        let png = std::fs::read(&path).expect("written");
        let upload = uniji_protocol::prompt::ResourceLink::new(
            "a.pdf",
            uniji_protocol::prompt::upload_uri("u1"),
        );
        let prompt = [
            uniji_protocol::prompt::ContentBlock::from("look"),
            uniji_protocol::prompt::ContentBlock::Image(uniji_protocol::prompt::ImageContent::new(
                data_encoding::BASE64.encode(&png),
                "image/png",
            )),
            uniji_protocol::prompt::ContentBlock::ResourceLink(upload.clone()),
        ];
        let mut inner = Inner::default();

        let (echo, images) = Hub::echo(&mut inner.kept, &prompt, 7).expect("echoed");
        inner.kept.keep("uniji-7-0", echo.clone(), images);

        assert_eq!(echo.text, "look");
        let image = &echo.links[0];
        assert_eq!(image.uri, uniji_protocol::prompt::media_uri("sent-7-0"));
        assert_eq!(image.name, "image-1.png");
        assert_eq!(
            image.mime_type.as_ref().map(AsRef::as_ref),
            Some("image/png")
        );
        assert_eq!(
            serde_json::to_value(image).expect("serialises")["_meta"],
            json!({"sh.uniji/media": {"width": 3, "height": 2}})
        );
        assert_eq!(echo.links[1], upload);
        let fetched = fetch(&inner, &image.uri).expect("fetched");
        assert_eq!(fetched.blob, data_encoding::BASE64.encode(&png));
    }

    #[test]
    fn fetch_reads_an_upload_from_paseos_path() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let path = dir.path().join("a.txt");
        std::fs::write(&path, "hi").expect("writes");
        let mut inner = Inner::default();
        inner.kept.keep_upload(
            "a1",
            "u1".into(),
            json!({"type": "uploaded_file", "id": "u1", "mimeType": "text/plain",
                "path": path.display().to_string()}),
        );

        let fetched = fetch(&inner, &uniji_protocol::prompt::upload_uri("u1")).expect("fetched");

        assert_eq!(fetched.blob, "aGk=");
        assert_eq!(
            fetched.mime_type.as_ref().map(AsRef::as_ref),
            Some("text/plain")
        );
    }

    const ATTACHMENT: &str = "/tmp/paseo-attachments-1/a.png";

    fn png(width: u32, height: u32) -> Vec<u8> {
        let mut png = Vec::new();
        image::RgbImage::new(width, height)
            .write_to(&mut std::io::Cursor::new(&mut png), image::ImageFormat::Png)
            .expect("encodes");
        png
    }

    /// A hub as the phone runs it, whose Paseo answers each file read with `read`.
    async fn embedded_hub(read: impl Fn(&Value) -> Vec<Value> + Send + 'static) -> Arc<Hub> {
        let (upstream, _) = crate::upstream::fake(move |request| {
            match request["type"].as_str().unwrap_or_default() {
                "fetch_agents_request" => {
                    vec![json!({"type": "fetch_agents_response", "payload": {
                        "entries": [], "pageInfo": {"hasMore": false},
                    }})]
                }
                "file_explorer_request" => read(request),
                _ => vec![json!({"type": "reply", "payload": {"entries": []}})],
            }
        });
        Hub::start_hosted(
            upstream,
            ServerInfo::default(),
            Host::default(),
            Kept::default(),
        )
        .await
        .expect("started")
    }

    fn refusing(error: &'static str) -> impl Fn(&Value) -> Vec<Value> + Send + 'static {
        move |_| vec![json!({"type": "file_explorer_response", "payload": {"error": error}})]
    }

    async fn holding_attachment(hub: &Hub) -> String {
        let (held, uri) = with_agent_image(Path::new(ATTACHMENT));
        let mut inner = hub.inner.lock().await;
        inner.transcripts = held.transcripts;
        uri
    }

    async fn embedded_fetch(hub: &Hub, uri: &str, preview: Option<PreviewSize>) -> Reply {
        hub.fetch(FetchFileRequest {
            agent: None,
            uri: uri.to_string(),
            session_id: Some("a1".into()),
            preview,
        })
        .await
    }

    fn blob_of(reply: Reply) -> (Vec<u8>, String) {
        let fetched: BlobResourceContents =
            serde_json::from_value(reply.expect("fetched")).expect("a blob");
        let bytes = data_encoding::BASE64
            .decode(fetched.blob.as_bytes())
            .expect("base64");
        (bytes, fetched.mime_type.expect("a mime type").to_string())
    }

    #[tokio::test]
    async fn an_embedded_fetch_reads_an_agent_linked_image_through_paseo() {
        let image = png(30, 20);
        let sent = image.clone();
        let hub = embedded_hub(move |request| {
            assert_eq!(request["path"], ATTACHMENT);
            crate::upstream::fake_file_read(request, "image/png", &sent)
        })
        .await;
        let uri = holding_attachment(&hub).await;

        let (whole, mime) = blob_of(embedded_fetch(&hub, &uri, None).await);
        assert_eq!((whole, mime.as_str()), (image, "image/png"));

        let preview = PreviewSize {
            width: 15,
            height: 15,
        };
        let (still, _) = blob_of(embedded_fetch(&hub, &uri, Some(preview)).await);
        assert_eq!(media::dimensions(&still), Some((15, 10)));
    }

    #[tokio::test]
    async fn an_embedded_fetch_reads_an_upload_through_paseo() {
        let hub = embedded_hub(|request| {
            assert_eq!(request["path"], "/t/paseo-attachments-2/a.txt");
            crate::upstream::fake_file_read(request, "text/plain", b"hi")
        })
        .await;
        hub.inner.lock().await.kept.keep_upload(
            "a1",
            "u1".into(),
            json!({"type": "uploaded_file", "id": "u1", "mimeType": "text/plain",
                "path": "/t/paseo-attachments-2/a.txt"}),
        );

        let (bytes, mime) =
            blob_of(embedded_fetch(&hub, &uniji_protocol::prompt::upload_uri("u1"), None).await);
        assert_eq!(
            (bytes.as_slice(), mime.as_str()),
            (&b"hi"[..], "text/plain")
        );
    }

    #[tokio::test]
    async fn an_embedded_hub_sizes_an_agent_linked_image_through_paseo() {
        let image = png(30, 20);
        let sent = image.clone();
        let hub = embedded_hub(move |request| {
            assert_eq!(request["path"], ATTACHMENT);
            crate::upstream::fake_file_read(request, "image/png", &sent)
        })
        .await;
        hub.inner
            .lock()
            .await
            .transcripts
            .insert("a1".into(), Transcript::new("a1".into(), None));
        let mut events = hub.events.subscribe();
        let (pushes, inbox) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(Arc::clone(&hub).pump(inbox));

        pushes
            .send(json!({"type": "agent_stream", "payload": {
                "agentId": "a1", "timestamp": "2026-10-19T00:00:00Z",
                "event": {"type": "timeline", "turnId": "t1", "item": {
                    "type": "assistant_message", "text": format!("![Image](file://{ATTACHMENT})"),
                }},
            }}))
            .expect("pushed");

        let update = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if let Ok((Event::TranscriptUpdate(update), _)) = events.recv().await {
                    return update;
                }
            }
        })
        .await
        .expect("an update");
        let link = &serde_json::to_value(&update.body).expect("JSON")["content"][0];
        assert_eq!(link["size"], image.len());
        assert_eq!(
            link["_meta"]["sh.uniji/media"],
            json!({"width": 30, "height": 20})
        );
    }

    #[tokio::test]
    async fn sizing_previewing_and_fetching_an_image_read_it_through_paseo_once() {
        let image = png(30, 20);
        let sent = image.clone();
        let reads = Arc::new(AtomicU64::new(0));
        let counted = Arc::clone(&reads);
        let hub = embedded_hub(move |request| {
            counted.fetch_add(1, Ordering::Relaxed);
            crate::upstream::fake_file_read(request, "image/png", &sent)
        })
        .await;
        let uri = holding_attachment(&hub).await;

        let facts = hub.read_media_facts(Path::new(ATTACHMENT)).await;
        assert_eq!(
            facts,
            Some((u64::try_from(image.len()).expect("fits"), Some((30, 20))))
        );
        let preview = PreviewSize {
            width: 15,
            height: 15,
        };
        let (still, _) = blob_of(embedded_fetch(&hub, &uri, Some(preview)).await);
        assert_eq!(media::dimensions(&still), Some((15, 10)));
        let (whole, _) = blob_of(embedded_fetch(&hub, &uri, None).await);
        assert_eq!(whole, image);

        assert_eq!(reads.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn opening_a_session_again_reads_its_images_through_paseo_afresh() {
        let image = png(30, 20);
        let reads = Arc::new(AtomicU64::new(0));
        let counted = Arc::clone(&reads);
        let answer = paseo(
            vec![paseo_agent("a1", "claude")],
            &Arc::new(std::sync::Mutex::new(Vec::new())),
        );
        let (upstream, _) = crate::upstream::fake(move |request| {
            if request["type"] == "file_explorer_request" {
                counted.fetch_add(1, Ordering::Relaxed);
                return crate::upstream::fake_file_read(request, "image/png", &image);
            }
            answer(request)
        });
        let hub = Hub::start_hosted(
            upstream,
            ServerInfo::default(),
            Host::default(),
            Kept::default(),
        )
        .await
        .expect("started");
        let uri = holding_attachment(&hub).await;

        hub.open_session(open_params(), &SnapshotHold::none())
            .await
            .expect("opened");
        blob_of(embedded_fetch(&hub, &uri, None).await);
        blob_of(embedded_fetch(&hub, &uri, None).await);
        assert_eq!(reads.load(Ordering::Relaxed), 1);

        hub.open_session(open_params(), &SnapshotHold::none())
            .await
            .expect("reopened");
        blob_of(embedded_fetch(&hub, &uri, None).await);
        assert_eq!(reads.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn a_file_paseo_reports_missing_is_resource_not_found() {
        let hub = embedded_hub(refusing(
            "ENOENT: no such file or directory, open '/tmp/paseo-attachments-1/a.png'",
        ))
        .await;
        let uri = holding_attachment(&hub).await;

        let refused = embedded_fetch(&hub, &uri, None).await.expect_err("missing");
        assert_eq!(
            refused.code,
            uniji_protocol::envelope::error_code::RESOURCE_NOT_FOUND
        );
    }

    #[test]
    fn a_paseo_failure_is_agent_failed_and_a_lost_connection_unreachable() {
        let refused = upstream_failure(&anyhow::Error::new(Refused {
            kind: "refused",
            message: "no such agent".into(),
        }));
        assert_eq!(
            refused.code,
            uniji_protocol::envelope::error_code::AGENT_UNAVAILABLE
        );
        assert_eq!(refused.reason(), Some("agentFailed"));
        assert_eq!(
            refused.data.expect("data")["detail"],
            json!("no such agent")
        );

        let lost = upstream_failure(&anyhow::anyhow!("the connection closed"));
        assert_eq!(
            lost.code,
            uniji_protocol::envelope::error_code::AGENT_UNAVAILABLE
        );
        assert_eq!(lost.reason(), Some("unreachable"));
    }

    #[tokio::test(start_paused = true)]
    async fn an_answer_paseo_never_confirms_is_unanswered_and_stays_pending() {
        let hub = embedded_hub(|_| Vec::new()).await;
        *hub.inner.lock().await = asked();

        let failed = hub
            .respond_elicitation(answer("a1/elicitation-1", json!({"q1": "SQLite"})))
            .await
            .expect_err("never confirmed");

        assert_eq!(
            failed.code,
            uniji_protocol::envelope::error_code::AGENT_UNAVAILABLE
        );
        assert_eq!(failed.reason(), Some("unanswered"));
        let inner = hub.inner.lock().await;
        assert_eq!(Hub::pending_elicitations(&inner, "a1").len(), 1);
    }

    fn asked_permission() -> Inner {
        let mut inner = opened();
        Hub::permission_requested(&mut inner, "a1", request(), &mut Vec::new());
        inner
    }

    fn allowing(option_id: &str) -> RespondPermissionRequest {
        serde_json::from_value(json!({
            "permissionId": "a1/permission-1",
            "outcome": {"outcome": "selected", "optionId": option_id},
        }))
        .expect("a respond")
    }

    #[tokio::test(start_paused = true)]
    async fn a_permission_answer_paseo_never_confirms_is_unanswered_and_stays_pending() {
        let hub = embedded_hub(|_| Vec::new()).await;
        *hub.inner.lock().await = asked_permission();

        let failed = hub
            .respond_permission(allowing("allow"))
            .await
            .expect_err("never confirmed");

        assert_eq!(
            failed.code,
            uniji_protocol::envelope::error_code::AGENT_UNAVAILABLE
        );
        assert_eq!(failed.reason(), Some("unanswered"));
        let inner = hub.inner.lock().await;
        assert!(inner.permissions["permission-1"].answering.is_none());
    }

    fn begin_permission(inner: &mut Inner) -> oneshot::Receiver<PermissionSettled> {
        match Hub::begin_permission_or_wait(inner, "a1/permission-1", "allow") {
            Ok(PermissionBegun::Sent(sent)) => sent.confirmed,
            _ => panic!("the first answer is sent"),
        }
    }

    #[test]
    fn a_permission_resolves_once_paseo_confirms_the_answer() {
        let mut inner = asked_permission();
        let mut confirmed = begin_permission(&mut inner);
        assert!(inner.permissions.contains_key("permission-1"));

        let mut out = Vec::new();
        Hub::permission_resolved(
            &mut inner,
            "a1",
            "permission-1",
            &json!({"behavior": "allow"}),
            &mut out,
        );

        assert_eq!(confirmed.try_recv(), Ok(PermissionSettled::Accepted));
        let kinds: Vec<&str> = out
            .iter()
            .filter_map(|(event, _)| match event {
                Event::PermissionResolved(_) => Some("resolved"),
                Event::TranscriptUpdate(_) => Some("patch"),
                _ => None,
            })
            .collect();
        assert_eq!(kinds, ["resolved", "patch"]);
        let late = Hub::begin_permission_or_wait(&mut inner, "a1/permission-1", "deny")
            .err()
            .expect("answered");
        assert_eq!(
            late.code,
            uniji_protocol::envelope::error_code::UNKNOWN_PERMISSION
        );
        assert_eq!(
            late.data,
            Some(json!({"outcome": {"outcome": "selected", "optionId": "allow"}}))
        );
    }

    #[test]
    fn a_permission_another_client_answered_first_is_lost_to_the_answer_in_flight() {
        let mut inner = asked_permission();
        let mut confirmed = begin_permission(&mut inner);

        Hub::permission_resolved(
            &mut inner,
            "a1",
            "permission-1",
            &json!({"behavior": "deny"}),
            &mut Vec::new(),
        );

        assert_eq!(
            confirmed.try_recv(),
            Ok(PermissionSettled::AnsweredElsewhere)
        );
        assert_eq!(
            inner.outcomes.of("a1/permission-1"),
            Some(&uniji_server::permission::selected("deny"))
        );
    }

    #[test]
    fn a_permission_answer_paseo_refuses_leaves_it_answerable() {
        let mut inner = asked_permission();
        let mut confirmed = begin_permission(&mut inner);
        let Ok(PermissionBegun::InFlight(InFlight {
            refused: waiting, ..
        })) = Hub::begin_permission_or_wait(&mut inner, "a1/permission-1", "deny")
        else {
            panic!("the second answer waits behind the first");
        };

        Hub::answer_rejected(&mut inner, "permission-1", "The active Codex turn changed");

        assert_eq!(
            confirmed.try_recv(),
            Ok(PermissionSettled::Refused(
                "The active Codex turn changed".into()
            ))
        );
        assert_eq!(waiting.has_changed().ok(), Some(true));
        begin_permission(&mut inner);
    }

    #[test]
    fn giving_up_on_an_answer_leaves_a_later_one_in_flight() {
        let mut inner = asked_permission();
        let Ok(PermissionBegun::Sent(first)) =
            Hub::begin_permission_or_wait(&mut inner, "a1/permission-1", "allow")
        else {
            panic!("the first answer is sent");
        };
        Hub::answer_rejected(&mut inner, "permission-1", "refused");
        let Ok(PermissionBegun::Sent(mut second)) =
            Hub::begin_permission_or_wait(&mut inner, "a1/permission-1", "deny")
        else {
            panic!("the second answer is sent");
        };

        Hub::abandon_answer(&mut inner, "permission-1", first.attempt);
        assert!(inner.permissions["permission-1"].answering.is_some());
        assert_eq!(
            second.confirmed.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        );

        Hub::abandon_answer(&mut inner, "permission-1", second.attempt);
        assert!(inner.permissions["permission-1"].answering.is_none());
        assert_eq!(
            second.confirmed.try_recv(),
            Err(oneshot::error::TryRecvError::Closed),
            "told nothing came, not that it was refused"
        );
    }

    #[test]
    fn giving_up_on_a_question_leaves_a_later_answer_in_flight() {
        let mut inner = asked();
        let params = answer("a1/elicitation-1", json!({"q1": "SQLite"}));
        let first = Hub::begin_answer(&mut inner, &params).expect("valid");
        Hub::answer_rejected(&mut inner, "permission-q", "refused");
        let second = Hub::begin_answer(&mut inner, &params).expect("valid");

        Hub::abandon_answer(&mut inner, "permission-q", first.attempt);
        assert!(inner.elicitations["a1/elicitation-1"].answering.is_some());
        Hub::abandon_answer(&mut inner, "permission-q", second.attempt);
        assert!(inner.elicitations["a1/elicitation-1"].answering.is_none());
    }

    /// Paseo's snapshot can omit a request before the resolution it buffered arrives.
    #[test]
    fn a_snapshot_does_not_withdraw_a_permission_being_answered() {
        let mut inner = Inner::default();
        listed(&mut inner, "a1");
        Hub::permission_requested(&mut inner, "a1", request(), &mut Vec::new());
        let mut confirmed = begin_permission(&mut inner);
        let mut snapshot = agent("a1", "2099-01-01T00:00:00Z");
        snapshot.status = "running".into();
        Hub::upsert(&mut inner, snapshot, &mut Vec::new());

        assert!(inner.permissions.contains_key("permission-1"));
        assert!(confirmed.try_recv().is_err(), "not settled yet");
    }

    #[tokio::test]
    async fn an_embedded_translator_has_no_default_cwd() {
        let hub = embedded_hub(refusing("unused")).await;

        let refused = hub
            .new_session(NewSessionRequest::default())
            .await
            .expect_err("no cwd to default to");

        assert_eq!(refused.reason(), Some("noDefault"));
        assert_eq!(refused.data.expect("data")["what"], "cwd");
    }

    #[tokio::test]
    async fn any_other_paseo_refusal_is_not_resource_not_found() {
        for (error, code) in [
            (
                upstream::TOO_LARGE,
                uniji_protocol::envelope::error_code::INVALID_PARAMS,
            ),
            (
                "Access outside of workspace is not allowed",
                uniji_protocol::envelope::error_code::AGENT_UNAVAILABLE,
            ),
        ] {
            let hub = embedded_hub(refusing(error)).await;
            let uri = holding_attachment(&hub).await;

            let refused = embedded_fetch(&hub, &uri, None).await.expect_err(error);
            assert_eq!(refused.code, code, "{error}");
        }
    }

    fn using(id: &str, updated_at: &str, last_usage: &Value) -> AgentSnapshot {
        serde_json::from_value(json!({
            "id": id, "provider": "claude", "cwd": "/w", "createdAt": "2026-09-28T14:00:00Z",
            "updatedAt": updated_at, "status": "idle", "lastUsage": last_usage,
        }))
        .expect("agent")
    }

    fn usage_pushes(out: &[Emitted]) -> Vec<SessionUsage> {
        out.iter()
            .filter_map(|(event, _)| match event {
                Event::SessionUsageChanged(changed) => Some(changed.usage.clone()),
                _ => None,
            })
            .collect()
    }

    const NO_PUSH: [SessionUsage; 0] = [];

    fn reading(used: u64, size: u64, at: &str) -> SessionUsage {
        SessionUsage {
            used,
            size,
            measured_at: millis(at),
            cost: None,
        }
    }

    fn watched(id: &str) -> Inner {
        let mut inner = Inner::default();
        inner
            .transcripts
            .insert(id.into(), Transcript::new(id.into(), None));
        inner
    }

    const MID_TURN: &str = r#"{"contextWindowMaxTokens":1000000,"contextWindowUsedTokens":124452}"#;
    const IDLE: &str = r#"{"inputTokens":18,"cachedInputTokens":712211,"outputTokens":3487,
        "totalCostUsd":0.905,"contextWindowMaxTokens":1000000,"contextWindowUsedTokens":83769}"#;

    fn parsed(raw: &str) -> Value {
        serde_json::from_str(raw).expect("json")
    }

    #[test]
    fn a_reading_is_kept_across_a_snapshot_with_none() {
        let mut inner = watched("a1");
        let mut out = Vec::new();
        Hub::upsert(
            &mut inner,
            using("a1", "2026-09-28T14:01:00Z", &parsed(MID_TURN)),
            &mut out,
        );
        Hub::upsert(
            &mut inner,
            using("a1", "2026-09-28T14:02:00Z", &parsed(IDLE)),
            &mut out,
        );
        let mut after = Vec::new();
        Hub::upsert(&mut inner, agent("a1", "2026-09-28T14:03:00Z"), &mut after);

        assert_eq!(
            usage_pushes(&out),
            [
                reading(124_452, 1_000_000, "2026-09-28T14:01:00Z"),
                reading(83_769, 1_000_000, "2026-09-28T14:02:00Z"),
            ]
        );
        assert_eq!(usage_pushes(&after), NO_PUSH);
        assert_eq!(
            inner.summaries["a1"].uniji.usage,
            Some(reading(83_769, 1_000_000, "2026-09-28T14:02:00Z"))
        );
    }

    #[test]
    fn an_unchanged_reading_is_not_pushed() {
        let mut inner = watched("a1");
        Hub::upsert(
            &mut inner,
            using("a1", "2026-09-28T14:02:00Z", &parsed(IDLE)),
            &mut Vec::new(),
        );
        let mut out = Vec::new();
        Hub::upsert(
            &mut inner,
            using("a1", "2026-09-28T14:02:00Z", &parsed(IDLE)),
            &mut out,
        );

        assert_eq!(out.len(), 0, "nothing moved: {out:?}");
        assert_eq!(
            inner.summaries["a1"].uniji.usage,
            Some(reading(83_769, 1_000_000, "2026-09-28T14:02:00Z"))
        );
    }

    #[test]
    fn a_later_snapshot_with_the_same_reading_keeps_its_time() {
        let mut inner = watched("a1");
        Hub::upsert(
            &mut inner,
            using("a1", "2026-09-28T14:02:00Z", &parsed(IDLE)),
            &mut Vec::new(),
        );
        let mut out = Vec::new();
        Hub::upsert(
            &mut inner,
            using("a1", "2026-09-28T14:04:00Z", &parsed(IDLE)),
            &mut out,
        );

        assert_eq!(usage_pushes(&out), NO_PUSH);
        assert_eq!(
            changed_rows(&out)[0].uniji.usage,
            Some(reading(83_769, 1_000_000, "2026-09-28T14:02:00Z"))
        );
    }

    #[test]
    fn a_reading_needs_a_window() {
        for last_usage in [
            json!({"contextWindowUsedTokens": 5, "contextWindowMaxTokens": 0}),
            json!({"contextWindowUsedTokens": 5}),
            json!({"contextWindowUsedTokens": -1, "contextWindowMaxTokens": 10}),
        ] {
            let mut inner = watched("a1");
            let mut out = Vec::new();
            Hub::upsert(
                &mut inner,
                using("a1", "2026-09-28T14:01:00Z", &last_usage),
                &mut out,
            );
            assert_eq!(inner.summaries["a1"].uniji.usage, None, "{last_usage}");
            assert_eq!(usage_pushes(&out), NO_PUSH, "{last_usage}");
        }
    }

    #[test]
    fn an_odd_last_usage_costs_the_reading_not_the_agent() {
        for last_usage in [
            json!("garbage"),
            json!({"contextWindowUsedTokens": 83_769.5, "contextWindowMaxTokens": 1_000_000}),
        ] {
            let mut inner = watched("a1");
            Hub::upsert(
                &mut inner,
                using("a1", "2026-09-28T14:01:00Z", &last_usage),
                &mut Vec::new(),
            );
            assert_eq!(inner.summaries["a1"].uniji.usage, None, "{last_usage}");
        }
    }

    #[test]
    fn a_removed_agent_forgets_its_reading() {
        let mut inner = watched("a1");
        Hub::upsert(
            &mut inner,
            using("a1", "2026-09-28T14:01:00Z", &parsed(IDLE)),
            &mut Vec::new(),
        );
        Hub::remove(&mut inner, "a1", &mut Vec::new());
        Hub::upsert(
            &mut inner,
            agent("a1", "2026-09-28T14:02:00Z"),
            &mut Vec::new(),
        );

        assert_eq!(inner.summaries["a1"].uniji.usage, None);
    }

    #[test]
    fn a_reading_is_pushed_for_an_unopened_session_too() {
        let mut inner = Inner::default();
        let mut out = Vec::new();
        Hub::upsert(
            &mut inner,
            using("a1", "2026-09-28T14:01:00Z", &parsed(IDLE)),
            &mut out,
        );

        assert_eq!(
            usage_pushes(&out),
            [reading(83_769, 1_000_000, "2026-09-28T14:01:00Z")]
        );
        assert_eq!(
            changed_rows(&out)[0].uniji.usage,
            Some(reading(83_769, 1_000_000, "2026-09-28T14:01:00Z"))
        );
    }

    const USAGE: ServerInfo = ServerInfo {
        features: crate::upstream::Features {
            usage_sources: true,
            fork_context: false,
            fork_context_cursor: false,
        },
        version: None,
        hostname: None,
    };

    type Reports = Arc<std::sync::Mutex<Vec<Value>>>;

    fn usage_report(id: &str, used_pct: f64) -> Value {
        let (source, _) = id.split_once(':').expect("source:key");
        json!({
            "id": id,
            "account": {},
            "fetchedAt": "2026-10-07T08:00:00.000Z",
            "sourceId": source,
            "sourceLabel": source,
            "report": {"status": "available", "windows": [
                {"id": "weekly", "label": "Weekly", "usedPct": used_pct, "tone": "ok"},
            ]},
        })
    }

    /// Paseo with `agents` listed, answering every usage read with `reports`
    /// as one `.update` frame each and a closing `.response`.
    fn paseo(agents: Vec<Value>, reports: &Reports) -> impl Fn(&Value) -> Vec<Value> + use<> {
        let reports = Arc::clone(reports);
        move |request| match request["type"].as_str().unwrap_or_default() {
            "fetch_agents_request" => vec![json!({"type": "fetch_agents_response", "payload": {
                "entries": agents.iter().map(|agent| json!({"agent": agent})).collect::<Vec<_>>(),
                "pageInfo": {"hasMore": false},
            }})],
            USAGE_REPORTS => {
                let mut frames: Vec<Value> = reports
                    .lock()
                    .expect("unpoisoned")
                    .iter()
                    .map(|report| json!({"type": "usage.list_reports.update", "payload": {"report": report}}))
                    .collect();
                frames.push(json!({"type": USAGE_REPORTS_END, "payload": {"error": null}}));
                frames
            }
            _ => vec![json!({"type": "reply", "payload": {"entries": []}})],
        }
    }

    fn paseo_agent(id: &str, provider: &str) -> Value {
        json!({
            "id": id, "provider": provider, "cwd": "/tmp", "status": "idle",
            "createdAt": "2026-10-07T08:00:00Z", "updatedAt": "2026-10-07T08:00:00Z",
        })
    }

    fn account_events(events: &[Event]) -> Vec<(&'static str, String, Option<f64>)> {
        events
            .iter()
            .filter_map(|event| match event {
                Event::AccountChanged(params) => {
                    let used = match &params.account.report {
                        uniji_protocol::account::AccountReport::Available { windows, .. } => {
                            windows[0].used_pct
                        }
                        _ => None,
                    };
                    Some(("update", params.account.account_id.clone(), used))
                }
                Event::AccountRemoved(params) => Some(("removed", params.account_id.clone(), None)),
                _ => None,
            })
            .collect()
    }

    fn drained(events: &mut broadcast::Receiver<Emitted>) -> Vec<Event> {
        std::iter::from_fn(|| events.try_recv().ok().map(|(event, _)| event)).collect()
    }

    #[tokio::test]
    async fn accounts_read_before_a_client_connects_are_listed_at_the_last_change() {
        let reports: Reports = Arc::new(std::sync::Mutex::new(vec![
            usage_report("claude:a", 31.0),
            usage_report("codex:b", 12.0),
        ]));
        let (upstream, _) = crate::upstream::fake(paseo(Vec::new(), &reports));
        let hub = Hub::start(upstream, USAGE).await.expect("started");

        hub.refresh_accounts().await;
        let listed = hub.list_accounts(&SnapshotHold::none()).await;

        assert_eq!(ids(&listed), ["claude:a", "codex:b"]);
        assert_eq!(listed.seq, 2);
    }

    fn ids(listed: &AccountListResponse) -> Vec<&str> {
        listed
            .accounts
            .iter()
            .map(|account| account.account_id.as_str())
            .collect()
    }

    #[tokio::test]
    async fn an_unchanged_read_pushes_nothing_and_a_dropped_report_is_removed() {
        let reports: Reports = Arc::new(std::sync::Mutex::new(vec![
            usage_report("claude:a", 31.0),
            usage_report("codex:b", 12.0),
        ]));
        let (upstream, _) = crate::upstream::fake(paseo(Vec::new(), &reports));
        let hub = Hub::start(upstream, USAGE).await.expect("started");
        hub.refresh_accounts().await;
        let mut events = hub.events.subscribe();

        hub.refresh_accounts().await;
        assert_eq!(account_events(&drained(&mut events)), []);

        reports.lock().expect("unpoisoned")[0] = usage_report("claude:a", 40.0);
        reports.lock().expect("unpoisoned").pop();
        hub.refresh_accounts().await;
        assert_eq!(
            account_events(&drained(&mut events)),
            [
                ("removed", "codex:b".into(), None),
                ("update", "claude:a".into(), Some(40.0)),
            ]
        );
    }

    #[tokio::test]
    async fn a_read_with_an_undecodable_report_removes_nothing() {
        let reports: Reports = Arc::new(std::sync::Mutex::new(vec![
            usage_report("claude:a", 31.0),
            usage_report("codex:b", 12.0),
        ]));
        let (upstream, _) = crate::upstream::fake(paseo(Vec::new(), &reports));
        let hub = Hub::start(upstream, USAGE).await.expect("started");
        hub.refresh_accounts().await;
        let mut events = hub.events.subscribe();

        reports.lock().expect("unpoisoned")[1] = json!({"id": "codex:b"});
        hub.refresh_accounts().await;

        assert_eq!(account_events(&drained(&mut events)), []);
        let listed = hub.list_accounts(&SnapshotHold::none()).await;
        assert_eq!(ids(&listed), ["claude:a", "codex:b"]);
    }

    #[tokio::test]
    async fn a_session_on_a_removed_account_is_pushed_without_it() {
        let reports: Reports =
            Arc::new(std::sync::Mutex::new(vec![usage_report("claude:a", 31.0)]));
        let (upstream, _) =
            crate::upstream::fake(paseo(vec![paseo_agent("a1", "claude")], &reports));
        let hub = Hub::start(upstream, USAGE).await.expect("started");
        tokio::time::timeout(Duration::from_secs(5), async {
            while hub.inner.lock().await.summaries["a1"]
                .uniji
                .account
                .is_none()
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("resolved");
        let mut events = hub.events.subscribe();

        reports.lock().expect("unpoisoned").clear();
        hub.refresh_accounts().await;

        let pushed = drained(&mut events);
        assert_eq!(
            account_events(&pushed),
            [("removed", "claude:a".into(), None)]
        );
        let rows: Vec<Option<String>> = pushed
            .iter()
            .filter_map(|event| match event {
                Event::SessionChanged(params) => Some(params.session.uniji.account.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(rows, [None]);
        assert!(!hub.inner.lock().await.session_accounts.contains_key("a1"));
    }

    #[tokio::test]
    async fn accounts_are_read_only_once_a_client_connects() {
        let reports: Reports =
            Arc::new(std::sync::Mutex::new(vec![usage_report("claude:a", 31.0)]));
        let (upstream, requested) = crate::upstream::fake(paseo(Vec::new(), &reports));
        let hub = Hub::start(upstream, USAGE).await.expect("started");
        let read = || {
            requested
                .lock()
                .expect("unpoisoned")
                .iter()
                .filter(|kind| *kind == USAGE_REPORTS)
                .count()
        };

        tokio::spawn(Arc::clone(&hub).read_accounts());
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(read(), 0);

        let _client = hub.connected();
        tokio::time::timeout(Duration::from_secs(5), async {
            while read() == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("read once a client connected");
    }

    #[tokio::test]
    async fn a_sessions_account_is_resolved_and_pushed_as_a_session_change() {
        let reports: Reports =
            Arc::new(std::sync::Mutex::new(vec![usage_report("claude:a", 31.0)]));
        let (upstream, _) =
            crate::upstream::fake(paseo(vec![paseo_agent("a1", "claude")], &reports));
        let hub = Hub::start(upstream, USAGE).await.expect("started");

        let account = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some(account) = hub.inner.lock().await.summaries["a1"].uniji.account.clone()
                {
                    return account;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("resolved");

        assert_eq!(account, "claude:a");
        let listed = hub.list_accounts(&SnapshotHold::none()).await;
        assert_eq!(ids(&listed), ["claude:a"]);
    }

    async fn hub_with_agent(
        status: &str,
        pending: Value,
    ) -> (Arc<Hub>, Arc<std::sync::Mutex<Vec<String>>>) {
        let mut agent = paseo_agent("a1", "claude");
        agent["status"] = json!(status);
        agent["pendingPermissions"] = pending;
        let reports: Reports = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (upstream, requested) = crate::upstream::fake(paseo(vec![agent], &reports));
        let hub = Hub::start(upstream, ServerInfo::default())
            .await
            .expect("started");
        (hub, requested)
    }

    fn steer_params() -> PromptRequest {
        PromptRequest::text("a1", "and the tests").steering()
    }

    fn message_id_of(reply: Reply) -> String {
        serde_json::from_value::<uniji_protocol::prompt::PromptResponse>(reply.expect("steered"))
            .expect("a prompt result")
            .message_id
            .to_string()
    }

    fn sent(requested: &std::sync::Mutex<Vec<String>>, kind: &str) -> bool {
        requested
            .lock()
            .expect("unpoisoned")
            .iter()
            .any(|sent| sent == kind)
    }

    /// No fold, so nothing reads where Paseo recorded the message.
    #[tokio::test]
    async fn a_steer_on_a_session_no_client_opened_is_answered_with_the_id_it_was_sent_under() {
        for (status, pending) in [
            ("running", json!([])),
            (
                "running",
                json!([{"id": "permission-1", "provider": "claude", "name": "Bash", "kind": "tool"}]),
            ),
        ] {
            let (hub, _) = hub_with_agent(status, pending).await;
            assert_ne!(message_id_of(hub.steer(steer_params()).await), "");
        }
    }

    type Listed = Arc<std::sync::Mutex<Value>>;

    fn compact() -> Value {
        json!({"name": "compact", "description": "Summarise", "argumentHint": "focus on"})
    }

    async fn hub_listing(listed: &Listed) -> (Arc<Hub>, Arc<std::sync::Mutex<Vec<String>>>) {
        hub_listing_for(listed, paseo_agent("a1", "claude")).await
    }

    /// Paseo with `agent` listed and a ready `claude` provider that creates `n1`.
    async fn hub_listing_for(
        listed: &Listed,
        agent: Value,
    ) -> (Arc<Hub>, Arc<std::sync::Mutex<Vec<String>>>) {
        hub_listing_kept(listed, agent, Kept::default()).await
    }

    async fn hub_listing_kept(
        listed: &Listed,
        agent: Value,
        kept: Kept,
    ) -> (Arc<Hub>, Arc<std::sync::Mutex<Vec<String>>>) {
        let reports: Reports = Arc::new(std::sync::Mutex::new(Vec::new()));
        let answer = paseo(vec![agent], &reports);
        let listed = Arc::clone(listed);
        let (upstream, requested) = crate::upstream::fake(move |request| {
            match request["type"].as_str().unwrap_or_default() {
                "list_commands_request" => {
                    let mut payload = listed.lock().expect("unpoisoned").clone();
                    payload["agentId"] = request["agentId"].clone();
                    vec![json!({"type": "list_commands_response", "payload": payload})]
                }
                "get_providers_snapshot_request" => vec![json!({"type": "reply", "payload": {
                    "entries": [{"provider": "claude", "status": "ready"}],
                }})],
                "create_agent_request" => vec![json!({"type": "reply", "payload": {
                    "agent": paseo_agent("n1", "claude"),
                }})],
                _ => answer(request),
            }
        });
        let hub = Hub::start_hosted(upstream, ServerInfo::default(), Host::local(), kept)
            .await
            .expect("started");
        (hub, requested)
    }

    fn open_params() -> OpenSessionRequest {
        serde_json::from_value(json!({"sessionId": "a1"})).expect("open params")
    }

    #[tokio::test]
    async fn opening_a_session_does_not_log_its_pending_permission_as_arriving_again() {
        let (captured, _guard) = Captured::start();
        let (hub, _) = hub_with_agent(
            "running",
            json!([{"id": "permission-1", "provider": "claude", "name": "Bash", "kind": "tool"}]),
        )
        .await;

        hub.open_session(open_params(), &SnapshotHold::none())
            .await
            .expect("opened");

        let log = captured.lines();
        let raised = saying(
            &lines_about(&log, "permission=permission-1"),
            "permission requested",
        );
        assert_eq!(raised.len(), 1, "{log:#?}");
    }

    fn commands_in(reply: &Value) -> Value {
        reply["availableCommands"].clone()
    }

    #[tokio::test]
    async fn a_session_call_carries_the_commands_paseo_lists() {
        let listed: Listed = Arc::new(std::sync::Mutex::new(
            json!({"commands": [compact(), {"name": "clear", "description": "Reset", "argumentHint": ""}], "error": null}),
        ));
        let (hub, _) = hub_listing(&listed).await;

        let opened = hub
            .open_session(open_params(), &SnapshotHold::none())
            .await
            .expect("opened");
        let resumed = hub
            .resume(ResumeSessionRequest {
                system_prompt: None,
                mcp_servers: None,
                additional_directories: None,
                session_id: "a1".to_string(),
                replay_from: None,
                config_options: Vec::new(),
            })
            .await
            .expect("resumed");

        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(commands_in(&opened));
        assert_eq!(commands_in(&resumed), commands_in(&opened));
    }

    fn listed_requests(requested: &std::sync::Mutex<Vec<String>>) -> usize {
        requested
            .lock()
            .expect("unpoisoned")
            .iter()
            .filter(|kind| *kind == "list_commands_request")
            .count()
    }

    #[tokio::test]
    async fn opening_a_closed_session_lists_nothing_and_returns_the_kept_list() {
        let listed: Listed = Arc::new(std::sync::Mutex::new(
            json!({"commands": [compact()], "error": null}),
        ));
        let mut closed = paseo_agent("a1", "claude");
        closed["status"] = json!("closed");
        let (hub, requested) = hub_listing_for(&listed, closed).await;

        let opened = hub
            .open_session(open_params(), &SnapshotHold::none())
            .await
            .expect("opened");
        assert_eq!(
            commands_in(&opened),
            Value::Null,
            "nothing kept, nothing sent"
        );

        hub.inner.lock().await.commands.insert(
            "a1".to_string(),
            (
                1,
                vec![v2::AvailableCommand::Command(v2::Command::new(
                    "review", "Review",
                ))],
            ),
        );
        let reopened = hub
            .open_session(open_params(), &SnapshotHold::none())
            .await
            .expect("reopened");

        assert_eq!(commands_in(&reopened)[0]["name"], "review");
        assert_eq!(listed_requests(&requested), 0);
    }

    #[tokio::test]
    async fn opening_a_loaded_session_still_lists() {
        let listed: Listed = Arc::new(std::sync::Mutex::new(
            json!({"commands": [compact()], "error": null}),
        ));
        let (hub, requested) = hub_listing(&listed).await;

        let opened = hub
            .open_session(open_params(), &SnapshotHold::none())
            .await
            .expect("opened");

        assert_eq!(commands_in(&opened)[0]["name"], "compact");
        assert_eq!(listed_requests(&requested), 1);
    }

    #[tokio::test]
    async fn a_new_session_carries_the_commands_paseo_lists() {
        let listed: Listed = Arc::new(std::sync::Mutex::new(
            json!({"commands": [compact()], "error": null}),
        ));
        let (hub, requested) = hub_listing(&listed).await;

        let created = hub
            .new_session(NewSessionRequest::default())
            .await
            .expect("created");

        assert_eq!(created["sessionId"], "n1");
        assert_eq!(commands_in(&created)[0]["name"], "compact");
        assert!(sent(&requested, "create_agent_request"));
    }

    /// Paseo with a ready `claude` listing `opus` and `sonnet`, silent on each
    /// of `stalled`, whose create of `n1` is answered by `create`.
    async fn hub_cataloguing(
        stalled: &'static [&'static str],
        patient: bool,
        create: impl Fn(&Value) -> Vec<Value> + Send + 'static,
    ) -> (Arc<Hub>, Arc<std::sync::Mutex<Vec<Value>>>) {
        let answer = paseo(Vec::new(), &Arc::new(std::sync::Mutex::new(Vec::new())));
        let creates = Arc::new(std::sync::Mutex::new(Vec::new()));
        let kept = Arc::clone(&creates);
        let answering = move |request: &Value| {
            let kind = request["type"].as_str().unwrap_or_default();
            if stalled.contains(&kind) {
                return Vec::new();
            }
            match kind {
                "get_providers_snapshot_request" => vec![json!({"type": "reply", "payload": {
                    "entries": [{"provider": "claude", "status": "ready", "defaultModeId": "plan"}],
                }})],
                "list_provider_models_request" => {
                    vec![json!({"type": "reply", "payload": {"models": [
                        {"id": "opus", "label": "Opus", "isDefault": true},
                        {"id": "sonnet", "label": "Sonnet"},
                    ]}})]
                }
                "list_provider_modes_request" => vec![json!({"type": "reply", "payload": {
                    "modes": [{"id": "default", "label": "Default"}, {"id": "plan", "label": "Plan"}],
                }})],
                "list_provider_features_request" => vec![json!({"type": "reply", "payload": {
                    "features": [{"type": "toggle", "id": "fast_mode", "label": "Fast", "value": false}],
                }})],
                "create_agent_request" => {
                    kept.lock().expect("unpoisoned").push(request.clone());
                    create(request)
                }
                _ => answer(request),
            }
        };
        let (upstream, _) = if patient {
            crate::upstream::fake_patient(answering)
        } else {
            crate::upstream::fake(answering)
        };
        let hub = Hub::start(upstream, ServerInfo::default())
            .await
            .expect("started");
        (hub, creates)
    }

    fn creates_n1(_: &Value) -> Vec<Value> {
        vec![json!({"type": "reply", "payload": {"agent": paseo_agent("n1", "claude")}})]
    }

    fn current_of(reply: &Value, id: &str) -> Option<String> {
        reply["configOptions"]
            .as_array()?
            .iter()
            .find(|option| option["configId"] == id)
            .and_then(|option| option["currentValue"].as_str())
            .map(String::from)
    }

    fn on_sonnet() -> Vec<InitialSessionConfigOption> {
        serde_json::from_value(json!([{"configId": "model", "type": "id", "value": "sonnet"}]))
            .expect("starting values")
    }

    #[tokio::test(start_paused = true)]
    async fn a_preview_offers_what_answered_within_the_catalog_timeout() {
        let (hub, _) = hub_cataloguing(
            &[
                "list_provider_models_request",
                "list_provider_modes_request",
            ],
            true,
            creates_n1,
        )
        .await;
        let started = Instant::now();

        let preview = hub
            .session_options(SessionOptionsRequest {
                cwd: Some(PathBuf::from("/tmp")),
                ..SessionOptionsRequest::default()
            })
            .await
            .expect("previewed");

        let waited = started.elapsed();
        assert!(
            waited < CATALOG_TIMEOUT + Duration::from_secs(1),
            "two stalls wait one catalog timeout, not one each: {waited:?}"
        );
        assert!(CATALOG_TIMEOUT < crate::upstream::REQUEST_TIMEOUT);
        assert_eq!(current_of(&preview, "mode").as_deref(), Some("plan"));
        assert_eq!(
            preview["configOptions"][1]["configId"], "feature:fast_mode",
            "{preview}"
        );
    }

    #[tokio::test]
    async fn a_starting_value_paseo_refuses_still_creates_the_session() {
        let (hub, creates) = hub_cataloguing(&[], false, |request| {
            if request["config"]["model"] == "sonnet" {
                vec![
                    json!({"type": "reply", "payload": {"error": "model sonnet is not available"}}),
                ]
            } else {
                creates_n1(request)
            }
        })
        .await;

        let session = hub
            .new_session(NewSessionRequest {
                cwd: Some(PathBuf::from("/tmp")),
                config_options: on_sonnet(),
                ..NewSessionRequest::default()
            })
            .await
            .expect("created at the agent's choice");

        assert_eq!(session["sessionId"], "n1");
        let creates = creates.lock().expect("unpoisoned");
        assert_eq!(creates.len(), 2, "{creates:?}");
        assert_eq!(creates[0]["config"]["model"], "sonnet");
        assert!(creates[1]["config"].get("model").is_none(), "{creates:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_create_that_times_out_is_not_sent_again() {
        let (hub, creates) = hub_cataloguing(&[], false, |_| Vec::new()).await;

        let refused = hub
            .new_session(NewSessionRequest {
                cwd: Some(PathBuf::from("/tmp")),
                config_options: on_sonnet(),
                ..NewSessionRequest::default()
            })
            .await
            .expect_err("unavailable");

        assert_eq!(refused.code, RpcError::agent_unavailable("").code);
        assert_eq!(creates.lock().expect("unpoisoned").len(), 1);
    }

    const WORKTREE: &str = "/w/.paseo/worktrees/1a2b3c/ragged-frog";

    /// Paseo whose create answers an agent in [`WORKTREE`], keeping the
    /// request, over a checkout that is a git repository or not.
    async fn hub_making_worktrees(
        checkout_is_git: bool,
    ) -> (Arc<Hub>, Arc<std::sync::Mutex<Option<Value>>>) {
        let reports: Reports = Arc::new(std::sync::Mutex::new(Vec::new()));
        let answer = paseo(Vec::new(), &reports);
        let created = Arc::new(std::sync::Mutex::new(None));
        let kept = Arc::clone(&created);
        let (upstream, _) = crate::upstream::fake(move |request| {
            match request["type"].as_str().unwrap_or_default() {
                "get_providers_snapshot_request" => vec![json!({"type": "reply", "payload": {
                    "entries": [{"provider": "claude", "status": "ready"}],
                }})],
                "create_agent_request" => {
                    *kept.lock().expect("unpoisoned") = Some(request.clone());
                    let mut agent = paseo_agent("n1", "claude");
                    agent["cwd"] = json!(WORKTREE);
                    vec![json!({"type": "reply", "payload": {"agent": agent}})]
                }
                "checkout_status_request" if request["cwd"] == WORKTREE => {
                    vec![json!({"type": "reply", "payload": {
                        "cwd": WORKTREE, "error": null, "isGit": true,
                        "isPaseoOwnedWorktree": true, "repoRoot": WORKTREE,
                        "mainRepoRoot": "/w/uniji", "currentBranch": "ragged-frog",
                        "isDirty": false, "baseRef": "main",
                    }})]
                }
                "checkout_status_request" => vec![json!({"type": "reply", "payload": {
                    "cwd": request["cwd"], "error": null, "isGit": checkout_is_git,
                    "isPaseoOwnedWorktree": false,
                }})],
                _ => answer(request),
            }
        });
        let hub = Hub::start(upstream, ServerInfo::default())
            .await
            .expect("started");
        (hub, created)
    }

    fn in_a_new_worktree() -> NewSessionRequest {
        NewSessionRequest::default().with_worktree(uniji_protocol::session::NewWorktree {})
    }

    #[tokio::test]
    async fn a_session_asked_in_a_new_worktree_runs_in_one_paseo_makes() {
        let (hub, created) = hub_making_worktrees(true).await;

        hub.new_session(in_a_new_worktree()).await.expect("created");

        let request = created.lock().expect("unpoisoned").clone().expect("sent");
        assert_eq!(request["worktree"]["mode"], "branch-off", "{request}");
        assert!(
            request["worktree"]["newBranch"]
                .as_str()
                .is_some_and(|branch| branch.starts_with("uniji-")),
            "{request}"
        );
        assert!(request.get("git").is_none(), "{request}");
        let checkout = hub.inner.lock().await.summaries["n1"]
            .uniji
            .checkout
            .clone();
        assert_eq!(
            checkout.and_then(|checkout| checkout.worktree),
            Some(uniji_protocol::session::WorktreeKind::Managed)
        );
    }

    #[tokio::test]
    async fn a_session_asked_without_a_worktree_asks_paseo_for_none() {
        let (hub, created) = hub_making_worktrees(true).await;

        hub.new_session(NewSessionRequest::default())
            .await
            .expect("created");

        let request = created.lock().expect("unpoisoned").clone().expect("sent");
        assert_eq!(request.get("git"), None, "{request}");
        assert_eq!(request["labels"], json!({}), "{request}");
    }

    #[tokio::test]
    async fn a_worktree_outside_a_repository_is_refused_before_paseo_creates() {
        let (hub, created) = hub_making_worktrees(false).await;

        let refused = hub
            .new_session(in_a_new_worktree())
            .await
            .expect_err("no repository to make a worktree of");

        assert_eq!(refused.code, RpcError::invalid_params("").code);
        assert_eq!(refused.reason(), Some("notARepository"));
        assert!(refused.message.contains("git"), "{}", refused.message);
        assert_eq!(*created.lock().expect("unpoisoned"), None);
    }

    async fn listed_is_git(git_root: &'static str, path: &str) -> Value {
        let reports: Reports = Arc::new(std::sync::Mutex::new(Vec::new()));
        let answer = paseo(Vec::new(), &reports);
        let (upstream, _) = crate::upstream::fake(move |request| {
            match request["type"].as_str().unwrap_or_default() {
                "project.list.request" => vec![json!({"type": "reply", "payload": {
                    "projects": [{"projectRootPath": "/w"}],
                }})],
                "file_explorer_request" => vec![json!({"type": "reply", "payload": {
                    "directory": {"path": request["path"], "entries": []},
                }})],
                "checkout_status_request" => {
                    let cwd = request["cwd"].as_str().unwrap_or_default();
                    vec![json!({"type": "reply", "payload": {
                        "cwd": cwd, "error": null, "isGit": cwd.starts_with(git_root),
                    }})]
                }
                _ => answer(request),
            }
        });
        let hub = Hub::start(upstream, ServerInfo::default())
            .await
            .expect("started");
        let listing = hub
            .list_directory(ListDirectoryRequest::at(path))
            .await
            .expect("listed");
        listing["isGit"].clone()
    }

    #[tokio::test]
    async fn a_relative_path_is_refused_before_paseo_is_asked() {
        let answer = paseo(Vec::new(), &Arc::new(std::sync::Mutex::new(Vec::new())));
        let (upstream, requested) = crate::upstream::fake(answer);
        let hub = Hub::start(upstream, ServerInfo::default())
            .await
            .expect("started");
        let before = requested.lock().expect("unpoisoned").len();

        let refused = hub
            .list_directory(ListDirectoryRequest::at("w"))
            .await
            .expect_err("a relative path is refused");

        assert_eq!(refused.code, RpcError::invalid_params("").code);
        assert_eq!(refused.message, "path must be absolute: w");
        assert_eq!(requested.lock().expect("unpoisoned").len(), before);
    }

    const LINKED: &str = "/w/uniji-linked";

    /// Paseo listing `agents`, reading [`WORKTREE`] as a tree it made and [`LINKED`] as one it
    /// did not, and keeping every `paseo_worktree_archive_request`.
    async fn hub_archiving_worktrees(
        agents: Vec<Value>,
    ) -> (Arc<Hub>, Arc<std::sync::Mutex<Vec<Value>>>) {
        hub_archiving_worktrees_refusing(agents, false).await
    }

    async fn hub_archiving_worktrees_refusing(
        agents: Vec<Value>,
        refusing: bool,
    ) -> (Arc<Hub>, Arc<std::sync::Mutex<Vec<Value>>>) {
        let answer = paseo(agents.clone(), &Arc::new(std::sync::Mutex::new(Vec::new())));
        let handed_back = Arc::new(std::sync::Mutex::new(Vec::new()));
        let kept = Arc::clone(&handed_back);
        let (upstream, requested) = crate::upstream::fake_delaying(None, move |request| {
            match request["type"].as_str().unwrap_or_default() {
                "checkout_status_request" => vec![json!({"type": "reply", "payload": {
                    "cwd": request["cwd"], "isGit": true,
                    "isPaseoOwnedWorktree": request["cwd"] == WORKTREE,
                    "repoRoot": request["cwd"], "mainRepoRoot": "/w/uniji",
                }})],
                "paseo_worktree_archive_request" => {
                    kept.lock().expect("unpoisoned").push(request.clone());
                    vec![
                        json!({"type": "paseo_worktree_archive_response", "payload": {
                            "success": !refusing, "removedAgents": [],
                            "error": refusing.then(|| json!({"code": "NOT_ALLOWED", "message": "dirty"})),
                        }}),
                    ]
                }
                _ => answer(request),
            }
        });
        let hub = Hub::start(upstream, ServerInfo::default())
            .await
            .expect("started");
        let cwds: HashSet<&str> = agents
            .iter()
            .filter(|agent| agent.get("archivedAt").is_none())
            .filter_map(|agent| agent["cwd"].as_str())
            .collect();
        settled_checkout_reads(&requested, cwds.len()).await;
        (hub, handed_back)
    }

    fn agent_in(id: &str, cwd: &str) -> Value {
        let mut agent = paseo_agent(id, "claude");
        agent["cwd"] = json!(cwd);
        agent
    }

    async fn archive_agent(hub: &Hub, id: &str) {
        hub.archive(ArchiveSessionRequest::new(id.to_string()))
            .await
            .expect("archived");
    }

    #[tokio::test]
    async fn archiving_an_agent_in_a_tree_paseo_made_hands_the_tree_back_to_paseo() {
        let (hub, handed_back) = hub_archiving_worktrees(vec![agent_in("a1", WORKTREE)]).await;

        archive_agent(&hub, "a1").await;

        let sent = handed_back.lock().expect("unpoisoned").clone();
        assert_eq!(sent.len(), 1, "{sent:?}");
        assert_eq!(sent[0]["worktreePath"], WORKTREE);
        assert_eq!(sent[0].get("scope"), None, "{sent:?}");
    }

    #[tokio::test]
    async fn a_tree_paseo_refuses_to_remove_is_reported_on_the_archived_session() {
        let (hub, _) = hub_archiving_worktrees_refusing(vec![agent_in("a1", WORKTREE)], true).await;

        archive_agent(&hub, "a1").await;
        let mut agent = hub.inner.lock().await.agents["a1"].clone();
        agent.archived_at = Some("2026-11-21T12:00:00Z".to_string());
        let mut out = Vec::new();
        Hub::refresh_row(&mut *hub.inner.lock().await, &agent, &mut out);

        let checkout = hub.inner.lock().await.summaries["a1"]
            .uniji
            .checkout
            .clone()
            .expect("a checkout");
        assert_eq!(
            checkout.kept.as_deref(),
            Some("Paseo refused to remove it: dirty")
        );
    }

    #[tokio::test]
    async fn a_tree_paseo_did_not_make_is_left_alone_on_archive() {
        let (hub, handed_back) = hub_archiving_worktrees(vec![agent_in("a1", LINKED)]).await;

        archive_agent(&hub, "a1").await;

        assert!(handed_back.lock().expect("unpoisoned").is_empty());
    }

    #[tokio::test]
    async fn a_tree_another_live_agent_works_in_is_not_handed_back() {
        let (hub, handed_back) =
            hub_archiving_worktrees(vec![agent_in("a1", WORKTREE), agent_in("a2", WORKTREE)]).await;

        archive_agent(&hub, "a1").await;

        assert!(handed_back.lock().expect("unpoisoned").is_empty());
    }

    async fn hub_reading_checkouts(
        agents: Vec<Value>,
    ) -> (Arc<Hub>, Arc<std::sync::Mutex<Vec<String>>>) {
        hub_reading_checkouts_after(agents, None).await
    }

    async fn hub_reading_checkouts_after(
        agents: Vec<Value>,
        delay: Option<Duration>,
    ) -> (Arc<Hub>, Arc<std::sync::Mutex<Vec<String>>>) {
        let answer = paseo(agents, &Arc::new(std::sync::Mutex::new(Vec::new())));
        let delayed = delay.map(|delay| ("checkout_status_request", delay));
        let (upstream, requested) = crate::upstream::fake_delaying(delayed, move |request| {
            match request["type"].as_str().unwrap_or_default() {
                "checkout_status_request" => vec![json!({"type": "reply", "payload": {
                    "cwd": request["cwd"], "isGit": true, "repoRoot": request["cwd"],
                    "currentBranch": "main",
                }})],
                _ => answer(request),
            }
        });
        let hub = Hub::start(upstream, ServerInfo::default())
            .await
            .expect("started");
        (hub, requested)
    }

    fn checkout_reads(requested: &std::sync::Mutex<Vec<String>>) -> usize {
        requested
            .lock()
            .expect("unpoisoned")
            .iter()
            .filter(|kind| *kind == "checkout_status_request")
            .count()
    }

    async fn settled_checkout_reads(requested: &std::sync::Mutex<Vec<String>>, expected: usize) {
        while checkout_reads(requested) < expected {
            tokio::task::yield_now().await;
        }
        for _ in 0..32 {
            tokio::task::yield_now().await;
        }
    }

    /// Its Paseo reads `/tmp` as on `main` and `a1`'s timeline as one reply,
    /// or, when not `answering`, never answers either.
    async fn hub_recalling(
        recall: &Arc<Recall>,
        answering: bool,
    ) -> (Arc<Hub>, Arc<std::sync::Mutex<Vec<String>>>) {
        let answer = paseo(
            vec![paseo_agent("a1", "claude")],
            &Arc::new(std::sync::Mutex::new(Vec::new())),
        );
        let (upstream, requested) = crate::upstream::fake_delaying(None, move |request| {
            match request["type"].as_str().unwrap_or_default() {
                "checkout_status_request" | "fetch_agent_timeline_request" if !answering => {
                    Vec::new()
                }
                "checkout_status_request" => vec![json!({"type": "reply", "payload": {
                    "cwd": request["cwd"], "isGit": true, "repoRoot": request["cwd"],
                    "currentBranch": "main",
                }})],
                "fetch_agent_timeline_request" => {
                    vec![json!({"type": "fetch_agent_timeline_response", "payload": {
                        "entries": [{"item": {"type": "assistant_message", "text": "done"},
                                     "turnId": "t1", "timestamp": "2026-10-07T08:00:00Z",
                                     "seqStart": 1, "seqEnd": 1}]}})]
                }
                _ => answer(request),
            }
        });
        let hub = Hub::open_hosted(
            upstream,
            ServerInfo::default(),
            Host::default(),
            Kept::default(),
            Arc::clone(recall),
        )
        .await;
        hub.read_agents().await.expect("listed");
        (hub, requested)
    }

    #[tokio::test]
    async fn a_hub_after_another_starts_from_its_repositories_and_headlines() {
        let recall = Arc::new(Recall::default());
        let (first, _) = hub_recalling(&recall, true).await;
        let read = tokio::time::timeout(HEARD, async {
            loop {
                {
                    let row = &first.inner.lock().await.summaries["a1"];
                    if row.uniji.headline.is_some() && branch_of(row).is_some() {
                        return row.uniji.headline.clone();
                    }
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the first hub read both");

        let (second, requested) = hub_recalling(&recall, false).await;

        let row = second.inner.lock().await.summaries["a1"].clone();
        assert_eq!(row.uniji.headline, read);
        assert_eq!(branch_of(&row), Some("main".to_string()));
        assert!(!sent(&requested, "fetch_agent_timeline_request"));
    }

    #[tokio::test]
    async fn opening_answers_before_any_checkout_is_read() {
        let opened = tokio::time::timeout(
            Duration::from_secs(1),
            hub_reading_checkouts_after(
                vec![paseo_agent("a1", "claude")],
                Some(Duration::from_secs(3600)),
            ),
        )
        .await;
        assert!(opened.is_ok());
    }

    #[tokio::test]
    async fn opening_reads_each_live_directory_once_and_fills_its_rows() {
        let mut agents: Vec<Value> = (0..3)
            .map(|n| {
                let mut agent = paseo_agent(&format!("a{n}"), "claude");
                agent["cwd"] = json!(format!("/w/{}", n % 2));
                agent
            })
            .collect();
        let mut archived = paseo_agent("gone", "claude");
        archived["cwd"] = json!("/w/deleted-worktree");
        archived["archivedAt"] = json!("2026-10-11T12:00:00Z");
        agents.push(archived);
        let (hub, requested) = hub_reading_checkouts(agents).await;

        settled_checkout_reads(&requested, 2).await;

        assert_eq!(checkout_reads(&requested), 2);
        let inner = hub.inner.lock().await;
        for id in ["a0", "a1", "a2"] {
            assert_eq!(branch_of(&inner.summaries[id]), Some("main".to_string()));
        }
    }

    #[tokio::test]
    async fn resuming_rereads_no_checkout_already_read() {
        let (hub, requested) = hub_reading_checkouts(vec![paseo_agent("a1", "claude")]).await;
        settled_checkout_reads(&requested, 1).await;

        hub.resume(ResumeSessionRequest {
            system_prompt: None,
            mcp_servers: None,
            additional_directories: None,
            session_id: "a1".to_string(),
            replay_from: None,
            config_options: Vec::new(),
        })
        .await
        .expect("resumed");

        assert_eq!(checkout_reads(&requested), 1);
    }

    #[tokio::test]
    async fn an_update_reading_a_checkout_fills_every_row_on_its_cwd() {
        let (hub, requested) = hub_reading_checkouts(vec![
            paseo_agent("a1", "claude"),
            paseo_agent("a2", "claude"),
        ])
        .await;
        let (pushes, inbox) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(Arc::clone(&hub).pump(inbox));

        let mut renamed = paseo_agent("a1", "claude");
        renamed["title"] = json!("renamed");
        pushes
            .send(json!({"type": "agent_update", "payload": {"kind": "upsert", "agent": renamed}}))
            .expect("pushed");
        while checkout_reads(&requested) == 0 {
            tokio::task::yield_now().await;
        }
        hub.resume(ResumeSessionRequest {
            system_prompt: None,
            mcp_servers: None,
            additional_directories: None,
            session_id: "a2".to_string(),
            replay_from: None,
            config_options: Vec::new(),
        })
        .await
        .expect("resumed");

        let inner = hub.inner.lock().await;
        assert_eq!(branch_of(&inner.summaries["a2"]), Some("main".to_string()));
    }

    #[tokio::test]
    async fn a_listing_says_whether_its_directory_is_in_a_repository() {
        assert_eq!(listed_is_git("/w/uniji", "/w/uniji/src").await, json!(true));
        assert_eq!(listed_is_git("/w/uniji", "/w/notes").await, json!(false));
    }

    #[tokio::test]
    async fn a_checkout_read_as_outside_git_is_read_again_before_refusing() {
        let (hub, created) = hub_making_worktrees(true).await;
        let cwd = Host::local().default_cwd.expect("a working directory");
        hub.inner.lock().await.checkouts.insert(
            cwd.to_string_lossy().into_owned(),
            Some(CheckoutStatus {
                is_git: Some(false),
                ..CheckoutStatus::default()
            }),
        );

        hub.new_session(in_a_new_worktree())
            .await
            .expect("git init since the first reading");

        assert!(created.lock().expect("unpoisoned").is_some());
    }

    #[tokio::test]
    async fn resuming_an_archived_session_carries_the_commands_paseo_lists() {
        let listed: Listed = Arc::new(std::sync::Mutex::new(
            json!({"commands": [compact()], "error": null}),
        ));
        let mut archived = paseo_agent("a1", "claude");
        archived["archivedAt"] = json!("2026-10-11T12:00:00Z");
        let (hub, requested) = hub_listing_for(&listed, archived).await;

        let resumed = hub
            .resume(ResumeSessionRequest {
                system_prompt: None,
                mcp_servers: None,
                additional_directories: None,
                session_id: "a1".to_string(),
                replay_from: None,
                config_options: Vec::new(),
            })
            .await
            .expect("resumed");

        assert!(sent(&requested, "refresh_agent_request"));
        assert_eq!(commands_in(&resumed)[0]["name"], "compact");
    }

    async fn previewed_commands(hub: &Hub) -> Value {
        let preview = hub
            .session_options(SessionOptionsRequest {
                cwd: Some(PathBuf::from("/tmp")),
                ..SessionOptionsRequest::default()
            })
            .await
            .expect("previewed");
        commands_in(&preview)
    }

    #[tokio::test]
    async fn a_preview_lists_the_commands_a_session_of_the_provider_listed() {
        let listed: Listed = Arc::new(std::sync::Mutex::new(
            json!({"commands": [compact()], "error": null}),
        ));
        let (hub, _) = hub_listing(&listed).await;
        assert_eq!(previewed_commands(&hub).await, Value::Null);

        hub.open_session(open_params(), &SnapshotHold::none())
            .await
            .expect("opened");

        assert_eq!(previewed_commands(&hub).await[0]["name"], "compact");
    }

    #[tokio::test]
    async fn a_preview_naming_a_session_answers_its_current_set() {
        let listed: Listed = Arc::new(std::sync::Mutex::new(
            json!({"commands": [compact()], "error": null}),
        ));
        let (hub, _) = hub_listing(&listed).await;
        let opened = hub
            .open_session(open_params(), &SnapshotHold::none())
            .await
            .expect("opened");

        let current = hub
            .current_options(&open_params().session_id)
            .await
            .expect("the session is known");

        assert_eq!(current["configOptions"], opened["configOptions"]);
        assert_eq!(commands_in(&current)[0]["name"], "compact");
        let unknown = hub
            .current_options("no-such-session")
            .await
            .expect_err("unknown");
        assert_eq!(unknown, RpcError::unknown_session("no-such-session"));
    }

    #[tokio::test]
    async fn a_refused_listing_leaves_the_previews_commands() {
        let listed: Listed = Arc::new(std::sync::Mutex::new(
            json!({"commands": [compact()], "error": null}),
        ));
        let (hub, _) = hub_listing(&listed).await;
        hub.open_session(open_params(), &SnapshotHold::none())
            .await
            .expect("opened");
        *listed.lock().expect("unpoisoned") =
            json!({"commands": [], "error": "agent is not loaded"});

        hub.open_session(open_params(), &SnapshotHold::none())
            .await
            .expect("opened again");

        assert_eq!(previewed_commands(&hub).await[0]["name"], "compact");
    }

    #[tokio::test]
    async fn a_kept_translator_lists_the_commands_after_reopening() {
        let dir = tempfile::tempdir().expect("temp dir");
        let listed: Listed = Arc::new(std::sync::Mutex::new(
            json!({"commands": [compact()], "error": null}),
        ));
        {
            let (hub, _) = hub_listing_kept(
                &listed,
                paseo_agent("a1", "claude"),
                Kept::open(dir.path().to_path_buf()),
            )
            .await;
            hub.open_session(open_params(), &SnapshotHold::none())
                .await
                .expect("opened");
        }

        let (reopened, _) = hub_listing_kept(
            &listed,
            paseo_agent("a1", "claude"),
            Kept::open(dir.path().to_path_buf()),
        )
        .await;

        assert_eq!(previewed_commands(&reopened).await[0]["name"], "compact");
    }

    #[tokio::test]
    async fn commands_paseo_refuses_to_list_are_none_and_the_call_still_succeeds() {
        let listed: Listed = Arc::new(std::sync::Mutex::new(
            json!({"commands": [compact()], "error": "agent is not loaded"}),
        ));
        let (hub, _) = hub_listing(&listed).await;

        let opened = hub
            .open_session(open_params(), &SnapshotHold::none())
            .await
            .expect("opened");

        assert_eq!(
            commands_in(&opened),
            Value::Null,
            "an empty list is left out"
        );
    }

    fn end_a_turn(pushes: &tokio::sync::mpsc::UnboundedSender<Value>, turn: &str) {
        let stream = |event: Value| {
            json!({"type": "agent_stream", "payload": {
                "agentId": "a1", "event": event, "timestamp": "2026-10-12T00:00:00Z",
            }})
        };
        pushes
            .send(stream(json!({"type": "timeline", "turnId": turn,
                "item": {"type": "user_message", "text": "go"}})))
            .expect("pump alive");
        pushes
            .send(stream(json!({"type": "turn_completed"})))
            .expect("pump alive");
    }

    /// The next `_sh.uniji/session/commands_changed` within `wait`, as its wire params.
    async fn commands_changed(
        events: &mut broadcast::Receiver<Emitted>,
        wait: Duration,
    ) -> Option<Value> {
        let heard = async {
            loop {
                if let Ok((Event::SessionCommandsChanged(params), _)) = events.recv().await {
                    return serde_json::to_value(params).expect("serialises");
                }
            }
        };
        tokio::time::timeout(wait, heard).await.ok()
    }

    const HEARD: Duration = Duration::from_secs(2);
    const SILENCE: Duration = Duration::from_millis(100);

    async fn listed_times(requested: &std::sync::Mutex<Vec<String>>, lists: usize) {
        let counted = || {
            requested
                .lock()
                .expect("unpoisoned")
                .iter()
                .filter(|kind| *kind == "list_commands_request")
                .count()
        };
        tokio::time::timeout(Duration::from_secs(2), async {
            while counted() < lists {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the commands were listed again");
    }

    #[tokio::test]
    async fn a_turn_end_announces_commands_only_when_the_list_changed() {
        let listed: Listed = Arc::new(std::sync::Mutex::new(
            json!({"commands": [compact()], "error": null}),
        ));
        let (hub, requested) = hub_listing(&listed).await;
        let (pushes, inbox) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(Arc::clone(&hub).pump(inbox));
        let mut events = hub.events.subscribe();
        hub.open_session(open_params(), &SnapshotHold::none())
            .await
            .expect("opened");
        drained(&mut events);

        end_a_turn(&pushes, "t1");
        listed_times(&requested, 2).await;
        assert_eq!(
            commands_changed(&mut events, SILENCE).await,
            None,
            "the same list is not news"
        );

        *listed.lock().expect("unpoisoned") = json!({"commands": [compact(),
            {"name": "review", "description": "Review", "argumentHint": ""}], "error": null});
        end_a_turn(&pushes, "t2");
        let changed = commands_changed(&mut events, HEARD)
            .await
            .expect("announced");
        assert_eq!(changed["sessionId"], "a1");
        assert_eq!(changed["availableCommands"][1]["name"], "review");

        end_a_turn(&pushes, "t3");
        listed_times(&requested, 4).await;
        assert_eq!(
            commands_changed(&mut events, SILENCE).await,
            None,
            "announced once"
        );
    }

    async fn transcript_replaced(
        events: &mut broadcast::Receiver<Emitted>,
        wait: Duration,
    ) -> Option<String> {
        let heard = async {
            loop {
                if let Ok((Event::TranscriptReplaced(params), _)) = events.recv().await {
                    return params.session_id;
                }
            }
        };
        tokio::time::timeout(wait, heard).await.ok()
    }

    #[tokio::test]
    async fn a_replaced_timeline_tells_clients_to_reread() {
        let (hub, _) = hub_with_agent("idle", json!([])).await;
        let (pushes, inbox) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(Arc::clone(&hub).pump(inbox));
        let mut events = hub.events.subscribe();

        pushes
            .send(json!({"type": "agent.timeline.replacement",
                "payload": {"agentId": "a1", "epoch": "e2"}}))
            .expect("pump alive");

        assert_eq!(
            transcript_replaced(&mut events, HEARD).await.as_deref(),
            Some("a1")
        );
    }

    #[tokio::test]
    async fn a_replacement_during_an_open_fetches_the_history_again() {
        let reports: Reports = Arc::new(std::sync::Mutex::new(Vec::new()));
        let answer = paseo(vec![paseo_agent("a1", "claude")], &reports);
        let replaced = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let fetched = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (now_replaced, now_fetched) = (Arc::clone(&replaced), Arc::clone(&fetched));
        let delayed = Some(("fetch_agent_timeline_request", Duration::from_millis(200)));
        let (upstream, _) = crate::upstream::fake_delaying(delayed, move |request| {
            if request["type"] == "fetch_agent_timeline_request" {
                now_fetched.store(true, Ordering::SeqCst);
                let text = if now_replaced.load(Ordering::SeqCst) {
                    "after"
                } else {
                    "before"
                };
                return vec![json!({"type": "fetch_agent_timeline_response", "payload": {
                    "entries": [{"item": {"type": "user_message", "text": text, "messageId": "m1"},
                                 "turnId": "t1", "timestamp": "2026-10-20T09:00:00Z",
                                 "seqStart": 1, "seqEnd": 1}]}})];
            }
            answer(request)
        });
        let hub = Hub::start(upstream, ServerInfo::default())
            .await
            .expect("started");
        let (pushes, inbox) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(Arc::clone(&hub).pump(inbox));
        let opening = tokio::spawn({
            let hub = Arc::clone(&hub);
            async move { transcript(&hub).await }
        });
        tokio::time::timeout(HEARD, async {
            while !fetched.load(Ordering::SeqCst) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the open fetched the history");

        replaced.store(true, Ordering::SeqCst);
        pushes
            .send(json!({"type": "agent.timeline.replacement",
                "payload": {"agentId": "a1", "epoch": "e2"}}))
            .expect("pump alive");

        let entries = opening.await.expect("joined");
        let texts: Vec<String> = entries
            .iter()
            .filter_map(|entry| match &entry.body {
                EntryBody::UserMessage(message) => serde_json::to_value(&message.content)
                    .ok()
                    .and_then(|content| content[0]["text"].as_str().map(str::to_string)),
                _ => None,
            })
            .collect();
        assert_eq!(texts, ["after"]);
    }

    /// Paseo's page of `epoch`: one user message per `(text, seq)`.
    fn epoch_page(epoch: &str, rows: &[(&str, u64)]) -> Value {
        let entries: Vec<Value> = rows
            .iter()
            .map(|(text, seq)| {
                json!({"item": {"type": "user_message", "text": text, "messageId": text},
                       "turnId": format!("t{seq}"), "timestamp": "2026-10-23T16:06:00Z",
                       "seqStart": seq, "seqEnd": seq})
            })
            .collect();
        json!({"type": "fetch_agent_timeline_response", "payload": {
            "epoch": epoch, "entries": entries,
            "endCursor": {"epoch": epoch, "seq": rows.last().map_or(0, |row| row.1)}}})
    }

    fn epoch_row(epoch: &str, seq: u64, text: &str) -> Value {
        json!({"type": "agent_stream", "payload": {
            "agentId": "a1", "timestamp": "2026-10-23T16:06:22Z", "seq": seq, "epoch": epoch,
            "event": {"type": "timeline", "turnId": format!("t{seq}"), "item": {
                "type": "user_message", "text": text, "messageId": text,
            }},
        }})
    }

    fn user_texts(entries: &[uniji_protocol::entry::TranscriptEntry]) -> Vec<String> {
        entries
            .iter()
            .filter_map(|entry| match &entry.body {
                EntryBody::UserMessage(message) => serde_json::to_value(&message.content)
                    .ok()
                    .and_then(|content| content[0]["text"].as_str().map(str::to_string)),
                _ => None,
            })
            .collect()
    }

    /// `a1`'s history is epoch `e1` up to seq 40 until `reloaded`, then epoch
    /// `e2`, renumbered from 1, as Paseo serves an archived agent it resumed.
    async fn reloading_hub(
        delayed: Option<(&'static str, Duration)>,
    ) -> (
        Arc<Hub>,
        mpsc::UnboundedSender<Value>,
        Arc<std::sync::atomic::AtomicBool>,
        Arc<AtomicU64>,
    ) {
        let reports: Reports = Arc::new(std::sync::Mutex::new(Vec::new()));
        let answer = paseo(vec![paseo_agent("a1", "claude")], &reports);
        let reloaded = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let fetches = Arc::new(AtomicU64::new(0));
        let (now_reloaded, counter) = (Arc::clone(&reloaded), Arc::clone(&fetches));
        let (upstream, _) = crate::upstream::fake_delaying(delayed, move |request| {
            if request["type"] == "fetch_agent_timeline_request" {
                counter.fetch_add(1, Ordering::SeqCst);
                return vec![if now_reloaded.load(Ordering::SeqCst) {
                    epoch_page("e2", &[("before", 27), ("after", 28)])
                } else {
                    epoch_page("e1", &[("before", 40)])
                }];
            }
            answer(request)
        });
        let hub = Hub::start(upstream, ServerInfo::default())
            .await
            .expect("started");
        let (pushes, inbox) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(Arc::clone(&hub).pump(inbox));
        (hub, pushes, reloaded, fetches)
    }

    #[tokio::test]
    async fn a_row_from_a_new_epoch_drops_the_fold_and_tells_clients_to_reread() {
        let (hub, pushes, reloaded, _) = reloading_hub(None).await;
        assert_eq!(user_texts(&transcript(&hub).await), ["before"]);
        let mut events = hub.events.subscribe();

        reloaded.store(true, Ordering::SeqCst);
        pushes
            .send(epoch_row("e2", 28, "after"))
            .expect("pump alive");

        assert_eq!(
            transcript_replaced(&mut events, HEARD).await.as_deref(),
            Some("a1")
        );
        assert_eq!(user_texts(&transcript(&hub).await), ["before", "after"]);
    }

    #[tokio::test]
    async fn a_row_from_the_held_epoch_folds_live() {
        let (hub, pushes, _, _) = reloading_hub(None).await;
        assert_eq!(user_texts(&transcript(&hub).await), ["before"]);
        let mut events = hub.events.subscribe();

        pushes
            .send(epoch_row("e1", 41, "next"))
            .expect("pump alive");

        assert_eq!(transcript_replaced(&mut events, SILENCE).await, None);
        assert_eq!(user_texts(&transcript(&hub).await), ["before", "next"]);
    }

    #[tokio::test]
    async fn a_row_from_a_new_epoch_during_an_open_fetches_the_history_again() {
        let delayed = Some(("fetch_agent_timeline_request", Duration::from_millis(200)));
        let (hub, pushes, reloaded, fetches) = reloading_hub(delayed).await;
        let opening = tokio::spawn({
            let hub = Arc::clone(&hub);
            async move { transcript(&hub).await }
        });
        tokio::time::timeout(HEARD, async {
            while fetches.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the open fetched the history");

        pushes
            .send(epoch_row("e2", 28, "after"))
            .expect("pump alive");
        reloaded.store(true, Ordering::SeqCst);

        let entries = opening.await.expect("joined");
        assert_eq!(user_texts(&entries), ["before", "after"]);
    }

    #[tokio::test]
    async fn an_open_that_changes_the_list_tells_the_clients_already_holding_the_session() {
        let listed: Listed = Arc::new(std::sync::Mutex::new(
            json!({"commands": [compact()], "error": null}),
        ));
        let (hub, _) = hub_listing(&listed).await;
        let mut events = hub.events.subscribe();
        hub.open_session(open_params(), &SnapshotHold::none())
            .await
            .expect("opened");
        drained(&mut events);

        *listed.lock().expect("unpoisoned") = json!({"commands": [
            {"name": "review", "description": "Review", "argumentHint": ""}], "error": null});
        let reopened = hub
            .open_session(open_params(), &SnapshotHold::none())
            .await
            .expect("reopened");

        assert_eq!(commands_in(&reopened)[0]["name"], "review");
        let changed = commands_changed(&mut events, HEARD)
            .await
            .expect("announced");
        assert_eq!(changed["availableCommands"][0]["name"], "review");
    }

    #[tokio::test]
    async fn a_listing_older_than_the_one_kept_is_dropped() {
        let listed: Listed = Arc::new(std::sync::Mutex::new(
            json!({"commands": [compact()], "error": null}),
        ));
        let (hub, _) = hub_listing(&listed).await;
        let mut events = hub.events.subscribe();
        hub.open_session(open_params(), &SnapshotHold::none())
            .await
            .expect("opened");
        drained(&mut events);
        let newer = vec![v2::AvailableCommand::Command(v2::Command::new(
            "review", "Review",
        ))];
        hub.inner
            .lock()
            .await
            .commands
            .insert("a1".to_string(), (u64::MAX, newer.clone()));

        let stale = hub.listed_commands("a1").await;

        assert_eq!(stale, newer, "the newer list stands");
        assert_eq!(commands_changed(&mut events, SILENCE).await, None);
        assert_eq!(hub.inner.lock().await.commands["a1"].1, newer);
    }

    #[tokio::test]
    async fn a_steer_with_no_turn_running_is_a_prompt() {
        let reports: Reports = Arc::new(std::sync::Mutex::new(Vec::new()));
        let behaviors = Arc::new(std::sync::Mutex::new(Vec::new()));
        let answer = paseo(vec![paseo_agent("a1", "claude")], &reports);
        let (upstream, _) = crate::upstream::fake({
            let behaviors = Arc::clone(&behaviors);
            move |request| {
                if request["type"] == "send_agent_message_request" {
                    let behavior = request.get("activeTurnBehavior").cloned();
                    behaviors.lock().expect("unpoisoned").push(behavior);
                }
                answer(request)
            }
        });
        let hub = Hub::start(upstream, ServerInfo::default())
            .await
            .expect("started");

        assert_ne!(message_id_of(hub.steer(steer_params()).await), "");

        assert_eq!(*behaviors.lock().expect("unpoisoned"), [None]);
    }

    #[tokio::test]
    async fn a_reread_drops_an_agent_paseo_stopped_listing_without_a_push() {
        let agents = Arc::new(std::sync::Mutex::new(vec![
            paseo_agent("a1", "claude"),
            paseo_agent("a2", "claude"),
        ]));
        let fetches = Arc::new(std::sync::Mutex::new(Vec::new()));
        let reports: Reports = Arc::new(std::sync::Mutex::new(Vec::new()));
        let answer = paseo(Vec::new(), &reports);
        let (listing, fetching) = (Arc::clone(&agents), Arc::clone(&fetches));
        let (upstream, _) = crate::upstream::fake(move |request| {
            if request["type"] != "fetch_agents_request" {
                return answer(request);
            }
            fetching
                .lock()
                .expect("unpoisoned")
                .push((request.get("subscribe").is_some(), request["sort"].clone()));
            let listed = listing.lock().expect("unpoisoned");
            vec![json!({"type": "fetch_agents_response", "payload": {
                "entries": listed.iter().map(|agent| json!({"agent": agent})).collect::<Vec<_>>(),
                "pageInfo": {"hasMore": false},
            }})]
        });
        let hub = Hub::start(upstream, ServerInfo::default())
            .await
            .expect("started");
        let mut events = hub.events.subscribe();
        agents
            .lock()
            .expect("unpoisoned")
            .retain(|agent| agent["id"] != "a2");
        let listed = |reread| {
            let hub = Arc::clone(&hub);
            async move {
                let reply = hub
                    .list_sessions(ListSessionsRequest::default().with_reread(reread))
                    .await
                    .expect("listed");
                let mut ids: Vec<String> = serde_json::from_value::<ListSessionsResponse>(reply)
                    .expect("sessions")
                    .sessions
                    .into_iter()
                    .map(|session| session.id)
                    .collect();
                ids.sort();
                ids
            }
        };

        assert_eq!(listed(false).await, ["a1", "a2"], "answered from the copy");
        assert_eq!(listed(true).await, ["a1"]);
        let deleted: Vec<String> = drained(&mut events)
            .into_iter()
            .filter_map(|event| match event {
                Event::SessionDeleted(deleted) => Some(deleted.session_id),
                _ => None,
            })
            .collect();
        assert_eq!(deleted, ["a2"]);
        let by_creation = json!([{"key": "created_at", "direction": "desc"}]);
        assert_eq!(
            *fetches.lock().expect("unpoisoned"),
            [(true, by_creation.clone()), (false, by_creation)],
            "a re-read opens no second agent_update subscription, and pages on a key no update moves"
        );
    }

    #[tokio::test]
    async fn listing_by_cwd_returns_only_the_sessions_working_there() {
        let mut elsewhere = paseo_agent("a2", "claude");
        elsewhere["cwd"] = json!("/work/other");
        let reports: Reports = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (upstream, _) = crate::upstream::fake(paseo(
            vec![paseo_agent("a1", "claude"), elsewhere],
            &reports,
        ));
        let hub = Hub::start(upstream, ServerInfo::default())
            .await
            .expect("started");

        let listed = hub
            .list_sessions(ListSessionsRequest::new().cwd(PathBuf::from("/tmp")))
            .await
            .expect("listed");
        let ids: Vec<String> = serde_json::from_value::<ListSessionsResponse>(listed)
            .expect("sessions")
            .sessions
            .into_iter()
            .map(|session| session.id)
            .collect();
        assert_eq!(ids, ["a1"]);

        let refused = hub
            .list_sessions(ListSessionsRequest::new().cwd(PathBuf::from("tmp")))
            .await
            .expect_err("a relative cwd is refused");
        assert_eq!(
            refused.code,
            uniji_protocol::envelope::error_code::INVALID_PARAMS
        );
    }

    async fn hub_whose_upstream_fails(kind: &'static str) -> Arc<Hub> {
        let mut agent = paseo_agent("a1", "claude");
        agent["status"] = json!("running");
        let reports: Reports = Arc::new(std::sync::Mutex::new(Vec::new()));
        let answer = paseo(vec![agent], &reports);
        let (upstream, _) = crate::upstream::fake(move |request| {
            if request["type"] == kind {
                return vec![json!({"type": "rpc_error", "payload": {"error": "agent gone"}})];
            }
            answer(request)
        });
        Hub::start(upstream, ServerInfo::default())
            .await
            .expect("started")
    }

    #[tokio::test]
    async fn a_steer_the_backend_fails_is_agent_unavailable() {
        let hub = hub_whose_upstream_fails("send_agent_message_request").await;
        let refused = hub.steer(steer_params()).await.expect_err("refused");
        assert_eq!(
            refused.code,
            uniji_protocol::envelope::error_code::AGENT_UNAVAILABLE
        );
    }

    #[tokio::test]
    async fn a_cancel_the_backend_fails_is_agent_unavailable() {
        let hub = hub_whose_upstream_fails("cancel_agent_request").await;
        let refused = hub
            .cancel(CancelSessionNotification::new("a1".to_string()))
            .await
            .expect_err("refused");
        assert_eq!(
            refused.code,
            uniji_protocol::envelope::error_code::AGENT_UNAVAILABLE
        );
    }

    async fn row_after_seed(subagents_reply: Value, agents: Vec<Value>) -> Vec<SessionInfo> {
        let reports: Reports = Arc::new(std::sync::Mutex::new(Vec::new()));
        let answer = paseo(agents, &reports);
        let (upstream, _) = crate::upstream::fake(move |request| {
            if request["type"] == "agent.provider_subagents.list.request" {
                let mut reply = subagents_reply.clone();
                reply["payload"]["parentAgentId"] = request["parentAgentId"].clone();
                return vec![reply];
            }
            answer(request)
        });
        let hub = Hub::start(upstream, ServerInfo::default())
            .await
            .expect("a refused seed is not fatal");
        let listed = hub
            .list_sessions(ListSessionsRequest::default())
            .await
            .expect("listed");
        serde_json::from_value::<ListSessionsResponse>(listed)
            .expect("sessions")
            .sessions
    }

    /// Paseo loads the parent to answer, so asking for a closed agent would resume it.
    #[tokio::test]
    async fn a_closed_or_errored_agent_is_not_seeded() {
        let reports: Reports = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut closed = paseo_agent("c1", "claude");
        closed["status"] = json!("closed");
        let mut errored = paseo_agent("e1", "claude");
        errored["status"] = json!("error");
        let answer = paseo(vec![closed, errored, paseo_agent("a1", "claude")], &reports);
        let asked = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = Arc::clone(&asked);
        let (upstream, _) = crate::upstream::fake(move |request| {
            if request["type"] == "agent.provider_subagents.list.request" {
                seen.lock()
                    .expect("unpoisoned")
                    .push(request["parentAgentId"].clone());
            }
            answer(request)
        });
        Hub::start(upstream, ServerInfo::default())
            .await
            .expect("started");

        assert_eq!(*asked.lock().expect("unpoisoned"), [json!("a1")]);
    }

    #[tokio::test]
    async fn every_active_agent_is_seeded_with_its_subagents() {
        let running = json!({
            "id": "s1", "parentAgentId": "a1", "provider": "claude", "title": null,
            "description": null, "status": "running", "createdAt": "2026-10-11T12:00:00Z",
            "updatedAt": "2026-10-11T12:00:00Z", "toolCallId": null,
        });
        let mut busy = paseo_agent("a1", "claude");
        busy["status"] = json!("running");
        let reply = json!({"type": "agent.provider_subagents.list.response",
                           "payload": {"subagents": [running], "error": null}});

        let rows = row_after_seed(reply, vec![busy]).await;

        assert_eq!(rows[0].uniji.background, Some(1));
    }

    #[tokio::test]
    async fn a_refused_subagent_seed_leaves_the_row_without_background() {
        let reply = json!({"type": "agent.provider_subagents.list.response",
                           "payload": {"subagents": [], "error": "no such agent"}});

        let rows = row_after_seed(reply, vec![paseo_agent("a1", "claude")]).await;

        assert_eq!(rows[0].uniji.background, None);
    }

    #[tokio::test]
    async fn the_seed_keeps_only_subagents_of_listed_agents() {
        let running = |parent: &str| {
            json!({
                "id": format!("{parent}-s"), "parentAgentId": parent, "provider": "claude",
                "title": null, "description": null, "status": "running",
                "createdAt": "2026-10-11T12:00:00Z", "updatedAt": "2026-10-11T12:00:00Z",
                "toolCallId": null,
            })
        };
        let mut busy = paseo_agent("a1", "claude");
        busy["status"] = json!("running");
        let reports: Reports = Arc::new(std::sync::Mutex::new(Vec::new()));
        let answer = paseo(vec![busy], &reports);
        let subagents = json!([running("a1"), running("ghost")]);
        let (upstream, _) = crate::upstream::fake(move |request| {
            if request["type"] == "agent.provider_subagents.list.request" {
                return vec![json!({"type": "agent.provider_subagents.list.response",
                                   "payload": {"parentAgentId": request["parentAgentId"],
                                               "subagents": subagents, "error": null}})];
            }
            answer(request)
        });

        let hub = Hub::start(upstream, ServerInfo::default())
            .await
            .expect("started");

        let inner = hub.inner.lock().await;
        assert!(inner.subagents.contains_key("a1"));
        assert!(!inner.subagents.contains_key("ghost"));
    }

    #[tokio::test]
    async fn marking_read_clears_paseo_attention() {
        let cleared = Arc::new(std::sync::Mutex::new(Vec::new()));
        let reports: Reports = Arc::new(std::sync::Mutex::new(Vec::new()));
        let answer = paseo(vec![paseo_agent("a1", "claude")], &reports);
        let seen = Arc::clone(&cleared);
        let (upstream, _) = crate::upstream::fake(move |request| {
            if request["type"] == "clear_agent_attention" {
                seen.lock().expect("unpoisoned").push(request.clone());
            }
            answer(request)
        });
        let hub = Hub::start(upstream, ServerInfo::default())
            .await
            .expect("started");

        let answered = hub
            .mark_read(MarkReadRequest {
                session_id: "a1".to_string(),
            })
            .await
            .expect("answered");

        assert_eq!(answered, json!({}));
        let cleared = cleared.lock().expect("unpoisoned");
        assert_eq!(cleared.len(), 1);
        assert_eq!(cleared[0]["agentId"], "a1");
        assert!(
            cleared[0]["requestId"].is_string(),
            "or Paseo never replies"
        );
    }

    #[tokio::test]
    async fn a_cancel_or_options_naming_an_unlisted_session_is_unknown_session() {
        let (hub, _) = hub_with_agent("idle", json!([])).await;
        for (verb, mut params) in [
            (
                uniji_protocol::method::TOOL_CALL_CANCEL,
                json!({"toolCallId": "call"}),
            ),
            (
                uniji_protocol::method::TERMINAL_CANCEL,
                json!({"terminalId": "term"}),
            ),
            (uniji_protocol::method::SESSION_OPTIONS, json!({})),
        ] {
            params["sessionId"] = json!("nope");
            let refused = uniji_server::serve::dispatch(&*hub, &hub.connected(), verb, params)
                .await
                .expect_err(verb);
            assert_eq!(refused, RpcError::unknown_session("nope"), "{verb}");
        }
    }

    #[tokio::test]
    async fn a_cancel_naming_a_listed_session_is_invalid_params() {
        let (hub, _) = hub_with_agent("idle", json!([])).await;
        for (verb, mut params) in [
            (
                uniji_protocol::method::TOOL_CALL_CANCEL,
                json!({"toolCallId": "call"}),
            ),
            (
                uniji_protocol::method::TERMINAL_CANCEL,
                json!({"terminalId": "term"}),
            ),
        ] {
            params["sessionId"] = json!("a1");
            let refused = uniji_server::serve::dispatch(&*hub, &hub.connected(), verb, params)
                .await
                .expect_err(verb);
            assert_eq!(refused.code, error_code::INVALID_PARAMS, "{verb}");
        }
    }

    #[tokio::test]
    async fn marking_read_an_unknown_session_is_refused() {
        let (hub, requested) = hub_with_agent("idle", json!([])).await;
        let refused = hub
            .mark_read(MarkReadRequest {
                session_id: "nope".to_string(),
            })
            .await
            .expect_err("refused");
        assert_eq!(refused, RpcError::unknown_session("nope"));
        assert!(!sent(&requested, "clear_agent_attention"));
    }

    #[tokio::test]
    async fn a_cancel_right_after_a_prompt_reaches_paseo() {
        let (hub, requested) = hub_with_agent("idle", json!([])).await;
        hub.prompt(PromptRequest::text("a1", "go"))
            .await
            .expect("prompted");
        hub.cancel(CancelSessionNotification::new("a1".to_string()))
            .await
            .expect("forwarded");
        assert!(sent(&requested, "cancel_agent_request"));
    }

    #[tokio::test]
    async fn an_idle_update_newer_than_the_send_ends_the_turn_in_flight() {
        let (hub, _) = hub_with_agent("idle", json!([])).await;
        hub.prompt(PromptRequest::text("a1", "go"))
            .await
            .expect("prompted");
        let mut idle = agent("a1", "2099-01-01T00:00:00Z");
        idle.status = "idle".to_string();
        Hub::upsert(&mut *hub.inner.lock().await, idle, &mut Vec::new());
        let refused = hub
            .cancel(CancelSessionNotification::new("a1".to_string()))
            .await
            .expect_err("refused");
        assert_eq!(
            refused.code,
            uniji_protocol::envelope::error_code::NO_TURN_RUNNING
        );
    }

    #[tokio::test]
    async fn a_turns_start_keeps_the_last_error_and_its_end_clears_it() {
        let (hub, _) = hub_with_agent("idle", json!([])).await;
        let mut heard = Vec::new();
        for (at, status, error) in [
            ("2099-01-01T00:00:00Z", "idle", Some("out of quota")),
            ("2099-01-01T00:00:01Z", "running", None),
            ("2099-01-01T00:00:02Z", "idle", None),
        ] {
            let mut agent = agent("a1", at);
            agent.status = status.to_string();
            agent.last_error = error.map(str::to_string);
            let mut inner = hub.inner.lock().await;
            Hub::upsert(&mut inner, agent, &mut Vec::new());
            heard.push(inner.summaries["a1"].uniji.last_error.clone());
        }
        let quota = Some("out of quota".to_string());
        assert_eq!(heard, [quota.clone(), quota, None]);
    }

    /// `a1` open, so a fold exists; with `echo`, Paseo pushes the user entry
    /// for each message it is sent, before answering the send.
    async fn opened_hub(echo: bool) -> Arc<Hub> {
        opened_hub_among(vec![paseo_agent("a1", "claude")], echo).await
    }

    async fn opened_hub_among(agents: Vec<Value>, echo: bool) -> Arc<Hub> {
        let reports: Reports = Arc::new(std::sync::Mutex::new(Vec::new()));
        let answer = paseo(agents, &reports);
        let (push, pushes) = tokio::sync::mpsc::unbounded_channel();
        let (upstream, _) = crate::upstream::fake(move |request| {
            if echo && request["type"] == "send_agent_message_request" {
                let _ = push.send(json!({"type": "agent_stream", "payload": {
                    "agentId": "a1", "timestamp": "2026-10-12T08:00:00Z",
                    "event": {"type": "timeline", "turnId": "t1", "item": {
                        "type": "user_message", "text": request["text"],
                        "clientMessageId": request["messageId"],
                    }},
                }}));
            }
            answer(request)
        });
        let hub = Hub::start(upstream, ServerInfo::default())
            .await
            .expect("started");
        tokio::spawn(Arc::clone(&hub).pump(pushes));
        hub.open_session(
            OpenSessionRequest {
                session_id: "a1".into(),
                limit: None,
            },
            &SnapshotHold::none(),
        )
        .await
        .expect("opened");
        hub
    }

    fn user_message(turn_id: &str, text: &str, client_message_id: &Value) -> Value {
        json!({"type": "agent_stream", "payload": {
            "agentId": "a1", "timestamp": "2026-10-18T09:44:00Z",
            "event": {"type": "timeline", "turnId": turn_id, "item": {
                "type": "user_message", "text": text, "clientMessageId": client_message_id,
            }},
        }})
    }

    fn turn_event(kind: &str, turn_id: &str) -> Value {
        json!({"type": "agent_stream", "payload": {
            "agentId": "a1", "timestamp": "2026-10-18T09:44:00Z",
            "event": {"type": kind, "turnId": turn_id},
        }})
    }

    /// `a1` open and running turn `t1`; `on_steer` is what Paseo pushes for
    /// a steer's message id before answering it.
    async fn steering_hub(on_steer: fn(&Value) -> Vec<Value>) -> Arc<Hub> {
        steering_hub_beside(Vec::new(), on_steer).await
    }

    async fn steering_hub_beside(
        others: Vec<Value>,
        on_steer: fn(&Value) -> Vec<Value>,
    ) -> Arc<Hub> {
        let reports: Reports = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut agent = paseo_agent("a1", "claude");
        agent["status"] = json!("running");
        let answer = paseo([vec![agent], others].concat(), &reports);
        let (push, pushes) = tokio::sync::mpsc::unbounded_channel();
        let first = push.clone();
        let (upstream, _) = crate::upstream::fake(move |request| {
            if request["activeTurnBehavior"] == "steer" {
                for frame in on_steer(&request["messageId"]) {
                    let _ = push.send(frame);
                }
            }
            answer(request)
        });
        let hub = Hub::start(upstream, ServerInfo::default())
            .await
            .expect("started");
        tokio::spawn(Arc::clone(&hub).pump(pushes));
        hub.open_session(
            OpenSessionRequest {
                session_id: "a1".into(),
                limit: None,
            },
            &SnapshotHold::none(),
        )
        .await
        .expect("opened");
        let _ = first.send(user_message("t1", "go", &json!("theirs")));
        hub
    }

    #[tokio::test]
    async fn an_open_answers_the_rows_status() {
        for (of_paseo, status) in [
            ("running", "running"),
            ("idle", "idle"),
            ("closed", "_sh.uniji/asleep"),
            ("error", "_sh.uniji/lost"),
        ] {
            let mut agent = paseo_agent("a1", "claude");
            agent["status"] = json!(of_paseo);
            let (upstream, _) = crate::upstream::fake(paseo(vec![agent], &Reports::default()));
            let hub = Hub::start(upstream, ServerInfo::default())
                .await
                .expect("started");
            let opened = hub
                .open_session(
                    OpenSessionRequest {
                        session_id: "a1".into(),
                        limit: None,
                    },
                    &SnapshotHold::none(),
                )
                .await
                .expect("opened");
            assert_eq!(opened["state"], status);
        }
    }

    fn turn_ends(entries: &[uniji_protocol::entry::TranscriptEntry]) -> usize {
        entries
            .iter()
            .filter(|entry| matches!(entry.body, EntryBody::TurnEnd(_)))
            .count()
    }

    async fn transcript(hub: &Hub) -> Vec<uniji_protocol::entry::TranscriptEntry> {
        let opened = hub
            .open_session(
                OpenSessionRequest {
                    session_id: "a1".into(),
                    limit: None,
                },
                &SnapshotHold::none(),
            )
            .await
            .expect("opened");
        serde_json::from_value::<OpenSessionResponse>(opened)
            .expect("an opened session")
            .transcript
    }

    #[tokio::test]
    async fn a_steer_paseo_records_in_the_running_turn_joins_it() {
        let hub = steering_hub(|id| vec![user_message("t1", "and the tests", id)]).await;
        let answered = message_id_of(hub.steer(steer_params()).await);
        let entries = transcript(&hub).await;
        assert_eq!(turn_ends(&entries), 0);
        assert_eq!(user_message_ids(&hub).await.last(), Some(&answered));
    }

    #[tokio::test]
    async fn a_steer_naming_a_sender_folds_as_its_session_message() {
        let mut parent = paseo_agent("b1", "claude");
        parent["title"] = json!("Fix login");
        let hub = steering_hub_beside(vec![parent], |id| {
            vec![user_message("t1", "and the tests", id)]
        })
        .await;
        let mut steer = steer_params();
        uniji_protocol::prompt::name_sender(&mut steer.meta, "b1".into());
        hub.steer(steer).await.expect("steered");
        assert_eq!(prompt_senders(&hub).await, [None, Some("b1".to_string())]);
    }

    #[tokio::test]
    async fn events_lost_to_lag_do_not_hide_a_recorded_message() {
        let timeline = |value: Value| -> crate::wire::TimelineItem {
            serde_json::from_value(value).expect("an item")
        };
        let mut transcript = Transcript::new("a1".into(), None);
        transcript.apply(
            &timeline(json!({"type": "assistant_message", "text": "a"})),
            Some("t1"),
            1,
        );
        let (events, mut receiver) = broadcast::channel(1);
        let mut emitted = transcript.close_open_turn(END_TURN, 2);
        emitted.extend(transcript.apply(
            &timeline(json!({"type": "user_message", "text": "go", "clientMessageId": "m1"})),
            Some("t2"),
            3,
        ));
        for event in emitted {
            let _ = events.send(event);
        }
        tokio::time::timeout(Duration::from_secs(1), recorded(&mut receiver, "a1", "m1"))
            .await
            .expect("the entry was read");
    }

    #[tokio::test]
    async fn a_steer_paseo_replaces_the_turn_with_opens_the_next() {
        let hub = steering_hub(|id| {
            vec![
                turn_event("turn_canceled", "t1"),
                turn_event("turn_started", "t2"),
                user_message("t2", "and the tests", id),
            ]
        })
        .await;
        let answered = message_id_of(hub.steer(steer_params()).await);
        assert_eq!(turn_ends(&transcript(&hub).await), 1);
        assert_eq!(user_message_ids(&hub).await.last(), Some(&answered));
    }

    async fn user_message_ids(hub: &Hub) -> Vec<String> {
        let opened = hub
            .open_session(
                OpenSessionRequest {
                    session_id: "a1".into(),
                    limit: None,
                },
                &SnapshotHold::none(),
            )
            .await
            .expect("opened");
        serde_json::from_value::<OpenSessionResponse>(opened)
            .expect("an opened session")
            .transcript
            .iter()
            .filter_map(|entry| match &entry.body {
                EntryBody::UserMessage(message) => Some(message.message_id.to_string()),
                _ => None,
            })
            .collect()
    }

    fn accepted(reply: Reply) -> String {
        serde_json::from_value::<uniji_protocol::prompt::PromptResponse>(reply.expect("prompted"))
            .expect("a prompt-accepted result")
            .message_id
            .to_string()
    }

    #[tokio::test]
    async fn a_prompt_is_answered_with_the_id_of_the_user_message_it_records() {
        let hub = opened_hub(true).await;
        let sent = accepted(hub.prompt(PromptRequest::text("a1", "go")).await);
        assert_eq!(user_message_ids(&hub).await, [sent]);
    }

    /// Each prompt's sending session, `None` for a person's.
    async fn prompt_senders(hub: &Hub) -> Vec<Option<String>> {
        let opened = hub
            .open_session(
                OpenSessionRequest {
                    session_id: "a1".into(),
                    limit: None,
                },
                &SnapshotHold::none(),
            )
            .await
            .expect("opened");
        serde_json::from_value::<OpenSessionResponse>(opened)
            .expect("an opened session")
            .transcript
            .iter()
            .filter_map(|entry| match &entry.body {
                EntryBody::UserMessage(_) => Some(None),
                EntryBody::SessionMessage(message) => {
                    Some(message.sender_session_id.value().map(ToString::to_string))
                }
                _ => None,
            })
            .collect()
    }

    async fn hub_beside_a_titled_sender() -> Arc<Hub> {
        let mut parent = paseo_agent("b1", "claude");
        parent["title"] = json!("Fix login");
        opened_hub_among(vec![paseo_agent("a1", "claude"), parent], true).await
    }

    #[tokio::test]
    async fn a_prompt_naming_a_sender_folds_as_its_session_message() {
        let hub = hub_beside_a_titled_sender().await;
        let mut prompt = PromptRequest::text("a1", "go");
        uniji_protocol::prompt::name_sender(&mut prompt.meta, "b1".into());
        accepted(hub.prompt(prompt).await);
        assert_eq!(prompt_senders(&hub).await, [Some("b1".to_string())]);
    }

    #[tokio::test]
    async fn a_prompt_naming_no_sender_records_none() {
        let hub = hub_beside_a_titled_sender().await;
        accepted(hub.prompt(PromptRequest::text("a1", "go")).await);
        assert_eq!(prompt_senders(&hub).await, [None]);
    }

    #[tokio::test]
    async fn a_prompt_naming_an_unlisted_sender_is_refused() {
        let hub = hub_beside_a_titled_sender().await;
        let mut prompt = PromptRequest::text("a1", "go");
        uniji_protocol::prompt::name_sender(&mut prompt.meta, "gone".into());
        let refused = hub.prompt(prompt).await.expect_err("refused");
        assert_eq!(
            refused.code,
            uniji_protocol::envelope::error_code::INVALID_PARAMS
        );
        assert_eq!(prompt_senders(&hub).await, Vec::<Option<_>>::new());
    }

    #[tokio::test(start_paused = true)]
    async fn a_prompt_paseo_never_echoes_is_answered_after_the_wait() {
        let hub = opened_hub(false).await;
        let started = Instant::now();
        let sent = accepted(hub.prompt(PromptRequest::text("a1", "go")).await);
        assert!(sent.starts_with("uniji-"), "{sent}");
        assert!(started.elapsed() >= RECORD_WAIT);
        assert_eq!(user_message_ids(&hub).await, Vec::<String>::new());
    }

    #[tokio::test]
    async fn a_cancel_on_an_idle_session_is_refused_and_never_sent() {
        let (hub, requested) = hub_with_agent("idle", json!([])).await;
        let refused = hub
            .cancel(CancelSessionNotification::new("a1".to_string()))
            .await
            .expect_err("refused");
        assert_eq!(
            refused.code,
            uniji_protocol::envelope::error_code::NO_TURN_RUNNING
        );
        assert!(!sent(&requested, "cancel_agent_request"));
    }

    /// A translator keeping under `dir`, whose Paseo's timeline for `a1` is `history`.
    async fn kept_hub(dir: &Path, history: Vec<Value>, failing: Option<&'static str>) -> Arc<Hub> {
        let reports: Reports = Arc::new(std::sync::Mutex::new(Vec::new()));
        let answer = paseo(vec![paseo_agent("a1", "claude")], &reports);
        let (upstream, _) = crate::upstream::fake(move |request| {
            if failing.is_some_and(|kind| request["type"] == kind) {
                return vec![json!({"type": "rpc_error", "payload": {"error": "agent gone"}})];
            }
            if request["type"] == "fetch_agent_timeline_request" {
                return vec![json!({"type": "fetch_agent_timeline_response",
                                   "payload": {"entries": history}})];
            }
            answer(request)
        });
        Hub::start_hosted(
            upstream,
            ServerInfo::default(),
            Host::local(),
            Kept::open(dir.to_path_buf()),
        )
        .await
        .expect("started")
    }

    fn attaching(upload: &str) -> PromptRequest {
        PromptRequest::new(
            "a1",
            vec![
                uniji_protocol::prompt::ContentBlock::from("look"),
                uniji_protocol::prompt::ContentBlock::Image(
                    uniji_protocol::prompt::ImageContent::new(
                        data_encoding::BASE64.encode(&png(3, 2)),
                        "image/png",
                    ),
                ),
                uniji_protocol::prompt::ContentBlock::ResourceLink(
                    uniji_protocol::prompt::ResourceLink::new(
                        "a.txt",
                        uniji_protocol::prompt::upload_uri(upload),
                    ),
                ),
            ],
        )
    }

    fn links_of(entries: &[uniji_protocol::entry::TranscriptEntry]) -> (Vec<String>, Vec<String>) {
        let body = entries
            .iter()
            .find(|entry| matches!(entry.body, EntryBody::UserMessage(_)))
            .map(|entry| serde_json::to_value(&entry.body).expect("serialises"))
            .expect("a user message");
        let blocks = body["content"].as_array().cloned().unwrap_or_default();
        let field = |name: &str| {
            blocks
                .iter()
                .filter_map(|block| block[name].as_str().map(str::to_string))
                .collect()
        };
        (field("text"), field("uri"))
    }

    #[tokio::test]
    async fn a_restarted_translator_folds_a_prompt_back_into_its_attachments() {
        let state = tempfile::tempdir().expect("a temp dir");
        let host = tempfile::tempdir().expect("a temp dir");
        let file = host.path().join("a.txt");
        std::fs::write(&file, "hi").expect("writes");
        let before = kept_hub(state.path(), Vec::new(), None).await;
        before.inner.lock().await.kept.keep_upload(
            "a1",
            "u1".into(),
            json!({"type": "uploaded_file", "id": "u1", "mimeType": "text/plain",
                "path": file.display().to_string()}),
        );
        let sent = accepted(before.prompt(attaching("u1")).await);
        drop(before);

        let paseo_text = format!("look\n\n{}", file.display());
        let after = kept_hub(
            state.path(),
            vec![json!({"item": {"type": "user_message", "text": paseo_text,
                                 "clientMessageId": sent},
                        "turnId": "t1", "timestamp": "2026-10-20T09:00:00Z",
                        "seqStart": 1, "seqEnd": 1})],
            None,
        )
        .await;

        let (texts, uris) = links_of(&transcript(&after).await);
        assert_eq!(texts, ["look"]);
        assert_eq!(uris.len(), 2, "{uris:?}");
        assert_eq!(uris[1], uniji_protocol::prompt::upload_uri("u1"));
        let (image, mime) = blob_of(embedded_fetch(&after, &uris[0], None).await);
        assert_eq!(
            (media::dimensions(&image), mime.as_str()),
            (Some((3, 2)), "image/png")
        );
        let (upload, _) = blob_of(embedded_fetch(&after, &uris[1], None).await);
        assert_eq!(upload, b"hi");
    }

    #[tokio::test]
    async fn another_sessions_upload_is_refused_in_a_prompt() {
        let state = tempfile::tempdir().expect("a temp dir");
        let hub = kept_hub(state.path(), Vec::new(), None).await;
        let file = json!({"type": "uploaded_file", "id": "u1"});
        hub.inner
            .lock()
            .await
            .kept
            .keep_upload("a2", "u1".into(), file.clone());

        let refused = hub.prompt(attaching("u1")).await.expect_err("a2's");
        assert_eq!(refused.reason(), Some("uploadGone"));

        hub.inner
            .lock()
            .await
            .kept
            .keep_upload("a1", "u1".into(), file);
        accepted(hub.prompt(attaching("u1")).await);
    }

    #[tokio::test]
    async fn a_prompt_paseo_refuses_keeps_nothing() {
        let state = tempfile::tempdir().expect("a temp dir");
        let hub = kept_hub(state.path(), Vec::new(), Some("send_agent_message_request")).await;
        hub.inner.lock().await.kept.keep_upload(
            "a1",
            "u1".into(),
            json!({"type": "uploaded_file", "id": "u1"}),
        );

        let refused = hub.prompt(attaching("u1")).await.expect_err("refused");

        assert_eq!(
            refused.code,
            uniji_protocol::envelope::error_code::AGENT_UNAVAILABLE
        );
        assert!(
            hub.inner
                .lock()
                .await
                .kept
                .echoes()
                .lock()
                .expect("unpoisoned")
                .is_empty()
        );
        for kept in ["prompts", "images"] {
            let left = std::fs::read_dir(state.path().join(kept))
                .expect("a directory")
                .count();
            assert_eq!(left, 0, "{kept}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_prompt_whose_reply_is_lost_keeps_its_attachments() {
        let reports: Reports = Arc::new(std::sync::Mutex::new(Vec::new()));
        let answer = paseo(vec![paseo_agent("a1", "claude")], &reports);
        let (upstream, _) = crate::upstream::fake(move |request| {
            if request["type"] == "send_agent_message_request" {
                return Vec::new();
            }
            answer(request)
        });
        let hub = Hub::start(upstream, ServerInfo::default())
            .await
            .expect("started");
        hub.inner.lock().await.kept.keep_upload(
            "a1",
            "u1".into(),
            json!({"type": "uploaded_file", "id": "u1"}),
        );

        hub.prompt(attaching("u1")).await.expect_err("timed out");

        let kept = hub.inner.lock().await.kept.echoes();
        assert_eq!(kept.lock().expect("unpoisoned").len(), 1);
    }

    type Sent = Arc<std::sync::Mutex<Vec<Value>>>;

    const REWOUND: &str = r#"{"agentId": "a1", "ok": true, "error": null}"#;

    /// Paseo with `a1` advertising `capabilities`, answering every rewind with `reply`.
    async fn rewind_hub(status: &str, capabilities: Value, reply: &str) -> (Arc<Hub>, Sent) {
        rewind_hub_answering(status, capabilities, Some(reply), None).await
    }

    /// `reply: None` never answers, so the request times out.
    async fn rewind_hub_answering(
        status: &str,
        capabilities: Value,
        reply: Option<&str>,
        delay: Option<Duration>,
    ) -> (Arc<Hub>, Sent) {
        let reports: Reports = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut agent = paseo_agent("a1", "claude");
        agent["status"] = json!(status);
        agent["capabilities"] = capabilities;
        let answer = paseo(vec![agent], &reports);
        let reply: Option<Value> = reply.map(|reply| serde_json::from_str(reply).expect("JSON"));
        let sent: Sent = Arc::default();
        let log = Arc::clone(&sent);
        let delayed = delay.map(|delay| ("agent.rewind.request", delay));
        let (upstream, _) = crate::upstream::fake_delaying(delayed, move |request| {
            if request["type"] == "agent.rewind.request" {
                log.lock().expect("unpoisoned").push(request.clone());
                return reply
                    .iter()
                    .map(|reply| json!({"type": "agent.rewind.response", "payload": reply}))
                    .collect();
            }
            answer(request)
        });
        let hub = Hub::start(upstream, ServerInfo::default())
            .await
            .expect("started");
        (hub, sent)
    }

    fn rewind_to_m1(mode: RewindMode) -> RewindRequest {
        RewindRequest {
            session_id: "a1".into(),
            message_id: "m1".into(),
            mode,
        }
    }

    fn replaced_count(events: &[Event]) -> usize {
        events
            .iter()
            .filter(|event| matches!(event, Event::TranscriptReplaced(params) if params.session_id == "a1"))
            .count()
    }

    #[tokio::test]
    async fn a_rewind_reaches_paseo_and_tells_clients_to_reread() {
        let caps = json!({"supportsRewindConversation": true});
        let (hub, sent) = rewind_hub("idle", caps, REWOUND).await;
        let mut events = hub.events.subscribe();

        let reply = hub.rewind(rewind_to_m1(RewindMode::Conversation)).await;

        assert_eq!(reply.expect("rewound"), json!({}));
        assert_eq!(
            replaced_count(&drained(&mut events)),
            1,
            "pushed before the reply"
        );
        let sent = sent.lock().expect("unpoisoned");
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0]["agentId"], "a1");
        assert_eq!(sent[0]["messageId"], "m1");
        assert_eq!(sent[0]["mode"], "conversation");
    }

    #[tokio::test]
    async fn a_rewind_forgets_the_links_kept_from_the_rewound_turn_on() {
        let caps = json!({"supportsRewindConversation": true});
        let (hub, _) = rewind_hub("idle", caps, REWOUND).await;
        let mut transcript = Transcript::new("a1".into(), None);
        for (turn, id) in [("t1", "m0"), ("t2", "m1")] {
            transcript.apply(
                &serde_json::from_value(
                    json!({"type": "user_message", "text": "go", "messageId": id}),
                )
                .expect("item"),
                Some(turn),
                1,
            );
        }
        let turns: Vec<TurnIndex> = transcript
            .entries()
            .iter()
            .map(|entry| entry.turn)
            .collect();
        let at = |turn: TurnIndex| {
            json!({"entry": 1, "turn": turn, "gained": {"links": {"text": "`a.md`", "nth": 0,
                "links": [{"start": 1, "end": 5, "uri": "uniji://file/w/a.md"}]}}})
        };
        let linked: Vec<file_links::Linked> =
            serde_json::from_value(json!([at(turns[0]), at(*turns.last().expect("a prompt"))]))
                .expect("links");
        {
            let mut inner = hub.inner.lock().await;
            inner.kept.keep_links("a1", &linked);
            inner.transcripts.insert("a1".into(), transcript);
        }

        hub.rewind(rewind_to_m1(RewindMode::Conversation))
            .await
            .expect("rewound");

        assert_eq!(hub.inner.lock().await.kept.links("a1"), &linked[..1]);
    }

    #[tokio::test]
    async fn a_files_rewind_leaves_the_transcript_alone() {
        let caps = json!({"supportsRewindFiles": true});
        let (hub, sent) = rewind_hub("idle", caps, REWOUND).await;
        let mut events = hub.events.subscribe();

        hub.rewind(rewind_to_m1(RewindMode::Files))
            .await
            .expect("rewound");

        assert_eq!(replaced_count(&drained(&mut events)), 0);
        assert_eq!(sent.lock().expect("unpoisoned")[0]["mode"], "files");
    }

    #[tokio::test]
    async fn a_refused_rewind_reports_paseos_reason() {
        let reason = "Cannot rewind before the provider acknowledges the submitted prompt";
        let reply = json!({"agentId": "a1", "ok": false, "error": reason}).to_string();
        let caps = json!({"supportsRewindBoth": true});
        let (hub, _) = rewind_hub("idle", caps, &reply).await;
        let mut events = hub.events.subscribe();

        let refused = hub
            .rewind(rewind_to_m1(RewindMode::Both))
            .await
            .expect_err("refused");

        assert!(refused.message.contains(reason), "{}", refused.message);
        assert_eq!(replaced_count(&drained(&mut events)), 0);
    }

    #[tokio::test]
    async fn a_refusal_without_a_reason_is_still_a_refusal() {
        let reply = r#"{"agentId": "a1", "ok": false, "error": null}"#;
        let caps = json!({"supportsRewindConversation": true});
        let (hub, _) = rewind_hub("idle", caps, reply).await;

        let refused = hub.rewind(rewind_to_m1(RewindMode::Conversation)).await;

        assert!(refused.is_err(), "{refused:?}");
    }

    #[tokio::test]
    async fn a_rewind_in_a_mode_the_agent_lacks_is_refused() {
        let caps = json!({"supportsRewindConversation": true});
        let (hub, sent) = rewind_hub("idle", caps, REWOUND).await;

        for mode in [RewindMode::Both, RewindMode::Other("all".into())] {
            let refused = hub.rewind(rewind_to_m1(mode)).await.expect_err("refused");
            assert!(refused.is_rewind_unsupported(), "{refused:?}");
        }
        assert!(sent.lock().expect("unpoisoned").is_empty());
    }

    #[tokio::test]
    async fn a_rewind_during_a_running_turn_reaches_paseo() {
        let caps = json!({"supportsRewindConversation": true});
        let (hub, sent) = rewind_hub("running", caps, REWOUND).await;

        hub.rewind(rewind_to_m1(RewindMode::Conversation))
            .await
            .expect("rewound");

        assert_eq!(sent.lock().expect("unpoisoned").len(), 1);
    }

    #[tokio::test]
    async fn a_rewind_its_client_abandons_still_tells_clients_to_reread() {
        let caps = json!({"supportsRewindConversation": true});
        let delay = Some(Duration::from_millis(200));
        let (hub, sent) = rewind_hub_answering("idle", caps, Some(REWOUND), delay).await;
        let mut events = hub.events.subscribe();
        let asking = tokio::spawn({
            let hub = Arc::clone(&hub);
            async move { hub.rewind(rewind_to_m1(RewindMode::Conversation)).await }
        });
        tokio::time::timeout(HEARD, async {
            while sent.lock().expect("unpoisoned").is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the rewind reached paseo");

        asking.abort();

        assert_eq!(
            transcript_replaced(&mut events, HEARD).await.as_deref(),
            Some("a1")
        );
    }

    #[tokio::test]
    async fn a_rewind_paseo_never_answers_is_read_as_replaced() {
        let caps = json!({"supportsRewindConversation": true});
        let (hub, _) = rewind_hub_answering("idle", caps, None, None).await;
        let mut events = hub.events.subscribe();

        let unanswered = hub.rewind(rewind_to_m1(RewindMode::Conversation)).await;

        assert!(unanswered.is_err(), "{unanswered:?}");
        assert_eq!(replaced_count(&drained(&mut events)), 1);
    }

    #[tokio::test]
    async fn a_replacement_after_our_own_rewind_pushes_again_harmlessly() {
        let caps = json!({"supportsRewindConversation": true});
        let (hub, _) = rewind_hub("idle", caps, REWOUND).await;
        let (pushes, inbox) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(Arc::clone(&hub).pump(inbox));
        let mut events = hub.events.subscribe();
        hub.rewind(rewind_to_m1(RewindMode::Conversation))
            .await
            .expect("rewound");

        pushes
            .send(json!({"type": "agent.timeline.replacement",
                "payload": {"agentId": "a1", "epoch": "e2"}}))
            .expect("pump alive");

        assert_eq!(
            transcript_replaced(&mut events, HEARD).await.as_deref(),
            Some("a1")
        );
        assert_eq!(
            transcript_replaced(&mut events, HEARD).await.as_deref(),
            Some("a1")
        );
    }

    const FORKING: ServerInfo = ServerInfo {
        features: crate::upstream::Features {
            usage_sources: false,
            fork_context: true,
            fork_context_cursor: true,
        },
        version: None,
        hostname: None,
    };

    const FORKING_WITHOUT_CURSOR: ServerInfo = ServerInfo {
        features: crate::upstream::Features {
            usage_sources: false,
            fork_context: true,
            fork_context_cursor: false,
        },
        version: None,
        hostname: None,
    };

    fn chat_history() -> Value {
        json!({"type": "text", "mimeType": "text/plain", "contextKind": "chat_history",
               "title": "Chat history", "text": "<chat-history-summary>go</chat-history-summary>"})
    }

    fn fork_context(attachment: &Value, error: Option<&str>) -> Value {
        json!({"agentId": "a1", "attachment": attachment, "itemCount": 2,
               "boundaryMessageId": null, "boundaryCursor": null, "error": error})
    }

    fn fork_timeline() -> Value {
        fork_timeline_ending("m1")
    }

    /// `m0`, answered by `r1` (rows 2–4), then a prompt with `last_id`.
    fn fork_timeline_ending(last_id: &str) -> Value {
        let row = |item: Value, start: u64, end: u64| {
            json!({"item": item, "turnId": "t1", "timestamp": "2026-10-26T10:00:00Z",
                   "seqStart": start, "seqEnd": end})
        };
        json!({"epoch": "e1", "hasNewer": false, "entries": [
            row(json!({"type": "user_message", "text": "go", "messageId": "m0"}), 1, 1),
            row(json!({"type": "assistant_message", "text": "done", "messageId": "r1"}), 2, 4),
            row(json!({"type": "user_message", "text": "again", "messageId": last_id}), 5, 5),
        ]})
    }

    async fn fork_hub(info: ServerInfo, context: Value) -> (Arc<Hub>, Sent) {
        fork_hub_over(info, context, fork_timeline()).await
    }

    async fn fork_hub_over(info: ServerInfo, context: Value, timeline: Value) -> (Arc<Hub>, Sent) {
        let reports: Reports = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut agent = paseo_agent("a1", "claude");
        agent["workspaceId"] = json!("w1");
        agent["model"] = json!("opus");
        agent["currentModeId"] = json!("plan");
        let answer = paseo(vec![agent], &reports);
        let sent: Sent = Arc::default();
        let log = Arc::clone(&sent);
        let (upstream, _) = crate::upstream::fake(move |request| {
            let reply = match request["type"].as_str().unwrap_or_default() {
                "fetch_agent_timeline_request" => timeline.clone(),
                "agent.fork_context.request" => context.clone(),
                "create_agent_request" => json!({"agent": paseo_agent("a2", "claude")}),
                "list_provider_models_request" => {
                    json!({"models": [{"id": "opus", "label": "Opus", "isDefault": true},
                                      {"id": "sonnet", "label": "Sonnet"}]})
                }
                _ => return answer(request),
            };
            log.lock().expect("unpoisoned").push(request.clone());
            vec![json!({"type": "reply", "payload": reply})]
        });
        let hub = Hub::start(upstream, info).await.expect("started");
        (hub, sent)
    }

    fn fork_of_a1(message_id: Option<&str>) -> ForkSessionRequest {
        let fork = ForkSessionRequest::new("a1")
            .with_prompt(vec![ContentBlock::from("Try it with a queue")]);
        match message_id {
            Some(id) => fork.with_message_id(id),
            None => fork,
        }
    }

    fn sent_kinds(sent: &Sent) -> Vec<String> {
        sent.lock()
            .expect("unpoisoned")
            .iter()
            .map(|request| request["type"].as_str().unwrap_or_default().to_string())
            .collect()
    }

    fn sent_one(sent: &Sent, kind: &str) -> Value {
        let sent = sent.lock().expect("unpoisoned");
        let mut of_kind = sent.iter().filter(|request| request["type"] == kind);
        let request = of_kind.next().cloned().expect(kind);
        assert!(of_kind.next().is_none(), "one {kind}");
        request
    }

    #[tokio::test]
    async fn a_paseo_serving_fork_context_grants_a_context_fork() {
        let context = Some(ForkCapability {
            history: vec![uniji_protocol::session::ForkHistory::Context],
        });
        for (info, granted) in [(FORKING, context), (ServerInfo::default(), None)] {
            let (hub, _) = fork_hub(info, Value::Null).await;

            assert_eq!(hub.fork_capability("a1").await.expect("known"), granted);
            let row = hub.inner.lock().await.summaries.get("a1").cloned();
            assert_eq!(row.expect("listed").uniji.capabilities.fork, granted);
        }
    }

    #[tokio::test]
    async fn a_fork_from_a_prompt_cuts_paseos_history_at_the_row_before_it() {
        let (hub, sent) = fork_hub(FORKING, fork_context(&chat_history(), None)).await;

        let reply = hub.fork(fork_of_a1(Some("m1"))).await;

        let forked = reply.expect("forked");
        assert_eq!(forked["sessionId"], "a2");
        assert_eq!(
            forked["_meta"]["sh.uniji/sessionFork"],
            json!({"history": "context"})
        );
        let context = sent_one(&sent, "agent.fork_context.request");
        assert_eq!(context["agentId"], "a1");
        assert_eq!(context["boundaryCursor"], json!({"epoch": "e1", "seq": 4}));
        let create = sent_one(&sent, "create_agent_request");
        assert_eq!(create["config"]["provider"], "claude");
        assert_eq!(create["config"]["cwd"], "/tmp");
        assert_eq!(create["config"]["model"], "opus");
        assert_eq!(create["config"]["modeId"], "plan");
        assert_eq!(create["workspaceId"], "w1");
        assert_eq!(create["initialPrompt"], "Try it with a queue");
        assert_eq!(create["attachments"], json!([chat_history()]));
        assert!(hub.held("a2").await.is_some(), "listed before the reply");
    }

    #[tokio::test]
    async fn a_fork_starts_with_the_values_asked_over_the_sources() {
        let (hub, sent) = fork_hub(FORKING, fork_context(&chat_history(), None)).await;

        hub.fork(ForkSessionRequest {
            config_options: on_sonnet(),
            ..fork_of_a1(None)
        })
        .await
        .expect("forked");

        let create = sent_one(&sent, "create_agent_request");
        assert_eq!(create["config"]["model"], "sonnet");
        assert_eq!(create["config"]["modeId"], "plan");
    }

    #[tokio::test]
    async fn a_fork_without_a_prompt_id_carries_everything_up_to_now() {
        let (hub, sent) = fork_hub(FORKING, fork_context(&chat_history(), None)).await;

        hub.fork(fork_of_a1(None)).await.expect("forked");

        let context = sent_one(&sent, "agent.fork_context.request");
        assert!(context.get("boundaryCursor").is_none());
        assert!(context.get("boundaryMessageId").is_none());
        assert_eq!(
            sent_one(&sent, "create_agent_request")["attachments"],
            json!([chat_history()])
        );
    }

    #[tokio::test]
    async fn a_paseo_without_the_cursor_is_cut_at_the_last_agent_message() {
        let (hub, sent) =
            fork_hub(FORKING_WITHOUT_CURSOR, fork_context(&chat_history(), None)).await;

        hub.fork(fork_of_a1(Some("m1"))).await.expect("forked");

        let context = sent_one(&sent, "agent.fork_context.request");
        assert_eq!(context["boundaryMessageId"], "r1");
        assert!(context.get("boundaryCursor").is_none());
    }

    #[tokio::test]
    async fn a_fork_from_the_first_prompt_carries_no_history() {
        let (hub, sent) = fork_hub(FORKING, fork_context(&chat_history(), None)).await;

        hub.fork(fork_of_a1(Some("m0"))).await.expect("forked");

        assert!(!sent_kinds(&sent).contains(&"agent.fork_context.request".to_string()));
        let create = sent_one(&sent, "create_agent_request");
        assert!(create.get("attachments").is_none());
        assert_eq!(create["initialPrompt"], "Try it with a queue");
    }

    #[tokio::test]
    async fn a_fork_from_a_prompt_the_fold_named_is_found_by_its_place() {
        let timeline = fork_timeline_ending("m0");
        let (hub, sent) = fork_hub_over(
            FORKING,
            fork_context(&chat_history(), None),
            timeline.clone(),
        )
        .await;
        let entries: Vec<crate::wire::TimelineEntry> =
            serde_json::from_value(timeline["entries"].clone()).expect("entries");
        let mut fold = Transcript::new("a1".into(), None);
        fold.seed(&entries, false);
        let minted = fold
            .entries()
            .iter()
            .filter_map(|entry| match &entry.body {
                EntryBody::UserMessage(message) => Some(message.message_id.to_string()),
                _ => None,
            })
            .nth(1)
            .expect("two prompts");
        assert_ne!(minted, "m0", "a reused id is minted afresh");
        hub.inner.lock().await.transcripts.insert("a1".into(), fold);

        hub.fork(fork_of_a1(Some(&minted))).await.expect("forked");

        let context = sent_one(&sent, "agent.fork_context.request");
        assert_eq!(context["boundaryCursor"], json!({"epoch": "e1", "seq": 4}));
    }

    #[tokio::test]
    async fn a_fork_counts_a_prompt_another_agent_sent_when_finding_its_place() {
        let row = |item: Value, start: u64, end: u64| {
            json!({"item": item, "turnId": "t1", "timestamp": "2026-10-26T10:00:00Z",
                   "seqStart": start, "seqEnd": end})
        };
        let timeline = json!({"epoch": "e1", "hasNewer": false, "entries": [
            row(json!({"type": "tool_call", "callId": "paseo-agent-message:p1",
                "name": "agent_message", "status": "completed", "error": null,
                "detail": {"type": "plain_text", "text": "go"},
                "agentMessage": {"event": "message", "sender": {"id": "b1"}, "text": "go"}}), 1, 1),
            row(json!({"type": "assistant_message", "text": "done", "messageId": "r1"}), 2, 4),
            row(json!({"type": "user_message", "text": "again", "messageId": "p1"}), 5, 5),
        ]});
        let (hub, sent) = fork_hub_over(
            FORKING,
            fork_context(&chat_history(), None),
            timeline.clone(),
        )
        .await;
        let entries: Vec<crate::wire::TimelineEntry> =
            serde_json::from_value(timeline["entries"].clone()).expect("entries");
        let mut fold = Transcript::new("a1".into(), None);
        fold.seed(&entries, false);
        let bodies: Vec<&EntryBody> = fold.entries().iter().map(|entry| &entry.body).collect();
        assert!(
            matches!(bodies[0], EntryBody::SessionMessage(_)),
            "{bodies:?}"
        );
        let minted = fold
            .entries()
            .iter()
            .find_map(|entry| match &entry.body {
                EntryBody::UserMessage(message) => Some(message.message_id.to_string()),
                _ => None,
            })
            .expect("the person's prompt");
        assert_ne!(
            minted, "p1",
            "an id the session message holds is minted afresh"
        );
        hub.inner.lock().await.transcripts.insert("a1".into(), fold);

        hub.fork(fork_of_a1(Some(&minted))).await.expect("forked");

        let context = sent_one(&sent, "agent.fork_context.request");
        assert_eq!(context["boundaryCursor"], json!({"epoch": "e1", "seq": 4}));
    }

    #[tokio::test]
    async fn a_fork_from_an_unknown_prompt_is_refused_and_creates_nothing() {
        let (hub, sent) = fork_hub(FORKING, fork_context(&chat_history(), None)).await;

        let refused = hub.fork(fork_of_a1(Some("m9"))).await.expect_err("refused");

        assert_eq!(
            refused.code,
            uniji_protocol::envelope::error_code::INVALID_PARAMS
        );
        assert!(!sent_kinds(&sent).contains(&"create_agent_request".to_string()));
    }

    #[tokio::test]
    async fn a_fork_paseo_cannot_cut_is_refused_with_its_reason_and_creates_nothing() {
        let reason = "Selected timeline position is no longer available.";
        for (context, said) in [
            (fork_context(&Value::Null, Some(reason)), reason),
            (fork_context(&Value::Null, None), "no history"),
        ] {
            let (hub, sent) = fork_hub(FORKING, context).await;

            let refused = hub.fork(fork_of_a1(Some("m1"))).await.expect_err("refused");

            assert!(refused.message.contains(said), "{}", refused.message);
            assert!(!sent_kinds(&sent).contains(&"create_agent_request".to_string()));
            assert!(hub.held("a2").await.is_none());
        }
    }

    #[tokio::test]
    async fn a_fork_given_a_cwd_runs_there_outside_the_sources_workspace() {
        let (hub, sent) = fork_hub(FORKING, fork_context(&chat_history(), None)).await;

        hub.fork(ForkSessionRequest {
            cwd: Some("/elsewhere".into()),
            ..fork_of_a1(None)
        })
        .await
        .expect("forked");

        let create = sent_one(&sent, "create_agent_request");
        assert_eq!(create["config"]["cwd"], "/elsewhere");
        assert!(create.get("workspaceId").is_none());
    }

    /// `count` prompts, each answered, so the fold holds one entry per row and a turn end per turn.
    fn long_timeline(count: u64) -> Value {
        let entries: Vec<Value> = (0..count)
            .map(|at| {
                let turn = format!("t{}", at / 2);
                let item = if at % 2 == 0 {
                    json!({"type": "user_message", "text": format!("prompt {at}"), "messageId": format!("m{at}")})
                } else {
                    json!({"type": "assistant_message", "text": format!("answer {at}")})
                };
                json!({"item": item, "turnId": turn, "timestamp": "2026-11-15T10:00:00Z",
                       "seqStart": at + 1, "seqEnd": at + 1})
            })
            .collect();
        json!({"epoch": "e1", "hasNewer": false, "entries": entries})
    }

    fn timeline_reads(sent: &Sent) -> usize {
        sent.lock()
            .expect("unpoisoned")
            .iter()
            .filter(|request| request["type"] == "fetch_agent_timeline_request")
            .count()
    }

    fn opened_page(reply: Reply) -> OpenSessionResponse {
        serde_json::from_value(reply.expect("opened")).expect("an opened session")
    }

    fn paged(reply: Reply) -> PageResponse {
        serde_json::from_value(reply.expect("paged")).expect("a page")
    }

    fn entry_ids(
        entries: &[uniji_protocol::entry::TranscriptEntry],
    ) -> Vec<uniji_protocol::entry::EntryId> {
        entries.iter().map(|entry| entry.id).collect()
    }

    fn open_a1(limit: Option<u32>) -> OpenSessionRequest {
        OpenSessionRequest {
            session_id: "a1".into(),
            limit,
        }
    }

    fn page_a1(before: uniji_protocol::entry::EntryId, limit: u32) -> PageRequest {
        PageRequest {
            session_id: "a1".into(),
            before,
            limit,
        }
    }

    #[tokio::test]
    async fn pages_walk_back_from_the_open_to_the_transcripts_head() {
        let (hub, sent) =
            fork_hub_over(ServerInfo::default(), json!({}), long_timeline(1_200)).await;

        let opened = opened_page(
            hub.open_session(open_a1(Some(150)), &SnapshotHold::none())
                .await,
        );
        assert_eq!(opened.transcript.len(), 150);
        assert_eq!(
            opened.earlier,
            opened.transcript.first().map(|entry| entry.id)
        );
        let fetched = timeline_reads(&sent);
        let mut read = entry_ids(&opened.transcript);
        let mut earlier = opened.earlier;
        while let Some(before) = earlier {
            let page = paged(hub.page(page_a1(before, 150), &SnapshotHold::none()).await);
            assert!(page.transcript.len() <= 150);
            assert_eq!(page.seq, opened.seq);
            read.splice(0..0, entry_ids(&page.transcript));
            earlier = page.earlier;
        }

        assert_eq!(timeline_reads(&sent), fetched);
        let whole = opened_page(hub.open_session(open_a1(None), &SnapshotHold::none()).await);
        assert!(
            whole.transcript.len() >= 1_200,
            "{}",
            whole.transcript.len()
        );
        assert_eq!(whole.earlier, None);
        assert_eq!(read, entry_ids(&whole.transcript));
    }

    #[tokio::test]
    async fn an_open_and_a_page_read_their_snapshot_under_the_hold() {
        let (hub, _) = fork_hub_over(ServerInfo::default(), json!({}), long_timeline(10)).await;
        let (hold, _holds) = SnapshotHold::new();

        opened_page(hub.open_session(open_a1(None), &hold).await);
        assert!(hold.is_held());

        hold.release();
        paged(hub.page(page_a1(5, 1), &hold).await);
        assert!(hold.is_held());
    }

    #[tokio::test]
    async fn an_open_whose_limit_covers_the_transcript_has_nothing_earlier() {
        let (hub, _) = fork_hub_over(ServerInfo::default(), json!({}), long_timeline(10)).await;

        let opened = opened_page(
            hub.open_session(open_a1(Some(1_000)), &SnapshotHold::none())
                .await,
        );

        assert_eq!(opened.earlier, None);
        assert!(opened.transcript.len() >= 10, "{}", opened.transcript.len());
    }

    #[tokio::test]
    async fn a_page_before_any_open_folds_the_session_first() {
        let (hub, _) = fork_hub_over(ServerInfo::default(), json!({}), long_timeline(40)).await;

        let page = paged(
            hub.page(
                page_a1(uniji_protocol::entry::EntryId::MAX, 5),
                &SnapshotHold::none(),
            )
            .await,
        );

        assert_eq!(page.transcript.len(), 5);
        assert!(page.earlier.is_some());
    }

    #[tokio::test]
    async fn a_zero_limit_or_an_unknown_session_is_refused() {
        let (hub, _) = fork_hub_over(ServerInfo::default(), json!({}), long_timeline(4)).await;

        let zero_open = hub
            .open_session(open_a1(Some(0)), &SnapshotHold::none())
            .await
            .expect_err("refused");
        let zero_page = hub
            .page(page_a1(3, 0), &SnapshotHold::none())
            .await
            .expect_err("refused");
        let unknown = hub
            .page(
                PageRequest {
                    session_id: "nobody".into(),
                    before: 3,
                    limit: 5,
                },
                &SnapshotHold::none(),
            )
            .await
            .expect_err("refused");

        assert_eq!(
            zero_open.code,
            uniji_protocol::envelope::error_code::INVALID_PARAMS
        );
        assert_eq!(
            zero_page.code,
            uniji_protocol::envelope::error_code::INVALID_PARAMS
        );
        assert_eq!(unknown, RpcError::unknown_session("nobody"));
    }

    #[tokio::test]
    async fn a_generated_title_leaves_a_persons_title() {
        let names = Arc::new(std::sync::Mutex::new(Vec::new()));
        let heard = Arc::clone(&names);
        let (upstream, _) = crate::upstream::fake(move |request| {
            if request["type"] == "update_agent_request" {
                heard
                    .lock()
                    .expect("unpoisoned")
                    .push(request["name"].clone());
            }
            crate::fixtures::paseo_listing_one_agent(request)
        });
        let hub = Hub::start(upstream, ServerInfo::default())
            .await
            .expect("started");
        let title = |title: &str| SetSessionTitleRequest::new("a1", title);

        hub.rename(title("Mine")).await.expect("renamed");
        let answer = hub
            .rename(uniji_protocol::session::generated_title(title("Generated")))
            .await
            .expect("answered");

        assert_eq!(answer, json!({"title": "Mine"}));
        assert_eq!(*names.lock().expect("unpoisoned"), [json!("Mine")]);
    }
}

#[cfg(test)]
mod file_link_tests {
    use uniji_protocol::entry::EntryBody;
    use uniji_protocol::file_link::{FileLink, message_links};
    use uniji_protocol::prompt::file_uri;
    use uniji_server::file_links::host_media_id;

    use super::*;

    const ROOT: &str = "/w/proj";
    /// What the fake explorer refuses as Paseo refuses a file over `maxBytes`.
    const TOO_LARGE_FILE: &[u8] = b"<over maxBytes>";
    /// What the fake explorer refuses as a directory, and as a link out of its project.
    const DIRECTORY: &[u8] = b"<a directory>";
    const LINK_OUT: &[u8] = b"<a link out>";

    fn png() -> Vec<u8> {
        let mut png = Vec::new();
        image::RgbImage::new(3, 2)
            .write_to(&mut std::io::Cursor::new(&mut png), image::ImageFormat::Png)
            .expect("encodes");
        png
    }

    /// A Paseo with one project, `root`, whose explorer serves `files` only under it.
    async fn hub_over(
        host: Host,
        root: String,
        files: Vec<(String, Vec<u8>)>,
    ) -> (Arc<Hub>, Arc<std::sync::Mutex<Vec<Value>>>) {
        paseo_over(host, root, files, Vec::new(), None).await
    }

    /// [`hub_over`], whose timeline for every agent is `timeline`, answered after `delay`.
    async fn paseo_over(
        host: Host,
        root: String,
        files: Vec<(String, Vec<u8>)>,
        timeline: Vec<Value>,
        delay: Option<Duration>,
    ) -> (Arc<Hub>, Arc<std::sync::Mutex<Vec<Value>>>) {
        let reads = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = Arc::clone(&reads);
        let delayed = delay.map(|delay| ("fetch_agent_timeline_request", delay));
        let (upstream, _) = crate::upstream::fake_delaying(delayed, move |request| {
            match request["type"].as_str().unwrap_or_default() {
                "fetch_agent_timeline_request" => {
                    vec![json!({"type": "fetch_agent_timeline_response", "payload": {
                        "entries": timeline.clone(),
                    }})]
                }
                "fetch_agents_request" => {
                    vec![json!({"type": "fetch_agents_response", "payload": {
                        "entries": [], "pageInfo": {"hasMore": false},
                    }})]
                }
                "project.list.request" => vec![json!({"type": "reply", "payload": {
                    "projects": [{"projectRootPath": root}],
                }})],
                "file_explorer_request" => {
                    seen.lock().expect("unpoisoned").push(request.clone());
                    let path = request["path"].as_str().unwrap_or_default();
                    let inside =
                        Path::new(path).starts_with(request["cwd"].as_str().unwrap_or("?"));
                    match files.iter().find(|(at, _)| at == path) {
                        Some((_, bytes)) if inside && bytes == TOO_LARGE_FILE => {
                            vec![json!({"type": "file_explorer_response",
                                "payload": {"error": crate::upstream::TOO_LARGE}})]
                        }
                        Some((_, bytes)) if inside && (bytes == DIRECTORY || bytes == LINK_OUT) => {
                            let error = if bytes == DIRECTORY {
                                NOT_A_FILE
                            } else {
                                OUTSIDE_WORKSPACE
                            };
                            vec![json!({"type": "file_explorer_response",
                                "payload": {"error": error}})]
                        }
                        Some((_, bytes)) if inside => crate::upstream::fake_file_read(
                            request,
                            "application/octet-stream",
                            bytes,
                        ),
                        _ => vec![json!({"type": "file_explorer_response",
                            "payload": {"error": format!("ENOENT: no such file, open '{path}'")}})],
                    }
                }
                _ => vec![json!({"type": "reply", "payload": {"entries": []}})],
            }
        });
        let hub = Hub::start_hosted(upstream, ServerInfo::default(), host, Kept::default())
            .await
            .expect("started");
        (hub, reads)
    }

    fn agent_in(cwd: &str) -> AgentSnapshot {
        serde_json::from_value(json!({
            "id": "a1", "provider": "claude", "cwd": cwd, "createdAt": "2026-09-28T14:00:00Z",
            "updatedAt": "2026-09-28T14:01:00Z", "status": "running",
        }))
        .expect("agent")
    }

    async fn open_in(hub: &Hub, cwd: &str) {
        let mut inner = hub.inner.lock().await;
        inner.agents.insert("a1".into(), agent_in(cwd));
        inner.transcripts.insert(
            "a1".into(),
            Transcript::new("a1".into(), Some(PathBuf::from(cwd))),
        );
    }

    fn stream(event: &Value) -> Value {
        json!({"type": "agent_stream", "payload": {
            "agentId": "a1", "timestamp": "2026-10-19T00:00:00Z", "event": event,
        }})
    }

    /// Plays a turn whose reply is `text`, and returns what it emitted up to its end.
    async fn reply(hub: &Arc<Hub>, text: &str) -> Vec<Event> {
        let mut events = hub.events.subscribe();
        let (pushes, inbox) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(Arc::clone(hub).pump(inbox));
        for event in [
            json!({"type": "timeline", "turnId": "t1",
                "item": {"type": "assistant_message", "text": text}}),
            json!({"type": "turn_completed"}),
        ] {
            pushes.send(stream(&event)).expect("pushed");
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut seen = Vec::new();
            loop {
                let (event, _) = events.recv().await.expect("an event");
                let ended = matches!(&event, Event::TranscriptEntry(entry)
                    if matches!(entry.entry.body, EntryBody::TurnEnd(_)));
                seen.push(event);
                if ended {
                    return seen;
                }
            }
        })
        .await
        .expect("the turn ends")
    }

    fn reply_row(text: &str) -> Value {
        json!({"item": {"type": "assistant_message", "text": text}, "turnId": "t1",
               "timestamp": "2026-10-19T00:00:00Z", "seqStart": 1, "seqEnd": 1})
    }

    async fn message_links_of(hub: &Hub) -> Vec<FileLink> {
        let inner = hub.inner.lock().await;
        inner.transcripts["a1"]
            .entries()
            .iter()
            .flat_map(|entry| message_links(&entry.body))
            .collect()
    }

    async fn fetched(hub: &Hub, uri: &str, session_id: Option<&str>) -> Reply {
        hub.fetch(FetchFileRequest {
            agent: None,
            uri: uri.to_string(),
            session_id: session_id.map(str::to_string),
            preview: None,
        })
        .await
    }

    fn blob(reply: Reply) -> (Vec<u8>, String) {
        let fetched: BlobResourceContents =
            serde_json::from_value(reply.expect("fetched")).expect("a blob");
        (
            data_encoding::BASE64
                .decode(fetched.blob.as_bytes())
                .expect("base64"),
            fetched.mime_type.expect("a type").to_string(),
        )
    }

    fn refused_code(reply: Reply) -> i64 {
        reply.expect_err("refused").code
    }

    #[tokio::test]
    async fn a_reply_through_paseo_links_a_text_file_to_the_reader_and_an_image_as_media() {
        let image = png();
        let (hub, reads) = hub_over(
            Host::default(),
            ROOT.into(),
            vec![
                (format!("{ROOT}/notes.md"), b"# Notes\n".to_vec()),
                (format!("{ROOT}/shot.png"), image.clone()),
                ("/etc/hosts".into(), b"127.0.0.1\n".to_vec()),
            ],
        )
        .await;
        open_in(&hub, ROOT).await;

        let events = reply(
            &hub,
            "See `notes.md`, `shot.png`, `gone.rs` and `/etc/hosts`.",
        )
        .await;

        let linked_at = events
            .iter()
            .position(|event| matches!(event, Event::TranscriptUpdate(_)))
            .expect("the message is linked");
        let ended_at = events.len() - 1;
        assert!(linked_at < ended_at, "linked before the turn ended");
        let links: Vec<_> = message_links_of(&hub)
            .await
            .into_iter()
            .map(|link| (link.uri, link.mime_type))
            .collect();
        let media = media_uri(&host_media_id(Path::new(&format!("{ROOT}/shot.png"))));
        assert_eq!(
            links,
            [
                (file_uri(Path::new(&format!("{ROOT}/notes.md"))), None),
                (media.clone(), Some("image/png".to_string())),
            ]
        );
        assert!(
            reads
                .lock()
                .expect("unpoisoned")
                .iter()
                .all(|read| read["cwd"] == ROOT),
            "every lookup is confined to the project"
        );

        let (text, mime) = blob(
            fetched(
                &hub,
                &file_uri(Path::new(&format!("{ROOT}/notes.md"))),
                None,
            )
            .await,
        );
        assert_eq!(
            (text.as_slice(), mime.as_str()),
            (&b"# Notes\n"[..], "text/markdown")
        );
        let (bytes, mime) = blob(fetched(&hub, &media, Some("a1")).await);
        assert_eq!((bytes, mime.as_str()), (image, "image/png"));
        let last = reads.lock().expect("unpoisoned").last().cloned();
        assert_eq!(
            last.map(|read| (read["cwd"].clone(), read["path"].clone())),
            Some((json!(ROOT), json!(format!("{ROOT}/shot.png")))),
            "a media fetch reads again under its project"
        );
        assert_eq!(
            refused_code(fetched(&hub, &media, None).await),
            error_code::RESOURCE_NOT_FOUND
        );
    }

    #[tokio::test]
    async fn a_reply_through_paseo_links_a_video_an_image_a_sound_and_a_pdf_by_absolute_path() {
        let media: [(&str, Vec<u8>, &str); 4] = [
            (
                "clip.mp4",
                b"\0\0\0\x18ftypisom\0\0\x02\0isomiso2".to_vec(),
                "video/mp4",
            ),
            ("shot.png", png(), "image/png"),
            (
                "memo.m4a",
                b"\0\0\0\x1cftypM4A \0\0\0\0M4A isom".to_vec(),
                "audio/mp4",
            ),
            (
                "spec.pdf",
                b"%PDF-1.7\n%\xe2\xe3\xcf\xd3\n".to_vec(),
                "application/pdf",
            ),
        ];
        let path = |name: &str| format!("{ROOT}/{name}");
        let (hub, _reads) = hub_over(
            Host::default(),
            ROOT.into(),
            media
                .iter()
                .map(|(name, bytes, _)| (path(name), bytes.clone()))
                .collect(),
        )
        .await;
        open_in(&hub, ROOT).await;
        let named: Vec<String> = media
            .iter()
            .map(|(name, _, _)| format!("`{}`", path(name)))
            .collect();

        let text = named.join(" ");

        reply(&hub, &text).await;

        let links: Vec<_> = message_links_of(&hub)
            .await
            .into_iter()
            .map(|link| {
                (
                    text[link.start as usize..link.end as usize].to_string(),
                    link.uri,
                    link.mime_type,
                )
            })
            .collect();
        let expected: Vec<_> = media
            .iter()
            .map(|(name, _, mime)| {
                (
                    path(name),
                    media_uri(&host_media_id(Path::new(&path(name)))),
                    Some((*mime).to_string()),
                )
            })
            .collect();
        assert_eq!(links, expected);
    }

    #[tokio::test]
    async fn a_linked_file_the_message_also_shows_as_an_image_is_fetched_as_linked() {
        let image = png();
        let shot = format!("{ROOT}/shot.png");
        let (hub, reads) = hub_over(
            Host::default(),
            ROOT.into(),
            vec![(shot.clone(), image.clone())],
        )
        .await;
        open_in(&hub, ROOT).await;

        reply(&hub, &format!("See `shot.png`: ![shot]({shot})")).await;
        reads.lock().expect("unpoisoned").clear();

        let media = media_uri(&host_media_id(Path::new(&shot)));
        let (bytes, mime) = blob(fetched(&hub, &media, Some("a1")).await);
        assert_eq!((bytes, mime.as_str()), (image, "image/png"));
        let read = reads.lock().expect("unpoisoned").first().cloned();
        assert_eq!(
            read.map(|read| read["cwd"].clone()),
            Some(json!(ROOT)),
            "read under its project"
        );
        for session in [None, Some("a2")] {
            assert_eq!(
                refused_code(fetched(&hub, &media, session).await),
                error_code::RESOURCE_NOT_FOUND,
                "{session:?}"
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn on_this_disk_a_parent_part_climbs_from_where_a_symlink_points() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let root = dir.path().canonicalize().expect("canonical");
        std::fs::create_dir_all(root.join("docs/chapter")).expect("made");
        std::fs::write(root.join("docs/index.md"), "# Docs\n").expect("written");
        std::fs::write(root.join("index.md"), "# Root\n").expect("written");
        std::os::unix::fs::symlink(root.join("docs/chapter"), root.join("alias")).expect("linked");
        let host = Host {
            files: HostFiles::OnThisDisk,
            ..Host::default()
        };
        let (hub, _) = hub_over(host, root.to_string_lossy().into_owned(), Vec::new()).await;
        open_in(&hub, &root.to_string_lossy()).await;

        reply(&hub, "See `alias/../index.md`.").await;

        let links: Vec<_> = message_links_of(&hub)
            .await
            .into_iter()
            .map(|link| link.uri)
            .collect();
        assert_eq!(links, [file_uri(&root.join("docs/index.md"))]);
        let (text, _) = blob(fetched(&hub, &file_uri(&root.join("alias/../index.md")), None).await);
        assert_eq!(text, b"# Docs\n");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_linked_file_swapped_for_a_fifo_is_not_found() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let root = dir.path().canonicalize().expect("canonical");
        let shot = root.join("shot.png");
        std::fs::write(&shot, png()).expect("written");
        let host = Host {
            files: HostFiles::OnThisDisk,
            ..Host::default()
        };
        let (hub, _) = hub_over(host, root.to_string_lossy().into_owned(), Vec::new()).await;
        open_in(&hub, &root.to_string_lossy()).await;
        reply(&hub, "See `shot.png`.").await;
        let media = media_uri(&host_media_id(&shot));
        assert!(
            message_links_of(&hub)
                .await
                .iter()
                .any(|link| link.uri == media),
            "linked"
        );

        std::fs::remove_file(&shot).expect("removed");
        let made = std::process::Command::new("mkfifo")
            .arg(&shot)
            .status()
            .expect("mkfifo runs");
        assert!(made.success());

        let fetch = tokio::time::timeout(Duration::from_secs(5), fetched(&hub, &media, Some("a1")))
            .await
            .expect("answered without opening the FIFO");
        assert_eq!(refused_code(fetch), error_code::RESOURCE_NOT_FOUND);
    }

    #[tokio::test]
    async fn a_turn_ended_by_the_next_turns_item_is_linked_before_it_ends() {
        let (hub, _) = hub_over(
            Host::default(),
            ROOT.into(),
            vec![(format!("{ROOT}/notes.md"), b"# Notes\n".to_vec())],
        )
        .await;
        open_in(&hub, ROOT).await;
        let mut events = hub.events.subscribe();
        let (pushes, inbox) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(Arc::clone(&hub).pump(inbox));
        for event in [
            json!({"type": "timeline", "turnId": "t1",
                "item": {"type": "assistant_message", "text": "See `notes.md`."}}),
            json!({"type": "timeline", "turnId": "t2",
                "item": {"type": "assistant_message", "text": "Next."}}),
        ] {
            pushes.send(stream(&event)).expect("pushed");
        }

        let linked_first = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let (event, _) = events.recv().await.expect("an event");
                match &event {
                    Event::TranscriptUpdate(_) => return true,
                    Event::TranscriptEntry(entry)
                        if matches!(entry.entry.body, EntryBody::TurnEnd(_)) =>
                    {
                        return false;
                    }
                    _ => {}
                }
            }
        })
        .await
        .expect("the first turn ends");

        assert!(linked_first, "linked before its turn end");
        assert_eq!(
            message_links_of(&hub)
                .await
                .into_iter()
                .map(|link| link.uri)
                .collect::<Vec<_>>(),
            [file_uri(Path::new(&format!("{ROOT}/notes.md")))]
        );
    }

    #[tokio::test]
    async fn a_transcript_folded_again_carries_the_links_its_turn_gained() {
        const TEXT: &str = "See `notes.md` and `shot.png`.";
        let files = vec![
            (format!("{ROOT}/notes.md"), b"# Notes\n".to_vec()),
            (format!("{ROOT}/shot.png"), png()),
        ];
        let (hub, reads) = paseo_over(
            Host::default(),
            ROOT.into(),
            files,
            vec![reply_row(TEXT)],
            None,
        )
        .await;
        open_in(&hub, ROOT).await;
        reply(&hub, TEXT).await;
        let linked = message_links_of(&hub).await;
        assert_eq!(linked.len(), 2);
        let read_before = reads.lock().expect("unpoisoned").len();

        Hub::drop_fold(&mut *hub.inner.lock().await, "a1");
        hub.seed_known("a1").await.expect("seeded");

        assert_eq!(message_links_of(&hub).await, linked);
        assert_eq!(
            reads.lock().expect("unpoisoned").len(),
            read_before,
            "the links are the ones kept, not read again"
        );
    }

    #[tokio::test]
    async fn every_turn_that_ends_while_the_session_opens_is_linked_before_it_is_replayed() {
        let files = vec![
            (format!("{ROOT}/notes.md"), b"# Notes\n".to_vec()),
            (format!("{ROOT}/todo.md"), b"- [ ] ship\n".to_vec()),
        ];
        let delay = Some(Duration::from_millis(200));
        let (hub, _) = paseo_over(Host::default(), ROOT.into(), files, Vec::new(), delay).await;
        hub.inner
            .lock()
            .await
            .agents
            .insert("a1".into(), agent_in(ROOT));
        let (pushes, inbox) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(Arc::clone(&hub).pump(inbox));
        let opening = tokio::spawn({
            let hub = Arc::clone(&hub);
            async move { hub.seed_known("a1").await }
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            while !hub.inner.lock().await.buffered.contains_key("a1") {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the open fetches the history");

        for event in [
            json!({"type": "timeline", "turnId": "t1",
                "item": {"type": "assistant_message", "text": "See `notes.md`."}}),
            json!({"type": "turn_completed"}),
            json!({"type": "timeline", "turnId": "t2",
                "item": {"type": "assistant_message", "text": "Then `todo.md`."}}),
            json!({"type": "turn_completed"}),
        ] {
            pushes.send(stream(&event)).expect("pushed");
        }
        opening.await.expect("joined").expect("seeded");

        let links = message_links_of(&hub).await;
        assert_eq!(
            links
                .iter()
                .map(|link| link.uri.clone())
                .collect::<Vec<_>>(),
            [
                file_uri(Path::new(&format!("{ROOT}/notes.md"))),
                file_uri(Path::new(&format!("{ROOT}/todo.md"))),
            ]
        );
    }

    #[tokio::test]
    async fn a_path_fetch_of_a_directory_or_a_link_out_of_the_project_is_not_found() {
        let (hub, _) = hub_over(
            Host::default(),
            ROOT.into(),
            vec![
                (format!("{ROOT}/docs"), DIRECTORY.to_vec()),
                (format!("{ROOT}/out.md"), LINK_OUT.to_vec()),
            ],
        )
        .await;

        for name in ["docs", "out.md"] {
            let uri = file_uri(Path::new(&format!("{ROOT}/{name}")));
            assert_eq!(
                refused_code(fetched(&hub, &uri, None).await),
                error_code::RESOURCE_NOT_FOUND,
                "{name}"
            );
        }
    }

    #[tokio::test]
    async fn a_path_fetch_over_the_limit_is_too_large_only_when_it_may_be_text() {
        let (hub, _) = hub_over(
            Host::default(),
            ROOT.into(),
            vec![
                (format!("{ROOT}/big.png"), TOO_LARGE_FILE.to_vec()),
                (format!("{ROOT}/big.log"), TOO_LARGE_FILE.to_vec()),
            ],
        )
        .await;

        let media = fetched(&hub, &file_uri(Path::new(&format!("{ROOT}/big.png"))), None).await;
        let text = fetched(&hub, &file_uri(Path::new(&format!("{ROOT}/big.log"))), None).await;

        assert_eq!(refused_code(media), error_code::RESOURCE_NOT_FOUND);
        assert_eq!(
            text.expect_err("refused").reason(),
            Some("tooLarge"),
            "a name no media type claims may be text"
        );
    }

    #[tokio::test]
    async fn a_path_fetch_on_this_disk_types_a_file_before_its_size() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let root = dir.path().canonicalize().expect("canonical");
        let over = usize::try_from(upload::MAX_UPLOAD + 1).expect("fits");
        let mut big_png = png();
        big_png.resize(over, 0);
        std::fs::write(root.join("big.png"), &big_png).expect("written");
        std::fs::write(root.join("big.log"), vec![b'a'; over]).expect("written");
        let host = Host {
            files: HostFiles::OnThisDisk,
            ..Host::default()
        };
        let (hub, _) = hub_over(host, root.to_string_lossy().into_owned(), Vec::new()).await;

        let media = fetched(&hub, &file_uri(&root.join("big.png")), None).await;
        let text = fetched(&hub, &file_uri(&root.join("big.log")), None).await;

        assert_eq!(refused_code(media), error_code::RESOURCE_NOT_FOUND);
        assert_eq!(text.expect_err("refused").reason(), Some("tooLarge"));
    }

    #[tokio::test]
    async fn a_path_fetch_reads_only_a_text_file_inside_a_project() {
        let (hub, _) = hub_over(
            Host::default(),
            ROOT.into(),
            vec![
                (format!("{ROOT}/shot.png"), png()),
                ("/etc/hosts".into(), b"127.0.0.1\n".to_vec()),
            ],
        )
        .await;

        for path in [
            format!("{ROOT}/shot.png"),
            "/etc/hosts".into(),
            format!("{ROOT}/gone.md"),
        ] {
            assert_eq!(
                refused_code(fetched(&hub, &file_uri(Path::new(&path)), None).await),
                error_code::RESOURCE_NOT_FOUND,
                "{path}"
            );
        }
    }

    #[tokio::test]
    async fn a_reply_on_paseos_own_host_links_the_canonical_file() {
        let dir = tempfile::tempdir().expect("temp dir");
        let root = std::fs::canonicalize(dir.path()).expect("canonical");
        std::fs::create_dir(root.join("src")).expect("dir");
        std::fs::write(root.join("src/main.rs"), "fn main() {}\n").expect("file");
        std::fs::write(root.join("clip.pdf"), b"%PDF-1.7\n%\xe2\xe3\xcf\xd3\n").expect("file");
        let outside = tempfile::NamedTempFile::new().expect("outside");
        let host = Host {
            files: HostFiles::OnThisDisk,
            ..Host::default()
        };
        let (hub, reads) = hub_over(host, root.display().to_string(), Vec::new()).await;
        let cwd = root.join("src");
        open_in(&hub, &cwd.display().to_string()).await;

        let text = format!(
            "`main.rs:3`, [the clip](../clip.pdf) and `{}`",
            outside.path().display()
        );
        reply(&hub, &text).await;

        let links: Vec<_> = message_links_of(&hub)
            .await
            .into_iter()
            .map(|link| (link.uri, link.mime_type, link.line))
            .collect();
        assert_eq!(
            links,
            [
                (file_uri(&root.join("src/main.rs")), None, Some(3)),
                (
                    media_uri(&host_media_id(&root.join("clip.pdf"))),
                    Some("application/pdf".to_string()),
                    None
                ),
            ]
        );
        assert_eq!(*reads.lock().expect("unpoisoned"), [] as [Value; 0]);
        let (text, _) = blob(fetched(&hub, &file_uri(&root.join("src/main.rs")), None).await);
        assert_eq!(text, b"fn main() {}\n");
    }

    #[tokio::test]
    async fn a_markdown_file_fetched_by_path_carries_its_links_to_text() {
        let (hub, _) = hub_over(
            Host::default(),
            ROOT.into(),
            vec![
                (
                    format!("{ROOT}/docs/a.md"),
                    b"[b](b.md) and [shot](../shot.png)".to_vec(),
                ),
                (format!("{ROOT}/docs/b.md"), b"# b\n".to_vec()),
                (format!("{ROOT}/shot.png"), png()),
            ],
        )
        .await;

        let fetched: BlobResourceContents = serde_json::from_value(
            fetched(
                &hub,
                &file_uri(Path::new(&format!("{ROOT}/docs/a.md"))),
                None,
            )
            .await
            .expect("fetched"),
        )
        .expect("a blob");

        let links = uniji_protocol::file_link::blob_links(&fetched);
        assert_eq!(
            links
                .iter()
                .map(|link| link.uri.clone())
                .collect::<Vec<_>>(),
            [file_uri(Path::new(&format!("{ROOT}/docs/b.md")))]
        );
    }
}
