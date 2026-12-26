//! The `opencode serve` a translator serves the Uniji protocol from.

use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::{Mutex, broadcast, watch};
use tokio::task::{AbortHandle, JoinSet};
use tokio::time::Instant;
use uniji_protocol::directory::ListDirectoryRequest;
use uniji_protocol::elicitation::{
    CreateElicitationResponse, ElicitationRequestedNotification, RespondElicitationRequest,
};
use uniji_protocol::entry::EntryId;
use uniji_protocol::entry::TranscriptReplacedNotification;
use uniji_protocol::entry::{EntryBody, v2};
use uniji_protocol::envelope::RpcError;
use uniji_protocol::event::Event;
use uniji_protocol::file::{FetchFileRequest, PreviewSize, UploadFileRequest};
use uniji_protocol::file_link::set_blob_links;
use uniji_protocol::initialize::UpstreamCapability;
use uniji_protocol::permission::{PermissionRequestedNotification, RespondPermissionRequest};
use uniji_protocol::prompt::{BlobResourceContents, file_path, media_id};
use uniji_protocol::prompt::{
    CancelSessionNotification, CancelTerminalRequest, CancelTerminalResponse,
    CancelToolCallRequest, CancelToolCallResponse, PromptRequest, PromptRequestExt, PromptResponse,
};
use uniji_protocol::session::{
    ArchiveSessionRequest, CloseSessionRequest, DeleteSessionRequest, ForkHistory,
    ForkSessionRequest, ForkSessionResponse, ListSessionsRequest, ListSessionsRequestExt,
    ListSessionsResponse, MarkReadRequest, MarkReadResponse, NewSessionRequest, NewSessionResponse,
    OpenSessionRequest, OpenSessionResponse, ResumeSessionRequest, ResumeSessionResponse,
    RewindMode, RewindRequest, SessionChangedNotification, SessionDeletedNotification, SessionInfo,
    SessionState, SetSessionTitleRequest,
};
use uniji_protocol::session_options::{
    InitialSessionConfigOption, SessionOptionsRequest, SessionOptionsResponse,
    SetSessionConfigOptionRequest, SetSessionConfigOptionResponse,
};
use uniji_server::asks::AskScope;
use uniji_server::asks::Asks;
use uniji_server::backend::{Emitted, Reply, Withdraw, Withdrawal};
use uniji_server::file_links::{self, sniff};
use uniji_server::hand_over::{HandOver, HandOvers};
use uniji_server::held::{Upload, fetch_answer};
use uniji_server::questions::Pending;
use uniji_server::sender::Sender;
use uniji_server::sink::{SessionChange, TranscriptSink};
use uniji_server::snapshot::SnapshotHold;
use uniji_server::state::{bound_status, needs_user};
use uniji_server::submissions::Submissions;
use uniji_server::transcript::{Origin, Sink, Transcript, config_changed};
use uniji_server::upstream_link::UpstreamLinkGauge;
use uniji_server::{elicitation, fold, permission, question_id};
use uniji_server::{sender, upload};

mod events;

use crate::ask::{self, Field};
use crate::client::{Client, Error, Login, Read};
use crate::commands::Commands;
use crate::directory::{self, Project};
use crate::file_links::{Lookup, read_target};
use crate::inbox::{Expecting, Inbox, Settled};
use crate::list;
use crate::media::{self, Held, Outgoing};
use crate::options::{Catalogue, Settings};
use crate::shell::{self, Followed, Tail};
use crate::turns::{self, Own};

/// Bounds a listing against a server whose cursor never ends.
const MAX_PAGES: usize = 200;

const RECONNECT_DELAY: Duration = Duration::from_secs(2);

/// How long the event naming another client's answer may follow the refusal of ours.
const ANSWERED_ELSEWHERE: Duration = Duration::from_secs(2);

/// Two of the 15-second heartbeats `/api/event` sends missed, and some slack:
/// `packages/server/src/handlers/event.ts` in `OpenCode` 2.2.7.
const STREAM_SILENCE: Duration = Duration::from_secs(40);

/// Sessions whose waiting requests are read from the server at once while a listing seeds them.
const SEED_CONCURRENCY: usize = 8;

/// Locations whose models and agents a listing reads at once.
const CATALOGUE_CONCURRENCY: usize = 8;

/// `OpenCode` 2.2.7 sends no event when a background job starts or ends, so a held session's
/// jobs are read this often: the `OpenCode` backend page § Background jobs.
const JOB_POLL: Duration = Duration::from_secs(5);

/// How long `session/new` waits for a cold location to list what it names, as `OpenCode`'s own
/// one-shot clients do: `packages/cli/src/services/plugin-startup.ts` in 2.4.1.
const STARTING_WAIT: Duration = Duration::from_secs(5);

/// A wait that hears no event re-reads this often, since the stream can be down.
const STARTING_POLL: Duration = Duration::from_millis(500);

/// An `OpenCode` fork runs in its source's directory, and removal checks cleanliness, not sessions.
const SHARED_WORKTREE: &str = "another session still works in it";

/// One `opencode serve`, read as a Uniji protocol server.
pub struct Hub {
    person_titles: uniji_server::title::PersonTitles,
    client: Client,
    upstream: UpstreamCapability,
    default_cwd: Option<String>,
    events: broadcast::Sender<Emitted>,
    sessions: StdMutex<HashMap<String, Arc<Live>>>,
    hand_overs: HandOvers,
    pub(crate) submissions: Submissions<Withdraw>,
    /// A released session's transcript, kept so a reopened one numbers above what clients hold: the protocol
    /// specification's *Subscriptions* page, § Sequence numbers.
    released: StdMutex<HashMap<String, Transcript<()>>>,
    worktrees: StdMutex<list::Managed>,
    uploads: Held,
    asks: Asks<PermissionRequestedNotification, v2::RequestPermissionOutcome>,
    questions: Asks<Questioning, CreateElicitationResponse>,
    /// Permission and elicitation ids already folded into a transcript: a request bookkept while
    /// unheld reaches `asks`/`questions` before any session is open to fold it into, so the
    /// existing-key check those maps use to dedupe a repeated raise cannot also answer "has this
    /// been shown to a client yet".
    folded: StdMutex<HashSet<String>>,
    /// Sessions with a turn running right now, from the one global event stream this hub follows
    /// for as long as it lives — not only sessions it holds open. A session leaves this set on
    /// its turn's end and on `release`, so it holds one entry per session actually running, not
    /// one per session ever seen.
    running: StdMutex<HashSet<String>>,
    /// Listed sessions whose waiting requests were read from the server without an event naming
    /// them. Pruned to the sessions a complete listing still shows, and cleared when the event
    /// stream drops, since a request raised during the gap has no event to be learned from.
    seeded: StdMutex<HashSet<String>>,
    /// Counts permission and form events, so a seeding read that one overlapped is not recorded:
    /// `read_pending` settles what its snapshot lacks, which would drop the request that event
    /// raised. The session stays unseeded and the next listing reads it again.
    ask_events: AtomicU64,
    /// The rows the last complete `session/list` read, replaced whole by the next one so a session
    /// gone from the server leaves with it: an unheld session's turn start and end are pushed
    /// from its row here, with no read per event.
    listed: StdMutex<HashMap<String, SessionInfo>>,
    /// The push sequence each `session.created` row went out at, so a listing that read its pages
    /// before the session existed keeps the row rather than replacing it away.
    created: StdMutex<HashMap<String, u64>>,
    /// The last catalogue read for each location, so a pushed row reads its settings with no
    /// request; each listing re-reads those of the locations it lists.
    catalogues: StdMutex<list::Catalogues>,
    gone_locations: StdMutex<GoneLocations>,
    /// Counts the events that can change a catalogue, so one that comes between a read and what
    /// depends on it is not missed.
    catalogue_events: watch::Sender<u64>,
    /// As `catalogue_events`, for the commands.
    command_events: watch::Sender<u64>,
    /// Held across a re-read, so a burst of events leaves the sessions on the last one's.
    recataloguing: Mutex<()>,
    /// As `recataloguing`, for the commands.
    recommanding: Mutex<()>,
    opening: Mutex<()>,
    following: AtomicBool,
    list_seq: AtomicU64,
    lifecycle: Mutex<()>,
    pub(crate) upstream_link: UpstreamLinkGauge,
    reconnect_delay: StdMutex<Duration>,
    stream_silence: StdMutex<Duration>,
    job_poll: StdMutex<Duration>,
    starting_wait: StdMutex<Duration>,
    me: Weak<Hub>,
}

/// A worktree cut for a session not yet created.
struct Cut {
    directory: PathBuf,
    root: PathBuf,
    project_id: String,
}

struct Questioning {
    asked: ElicitationRequestedNotification,
    fields: Vec<Field>,
}

/// How a request reached the hub: its own event, ordered with the turn's, or a listing.
#[derive(Clone, Copy)]
enum Seen {
    Arrived,
    Listed,
}

/// A session this hub follows: its folded transcript, and what the fold keeps beside it.
struct Live {
    transcript: Mutex<Transcript<()>>,
    own: Mutex<Own>,
    settings: StdMutex<Option<Settings>>,
    commands: StdMutex<Commands>,
    inbox: Inbox,
    background: StdMutex<Option<u32>>,
    /// The count last pushed on the row, so one whose row could not be read is pushed later.
    published: StdMutex<Option<u32>>,
    job_poll: StdMutex<Option<AbortHandle>>,
    jobs_read: Mutex<()>,
    shells: StdMutex<HashMap<String, Followed>>,
    /// The status each ended shell's call finished at, restored after every history read.
    ended: StdMutex<HashMap<String, v2::ToolCallStatus>>,
    directory: Option<String>,
}

impl Live {
    fn new(held: Held, directory: Option<String>) -> Self {
        Self {
            transcript: Mutex::default(),
            own: Mutex::new(Own::new(held)),
            settings: StdMutex::new(None),
            commands: StdMutex::new(Commands::default()),
            inbox: Inbox::default(),
            background: StdMutex::new(None),
            published: StdMutex::new(None),
            job_poll: StdMutex::new(None),
            jobs_read: Mutex::new(()),
            shells: StdMutex::new(HashMap::new()),
            ended: StdMutex::new(HashMap::new()),
            directory,
        }
    }
}

#[derive(Clone, Copy)]
enum Pin<'a> {
    Line {
        accepted: Option<&'a str>,
    },
    #[cfg(any(test, feature = "testing"))]
    Off,
}

fn locked<T>(mutex: &StdMutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl std::fmt::Debug for Hub {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Hub")
            .field("client", &self.client)
            .finish_non_exhaustive()
    }
}

impl Hub {
    /// Refuses a server whose token or version is not accepted, before anything is served.
    ///
    /// # Errors
    /// Fails when the server cannot be reached, refuses the token, or is of a version not served.
    pub async fn connect(login: Login) -> Result<Arc<Self>, Error> {
        Self::reach(login, Pin::Line { accepted: None }).await
    }

    /// As [`Hub::connect`], and serves a server reporting exactly `accepted` as the pinned line.
    ///
    /// # Errors
    /// As [`Hub::connect`].
    pub async fn connect_accepting(login: Login, accepted: &str) -> Result<Arc<Self>, Error> {
        Self::reach(
            login,
            Pin::Line {
                accepted: Some(accepted),
            },
        )
        .await
    }

    /// Connects whatever version the server is, for the upgrade probe to read past the pin.
    ///
    /// # Errors
    /// Fails when the server cannot be reached or refuses the token.
    #[cfg(any(test, feature = "testing"))]
    pub async fn connect_unpinned(login: Login) -> Result<Arc<Self>, Error> {
        Self::reach(login, Pin::Off).await
    }

    async fn reach(login: Login, pin: Pin<'_>) -> Result<Arc<Self>, Error> {
        let client = Client::new(login)?;
        let info = client.info().await?;
        match pin {
            Pin::Line { accepted } => info.pinned(accepted)?,
            #[cfg(any(test, feature = "testing"))]
            Pin::Off => {}
        }
        let default_cwd = server_directory(&client).await;
        let hub = Arc::new_cyclic(|me| Self {
            person_titles: uniji_server::title::PersonTitles::default(),
            client,
            upstream: UpstreamCapability {
                name: "opencode".into(),
                version: info.version,
                hostname: info.hostname,
            },
            default_cwd,
            events: broadcast::channel(uniji_server::serve::EVENT_BACKLOG).0,
            sessions: StdMutex::new(HashMap::new()),
            hand_overs: HandOvers::default(),
            submissions: Submissions::remembering(),
            released: StdMutex::new(HashMap::new()),
            worktrees: StdMutex::new(list::Managed::new()),
            uploads: Held::default(),
            asks: Asks::default(),
            questions: Asks::default(),
            folded: StdMutex::new(HashSet::new()),
            running: StdMutex::new(HashSet::new()),
            seeded: StdMutex::new(HashSet::new()),
            ask_events: AtomicU64::new(0),
            listed: StdMutex::new(HashMap::new()),
            created: StdMutex::new(HashMap::new()),
            catalogues: StdMutex::new(list::Catalogues::new()),
            gone_locations: StdMutex::new(GoneLocations::default()),
            catalogue_events: watch::Sender::new(0),
            command_events: watch::Sender::new(0),
            recataloguing: Mutex::new(()),
            recommanding: Mutex::new(()),
            opening: Mutex::new(()),
            following: AtomicBool::new(false),
            list_seq: AtomicU64::new(0),
            lifecycle: Mutex::new(()),
            upstream_link: UpstreamLinkGauge::default(),
            reconnect_delay: StdMutex::new(RECONNECT_DELAY),
            stream_silence: StdMutex::new(STREAM_SILENCE),
            job_poll: StdMutex::new(JOB_POLL),
            starting_wait: StdMutex::new(STARTING_WAIT),
            me: me.clone(),
        });
        // Follows `/api/event` from the start: `session/list` needs its running and
        // requires-action state for sessions nobody has opened, not only the sessions this
        // hub later holds.
        hub.follow();
        Ok(hub)
    }

    /// The server's release and host, as `initialize` reports them.
    pub fn upstream(&self) -> &UpstreamCapability {
        &self.upstream
    }

    /// The directory a session starts in when `session/new` names none.
    pub fn default_cwd(&self) -> Option<&str> {
        self.default_cwd.as_deref()
    }

    /// Every event the translator emits, for every session.
    pub fn events(&self) -> broadcast::Receiver<Emitted> {
        self.events.subscribe()
    }

    /// Every session of every project, following the cursor to its end.
    ///
    /// # Errors
    /// Fails with the RPC error the request answers.
    pub async fn list_sessions(&self, params: ListSessionsRequest) -> Reply {
        uniji_server::check_list_sessions(&params)?;
        let seq = self.list_seq.load(Ordering::Acquire);
        let managed = locked(&self.worktrees).clone();
        let mut rows = Vec::new();
        let mut cursor: Option<String> = None;
        for _ in 0..MAX_PAGES {
            let path = match &cursor {
                Some(cursor) => format!("/api/session?cursor={}", encode(cursor)),
                None => "/api/session".to_string(),
            };
            let page = self.client.get(&path).await.map_err(failure)?;
            rows.extend(
                page["data"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter(|row| list::shown(row))
                    .cloned(),
            );
            let Some(next) = page["cursor"]["next"].as_str() else {
                return self
                    .finish_listing(&rows, &managed, &params, false, seq)
                    .await;
            };
            cursor = Some(next.to_string());
        }
        tracing::warn!(
            url = self.client.url(),
            "stopped listing sessions at {MAX_PAGES} pages"
        );
        self.finish_listing(&rows, &managed, &params, true, seq)
            .await
    }

    async fn finish_listing(
        &self,
        rows: &[Value],
        managed: &list::Managed,
        params: &ListSessionsRequest,
        partial: bool,
        seq: u64,
    ) -> Reply {
        let repos = self.repos().await;
        let admits = params.admits();
        let returned: Vec<&Value> = rows
            .iter()
            .filter(|row| {
                list::summary(row, managed, &repos, &list::Catalogues::new())
                    .is_some_and(|summary| admits(&summary))
            })
            .collect();
        let catalogues = self.read_catalogues(&returned).await;
        let all: Vec<SessionInfo> = rows
            .iter()
            .filter_map(|row| list::summary(row, managed, &repos, &catalogues))
            .collect();
        self.keep_listed(&all, partial, seq);
        let sessions: Vec<SessionInfo> = all.into_iter().filter(admits).collect();
        if !partial {
            self.forget_unlisted(rows);
        }
        self.seed_pending(&sessions).await;
        result(self.with_live_status(sessions).await, partial, seq)
    }

    /// A row pushed on `session.created` after this listing's `seq` was read survives it: the
    /// listing's pages may predate the session.
    fn keep_listed(&self, sessions: &[SessionInfo], partial: bool, seq: u64) {
        let mut kept = locked(&self.listed);
        let mut created = locked(&self.created);
        created.retain(|_, pushed| *pushed > seq);
        if !partial {
            kept.retain(|id, _| created.contains_key(id));
        }
        kept.extend(
            sessions
                .iter()
                .map(|session| (session.id.clone(), session.clone())),
        );
    }

    fn forget_unlisted(&self, rows: &[Value]) {
        let ids: HashSet<&str> = rows.iter().filter_map(|row| row["id"].as_str()).collect();
        locked(&self.seeded).retain(|id| ids.contains(id.as_str()));
        let locations: HashSet<&str> = rows.iter().filter_map(list::location).collect();
        locked(&self.gone_locations).retain(&locations);
    }

    /// Reads the waiting permissions and forms of each listed session no event or listing has
    /// covered yet, so a request already waiting when the hub connected is not learned only when
    /// its session next stirs. A held session reads its own on open, and an archived one is closed.
    /// A read that fails leaves the session unseeded for the next listing to retry.
    async fn seed_pending(&self, sessions: &[SessionInfo]) {
        let unseeded: Vec<String> = {
            let seeded = locked(&self.seeded);
            let held = locked(&self.sessions);
            sessions
                .iter()
                .filter(|session| session.archived != Some(true))
                .map(|session| session.id.clone())
                .filter(|id| !seeded.contains(id) && !held.contains_key(id))
                .collect()
        };
        let Some(hub) = self.me.upgrade() else { return };
        for chunk in unseeded.chunks(SEED_CONCURRENCY) {
            let mut reads = JoinSet::new();
            for id in chunk {
                let hub = Arc::clone(&hub);
                let id = id.clone();
                reads.spawn(async move {
                    let before = hub.ask_events.load(Ordering::Acquire);
                    let read = hub.read_pending(&id, None).await;
                    let undisturbed = hub.ask_events.load(Ordering::Acquire) == before;
                    (read, undisturbed, id)
                });
            }
            while let Some(read) = reads.join_next().await {
                match read {
                    Ok((Ok(()), true, id)) => {
                        locked(&self.seeded).insert(id);
                    }
                    Ok((Ok(()), false, _)) => {}
                    Ok((Err(error), _, id)) => {
                        tracing::warn!(session_id = id, %error, "could not read an unopened session's waiting requests");
                    }
                    Err(error) => tracing::warn!(%error, "a waiting-requests read did not finish"),
                }
            }
        }
    }

    /// A project read that fails leaves every row without a repo rather than failing the listing.
    async fn repos(&self) -> list::Repos {
        match self.client.get("/api/project").await {
            Ok(projects) => list::repos(&projects),
            Err(error) => {
                tracing::warn!(%error, "could not read the projects that name each session's repo");
                list::Repos::new()
            }
        }
    }

    /// Patches each row's `Asleep` default with what this hub actually knows of it, held or not:
    /// The `OpenCode` backend page § Sessions.
    async fn with_live_status(&self, mut sessions: Vec<SessionInfo>) -> Vec<SessionInfo> {
        for session in &mut sessions {
            if let Some(live) = self.held(&session.id) {
                let status = self.standing(&session.id, &live).await;
                self.stand(session, status);
                held_readings(session, &live);
            } else if let Some(status) = self.unheld_standing(&session.id) {
                self.stand(session, status);
            }
        }
        sessions
    }

    /// Reads the catalogue of each location `rows` run in, a few at a time, but those gone. A
    /// location whose read fails keeps the last catalogue read for it, and its rows carry no
    /// settings without one.
    async fn read_catalogues(&self, rows: &[&Value]) -> list::Catalogues {
        let locations: Vec<Option<String>> = {
            let gone = locked(&self.gone_locations);
            rows.iter()
                .map(|row| list::location(row))
                .filter(|location| !location.is_some_and(|location| gone.contains(location)))
                .map(|location| location.map(ToString::to_string))
                .collect::<HashSet<_>>()
                .into_iter()
                .collect()
        };
        let Some(hub) = self.me.upgrade() else {
            return list::Catalogues::new();
        };
        for chunk in locations.chunks(CATALOGUE_CONCURRENCY) {
            let mut reads = JoinSet::new();
            for location in chunk {
                let hub = Arc::clone(&hub);
                let location = location.clone();
                reads.spawn(async move {
                    let ticket = locked(&hub.gone_locations).ticket();
                    let read = hub.catalogue(location.as_deref()).await;
                    (read, location, ticket)
                });
            }
            while let Some(read) = reads.join_next().await {
                match read {
                    Ok((Ok(_), _, _)) => {}
                    Ok((Err(Error::Unexpected { status: 404, .. }), Some(location), ticket)) => {
                        if locked(&self.gone_locations).failed(&location, ticket) {
                            tracing::warn!(
                                location,
                                "a listed session's location is gone; listings stop reading its models and agents"
                            );
                        }
                    }
                    Ok((Err(error), _, _)) => {
                        tracing::warn!(%error, "could not read the models and agents a listed session runs on");
                    }
                    Err(error) => tracing::warn!(%error, "a catalogue read did not finish"),
                }
            }
        }
        locked(&self.catalogues).clone()
    }

    /// The catalogue last read for `location`, read now when there is none.
    async fn cached_catalogue(&self, location: Option<&str>) -> list::Catalogues {
        let key = location.map(ToString::to_string);
        if let Some(catalogue) = locked(&self.catalogues).get(&key) {
            return list::Catalogues::from([(key, Arc::clone(catalogue))]);
        }
        match self.catalogue(location).await {
            Ok(catalogue) => list::Catalogues::from([(key, catalogue)]),
            Err(error) => {
                tracing::warn!(%error, "could not read the models and agents a session runs on");
                list::Catalogues::new()
            }
        }
    }
}

/// Locations whose catalogue answered 404, as a removed worktree does, which listings no longer
/// read. A read answers with a ticket taken as it starts, so a 404 that began before a newer
/// read answered cannot mark the location gone again.
#[derive(Default)]
struct GoneLocations {
    gone: HashSet<String>,
    answered: HashMap<String, u64>,
    next: u64,
}

impl GoneLocations {
    fn ticket(&mut self) -> u64 {
        self.next += 1;
        self.next
    }

    fn contains(&self, location: &str) -> bool {
        self.gone.contains(location)
    }

    fn answered(&mut self, location: &str, ticket: u64) {
        self.gone.remove(location);
        let latest = self.answered.entry(location.to_string()).or_default();
        *latest = (*latest).max(ticket);
    }

    /// Marks `location` gone, answering whether it is newly so.
    fn failed(&mut self, location: &str, ticket: u64) -> bool {
        if self
            .answered
            .get(location)
            .is_some_and(|&latest| latest > ticket)
        {
            return false;
        }
        self.gone.insert(location.to_string())
    }

    /// Forgets every location but those a complete listing names.
    fn retain(&mut self, listed: &HashSet<&str>) {
        self.gone
            .retain(|location| listed.contains(location.as_str()));
        self.answered
            .retain(|location, _| listed.contains(location.as_str()));
    }
}

/// A held session's own options are fresher than its row's, since they follow every selection
/// event, and only a held session's background jobs are read.
fn held_readings(session: &mut SessionInfo, live: &Live) {
    if let Some(settings) = locked(&live.settings).as_ref() {
        session.uniji.settings = Some(settings.readings());
    }
    session.uniji.background = *locked(&live.background);
}

impl Hub {
    fn sink<'a>(&'a self, id: &'a str, live: &'a Live) -> Sink<'a, ()> {
        Sink {
            session_id: id,
            transcript: &live.transcript,
            events: &self.events,
            origin: Origin::default(),
        }
    }

    /// What a session holds now, for a snapshot.
    ///
    /// # Errors
    /// Fails with the RPC error the request answers.
    pub async fn current_state(
        &self,
        id: &str,
    ) -> Result<uniji_server::backend::History, RpcError> {
        let kept = locked(&self.listed).get(id).cloned();
        let summary = match kept {
            Some(summary) => summary,
            None => self
                .read_row(id)
                .await
                .ok_or_else(|| RpcError::unknown_session(id))?,
        };
        Ok((uniji_server::replay::current(&id.to_string(), &summary), 0))
    }

    /// Whether the server holds the session.
    ///
    /// # Errors
    /// Fails with the RPC error the request answers.
    pub async fn known_session(&self, id: &str) -> Result<(), RpcError> {
        let row = self
            .client
            .get(&format!("/api/session/{}", encode(id)))
            .await
            .map_err(|error| session_failure(id, error))?;
        if list::shown(&row["data"]) {
            Ok(())
        } else {
            Err(RpcError::unknown_session(id))
        }
    }

    /// Opens the session on first ask: its stored messages are folded, then its events followed.
    async fn live(&self, id: &str) -> Result<Arc<Live>, RpcError> {
        if let Some(held) = locked(&self.sessions).get(id) {
            return Ok(Arc::clone(held));
        }
        let _opening = self.opening.lock().await;
        if let Some(held) = locked(&self.sessions).get(id) {
            return Ok(Arc::clone(held));
        }
        let info = self
            .client
            .get(&format!("/api/session/{}", encode(id)))
            .await
            .map_err(|error| session_failure(id, error))?;
        let directory = list::location(&info["data"]).map(ToString::to_string);
        let live = Arc::new(Live::new(self.uploads.clone(), directory));
        let kept = locked(&self.released).remove(id);
        if let Some(kept) = kept {
            *live.transcript.lock().await = kept;
        }
        let catalogue_events = self.catalogue_events.subscribe();
        let command_events = self.command_events.subscribe();
        self.read_settings(id, &live, &info["data"]).await;
        let commands = self.commands(live.directory.as_deref()).await;
        live.transcript.lock().await.commands = commands.offered().to_vec();
        *locked(&live.commands) = commands;
        self.read_history(id, &live, false)
            .await
            .map_err(|error| session_failure(id, error))?;
        locked(&self.sessions).insert(id.to_string(), Arc::clone(&live));
        if catalogue_events.has_changed().unwrap_or(false) {
            self.spawn_recatalogue(live.directory.clone());
        }
        if command_events.has_changed().unwrap_or(false) {
            self.spawn_recommand(live.directory.clone());
        }
        self.follow();
        let polling = tokio::spawn(poll_jobs(
            self.me.clone(),
            id.to_string(),
            Arc::downgrade(&live),
        ));
        *locked(&live.job_poll) = Some(polling.abort_handle());
        if let Err(error) = self.read_pending(id, Some(&live)).await {
            tracing::warn!(session_id = id, %error, "could not read a session's waiting requests on open");
        }
        Ok(live)
    }

    /// The options of the session `info` describes. A catalogue that cannot be read leaves the
    /// session with none, since opening it does not depend on them.
    async fn read_settings(&self, id: &str, live: &Live, info: &Value) {
        let directory = info["location"]["directory"].as_str();
        match self.catalogue(directory).await {
            Ok(catalogue) => {
                let settings = Settings::read(catalogue, info);
                live.transcript.lock().await.config_options = settings.options();
                *locked(&live.settings) = Some(settings);
            }
            Err(error) => {
                tracing::warn!(session_id = id, %error, "could not read the models and agents of a session's location");
            }
        }
    }

    /// Reads the location's models and agents, and keeps them for the rows pushed after.
    async fn catalogue(&self, directory: Option<&str>) -> Result<Arc<Catalogue>, Error> {
        let ticket = locked(&self.gone_locations).ticket();
        let query = directory.map_or_else(String::new, |directory| {
            format!("?location%5Bdirectory%5D={}", encode(directory))
        });
        let paths = [
            format!("/api/model{query}"),
            format!("/api/model/default{query}"),
            format!("/api/agent{query}"),
        ];
        let (models, default, agents) = tokio::try_join!(
            self.client.get(&paths[0]),
            self.client.get(&paths[1]),
            self.client.get(&paths[2]),
        )?;
        let catalogue = Arc::new(Catalogue::read(&models, &default, &agents));
        if let Some(directory) = directory {
            locked(&self.gone_locations).answered(directory, ticket);
        }
        locked(&self.catalogues).insert(directory.map(ToString::to_string), Arc::clone(&catalogue));
        Ok(catalogue)
    }

    /// The location's commands. A list that cannot be read offers none, since nothing else
    /// depends on it. The `OpenCode` backend page § Slash commands
    async fn commands(&self, directory: Option<&str>) -> Commands {
        self.read_commands(directory).await.unwrap_or_else(|error| {
            tracing::warn!(%error, "could not read the commands of a session's location");
            Commands::default()
        })
    }

    async fn read_commands(&self, directory: Option<&str>) -> Result<Commands, Error> {
        let query = directory.map_or_else(String::new, |directory| {
            format!("?location%5Bdirectory%5D={}", encode(directory))
        });
        let answer = self.client.get(&format!("/api/command{query}")).await?;
        Ok(Commands::read(&answer))
    }

    /// Notes that what a location offers may have changed, and re-reads it for the held sessions.
    fn commands_changed(&self, directory: Option<String>) {
        self.command_events.send_modify(|events| *events += 1);
        self.spawn_recommand(directory);
    }

    fn spawn_recommand(&self, directory: Option<String>) {
        if let Some(hub) = self.me.upgrade() {
            tokio::spawn(async move { hub.recommand(directory).await });
        }
    }

    /// Reads the commands of every held session in `directory`, or of all of them when none is
    /// named, and pushes each set that changed. A list that cannot be read leaves the held one.
    async fn recommand(&self, directory: Option<String>) {
        let _reading = self.recommanding.lock().await;
        for (directory, sessions) in self.held_by_location(directory.as_ref()) {
            let commands = match self.read_commands(directory.as_deref()).await {
                Ok(commands) => commands,
                Err(error) => {
                    tracing::warn!(%error, "could not re-read the commands of a location");
                    continue;
                }
            };
            for (id, live) in sessions {
                if *locked(&live.commands) == commands {
                    continue;
                }
                let update = v2::AvailableCommandsUpdate::new(commands.offered().to_vec());
                *locked(&live.commands) = commands.clone();
                self.sink(&id, &live)
                    .change_session(SessionChange::Commands(update))
                    .await;
            }
        }
    }

    /// The held sessions in `directory`, or all of them when none is named, by their location.
    fn held_by_location(
        &self,
        directory: Option<&String>,
    ) -> HashMap<Option<String>, Vec<(String, Arc<Live>)>> {
        let mut held: HashMap<_, Vec<_>> = HashMap::new();
        for (id, live) in locked(&self.sessions).iter() {
            if directory.is_none() || live.directory.as_ref() == directory {
                held.entry(live.directory.clone())
                    .or_default()
                    .push((id.clone(), Arc::clone(live)));
            }
        }
        held
    }

    /// Notes that what a location lists may have changed, and re-reads it for the held sessions.
    fn catalogue_changed(&self, directory: Option<String>) {
        self.catalogue_events.send_modify(|events| *events += 1);
        self.spawn_recatalogue(directory);
    }

    fn spawn_recatalogue(&self, directory: Option<String>) {
        if let Some(hub) = self.me.upgrade() {
            tokio::spawn(async move { hub.recatalogue(directory).await });
        }
    }

    /// Reads the models and agents of every held session in `directory`, or of all of them when
    /// none is named, and pushes each set that changed. The `OpenCode` backend page § Session options
    async fn recatalogue(&self, directory: Option<String>) {
        let _reading = self.recataloguing.lock().await;
        let mut held = self.held_by_location(directory.as_ref());
        // A row pushed for a session not held reads its settings from the last catalogue read.
        if locked(&self.catalogues).contains_key(&directory) {
            held.entry(directory).or_default();
        }
        for (directory, sessions) in held {
            let catalogue = match self.catalogue(directory.as_deref()).await {
                Ok(catalogue) => catalogue,
                Err(error) => {
                    tracing::warn!(%error, "could not re-read the models and agents of a location that changed");
                    continue;
                }
            };
            for (id, live) in sessions {
                self.apply_catalogue(&id, &live, &catalogue).await;
            }
        }
    }

    async fn apply_catalogue(&self, id: &str, live: &Live, catalogue: &Arc<Catalogue>) {
        let known = {
            let mut settings = locked(&live.settings);
            *settings = settings
                .take()
                .map(|settings| settings.over(Arc::clone(catalogue)));
            settings.is_some()
        };
        if !known {
            let path = format!("/api/session/{}", encode(id));
            match self.client.get(&path).await {
                Ok(info) => {
                    *locked(&live.settings) =
                        Some(Settings::read(Arc::clone(catalogue), &info["data"]));
                }
                Err(error) => {
                    tracing::warn!(session_id = id, %error, "could not read what a session runs on");
                }
            }
        }
        if self.reconfigured(id, live).await {
            self.publish_row(id).await;
        }
    }

    /// Folds the session's stored messages, oldest first. What the transcript already holds is skipped.
    async fn read_history(&self, id: &str, live: &Live, announce: bool) -> Result<(), Error> {
        let mut own = live.own.lock().await;
        self.read_history_into(id, live, &mut own, announce)
            .await
            .map(|_| ())
    }

    async fn read_history_into(
        &self,
        id: &str,
        live: &Live,
        own: &mut Own,
        announce: bool,
    ) -> Result<bool, Error> {
        let sink = self.sink(id, live);
        let ended = live
            .transcript
            .lock()
            .await
            .entries()
            .iter()
            .filter(|entry| matches!(entry.body, EntryBody::TurnEnd(_)))
            .count();
        own.begin_read(ended);
        let mut cursor: Option<String> = None;
        for _ in 0..MAX_PAGES {
            // A cursor carries its order, and 2.2.6 refuses one sent beside `order` with a 400.
            let path = match &cursor {
                Some(cursor) => format!(
                    "/api/session/{}/message?cursor={}",
                    encode(id),
                    encode(cursor)
                ),
                None => format!("/api/session/{}/message?order=asc", encode(id)),
            };
            let page = self.client.get(&path).await?;
            for message in page["data"].as_array().into_iter().flatten() {
                turns::stored_message(&sink, own, message, announce).await;
            }
            match page["cursor"]["next"].as_str() {
                Some(next) => cursor = Some(next.to_string()),
                None => break,
            }
        }
        let ended: Vec<(String, v2::ToolCallStatus)> = locked(&live.ended)
            .iter()
            .map(|(call_id, status)| (call_id.clone(), status.clone()))
            .collect();
        for (call_id, status) in ended {
            shell::restore(&sink, &call_id, status).await;
        }
        let mut held = live.transcript.lock().await;
        held.running = held.turn_open();
        Ok(own.lost_stored_prompt())
    }

    /// Waits this long before reopening a dropped `/api/event` stream.
    #[cfg(any(test, feature = "testing"))]
    pub fn set_reconnect_delay(&self, delay: Duration) {
        *locked(&self.reconnect_delay) = delay;
    }

    /// Applies from the next `/api/event` connection on.
    #[cfg(any(test, feature = "testing"))]
    pub fn set_stream_silence(&self, silence: Duration) {
        *locked(&self.stream_silence) = silence;
    }

    /// Polls a session's running background jobs this often.
    #[cfg(any(test, feature = "testing"))]
    pub fn set_job_poll(&self, every: Duration) {
        *locked(&self.job_poll) = every;
    }

    /// How long `session/new` waits for a cold location to list what its starting values name,
    /// in place of `STARTING_WAIT`.
    #[cfg(any(test, feature = "testing"))]
    pub fn set_starting_wait(&self, wait: Duration) {
        *locked(&self.starting_wait) = wait;
    }

    /// The `OpenCode` backend page § Background jobs
    async fn read_running_jobs(&self, id: &str) -> Result<Vec<Value>, Error> {
        let jobs = self
            .client
            .get(&format!(
                "/api/experimental/job?sessionID={}&status=running",
                encode(id)
            ))
            .await?;
        Ok(jobs["data"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|job| job["status"] == "running")
            .cloned()
            .collect())
    }

    /// Reads the running jobs once: the row's count, pushed when it changed, and the shells
    /// followed on their calls. A failed read keeps the last count and the shells as they were.
    async fn refresh_jobs(&self, id: &str, live: &Live) {
        let _reading = live.jobs_read.lock().await;
        let jobs = match self.read_running_jobs(id).await {
            Ok(jobs) => jobs,
            Err(error) => {
                tracing::debug!(session_id = %id, %error, "could not read a session's background jobs");
                return;
            }
        };
        let count = u32::try_from(jobs.len()).ok().filter(|count| *count > 0);
        *locked(&live.background) = count;
        if *locked(&live.published) != count && self.publish_row(id).await {
            *locked(&live.published) = count;
        }
        self.follow_shells(id, live, &jobs).await;
    }

    async fn follow_shells(&self, id: &str, live: &Live, jobs: &[Value]) {
        let running: Vec<(String, String)> = {
            let own = live.own.lock().await;
            shell::running_shells(jobs)
                .filter_map(|shell_id| {
                    own.shell_call(shell_id)
                        .map(|call_id| (call_id.to_string(), shell_id.to_string()))
                })
                .collect()
        };
        let ended: Vec<(String, Followed)> = {
            let mut shells = locked(&live.shells);
            let gone: Vec<String> = shells
                .keys()
                .filter(|call_id| !running.iter().any(|(running, _)| running == *call_id))
                .cloned()
                .collect();
            gone.into_iter()
                .filter_map(|call_id| shells.remove(&call_id).map(|followed| (call_id, followed)))
                .collect()
        };
        let sink = self.sink(id, live);
        let directory = live.directory.as_deref();
        for (call_id, shell_id) in running {
            let resumed = {
                let mut shells = locked(&live.shells);
                let resumed = shells
                    .get(&call_id)
                    .filter(|followed| followed.shell_id == shell_id)
                    .map(|followed| followed.cursor);
                if resumed.is_none() {
                    shells.insert(
                        call_id.clone(),
                        Followed {
                            shell_id: shell_id.clone(),
                            cursor: 0,
                            stop_asked: false,
                            failed_tail_reads: 0,
                        },
                    );
                }
                resumed
            };
            let cursor =
                shell::follow(&sink, &self.client, directory, &call_id, &shell_id, resumed).await;
            if let Some(followed) = locked(&live.shells).get_mut(&call_id) {
                followed.cursor = cursor;
            }
        }
        for (call_id, mut followed) in ended {
            let (cursor, tail) =
                shell::read_rest(&sink, &self.client, directory, &call_id, &followed).await;
            followed.cursor = cursor;
            if tail == Tail::Failed && followed.failed_tail_reads + 1 < shell::TAIL_READS {
                followed.failed_tail_reads += 1;
                locked(&live.shells).insert(call_id, followed);
                continue;
            }
            let status = shell::finish(&sink, &call_id, &followed).await;
            locked(&live.ended).insert(call_id, status);
        }
    }

    /// Stops a followed shell by `DELETE /api/shell/{id}`, then reads the jobs again at once so
    /// the row's count and the call follow. The `OpenCode` backend page § Background jobs
    ///
    /// # Errors
    /// Fails with the RPC error the request answers.
    pub async fn cancel_tool_call(&self, params: CancelToolCallRequest) -> Reply {
        let refusal = format!("tool call {} cannot be cancelled", params.tool_call_id);
        self.stop_shell(&params.session_id.0, &params.tool_call_id.0, refusal)
            .await?;
        serde_json::to_value(CancelToolCallResponse::new())
            .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// A background shell's terminal is named by the call that started it, so it stops as that
    /// call does. The `OpenCode` backend page § Background jobs
    ///
    /// # Errors
    /// Fails with the RPC error the request answers.
    pub async fn cancel_terminal(&self, params: CancelTerminalRequest) -> Reply {
        let refusal = format!("terminal {} cannot be cancelled", params.terminal_id);
        self.stop_shell(&params.session_id.0, &params.terminal_id.0, refusal)
            .await?;
        serde_json::to_value(CancelTerminalResponse::new())
            .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    async fn stop_shell(
        &self,
        session_id: &str,
        call_id: &str,
        refusal: String,
    ) -> Result<(), RpcError> {
        self.known_session(session_id).await?;
        let live = self.live(session_id).await?;
        let shell_id = locked(&live.shells)
            .get_mut(call_id)
            .map(|followed| {
                followed.stop_asked = true;
                followed.shell_id.clone()
            })
            .ok_or_else(|| RpcError::invalid_params(refusal))?;
        let location = shell::location(live.directory.as_deref());
        let query = if location.is_empty() {
            String::new()
        } else {
            format!("?{location}")
        };
        let removed = self
            .client
            .delete(&format!("/api/shell/{}{query}", encode(&shell_id)))
            .await;
        if let Err(error) = removed {
            if let Some(followed) = locked(&live.shells).get_mut(call_id) {
                followed.stop_asked = false;
            }
            return Err(failure(error));
        }
        self.refresh_jobs(session_id, &live).await;
        Ok(())
    }

    /// Starts the one task that follows `/api/event`, once.
    fn follow(&self) {
        if !self.following.swap(true, Ordering::AcqRel) {
            tokio::spawn(events::follow(self.me.clone()));
        }
    }

    async fn resync(&self) {
        self.catalogue_changed(None);
        self.commands_changed(None);
        let held: Vec<(String, Arc<Live>)> = locked(&self.sessions)
            .iter()
            .map(|(id, live)| (id.clone(), Arc::clone(live)))
            .collect();
        for (id, live) in held {
            self.reread(&id, &live).await;
            if let Err(error) = self.read_pending(&id, Some(&live)).await {
                tracing::warn!(session_id = id, %error, "could not re-read a session's requests after the event stream dropped");
            }
        }
        self.resync_unheld().await;
    }

    /// A session this hub does not hold open has no transcript or stream-side turn flag to
    /// rebuild from a gap, so a turn that ended while the stream was down would otherwise leave
    /// it `running` forever: drop what a dropped stream cannot vouch for, and reconcile its
    /// pending permissions and forms the way `read_pending` does for a held session.
    async fn resync_unheld(&self) {
        locked(&self.seeded).clear();
        let unheld: Vec<String> = {
            let sessions = locked(&self.sessions);
            let mut ids: HashSet<String> = locked(&self.running).iter().cloned().collect();
            ids.extend(self.asks.waiting(|asked| Some(asked.session_id.clone())));
            ids.extend(
                self.questions
                    .waiting(|questioning| Some(questioning.asked.session_id.clone())),
            );
            ids.retain(|id| !sessions.contains_key(id));
            ids.into_iter().collect()
        };
        for id in unheld {
            locked(&self.running).remove(&id);
            if let Err(error) = self.read_pending(&id, None).await {
                tracing::warn!(session_id = id, %error, "could not reconcile an unheld session's requests after the event stream dropped");
            }
            self.publish_unheld_standing(&id);
        }
    }

    /// Folds what a session gained while the stream was down, and replaces its transcript when a
    /// revert by another client deleted prompts it held: the stream has no replay to say so.
    async fn reread(&self, id: &str, live: &Live) {
        let mut own = live.own.lock().await;
        match self.read_history_into(id, live, &mut own, true).await {
            Ok(false) => {}
            Ok(true) => {
                if let Err(error) = self.replace_transcript(id, live, &mut own, None).await {
                    tracing::warn!(session_id = id, %error, "could not re-read a session whose prompts were reverted");
                }
            }
            Err(error) => {
                tracing::warn!(session_id = id, %error, "could not re-read a session after the event stream dropped");
            }
        }
    }

    async fn mute_streaming(&self) {
        let held: Vec<Arc<Live>> = locked(&self.sessions).values().map(Arc::clone).collect();
        for live in held {
            live.own.lock().await.mute_streaming();
        }
    }

    /// A message sent while the stream was down may have been delivered unheard, and the
    /// re-read does not say, so its sender is told instead of waiting for an event.
    fn lose_inbox_waits(&self) {
        for live in locked(&self.sessions).values() {
            live.inbox.lost();
        }
    }

    /// Tracks a running turn for every session, held or not: `unheld_standing()`'s source.
    fn note_running(&self, id: &str, kind: Option<&str>) {
        match kind {
            Some("session.execution.started") => {
                locked(&self.running).insert(id.to_string());
            }
            Some(
                "session.execution.succeeded"
                | "session.execution.interrupted"
                | "session.execution.failed",
            ) => {
                locked(&self.running).remove(id);
            }
            _ => {}
        }
    }

    /// Bookkeeping for a permission or a form, for every session, held or not; `live` additionally
    /// folds it into the transcript and pushes it, for one this hub holds open.
    async fn note_ask_event(
        &self,
        id: &str,
        kind: Option<&str>,
        data: &Value,
        live: Option<&Live>,
    ) {
        if kind.is_some_and(|kind| kind.starts_with("permission.") || kind.starts_with("form.")) {
            self.ask_events.fetch_add(1, Ordering::AcqRel);
        }
        match kind {
            Some("permission.asked") => self.raise_permission(id, live, data, Seen::Arrived).await,
            Some("permission.replied") => {
                let outcome = data["reply"].as_str().and_then(ask::outcome);
                if let (Some(request), Some(outcome)) = (data["requestID"].as_str(), outcome) {
                    let request = question_id::of(id, request);
                    self.settle_permission(live, &request, outcome).await;
                }
            }
            Some("form.created") => {
                self.raise_form(id, live, &data["form"], Seen::Arrived)
                    .await;
            }
            Some("form.replied") => {
                if let Some(form) = data["id"].as_str() {
                    let form = question_id::of(id, form);
                    self.settle_form(live, &form, |fields| ask::response(fields, &data["answer"]))
                        .await;
                }
            }
            Some("form.cancelled") => {
                if let Some(form) = data["id"].as_str() {
                    let form = question_id::of(id, form);
                    self.settle_form(live, &form, |_| elicitation::cancelled())
                        .await;
                }
            }
            _ => {}
        }
    }

    /// Whether `event` says what a location offers changed, which names no session.
    fn on_location_event(&self, event: &Value) -> bool {
        let directory = || {
            event["location"]["directory"]
                .as_str()
                .map(ToString::to_string)
        };
        match event["type"].as_str() {
            Some("command.updated") => {
                self.commands_changed(directory());
                true
            }
            Some("model.updated" | "provider.updated" | "agent.updated") => {
                self.catalogue_changed(directory());
                true
            }
            _ => false,
        }
    }

    async fn on_event(&self, event: &Value) {
        let data = &event["data"];
        if self.on_location_event(event) {
            return;
        }
        let Some(id) = data["sessionID"]
            .as_str()
            .or_else(|| data["form"]["sessionID"].as_str())
        else {
            return;
        };
        let kind = event["type"].as_str();
        self.note_running(id, kind);
        let live = locked(&self.sessions).get(id).cloned();
        self.note_ask_event(id, kind, data, live.as_deref()).await;
        if kind == Some("session.created") && data["parentID"].is_null() {
            self.note_created(id).await;
        }
        if kind == Some("session.renamed") {
            self.note_renamed(id, data["title"].as_str().unwrap_or_default())
                .await;
        }

        // Everything below needs the session's folded transcript, so it only runs while this hub
        // holds the session open.
        let Some(live) = live else {
            self.publish_unheld_turn(id, kind);
            if let Some(kind @ ("session.model.selected" | "session.agent.selected")) = kind {
                self.selected(id, None, kind, data).await;
            }
            return;
        };
        let sink = self.sink(id, &live);
        let mut own = live.own.lock().await;
        match kind {
            Some(
                kind @ ("session.inbox.enqueued"
                | "session.inbox.delivered"
                | "session.inbox.cancelled"),
            ) => {
                let running = live.transcript.lock().await.running;
                inbox_event(kind, data, &sink, &mut own, &live.inbox, running).await;
            }
            Some("session.revert.committed") => {
                if let Some(to) = data["to"].as_str().filter(|to| !own.take_replaced(to))
                    && let Err(error) = self.replace_transcript(id, &live, &mut own, Some(to)).await
                {
                    tracing::warn!(session_id = id, %error, "could not re-read a session after another client's revert");
                }
            }
            Some(kind @ ("session.model.selected" | "session.agent.selected")) => {
                self.selected(id, Some(&live), kind, data).await;
            }
            Some("session.execution.started") => {
                live.transcript.lock().await.running = true;
                self.publish_row(id).await;
            }
            Some("session.text.started") => turns::text_started(&mut own, data),
            Some("session.reasoning.started") => turns::reasoning_started(&mut own, data),
            Some("session.text.delta") => turns::text_delta(&sink, &mut own, data).await,
            Some("session.reasoning.delta") => {
                turns::reasoning_delta(&sink, &mut own, data).await;
            }
            Some("session.text.ended") => turns::text_ended(&sink, &mut own, data).await,
            Some("session.reasoning.ended") => turns::reasoning_ended(&sink, &mut own, data).await,
            Some("session.tool.input.started") => {
                turns::tool_input_started(&sink, &mut own, data).await;
            }
            Some("session.tool.called") => turns::tool_called(&sink, &mut own, data).await,
            Some("session.tool.success") => turns::tool_succeeded(&sink, &mut own, data).await,
            Some("session.tool.failed") => turns::tool_failed(&sink, &mut own, data).await,
            Some("session.execution.succeeded") => {
                own.forget_command_echoes();
                self.link_open_turn(&live, &sink).await;
                turns::turn_ended(&sink, "end_turn", true).await;
                live.transcript.lock().await.running = false;
            }
            Some("session.execution.interrupted") => {
                own.forget_command_echoes();
                self.link_open_turn(&live, &sink).await;
                turns::turn_ended(&sink, "cancelled", true).await;
                live.transcript.lock().await.running = false;
            }
            Some("session.execution.failed") => {
                own.forget_command_echoes();
                self.link_open_turn(&live, &sink).await;
                let message = data["error"]["message"].as_str().map(ToString::to_string);
                turns::turn_failed(&sink, message, true).await;
                live.transcript.lock().await.running = false;
            }
            _ => {}
        }
    }

    /// A model or agent chosen for the session, here or in another client, changes its options
    /// and its row. A session nobody holds has only its row, pushed once a listing has shown it.
    async fn selected(&self, id: &str, live: Option<&Live>, kind: &str, data: &Value) {
        let Some(live) = live else {
            if locked(&self.listed).contains_key(id) {
                self.publish_row(id).await;
            }
            return;
        };
        if let Some(settings) = locked(&live.settings).as_mut() {
            if kind == "session.model.selected" {
                settings.update_model(&data["model"]);
            } else {
                settings.update_agent(data["agent"].as_str());
            }
        }
        if self.reconfigured(id, live).await {
            self.publish_row(id).await;
        }
    }

    /// Opens a session, replaying what it holds.
    ///
    /// # Errors
    /// Fails with the RPC error the request answers.
    pub async fn open_session(&self, params: OpenSessionRequest, hold: &SnapshotHold) -> Reply {
        let id = params.session_id;
        let live = self.live(&id).await?;
        let transcript = live.transcript.lock().await;
        hold.begin();
        let pending_elicitations = self.pending_elicitations(&id);
        let status = bound_status(self.holds(&id, AskScope::Turn), transcript.running);
        let opened = OpenSessionResponse {
            cursors: Vec::new(),
            pending_permissions: self.pending_permissions(&id),
            session_id: id,
            transcript: transcript.entries().to_vec(),
            pending_elicitations,
            state: status,
            seq: transcript.seq(),
            config_options: uniji_server::model_config::present(&transcript.config_options),
            available_commands: transcript.commands.clone(),
            prompt_suggestions: Vec::new(),
            earlier: None,
        };
        serde_json::to_value(opened).map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// The `OpenCode` backend page § Sessions
    ///
    /// # Errors
    /// Fails with the RPC error the request answers.
    pub async fn new_session(&self, params: NewSessionRequest) -> Reply {
        let cut = match params.uniji().worktree {
            Some(_) => Some(self.cut_worktree(params.cwd.as_deref()).await?),
            None => None,
        };
        let location = cut
            .as_ref()
            .map(|cut| cut.directory.clone())
            .or_else(|| params.cwd.clone());
        let started = self.start_session(&params, location.as_deref()).await;
        if let Some(cut) = cut {
            if started.is_ok() {
                locked(&self.worktrees).insert(
                    cut.directory,
                    list::Cut {
                        root: cut.root,
                        project_id: cut.project_id,
                        kept: None,
                    },
                );
            } else {
                self.discard_worktree(&cut).await;
            }
        }
        started
    }

    async fn start_session(&self, params: &NewSessionRequest, location: Option<&Path>) -> Reply {
        let mut body = match location {
            Some(location) => {
                uniji_server::check_cwd(location)?;
                json!({"location": {"directory": location}})
            }
            None => json!({}),
        };
        let directory = location.map(Path::to_string_lossy);
        let read = self
            .starting_catalogue(directory.as_deref(), &params.config_options)
            .await;
        let settings = match read {
            Ok(catalogue) => {
                if let Some(model) = catalogue.unlisted_model(&params.config_options) {
                    return Err(RpcError::option_refused(
                        format!("OpenCode lists no model {model} there"),
                        None,
                    ));
                }
                let (settings, fields) = Settings::starting(catalogue, &params.config_options);
                if let Some(object) = body.as_object_mut() {
                    object.extend(fields);
                }
                Some(settings)
            }
            Err(error) if params.config_options.is_empty() => {
                tracing::warn!(%error, "could not read the models and agents of a new session's location");
                None
            }
            Err(error) => return Err(failure(error)),
        };
        let created = self
            .client
            .post("/api/session", &body)
            .await
            .map_err(failure)?;
        let id = created["data"]["id"].as_str().ok_or_else(|| {
            RpcError::agent_failed("OpenCode created a session without naming it", None)
        })?;
        let commands = self.commands(directory.as_deref()).await;
        serde_json::to_value(
            NewSessionResponse::new(id)
                .config_options(settings.map_or_else(Vec::new, |settings| {
                    uniji_server::model_config::present(&settings.options())
                }))
                .available_commands(commands.offered().to_vec()),
        )
        .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// The location's catalogue once it lists every model and agent `config` names, or as it
    /// stands when the wait for that runs out. The `OpenCode` backend page § Session options
    async fn starting_catalogue(
        &self,
        directory: Option<&str>,
        config: &[InitialSessionConfigOption],
    ) -> Result<Arc<Catalogue>, Error> {
        let mut events = self.catalogue_events.subscribe();
        let deadline = Instant::now() + *locked(&self.starting_wait);
        loop {
            events.mark_unchanged();
            let catalogue = self.catalogue(directory).await?;
            if config.iter().all(|choice| catalogue.lists(choice)) || Instant::now() >= deadline {
                return Ok(catalogue);
            }
            let next = deadline.min(Instant::now() + STARTING_POLL);
            let _ = tokio::time::timeout_at(next, events.changed()).await;
        }
    }

    /// A detached worktree of the project holding `cwd`, cut from its `HEAD`. The directory is
    /// listed first, since `OpenCode` learns a directory's project by listing it.
    /// The `OpenCode` backend page § Sessions
    async fn cut_worktree(&self, cwd: Option<&Path>) -> Result<Cut, RpcError> {
        let cwd =
            cwd.ok_or_else(|| RpcError::invalid_params("a worktree needs the cwd to cut it from"))?;
        uniji_server::check_cwd(cwd)?;
        let cwd = directory::normal(cwd);
        self.client
            .get(&format!(
                "/api/fs/list?location%5Bdirectory%5D={}",
                encode(&cwd.to_string_lossy())
            ))
            .await
            .map_err(|error| match error {
                Error::Unexpected {
                    status: 400 | 404, ..
                } => RpcError::cwd_unavailable(
                    cwd.display(),
                    format!("{} is not a directory on OpenCode's host", cwd.display()),
                    None,
                ),
                error => failure(error),
            })?;
        let projects =
            directory::projects(&self.client.get("/api/project").await.map_err(failure)?);
        let project = directory::holding(&projects, &cwd);
        if project.is_some_and(|project| !project.is_git) {
            return Err(RpcError::not_a_repository(
                cwd.display(),
                format!("{} is in no git repository", cwd.display()),
            ));
        }
        let (project, id) = project
            .and_then(|project| Some((project, project.id.as_deref()?)))
            .ok_or_else(|| {
                RpcError::worktree_failed(
                    cwd.display(),
                    format!("{} is in no project OpenCode knows", cwd.display()),
                    None,
                )
            })?;
        let made = self
            .client
            .post("/api/worktree", &json!({"projectID": id}))
            .await
            .map_err(|error| match error {
                Error::Unexpected {
                    status: 400,
                    ref said,
                    ..
                } => uncut(&cwd, &error, said.as_deref()),
                error => failure(error),
            })?;
        let made = made["directory"]
            .as_str()
            .map(PathBuf::from)
            .filter(|made| made.is_absolute())
            .ok_or_else(|| {
                RpcError::agent_failed("OpenCode created a worktree without naming it", None)
            })?;
        Ok(Cut {
            directory: made,
            root: project.root.clone(),
            project_id: id.to_string(),
        })
    }

    /// Removes a worktree whose session was never created; a refusal leaves it for `OpenCode`'s own clients.
    async fn discard_worktree(&self, cut: &Cut) {
        let body = json!({"projectID": cut.project_id, "directory": cut.directory, "force": true});
        if let Err(error) = self.client.delete_with("/api/worktree", &body).await {
            tracing::warn!(%error, directory = %cut.directory.display(), "could not remove a worktree no session was created in");
        }
    }

    /// The `OpenCode` backend page § Session options
    ///
    /// # Errors
    /// Fails with the RPC error the request answers.
    pub async fn session_options(&self, params: SessionOptionsRequest) -> Reply {
        if let Some(cwd) = &params.cwd {
            uniji_server::check_cwd(cwd)?;
        }
        let directory = params.cwd.as_deref().map(|cwd| cwd.to_string_lossy());
        let catalogue = self
            .catalogue(directory.as_deref())
            .await
            .map_err(failure)?;
        let (settings, _) = Settings::starting(catalogue, &params.uniji().config_options);
        let commands = self.commands(directory.as_deref()).await;
        serde_json::to_value(
            SessionOptionsResponse::new()
                .config_options(uniji_server::model_config::present(&settings.options()))
                .available_commands(commands.offered().to_vec()),
        )
        .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// The `OpenCode` backend page § Session options
    ///
    /// # Errors
    /// Fails with the RPC error the request answers.
    pub async fn set_config_option(&self, params: SetSessionConfigOptionRequest) -> Reply {
        let id = params.session_id.0.to_string();
        let live = self.live(&id).await?;
        let change = locked(&live.settings)
            .as_ref()
            .ok_or_else(|| {
                RpcError::option_refused(
                    "the models and agents of this session's location could not be read",
                    None,
                )
            })?
            .with(&params.config_id.0, &params.value)?;
        if let Some((route, next)) = change {
            self.client
                .post(
                    &format!("/api/session/{}/{}", encode(&id), route.path),
                    &route.body,
                )
                .await
                .map_err(|error| match error {
                    Error::Unexpected { status: 400, .. } => {
                        RpcError::option_refused(error.to_string(), None)
                    }
                    error => session_failure(&id, error),
                })?;
            {
                let mut settings = locked(&live.settings);
                // A re-read may have landed while the choice was being sent.
                let catalogue = settings.as_ref().map(|held| Arc::clone(held.catalogue()));
                *settings = Some(match catalogue {
                    Some(catalogue) => next.over(catalogue),
                    None => next,
                });
            }
            if self.reconfigured(&id, &live).await {
                self.publish_row(&id).await;
            }
        }
        let options = live.transcript.lock().await.config_options.clone();
        serde_json::to_value(SetSessionConfigOptionResponse::new(
            uniji_server::model_config::present(&options),
        ))
        .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// Publishes the session's options when what it runs on changed them, and says whether it did.
    async fn reconfigured(&self, id: &str, live: &Live) -> bool {
        let Some(options) = locked(&live.settings).as_ref().map(Settings::options) else {
            return false;
        };
        {
            let mut transcript = live.transcript.lock().await;
            if transcript.config_options == options {
                return false;
            }
            transcript.config_options.clone_from(&options);
        }
        let _ = self
            .events
            .send((config_changed(id.to_string(), &options), None));
        true
    }

    /// The `OpenCode` backend page § Directories
    ///
    /// # Errors
    /// Fails with the RPC error the request answers.
    pub async fn list_directory(&self, params: ListDirectoryRequest) -> Reply {
        if let Some(path) = params.path.as_deref() {
            uniji_server::directory::admit(path)?;
        }
        let projects =
            directory::projects(&self.client.get("/api/project").await.map_err(failure)?);
        let listing = match params.path.as_deref() {
            None => match projects.as_slice() {
                [only] => match self.explore(&projects, &only.root).await {
                    Ok(listing) => listing,
                    Err(_) => directory::root_set(&projects),
                },
                _ => directory::root_set(&projects),
            },
            Some(path) => {
                let path = directory::normal(path);
                let refused = || RpcError::path_not_browsable(path.display());
                if directory::holding(&projects, &path).is_none() {
                    return Err(refused());
                }
                self.explore(&projects, &path)
                    .await
                    .map_err(|error| match error {
                        Error::Unexpected {
                            status: 400 | 404, ..
                        } => refused(),
                        error => failure(error),
                    })?
            }
        };
        serde_json::to_value(listing).map_err(|error| RpcError::internal_error(error.to_string()))
    }

    async fn explore(
        &self,
        projects: &[Project],
        path: &Path,
    ) -> Result<uniji_protocol::directory::DirectoryListing, Error> {
        let answer = self
            .client
            .get(&format!(
                "/api/fs/list?location%5Bdirectory%5D={}",
                encode(&path.to_string_lossy())
            ))
            .await?;
        Ok(directory::listing(projects, path, &answer))
    }

    /// Folds the session's stored messages afresh after a revert committed, and tells clients to
    /// re-read. The push goes out even when the read fails, since a stale transcript costs more
    /// than a needless re-read.
    async fn replace_transcript(
        &self,
        id: &str,
        live: &Live,
        own: &mut Own,
        to: Option<&str>,
    ) -> Result<(), Error> {
        own.reset_fold();
        live.transcript.lock().await.forget_history();
        self.submissions.forget_answered(id);
        let read = self.read_history_into(id, live, own, false).await;
        if let Some(to) = to {
            own.replaced_to(to);
        }
        let _ = self.events.send((
            Event::TranscriptReplaced(TranscriptReplacedNotification {
                session_id: id.to_string(),
            }),
            None,
        ));
        read.map(|_| ())
    }

    /// The `OpenCode` backend page § Fork and rewind
    ///
    /// # Errors
    /// Fails with the RPC error the request answers.
    pub async fn rewind(&self, params: RewindRequest) -> Reply {
        let grant = list::rewind_capability();
        let live = self.live(&params.session_id).await?;
        let mut own = live.own.lock().await;
        let running = live.transcript.lock().await.running;
        uniji_server::rewind::admit(&params, Some(&grant), running)?;
        let id = params.session_id;
        let message = own
            .opencode_id(&params.message_id)
            .map(ToString::to_string)
            .ok_or_else(|| no_prompt(&params.message_id))?;
        let base = format!("/api/session/{}/revert", encode(&id));
        let mut stage = json!({"messageID": message});
        if params.mode == RewindMode::Conversation {
            stage["files"] = json!(false);
        }
        if let Err(error) = self.client.post(&format!("{base}/stage"), &stage).await {
            if outcome_unknown(&error) {
                self.clear_revert(&id, &base).await;
            }
            return Err(revert_failure(&id, &params.message_id, error));
        }
        match self
            .client
            .post(&format!("{base}/commit"), &json!({}))
            .await
        {
            Ok(_) => {}
            Err(error) if outcome_unknown(&error) => {
                // Read as done, as docs/protocol/rewind.md has it: a needless re-read costs less
                // than a stale transcript.
                if let Err(read) = self.replace_transcript(&id, &live, &mut own, None).await {
                    tracing::warn!(session_id = id, error = %read, "could not re-read a session after a commit whose answer was lost");
                }
                return Err(RpcError::unanswered(format!(
                    "OpenCode's answer to the rewind was lost, so it is read as done: {error}"
                )));
            }
            Err(error) => {
                self.clear_revert(&id, &base).await;
                return Err(revert_failure(&id, &params.message_id, error));
            }
        }
        if !own.take_replaced(&message) {
            self.replace_transcript(&id, &live, &mut own, Some(&message))
                .await
                .map_err(failure)?;
        }
        Ok(json!({}))
    }

    async fn clear_revert(&self, id: &str, path: &str) {
        if let Err(error) = self.client.delete(path).await {
            tracing::warn!(session_id = id, %error, "could not clear a staged revert");
        }
    }

    /// The `OpenCode` backend page § Fork and rewind
    ///
    /// # Errors
    /// Fails with the RPC error the request answers.
    pub async fn fork(&self, params: ForkSessionRequest) -> Reply {
        let source = params.session_id.clone();
        if params.cwd.is_some() {
            return Err(RpcError::invalid_params(
                "an OpenCode fork runs where its source does, so it takes no cwd",
            ));
        }
        let uniji = params.uniji();
        let first = match uniji.prompt.filter(|prompt| !prompt.is_empty()) {
            Some(prompt) => Some(self.outgoing(&PromptRequest::new(source.clone(), prompt))?),
            None => None,
        };
        let mut body = json!({});
        if let Some(wire) = &uniji.message_id {
            let live = self.live(&source).await?;
            let own = live.own.lock().await;
            body["before"] = own.opencode_id(wire).ok_or_else(|| no_prompt(wire))?.into();
        }
        let forked = self
            .client
            .post(&format!("/api/session/{}/fork", encode(&source)), &body)
            .await
            .map_err(|error| match (&uniji.message_id, error) {
                (Some(wire), Error::Unexpected { status: 404, .. }) => no_prompt(wire),
                (_, error) => session_failure(&source, error),
            })?;
        let id = forked["data"]["id"].as_str().ok_or_else(|| {
            RpcError::agent_failed("OpenCode forked a session without naming it", None)
        })?;
        match self.settle_fork(id, &params.config_options, first).await {
            Ok(forked) => serde_json::to_value(forked)
                .map_err(|error| RpcError::internal_error(error.to_string())),
            Err(error) => {
                let path = format!("/api/session/{}", encode(id));
                if let Err(deleted) = self.client.delete(&path).await {
                    tracing::warn!(session_id = id, error = %deleted, "could not delete a fork whose first prompt was refused");
                }
                Err(error)
            }
        }
    }

    async fn settle_fork(
        &self,
        id: &str,
        values: &[InitialSessionConfigOption],
        first: Option<(String, Outgoing)>,
    ) -> Result<ForkSessionResponse, RpcError> {
        let live = self.live(id).await?;
        self.take_starting_values(id, values).await;
        if let Some((text, outgoing)) = first {
            self.deliver(id, text, outgoing).await?;
        }
        let options = live.transcript.lock().await.config_options.clone();
        let commands = locked(&live.commands).offered().to_vec();
        Ok(uniji_protocol::session::forked(id, ForkHistory::Verbatim)
            .config_options(uniji_server::model_config::present(&options))
            .available_commands(commands))
    }

    async fn take_starting_values(&self, id: &str, values: &[InitialSessionConfigOption]) {
        for starting in values.iter().cloned() {
            let set = SetSessionConfigOptionRequest::new(
                id.to_string(),
                starting.config_id,
                starting.value,
            );
            if let Err(error) = self.set_config_option(set).await {
                tracing::info!(session_id = id, ?error, "a starting value was not taken");
            }
        }
    }

    /// The `OpenCode` backend page § Media
    /// A prompt sent while a turn runs is queued behind it, and answered once handed over.
    /// The `OpenCode` backend page § Turns
    ///
    /// # Errors
    /// Fails with the RPC error the request answers.
    pub async fn prompt(&self, params: PromptRequest, mut withdrawal: Withdrawal) -> Reply {
        let id = params.session_id.clone();
        let (text, outgoing) = self.outgoing(&params)?;
        let hand_over = self.hand_overs.accept(&id.0);
        let sender = self.vouch(sender::named_on_prompt(&params)).await?;
        let live = self.live(&id.0).await?;
        let invoked = locked(&live.commands)
            .invoked(&text)
            .map(|(name, args)| (name.to_string(), args.to_string()));
        if let Some((name, args)) = invoked {
            return self
                .run_command(&id.0, &live, (&name, &args), text, outgoing, hand_over)
                .await;
        }
        live.own.lock().await.forget_command_echoes();
        let queueing = live.transcript.lock().await.running;
        let expecting = queueing.then(|| live.inbox.await_settlement());
        hand_over.send()?;
        let message_id = self
            .post(
                &id.0,
                &text,
                &outgoing,
                queueing.then_some("queue"),
                sender.as_ref(),
            )
            .await?;
        let hand_over = (!queueing).then_some(hand_over);
        if let Some(expecting) = expecting {
            if let Some(queued) = withdrawal.queued() {
                let _ = queued.send(());
            }
            match self
                .settled(&id.0, &message_id, &expecting, &mut withdrawal)
                .await
            {
                Settled::Cancelled => {
                    return Err(RpcError::request_cancelled(
                        "OpenCode cancelled the queued prompt",
                    ));
                }
                Settled::Lost => return Err(delivery_lost()),
                Settled::Delivered => {}
            }
        }
        let entry = self
            .record(&id.0, &live, &message_id, text, outgoing, sender)
            .await;
        {
            let mut held = live.transcript.lock().await;
            held.running = held.turn_open();
        }
        self.stop_if_cancelled(&id.0, hand_over).await;
        serde_json::to_value(PromptResponse::new(fold::minted_message_id(entry)))
            .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// Interrupts the turn `OpenCode` opened for a prompt, if a cancel landed as it took it.
    async fn stop_if_cancelled(&self, id: &str, hand_over: Option<HandOver<'_>>) {
        if hand_over.is_some_and(HandOver::taken)
            && let Err(error) = self.interrupt(id).await
        {
            tracing::warn!(session_id = %id, ?error, "could not stop a turn cancelled as it was handed over");
        }
    }

    /// Runs a listed command through its own route. The fold is held across the call, so the user
    /// item the command admits finds the typed prompt already recorded. The session reads running
    /// only once `OpenCode` starts a turn, since a command may admit nothing.
    /// The `OpenCode` backend page § Slash commands
    async fn run_command(
        &self,
        id: &str,
        live: &Live,
        (name, args): (&str, &str),
        text: String,
        outgoing: Outgoing,
        hand_over: HandOver<'_>,
    ) -> Reply {
        if live.transcript.lock().await.running {
            return Err(RpcError::turn_running(id));
        }
        let mut body = json!({"name": name, "text": args});
        if !outgoing.files.is_empty() {
            body["files"] = Value::Array(outgoing.files.clone());
        }
        let mut own = live.own.lock().await;
        hand_over.send()?;
        self.client
            .post(&format!("/api/session/{}/command", encode(id)), &body)
            .await
            .map_err(|error| match error {
                Error::Unexpected { status: 404, .. } => RpcError::agent_failed(
                    format!("OpenCode has no command /{name} for this session any more"),
                    None,
                ),
                error => failure(error),
            })?;
        let links = outgoing.recorded(&self.uploads, id);
        let entry = turns::command(&self.sink(id, live), &mut own, text, links).await;
        drop(own);
        self.stop_if_cancelled(id, Some(hand_over)).await;
        serde_json::to_value(PromptResponse::new(fold::minted_message_id(entry)))
            .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// A steer with no turn running is a prompt. `OpenCode` hands a steer its turn missed over
    /// ahead of what it queued. The `OpenCode` backend page § Turns
    ///
    /// # Errors
    /// Fails with the RPC error the request answers.
    pub async fn steer(&self, params: PromptRequest, mut withdrawal: Withdrawal) -> Reply {
        let id = params.session_id.0.clone();
        let live = self.live(&id).await?;
        if !live.transcript.lock().await.running {
            return self.prompt(params, withdrawal).await;
        }
        let sender = self.vouch(sender::named_on_prompt(&params)).await?;
        let (text, outgoing) = self.outgoing(&params)?;
        let expecting = live.inbox.await_settlement();
        let message_id = self
            .post(&id, &text, &outgoing, Some("steer"), sender.as_ref())
            .await
            .map_err(unanswered_if_lost)?;
        if let Some(accepted) = withdrawal.queued() {
            let _ = accepted.send(());
        }
        match self
            .settled(&id, &message_id, &expecting, &mut withdrawal)
            .await
        {
            Settled::Delivered => {}
            Settled::Cancelled => {
                return Err(RpcError::request_cancelled("OpenCode cancelled the steer"));
            }
            Settled::Lost => return Err(unanswered_if_lost(delivery_lost())),
        }
        drop(expecting);
        let entry = self
            .record(&id, &live, &message_id, text, outgoing, sender)
            .await;
        serde_json::to_value(PromptResponse::new(fold::minted_message_id(entry)))
            .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// How an admitted item settles, cancelled in the server's inbox once its client withdraws it.
    /// The server answers 204 for an item it already delivered, so only the event says which.
    /// The `OpenCode` backend page § Turns
    async fn settled(
        &self,
        id: &str,
        message_id: &str,
        expecting: &Expecting<'_>,
        withdrawal: &mut Withdrawal,
    ) -> Settled {
        let mut settled = pin!(expecting.settled(message_id));
        tokio::select! {
            biased;
            () = withdrawal.requested() => {}
            settled = &mut settled => return settled,
        }
        let mut cancelling = pin!(self.cancel_inbox_item(id, message_id));
        tokio::select! {
            biased;
            settled = &mut settled => {
                if settled == Settled::Lost {
                    cancelling.await;
                }
                return settled;
            }
            () = &mut cancelling => {}
        }
        settled.await
    }

    async fn cancel_inbox_item(&self, id: &str, message_id: &str) {
        let path = format!("/api/session/{}/inbox/{}", encode(id), encode(message_id));
        if let Err(error) = self.client.delete(&path).await {
            tracing::warn!(session_id = %id, %error, "could not withdraw a message from OpenCode's inbox");
        }
    }

    /// A fork's first prompt: the fork is new, so nothing runs that it could queue behind.
    async fn deliver(&self, id: &str, text: String, outgoing: Outgoing) -> Result<(), RpcError> {
        let live = self.live(id).await?;
        let message_id = self.post(id, &text, &outgoing, None, None).await?;
        self.record(id, &live, &message_id, text, outgoing, None)
            .await;
        let mut held = live.transcript.lock().await;
        held.running = held.turn_open();
        Ok(())
    }

    fn outgoing(&self, params: &PromptRequest) -> Result<(String, Outgoing), RpcError> {
        uniji_protocol::prompt::check_prompt(&params.prompt, &list::prompt_capabilities())?;
        let outgoing = Outgoing::of(&self.uploads, &params.session_id.0, &params.prompt)?;
        Ok((params.text_of(), outgoing))
    }

    /// Admits a message into the session's inbox, answering the id `OpenCode` gave it.
    async fn post(
        &self,
        id: &str,
        text: &str,
        outgoing: &Outgoing,
        delivery: Option<&str>,
        sender: Option<&Sender>,
    ) -> Result<String, RpcError> {
        let mut body = json!({"text": text});
        if !outgoing.files.is_empty() {
            body["files"] = Value::Array(outgoing.files.clone());
        }
        if let Some(delivery) = delivery {
            body["delivery"] = delivery.into();
        }
        if let Some(sender) = sender {
            body["metadata"] = turns::sender_metadata(sender);
        }
        let sent = self
            .client
            .post(&format!("/api/session/{}/prompt", encode(id)), &body)
            .await
            .map_err(|error| session_failure(id, error))?;
        sent["data"]["id"]
            .as_str()
            .map(ToString::to_string)
            .ok_or_else(|| {
                RpcError::agent_failed("OpenCode admitted the message without naming it", None)
            })
    }

    async fn record(
        &self,
        id: &str,
        live: &Live,
        message_id: &str,
        text: String,
        outgoing: Outgoing,
        sender: Option<Sender>,
    ) -> EntryId {
        let links = outgoing.recorded(&self.uploads, id);
        let sink = self.sink(id, live);
        let mut own = live.own.lock().await;
        turns::user(&sink, &mut own, message_id, text, links, sender).await
    }

    /// A sender not in the last listing is read from the server, as a listing may not have run yet.
    async fn vouch(&self, named: Option<String>) -> Result<Option<Sender>, RpcError> {
        let Some(id) = named else { return Ok(None) };
        let listed = locked(&self.listed).get(&id).map(|row| row.title.clone());
        let listed = match listed {
            Some(title) => Some(title),
            None => self.read_row(&id).await.map(|row| row.title),
        };
        sender::vouch(id, listed).map(Some)
    }

    /// The `OpenCode` backend page § Media
    ///
    /// # Errors
    /// Fails with the RPC error the request answers.
    pub fn upload(&self, params: UploadFileRequest) -> Reply {
        let bytes = upload::decode_upload(&params, media::MAX_FILE)?;
        let id = self.uploads.lock().keep(Upload::new(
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

    /// The `OpenCode` backend page § Media
    ///
    /// # Errors
    /// Fails with the RPC error the request answers.
    pub async fn fetch(&self, params: &FetchFileRequest) -> Reply {
        if let Some(path) = file_path(&params.uri) {
            return self.fetch_path(params, &path).await;
        }
        if media_id(&params.uri).is_some() {
            return self.fetch_linked(params).await;
        }
        let held = self.uploads.lock().fetched(&params.uri)?;
        let fetched = fetch_answer(&params.uri, held, params.preview, media::MAX_FILE)?;
        serde_json::to_value(fetched).map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// The protocol specification's *Files* page § Reading a file in a browsable root, the roots being the
    /// projects `OpenCode` knows.
    async fn fetch_path(&self, params: &FetchFileRequest, path: &Path) -> Reply {
        let uri = params.uri.as_str();
        let path = file_links::lexical(path).ok_or_else(|| RpcError::resource_not_found(uri))?;
        let projects = self.projects().await.map_err(failure)?;
        let bytes = self
            .read_whole(&projects, uri, &path, params.preview, Wanted::Text)
            .await?;
        let mime_type = sniff::media_type(&bytes, &path);
        if !sniff::is_text(&mime_type) {
            return Err(RpcError::resource_not_found(uri));
        }
        let links = match (&params.preview, std::str::from_utf8(&bytes)) {
            (None, Ok(text)) if mime_type == "text/markdown" => {
                let parent = path.parent().map(Path::to_path_buf);
                let mut lookup = Lookup::new(&self.client, parent, projects);
                file_links::markdown_file_links(text, &mut lookup, file_links::DEADLINE).await
            }
            _ => Vec::new(),
        };
        let mut blob = drawn(uri, bytes.to_vec(), mime_type, params.preview).await?;
        set_blob_links(&mut blob, &links);
        serde_json::to_value(blob).map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// A message's link to a host file resolves only in the session whose transcript holds it.
    async fn fetch_linked(&self, params: &FetchFileRequest) -> Reply {
        let uri = params.uri.as_str();
        let not_found = || RpcError::resource_not_found(uri);
        let live = params
            .session_id
            .as_deref()
            .and_then(|id| self.held(id))
            .ok_or_else(not_found)?;
        let linked = file_links::linked_host_file(live.transcript.lock().await.entries(), uri);
        let (path, mime_type) = linked.ok_or_else(not_found)?;
        let projects = self.projects().await.map_err(failure)?;
        let bytes = self
            .read_whole(&projects, uri, &path, params.preview, Wanted::Any)
            .await?;
        let blob = drawn(uri, bytes.to_vec(), mime_type, params.preview).await?;
        serde_json::to_value(blob).map_err(|error| RpcError::internal_error(error.to_string()))
    }

    async fn projects(&self) -> Result<Vec<Project>, Error> {
        Ok(directory::projects(&self.client.get("/api/project").await?))
    }

    /// A file over [`media::MAX_FILE`] is refused `tooLarge` whole, and has no preview. When only
    /// text is wanted, one that is not text is not found, whatever its size.
    async fn read_whole(
        &self,
        projects: &[Project],
        uri: &str,
        path: &Path,
        preview: Option<PreviewSize>,
        wanted: Wanted,
    ) -> Result<hyper::body::Bytes, RpcError> {
        let target =
            read_target(projects, path).ok_or_else(|| RpcError::resource_not_found(uri))?;
        match self.client.read(&target, None, media::MAX_FILE).await {
            Ok(Read::Bytes(bytes)) => Ok(bytes),
            Ok(Read::TooLarge(_))
                if wanted == Wanted::Text && !self.starts_as_text(&target, path).await =>
            {
                Err(RpcError::resource_not_found(uri))
            }
            Ok(Read::TooLarge(_)) if preview.is_some() => Err(RpcError::no_preview(format!(
                "{uri} is over the {} bytes a preview is drawn from",
                media::MAX_FILE
            ))),
            Ok(Read::TooLarge(size)) => {
                let size = size.unwrap_or(media::MAX_FILE.saturating_add(1));
                Err(uniji_server::fetch::within(uri, size, media::MAX_FILE)
                    .err()
                    .unwrap_or_else(|| RpcError::resource_not_found(uri)))
            }
            Err(Error::Unexpected {
                status: 400 | 404, ..
            }) => Err(RpcError::resource_not_found(uri)),
            Err(error) => Err(failure(error)),
        }
    }

    async fn starts_as_text(&self, target: &str, path: &Path) -> bool {
        match self
            .client
            .read(target, Some(sniff::SNIFF_BYTES), sniff::SNIFF_BYTES)
            .await
        {
            Ok(Read::Bytes(head)) => sniff::is_text(&sniff::media_type(&head, path)),
            _ => false,
        }
    }

    /// Links the open turn before it ends. The protocol specification's *File links* page § When links are written
    async fn link_open_turn(&self, live: &Live, sink: &Sink<'_, ()>) {
        let entries = {
            let held = live.transcript.lock().await;
            if !held.turn_open() || !file_links::turn_names_files(held.entries()) {
                return;
            }
            held.entries().to_vec()
        };
        let until = tokio::time::Instant::now() + file_links::DEADLINE;
        let projects = match tokio::time::timeout_at(until, self.projects()).await {
            Ok(Ok(projects)) => projects,
            Ok(Err(error)) => {
                tracing::warn!(session_id = sink.session_id, %error, "no project list to link files under");
                return;
            }
            Err(_) => {
                tracing::warn!(
                    session_id = sink.session_id,
                    "no project list in time to link files under"
                );
                return;
            }
        };
        let cwd = live.directory.as_deref().map(PathBuf::from);
        let mut lookup = Lookup::new(&self.client, cwd, projects);
        for linked in file_links::link_turn(&entries, &mut lookup, until).await {
            let body = sink
                .find_held(|entry| {
                    (entry.id == linked.entry)
                        .then(|| linked.applies_to(entry))
                        .flatten()
                })
                .await;
            if let Some(body) = body {
                sink.update(linked.entry, body).await;
            }
        }
    }

    /// Interrupts a session's turn.
    ///
    /// # Errors
    /// Fails with the RPC error the request answers.
    pub async fn cancel(&self, params: CancelSessionNotification) -> Reply {
        let id = params.session_id;
        let live = self.live(&id.0).await?;
        if live.transcript.lock().await.running {
            self.interrupt(&id.0).await?;
        } else if !self.hand_overs.cancel(&id.0) {
            return Err(RpcError::no_turn_running(&id.0));
        }
        Ok(json!({}))
    }

    async fn interrupt(&self, id: &str) -> Result<(), RpcError> {
        self.client
            .post(
                &format!("/api/session/{}/interrupt", encode(id)),
                &json!({}),
            )
            .await
            .map(drop)
            .map_err(|error| session_failure(id, error))
    }
}

impl Hub {
    fn held(&self, session_id: &str) -> Option<Arc<Live>> {
        locked(&self.sessions).get(session_id).cloned()
    }

    fn pending_permissions(&self, session_id: &str) -> Vec<PermissionRequestedNotification> {
        self.asks
            .waiting(|asked| (asked.session_id == session_id).then(|| asked.clone()))
    }

    /// What `session_id` holds pending, read without asking the upstream server anything.
    pub(crate) fn pending_questions(&self, session_id: &str) -> Pending {
        Pending {
            permissions: self.pending_permissions(session_id),
            elicitations: self.pending_elicitations(session_id),
        }
    }

    fn pending_elicitations(&self, session_id: &str) -> Vec<ElicitationRequestedNotification> {
        self.questions.waiting(|questioning| {
            (questioning.asked.session_id == session_id).then(|| questioning.asked.clone())
        })
    }

    /// A request is bookkept once, whether its event, a listing or both bring it, for a session
    /// nobody holds open too, so `session/list` can report `requires_action` for it. It is folded
    /// into the transcript once, separately: a session may open well after an unheld event
    /// bookkept it, and its own listing then reports the same request as still waiting.
    async fn publish_standing(&self, session_id: &str, live: Option<&Live>) {
        match live {
            Some(_) => {
                Box::pin(self.publish_row(session_id)).await;
            }
            None => self.publish_unheld_standing(session_id),
        }
    }

    async fn arriving(&self, session_id: &str, live: Option<&Live>) -> AskScope {
        let running = match live {
            Some(live) => live.transcript.lock().await.running,
            None => locked(&self.running).contains(session_id),
        };
        AskScope::arriving(running)
    }

    async fn raise_permission(
        &self,
        session_id: &str,
        live: Option<&Live>,
        request: &Value,
        seen: Seen,
    ) {
        let Some(asked) = ask::permission(session_id, request) else {
            return;
        };
        let scope = self.arriving(session_id, live).await;
        let rescoped = match seen {
            Seen::Arrived => self
                .asks
                .arrived(&asked.permission_id, asked.clone(), scope),
            Seen::Listed => {
                self.asks.hold(&asked.permission_id, asked.clone(), scope);
                false
            }
        };
        if rescoped {
            self.publish_standing(session_id, live).await;
        }
        let Some(live) = live else { return };
        if !locked(&self.folded).insert(asked.permission_id.clone()) {
            return;
        }
        let sink = self.sink(session_id, live);
        let mut own = live.own.lock().await;
        permission::raise(&sink, &self.events, &asked, own.turn_state(), || {}).await;
    }

    async fn raise_form(&self, session_id: &str, live: Option<&Live>, info: &Value, seen: Seen) {
        let Some((fields, asked)) = ask::form(session_id, info) else {
            tracing::warn!(
                session_id,
                "left a form unraised: it asks what the Uniji protocol cannot"
            );
            return;
        };
        let id = asked.elicitation_id.0.to_string();
        let scope = self.arriving(session_id, live).await;
        let questioning = Questioning {
            asked: asked.clone(),
            fields,
        };
        let rescoped = match seen {
            Seen::Arrived => self.questions.arrived(&id, questioning, scope),
            Seen::Listed => {
                self.questions.hold(&id, questioning, scope);
                false
            }
        };
        if rescoped {
            self.publish_standing(session_id, live).await;
        }
        let Some(live) = live else { return };
        if !locked(&self.folded).insert(id) {
            return;
        }
        let sink = self.sink(session_id, live);
        elicitation::raise(&sink, &self.events, &asked, || {}).await;
    }

    async fn settle_permission(
        &self,
        live: Option<&Live>,
        request: &str,
        outcome: v2::RequestPermissionOutcome,
    ) {
        let mut raised = false;
        let settled = self.asks.settle(request, |asked| {
            raised = locked(&self.folded).remove(request);
            if raised {
                permission::announce(&self.events, asked, &outcome);
            }
            Ok::<_, Infallible>(outcome)
        });
        let (Ok(Some((asked, outcome))), Some(live), true) = (settled, live, raised) else {
            return;
        };
        let sink = self.sink(&asked.session_id, live);
        permission::decide(&sink, &asked, &outcome).await;
    }

    async fn settle_form(
        &self,
        live: Option<&Live>,
        form: &str,
        response: impl FnOnce(&[Field]) -> CreateElicitationResponse,
    ) {
        let mut raised = false;
        let settled = self.questions.settle(form, |questioning| {
            let response = response(&questioning.fields);
            raised = locked(&self.folded).remove(form);
            if raised {
                elicitation::announce(&self.events, &questioning.asked, &response);
            }
            Ok::<_, Infallible>(response)
        });
        let (Ok(Some((questioning, response))), Some(live), true) = (settled, live, raised) else {
            return;
        };
        let sink = self.sink(&questioning.asked.session_id, live);
        elicitation::decide(&sink, &questioning.asked, &response).await;
    }

    /// Raises what the server lists as waiting, and settles what this hub holds that it no longer
    /// lists: something answered while the hub was not listening, by a reply it never heard. `live`
    /// is `None` to reconcile a session's bookkeeping alone, with nothing folded or pushed — what
    /// `resync` does for a session nobody holds open.
    async fn read_pending(&self, id: &str, live: Option<&Live>) -> Result<(), Error> {
        let base = format!("/api/session/{}", encode(id));
        let permissions = self.client.get(&format!("{base}/permission")).await?;
        let forms = self.client.get(&format!("{base}/form")).await?;
        let mut listed = HashSet::new();
        for request in permissions["data"].as_array().into_iter().flatten() {
            listed.extend(
                request["id"]
                    .as_str()
                    .map(|request| question_id::of(id, request)),
            );
            self.raise_permission(id, live, request, Seen::Listed).await;
        }
        for info in forms["data"].as_array().into_iter().flatten() {
            listed.extend(info["id"].as_str().map(|form| question_id::of(id, form)));
            self.raise_form(id, live, info, Seen::Listed).await;
        }
        let gone: Vec<String> = self
            .pending_permissions(id)
            .into_iter()
            .map(|asked| asked.permission_id)
            .filter(|request| !listed.contains(request))
            .collect();
        for request in gone {
            self.settle_permission(live, &request, permission::cancelled())
                .await;
        }
        let gone: Vec<String> = self
            .pending_elicitations(id)
            .into_iter()
            .map(|asked| asked.elicitation_id.0.to_string())
            .filter(|form| !listed.contains(form))
            .collect();
        for form in gone {
            self.settle_form(live, &form, |_| elicitation::cancelled())
                .await;
        }
        Ok(())
    }

    fn unknown_permission(&self, id: &str) -> RpcError {
        RpcError::unknown_permission(id, self.asks.resolution(id).as_ref())
    }

    fn unknown_elicitation(&self, id: &str) -> RpcError {
        RpcError::unknown_elicitation(id, self.questions.resolution(id).as_ref())
    }

    /// Answers a waiting permission.
    ///
    /// # Errors
    /// Fails with the RPC error the request answers.
    pub async fn respond_permission(&self, params: RespondPermissionRequest) -> Reply {
        let option = params.selected_option()?;
        let id = params.permission_id.clone();
        let turn = self.asks.answering(&id).await;
        let asked = self.asks.read(&id, Clone::clone);
        let (Some(_turn), Some(asked)) = (turn, asked) else {
            return Err(self.unknown_permission(&id));
        };
        if !asked
            .options
            .iter()
            .any(|offered| offered.option_id.to_string() == option)
        {
            return Err(RpcError::invalid_params(format!(
                "option {option} was not offered"
            )));
        }
        let path = format!(
            "/api/session/{}/permission/{}/reply",
            encode(&asked.session_id),
            encode(upstream(&asked.session_id, &id))
        );
        let live = self.held(&asked.session_id);
        match self.client.post(&path, &json!({"decision": option})).await {
            Ok(_) => {}
            Err(Error::Unexpected { status: 404, .. }) => {
                let _ = tokio::time::timeout(ANSWERED_ELSEWHERE, self.asks.gone(&id)).await;
                self.settle_permission(live.as_deref(), &id, permission::cancelled())
                    .await;
                return Err(self.unknown_permission(&id));
            }
            Err(error) => return Err(unanswered_if_lost(failure(error))),
        }
        self.settle_permission(live.as_deref(), &id, permission::selected(&option))
            .await;
        Ok(json!({}))
    }

    /// Answers a waiting question.
    ///
    /// # Errors
    /// Fails with the RPC error the request answers.
    pub async fn respond_elicitation(&self, params: RespondElicitationRequest) -> Reply {
        let id = params.elicitation_id.0.to_string();
        let turn = self.questions.answering(&id).await;
        let read = self.questions.read(&id, |questioning| {
            uniji_protocol::elicitation::validate(
                &questioning.asked.requested_schema,
                &params.response,
            )
            .map_err(|unfit| unfit.refusal(&id))?;
            Ok::<_, RpcError>((
                questioning.asked.clone(),
                ask::answer(&questioning.fields, &params.response),
            ))
        });
        let (Some(_turn), Some(read)) = (turn, read) else {
            return Err(self.unknown_elicitation(&id));
        };
        let (asked, answer) = read?;
        let live = self.held(&asked.session_id);
        let path = format!(
            "/api/session/{}/form/{}",
            encode(&asked.session_id),
            encode(upstream(&asked.session_id, &id))
        );
        let sent = match answer {
            Some(answer) => {
                self.client
                    .post(&format!("{path}/reply"), &json!({"answer": answer}))
                    .await
            }
            None => self.client.delete(&path).await,
        };
        match sent {
            Ok(_) => {}
            Err(Error::Unexpected {
                status: 404 | 409, ..
            }) => {
                let _ = tokio::time::timeout(ANSWERED_ELSEWHERE, self.questions.gone(&id)).await;
                self.settle_form(live.as_deref(), &id, |_| elicitation::cancelled())
                    .await;
                return Err(self.unknown_elicitation(&id));
            }
            Err(error @ Error::Unexpected { status: 400, .. }) => {
                return Err(RpcError::answer_refused(error.to_string(), None));
            }
            Err(error) => return Err(unanswered_if_lost(failure(error))),
        }
        self.settle_form(live.as_deref(), &id, |_| params.response)
            .await;
        Ok(json!({}))
    }
}

impl Hub {
    /// The `OpenCode` backend page § Renaming, archiving and deleting
    ///
    /// # Errors
    /// Fails with the RPC error the request answers.
    pub async fn rename(&self, params: SetSessionTitleRequest) -> Reply {
        let title = uniji_server::title::checked(&params.title)?;
        let _serial = self.lifecycle.lock().await;
        let mut person_titles = self.person_titles.lock().await;
        if let Some(kept) = person_titles.kept(&params) {
            return kept;
        }
        self.update(&params.session_id.0, json!({"title": title}))
            .await?;
        self.publish_row(&params.session_id.0).await;
        person_titles.record(&params, title);
        uniji_server::title::persisted(title)
    }

    /// Marks the turn end the row reads now as seen, so a turn that ends meanwhile stays unread:
    /// The `OpenCode` backend page § Read state
    ///
    /// # Errors
    /// Fails with the RPC error the request answers.
    pub async fn mark_read(&self, params: MarkReadRequest) -> Reply {
        let id = params.session_id;
        let path = format!("/api/session/{}", encode(&id));
        let row = self
            .client
            .get(&path)
            .await
            .map_err(|error| session_failure(&id, error))?;
        if let Some(idle) = list::unread_since(&row["data"]) {
            self.client
                .post(&format!("{path}/view"), &json!({"idle": idle}))
                .await
                .map_err(|error| session_failure(&id, error))?;
            self.publish_row(&id).await;
        }
        serde_json::to_value(MarkReadResponse::default())
            .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// The `OpenCode` backend page § Renaming, archiving and deleting
    /// Stops a running turn on a session this server holds; one it does not hold has no agent
    /// to stop, and opening it would bind it (the `OpenCode` backend page).
    ///
    /// # Errors
    /// Fails with the RPC error the request answers.
    pub async fn close(&self, params: CloseSessionRequest) -> Reply {
        let id = params.session_id;
        if self.held(&id.0).is_some()
            && let Err(error) = self
                .cancel(CancelSessionNotification::new(id.clone()))
                .await
            && error.code != uniji_protocol::envelope::error_code::NO_TURN_RUNNING
        {
            tracing::warn!(session = %id, %error, "closing without stopping the turn");
        }
        Ok(json!({}))
    }

    /// Archives a session.
    ///
    /// # Errors
    /// Fails with the RPC error the request answers.
    pub async fn archive(&self, params: ArchiveSessionRequest) -> Reply {
        let id = params.session_id;
        let _serial = self.lifecycle.lock().await;
        self.update(&id.0, json!({"archived": true})).await?;
        self.release(&id.0).await;
        self.hand_back_worktree(&id.0).await;
        self.publish_row(&id.0).await;
        Ok(json!({}))
    }

    /// Asks `OpenCode` to remove the worktree this translator cut for an archived session, without
    /// `force`, so a tree holding work is refused and kept. The `OpenCode` backend page § Sessions
    async fn hand_back_worktree(&self, id: &str) {
        if locked(&self.worktrees).is_empty() {
            return;
        }
        let directory = match self
            .client
            .get(&format!("/api/session/{}", encode(id)))
            .await
        {
            Ok(row) => list::location(&row["data"]).map(PathBuf::from),
            Err(error) => {
                tracing::warn!(session_id = id, %error, "could not read an archived session's worktree");
                return;
            }
        };
        let Some(directory) = directory else { return };
        let shared = locked(&self.listed).values().any(|other| {
            other.id != id
                && other.cwd.as_deref() == Some(directory.as_path())
                && other.archived != Some(true)
        });
        if shared {
            if let Some(cut) = locked(&self.worktrees).get_mut(&directory) {
                cut.kept = Some(SHARED_WORKTREE.to_string());
            }
            return;
        }
        let Some(project_id) = locked(&self.worktrees)
            .get(&directory)
            .map(|cut| cut.project_id.clone())
        else {
            return;
        };
        let body = json!({"projectID": project_id, "directory": directory});
        let removed = self.client.delete_with("/api/worktree", &body).await;
        let mut worktrees = locked(&self.worktrees);
        match removed {
            Ok(_) => {
                worktrees.remove(&directory);
            }
            Err(error) => {
                tracing::info!(session_id = id, %error, directory = %directory.display(), "OpenCode kept an archived session's worktree");
                if let Some(cut) = worktrees.get_mut(&directory) {
                    cut.kept = Some(format!("OpenCode refused to remove it: {error}"));
                }
            }
        }
    }

    /// The `OpenCode` backend page § Renaming, archiving and deleting
    ///
    /// # Errors
    /// Fails with the RPC error the request answers.
    pub async fn resume(&self, params: ResumeSessionRequest) -> Reply {
        let id = params.session_id;
        let _serial = self.lifecycle.lock().await;
        self.update(&id, json!({"archived": false})).await?;
        let live = self.live(&id).await?;
        self.take_starting_values(&id, &params.config_options).await;
        self.publish_row(&id).await;
        let transcript = live.transcript.lock().await;
        serde_json::to_value(
            ResumeSessionResponse::new()
                .config_options(uniji_server::model_config::present(
                    &transcript.config_options,
                ))
                .available_commands(transcript.commands.clone()),
        )
        .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// The `OpenCode` backend page § Renaming, archiving and deleting
    ///
    /// # Errors
    /// Fails with the RPC error the request answers.
    pub async fn delete(&self, params: DeleteSessionRequest) -> Reply {
        let id = params.session_id;
        let _serial = self.lifecycle.lock().await;
        let removed = self
            .client
            .delete(&format!("/api/session/{}", encode(&id.0)))
            .await;
        match removed {
            Ok(_) | Err(Error::Unexpected { status: 404, .. }) => {}
            Err(error) => return Err(failure(error)),
        }
        self.release(&id.0).await;
        locked(&self.released).remove(&*id.0);
        locked(&self.listed).remove(&*id.0);
        locked(&self.created).remove(&*id.0);
        self.publish(Event::SessionDeleted(SessionDeletedNotification {
            session_id: id.to_string(),
        }));
        Ok(json!({}))
    }

    async fn update(&self, id: &str, body: Value) -> Result<(), RpcError> {
        self.client
            .patch(&format!("/api/session/{}", encode(id)), &body)
            .await
            .map(|_| ())
            .map_err(|error| session_failure(id, error))
    }

    /// Stops a running turn, settles what waits on a person as cancelled, and stops following.
    /// Clears this session's tracking whether or not this hub holds it open: closing or deleting
    /// an unheld session must not leave it reading `running` or `requires_action` forever.
    async fn release(&self, id: &str) {
        let live = self.held(id);
        let tracked_running = locked(&self.running).remove(id);
        for asked in self.pending_permissions(id) {
            self.settle_permission(
                live.as_deref(),
                &asked.permission_id,
                permission::cancelled(),
            )
            .await;
        }
        for asked in self.pending_elicitations(id) {
            let form = asked.elicitation_id.0.to_string();
            self.settle_form(live.as_deref(), &form, |_| elicitation::cancelled())
                .await;
        }
        // Held reads its own transcript's flag; unheld has only what the stream last told it,
        // since there is no transcript to ask — either way, the upstream turn must not be left
        // running under a row this hub now reports asleep.
        let running = match &live {
            Some(live) => live.transcript.lock().await.running,
            None => tracked_running,
        };
        if running {
            let interrupt = format!("/api/session/{}/interrupt", encode(id));
            if let Err(error) = self.client.post(&interrupt, &json!({})).await {
                tracing::warn!(session_id = id, %error, "could not interrupt a session being released");
            }
        }
        let Some(live) = live else {
            return;
        };
        locked(&self.sessions).remove(id);
        if let Some(polling) = locked(&live.job_poll).take() {
            polling.abort();
        }
        *locked(&live.background) = None;
        let mut kept = std::mem::take(&mut *live.transcript.lock().await);
        kept.forget_history();
        kept.running = false;
        locked(&self.released).insert(id.to_string(), kept);
        self.submissions.forget_answered(id);
    }

    /// The session's row as the server holds it now, for a client that learns of a change by push.
    /// `false` when the row could not be read, so nothing was published.
    async fn publish_row(&self, id: &str) -> bool {
        let Some(session) = self.read_row(id).await else {
            return false;
        };
        if let Some(kept) = locked(&self.listed).get_mut(id) {
            kept.clone_from(&session);
        }
        self.publish(Event::SessionChanged(SessionChangedNotification {
            session,
        }));
        true
    }

    /// A session another client started joins the kept rows, so it is pushed now and its turns
    /// after it, as a listed one is, with no listing first.
    /// The `OpenCode` backend page § Sessions
    async fn note_created(&self, id: &str) {
        let Some(session) = self.read_row(id).await else {
            return;
        };
        let mut kept = locked(&self.listed);
        kept.insert(id.to_string(), session.clone());
        let pushed = self.publish(Event::SessionChanged(SessionChangedNotification {
            session,
        }));
        locked(&self.created).insert(id.to_string(), pushed);
    }

    async fn read_row(&self, id: &str) -> Option<SessionInfo> {
        let row = match self
            .client
            .get(&format!("/api/session/{}", encode(id)))
            .await
        {
            Ok(row) => row,
            Err(error) => {
                tracing::warn!(session_id = id, %error, "could not read a session to publish its change");
                return None;
            }
        };
        let managed = locked(&self.worktrees).clone();
        let repos = self.repos().await;
        let held = self.held(id);
        let catalogues = match &held {
            Some(_) => list::Catalogues::new(),
            None => self.cached_catalogue(list::location(&row["data"])).await,
        };
        let mut session = list::summary(&row["data"], &managed, &repos, &catalogues)?;
        if let Some(live) = held {
            let status = self.standing(id, &live).await;
            self.stand(&mut session, status);
            held_readings(&mut session, &live);
        } else if let Some(status) = self.unheld_standing(id) {
            self.stand(&mut session, status);
        }
        Some(session)
    }

    /// `OpenCode` names a session itself once its first turn gives it something to name, and
    /// another client's rename lands the same way, so the title arrives as an event carrying it.
    /// A held session's row is re-read; a listed one's kept row takes the title with no request,
    /// as `publish_unheld_turn()` does for a status.
    /// The `OpenCode` backend page § Renaming, archiving and deleting
    async fn note_renamed(&self, id: &str, title: &str) {
        if self.held(id).is_some() {
            self.publish_row(id).await;
            return;
        }
        let kept = locked(&self.listed).get_mut(id).map(|kept| {
            kept.title = title.to_string();
            kept.clone()
        });
        let Some(mut session) = kept else {
            return;
        };
        if let Some(status) = self.unheld_standing(id) {
            self.stand(&mut session, status);
        }
        self.publish(Event::SessionChanged(SessionChangedNotification {
            session,
        }));
    }

    /// Pushes a listed session's turn start or end from the row the listing kept, so a client
    /// that lists a session this hub does not hold hears of it without a read per event.
    fn publish_unheld_turn(&self, id: &str, kind: Option<&str>) {
        if !matches!(
            kind,
            Some(
                "session.execution.started"
                    | "session.execution.succeeded"
                    | "session.execution.interrupted"
                    | "session.execution.failed"
            )
        ) {
            return;
        }
        self.publish_unheld_standing(id);
    }

    fn publish_unheld_standing(&self, id: &str) {
        let Some(mut session) = locked(&self.listed).get(id).cloned() else {
            return;
        };
        let status = self.unheld_standing(id).unwrap_or(SessionState::Idle);
        self.stand(&mut session, status);
        self.publish(Event::SessionChanged(SessionChangedNotification {
            session,
        }));
    }

    async fn standing(&self, id: &str, live: &Live) -> SessionState {
        bound_status(
            self.holds(id, AskScope::Turn),
            live.transcript.lock().await.running,
        )
    }

    fn holds(&self, id: &str, scope: AskScope) -> bool {
        self.asks.holds(scope, |asked| asked.session_id == id)
            || self
                .questions
                .holds(scope, |questioning| questioning.asked.session_id == id)
    }

    fn stand(&self, session: &mut SessionInfo, status: SessionState) {
        let background_ask = self.holds(&session.id, AskScope::Background);
        session.uniji.needs_user = needs_user(None, background_ask);
        session.uniji.state = Some(status);
    }

    /// A session nobody holds open reads this way instead of `standing()`'s, off the lightweight
    /// state the one global event stream keeps for it: `None` when nothing has ever been observed
    /// for it, which leaves `list::summary()`'s default `Asleep` standing.
    fn unheld_standing(&self, id: &str) -> Option<SessionState> {
        let blocking = self.holds(id, AskScope::Turn);
        let running = locked(&self.running).contains(id);
        let known = blocking || running || self.holds(id, AskScope::Background);
        known.then(|| bound_status(blocking, running))
    }

    fn publish(&self, event: Event) -> u64 {
        let seq = self.list_seq.fetch_add(1, Ordering::AcqRel) + 1;
        let _ = self.events.send((event, Some(seq)));
        seq
    }
}

/// Reads a held session's background jobs until `release()` aborts it.
async fn poll_jobs(hub: Weak<Hub>, id: String, live: Weak<Live>) {
    loop {
        let (Some(hub), Some(live)) = (hub.upgrade(), live.upgrade()) else {
            return;
        };
        if !hub.held(&id).is_some_and(|held| Arc::ptr_eq(&held, &live)) {
            return;
        }
        hub.refresh_jobs(&id, &live).await;
        let every = *locked(&hub.job_poll);
        drop((hub, live));
        tokio::time::sleep(every).await;
    }
}

/// git names an unborn `HEAD` by either wording, the first measured with git 2.56.1.
const UNBORN_HEAD: [&str; 2] = ["invalid reference: HEAD", "not a valid object name: 'HEAD'"];

fn uncut(cwd: &Path, error: &Error, said: Option<&str>) -> RpcError {
    let message = said.map_or_else(|| error.to_string(), ToString::to_string);
    if said.is_some_and(|said| UNBORN_HEAD.iter().any(|unborn| said.contains(unborn))) {
        RpcError::no_commits(cwd.display(), message)
    } else {
        RpcError::worktree_failed(cwd.display(), message, said)
    }
}

/// `GET /api/location` answers the server's own directory, which a relative path cannot be.
async fn server_directory(client: &Client) -> Option<String> {
    let location = client.get("/api/location").await.ok()?;
    location["directory"]
        .as_str()
        .filter(|directory| Path::new(directory).is_absolute())
        .map(ToString::to_string)
}

fn no_prompt(message_id: &str) -> RpcError {
    RpcError::no_fork_point(
        format!("no prompt {message_id} in this session's transcript"),
        None,
    )
}

/// A transport error or a server error does not say whether the call took effect.
fn outcome_unknown(error: &Error) -> bool {
    matches!(
        error,
        Error::Unreachable(_)
            | Error::Unexpected {
                status: 500..=599,
                ..
            }
    )
}

fn revert_failure(id: &str, message_id: &str, error: Error) -> RpcError {
    match error {
        Error::Unexpected { status: 409, .. } => RpcError::turn_running(id),
        Error::Unexpected { status: 404, .. } => no_prompt(message_id),
        error => session_failure(id, error),
    }
}

fn session_failure(id: &str, error: Error) -> RpcError {
    match error {
        Error::Unexpected { status: 404, .. } => RpcError::unknown_session(id),
        error => failure(error),
    }
}

fn result(mut sessions: Vec<SessionInfo>, partial: bool, seq: u64) -> Reply {
    uniji_server::most_recent_first(&mut sessions);
    serde_json::to_value(ListSessionsResponse::new(sessions, seq).with_partial(partial))
        .map_err(|error| RpcError::internal_error(error.to_string()))
}

fn delivery_lost() -> RpcError {
    RpcError::unreachable("the OpenCode event stream dropped before the message was delivered")
}

/// A request that failed on the way may have arrived: the protocol specification's *Errors* page, reason `unanswered`
/// The backend's own id for a question, which the wire's id carries after its session.
fn upstream<'a>(session_id: &str, question_id: &'a str) -> &'a str {
    question_id::minted(session_id, question_id).unwrap_or(question_id)
}

fn unanswered_if_lost(error: RpcError) -> RpcError {
    if error.reason() == Some("unreachable") {
        RpcError::unanswered(error.message)
    } else {
        error
    }
}

/// A user item is recorded on enqueue when the session is idle, and on delivery when a turn runs or
/// a sender here waits, since it may then be cancelled or open a turn of its own.
async fn inbox_event(
    kind: &str,
    data: &Value,
    sink: &Sink<'_, ()>,
    own: &mut Own,
    inbox: &Inbox,
    running: bool,
) {
    let Some(message_id) = data["inboxID"].as_str() else {
        return;
    };
    match kind {
        "session.inbox.enqueued" if data["item"]["type"] == "user" => {
            if own.take_command_echo(message_id) {
                return;
            }
            let payload = &data["item"]["payload"];
            if running || data["item"]["delivery"] == "queue" || inbox.awaited() {
                turns::hold_queued(own, message_id, payload);
            } else {
                turns::user_stored(sink, own, message_id, payload).await;
            }
        }
        "session.inbox.delivered" => {
            turns::queued_delivered(sink, own, message_id).await;
            inbox.delivered(message_id);
        }
        "session.inbox.cancelled" => {
            turns::drop_queued(own, message_id);
            inbox.cancelled(message_id);
        }
        _ => {}
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Wanted {
    Text,
    Any,
}

/// The answer to a fetch of bytes read in full, its preview drawn off the runtime's threads.
async fn drawn(
    uri: &str,
    bytes: Vec<u8>,
    mime_type: String,
    preview: Option<PreviewSize>,
) -> Result<BlobResourceContents, RpcError> {
    let uri = uri.to_string();
    tokio::task::spawn_blocking(move || uniji_server::fetch::blob(&uri, bytes, mime_type, preview))
        .await
        .map_err(|error| RpcError::internal_error(error.to_string()))?
}

fn failure(error: Error) -> RpcError {
    match error {
        Error::Unexpected { .. }
        | Error::TokenRefused
        | Error::UnknownVersion { .. }
        | Error::TooOld(_) => {
            let message = error.to_string();
            RpcError::agent_failed(message.clone(), Some(&message))
        }
        Error::Unreachable(error) => RpcError::unreachable(error.to_string()),
        Error::Cleartext(error) => RpcError::unreachable(error.to_string()),
    }
}

pub(crate) fn encode(cursor: &str) -> String {
    cursor
        .bytes()
        .map(|byte| match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                char::from(byte).to_string()
            }
            _ => format!("%{byte:02X}"),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_404_that_began_before_a_newer_read_answered_does_not_mark_the_location_gone() {
        let mut locations = GoneLocations::default();
        let listing = locations.ticket();
        let opening = locations.ticket();

        locations.answered("/gone", opening);

        assert!(!locations.failed("/gone", listing));
        assert!(!locations.contains("/gone"));
    }

    #[test]
    fn a_404_that_began_after_the_last_answer_marks_the_location_gone_once() {
        let mut locations = GoneLocations::default();
        let opening = locations.ticket();
        locations.answered("/gone", opening);
        let listing = locations.ticket();

        let next_listing = locations.ticket();

        assert!(locations.failed("/gone", listing));
        assert!(!locations.failed("/gone", next_listing));
        assert!(locations.contains("/gone"));
    }

    #[test]
    fn a_cursor_is_percent_encoded_for_a_query() {
        assert_eq!(encode("a b/c=d"), "a%20b%2Fc%3Dd");
        assert_eq!(encode("abc-1_2.3~"), "abc-1_2.3~");
    }
}
