//! Several backends' links, their session lists merged into one.
//!
//! The rules are every client's: the list is loaded once any backend has answered
//! and failed only when every one has; a session is named by its backend and its id, the
//! declared order picking where two backends hold one id; a link that goes down
//! keeps its rows as last known; and a capability is offered only on a backend
//! that advertises it. A backend still being dialled holds back no other, and
//! one whose dial fails is a down link from the start. A backend reached with
//! a redial is dialled again on a backoff each time its link is lost, until a
//! dial is [`Refused`], and reads its list and the open session
//! afresh once it is back. The accounts every backend reports are merged too,
//! as [`Merge::accounts`] says.
//!
//! The merge also holds the one session a client has open: it asks that
//! session's backend for its transcript, and folds what the backend pushes
//! into it.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering as Counted};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use anyhow::{Result, anyhow, bail};
use serde_json::Value;
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use uniji_protocol::account::{Account, AccountListResponse};
use uniji_protocol::active::{self, ActiveSessions};
use uniji_protocol::entry::v2::AvailableCommand;
use uniji_protocol::envelope::{Envelope, RequestId, ResponsePayload};
use uniji_protocol::event::Event;
use uniji_protocol::initialize::{AccountsRole, AgentCapabilitiesExt as _, InitializeResponse};
use uniji_protocol::notification::{
    ELICITATION_REQUESTED, ELICITATION_RESOLVED, PERMISSION_REQUESTED, PERMISSION_RESOLVED,
    SESSION_CHANGED, SESSION_DELETED, SESSION_TRANSCRIPT_REPLACED, SESSION_UPDATE,
};
use uniji_protocol::prompt::{CancelSessionNotification, TurnState};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::sequence::{Seq, SeqMeta, SubscribeRequest, Topic};
use uniji_protocol::session::{
    ListSessionsRequest, ListSessionsRequestExt as _, ListSessionsResponse, OpenSessionRequest,
    ResumeSessionRequest, SessionArchiveFilter, SessionChangedNotification,
    SessionDeletedNotification, SessionId, SessionInfo,
};
use uniji_protocol::session_options::SessionConfigOption;
use uniji_protocol::update::SessionUpdateNotification;

use crate::asks::Asks;
use crate::daemon::Connection;
use crate::link::{Incoming, LineReader};
use crate::questions::{self, Questions};
use crate::transcript::Transcript;
use crate::{DaemonWriter, Refused};

/// A backend's name, as `[servers]` declares it.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct BackendId(pub String);

impl fmt::Display for BackendId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<&str> for BackendId {
    fn from(name: &str) -> Self {
        Self(name.to_string())
    }
}

/// A session across backends: its backend and its id there.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SessionKey {
    /// Where the session runs.
    pub backend: BackendId,
    /// Its id on that backend.
    pub id: SessionId,
}

/// A row of the merged list.
#[derive(Debug, Clone, PartialEq)]
pub struct MergedSession {
    /// Which backend holds it.
    pub key: SessionKey,
    /// The row as its backend last sent it.
    pub info: SessionInfo,
    /// Its backend's link is down, so the row is what was last known.
    pub last_known: bool,
}

/// Where the merged list stands.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum ListState {
    /// No backend has answered yet, and at least one may still.
    Loading,
    /// Every backend failed; the reason is the first declared one's.
    Failed(String),
    /// At least one backend answered. Rows are in declared backend order,
    /// each backend's in the order it listed them.
    Loaded(Vec<MergedSession>),
}

/// Whether a backend's link is up.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum LinkState {
    /// The backend is being dialled for the first time, and has answered nothing.
    Connecting,
    /// The link carries lines.
    Live,
    /// The link is down and being dialled again.
    Reconnecting {
        /// Why it closed, or why the last dial failed.
        reason: Option<String>,
    },
    /// The backend said it was stopping before the link went down, and is being
    /// dialled again. Not `said` for the first second, so a short restart is not
    /// shown; past thirty it is [`LinkState::Reconnecting`].
    Restarting {
        /// Whether a client says so yet.
        said: bool,
    },
    /// The link closed and is not dialled again, for this reason when it was
    /// not an orderly end.
    Down {
        /// Why, when the link said.
        reason: Option<String>,
    },
}

impl LinkState {
    /// Whether a client says the link is down. A restart not `said` yet is down
    /// and does not say so.
    pub fn is_down(&self) -> bool {
        matches!(
            self,
            Self::Reconnecting { .. } | Self::Down { .. } | Self::Restarting { said: true }
        )
    }
}

/// A backend's refusal of a request: its error code, which a caller acts on,
/// and its message, which is what the refusal displays as.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
    /// The JSON-RPC error code.
    pub code: i64,
    /// What the backend said.
    pub message: String,
    /// The error's `data.reason`.
    pub reason: Option<String>,
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for Refusal {}

/// What a client may offer on a session, read from what its backend advertises.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Capability {
    /// `session/cancel`, from the session's `capabilities`.
    Cancel,
    /// A `session/prompt` delivered as a steer, from the session's `capabilities`.
    Steer,
    /// `_sh.uniji/session/rewind`, from the session's `capabilities`.
    Rewind,
    /// `session/fork`, from the session's `capabilities`.
    Fork,
    /// `session/delete`, from `initialize`'s `session` capabilities.
    Delete,
    /// `session/archive`, from `initialize`'s `session` capabilities.
    Archive,
}

/// A backend's connection once it is made, its handshake done.
pub type Dial = Pin<Box<dyn Future<Output = Result<Connection>> + Send>>;

/// Dials a backend again each time it is called.
pub type Redial = Box<dyn Fn() -> Dial + Send + Sync>;

/// How long a lost link waits before its first redial, doubled for each one
/// that fails up to [`REDIAL_CEILING`].
const REDIAL_FIRST: Duration = Duration::from_millis(250);

/// The longest wait between two redials, so a backend that comes back is found
/// within it.
const REDIAL_CEILING: Duration = Duration::from_secs(8);

const REDIAL_RESTARTING: Duration = Duration::from_millis(500);

/// How long a restart goes unsaid.
const RESTART_HOLD: Duration = Duration::from_secs(1);

/// How long after a backend said it was stopping a lost link reads as its restart.
const RESTART_WINDOW: Duration = Duration::from_secs(30);

/// How long an account list may go unanswered before it reads as one that failed.
const ACCOUNTS_WAIT: Duration = Duration::from_secs(30);

/// How the merge comes to hold a backend's connection.
#[non_exhaustive]
pub enum Reach {
    /// It is made already.
    Connected(Box<Connection>),
    /// The merge awaits it on the backend's own task. Until it resolves the
    /// backend's link is [`LinkState::Connecting`]; a dial that fails leaves the
    /// link down, with the error as its reason.
    Dialling(Dial),
    /// Made already when `connected` holds it, dialled with `redial` when not,
    /// and dialled with `redial` again each time the link is lost, on a
    /// backoff from a quarter of a second doubling to eight. Meanwhile the link
    /// is [`LinkState::Reconnecting`]. A link whose backend said it was stopping
    /// is [`LinkState::Restarting`] and dialled every half second, for thirty
    /// seconds at most. A [`Refused`] dial ends it, leaving the link
    /// [`LinkState::Down`].
    Redialled {
        /// The connection the client starts from, if it has one.
        connected: Option<Box<Connection>>,
        /// Makes the connection again.
        redial: Redial,
    },
}

impl fmt::Debug for Reach {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Connected(connection) => f.debug_tuple("Connected").field(connection).finish(),
            Self::Dialling(_) => f.debug_tuple("Dialling").finish_non_exhaustive(),
            Self::Redialled { connected, .. } => f
                .debug_struct("Redialled")
                .field("connected", connected)
                .finish_non_exhaustive(),
        }
    }
}

/// Where the open session's transcript stands.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Opened {
    /// Its backend has not answered yet.
    Loading,
    /// Its backend refused or answered nothing readable, or its link went down first.
    Failed(String),
    /// The transcript as last read, kept as last known once the link is down.
    Loaded(Arc<Transcript>),
}

#[derive(Debug)]
struct Open {
    session: SessionId,
    state: Opened,
    /// While an open request waits for its answer, updates wait in `early`:
    /// only the answer says which of them its snapshot already holds.
    awaited: Option<RequestId>,
    early: Vec<SessionUpdateNotification>,
    asks: Asks,
    /// Asks raised or resolved while the open request waits, as `early` holds updates.
    early_asks: Vec<Event>,
    /// Kept as last known once the link is down, as the transcript is.
    options: Vec<SessionConfigOption>,
    /// The latest set pushed while the open request waits, with its `seq`.
    early_options: Option<(Option<Seq>, Vec<SessionConfigOption>)>,
    /// The newest `seq` `options` reflect: a pushed set at or below it is
    /// one they already hold.
    options_seq: Seq,
    commands: Vec<AvailableCommand>,
    /// The last list pushed while the open request waits, which replaces the answer's.
    early_commands: Option<Vec<AvailableCommand>>,
    /// This link already asked to resume the session, so a list landing later does not ask
    /// again, whatever the answer was.
    resume_asked: bool,
}

impl Open {
    fn of(session: SessionId, state: Opened) -> Self {
        Self {
            session,
            state,
            awaited: None,
            early: Vec::new(),
            asks: Asks::default(),
            early_asks: Vec::new(),
            options: Vec::new(),
            early_options: None,
            options_seq: 0,
            commands: Vec::new(),
            early_commands: None,
            resume_asked: false,
        }
    }

    fn forget(&mut self) {
        self.awaited = None;
        self.early.clear();
        self.early_asks.clear();
        self.early_options = None;
        self.asks = Asks::default();
        self.commands.clear();
        self.early_commands = None;
        self.resume_asked = false;
    }
}

fn read_options(result: &Value) -> Vec<SessionConfigOption> {
    let Some(sent) = result.get("configOptions").and_then(Value::as_array) else {
        return Vec::new();
    };
    sent.iter()
        .filter_map(|option| serde_json::from_value(option.clone()).ok())
        .collect()
}

#[derive(Debug)]
enum Listing {
    Pending,
    Loaded,
    Failed(String),
}

#[derive(Debug)]
struct Backend {
    id: BackendId,
    initialized: Option<InitializeResponse>,
    listing: Listing,
    link: LinkState,
    rows: Vec<SessionInfo>,
    /// The link went down since `rows` were listed, so they are what was last known.
    stale: bool,
    accounts: Vec<Heard>,
    waiting: HashMap<RequestId, oneshot::Sender<ResponsePayload>>,
    /// The `session/set_config_option` requests waiting, by the session each names.
    option_sets: HashMap<RequestId, SessionId>,
    open: Option<Open>,
    /// The sessions a session-scoped request may name on the live link.
    active: ActiveSessions,
}

/// An account, and when it first arrived from any backend, which orders the merged set.
#[derive(Debug, Clone)]
struct Heard {
    arrived: u64,
    account: Account,
}

impl Backend {
    /// `None` until it has answered `initialize`, and for a backend that does
    /// not advertise `sh.uniji/accounts`; else whether it reads for other servers.
    fn reads_for_others(&self) -> Option<bool> {
        let accounts = self.initialized.as_ref()?.capabilities.accounts()?;
        Some(accounts.role == Some(AccountsRole::Usage))
    }

    /// `arrival` stamps an account this backend did not hold; a replaced one
    /// keeps its stamp.
    fn account(&mut self, change: &AccountChange, arrival: u64) {
        if self.reads_for_others().is_none() {
            return;
        }
        match change {
            AccountChange::Updated(account) => {
                match self
                    .accounts
                    .iter_mut()
                    .find(|held| held.account.account_id == account.account_id)
                {
                    Some(held) => held.account.clone_from(account),
                    None => self.accounts.push(Heard {
                        arrived: arrival,
                        account: account.as_ref().clone(),
                    }),
                }
            }
            AccountChange::Listed(accounts) => {
                self.accounts.retain(|held| {
                    accounts
                        .iter()
                        .any(|account| account.account_id == held.account.account_id)
                });
                for account in accounts {
                    let change = AccountChange::Updated(Box::new(account.clone()));
                    self.account(&change, arrival);
                }
            }
            AccountChange::Removed(id) => {
                self.accounts.retain(|held| held.account.account_id != *id);
            }
        }
    }

    /// Takes a new link's handshake. An account held from the last link stays until
    /// this one lists its own.
    fn relinked(&mut self, initialized: InitializeResponse) {
        self.initialized = Some(initialized);
        self.link = LinkState::Live;
        self.active = ActiveSessions::default();
    }

    fn listed(&mut self, rows: &[SessionInfo]) {
        self.rows = rows.to_vec();
        self.listing = Listing::Loaded;
        self.stale = false;
    }

    /// The protocol's *Session setup* page, § Applying a result: a partial one.
    fn listed_in_part(&mut self, rows: &[SessionInfo]) {
        for row in rows {
            match self.rows.iter_mut().find(|held| held.id == row.id) {
                Some(held) => *held = row.clone(),
                None => self.rows.push(row.clone()),
            }
        }
        self.listing = Listing::Loaded;
        self.stale = false;
    }

    fn offers(&self, row: &SessionInfo, capability: Capability) -> bool {
        let turn = &row.uniji.capabilities;
        let session = self
            .initialized
            .as_ref()
            .map(|initialized| initialized.capabilities.session_capabilities());
        match capability {
            Capability::Cancel => turn.cancel.is_some(),
            Capability::Steer => turn.steer.is_some(),
            Capability::Rewind => turn.rewind.is_some(),
            Capability::Fork => turn.fork.is_some(),
            Capability::Delete => session.is_some_and(|session| session.delete.is_some()),
            Capability::Archive => session.is_some_and(|session| session.archive.is_some()),
        }
    }

    /// Takes the answer to the open request, when `id` is its.
    fn read_open(&mut self, id: &RequestId, payload: &ResponsePayload) -> bool {
        let Some(open) = self
            .open
            .as_mut()
            .filter(|open| open.awaited.as_ref() == Some(id))
        else {
            return false;
        };
        open.awaited = None;
        let read = match payload {
            ResponsePayload::Result(result) => Transcript::opened(result),
            ResponsePayload::Error(error) => {
                Err(format!("the server refused to open the session: {error}"))
            }
            _ => Err("an unknown answer to `_sh.uniji/session/open`".to_string()),
        };
        match read {
            Ok(mut transcript) => {
                for update in open.early.drain(..) {
                    transcript.fold(update);
                }
                if let ResponsePayload::Result(result) = payload {
                    open.asks = Asks::opened(&open.session, result, &transcript);
                    open.options = read_options(result);
                    open.options_seq = transcript.seq();
                    if let Some((seq, options)) = open.early_options.take()
                        && seq.is_none_or(|seq| seq > open.options_seq)
                    {
                        open.options = options;
                        open.options_seq = seq.unwrap_or(open.options_seq);
                    }
                    open.commands = commands_in(result.get("availableCommands"));
                }
                for event in open.early_asks.drain(..) {
                    open.asks.fold(&open.session, event);
                }
                if let Some(pushed) = open.early_commands.take() {
                    open.commands = pushed;
                }
                open.state = Opened::Loaded(Arc::new(transcript));
            }
            Err(reason) => {
                open.forget();
                open.state = Opened::Failed(reason);
            }
        }
        true
    }

    /// Folds an entry's update into the open transcript. Returns whether what
    /// a client reads of it changed.
    fn fold_open(&mut self, update: SessionUpdateNotification) -> bool {
        let Some(open) = self
            .open
            .as_mut()
            .filter(|open| open.session == update.session_id)
        else {
            return false;
        };
        if open.awaited.is_some() {
            open.early.push(update);
            return false;
        }
        match &mut open.state {
            Opened::Loaded(transcript) => Arc::make_mut(transcript).fold(update),
            _ => false,
        }
    }

    /// Folds a raised or resolved ask in. Returns whether the open session's
    /// asks changed.
    fn fold_ask(&mut self, event: Event) -> bool {
        let Some(open) = self.open.as_mut() else {
            return false;
        };
        if open.awaited.is_some() {
            open.early_asks.push(event);
            return false;
        }
        match open.state {
            Opened::Loaded(_) => open.asks.fold(&open.session, event),
            _ => false,
        }
    }

    /// Replaces the open session's options with `options`, the whole set as it
    /// now stands. Returns whether what a client reads of them changed.
    fn fold_options(
        &mut self,
        session: &str,
        seq: Option<Seq>,
        options: Vec<SessionConfigOption>,
    ) -> bool {
        let Some(open) = self.open.as_mut().filter(|open| open.session == session) else {
            return false;
        };
        if open.awaited.is_some() {
            open.early_options = Some((seq, options));
            return false;
        }
        if !matches!(open.state, Opened::Loaded(_)) {
            return false;
        }
        if let Some(seq) = seq {
            if seq <= open.options_seq {
                return false;
            }
            open.options_seq = seq;
        }
        if open.options == options {
            return false;
        }
        open.options = options;
        true
    }

    /// Takes a `config_option_update` or an `available_commands_update` for the
    /// open session. Returns whether what a client reads of it changed.
    fn fold_listed(&mut self, params: Value) -> bool {
        if params.pointer(SESSION_UPDATE_KIND).and_then(Value::as_str)
            == Some(AVAILABLE_COMMANDS_UPDATE)
        {
            return self.fold_commands(&params);
        }
        let Ok(update) = serde_json::from_value::<SessionUpdateNotification>(params) else {
            return false;
        };
        let seq = update
            .meta
            .and_then(|meta| meta.seq)
            .map(|sequenced| sequenced.seq);
        let options = read_options(&update.update);
        self.fold_options(&update.session_id, seq, options)
    }

    /// Takes the open session's commands as `params`, an `available_commands_update`,
    /// lists them. Returns whether what a client reads of them changed.
    fn fold_commands(&mut self, params: &Value) -> bool {
        let named = params.get("sessionId").and_then(Value::as_str);
        let Some(open) = self
            .open
            .as_mut()
            .filter(|open| Some(open.session.as_str()) == named)
        else {
            return false;
        };
        let pushed = commands_in(params.pointer("/update/availableCommands"));
        if open.awaited.is_some() {
            open.early_commands = Some(pushed);
            return false;
        }
        if !matches!(open.state, Opened::Loaded(_)) || open.commands == pushed {
            return false;
        }
        open.commands = pushed;
        true
    }

    /// Discards the open transcript when `params` says its backend replaced it:
    /// no update extends what was read, so it is read again from nothing.
    fn discard_replaced(&mut self, params: &Value) -> Option<SessionId> {
        let named = params.get("sessionId").and_then(Value::as_str)?;
        let open = self.open.as_mut().filter(|open| open.session == named)?;
        open.state = Opened::Loading;
        open.forget();
        Some(open.session.clone())
    }

    /// Leaves the link down, as `to`.
    fn close_link(&mut self, reason: Option<&str>, to: LinkState) {
        self.stale |= to.is_down();
        self.waiting.clear();
        self.option_sets.clear();
        self.active = ActiveSessions::default();
        if let Some(open) = &mut self.open {
            open.forget();
            if open.state == Opened::Loading {
                let reason = reason.unwrap_or("the server closed the link before answering");
                open.state = Opened::Failed(reason.to_string());
            }
        }
        self.link = to;
    }

    /// Moves a link still restarting to `to`.
    fn move_restart(&mut self, to: LinkState) {
        if matches!(self.link, LinkState::Restarting { .. }) {
            self.stale |= to.is_down();
            self.link = to;
        }
    }

    /// Whether the live link should resume `session` before reading it: it is not active there
    /// yet, and this link's own list holds its row unarchived. A resume undoes an archive, and
    /// rows from an earlier link, or a list that leaves the row out, cannot rule one out.
    fn resumes(&self, session: &str) -> bool {
        let listed_unarchived = self.rows.iter().any(|row| {
            row.id == session && row.archived != Some(true) && row.uniji.archived_at.is_none()
        });
        self.link == LinkState::Live
            && matches!(self.listing, Listing::Loaded)
            && !self.stale
            && !self.active.holds(session)
            && listed_unarchived
    }

    /// The open session, once this link's list says it may be resumed and no resume was asked.
    fn open_to_resume(&self) -> Option<SessionId> {
        let open = self.open.as_ref().filter(|open| !open.resume_asked)?;
        self.resumes(&open.session).then(|| open.session.clone())
    }

    /// Readies the open session to be asked for again on a new link: a read
    /// that failed is loading again, and one loaded stands until the answer.
    fn reopen(&mut self) -> Option<SessionId> {
        let open = self.open.as_mut()?;
        if matches!(open.state, Opened::Failed(_)) {
            open.state = Opened::Loading;
        }
        Some(open.session.clone())
    }
}

type Shared = Arc<Mutex<Vec<Backend>>>;
type Writer = Arc<tokio::sync::Mutex<Option<DaemonWriter>>>;

enum Lines {
    Read(LineReader),
    Dialled(Dial),
}

/// A backend's writer once made, its first lines, and how it is dialled again.
type Reached = (Option<DaemonWriter>, Lines, Option<Redial>);

/// The wait before the `attempt`th redial since a link last listed its sessions.
fn backoff(attempt: u32) -> Duration {
    let doublings = attempt.saturating_sub(1).min(5);
    REDIAL_FIRST
        .saturating_mul(1 << doublings)
        .min(REDIAL_CEILING)
}

/// The links to several backends, their session lists merged.
///
/// Each backend is read by a task of its own, so one that stalls holds back
/// no other. Dropping the merge stops the tasks and closes the links.
pub struct Merge {
    backends: Shared,
    writers: Vec<Writer>,
    notify: Arc<watch::Sender<u64>>,
    changed: watch::Receiver<u64>,
    readers: Vec<JoinHandle<()>>,
}

impl fmt::Debug for Merge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Merge")
            .field("backends", &self.lock().len())
            .finish_non_exhaustive()
    }
}

impl Merge {
    /// Merges `backends`, in declared order, each a connection whose handshake
    /// is done, and asks each for its sessions.
    ///
    /// Must be called within a Tokio runtime.
    pub fn new(backends: Vec<(BackendId, Connection)>) -> Self {
        Self::reaching(
            backends
                .into_iter()
                .map(|(id, connection)| (id, Reach::Connected(Box::new(connection))))
                .collect(),
        )
    }

    /// [`Self::new`] over backends some of which are still being dialled: each
    /// dial is awaited on its backend's own task, so a slow one holds back no
    /// other.
    ///
    /// Must be called within a Tokio runtime.
    pub fn reaching(backends: Vec<(BackendId, Reach)>) -> Self {
        let (notify, changed) = watch::channel(0);
        let notify = Arc::new(notify);
        let arrivals = Arc::new(AtomicU64::new(0));
        let (held, reached): (Vec<Backend>, Vec<Reached>) = backends
            .into_iter()
            .map(|(id, reach)| {
                let (connected, redial) = match reach {
                    Reach::Connected(connection) => (Ok(*connection), None),
                    Reach::Dialling(dial) => (Err(dial), None),
                    Reach::Redialled {
                        connected: Some(connection),
                        redial,
                    } => (Ok(*connection), Some(redial)),
                    Reach::Redialled {
                        connected: None,
                        redial,
                    } => (Err(redial()), Some(redial)),
                };
                let (initialized, link, writer, lines) = match connected {
                    Ok(Connection {
                        writer,
                        lines,
                        initialized,
                    }) => (
                        Some(initialized),
                        LinkState::Live,
                        Some(writer),
                        Lines::Read(lines),
                    ),
                    Err(dial) => (None, LinkState::Connecting, None, Lines::Dialled(dial)),
                };
                let backend = Backend {
                    id,
                    initialized,
                    listing: Listing::Pending,
                    link,
                    rows: Vec::new(),
                    stale: false,
                    accounts: Vec::new(),
                    waiting: HashMap::new(),
                    option_sets: HashMap::new(),
                    open: None,
                    active: ActiveSessions::default(),
                };
                (backend, (writer, lines, redial))
            })
            .unzip();
        let shared: Shared = Arc::new(Mutex::new(held));
        let (writers, readers) = reached
            .into_iter()
            .enumerate()
            .map(|(at, (writer, lines, redial))| {
                let writer = Arc::new(tokio::sync::Mutex::new(writer));
                let reader = tokio::spawn(read(
                    Reader {
                        at,
                        writer: Arc::clone(&writer),
                        shared: Arc::clone(&shared),
                        notify: Arc::clone(&notify),
                        arrivals: Arc::clone(&arrivals),
                    },
                    lines,
                    redial,
                ));
                (writer, reader)
            })
            .unzip();
        Self {
            backends: shared,
            writers,
            notify,
            changed,
            readers,
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<Backend>> {
        self.backends.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The merged list as it stands.
    pub fn list(&self) -> ListState {
        listed(&self.lock().iter().collect::<Vec<_>>())
    }

    /// [`Self::list`] as `backend` alone would read: its rows, loading until
    /// it has answered and failed once it has.
    pub fn list_on(&self, backend: &BackendId) -> ListState {
        let backends = self.lock();
        listed(
            &backends
                .iter()
                .filter(|held| held.id == *backend)
                .collect::<Vec<_>>(),
        )
    }

    /// The session holding `id`, the first declared backend's where two hold it.
    pub fn lookup(&self, id: &str) -> Option<SessionKey> {
        self.lock().iter().find_map(|backend| {
            backend
                .rows
                .iter()
                .any(|row| row.id == id)
                .then(|| SessionKey {
                    backend: backend.id.clone(),
                    id: id.to_string(),
                })
        })
    }

    /// `backend`'s link, or `None` for a backend this merge does not hold.
    pub fn link(&self, backend: &BackendId) -> Option<LinkState> {
        self.lock()
            .iter()
            .find(|held| held.id == *backend)
            .map(|held| held.link.clone())
    }

    /// The backends whose link is down, reconnecting or not, in declared order.
    pub fn down(&self) -> Vec<BackendId> {
        self.lock()
            .iter()
            .filter(|backend| backend.link.is_down())
            .map(|backend| backend.id.clone())
            .collect()
    }

    /// Whether `capability` may be offered on `session`: its backend
    /// advertises it, and lists the session.
    pub fn offers(&self, session: &SessionKey, capability: Capability) -> bool {
        self.lock()
            .iter()
            .find(|backend| backend.id == session.backend)
            .and_then(|backend| {
                backend
                    .rows
                    .iter()
                    .find(|row| row.id == session.id)
                    .map(|row| backend.offers(row, capability))
            })
            .unwrap_or(false)
    }

    /// What `backend` answered to `initialize`, or `None` for a backend this
    /// merge does not hold, or has not reached yet.
    pub fn initialized(&self, backend: &BackendId) -> Option<InitializeResponse> {
        self.lock()
            .iter()
            .find(|held| held.id == *backend)
            .and_then(|held| held.initialized.clone())
    }

    /// Every backend's accounts as one, in the order they arrived, or `None`
    /// while no backend has advertised `sh.uniji/accounts`, which is not an empty
    /// reading. An account two backends report keeps the newer reading, and a
    /// usage server's account yields to a backend's own for the same provider.
    /// A down backend's accounts stay, their age telling how old they are.
    pub fn accounts(&self) -> Option<Vec<Account>> {
        let backends = self.lock();
        let reported: Vec<(bool, &[Heard])> = backends
            .iter()
            .filter_map(|backend| {
                let for_others = backend.reads_for_others()?;
                Some((for_others, backend.accounts.as_slice()))
            })
            .collect();
        (!reported.is_empty()).then(|| ledger(&reported))
    }

    /// The backends this merge holds, in declared order.
    pub fn backends(&self) -> Vec<BackendId> {
        self.lock().iter().map(|held| held.id.clone()).collect()
    }

    /// Sends `request` on `backend`'s link, and returns a future of its result.
    ///
    /// The future holds no borrow of the merge, so it can be spawned. It
    /// resolves once the answer arrives, however long that takes.
    ///
    /// # Errors
    ///
    /// The future fails when the merge does not hold `backend`, when its link
    /// is down, not made yet or closes before answering, when the request
    /// cannot be written, and with a [`Refusal`] when the backend refuses the
    /// request.
    pub fn request(
        &self,
        backend: &BackendId,
        request: ClientRequest,
    ) -> impl Future<Output = Result<Value>> + Send + 'static {
        let held = self.lock().iter().position(|held| held.id == *backend);
        let writer = held.and_then(|at| self.writers.get(at)).cloned();
        let shared = Arc::clone(&self.backends);
        let backend = backend.clone();
        async move {
            let (Some(at), Some(writer)) = (held, writer) else {
                bail!("no server is named {backend}");
            };
            let link = Link {
                shared: &shared,
                at,
                writer: &writer,
                backend: &backend,
            };
            if let Some(session) = scoped_to(&request)
                && with_backend(&shared, at, |held| !held.active.holds(&session)) == Some(true)
            {
                let resume = ResumeSessionRequest::of(session);
                link.exchange(ClientRequest::Resume(resume)).await?;
            }
            link.exchange(request).await
        }
    }

    /// Sends ACP's `session/cancel` on `backend`'s link, and returns a future of the write.
    ///
    /// # Errors
    ///
    /// The future fails when the merge does not hold `backend`, when its link
    /// is down or not made yet, or when the notification cannot be written.
    /// Nothing answers a cancel, so a backend never refuses one. A session not
    /// active on the link is resumed first, and is sent the cancel even when the
    /// backend refuses that resume.
    pub fn cancel(
        &self,
        backend: &BackendId,
        cancel: CancelSessionNotification,
    ) -> impl Future<Output = Result<()>> + Send + 'static {
        let held = self.lock().iter().position(|held| held.id == *backend);
        let writer = held.and_then(|at| self.writers.get(at)).cloned();
        let shared = Arc::clone(&self.backends);
        let backend = backend.clone();
        async move {
            let (Some(at), Some(writer)) = (held, writer) else {
                bail!("no server is named {backend}");
            };
            let session = cancel.session_id.to_string();
            if with_backend(&shared, at, |held| !held.active.holds(&session)) == Some(true) {
                let link = Link {
                    shared: &shared,
                    at,
                    writer: &writer,
                    backend: &backend,
                };
                let resume = ResumeSessionRequest::of(session);
                match link.exchange(ClientRequest::Resume(resume)).await {
                    Err(error) if error.is::<Refusal>() => {}
                    resumed => resumed.map(drop)?,
                }
            }
            let mut writer = writer.lock().await;
            let live = with_backend(&shared, at, |held| held.link == LinkState::Live);
            let (Some(writer), Some(true)) = (writer.as_mut(), live) else {
                bail!("the link to {backend} is down");
            };
            writer.send_cancel(cancel).await
        }
    }

    /// Opens `session` in place of the one open before, asking its backend for
    /// its transcript, or closes the open one for `None`. The merge holds one
    /// open session at a time, and follows what its backend pushes for it.
    ///
    /// A session whose backend this merge does not hold opens nothing. Must be
    /// called within a Tokio runtime.
    pub fn open(&self, session: Option<&SessionKey>) {
        let mut asked = None;
        for (at, backend) in self.lock().iter_mut().enumerate() {
            let wanted = session
                .filter(|session| session.backend == backend.id)
                .map(|session| session.id.clone());
            backend.open = wanted.map(|session| {
                let state = if backend.link == LinkState::Live {
                    asked = Some((at, session.clone()));
                    Opened::Loading
                } else {
                    Opened::Failed(format!("the link to {} is down", backend.id))
                };
                Open::of(session, state)
            });
        }
        self.notify
            .send_modify(|count| *count = count.wrapping_add(1));
        if let Some((at, session)) = asked
            && let Some(writer) = self.writers.get(at)
        {
            tokio::spawn(ask_to_open(
                Arc::clone(&self.backends),
                Arc::clone(writer),
                Arc::clone(&self.notify),
                at,
                session,
            ));
        }
    }

    /// The open session and where its transcript stands.
    pub fn opened(&self) -> Option<(SessionKey, Opened)> {
        self.lock().iter().find_map(|backend| {
            let open = backend.open.as_ref()?;
            let key = SessionKey {
                backend: backend.id.clone(),
                id: open.session.clone(),
            };
            Some((key, open.state.clone()))
        })
    }

    /// The open session and the asks it holds: none until its transcript is
    /// read, and none once its link is down, since no answer can reach it.
    pub fn asks(&self) -> Option<(SessionKey, Asks)> {
        self.lock().iter().find_map(|backend| {
            let open = backend.open.as_ref()?;
            let key = SessionKey {
                backend: backend.id.clone(),
                id: open.session.clone(),
            };
            Some((key, open.asks.clone()))
        })
    }

    /// The open session and its options as they stand: none until its
    /// transcript is read, and the last known once its link is down.
    pub fn options(&self) -> Option<(SessionKey, Vec<SessionConfigOption>)> {
        self.lock().iter().find_map(|backend| {
            let open = backend.open.as_ref()?;
            let key = SessionKey {
                backend: backend.id.clone(),
                id: open.session.clone(),
            };
            Some((key, open.options.clone()))
        })
    }

    /// The open session and the commands and skills its agent advertises, in
    /// the agent's order: none until its transcript is read, and none once its
    /// link is down. An entry that does not decode is left out.
    pub fn commands(&self) -> Option<(SessionKey, Vec<AvailableCommand>)> {
        self.lock().iter().find_map(|backend| {
            let open = backend.open.as_ref()?;
            let key = SessionKey {
                backend: backend.id.clone(),
                id: open.session.clone(),
            };
            Some((key, open.commands.clone()))
        })
    }

    /// Waits until the list, a link, a row, the open transcript, its asks, its
    /// options or its commands have changed since the last call.
    pub async fn changed(&mut self) {
        // The sender outlives every reader task, which end only once every link
        // is down; nothing changes after that.
        if self.changed.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

impl Drop for Merge {
    fn drop(&mut self) {
        for reader in &self.readers {
            reader.abort();
        }
        for backend in self.lock().iter_mut() {
            let reason = "the client closed the link";
            let down = LinkState::Down {
                reason: Some(reason.to_string()),
            };
            backend.close_link(Some(reason), down);
        }
    }
}

/// `reported` holds each advertising backend's accounts, beside whether it reads
/// them for other servers' sessions.
fn ledger(reported: &[(bool, &[Heard])]) -> Vec<Account> {
    let own = || {
        reported
            .iter()
            .filter(|(for_others, _)| !for_others)
            .flat_map(|(_, accounts)| accounts.iter())
    };
    let providers: HashSet<&str> = own().map(|heard| heard.account.provider.as_str()).collect();
    let for_others = reported
        .iter()
        .filter(|(for_others, _)| *for_others)
        .flat_map(|(_, accounts)| accounts.iter())
        .filter(|heard| !providers.contains(heard.account.provider.as_str()));
    let mut merged: Vec<Heard> = Vec::new();
    for heard in own().chain(for_others) {
        match merged
            .iter_mut()
            .find(|held| held.account.account_id == heard.account.account_id)
        {
            Some(held) => {
                held.arrived = held.arrived.min(heard.arrived);
                if heard.account.observed_at > held.account.observed_at {
                    held.account.clone_from(&heard.account);
                }
            }
            None => merged.push(heard.clone()),
        }
    }
    merged.sort_by_key(|held| held.arrived);
    merged.into_iter().map(|held| held.account).collect()
}

fn listed(backends: &[&Backend]) -> ListState {
    if backends.is_empty() {
        return ListState::Failed("no server is declared".to_string());
    }
    if backends
        .iter()
        .any(|backend| matches!(backend.listing, Listing::Loaded))
    {
        return ListState::Loaded(merged(backends));
    }
    let failures: Vec<&String> = backends
        .iter()
        .filter_map(|backend| match &backend.listing {
            Listing::Failed(reason) => Some(reason),
            _ => None,
        })
        .collect();
    match failures.first() {
        Some(first) if failures.len() == backends.len() => ListState::Failed((*first).clone()),
        _ => ListState::Loading,
    }
}

fn merged(backends: &[&Backend]) -> Vec<MergedSession> {
    backends
        .iter()
        .flat_map(|backend| {
            let last_known = backend.stale;
            backend.rows.iter().map(move |row| MergedSession {
                key: SessionKey {
                    backend: backend.id.clone(),
                    id: row.id.clone(),
                },
                info: row.clone(),
                last_known,
            })
        })
        .collect()
}

#[derive(Debug)]
enum AccountChange {
    Listed(Vec<Account>),
    Updated(Box<Account>),
    Removed(String),
}

impl AccountChange {
    fn apply(self, accounts: &mut Vec<Account>) {
        match self {
            Self::Listed(listed) => *accounts = listed,
            Self::Updated(account) => {
                match accounts
                    .iter_mut()
                    .find(|held| held.account_id == account.account_id)
                {
                    Some(held) => *held = *account,
                    None => accounts.push(*account),
                }
            }
            Self::Removed(id) => accounts.retain(|held| held.account_id != id),
        }
    }
}

#[derive(Debug, Clone)]
enum Push {
    Changed(Box<SessionInfo>),
    Deleted(SessionId),
    State(SessionId, TurnState),
}

/// Pushes newer than the list's snapshot apply to it; older ones it already holds.
#[derive(Debug, Default)]
struct Ordering {
    applied: Option<Seq>,
    reread: Reread,
    early: Vec<(Seq, Push)>,
    /// The last state each session was sent before the list's answer: a
    /// `state_update` carries no `seq` and is not sent again.
    early_states: HashMap<SessionId, TurnState>,
    /// The last account change applied, `None` until the list's answer.
    accounts: Option<Seq>,
    early_accounts: Vec<(Seq, AccountChange)>,
}

/// A link asks again, once, after a partial list: a server that caps its listing
/// answers the reread partial again.
#[derive(Debug, Default)]
enum Reread {
    #[default]
    NotAsked,
    /// Pushes keep applying meanwhile; those above the reread's `seq` apply again on top
    /// of it, and every `state_update`, which carries no `seq`. Its answer is stale below
    /// `from`, the watermark when it was asked.
    Waiting {
        from: Seq,
        log: Vec<(Option<Seq>, Push)>,
    },
    Answered,
}

/// Where a `session/update` carries its entry's envelope, as a JSON pointer.
const ENTRY_META: &str = "/_meta/sh.uniji~1entry";

/// Where a `session/update` names what it updates, as a JSON pointer.
const SESSION_UPDATE_KIND: &str = "/update/sessionUpdate";

const CONFIG_OPTION_UPDATE: &str = "config_option_update";
const AVAILABLE_COMMANDS_UPDATE: &str = "available_commands_update";

/// The commands a list holds, each read on its own so one that does not
/// decode leaves out only itself.
fn commands_in(list: Option<&Value>) -> Vec<AvailableCommand> {
    list.and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|command| serde_json::from_value(command.clone()).ok())
        .collect()
}

/// Sends the open request for `session`, unless the merge has opened another
/// since. The id is recorded before the request is written, so its answer is
/// never read ahead of it.
async fn ask_to_open(
    shared: Shared,
    writer: Writer,
    notify: Arc<watch::Sender<u64>>,
    at: usize,
    session: SessionId,
) {
    let mut writer = writer.lock().await;
    let Some(writer) = writer.as_mut() else {
        return;
    };
    let resumes = with_backend(&shared, at, |held| {
        let resumes = held.resumes(&session);
        match &mut held.open {
            Some(open) if open.session == session && held.link == LinkState::Live => {
                open.early.clear();
                open.early_asks.clear();
                let resumes = resumes && !open.resume_asked;
                open.resume_asked |= resumes;
                Some(resumes)
            }
            _ => None,
        }
    });
    let Some(Some(resumes)) = resumes else {
        return;
    };
    if resumes {
        resume(&shared, &notify, at, writer, &session).await;
    }
    let id = writer.next_id();
    let wanted = with_backend(&shared, at, |held| match &mut held.open {
        Some(open) if open.session == session && held.link == LinkState::Live => {
            open.awaited = Some(id.clone());
            true
        }
        _ => false,
    });
    if wanted != Some(true) {
        return;
    }
    let request = ClientRequest::OpenSession(OpenSessionRequest {
        session_id: session,
        limit: None,
    });
    if let Err(error) = writer.send(request).await {
        with_backend(&shared, at, |held| {
            if let Some(open) = held
                .open
                .as_mut()
                .filter(|open| open.awaited.as_ref() == Some(&id))
            {
                open.awaited = None;
                if open.state == Opened::Loading {
                    open.state = Opened::Failed(format!("{error:#}"));
                }
            }
        });
        notify.send_modify(|count| *count = count.wrapping_add(1));
    }
}

/// Sends `session/resume` for the open `session`, so its updates reach the link from here on;
/// the answer settles it active without the reader waiting on it.
async fn resume(
    shared: &Shared,
    notify: &Arc<watch::Sender<u64>>,
    at: usize,
    writer: &mut DaemonWriter,
    session: &str,
) {
    let id = writer.next_id();
    let (sent, answered) = oneshot::channel();
    with_backend(shared, at, |held| held.waiting.insert(id.clone(), sent));
    let request = ClientRequest::Resume(ResumeSessionRequest::of(session));
    if writer.send(request).await.is_err() {
        with_backend(shared, at, |held| held.waiting.remove(&id));
        return;
    }
    let shared = Arc::clone(shared);
    let notify = Arc::clone(notify);
    let session = session.to_owned();
    tokio::spawn(async move {
        if let Ok(ResponsePayload::Result(result)) = answered.await {
            update(&shared, &notify, at, &|held| {
                held.active.settle(
                    uniji_protocol::method::RESUME,
                    Some(&session),
                    Some(&result),
                );
            });
        }
    });
}

/// What a reader needs to read the open session's part of its link.
struct OpenReader<'a> {
    shared: &'a Shared,
    writer: &'a Writer,
    notify: &'a Arc<watch::Sender<u64>>,
    at: usize,
}

impl OpenReader<'_> {
    /// Takes what `envelope` says of the open session or answers to a waiting
    /// request, and hands back what is left for the list.
    async fn take(&self, envelope: Envelope, asked: &Asked) -> Option<Envelope> {
        let wake = || {
            self.notify
                .send_modify(|count| *count = count.wrapping_add(1));
        };
        match envelope {
            Envelope::Response {
                id: Some(id),
                payload,
            } if !asked.holds(&id) => {
                let opened =
                    with_backend(self.shared, self.at, |held| held.read_open(&id, &payload));
                if opened == Some(true) || answer(self.shared, self.at, &id, payload) {
                    wake();
                }
                None
            }
            Envelope::Notification {
                method,
                params: Some(params),
            } if method == SESSION_UPDATE && params.pointer(ENTRY_META).is_some() => {
                let folded = serde_json::from_value(params).ok().and_then(|update| {
                    with_backend(self.shared, self.at, |held| held.fold_open(update))
                });
                if folded == Some(true) {
                    wake();
                }
                None
            }
            Envelope::Notification {
                method,
                params: Some(params),
            } if [
                PERMISSION_REQUESTED,
                PERMISSION_RESOLVED,
                ELICITATION_REQUESTED,
                ELICITATION_RESOLVED,
            ]
            .contains(&method.as_str()) =>
            {
                let folded = match Event::from_notification(&method, params) {
                    Some(Ok(event)) => {
                        with_backend(self.shared, self.at, |held| held.fold_ask(event))
                    }
                    _ => None,
                };
                if folded == Some(true) {
                    wake();
                }
                None
            }
            Envelope::Notification {
                method,
                params: Some(params),
            } if method == SESSION_UPDATE
                && matches!(
                    params.pointer(SESSION_UPDATE_KIND).and_then(Value::as_str),
                    Some(CONFIG_OPTION_UPDATE | AVAILABLE_COMMANDS_UPDATE)
                ) =>
            {
                let folded = with_backend(self.shared, self.at, |held| held.fold_listed(params));
                if folded == Some(true) {
                    wake();
                }
                None
            }
            Envelope::Notification {
                method,
                params: Some(params),
            } if method == SESSION_TRANSCRIPT_REPLACED => {
                let open =
                    with_backend(self.shared, self.at, |held| held.discard_replaced(&params));
                if let Some(session) = open.flatten() {
                    wake();
                    ask_to_open(
                        Arc::clone(self.shared),
                        Arc::clone(self.writer),
                        Arc::clone(self.notify),
                        self.at,
                        session,
                    )
                    .await;
                }
                None
            }
            other => Some(other),
        }
    }
}

/// What a backend's task shares with the merge.
struct Reader {
    at: usize,
    writer: Writer,
    shared: Shared,
    notify: Arc<watch::Sender<u64>>,
    arrivals: Arc<AtomicU64>,
}

/// How a link ended, and whether it listed its sessions first.
struct Lost {
    reason: Option<String>,
    refused: bool,
    listed: bool,
    announced: Option<Instant>,
}

/// A restart a backend announced, whose link a task moves on as it goes unanswered.
struct Restart {
    announced: Instant,
    moving: JoinHandle<()>,
}

impl Restart {
    fn announced(reader: &Reader, at: Instant) -> Self {
        let (shared, notify, held) = (
            Arc::clone(&reader.shared),
            Arc::clone(&reader.notify),
            reader.at,
        );
        let moving = tokio::spawn(async move {
            for (after, to) in [
                (RESTART_HOLD, LinkState::Restarting { said: true }),
                (RESTART_WINDOW, LinkState::Reconnecting { reason: None }),
            ] {
                tokio::time::sleep_until(at + after).await;
                update(&shared, &notify, held, &|backend| {
                    backend.move_restart(to.clone());
                });
            }
        });
        Self {
            announced: at,
            moving,
        }
    }

    fn is_over(&self) -> bool {
        self.announced.elapsed() >= RESTART_WINDOW
    }

    fn link(&self) -> LinkState {
        LinkState::Restarting {
            said: self.announced.elapsed() >= RESTART_HOLD,
        }
    }
}

impl Drop for Restart {
    fn drop(&mut self) {
        self.moving.abort();
    }
}

fn update(shared: &Shared, notify: &watch::Sender<u64>, at: usize, change: &dyn Fn(&mut Backend)) {
    with_backend(shared, at, change);
    notify.send_modify(|count| *count = count.wrapping_add(1));
}

fn ends_the_link(incoming: Option<&Incoming>) -> bool {
    match incoming {
        Some(Incoming::Closed { .. } | Incoming::Refused { .. }) => true,
        Some(Incoming::Line(line)) => matches!(
            serde_json::from_str::<Envelope>(line),
            Ok(Envelope::Notification { method, .. })
                if method == uniji_protocol::notification::SERVER_STOPPING
        ),
        None => false,
    }
}

impl Reader {
    fn update(&self, change: &dyn Fn(&mut Backend)) {
        update(&self.shared, &self.notify, self.at, change);
    }

    async fn connect(&self, lines: Lines) -> Result<LineReader> {
        match lines {
            Lines::Read(lines) => Ok(lines),
            Lines::Dialled(dial) => {
                let connection = dial.await?;
                *self.writer.lock().await = Some(connection.writer);
                self.update(&|backend| backend.relinked(connection.initialized.clone()));
                Ok(connection.lines)
            }
        }
    }

    /// Every session, archived ones included where the server serves archive.
    fn every_session(&self) -> ListSessionsRequest {
        with_backend(&self.shared, self.at, |backend| {
            backend
                .initialized
                .as_ref()
                .map_or_else(ListSessionsRequest::default, |held| {
                    ListSessionsRequest::default()
                        .archived_if_served(SessionArchiveFilter::Include, &held.capabilities)
                })
        })
        .unwrap_or_default()
    }

    /// Asks for the sessions, and the open one's transcript, then reads the
    /// link until it closes.
    async fn serve(&self, mut lines: LineReader) -> Lost {
        let unlisted = |reason: String| Lost {
            reason: Some(reason),
            refused: false,
            listed: false,
            announced: None,
        };
        let asking = ClientRequest::ListSessions(self.every_session());
        let asked = match self.writer.lock().await.as_mut() {
            Some(writer) => writer.send(asking).await,
            None => Err(anyhow!("the link was never made")),
        };
        let mut asked = match asked {
            Ok((sessions, _)) => Asked {
                sessions,
                accounts: self.ask_for_accounts().await,
            },
            Err(error) => return unlisted(format!("{error:#}")),
        };
        if let Some(session) = with_backend(&self.shared, self.at, Backend::reopen).flatten() {
            ask_to_open(
                Arc::clone(&self.shared),
                Arc::clone(&self.writer),
                Arc::clone(&self.notify),
                self.at,
                session,
            )
            .await;
        }

        let accounts_by = Instant::now() + ACCOUNTS_WAIT;
        let mut questions = Questions::default();
        let mut ordering = Ordering::default();
        let mut listed = false;
        let mut announced = None;
        loop {
            let waiting = asked.accounts.is_some() && ordering.accounts.is_none();
            let mut next = std::pin::pin!(lines.next_incoming());
            let ready = if waiting {
                tokio::time::timeout_at(accounts_by, &mut next).await.ok()
            } else {
                None
            };
            // A frame ready at the deadline is read before the timer is.
            if waiting && !ends_the_link(ready.as_ref()) && Instant::now() >= accounts_by {
                self.account(&settle_accounts(None, &mut ordering));
            }
            let incoming = match ready {
                Some(incoming) => incoming,
                None => next.await,
            };
            match incoming {
                Incoming::Line(line) => {
                    let Some(envelope) = self.unasked(&mut questions, &line).await else {
                        continue;
                    };
                    let open = OpenReader {
                        shared: &self.shared,
                        writer: &self.writer,
                        notify: &self.notify,
                        at: self.at,
                    };
                    let Some(envelope) = open.take(envelope, &asked).await else {
                        continue;
                    };
                    match read_envelope(envelope, &asked, &mut ordering) {
                        Some(Read::Listed(read)) => {
                            listed = true;
                            self.listed(&read, &mut asked, &mut ordering).await;
                        }
                        Some(Read::Refused(reason)) => self.update(&|backend| {
                            backend.listing = Listing::Failed(reason.clone());
                        }),
                        Some(Read::Pushed(push)) => {
                            self.update(&|backend| {
                                apply(&mut backend.rows, &backend.active, &push);
                            });
                        }
                        Some(Read::Account(change)) => self.account(&change),
                        Some(Read::Stopping) => announced = Some(Instant::now()),
                        None => {}
                    }
                }
                Incoming::Closed { reason } => {
                    return Lost {
                        reason,
                        refused: false,
                        listed,
                        announced,
                    };
                }
                Incoming::Refused { reason } => {
                    return Lost {
                        reason: Some(reason),
                        refused: true,
                        listed,
                        announced: None,
                    };
                }
            }
        }
    }

    /// The envelope `line` carries, unless it is a request from the server or a withdrawal of
    /// one, which is answered here when it owes a reply.
    async fn unasked(&self, questions: &mut Questions, line: &str) -> Option<Envelope> {
        let envelope = serde_json::from_str::<Envelope>(line).ok()?;
        match questions.heard(&envelope) {
            questions::Heard::Reply(reply) => {
                if let Some(writer) = self.writer.lock().await.as_mut() {
                    let _ = writer.reply(&reply).await;
                }
                None
            }
            questions::Heard::Held => None,
            _ => Some(envelope),
        }
    }

    async fn listed(
        &self,
        ListRead {
            rows,
            partial,
            newer,
        }: &ListRead,
        asked: &mut Asked,
        ordering: &mut Ordering,
    ) {
        self.update(&|backend| {
            if *partial {
                backend.listed_in_part(rows);
            } else {
                backend.listed(rows);
            }
            for push in newer {
                replay(&mut backend.rows, &backend.active, push);
            }
        });
        // An open asked before this link listed went without a resume; it is asked again,
        // resumed first, now that the list says whether it is archived.
        if let Some(session) =
            with_backend(&self.shared, self.at, |held| held.open_to_resume()).flatten()
        {
            ask_to_open(
                Arc::clone(&self.shared),
                Arc::clone(&self.writer),
                Arc::clone(&self.notify),
                self.at,
                session,
            )
            .await;
        }
        if !*partial || !matches!(ordering.reread, Reread::NotAsked) {
            return;
        }
        if let Some(reread) = self.ask_to_reread().await {
            asked.sessions = reread;
            ordering.reread = Reread::Waiting {
                from: ordering.applied.unwrap_or_default(),
                log: Vec::new(),
            };
        }
    }

    /// `None` when the link ended.
    async fn ask_to_reread(&self) -> Option<RequestId> {
        let asking = ClientRequest::ListSessions(self.every_session().with_reread(true));
        let mut held = self.writer.lock().await;
        let (id, _) = held.as_mut()?.send(asking).await.ok()?;
        Some(id)
    }

    fn account(&self, change: &AccountChange) {
        let arrival = self.arrivals.fetch_add(1, Counted::Relaxed);
        self.update(&|backend| backend.account(change, arrival));
    }

    /// Names the `accounts` topic before the list, so no change falls between the two.
    /// `None` for a backend that reports no accounts, or a link that ended.
    async fn ask_for_accounts(&self) -> Option<RequestId> {
        with_backend(&self.shared, self.at, |held| held.reads_for_others()).flatten()?;
        let mut held = self.writer.lock().await;
        let writer = held.as_mut()?;
        let subscribe = SubscribeRequest {
            topic: Topic::Accounts,
        };
        writer
            .send(ClientRequest::Subscribe(subscribe))
            .await
            .ok()?;
        let (id, _) = writer.send(ClientRequest::ListAccounts).await.ok()?;
        Some(id)
    }

    fn lose(&self, lost: &Lost, to: &LinkState) {
        self.update(&|backend| {
            if matches!(backend.listing, Listing::Pending) {
                backend.listing = Listing::Failed(lost.reason.clone().unwrap_or_else(|| {
                    "the server closed the link before listing its sessions".to_string()
                }));
            }
            backend.close_link(lost.reason.as_deref(), to.clone());
        });
    }
}

async fn read(reader: Reader, first: Lines, redial: Option<Redial>) {
    let mut lines = first;
    let mut attempt = 0;
    let mut restart: Option<Restart> = None;
    loop {
        let lost = match reader.connect(lines).await {
            Ok(connected) => reader.serve(connected).await,
            Err(error) => Lost {
                reason: Some(format!("{error:#}")),
                refused: Refused::within(&error),
                listed: false,
                announced: None,
            },
        };
        let reason = lost.reason.clone();
        let Some(redial) = redial.as_ref().filter(|_| !lost.refused) else {
            return reader.lose(&lost, &LinkState::Down { reason });
        };
        if lost.listed {
            restart = None;
            attempt = 0;
        }
        if let Some(at) = lost.announced {
            restart = Some(Restart::announced(&reader, at));
        }
        restart = restart.filter(|restart| !restart.is_over());
        let wait = if let Some(restarting) = &restart {
            reader.lose(&lost, &restarting.link());
            REDIAL_RESTARTING
        } else {
            reader.lose(&lost, &LinkState::Reconnecting { reason });
            attempt += 1;
            backoff(attempt)
        };
        tokio::time::sleep(wait).await;
        lines = Lines::Dialled(redial());
    }
}

/// The session `request` needs active on its link, for one of ACP's session-scoped requests.
fn scoped_to(request: &ClientRequest) -> Option<String> {
    if !active::session_scoped(request.method()) {
        return None;
    }
    let params = request.params().ok()?;
    active::named(&params).map(str::to_owned)
}

/// One backend's link, as a request is sent on it.
struct Link<'a> {
    shared: &'a Shared,
    at: usize,
    writer: &'a Writer,
    backend: &'a BackendId,
}

impl Link<'_> {
    /// Sends `request` and waits for its answer, noting what the answer did to the sessions
    /// active on the link.
    async fn exchange(&self, request: ClientRequest) -> Result<Value> {
        let Self {
            shared,
            at,
            writer,
            backend,
        } = *self;
        let method = request.method();
        let named = if active::changes_activity(method) {
            request
                .params()
                .ok()
                .and_then(|params| active::named(&params).map(str::to_owned))
        } else {
            None
        };
        let sets_options = match &request {
            ClientRequest::SetConfigOption(set) => Some(set.session_id.0.to_string()),
            _ => None,
        };
        let answered = {
            let mut writer = writer.lock().await;
            let Some(writer) = writer.as_mut() else {
                bail!("the link to {backend} is down");
            };
            let id = writer.next_id();
            let (sent, answered) = oneshot::channel();
            let live = with_backend(shared, at, |held| {
                let live = held.link == LinkState::Live;
                if live {
                    held.waiting.insert(id.clone(), sent);
                    if let Some(session) = sets_options {
                        held.option_sets.insert(id.clone(), session);
                    }
                }
                live
            });
            if live != Some(true) {
                bail!("the link to {backend} is down");
            }
            if let Err(error) = writer.send(request).await {
                with_backend(shared, at, |held| {
                    held.waiting.remove(&id);
                    held.option_sets.remove(&id);
                });
                return Err(error);
            }
            answered
        };
        match answered.await {
            Ok(ResponsePayload::Result(result)) => {
                with_backend(shared, at, |held| {
                    held.active.settle(method, named.as_deref(), Some(&result));
                });
                Ok(result)
            }
            Ok(ResponsePayload::Error(error)) => Err(Refusal {
                code: error.code,
                reason: error.reason().map(str::to_string),
                message: error.message,
            }
            .into()),
            Ok(_) => bail!("{backend} sent an unknown answer"),
            Err(_) => bail!("the link to {backend} closed before it answered"),
        }
    }
}

fn with_backend<T>(
    shared: &Shared,
    at: usize,
    change: impl FnOnce(&mut Backend) -> T,
) -> Option<T> {
    shared
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get_mut(at)
        .map(change)
}

/// Hands an answer to the request waiting on `id`; an answer nothing waits on
/// is dropped. A set's options are taken as the answer is read, so a set pushed
/// after it on the link replaces it. Returns whether the open session's options
/// changed.
fn answer(shared: &Shared, at: usize, id: &RequestId, payload: ResponsePayload) -> bool {
    let (waiting, changed) = with_backend(shared, at, |held| {
        let changed = match (held.option_sets.remove(id), &payload) {
            (Some(session), ResponsePayload::Result(result)) => {
                held.fold_options(&session, None, read_options(result))
            }
            _ => false,
        };
        (held.waiting.remove(id), changed)
    })
    .unwrap_or_default();
    if let Some(waiting) = waiting {
        let _ = waiting.send(payload);
    }
    changed
}

#[derive(Debug)]
enum Read {
    Listed(ListRead),
    Refused(String),
    Pushed(Push),
    Account(AccountChange),
    Stopping,
}

#[derive(Debug)]
struct ListRead {
    rows: Vec<SessionInfo>,
    partial: bool,
    /// Pushes to apply again on top of the rows.
    newer: Vec<Push>,
}

/// The requests a link is opened with whose answers its reader takes.
#[derive(Debug)]
struct Asked {
    sessions: RequestId,
    accounts: Option<RequestId>,
}

impl Asked {
    fn holds(&self, id: &RequestId) -> bool {
        self.sessions == *id || self.accounts.as_ref() == Some(id)
    }
}

/// The protocol specification's *Accounts* page, § Applying a list and its changes.
fn settle_accounts(listed: Option<AccountListResponse>, ordering: &mut Ordering) -> AccountChange {
    let (mut accounts, mut seq) =
        listed.map_or_else(Default::default, |listed| (listed.accounts, listed.seq));
    for (at, change) in std::mem::take(&mut ordering.early_accounts) {
        if at > seq {
            seq = at;
            change.apply(&mut accounts);
        }
    }
    ordering.accounts = Some(seq);
    AccountChange::Listed(accounts)
}

/// `None` for a reply that comes after the wait for it ended.
fn read_accounts(payload: ResponsePayload, ordering: &mut Ordering) -> Option<Read> {
    if ordering.accounts.is_some() {
        return None;
    }
    let listed = match payload {
        ResponsePayload::Result(result) => serde_json::from_value(result).ok(),
        _ => None,
    };
    Some(Read::Account(settle_accounts(listed, ordering)))
}

fn read_account_change(
    change: AccountChange,
    params: &Value,
    ordering: &mut Ordering,
) -> Option<Read> {
    let SeqMeta { seq, topic } = SeqMeta::of(params)?;
    if topic.parse() != Ok(Topic::Accounts) {
        return None;
    }
    match &mut ordering.accounts {
        None => {
            ordering.early_accounts.push((seq, change));
            None
        }
        Some(through) if seq > *through => {
            *through = seq;
            Some(Read::Account(change))
        }
        Some(_) => None,
    }
}

fn read_list(payload: ResponsePayload, ordering: &mut Ordering) -> Read {
    match payload {
        ResponsePayload::Result(result) => {
            match serde_json::from_value::<ListSessionsResponse>(result) {
                Ok(listed) => {
                    let partial = listed.partial();
                    let mut applied = listed.seq();
                    let mut newer = Vec::new();
                    for (at, push) in ordering.early.drain(..) {
                        if at > applied {
                            newer.push(push);
                            applied = at;
                        }
                    }
                    newer.extend(
                        ordering
                            .early_states
                            .drain()
                            .map(|(id, state)| Push::State(id, state)),
                    );
                    ordering.applied = Some(applied);
                    Read::Listed(ListRead {
                        rows: listed.sessions,
                        partial,
                        newer,
                    })
                }
                Err(error) => Read::Refused(format!("an unreadable session list: {error}")),
            }
        }
        ResponsePayload::Error(error) => {
            Read::Refused(format!("the server refused to list its sessions: {error}"))
        }
        _ => Read::Refused("an unknown answer to `session/list`".to_string()),
    }
}

/// `None` keeps the partial list: the reread was refused, or is older than what the list
/// already applied.
fn read_reread(
    payload: ResponsePayload,
    from: Seq,
    log: Vec<(Option<Seq>, Push)>,
    ordering: &mut Ordering,
) -> Option<Read> {
    let ResponsePayload::Result(result) = payload else {
        return None;
    };
    let listed = serde_json::from_value::<ListSessionsResponse>(result).ok()?;
    let seq = listed.seq();
    if seq < from {
        return None;
    }
    ordering.applied = ordering.applied.max(Some(seq));
    let partial = listed.partial();
    Some(Read::Listed(ListRead {
        rows: listed.sessions,
        partial,
        newer: log
            .into_iter()
            .filter(|(at, _)| at.is_none_or(|at| at > seq))
            .map(|(_, push)| push)
            .collect(),
    }))
}

fn read_envelope(envelope: Envelope, asked: &Asked, ordering: &mut Ordering) -> Option<Read> {
    match envelope {
        Envelope::Response {
            id: Some(id),
            payload,
        } if asked.accounts.as_ref() == Some(&id) => read_accounts(payload, ordering),
        Envelope::Response {
            id: Some(id),
            payload,
        } if id == asked.sessions => {
            if let Reread::Waiting { from, log } = std::mem::take(&mut ordering.reread) {
                ordering.reread = Reread::Answered;
                return read_reread(payload, from, log, ordering);
            }
            Some(read_list(payload, ordering))
        }
        Envelope::Notification { method, params } => {
            let params = params.unwrap_or(Value::Null);
            match Event::from_notification(&method, params.clone()) {
                Some(Ok(Event::StateUpdate(update))) => {
                    if ordering.applied.is_none() {
                        ordering
                            .early_states
                            .insert(update.session_id, update.state);
                        return None;
                    }
                    let push = Push::State(update.session_id, update.state);
                    if let Reread::Waiting { log, .. } = &mut ordering.reread {
                        log.push((None, push.clone()));
                    }
                    return Some(Read::Pushed(push));
                }
                Some(Ok(Event::AccountChanged(update))) => {
                    let change = AccountChange::Updated(Box::new(update.account));
                    return read_account_change(change, &params, ordering);
                }
                Some(Ok(Event::AccountRemoved(removed))) => {
                    let change = AccountChange::Removed(removed.account_id);
                    return read_account_change(change, &params, ordering);
                }
                Some(Ok(Event::ServerStopping(_))) => return Some(Read::Stopping),
                _ => {}
            }
            let seq = SeqMeta::of(&params)?.seq;
            let push = match method.as_str() {
                SESSION_CHANGED => Push::Changed(Box::new(
                    serde_json::from_value::<SessionChangedNotification>(params)
                        .ok()?
                        .session,
                )),
                SESSION_DELETED => Push::Deleted(
                    serde_json::from_value::<SessionDeletedNotification>(params)
                        .ok()?
                        .session_id,
                ),
                _ => return None,
            };
            match ordering.applied {
                None => {
                    ordering.early.push((seq, push));
                    None
                }
                Some(applied) if seq > applied => {
                    ordering.applied = Some(seq);
                    if let Reread::Waiting { log, .. } = &mut ordering.reread {
                        log.push((Some(seq), push.clone()));
                    }
                    Some(Read::Pushed(push))
                }
                Some(_) => None,
            }
        }
        _ => None,
    }
}

/// A push held back while a list was read: a `state_update` carries no `seq`, so one
/// that predates the list moves only a row the list still has bound.
fn replay(rows: &mut Vec<SessionInfo>, active: &ActiveSessions, push: &Push) {
    if let Push::State(id, _) = push
        && !rows
            .iter()
            .any(|row| row.id == *id && row.status().is_bound())
    {
        return;
    }
    apply(rows, active, push);
}

/// The page *Session state* § Merging a pushed row: a row's bound state yields to the
/// `state_update`s of a session active on the link.
fn apply(rows: &mut Vec<SessionInfo>, active: &ActiveSessions, push: &Push) {
    match push {
        Push::Changed(session) => {
            let active = active.holds(&session.id);
            match rows.iter_mut().find(|row| row.id == session.id) {
                Some(row) => *row = session.as_ref().clone().pushed_over(Some(row), active),
                None => rows.push(session.as_ref().clone().pushed_over(None, active)),
            }
        }
        Push::Deleted(id) => rows.retain(|row| row.id != *id),
        Push::State(id, state) => {
            if let Some(row) = rows.iter_mut().find(|row| row.id == *id) {
                row.uniji.state = Some(row.status().moved_by(*state));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::sync::mpsc;
    use uniji_daemon::testing::WebSocketDaemon;
    use uniji_protocol::envelope::RpcError;
    use uniji_protocol::initialize::{AgentCapabilities, CapabilitiesExt as _, Implementation};
    use uniji_protocol::prompt::{PromptRequest, PromptRequestExt as _};
    use uniji_protocol::session::{NewSessionRequest, SessionState};

    use super::*;
    use crate::link::{LineSink, LineSource, Receiving, Sending};
    use crate::{LineReader, WebSocketLink, handshake};

    const SETTLE: Duration = Duration::from_secs(10);

    async fn connect(daemon: &WebSocketDaemon) -> Connection {
        let link = WebSocketLink::connect(&daemon.address(), None)
            .await
            .unwrap_or_else(|error| panic!("the daemon admits the link; got {error:#}"));
        handshake(link, &Implementation::new("merge-test", "0"))
            .await
            .unwrap_or_else(|error| panic!("the handshake completes; got {error:#}"))
    }

    async fn start_session(daemon: &WebSocketDaemon) -> SessionId {
        let mut connection = connect(daemon).await;
        let request = NewSessionRequest {
            cwd: Some(std::env::temp_dir()),
            ..NewSessionRequest::default()
        };
        let (id, _) = connection
            .writer
            .send(ClientRequest::NewSession(request))
            .await
            .expect("the request is sent");
        loop {
            let line = connection
                .lines
                .next_line()
                .await
                .expect("the link stays up")
                .expect("the daemon answers `session/new`");
            if let Ok(Envelope::Response {
                id: Some(answered),
                payload: ResponsePayload::Result(result),
            }) = serde_json::from_str(&line)
                && answered == id
            {
                return result["sessionId"]
                    .as_str()
                    .expect("a session id")
                    .to_string();
            }
        }
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Flow {
        Held,
        Flowing,
        Cut,
    }

    /// A backend's lines, held back or cut off by the test, since a daemon on its
    /// test support keeps its connections open when dropped.
    #[derive(Debug)]
    struct Tapped {
        lines: LineReader,
        flow: watch::Receiver<Flow>,
    }

    impl LineSource for Tapped {
        fn next_incoming(&mut self) -> Receiving<'_> {
            Box::pin(async move {
                let cut = Incoming::Closed {
                    reason: Some("the test cut the link".to_string()),
                };
                let flow = self
                    .flow
                    .wait_for(|flow| *flow != Flow::Held)
                    .await
                    .map_or(Flow::Cut, |flow| *flow);
                if flow == Flow::Cut {
                    return cut;
                }
                let mut flow = self.flow.clone();
                tokio::select! {
                    incoming = self.lines.next_incoming() => incoming,
                    _ = async { flow.wait_for(|flow| *flow == Flow::Cut).await.map(|_| ()) } => cut,
                }
            })
        }
    }

    fn tapped(connection: Connection, flow: Flow) -> (Connection, watch::Sender<Flow>) {
        let (tap, flowing) = watch::channel(flow);
        let lines = Tapped {
            lines: connection.lines,
            flow: flowing,
        };
        (
            Connection {
                writer: connection.writer,
                lines: LineReader::new(Box::new(lines)),
                initialized: connection.initialized,
            },
            tap,
        )
    }

    async fn settle(merge: &mut Merge, reached: impl Fn(&Merge) -> bool) {
        tokio::time::timeout(SETTLE, async {
            while !reached(merge) {
                merge.changed().await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "the merge did not settle; it reads {:?}, and has open {:?}",
                merge.list(),
                merge.opened()
            )
        });
    }

    fn loaded(merge: &Merge) -> Vec<MergedSession> {
        match merge.list() {
            ListState::Loaded(rows) => rows,
            other => panic!("the list is loaded; it reads {other:?}"),
        }
    }

    fn is_loaded(merge: &Merge) -> bool {
        matches!(merge.list(), ListState::Loaded(_))
    }

    fn key(backend: &str, id: &str) -> SessionKey {
        SessionKey {
            backend: backend.into(),
            id: id.to_string(),
        }
    }

    fn row(status: &str) -> SessionInfo {
        serde_json::from_value(serde_json::json!({
            "sessionId": "s",
            "title": "Session",
            "_meta": {"sh.uniji/session": {
                "capabilities": {}, "promptCapabilities": {},
                "agent": "stub",
                "createdAt": 0,
                "state": status,
                "lastError": null,
            }},
        }))
        .expect("a row decodes")
    }

    fn pushed(ordering: &mut Ordering, method: &str, params: &Value) -> Option<Read> {
        let envelope = Envelope::notification(method, params.clone());
        let asked = Asked {
            sessions: RequestId::Number(1),
            accounts: None,
        };
        read_envelope(envelope, &asked, ordering)
    }

    #[test]
    fn a_plan_removed_decodes_and_changes_nothing_read() {
        let frame: Value = serde_json::from_str(include_str!(
            "../../uniji-protocol/frames/push.session-update.plan-removed.json"
        ))
        .expect("the canonical frame is JSON");
        let params = frame["params"].clone();
        assert!(
            matches!(
                Event::from_notification(SESSION_UPDATE, params.clone()),
                Some(Ok(Event::PlanRemoved(removed))) if removed.removed.plan_id.to_string() == "plan-mode"
            ),
            "decoded as the removal, not as an unknown update"
        );
        assert!(
            params.pointer(ENTRY_META).is_none(),
            "not a transcript fold"
        );
        let mut ordering = Ordering::default();

        assert!(pushed(&mut ordering, SESSION_UPDATE, &params).is_none());
        assert!(ordering.early.is_empty() && ordering.early_states.is_empty());
    }

    #[test]
    fn a_replaced_transcript_is_discarded_and_a_refused_reread_says_so() {
        let read = Transcript::opened(&serde_json::json!({
            "transcript": [], "seq": 3, "state": "idle", "pendingPermissions": [], "pendingElicitations": [],
        }))
            .expect("a transcript is read");
        let mut backend = Backend {
            id: "local".into(),
            initialized: None,
            listing: Listing::Loaded,
            link: LinkState::Live,
            rows: Vec::new(),
            stale: false,
            accounts: Vec::new(),
            waiting: HashMap::new(),
            option_sets: HashMap::new(),
            open: Some(Open::of("s".to_string(), Opened::Loaded(Arc::new(read)))),
            active: ActiveSessions::default(),
        };
        let state = |backend: &Backend| backend.open.as_ref().map(|open| open.state.clone());

        let elsewhere = serde_json::json!({"sessionId": "another"});
        assert_eq!(backend.discard_replaced(&elsewhere), None);
        assert!(matches!(state(&backend), Some(Opened::Loaded(_))));

        let here = serde_json::json!({"sessionId": "s"});
        assert_eq!(backend.discard_replaced(&here), Some("s".to_string()));
        assert_eq!(
            state(&backend),
            Some(Opened::Loading),
            "what was read no longer stands"
        );

        let reread = RequestId::Number(7);
        if let Some(open) = &mut backend.open {
            open.awaited = Some(reread.clone());
        }
        let refused =
            ResponsePayload::Error(RpcError::unsupported_protocol_version("no longer served"));
        assert!(backend.read_open(&reread, &refused));
        assert!(
            matches!(state(&backend), Some(Opened::Failed(_))),
            "a re-read that fails does not bring the replaced transcript back"
        );
    }

    fn opened_backend() -> Backend {
        let read = Transcript::opened(&serde_json::json!({
            "transcript": [], "seq": 0, "state": "idle", "pendingPermissions": [], "pendingElicitations": [],
        }))
            .expect("a transcript is read");
        Backend {
            id: "local".into(),
            initialized: None,
            listing: Listing::Loaded,
            link: LinkState::Live,
            rows: Vec::new(),
            stale: false,
            accounts: Vec::new(),
            waiting: HashMap::new(),
            option_sets: HashMap::new(),
            open: Some(Open::of("s".to_string(), Opened::Loaded(Arc::new(read)))),
            active: ActiveSessions::default(),
        }
    }

    #[test]
    fn the_open_session_is_resumed_only_from_its_own_unarchived_row_and_once() {
        let mut backend = opened_backend();
        assert_eq!(backend.open_to_resume(), None, "a list without its row");

        let mut archived = row("idle");
        archived.uniji.archived_at = Some(1);
        backend.rows = vec![archived];
        assert_eq!(backend.open_to_resume(), None, "an archived row");

        backend.rows = vec![row("idle")];
        backend.stale = true;
        assert_eq!(backend.open_to_resume(), None, "rows from an earlier link");

        backend.stale = false;
        assert_eq!(backend.open_to_resume(), Some("s".to_string()));
        if let Some(open) = &mut backend.open {
            open.resume_asked = true;
        }
        assert_eq!(backend.open_to_resume(), None, "a resume already asked");
    }

    /// A set holding one select, `model`, at `current`.
    fn model_at(current: &str) -> Value {
        serde_json::json!({"configOptions": [{
            "configId": "model", "name": "Model", "category": "model", "type": "select",
            "currentValue": current,
            "options": [{"value": "a", "name": "A"}, {"value": "b", "name": "B"}],
        }]})
    }

    fn model(backend: &Backend) -> Option<String> {
        let options = &backend.open.as_ref()?.options;
        let value = serde_json::to_value(options.first()?).ok()?;
        value["currentValue"].as_str().map(str::to_string)
    }

    #[test]
    fn a_pushed_set_the_open_snapshot_covers_is_dropped() {
        let mut backend = opened_backend();
        let asked = RequestId::Number(3);
        if let Some(open) = &mut backend.open {
            open.awaited = Some(asked.clone());
        }
        assert!(!backend.fold_options("s", Some(19), read_options(&model_at("a"))));
        let mut snapshot = model_at("b");
        snapshot["transcript"] = serde_json::json!([]);
        snapshot["seq"] = serde_json::json!(20);
        snapshot["state"] = serde_json::json!("idle");
        snapshot["pendingPermissions"] = serde_json::json!([]);
        snapshot["pendingElicitations"] = serde_json::json!([]);
        assert!(backend.read_open(&asked, &ResponsePayload::Result(snapshot)));
        assert_eq!(
            model(&backend).as_deref(),
            Some("b"),
            "an early set it covers is dropped"
        );

        assert!(
            !backend.fold_options("s", Some(19), read_options(&model_at("a"))),
            "a delayed set the snapshot covers is dropped"
        );
        assert_eq!(model(&backend).as_deref(), Some("b"));
        assert!(backend.fold_options("s", Some(21), read_options(&model_at("a"))));
        assert!(!backend.fold_options("s", Some(21), read_options(&model_at("b"))));
        assert_eq!(model(&backend).as_deref(), Some("a"));
        assert!(
            backend.fold_options("s", None, read_options(&model_at("b"))),
            "a set with no seq is newer than every recorded one"
        );
    }

    #[test]
    fn a_sets_answer_is_taken_in_the_order_the_link_carries_it() {
        let shared: Shared = Arc::new(Mutex::new(vec![opened_backend()]));
        let asked = RequestId::Number(4);
        let (sent, mut answered) = oneshot::channel();
        with_backend(&shared, 0, |held| {
            held.waiting.insert(asked.clone(), sent);
            held.option_sets.insert(asked.clone(), "s".to_string());
        });

        assert!(answer(
            &shared,
            0,
            &asked,
            ResponsePayload::Result(model_at("a"))
        ));
        assert!(answered.try_recv().is_ok(), "the request has its answer");
        let pushed_after = read_options(&model_at("b"));
        assert_eq!(
            with_backend(&shared, 0, |held| {
                held.fold_options("s", Some(1), pushed_after);
                model(held)
            })
            .flatten()
            .as_deref(),
            Some("b"),
            "a set pushed after the answer stands"
        );
        assert!(
            !answer(
                &shared,
                0,
                &RequestId::Number(5),
                ResponsePayload::Result(model_at("a"))
            ),
            "an answer to no set changes no option"
        );
    }

    fn holding_active(session_id: &str) -> ActiveSessions {
        let mut active = ActiveSessions::default();
        active.settle(
            uniji_protocol::method::RESUME,
            Some(session_id),
            Some(&serde_json::json!({})),
        );
        active
    }

    /// The page *Session state* § Merging a pushed row.
    #[test]
    fn a_pushed_row_yields_only_where_the_session_is_active() {
        let running = Push::State("s".into(), TurnState::Running);
        let idle_row = Push::Changed(Box::new(row("idle")));
        for (active, merged) in [
            (holding_active("s"), SessionState::Running),
            (ActiveSessions::default(), SessionState::Idle),
        ] {
            let mut rows = vec![row("idle")];
            apply(&mut rows, &active, &running);
            apply(&mut rows, &active, &idle_row);
            assert_eq!(*rows[0].status(), merged, "active: {active:?}");
        }
    }

    /// A resume's answer comes after the `state_update` the server replays for it.
    #[test]
    fn a_state_update_heard_before_the_session_is_active_is_kept() {
        let mut rows = vec![row("idle")];
        apply(
            &mut rows,
            &ActiveSessions::default(),
            &Push::State("s".into(), TurnState::Running),
        );
        apply(
            &mut rows,
            &holding_active("s"),
            &Push::Changed(Box::new(row("running"))),
        );
        assert_eq!(*rows[0].status(), SessionState::Running);
    }

    #[test]
    fn a_pushed_row_stating_no_state_keeps_the_turn_state() {
        let mut rows = vec![row("running")];
        let mut ordering = Ordering {
            applied: Some(1),
            ..Ordering::default()
        };
        let mut unstated = row("idle");
        unstated.uniji.state = None;
        let changed = serde_json::json!({
            "session": unstated,
            "_meta": {"sh.uniji/seq": {"seq": 2, "topic": "sessions"}},
        });
        let Some(Read::Pushed(push)) = pushed(&mut ordering, SESSION_CHANGED, &changed) else {
            panic!("a newer row is read");
        };
        apply(&mut rows, &ActiveSessions::default(), &push);
        assert_eq!(*rows[0].status(), SessionState::Running);
    }

    #[tokio::test]
    async fn a_stalled_backend_holds_no_other_sessions() {
        let stalling = WebSocketDaemon::asking_none().await.expect("serves");
        let answering = WebSocketDaemon::asking_none().await.expect("serves");
        start_session(&stalling).await;
        let id = start_session(&answering).await;
        let (held, _tap) = tapped(connect(&stalling).await, Flow::Held);

        let mut merge = Merge::new(vec![
            ("stalling".into(), held),
            ("answering".into(), connect(&answering).await),
        ]);
        settle(&mut merge, is_loaded).await;

        let rows = loaded(&merge);
        assert_eq!(
            rows.iter().map(|row| row.key.clone()).collect::<Vec<_>>(),
            vec![key("answering", &id)],
        );
        assert!(!rows[0].last_known);
        assert_eq!(merge.down(), Vec::<BackendId>::new());
    }

    #[tokio::test]
    async fn a_backend_still_dialled_holds_no_other_sessions() {
        let late = WebSocketDaemon::asking_none().await.expect("serves");
        let answering = WebSocketDaemon::asking_none().await.expect("serves");
        let late_id = start_session(&late).await;
        let id = start_session(&answering).await;
        let (arrive, arrived) = oneshot::channel::<Connection>();
        let dial: Dial =
            Box::pin(async move { arrived.await.map_err(|_| anyhow!("the dial was dropped")) });

        let mut merge = Merge::reaching(vec![
            ("late".into(), Reach::Dialling(dial)),
            (
                "answering".into(),
                Reach::Connected(Box::new(connect(&answering).await)),
            ),
        ]);
        settle(&mut merge, is_loaded).await;

        assert_eq!(merge.link(&"late".into()), Some(LinkState::Connecting));
        assert_eq!(
            merge.down(),
            Vec::<BackendId>::new(),
            "a first dial is silent"
        );
        assert!(merge.initialized(&"late".into()).is_none());
        assert_eq!(merge.list_on(&"late".into()), ListState::Loading);
        assert_eq!(
            loaded(&merge)
                .into_iter()
                .map(|row| row.key)
                .collect::<Vec<_>>(),
            vec![key("answering", &id)],
        );
        let unsent = merge
            .request(
                &"late".into(),
                ClientRequest::ListSessions(ListSessionsRequest::default()),
            )
            .await
            .expect_err("no link carries it yet");
        assert_eq!(unsent.to_string(), "the link to late is down");

        assert!(arrive.send(connect(&late).await).is_ok());
        settle(
            &mut merge,
            |merge| matches!(merge.list(), ListState::Loaded(rows) if rows.len() == 2),
        )
        .await;
        assert_eq!(merge.link(&"late".into()), Some(LinkState::Live));
        assert!(merge.initialized(&"late".into()).is_some());
        assert_eq!(
            loaded(&merge)
                .into_iter()
                .map(|row| row.key)
                .collect::<Vec<_>>(),
            vec![key("late", &late_id), key("answering", &id)],
            "the declared order holds whichever backend answered first",
        );
    }

    #[tokio::test]
    async fn a_dial_that_fails_is_a_down_link_with_its_reason() {
        let unreached = || -> Dial { Box::pin(async { Err(anyhow!("nothing answers there")) }) };
        let answering = WebSocketDaemon::asking_none().await.expect("serves");
        let id = start_session(&answering).await;

        let mut merge = Merge::reaching(vec![
            ("unreached".into(), Reach::Dialling(unreached())),
            (
                "answering".into(),
                Reach::Connected(Box::new(connect(&answering).await)),
            ),
        ]);
        settle(&mut merge, |merge| {
            is_loaded(merge) && merge.down() == vec!["unreached".into()]
        })
        .await;
        assert_eq!(
            merge.link(&"unreached".into()),
            Some(LinkState::Down {
                reason: Some("nothing answers there".to_string())
            })
        );
        assert_eq!(
            merge.list_on(&"unreached".into()),
            ListState::Failed("nothing answers there".to_string()),
            "narrowed to it, the list is as failed as it is"
        );
        assert_eq!(
            loaded(&merge)
                .into_iter()
                .map(|row| row.key)
                .collect::<Vec<_>>(),
            vec![key("answering", &id)],
        );

        let mut alone = Merge::reaching(vec![("unreached".into(), Reach::Dialling(unreached()))]);
        settle(&mut alone, |merge| merge.list() != ListState::Loading).await;
        assert_eq!(
            alone.list(),
            ListState::Failed("nothing answers there".to_string())
        );
    }

    #[tokio::test]
    async fn the_list_fails_only_when_every_backend_has() {
        let failing = WebSocketDaemon::asking_none().await.expect("serves");
        let stalling = WebSocketDaemon::asking_none().await.expect("serves");
        let (failing_link, _failing_tap) = tapped(connect(&failing).await, Flow::Cut);
        let (held, stalling_tap) = tapped(connect(&stalling).await, Flow::Held);

        let mut merge = Merge::new(vec![
            ("failing".into(), failing_link),
            ("stalling".into(), held),
        ]);
        settle(&mut merge, |merge| merge.down() == vec!["failing".into()]).await;
        assert_eq!(merge.list(), ListState::Loading);

        stalling_tap.send_replace(Flow::Cut);
        settle(&mut merge, |merge| {
            matches!(merge.list(), ListState::Failed(_))
        })
        .await;
        assert_eq!(
            merge.down(),
            vec![BackendId::from("failing"), "stalling".into()]
        );
    }

    #[tokio::test]
    async fn a_shared_id_goes_to_the_first_declared_backend() {
        let first = WebSocketDaemon::asking_none().await.expect("serves");
        let second = WebSocketDaemon::asking_none().await.expect("serves");
        let id = start_session(&first).await;
        assert_eq!(start_session(&second).await, id, "both daemons mint one id");

        for (order, picked) in [
            (["first", "second"], "first"),
            (["second", "first"], "second"),
        ] {
            let daemon = |name: &str| if name == "first" { &first } else { &second };
            let mut merge = Merge::new(vec![
                (order[0].into(), connect(daemon(order[0])).await),
                (order[1].into(), connect(daemon(order[1])).await),
            ]);
            settle(
                &mut merge,
                |merge| matches!(merge.list(), ListState::Loaded(rows) if rows.len() == 2),
            )
            .await;

            assert_eq!(merge.lookup(&id), Some(key(picked, &id)));
            assert_eq!(
                loaded(&merge)
                    .into_iter()
                    .map(|row| row.key)
                    .collect::<Vec<_>>(),
                vec![key(order[0], &id), key(order[1], &id)],
                "each backend keeps its own row",
            );
        }
    }

    #[tokio::test]
    async fn a_down_link_keeps_its_rows_as_last_known() {
        let staying = WebSocketDaemon::asking_none().await.expect("serves");
        let leaving = WebSocketDaemon::asking_none().await.expect("serves");
        let id = start_session(&staying).await;
        start_session(&leaving).await;

        let (leaving_link, leaving_tap) = tapped(connect(&leaving).await, Flow::Flowing);
        let mut merge = Merge::new(vec![
            ("staying".into(), connect(&staying).await),
            ("leaving".into(), leaving_link),
        ]);
        settle(
            &mut merge,
            |merge| matches!(merge.list(), ListState::Loaded(rows) if rows.len() == 2),
        )
        .await;

        leaving_tap.send_replace(Flow::Cut);
        settle(&mut merge, |merge| merge.down() == vec!["leaving".into()]).await;

        assert!(matches!(
            merge.link(&"leaving".into()),
            Some(LinkState::Down { .. })
        ));
        assert_eq!(merge.link(&"staying".into()), Some(LinkState::Live));
        let rows: Vec<(SessionKey, bool)> = loaded(&merge)
            .into_iter()
            .map(|row| (row.key, row.last_known))
            .collect();
        assert_eq!(
            rows,
            vec![(key("staying", &id), false), (key("leaving", &id), true)],
        );
    }

    #[tokio::test]
    async fn an_unadvertised_capability_is_not_offered() {
        let plain = WebSocketDaemon::asking_none().await.expect("serves");
        let steering = WebSocketDaemon::steering().await.expect("serves");
        let id = start_session(&plain).await;
        let steered = start_session(&steering).await;

        let mut merge = Merge::new(vec![
            ("plain".into(), connect(&plain).await),
            ("steering".into(), connect(&steering).await),
        ]);
        settle(
            &mut merge,
            |merge| matches!(merge.list(), ListState::Loaded(rows) if rows.len() == 2),
        )
        .await;

        let plain_session = key("plain", &id);
        let steering_session = key("steering", &steered);
        assert!(!merge.offers(&plain_session, Capability::Steer));
        assert!(merge.offers(&steering_session, Capability::Steer));
        assert!(merge.offers(&plain_session, Capability::Cancel));
        assert!(!merge.offers(&plain_session, Capability::Fork));
        assert!(
            !merge.offers(&key("nowhere", &id), Capability::Cancel),
            "a backend the merge does not hold offers nothing",
        );
    }

    /// A turn of the stock stub, prompted over a connection of its own and run
    /// to its last record. This daemon keeps no record, so it numbers none: a
    /// session opened mid-turn could not tell a chunk its snapshot holds from a
    /// new one.
    async fn prompt(daemon: &WebSocketDaemon, id: &str) {
        let merge = Merge::new(vec![("prompting".into(), connect(daemon).await)]);
        let prompting = BackendId::from("prompting");
        let ask = |request: ClientRequest| {
            let answered = merge.request(&prompting, request);
            async move {
                answered
                    .await
                    .unwrap_or_else(|error| panic!("the daemon answers; got {error:#}"))
            }
        };
        ask(ClientRequest::Prompt(PromptRequest::text(
            id.to_string(),
            "go".to_string(),
        )))
        .await;
        tokio::time::timeout(SETTLE, async {
            loop {
                let opened = ask(ClientRequest::OpenSession(OpenSessionRequest {
                    session_id: id.to_string(),
                    limit: None,
                }))
                .await;
                let kinds: Vec<&str> = opened["transcript"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|entry| entry["body"]["sessionUpdate"].as_str())
                    .collect();
                let count = |kind: &str| kinds.iter().filter(|held| **held == kind).count();
                if opened["state"] == "idle" && count("_sh.uniji/turn_end") == count("user_message")
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the turn ends");
    }

    /// What the open session's messages say, in order.
    fn said(merge: &Merge) -> Vec<String> {
        match merge.opened() {
            Some((_, Opened::Loaded(transcript))) => transcript
                .entries()
                .iter()
                .filter_map(|entry| entry.body.text())
                .collect(),
            _ => Vec::new(),
        }
    }

    #[tokio::test]
    async fn an_opened_session_is_read_and_followed() {
        let daemon = WebSocketDaemon::asking_none().await.expect("serves");
        let id = start_session(&daemon).await;
        prompt(&daemon, &id).await;
        let turn = ["go", "hello from the stub"];

        let mut merge = Merge::new(vec![("local".into(), connect(&daemon).await)]);
        assert_eq!(merge.opened(), None);
        merge.open(Some(&key("nowhere", &id)));
        assert_eq!(merge.opened(), None, "no backend of the merge holds it");

        merge.open(Some(&key("local", &id)));
        assert_eq!(merge.opened(), Some((key("local", &id), Opened::Loading)));
        settle(&mut merge, |merge| said(merge) == turn).await;

        prompt(&daemon, &id).await;
        settle(&mut merge, |merge| said(merge) == [turn, turn].concat()).await;
        let Some((_, Opened::Loaded(transcript))) = merge.opened() else {
            panic!("the transcript stays loaded");
        };
        let ids: Vec<u64> = transcript.entries().iter().map(|entry| entry.id).collect();
        assert!(
            ids.windows(2).all(|pair| pair[0] < pair[1]),
            "no entry is folded twice: {ids:?}"
        );

        merge.open(None);
        assert_eq!(merge.opened(), None);
    }

    #[tokio::test]
    async fn opening_an_archived_session_reads_it_without_bringing_it_back() {
        let daemon = WebSocketDaemon::asking_none().await.expect("serves");
        let id = start_session(&daemon).await;
        prompt(&daemon, &id).await;
        let mut merge = Merge::new(vec![("local".into(), connect(&daemon).await)]);
        let archive = uniji_protocol::session::ArchiveSessionRequest::new(id.clone());
        merge
            .request(&"local".into(), ClientRequest::Archive(archive))
            .await
            .expect("the daemon archives it");
        let archived = |merge: &Merge| {
            loaded(merge).iter().any(|row| {
                row.key.id == id
                    && (row.info.archived == Some(true) || row.info.uniji.archived_at.is_some())
            })
        };
        settle(&mut merge, |merge| is_loaded(merge) && archived(merge)).await;

        merge.open(Some(&key("local", &id)));
        settle(&mut merge, |merge| {
            said(merge) == ["go", "hello from the stub"]
        })
        .await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(archived(&merge), "{:?}", merge.list());
    }

    #[tokio::test]
    async fn a_session_opened_before_the_list_lands_is_resumed_only_once_listed_unarchived() {
        let daemon = WebSocketDaemon::asking_none().await.expect("serves");
        let kept = start_session(&daemon).await;
        let archived = start_session(&daemon).await;
        let archiving = Merge::new(vec![("archiving".into(), connect(&daemon).await)]);
        let archive = uniji_protocol::session::ArchiveSessionRequest::new(archived.clone());
        archiving
            .request(&"archiving".into(), ClientRequest::Archive(archive))
            .await
            .expect("the daemon archives it");
        let reads_archived = |merge: &Merge| {
            loaded(merge).iter().any(|row| {
                row.key.id == archived
                    && (row.info.archived == Some(true) || row.info.uniji.archived_at.is_some())
            })
        };

        let mut merge = Merge::new(vec![("local".into(), connect(&daemon).await)]);
        merge.open(Some(&key("local", &archived)));
        settle(&mut merge, |merge| {
            is_loaded(merge) && reads_archived(merge)
        })
        .await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(reads_archived(&merge), "{:?}", merge.list());

        merge.open(Some(&key("local", &kept)));
        prompt(&daemon, &kept).await;
        settle(&mut merge, |merge| {
            said(merge) == ["go", "hello from the stub"]
        })
        .await;
    }

    #[tokio::test]
    async fn opening_another_session_replaces_the_open_one() {
        let daemon = WebSocketDaemon::asking_none().await.expect("serves");
        let first = start_session(&daemon).await;
        let second = start_session(&daemon).await;
        prompt(&daemon, &first).await;

        let mut merge = Merge::new(vec![("local".into(), connect(&daemon).await)]);
        merge.open(Some(&key("local", &first)));
        merge.open(Some(&key("local", &second)));
        settle(&mut merge, |merge| {
            matches!(merge.opened(), Some((_, Opened::Loaded(_))))
        })
        .await;
        assert_eq!(
            merge.opened().map(|(session, _)| session),
            Some(key("local", &second))
        );
        assert_eq!(said(&merge), Vec::<String>::new());

        prompt(&daemon, &first).await;
        prompt(&daemon, &second).await;
        // Settled on the whole reply: a count is reached while it still streams.
        // The first session's turn, were it followed, would be folded in ahead of it.
        settle(&mut merge, |merge| {
            said(merge) == ["go", "hello from the stub"]
        })
        .await;
    }

    #[tokio::test]
    async fn a_refused_open_says_why() {
        let daemon = WebSocketDaemon::asking_none().await.expect("serves");
        let mut merge = Merge::new(vec![("local".into(), connect(&daemon).await)]);
        merge.open(Some(&key("local", "no-such-session")));
        settle(&mut merge, |merge| {
            matches!(merge.opened(), Some((_, Opened::Failed(_))))
        })
        .await;
        let Some((_, Opened::Failed(reason))) = merge.opened() else {
            panic!("the open failed");
        };
        assert!(reason.contains("refused to open the session"), "{reason}");
    }

    #[tokio::test]
    async fn a_link_that_goes_down_keeps_the_transcript_and_fails_a_pending_open() {
        let daemon = WebSocketDaemon::asking_none().await.expect("serves");
        let id = start_session(&daemon).await;
        prompt(&daemon, &id).await;
        let turn = ["go", "hello from the stub"];

        let (link, tap) = tapped(connect(&daemon).await, Flow::Flowing);
        let mut merge = Merge::new(vec![("local".into(), link)]);
        merge.open(Some(&key("local", &id)));
        settle(&mut merge, |merge| said(merge) == turn).await;

        tap.send_replace(Flow::Cut);
        settle(&mut merge, |merge| merge.down() == vec!["local".into()]).await;
        assert_eq!(said(&merge), turn, "the transcript is kept as last read");

        merge.open(Some(&key("local", &id)));
        let Some((_, Opened::Failed(reason))) = merge.opened() else {
            panic!("a down link opens nothing");
        };
        assert_eq!(reason, "the link to local is down");

        // Held from the start: a link that flowed once may read the answer before the cut.
        let (held, tap) = tapped(connect(&daemon).await, Flow::Held);
        let mut merge = Merge::new(vec![("local".into(), held)]);
        merge.open(Some(&key("local", &id)));
        assert_eq!(merge.opened(), Some((key("local", &id), Opened::Loading)));
        tap.send_replace(Flow::Cut);
        settle(&mut merge, |merge| {
            matches!(merge.opened(), Some((_, Opened::Failed(_))))
        })
        .await;
    }

    #[tokio::test]
    async fn a_request_is_answered_on_its_own_backend() {
        let asked = WebSocketDaemon::asking_none().await.expect("serves");
        let other = WebSocketDaemon::asking_none().await.expect("serves");
        let (other_link, other_tap) = tapped(connect(&other).await, Flow::Flowing);
        let mut merge = Merge::new(vec![
            ("asked".into(), connect(&asked).await),
            ("other".into(), other_link),
        ]);
        settle(&mut merge, is_loaded).await;

        let new_session = || {
            ClientRequest::NewSession(NewSessionRequest {
                cwd: Some(std::env::temp_dir()),
                ..NewSessionRequest::default()
            })
        };
        let answer = merge
            .request(&"asked".into(), new_session())
            .await
            .unwrap_or_else(|error| panic!("the backend answers; got {error:#}"));
        let id = answer["sessionId"].as_str().expect("a session id");
        assert_eq!(merge.lookup(id), Some(key("asked", id)));

        let refused = merge
            .request(
                &"asked".into(),
                ClientRequest::NewSession(NewSessionRequest {
                    cwd: Some("relative".into()),
                    ..NewSessionRequest::default()
                }),
            )
            .await
            .expect_err("a relative directory is refused");
        assert!(refused.to_string().contains("relative"), "{refused:#}");
        let refusal = refused
            .downcast_ref::<Refusal>()
            .expect("the backend's own refusal");
        assert_eq!(
            refusal.code,
            uniji_protocol::envelope::error_code::INVALID_PARAMS
        );
        assert_eq!(
            refused.to_string(),
            refusal.message,
            "it reads as its message"
        );

        other_tap.send_replace(Flow::Cut);
        settle(&mut merge, |merge| merge.down() == vec!["other".into()]).await;
        let down = merge
            .request(&"other".into(), new_session())
            .await
            .expect_err("a down link sends nothing");
        assert_eq!(down.to_string(), "the link to other is down");
        let nowhere = merge
            .request(&"nowhere".into(), new_session())
            .await
            .expect_err("the merge holds no such backend");
        assert_eq!(nowhere.to_string(), "no server is named nowhere");
    }

    #[tokio::test]
    async fn a_cancel_is_sent_unanswered_and_a_down_link_refuses_it() {
        let daemon = WebSocketDaemon::asking_none().await.expect("serves");
        let id = start_session(&daemon).await;
        let (link, tap) = tapped(connect(&daemon).await, Flow::Flowing);
        let mut merge = Merge::new(vec![("one".into(), link)]);
        settle(&mut merge, is_loaded).await;
        let cancel = || CancelSessionNotification::new(id.clone());

        merge
            .cancel(&"one".into(), cancel())
            .await
            .unwrap_or_else(|error| panic!("an idle session's cancel is not refused: {error:#}"));
        merge
            .cancel(
                &"one".into(),
                CancelSessionNotification::new("no-such-session"),
            )
            .await
            .unwrap_or_else(|error| {
                panic!("an unknown session's cancel is not refused: {error:#}")
            });

        tap.send_replace(Flow::Cut);
        settle(&mut merge, |merge| merge.down() == vec!["one".into()]).await;
        let down = merge
            .cancel(&"one".into(), cancel())
            .await
            .expect_err("a down link sends nothing");
        assert_eq!(down.to_string(), "the link to one is down");
        let nowhere = merge
            .cancel(&"nowhere".into(), cancel())
            .await
            .expect_err("the merge holds no such backend");
        assert_eq!(nowhere.to_string(), "no server is named nowhere");
    }

    #[tokio::test]
    async fn a_dropped_merge_answers_what_waits_on_it() {
        let daemon = WebSocketDaemon::asking_none().await.expect("serves");
        let (link, tap) = tapped(connect(&daemon).await, Flow::Held);
        let merge = Merge::new(vec![("held".into(), link)]);
        let request = || {
            ClientRequest::NewSession(NewSessionRequest {
                cwd: Some(std::env::temp_dir()),
                ..NewSessionRequest::default()
            })
        };
        let waiting = tokio::spawn(merge.request(&"held".into(), request()));
        tokio::time::timeout(SETTLE, async {
            while merge
                .lock()
                .first()
                .is_none_or(|held| held.waiting.is_empty())
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the request was sent");
        let later = merge.request(&"held".into(), request());

        drop(merge);
        let waited = tokio::time::timeout(SETTLE, waiting)
            .await
            .expect("the waiting request resolves")
            .expect("its task ends");
        assert_eq!(
            waited.expect_err("no answer can come").to_string(),
            "the link to held closed before it answered"
        );
        assert_eq!(
            later.await.expect_err("nothing was sent").to_string(),
            "the link to held is down"
        );
        drop(tap);
    }

    fn account(id: &str, provider: &str, observed_at: u64) -> Account {
        serde_json::from_value(serde_json::json!({
            "accountId": id, "provider": provider, "providerName": provider,
            "agents": [provider],
            "login": null, "plan": null, "observedAt": observed_at,
            "report": {"status": "available", "windows": [], "balances": []},
        }))
        .expect("an account decodes")
    }

    fn ids(accounts: &[Account]) -> Vec<(&str, u64)> {
        accounts
            .iter()
            .map(|account| (account.account_id.as_str(), account.observed_at))
            .collect()
    }

    fn reporting(accounts: Option<Value>) -> Backend {
        let mut capabilities = AgentCapabilities::new();
        if let Some(accounts) = accounts {
            capabilities.declare(uniji_protocol::meta::key::ACCOUNTS, accounts);
        }
        let initialized = serde_json::from_value(serde_json::json!({
            "protocolVersion": 2,
            "info": {"name": "uniji-daemon", "version": "0.0.0"},
            "capabilities": capabilities,
            "_meta": {"sh.uniji/initialize": {"profile": "client", "version": "0.1.0"}},
        }))
        .expect("an initialize answer decodes");
        Backend {
            id: "local".into(),
            initialized: Some(initialized),
            listing: Listing::Loaded,
            link: LinkState::Live,
            rows: Vec::new(),
            stale: false,
            accounts: Vec::new(),
            waiting: HashMap::new(),
            option_sets: HashMap::new(),
            open: None,
            active: ActiveSessions::default(),
        }
    }

    #[test]
    fn an_account_update_replaces_the_account_whole_and_a_removal_drops_it() {
        let mut ordering = Ordering {
            accounts: Some(0),
            ..Ordering::default()
        };
        let mut backend = reporting(Some(serde_json::json!({})));
        let mut heard = |method: &str, params: Value| {
            let Some(Read::Account(change)) = pushed(&mut ordering, method, &params) else {
                panic!("{method} is read as an account change");
            };
            backend.account(&change, 0);
            backend
                .accounts
                .iter()
                .map(|held| (held.account.account_id.clone(), held.account.observed_at))
                .collect::<Vec<_>>()
        };
        let mut seq = 0;
        let mut next = |mut params: Value| {
            seq += 1;
            params["_meta"] =
                serde_json::json!({"sh.uniji/seq": {"seq": seq, "topic": "accounts"}});
            params
        };
        let mut update = |account: Account| next(serde_json::json!({ "account": account }));
        let owned = |held: &[(&str, u64)]| {
            held.iter()
                .map(|(id, at)| ((*id).to_string(), *at))
                .collect::<Vec<_>>()
        };

        let first = heard(
            uniji_protocol::notification::ACCOUNT_CHANGED,
            update(account("a", "claude", 1)),
        );
        assert_eq!(first, owned(&[("a", 1)]));
        heard(
            uniji_protocol::notification::ACCOUNT_CHANGED,
            update(account("b", "codex", 1)),
        );
        let replaced = heard(
            uniji_protocol::notification::ACCOUNT_CHANGED,
            update(account("a", "claude", 2)),
        );
        assert_eq!(replaced, owned(&[("a", 2), ("b", 1)]), "it keeps its place");
        let removed = heard(
            uniji_protocol::notification::ACCOUNT_REMOVED,
            serde_json::json!({"accountId": "a",
                "_meta": {"sh.uniji/seq": {"seq": 4, "topic": "accounts"}}}),
        );
        assert_eq!(removed, owned(&[("b", 1)]));
    }

    #[test]
    fn an_account_from_a_backend_that_does_not_advertise_them_is_dropped() {
        let mut backend = reporting(None);
        backend.account(
            &AccountChange::Updated(Box::new(account("a", "claude", 1))),
            0,
        );
        assert!(backend.accounts.is_empty());
        assert_eq!(backend.reads_for_others(), None);

        let usage = reporting(Some(serde_json::json!({"role": "usage"})));
        assert_eq!(usage.reads_for_others(), Some(true));
        let unknown_role = reporting(Some(serde_json::json!({"role": "forecast"})));
        assert_eq!(unknown_role.reads_for_others(), Some(false));
    }

    fn arrived(at: u64, account: Account) -> Heard {
        Heard {
            arrived: at,
            account,
        }
    }

    #[test]
    fn two_readings_of_one_account_keep_the_newer() {
        let older = [
            arrived(0, account("a", "claude", 1)),
            arrived(1, account("b", "codex", 5)),
        ];
        let newer = [
            arrived(2, account("a", "claude", 3)),
            arrived(3, account("b", "codex", 4)),
        ];
        let merged = ledger(&[(false, &older), (false, &newer)]);
        assert_eq!(ids(&merged), [("a", 3), ("b", 5)]);
    }

    #[test]
    fn a_usage_servers_account_yields_to_a_backends_own_for_its_provider() {
        let own = [arrived(2, account("claude:other", "claude", 1))];
        let read_for_others = [
            arrived(0, account("claude:openusage", "claude", 9)),
            arrived(1, account("codex:openusage", "codex", 9)),
        ];
        let merged = ledger(&[(true, &read_for_others), (false, &own)]);
        assert_eq!(ids(&merged), [("codex:openusage", 9), ("claude:other", 1)]);
        assert_eq!(ledger(&[(false, &[])]), []);
    }

    #[test]
    fn accounts_keep_the_order_they_arrived_in_across_backends() {
        let first = [arrived(1, account("late", "claude", 1))];
        let second = [arrived(0, account("early", "codex", 1))];
        let merged = ledger(&[(false, &first), (false, &second)]);
        assert_eq!(ids(&merged), [("early", 1), ("late", 1)]);

        let mut backend = reporting(Some(serde_json::json!({})));
        backend.account(
            &AccountChange::Updated(Box::new(account("a", "claude", 1))),
            4,
        );
        backend.account(
            &AccountChange::Updated(Box::new(account("a", "claude", 2))),
            9,
        );
        assert_eq!(
            backend.accounts[0].arrived, 4,
            "a replaced account keeps its place"
        );
    }

    /// A redial to `daemon` that fails while `flow` is cut, and whose links
    /// are cut with it.
    fn redialling(daemon: &WebSocketDaemon, flow: &watch::Sender<Flow>) -> Redial {
        let address = daemon.address();
        let flow = flow.clone();
        Box::new(move || {
            let address = address.clone();
            let flowing = flow.subscribe();
            Box::pin(async move {
                if *flowing.borrow() == Flow::Cut {
                    bail!("nothing answers at {address}");
                }
                let link = WebSocketLink::connect(&address, None).await?;
                let connection = handshake(link, &Implementation::new("merge-test", "0")).await?;
                Ok(Connection {
                    lines: LineReader::new(Box::new(Tapped {
                        lines: connection.lines,
                        flow: flowing,
                    })),
                    ..connection
                })
            })
        })
    }

    #[tokio::test]
    async fn a_lost_link_is_redialled_and_read_afresh() {
        let daemon = WebSocketDaemon::asking_none().await.expect("serves");
        let first = start_session(&daemon).await;
        let (flow, _) = watch::channel(Flow::Flowing);
        let mut merge = Merge::reaching(vec![(
            "desk".into(),
            Reach::Redialled {
                connected: None,
                redial: redialling(&daemon, &flow),
            },
        )]);
        settle(&mut merge, |merge| {
            merge.link(&"desk".into()) == Some(LinkState::Live)
        })
        .await;
        settle(&mut merge, is_loaded).await;
        merge.open(Some(&key("desk", &first)));
        settle(&mut merge, |merge| {
            matches!(merge.opened(), Some((_, Opened::Loaded(_))))
        })
        .await;

        flow.send_replace(Flow::Cut);
        settle(&mut merge, |merge| {
            matches!(
                merge.link(&"desk".into()),
                Some(LinkState::Reconnecting { .. })
            )
        })
        .await;
        let rows = loaded(&merge);
        assert_eq!(rows.len(), 1);
        assert!(
            rows[0].last_known,
            "a lost link's rows are what was last known"
        );
        assert_eq!(merge.down(), vec![BackendId::from("desk")]);
        assert!(
            matches!(merge.opened(), Some((_, Opened::Loaded(_)))),
            "the open transcript stays as last read"
        );

        let second = start_session(&daemon).await;
        flow.send_replace(Flow::Flowing);
        settle(&mut merge, |merge| {
            matches!(merge.list(), ListState::Loaded(rows) if rows.len() == 2 && !rows[0].last_known)
        })
        .await;
        assert_eq!(merge.link(&"desk".into()), Some(LinkState::Live));
        assert_eq!(
            loaded(&merge)
                .into_iter()
                .map(|row| row.key)
                .collect::<Vec<_>>(),
            vec![key("desk", &second), key("desk", &first)],
            "the list is read again on the new link"
        );
        assert!(matches!(merge.opened(), Some((_, Opened::Loaded(_)))));
    }

    #[tokio::test]
    async fn a_refused_dial_is_not_redialled() {
        let dials = Arc::new(AtomicU64::new(0));
        let counted = Arc::clone(&dials);
        let redial: Redial = Box::new(move || {
            counted.fetch_add(1, Counted::Relaxed);
            Box::pin(async { Err(Refused("the token is refused".to_string()).into()) })
        });
        let mut merge = Merge::reaching(vec![(
            "desk".into(),
            Reach::Redialled {
                connected: None,
                redial,
            },
        )]);
        settle(&mut merge, |merge| merge.list() != ListState::Loading).await;

        assert_eq!(
            merge.link(&"desk".into()),
            Some(LinkState::Down {
                reason: Some("the token is refused".to_string())
            })
        );
        assert_eq!(dials.load(Counted::Relaxed), 1);
    }

    const AT_ONCE: Duration = Duration::from_millis(50);

    /// The server's end of an in-memory link, which lists no session when asked, and
    /// answers nothing for its accounts.
    #[derive(Debug)]
    struct Answering {
        link: mpsc::UnboundedSender<Incoming>,
        asked_accounts: Arc<Mutex<Option<RequestId>>>,
    }

    impl LineSink for Answering {
        fn send_line<'a>(&'a mut self, line: &'a str) -> Sending<'a> {
            if let Ok(Envelope::Request { id, method, .. }) = serde_json::from_str(line) {
                if method == uniji_protocol::method::LIST_ACCOUNTS {
                    *self.asked_accounts.lock().expect("not poisoned") = Some(id);
                    return Box::pin(async { Ok(()) });
                }
                let listed = Envelope::result(
                    id,
                    serde_json::to_value(ListSessionsResponse::new(Vec::new(), 1))
                        .expect("encodes"),
                );
                let _ = self.link.send(Incoming::Line(
                    serde_json::to_string(&listed).expect("encodes"),
                ));
            }
            Box::pin(async { Ok(()) })
        }
    }

    #[derive(Debug)]
    struct Scripted(mpsc::UnboundedReceiver<Incoming>);

    impl LineSource for Scripted {
        fn next_incoming(&mut self) -> Receiving<'_> {
            Box::pin(async move {
                self.0
                    .recv()
                    .await
                    .unwrap_or(Incoming::Closed { reason: None })
            })
        }
    }

    /// The server's end of an in-memory link that answers its first `session/list`
    /// partial, with one row, and any later one whole, with two.
    #[derive(Debug)]
    struct ListingInPart {
        link: mpsc::UnboundedSender<Incoming>,
        rereads: Arc<Mutex<Vec<bool>>>,
    }

    impl LineSink for ListingInPart {
        fn send_line<'a>(&'a mut self, line: &'a str) -> Sending<'a> {
            if let Ok(Envelope::Request { id, method, params }) = serde_json::from_str(line)
                && method == uniji_protocol::method::LIST_SESSIONS
            {
                let asked: ListSessionsRequest =
                    serde_json::from_value(params.unwrap_or_default()).expect("a list request");
                let mut rereads = self.rereads.lock().expect("not poisoned");
                rereads.push(asked.uniji().rereads());
                let row = |id: &str| {
                    let mut row = row("_sh.uniji/asleep");
                    row.id = id.to_string();
                    row
                };
                let answer = if rereads.len() == 1 {
                    ListSessionsResponse::new(vec![row("a")], 1).with_partial(true)
                } else {
                    ListSessionsResponse::new(vec![row("a"), row("b")], 1)
                };
                let listed = Envelope::result(id, serde_json::to_value(answer).expect("encodes"));
                let _ = self.link.send(Incoming::Line(
                    serde_json::to_string(&listed).expect("encodes"),
                ));
            }
            Box::pin(async { Ok(()) })
        }
    }

    /// The server's end of an in-memory link that lists no session and keeps every reply the
    /// client sends it.
    #[derive(Debug)]
    struct Replied {
        link: mpsc::UnboundedSender<Incoming>,
        replies: Arc<Mutex<Vec<Value>>>,
    }

    impl LineSink for Replied {
        fn send_line<'a>(&'a mut self, line: &'a str) -> Sending<'a> {
            match serde_json::from_str(line) {
                Ok(Envelope::Request { id, method, .. })
                    if method == uniji_protocol::method::LIST_SESSIONS =>
                {
                    let listed = Envelope::result(
                        id,
                        serde_json::to_value(ListSessionsResponse::new(Vec::new(), 1))
                            .expect("encodes"),
                    );
                    let _ = self.link.send(Incoming::Line(
                        serde_json::to_string(&listed).expect("encodes"),
                    ));
                }
                Ok(Envelope::Response { .. }) => {
                    let reply = serde_json::from_str(line).expect("json");
                    self.replies.lock().expect("not poisoned").push(reply);
                }
                _ => {}
            }
            Box::pin(async { Ok(()) })
        }
    }

    /// `docs/protocol/permissions.md` § Asking every connection
    #[tokio::test]
    async fn a_withdrawn_question_is_answered_with_acps_dismissal() {
        let (sent, received) = mpsc::unbounded_channel();
        let replies = Arc::new(Mutex::new(Vec::new()));
        let connection = Connection {
            writer: DaemonWriter::new(Box::new(Replied {
                link: sent.clone(),
                replies: Arc::clone(&replies),
            })),
            lines: LineReader::new(Box::new(Scripted(received))),
            initialized: reporting(None).initialized.expect("it answered"),
        };
        let mut merge = Merge::new(vec![("desk".into(), connection)]);
        settle(&mut merge, |merge| merge.list() != ListState::Loading).await;

        for frame in [
            serde_json::json!({"jsonrpc": "2.0", "id": 9, "method": "session/request_permission",
                "params": {"sessionId": "a", "title": "Write", "options": []}}),
            serde_json::json!({"jsonrpc": "2.0", "id": 10, "method": "fs/read_text_file", "params": {}}),
            serde_json::json!({"jsonrpc": "2.0", "method": "$/cancel_request", "params": {"requestId": 9}}),
        ] {
            let _ = sent.send(Incoming::Line(frame.to_string()));
        }
        let answered = || replies.lock().expect("not poisoned").len() == 2;
        tokio::time::timeout(Duration::from_secs(5), async {
            while !answered() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("both requests answered");
        let replies = replies.lock().expect("not poisoned").clone();
        assert_eq!(replies[0]["id"], 10);
        assert_eq!(replies[0]["error"]["code"], -32601);
        assert_eq!(
            replies[1],
            serde_json::json!({"jsonrpc": "2.0", "id": 9, "result": {"outcome": {"outcome": "cancelled"}}})
        );
    }

    /// `docs/protocol/session-setup.md` § Applying a result
    #[tokio::test]
    async fn a_partial_list_is_kept_and_asked_again_whole() {
        let (sent, received) = mpsc::unbounded_channel();
        let rereads = Arc::new(Mutex::new(Vec::new()));
        let connection = Connection {
            writer: DaemonWriter::new(Box::new(ListingInPart {
                link: sent,
                rereads: Arc::clone(&rereads),
            })),
            lines: LineReader::new(Box::new(Scripted(received))),
            initialized: reporting(None).initialized.expect("it answered"),
        };
        let mut merge = Merge::new(vec![("desk".into(), connection)]);

        settle(
            &mut merge,
            |merge| matches!(merge.list(), ListState::Loaded(rows) if rows.len() == 2),
        )
        .await;

        assert_eq!(*rereads.lock().expect("not poisoned"), [false, true]);
    }

    /// A backend that is up or not, whose links a test drops as a stop or as an outage.
    #[derive(Clone, Default)]
    struct Stopping {
        link: Arc<Mutex<Option<mpsc::UnboundedSender<Incoming>>>>,
        up: Arc<std::sync::atomic::AtomicBool>,
        dials: Arc<Mutex<Vec<Instant>>>,
        reports_accounts: bool,
        asked_accounts: Arc<Mutex<Option<RequestId>>>,
    }

    impl Stopping {
        fn up() -> Self {
            let backend = Self::default();
            backend.set_up(true);
            backend
        }

        fn set_up(&self, up: bool) {
            self.up.store(up, Counted::SeqCst);
        }

        fn merge(&self) -> Merge {
            let backend = self.clone();
            let redial: Redial = Box::new(move || {
                let backend = backend.clone();
                Box::pin(async move { backend.dialled() })
            });
            Merge::reaching(vec![(
                "desk".into(),
                Reach::Redialled {
                    connected: None,
                    redial,
                },
            )])
        }

        fn dialled(&self) -> Result<Connection> {
            self.dials
                .lock()
                .expect("not poisoned")
                .push(Instant::now());
            if !self.up.load(Counted::SeqCst) {
                bail!("nothing answers");
            }
            let (sent, received) = mpsc::unbounded_channel();
            *self.link.lock().expect("not poisoned") = Some(sent.clone());
            let reports = self.reports_accounts.then(|| serde_json::json!({}));
            Ok(Connection {
                writer: DaemonWriter::new(Box::new(Answering {
                    link: sent,
                    asked_accounts: Arc::clone(&self.asked_accounts),
                })),
                lines: LineReader::new(Box::new(Scripted(received))),
                initialized: reporting(reports).initialized.expect("it answered"),
            })
        }

        fn send(&self, envelope: &Envelope) {
            let sent = Incoming::Line(serde_json::to_string(envelope).expect("encodes"));
            let link = self.link.lock().expect("not poisoned");
            let _ = link.as_ref().expect("a link is held").send(sent);
        }

        /// Takes the backend down, announced or not.
        fn drop_link(&self, announced: bool) {
            self.set_up(false);
            let link = self.link.lock().expect("not poisoned").take();
            let link = link.expect("a link is held");
            if announced {
                let stopping =
                    r#"{"jsonrpc":"2.0","method":"_sh.uniji/server/stopping","params":{}}"#;
                let _ = link.send(Incoming::Line(stopping.to_string()));
            }
            let _ = link.send(Incoming::Closed { reason: None });
            self.dials.lock().expect("not poisoned").clear();
        }

        fn waits(&self) -> Vec<u128> {
            let dials = self.dials.lock().expect("not poisoned");
            dials
                .windows(2)
                .map(|pair| (pair[1] - pair[0]).as_millis())
                .collect()
        }
    }

    async fn live(merge: &mut Merge) {
        settle(merge, |merge| {
            merge.link(&"desk".into()) == Some(LinkState::Live) && is_loaded(merge)
        })
        .await;
    }

    fn desk(merge: &Merge) -> LinkState {
        merge.link(&"desk".into()).expect("it is held")
    }

    #[tokio::test(start_paused = true)]
    async fn an_announced_loss_says_nothing_for_its_first_second() {
        let backend = Stopping::up();
        let mut merge = backend.merge();
        live(&mut merge).await;

        backend.drop_link(true);
        tokio::time::sleep(Duration::from_millis(900)).await;
        assert_eq!(desk(&merge), LinkState::Restarting { said: false });
        assert_eq!(merge.down(), Vec::<BackendId>::new());

        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(desk(&merge), LinkState::Restarting { said: true });
        assert_eq!(merge.down(), vec![BackendId::from("desk")]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_restart_back_inside_its_first_second_is_never_said() {
        let backend = Stopping::up();
        let mut merge = backend.merge();
        live(&mut merge).await;

        backend.drop_link(true);
        tokio::time::sleep(AT_ONCE).await;
        backend.set_up(true);
        for _ in 0..200 {
            tokio::time::sleep(Duration::from_millis(10)).await;
            assert_eq!(merge.down(), Vec::<BackendId>::new());
        }
        assert_eq!(
            desk(&merge),
            LinkState::Live,
            "and its timer says nothing later"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn an_announced_loss_is_redialled_at_a_flat_interval() {
        let backend = Stopping::up();
        let mut merge = backend.merge();
        live(&mut merge).await;

        backend.drop_link(true);
        tokio::time::sleep(Duration::from_secs(10)).await;
        let waits = backend.waits();
        assert!(waits.len() >= 15, "got {waits:?}");
        assert!(waits.iter().all(|wait| *wait == 500), "got {waits:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn an_announced_loss_reads_as_reconnecting_past_thirty_seconds() {
        let backend = Stopping::up();
        let mut merge = backend.merge();
        live(&mut merge).await;

        backend.drop_link(true);
        tokio::time::sleep(Duration::from_millis(29_900)).await;
        assert_eq!(desk(&merge), LinkState::Restarting { said: true });
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(matches!(desk(&merge), LinkState::Reconnecting { .. }));

        backend.dials.lock().expect("not poisoned").clear();
        tokio::time::sleep(Duration::from_secs(20)).await;
        let waits = backend.waits();
        assert!(waits.iter().any(|wait| *wait > 500), "got {waits:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_dial_that_hangs_does_not_keep_a_restart_said() {
        let backend = Stopping::up();
        let dialled = backend.clone();
        let redial: Redial = Box::new(move || {
            let dialled = dialled.clone();
            Box::pin(async move {
                match dialled.dialled() {
                    Ok(connection) => Ok(connection),
                    Err(_) => std::future::pending().await,
                }
            })
        });
        let mut merge = Merge::reaching(vec![(
            "desk".into(),
            Reach::Redialled {
                connected: None,
                redial,
            },
        )]);
        live(&mut merge).await;

        backend.drop_link(true);
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(desk(&merge), LinkState::Restarting { said: true });
        tokio::time::sleep(Duration::from_secs(29)).await;
        assert!(matches!(desk(&merge), LinkState::Reconnecting { .. }));
    }

    #[tokio::test(start_paused = true)]
    async fn an_unannounced_loss_says_so_at_once_and_backs_off() {
        let backend = Stopping::up();
        let mut merge = backend.merge();
        live(&mut merge).await;

        backend.drop_link(false);
        tokio::time::sleep(AT_ONCE).await;
        assert!(matches!(desk(&merge), LinkState::Reconnecting { .. }));
        assert_eq!(merge.down(), vec![BackendId::from("desk")]);
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(backend.waits(), [500, 1000, 2000]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_loss_after_a_restart_is_a_plain_loss() {
        let backend = Stopping::up();
        let mut merge = backend.merge();
        live(&mut merge).await;
        backend.drop_link(true);
        tokio::time::sleep(AT_ONCE).await;
        backend.set_up(true);
        live(&mut merge).await;

        backend.drop_link(false);
        tokio::time::sleep(AT_ONCE).await;
        assert!(matches!(desk(&merge), LinkState::Reconnecting { .. }));
    }

    #[test]
    fn a_redial_backs_off_to_its_ceiling() {
        let waits: Vec<u128> = [1, 2, 3, 6, 7, 40]
            .into_iter()
            .map(|attempt| backoff(attempt).as_millis())
            .collect();
        assert_eq!(waits, [250, 500, 1000, 8000, 8000, 8000]);
    }

    #[test]
    fn an_account_removed_while_the_link_was_down_is_dropped_by_the_next_list() {
        let mut backend = reporting(Some(serde_json::json!({})));
        for (at, id) in [(0, "kept"), (1, "removed")] {
            backend.account(
                &AccountChange::Updated(Box::new(account(id, "claude", 1))),
                at,
            );
        }
        let initialized = backend.initialized.clone().expect("it answered");

        backend.relinked(initialized);
        backend.listed(&[]);
        assert_eq!(backend.accounts.len(), 2, "what was last known stays drawn");
        let listed = AccountChange::Listed(vec![
            account("new", "codex", 2),
            account("kept", "claude", 2),
        ]);
        backend.account(&listed, 5);
        let held: Vec<(&str, u64)> = backend
            .accounts
            .iter()
            .map(|held| (held.account.account_id.as_str(), held.arrived))
            .collect();
        assert_eq!(
            held,
            [("kept", 0), ("new", 5)],
            "a kept one keeps its place"
        );
    }

    #[test]
    fn a_state_sent_before_the_list_is_answered_moves_its_bound_rows() {
        let asked = Asked {
            sessions: RequestId::Number(1),
            accounts: None,
        };
        let moved = |id: &str, state: &str| {
            Envelope::notification(
                "session/update",
                serde_json::json!({"sessionId": id,
                    "update": {"sessionUpdate": "state_update", "state": state}}),
            )
        };
        let row = |id: &str, status: &str| {
            serde_json::json!({"sessionId": id, "title": id, "cwd": "/work", "_meta": {"sh.uniji/session": {
                "agent": "claude", "createdAt": 1, "lastError": null,
                "capabilities": {}, "promptCapabilities": {}, "state": status,
            }}})
        };
        let mut ordering = Ordering::default();

        for early in [
            moved("ended", "running"),
            moved("ended", "idle"),
            moved("asleep", "running"),
        ] {
            assert!(read_envelope(early, &asked, &mut ordering).is_none());
        }
        let listed = Envelope::result(
            RequestId::Number(1),
            serde_json::to_value(ListSessionsResponse::new(
                [row("ended", "running"), row("asleep", "_sh.uniji/asleep")]
                    .map(|row| serde_json::from_value(row).expect("a row decodes"))
                    .to_vec(),
                1,
            ))
            .expect("encodes"),
        );
        let Some(Read::Listed(ListRead {
            mut rows, newer, ..
        })) = read_envelope(listed, &asked, &mut ordering)
        else {
            panic!("the list is read");
        };
        let mut active = holding_active("ended");
        active.settle(
            uniji_protocol::method::RESUME,
            Some("asleep"),
            Some(&serde_json::json!({})),
        );
        for push in &newer {
            replay(&mut rows, &active, push);
        }

        let statuses: Vec<&SessionState> = rows.iter().map(SessionInfo::status).collect();
        assert_eq!(
            statuses,
            [&SessionState::Idle, &SessionState::Asleep],
            "a turn that ended as the list was read does not run for good"
        );
    }

    const REREAD: RequestId = RequestId::Number(2);

    fn rereading(from: Seq) -> (Asked, Ordering) {
        let asked = Asked {
            sessions: REREAD,
            accounts: None,
        };
        let ordering = Ordering {
            applied: Some(from),
            reread: Reread::Waiting {
                from,
                log: Vec::new(),
            },
            ..Ordering::default()
        };
        (asked, ordering)
    }

    fn deleted(id: &str, at: Seq) -> Envelope {
        Envelope::notification(
            SESSION_DELETED,
            serde_json::json!({"sessionId": id,
                "_meta": {"sh.uniji/seq": {"seq": at, "topic": "sessions"}}}),
        )
    }

    fn relisted(rows: Vec<SessionInfo>, seq: Seq, partial: bool) -> Envelope {
        let answer = ListSessionsResponse::new(rows, seq).with_partial(partial);
        Envelope::result(REREAD, serde_json::to_value(answer).expect("encodes"))
    }

    #[test]
    fn a_push_above_the_reread_applies_again_on_top_of_its_rows() {
        let (asked, mut ordering) = rereading(1);

        assert!(matches!(
            read_envelope(deleted("a", 3), &asked, &mut ordering),
            Some(Read::Pushed(Push::Deleted(_)))
        ));
        let Some(Read::Listed(read)) =
            read_envelope(relisted(Vec::new(), 2, true), &asked, &mut ordering)
        else {
            panic!("the reread is read");
        };

        assert!(matches!(read.newer.as_slice(), [Push::Deleted(id)] if id == "a"));
        assert_eq!(ordering.applied, Some(3));
        assert!(matches!(ordering.reread, Reread::Answered));
    }

    #[test]
    fn a_state_sent_while_rereading_applies_again_on_top_of_its_rows() {
        let (asked, mut ordering) = rereading(1);
        let running = Envelope::notification(
            "session/update",
            serde_json::json!({"sessionId": "s",
                "update": {"sessionUpdate": "state_update", "state": "running"}}),
        );

        assert!(read_envelope(running, &asked, &mut ordering).is_some());
        let Some(Read::Listed(read)) =
            read_envelope(relisted(vec![row("idle")], 4, false), &asked, &mut ordering)
        else {
            panic!("the reread is read");
        };

        assert!(matches!(read.newer.as_slice(), [Push::State(id, _)] if id == "s"));
    }

    #[test]
    fn a_push_before_a_partial_list_applies_on_top_of_the_merged_rows() {
        let asked = Asked {
            sessions: REREAD,
            accounts: None,
        };
        let mut ordering = Ordering::default();

        assert!(read_envelope(deleted("held", 3), &asked, &mut ordering).is_none());
        let Some(Read::Listed(read)) =
            read_envelope(relisted(vec![row("idle")], 2, true), &asked, &mut ordering)
        else {
            panic!("the list is read");
        };

        assert!(matches!(read.newer.as_slice(), [Push::Deleted(id)] if id == "held"));
    }

    #[test]
    fn a_replayed_state_moves_only_a_row_bound_by_then() {
        let mut rows = vec![row("_sh.uniji/asleep")];
        replay(
            &mut rows,
            &holding_active("s"),
            &Push::State("s".into(), TurnState::Running),
        );
        assert_eq!(
            *rows[0].status(),
            SessionState::Asleep,
            "the list unbound it"
        );

        let mut rows = Vec::new();
        replay(
            &mut rows,
            &holding_active("s"),
            &Push::Changed(Box::new(row("idle"))),
        );
        replay(
            &mut rows,
            &holding_active("s"),
            &Push::State("s".into(), TurnState::Running),
        );
        assert_eq!(*rows[0].status(), SessionState::Running, "a push bound it");
    }

    #[test]
    fn a_refused_reread_keeps_the_partial_list_live() {
        let (asked, mut ordering) = rereading(1);
        let refused = Envelope::error(REREAD, RpcError::internal_error("no"));

        assert!(read_envelope(refused, &asked, &mut ordering).is_none());
        assert!(matches!(
            read_envelope(deleted("a", 2), &asked, &mut ordering),
            Some(Read::Pushed(_))
        ));
    }

    #[test]
    fn a_reread_below_the_watermark_is_dropped() {
        let (asked, mut ordering) = rereading(5);

        assert!(
            read_envelope(relisted(vec![row("idle")], 3, false), &asked, &mut ordering).is_none()
        );
        assert_eq!(ordering.applied, Some(5));
    }

    #[test]
    fn a_change_the_list_reflects_is_dropped_and_one_above_it_is_applied() {
        let asked = Asked {
            sessions: RequestId::Number(1),
            accounts: Some(RequestId::Number(3)),
        };
        let mut ordering = Ordering::default();
        let mut read = |envelope| read_envelope(envelope, &asked, &mut ordering);
        let changed = |at: u64| {
            Envelope::notification(
                uniji_protocol::notification::ACCOUNT_CHANGED,
                serde_json::json!({"account": account("a", "claude", at),
                    "_meta": {"sh.uniji/seq": {"seq": at, "topic": "accounts"}}}),
            )
        };

        assert!(read(changed(4)).is_none(), "the list is still to come");
        let listed = Envelope::result(
            RequestId::Number(3),
            serde_json::json!({"accounts": [account("a", "claude", 5)], "seq": 5}),
        );
        assert!(matches!(
            read(listed),
            Some(Read::Account(AccountChange::Listed(accounts))) if accounts.len() == 1
        ));
        assert!(read(changed(5)).is_none());
        assert!(matches!(
            read(changed(6)),
            Some(Read::Account(AccountChange::Updated(_)))
        ));
    }

    #[test]
    fn a_list_that_fails_on_reconnect_drops_what_the_last_link_knew() {
        let asked = Asked {
            sessions: RequestId::Number(1),
            accounts: Some(RequestId::Number(3)),
        };
        let refused = Envelope::error(
            RequestId::Number(3),
            RpcError::method_not_found("_sh.uniji/account/list"),
        );
        let unreadable = Envelope::result(RequestId::Number(3), serde_json::json!({"accounts": 1}));
        for failed in [refused, unreadable] {
            let mut backend = reporting(Some(serde_json::json!({})));
            backend.account(
                &AccountChange::Updated(Box::new(account("removed", "claude", 1))),
                0,
            );
            let initialized = backend.initialized.clone().expect("it answered");
            backend.relinked(initialized);

            let mut ordering = Ordering::default();
            let meta =
                |seq: u64| serde_json::json!({"sh.uniji/seq": {"seq": seq, "topic": "accounts"}});
            let changed = |id: &str, seq: u64| {
                Envelope::notification(
                    uniji_protocol::notification::ACCOUNT_CHANGED,
                    serde_json::json!({"account": account(id, "codex", 2), "_meta": meta(seq)}),
                )
            };
            let gone = Envelope::notification(
                uniji_protocol::notification::ACCOUNT_REMOVED,
                serde_json::json!({"accountId": "brief", "_meta": meta(6)}),
            );
            let early = [changed("early", 4), changed("brief", 5), gone];
            for envelope in early.into_iter().chain([failed, changed("kept", 7)]) {
                if let Some(Read::Account(change)) = read_envelope(envelope, &asked, &mut ordering)
                {
                    backend.account(&change, 1);
                }
            }
            let held: Vec<&str> = backend
                .accounts
                .iter()
                .map(|held| held.account.account_id.as_str())
                .collect();
            assert_eq!(held, ["early", "kept"]);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_list_that_is_never_answered_fails_and_the_reader_goes_on() {
        let backend = Stopping {
            reports_accounts: true,
            ..Stopping::up()
        };
        let mut merge = backend.merge();
        live(&mut merge).await;
        let held = |merge: &Merge| -> Vec<String> {
            let accounts = merge.accounts().expect("it reports accounts");
            accounts.into_iter().map(|held| held.account_id).collect()
        };
        let changed = |id: &str, seq: u64| {
            Envelope::notification(
                uniji_protocol::notification::ACCOUNT_CHANGED,
                serde_json::json!({"account": account(id, "codex", 2),
                    "_meta": {"sh.uniji/seq": {"seq": seq, "topic": "accounts"}}}),
            )
        };

        backend.send(&changed("early", 4));
        tokio::time::sleep(ACCOUNTS_WAIT.mul_f32(0.9)).await;
        assert!(held(&merge).is_empty(), "the list is still to come");
        tokio::time::sleep(ACCOUNTS_WAIT.mul_f32(0.2)).await;
        assert_eq!(held(&merge), ["early"]);
        backend.send(&changed("later", 5));
        tokio::time::sleep(AT_ONCE).await;
        assert_eq!(held(&merge), ["early", "later"]);
        assert_eq!(desk(&merge), LinkState::Live);
    }

    #[tokio::test(start_paused = true)]
    async fn a_list_answered_after_the_wait_changes_nothing() {
        let backend = Stopping {
            reports_accounts: true,
            ..Stopping::up()
        };
        let mut merge = backend.merge();
        live(&mut merge).await;
        tokio::time::sleep(AT_ONCE).await;
        let asked = backend.asked_accounts.lock().expect("not poisoned").take();
        let asked = asked.expect("the accounts were asked for");
        let late = Envelope::result(
            asked,
            serde_json::json!({"accounts": [account("late", "claude", 1)], "seq": 9}),
        );
        let changed = Envelope::notification(
            uniji_protocol::notification::ACCOUNT_CHANGED,
            serde_json::json!({"account": account("told", "codex", 2),
                "_meta": {"sh.uniji/seq": {"seq": 4, "topic": "accounts"}}}),
        );

        backend.send(&late);
        backend.send(&changed);
        tokio::time::advance(ACCOUNTS_WAIT).await;
        tokio::time::sleep(AT_ONCE).await;
        let held = merge.accounts().expect("it reports accounts");
        assert_eq!(ids(&held), [("told", 2)]);
        assert_eq!(desk(&merge), LinkState::Live);
    }

    #[tokio::test(start_paused = true)]
    async fn a_link_that_ends_at_the_deadline_keeps_what_was_known() {
        let backend = Stopping {
            reports_accounts: true,
            ..Stopping::up()
        };
        let mut merge = backend.merge();
        live(&mut merge).await;
        let known = AccountChange::Updated(Box::new(account("known", "claude", 1)));
        merge.lock()[0].account(&known, 0);

        backend.drop_link(false);
        tokio::time::advance(ACCOUNTS_WAIT).await;
        tokio::time::sleep(AT_ONCE).await;
        let held = merge.accounts().expect("it reports accounts");
        assert_eq!(ids(&held), [("known", 1)]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_shutdown_announced_at_the_deadline_keeps_what_was_known() {
        let backend = Stopping {
            reports_accounts: true,
            ..Stopping::up()
        };
        let mut merge = backend.merge();
        live(&mut merge).await;
        let known = AccountChange::Updated(Box::new(account("known", "claude", 1)));
        merge.lock()[0].account(&known, 0);

        backend.drop_link(true);
        tokio::time::advance(ACCOUNTS_WAIT).await;
        tokio::time::sleep(AT_ONCE).await;
        let held = merge.accounts().expect("it reports accounts");
        assert_eq!(ids(&held), [("known", 1)]);
    }

    #[test]
    fn an_account_change_numbered_on_another_topic_changes_nothing() {
        let mut ordering = Ordering {
            accounts: Some(2),
            ..Ordering::default()
        };
        let params = serde_json::json!({"account": account("a", "claude", 1),
            "_meta": {"sh.uniji/seq": {"seq": 90, "topic": "sessions"}}});
        let read = pushed(
            &mut ordering,
            uniji_protocol::notification::ACCOUNT_CHANGED,
            &params,
        );
        assert!(read.is_none());
        assert_eq!(ordering.accounts, Some(2));
    }
}
