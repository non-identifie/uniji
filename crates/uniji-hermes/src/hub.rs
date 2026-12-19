//! The translator's state and verbs: Hermes' sessions as Uniji protocol sessions,
//! over one gateway connection to the dashboard.

mod files;
mod redial;

use self::redial::reconnect;

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;

use anyhow::Result;
use serde_json::{Value, json};
use tokio::sync::{Mutex, broadcast, mpsc, oneshot, watch};
use tokio::time::Instant;
use uniji_protocol::backend::BackendLink;
use uniji_protocol::elicitation::{
    CreateElicitationResponse, ElicitationId, ElicitationRequestedNotification, RaisedMode,
    RespondElicitationRequest,
};
use uniji_protocol::entry::{EntryBody, TranscriptEntry, v2};
use uniji_protocol::entry::{EntryId, TranscriptReplacedNotification};
use uniji_protocol::envelope::RpcError;
use uniji_protocol::event::Event;
use uniji_protocol::file::{FetchFileRequest, UploadFileRequest};
use uniji_protocol::initialize::AdvertisedAgent;
use uniji_protocol::permission::{PermissionRequestedNotification, RespondPermissionRequest};
use uniji_protocol::prompt::{BlobResourceContents, PromptRequestExt, file_path, upload_id};
use uniji_protocol::prompt::{
    CancelSessionNotification, ContentBlock, PromptRequest, PromptResponse, STOP_CANCELLED,
};
use uniji_protocol::push::{
    ClientPresenceNotification, PushEvent, PushRegisterRequest, PushRegisterResponse,
};
use uniji_protocol::sequence::Seq;
use uniji_protocol::session::ListSessionsRequestExt;
use uniji_protocol::session::{
    ArchiveSessionRequest, DeleteSessionRequest, ForkHistory, ForkSessionRequest,
    ListSessionsRequest, ListSessionsResponse, MarkReadRequest, MarkReadResponse,
    NewSessionRequest, NewSessionResponse, OpenSessionRequest, OpenSessionResponse, PageRequest,
    PageResponse, ResumeSessionRequest, ResumeSessionResponse, RewindRequest,
    SessionChangedNotification, SessionDeletedNotification, SessionMark, SetMarkRequest,
    SetSessionTitleRequest, UnarchiveSessionRequest,
};
use uniji_protocol::session_options::SessionConfigOptionValue;
use uniji_protocol::session_options::{
    InitialSessionConfigOption, SessionOptionsRequest, SessionOptionsResponse,
    SetSessionConfigOptionRequest, SetSessionConfigOptionResponse,
};
use uniji_server::asks::AskScope;
use uniji_server::asks::Asks;
use uniji_server::backend::{Emitted, Reply, Withdraw, Withdrawal};
use uniji_server::fold;
use uniji_server::hand_over::{HandOver, HandOvers};
use uniji_server::held::{Upload, Uploads, fetch_answer};
use uniji_server::pipe::{Refused, TooOld, Unreachable};
use uniji_server::questions::Pending;
use uniji_server::sink::{SessionChange, TranscriptSink};
use uniji_server::snapshot::SnapshotHold;
use uniji_server::state::bound_status;
use uniji_server::submissions::Submissions;
use uniji_server::transcript::{
    Origin, Sink, Transcript, config_changed, end_turn, let_go_of_turn,
};
use uniji_server::upload::MAX_UPLOAD;
use uniji_server::upstream_link::UpstreamLinkGauge;

use uuid::Uuid;

use crate::bots;
use crate::clarify::{self, Question};
use crate::commands::{self, Directive};
use crate::gateway::{self, Gateway, GatewayError, GatewayEvent, Inbound};
use crate::list::{self, Standing};
use crate::login::{Login, LoginError, PatchAnswer, PluginAnswer, RouteAnswer};
use crate::options;
use crate::profiles::{self, Profile};
use crate::shared_session::{SharedSession, SignedIn};
use crate::translate;
use crate::version;

const GONE: &[i64] = &[4001, 4007];
/// The gateway's `error.data.reason` for a missing session; the dashboard's own socket names none.
const NOT_FOUND: &str = "not_found";
/// The gateway's refusal of a control whose generation no running turn holds; nothing was delivered.
const STALE: &str = "stale_generation";
/// A `session.mutate` refusal naming fences that moved: the refusal's `data` names the current ones.
const MOVED: &[&str] = &["revision_conflict", STALE];
/// What the gateway's socket answers a method only the dashboard's own socket serves.
const UNKNOWN_METHOD: &str = "unknown_method";
/// Hermes' own title rules: empty, and what `set_session_title` raises (taken, too long).
const TITLE_REFUSED: &[i64] = &[4021, 4022];
/// Hermes' `MAX_TITLE_LENGTH`, counted after it collapses whitespace; the gateway's socket answers
/// a longer title `-32603`. Hermes `persistence/sqlite/conversation/_store/titles.py`
const TITLE_LIMIT: usize = 100;
const STILL_OPEN: i64 = 4023;
/// `config.set`'s refusal of a value its key does not take.
const UNKNOWN_VALUE: i64 = 4002;
const UNPLACED_CAP: usize = 256;
/// The resume key the dashboard's own socket refuses by name, as it refuses any key it does not know.
const DISPLAY_PROJECTION: &str = "display_projection";

const RECENT_ROWS: usize = 8;
const HEADLINE_ROWS: usize = 40;
const LISTED: usize = 200;
fn row_path(id: &str, profile: Option<&str>) -> String {
    match profile {
        Some(profile) => format!("/api/sessions/{id}?profile={}", query_escaped(profile)),
        None => format!("/api/sessions/{id}"),
    }
}

fn profile_scope(profile: Option<&str>) -> String {
    profile.map_or_else(String::new, |profile| {
        format!("&profile={}", query_escaped(profile))
    })
}

/// RFC 3986 § 2.3: every byte outside the unreserved set is percent-encoded.
fn query_escaped(value: &str) -> String {
    value
        .bytes()
        .map(|byte| match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                char::from(byte).to_string()
            }
            _ => format!("%{byte:02X}"),
        })
        .collect()
}

/// How many times a write reads the row again after its revision moved.
const WRITE_ATTEMPTS: usize = 3;

/// `GET /api/sessions` refuses a `limit` above 100.
const DASHBOARD_PAGE: usize = 100;
/// How long staging waits for Hermes to admit a turn it answered `streaming`.
const ADMISSION_WAIT: std::time::Duration = std::time::Duration::from_secs(120);
/// How long a bot's chat goes untouched before its lease is handed back:
const BOT_IDLE: Duration = Duration::from_secs(60);
/// How long letting go of a relayed session waits for a turn it interrupted to end: the gateway
/// may refuse to delete a session whose turn still runs, as `session_busy`.
const SETTLE: Duration = Duration::from_secs(10);
/// How long a dropped socket waits before logging in again, doubling to [`RECONNECT_CAP`].
const RECONNECT_FIRST: Duration = Duration::from_millis(250);
const RECONNECT_CAP: Duration = Duration::from_secs(30);
/// How long a return to the foreground waits on Hermes before dialling again.
const RESUME_PROBE: Duration = Duration::from_secs(3);
/// Hermes' requests raised to clients; every other one is refused.
const RAISED: &[&str] = &["approval", "clarify"];

fn connection_closed() -> RpcError {
    RpcError::unreachable(
        "the Hermes connection that asked has closed; the request is raised again when the session is resumed",
    )
}

/// The dashboard's own rows by id, and the profiles whose rows could not all be read.
#[derive(Default)]
struct DashboardRows {
    rows: HashMap<String, Value>,
    unread: Vec<Option<String>>,
}

/// A session resumed on the gateway. `runtime` is the id every later call
/// names: Hermes answers the stored id with "session not found".
struct Live {
    runtime: String,
    transcript: Mutex<Transcript>,
    turn: Mutex<translate::Turn>,
    /// Prompts Hermes queued behind a running turn, recorded as that turn starts.
    waiting: StdMutex<VecDeque<Waiting>>,
    submits: watch::Sender<Submits>,
    /// The newest stored user row the transcript holds, so a turn's prompt is recorded once.
    last_user_row: StdMutex<u64>,
    admissions: StdMutex<Admissions>,
    /// Its runtime is gone: what is still queued for it is not folded.
    gone: AtomicBool,
    /// Steers not yet recorded: the fold holds events back until each steer's entry is in.
    steers: watch::Sender<usize>,
    /// The stored row each user message was read from or written to, by message id.
    prompt_rows: StdMutex<HashMap<String, u64>>,
    /// A rewind Hermes has not applied yet: it cuts its store only inside a `prompt.submit`.
    cut: StdMutex<Option<Cut>>,
    /// Held from a prompt's first `image.attach_bytes` until Hermes has taken its images:
    /// a turn takes every image staged on the runtime.
    staging: Arc<Mutex<()>>,
    /// Submits answered `streaming` whose turn has not started: each takes the staged images
    /// when Hermes admits it, after the answer.
    unadmitted: watch::Sender<usize>,
    settings: StdMutex<options::Settings>,
    commands: StdMutex<commands::Catalog>,
    /// Held while a command runs and its turn is recorded, so no prompt starts inside that turn.
    commanding: Mutex<()>,
    /// This connection's lease on the runtime, which `session.detach` hands back.
    subscription: StdMutex<Option<String>>,
    touched: StdMutex<Instant>,
    rereads: AtomicUsize,
    read: StdMutex<Option<Read>>,
    fences: Fences,
    /// Held on the gateway's socket rather than the dashboard's own.
    relayed: AtomicBool,
}

/// What the gateway's socket fences a control and a `session.mutate` on.
#[derive(Default)]
struct Fences {
    /// The runtime's `execution_generation`, which the gateway's socket fences each control on.
    generation: StdMutex<Option<u64>>,
    /// The session's `revision`, which the gateway's socket fences each `session.mutate` on.
    revision: StdMutex<Option<u64>>,
}

impl Fences {
    /// Keeps the newest revision a snapshot, `session.info` or a mutation's answer or refusal names.
    fn revised(&self, value: &Value) {
        if let Some(revision) = value["revision"].as_u64() {
            let mut held = locked(&self.revision);
            *held = Some(held.map_or(revision, |held| held.max(revision)));
        }
    }

    /// Keeps the newest generation a snapshot or an event names, whichever arrives first:
    fn fence(&self, value: &Value) {
        self.fence_at(value["execution_generation"].as_u64());
    }

    fn fence_at(&self, generation: Option<u64>) {
        if let Some(generation) = generation {
            let mut held = locked(&self.generation);
            *held = Some(held.map_or(generation, |held| held.max(generation)));
        }
    }

    /// `params` with the generation when one is known; the dashboard's own socket refuses the key.
    fn fenced(&self, mut params: Value) -> Value {
        if let Some(generation) = *locked(&self.generation) {
            params["execution_generation"] = json!(generation);
        }
        params
    }
}

/// The stored rows the transcript was last read from, and where the transcript stood after.
struct Read {
    rows: Vec<Value>,
    entries: usize,
    seq: Seq,
    planned: bool,
}

impl Read {
    fn of(rows: Vec<Value>, transcript: &Transcript, todo_state: &Value) -> Self {
        Self {
            rows,
            entries: transcript.entries().len(),
            seq: transcript.seq(),
            planned: translate::plans(todo_state),
        }
    }

    /// The rows of `messages` the transcript does not show yet, when it shows every other one as a
    /// whole read would: what follows these rows, from a closed turn, with no plan to move. A turn
    /// this client ran since leaves nothing, when it is the one turn those rows add.
    fn unshown<'a>(
        &self,
        transcript: &Transcript,
        prompt_rows: &HashMap<String, u64>,
        messages: &'a [Value],
        todo_state: &Value,
    ) -> Option<&'a [Value]> {
        let tail = messages.strip_prefix(self.rows.as_slice())?;
        if self.planned
            || translate::plans(todo_state)
            || transcript.turn_open()
            || !translate::starts_a_turn(tail)
        {
            return None;
        }
        if transcript.seq() == self.seq {
            return Some(tail);
        }
        let since = transcript.entries().get(self.entries..)?;
        let first = since.first()?;
        let EntryBody::UserMessage(prompt) = &first.body else {
            return None;
        };
        let row = prompt_rows.get(&prompt.message_id.to_string())?;
        let mut opened = tail.iter().filter(|row| translate::opens_turn(row));
        let one_turn = since.iter().all(|entry| entry.turn == first.turn);
        let ran_here = opened
            .next()
            .is_some_and(|opening| opening["row_id"] == *row)
            && opened.next().is_none();
        (one_turn && ran_here).then_some(&[])
    }
}

#[derive(Debug, Clone)]
struct Cut {
    row: u64,
    /// How many prompts it keeps, and what the first one it drops says: a fork finds it there.
    kept: usize,
    dropped: Option<String>,
    /// No prompt is kept, which Hermes asks `confirm_empty_truncate` for.
    everything: bool,
    /// More than one prompt goes, which Hermes asks `confirm_deep_truncate` for.
    deep: bool,
}

impl Cut {
    fn carried_by(&self, submit: &mut Value) {
        submit["truncate_before_row_id"] = json!(self.row);
        submit["confirm_truncate"] = json!(true);
        if self.everything {
            submit["confirm_empty_truncate"] = json!(true);
        }
        if self.deep {
            submit["confirm_deep_truncate"] = json!(true);
        }
    }
}

#[derive(Default)]
struct Submits {
    /// `prompt.submit` calls not yet answered: until then, a turn that starts may be theirs.
    in_flight: usize,
    /// Turns Hermes answered `streaming` whose `message.start` has not yet been heard.
    started: usize,
}

/// One `prompt.submit` in flight. Dropped, it resolves; [`Self::start`] marks it a started turn.
struct Submitting<'a> {
    live: &'a Live,
    started: bool,
}

impl<'a> Submitting<'a> {
    fn new(live: &'a Live) -> Self {
        live.submits.send_modify(|submits| submits.in_flight += 1);
        Self {
            live,
            started: false,
        }
    }

    fn start(mut self) {
        self.started = true;
    }
}

impl Drop for Submitting<'_> {
    fn drop(&mut self) {
        let started = self.started;
        self.live.submits.send_modify(|submits| {
            submits.in_flight = submits.in_flight.saturating_sub(1);
            submits.started += usize::from(started);
        });
    }
}

/// One `session.steer` in flight. Dropped, it lets the session's fold go on.
struct Steering<'a> {
    live: &'a Live,
}

impl<'a> Steering<'a> {
    fn new(live: &'a Live) -> Self {
        live.steers.send_modify(|steers| *steers += 1);
        Self { live }
    }
}

impl Drop for Steering<'_> {
    fn drop(&mut self) {
        self.live
            .steers
            .send_modify(|steers| *steers = steers.saturating_sub(1));
    }
}

/// A bot re-read under way, claimed under the opening lock so an idle release waits it out.
struct Rereading(Held);

impl Rereading {
    fn new(live: Held) -> Self {
        live.rereads.fetch_add(1, Ordering::AcqRel);
        Self(live)
    }
}

impl Drop for Rereading {
    fn drop(&mut self) {
        self.0.rereads.fetch_sub(1, Ordering::AcqRel);
    }
}

/// What the pump hands a held session, folded in arrival order by that session's own task.
enum Work {
    Event(GatewayEvent),
    Request {
        gateway: Arc<Gateway>,
        id: String,
        method: String,
        params: Value,
    },
}

/// Where a runtime's frames go: its stored id, and the queue its session folds.
struct Route {
    id: String,
    queue: mpsc::UnboundedSender<Work>,
}

struct Waiting {
    id: u64,
    /// The gateway's id for the prompt, which its turn's frames carry.
    admission: Option<String>,
    /// What was submitted, which Hermes stores and the turn's start is matched by.
    text: String,
    shown: String,
    /// Links to the prompt's images, held for `_sh.uniji/file/fetch`.
    images: Vec<v2::ContentBlock>,
    /// The paths Hermes staged them under, which its stored row names.
    staged: Vec<String>,
    entry: oneshot::Sender<Result<uniji_protocol::entry::EntryId, RpcError>>,
}

/// What the gateway says of its admitted prompts, which its turn frames name.
#[derive(Default)]
struct Admissions {
    /// The text of each prompt it holds for the session, by admission id.
    pending: HashMap<String, String>,
    /// Prompts recorded by admission before Hermes stored their rows, bound at their turn's end.
    unstored: Vec<Unstored>,
}

struct Unstored {
    entry: uniji_protocol::entry::EntryId,
    text: String,
    staged: Vec<String>,
}

type Held = Arc<Live>;

/// An approval Hermes is waiting on: the connection that asked, the id of its request,
/// and what was raised. Request ids are per connection, so the answer goes back on that one.
struct Asking {
    gateway: Arc<Gateway>,
    request: String,
    asked: PermissionRequestedNotification,
}

/// A clarify Hermes is waiting on, as [`Asking`] is an approval.
struct Questioning {
    gateway: Arc<Gateway>,
    request: String,
    asked: ElicitationRequestedNotification,
    questions: Vec<Question>,
}

/// The translator: one logged-in connection to a Hermes dashboard and the state
/// of every session it serves, answering as a [`uniji_server::backend::Backend`].
pub struct Hub {
    me: Weak<Hub>,
    person_titles: uniji_server::title::PersonTitles,
    login: Login,
    dashboard: SignedIn,
    /// The push plugin's version, while its dashboard routes answer.
    companion: StdMutex<Option<String>>,
    /// The dashboard's default directory, while its `/api/fs` routes answer.
    root: StdMutex<Option<PathBuf>>,
    /// Each session's links found live, given back when its transcript is folded again.
    kept_links: StdMutex<HashMap<String, Vec<uniji_server::file_links::Linked>>>,
    link: Mutex<Option<Arc<Gateway>>>,
    pub(crate) upstream: UpstreamLinkGauge,
    /// One per stored id, so a slow resume holds up no other session.
    opening: StdMutex<HashMap<String, Arc<Mutex<()>>>>,
    sessions: Mutex<HashMap<String, Held>>,
    hand_overs: HandOvers,
    pub(crate) submissions: Submissions<Withdraw>,
    /// Numbers each prompt Hermes queued.
    queued: AtomicU64,
    /// A client may still show a session held once before, so holding it again replaces it.
    held_before: StdMutex<HashSet<String>>,
    /// Sessions a dropped socket let go of, re-read by their clients once a new one is open.
    let_go: StdMutex<HashSet<String>>,
    runtimes: StdMutex<HashMap<String, Route>>,
    rows: StdMutex<HashMap<String, Value>>,
    roster: StdMutex<Vec<Profile>>,
    avatar_stamps: StdMutex<HashMap<String, String>>,
    described_models: bots::DescribedModels,
    /// Sessions created here that `session.list` omits until their first prompt writes a row.
    drafts: StdMutex<HashMap<String, Value>>,
    asks: Asks<Asking, v2::RequestPermissionOutcome>,
    questions: Asks<Questioning, CreateElicitationResponse>,
    /// Events for a runtime not yet registered: they beat the resume reply to the pump.
    unplaced: StdMutex<VecDeque<GatewayEvent>>,
    refreshing: AtomicBool,
    stale: AtomicBool,
    list_seq: AtomicU64,
    /// Hermes raises a clarify again under its own request id on resume, so
    /// each raise gets an id of its own and an answer to the old one is refused.
    elicitations_raised: AtomicU64,
    events: broadcast::Sender<Emitted>,
    bot_idle: StdMutex<Duration>,
    /// Uploads, and the images prompts carried, which their `user_message` links.
    uploads: StdMutex<Uploads>,
}

impl Live {
    /// Marks a turn running, answering whether one already was, between slash commands.
    async fn mark_running(&self) -> bool {
        let _commanding = self.commanding.lock().await;
        std::mem::replace(&mut self.transcript.lock().await.running, true)
    }

    fn touch(&self) {
        *locked(&self.touched) = Instant::now();
    }

    fn idle_for(&self) -> Duration {
        locked(&self.touched).elapsed()
    }

    fn subscribed(&self, snapshot: &Value) {
        if let Some(subscription) = snapshot["subscription_id"].as_str() {
            *locked(&self.subscription) = Some(subscription.to_string());
        }
        if relayed(snapshot) {
            self.relayed.store(true, Ordering::Release);
        }
        self.fences.fence(snapshot);
        self.fences.revised(snapshot);
    }

    fn relayed(&self) -> bool {
        self.relayed.load(Ordering::Acquire)
    }

    /// Anything a detach would lose: a turn, a prompt on its way, a steer, a queued prompt, or a
    /// rewind the next prompt has yet to carry.
    async fn busy(&self) -> bool {
        !self.holding().await.is_empty()
    }

    /// What keeps the session busy, by name, for the log of a release.
    async fn holding(&self) -> Vec<&'static str> {
        let mut held = Vec::new();
        {
            let submits = self.submits.borrow();
            if submits.in_flight > 0 {
                held.push("submit in flight");
            }
            if submits.started > 0 {
                held.push("submit awaiting its start");
            }
        }
        if *self.unadmitted.borrow() > 0 {
            held.push("prompt not admitted");
        }
        if *self.steers.borrow() > 0 {
            held.push("steer");
        }
        if !locked_queue(&self.waiting).is_empty() {
            held.push("waiting prompt");
        }
        if locked(&self.cut).is_some() {
            held.push("cut");
        }
        if self.rereads.load(Ordering::Acquire) > 0 {
            held.push("reread");
        }
        if self.transcript.lock().await.running {
            held.push("turn running");
        }
        held
    }

    fn remember_row(&self, entry: EntryId, row: u64) {
        locked(&self.prompt_rows).insert(fold::minted_message_id(entry), row);
    }

    /// Hermes answers a cut submit with the rows its kept prompts now live in, oldest first.
    async fn rebind(&self, survivors: &[Value]) {
        let kept: Vec<String> = self
            .transcript
            .lock()
            .await
            .entries()
            .iter()
            .filter_map(|entry| match &entry.body {
                EntryBody::UserMessage(message) => Some(message.message_id.to_string()),
                _ => None,
            })
            .collect();
        let mut rows = locked(&self.prompt_rows);
        rows.clear();
        if kept.len() != survivors.len() {
            return;
        }
        for (message, row) in kept.into_iter().zip(survivors) {
            if let Some(row) = row.as_u64() {
                rows.insert(message, row);
            }
        }
    }
}

/// The prompts a person sent among the gateway's pending admissions, by admission id.
fn pending_prompts(pending: &[Value]) -> HashMap<String, String> {
    pending
        .iter()
        .filter(|row| row["automation"] != true && row["display_kind"].is_null())
        .filter_map(|row| {
            let text = row["text"]
                .as_str()
                .filter(|text| !text.trim().is_empty())?;
            Some((row["admission_id"].as_str()?.to_string(), text.to_string()))
        })
        .collect()
}

fn reraise(gateway: &Arc<Gateway>, open_requests: &[Value], queue: &mpsc::UnboundedSender<Work>) {
    for request in open_requests {
        let Some(request_id) = request["id"].as_str() else {
            continue;
        };
        let method = request["method"].as_str().unwrap_or_default();
        if RAISED.contains(&method) {
            let _ = queue.send(Work::Request {
                gateway: Arc::clone(gateway),
                id: request_id.to_string(),
                method: method.to_string(),
                params: request["params"].clone(),
            });
        } else {
            gateway.refuse(request_id);
        }
    }
}

/// The waiting prompt the gateway admitted as `admission`.
fn admitted_prompt(live: &Live, admission: &str) -> Option<Waiting> {
    let mut waiting = locked_queue(&live.waiting);
    let at = waiting
        .iter()
        .position(|queued| queued.admission.as_deref() == Some(admission))?;
    waiting.remove(at)
}

/// Those of `queued` still waiting: one may have started, and others queued, since it was read.
fn take_queued(waiting: &mut VecDeque<Waiting>, queued: &[u64]) -> Vec<Waiting> {
    let (taken, kept) = std::mem::take(waiting)
        .into_iter()
        .partition(|prompt| queued.contains(&prompt.id));
    *waiting = kept;
    Vec::from(taken)
}

fn locked_queue(mutex: &StdMutex<VecDeque<Waiting>>) -> MutexGuard<'_, VecDeque<Waiting>> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn locked<T>(mutex: &StdMutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The running `terminal` call an approval asks about: Hermes names no call on the request,
/// and asks while that call runs, titled by its command.
async fn running_command<S: TranscriptSink>(sink: &S, command: &str) -> Option<String> {
    sink.find_held(|entry| match &entry.body {
        EntryBody::ToolCallUpdate(call) => {
            let held = serde_json::to_value(call).ok()?;
            (held["name"] == "terminal"
                && held["status"] == "in_progress"
                && held["title"] == command)
                .then(|| call.tool_call_id.to_string())
        }
        _ => None,
    })
    .await
}

/// Hermes' choice as the option a person is offered; its id is the choice itself.
fn option(choice: &str) -> Option<v2::PermissionOption> {
    let (name, kind) = match choice {
        "once" => ("Allow once", v2::PermissionOptionKind::AllowOnce),
        "session" => (
            "Allow for this session",
            v2::PermissionOptionKind::AllowAlways,
        ),
        "always" => ("Always allow", v2::PermissionOptionKind::AllowAlways),
        "deny" => ("Deny", v2::PermissionOptionKind::RejectOnce),
        _ => return None,
    };
    Some(v2::PermissionOption::new(choice, name, kind))
}

/// `.` and `..` resolved without touching the disk, as Hermes' `os.path.abspath` does.
fn lexical(path: &Path) -> PathBuf {
    let mut resolved = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                resolved.pop();
            }
            other => resolved.push(other),
        }
    }
    resolved
}

/// What the store says prompted a turn this translator did not start.
enum Stored {
    Prompt {
        text: String,
        row: u64,
    },
    /// No new prompt row: Hermes started the turn itself, so no queued prompt is its.
    Synthetic,
    /// The store could not be read: the turn is shown without its prompt, and no queued prompt is its.
    Unread,
}

/// What `session.resume` returned of a session's past; a created session has none.
#[derive(Clone, Copy)]
struct History<'a> {
    messages: &'a [Value],
    todo_state: &'a Value,
    running: bool,
    info: &'a Value,
}

impl History<'_> {
    const EMPTY: History<'static> = History {
        messages: &[],
        todo_state: &Value::Null,
        running: false,
        info: &Value::Null,
    };
}

fn newest_user_row(messages: &[Value]) -> u64 {
    messages
        .iter()
        .filter(|row| row["role"] == "user")
        .filter_map(|row| row["row_id"].as_u64())
        .max()
        .unwrap_or_default()
}

/// A stored row a person sent as a prompt: Hermes gives every synthetic turn, steer and
/// still-queued prompt a `display_kind` or a `_queued_prompt` mark.
fn prompt_text(row: &Value) -> Option<String> {
    let metadata = match &row["display_metadata"] {
        Value::String(text) => serde_json::from_str(text).unwrap_or(Value::Null),
        other => other.clone(),
    };
    let prompt = row["role"] == "user"
        && row["active"] != 0
        && row["display_kind"].is_null()
        && metadata["_queued_prompt"].is_null();
    prompt
        .then(|| row["content"].as_str())
        .flatten()
        .filter(|text| !text.trim().is_empty())
        .map(ToString::to_string)
}

/// A stored user row's text. Hermes writes the submitted text at once, then rewrites an image
/// prompt's row during its turn as the caption, an `@image:<path>` line per image and a
/// `[screenshot]` line per native image part (Read: `tui_gateway/session_workdir.py`,
/// `session_history.py`), so a turn may start on either form.
struct StoredPrompt<'a>(&'a str);

impl StoredPrompt<'_> {
    /// Whether this row is the prompt submitted as `text` with images staged at `staged`. Before
    /// the rewrite only the caption tells two prompts apart.
    fn is(&self, text: &str, staged: &[String]) -> bool {
        if self.0.trim() == text.trim() {
            return true;
        }
        if staged.is_empty() {
            return false;
        }
        let mut lines: Vec<&str> = self.0.lines().collect();
        while lines
            .last()
            .is_some_and(|line| line.trim() == "[screenshot]")
        {
            lines.pop();
        }
        let Some(caption) = lines.len().checked_sub(staged.len()) else {
            return false;
        };
        let images: Vec<&str> = lines[caption..]
            .iter()
            .filter_map(|line| line.trim().strip_prefix("@image:"))
            .map(|path| path.trim_matches(['`', '"', '\'']))
            .collect();
        images.len() == staged.len()
            && staged.iter().all(|path| images.contains(&path.as_str()))
            && lines[..caption].join("\n").trim() == text.trim()
    }
}

/// A user message in a transcript: where it sits, and what names and says it.
struct Prompt {
    index: usize,
    message_id: String,
    text: Option<String>,
}

fn prompts(entries: &[TranscriptEntry]) -> Vec<Prompt> {
    entries
        .iter()
        .enumerate()
        .filter_map(|(index, entry)| match &entry.body {
            EntryBody::UserMessage(message) => Some(Prompt {
                index,
                message_id: message.message_id.to_string(),
                text: entry.body.text(),
            }),
            _ => None,
        })
        .collect()
}

/// `prompt.submit`, after staging the prompt's images; staging stays held until Hermes has
/// taken them.
/// Why a prompt did not reach a turn.
enum Unsubmitted {
    Gateway(GatewayError),
    /// A cancel came before the submit.
    Withdrawn(RpcError),
}

async fn submit_staged(
    gateway: &Gateway,
    live: &Held,
    prompt: &[ContentBlock],
    submit: Value,
    hand_over: Option<&HandOver<'_>>,
) -> Result<(Value, Vec<String>), Unsubmitted> {
    let staging = Arc::clone(&live.staging).lock_owned().await;
    let images = prompt
        .iter()
        .any(|block| matches!(block, ContentBlock::Image(_)));
    if images {
        admitted(live).await;
    }
    let answered = match attach_images(gateway, &live.runtime, prompt).await {
        Ok(staged) => {
            let answered = match hand_over.map_or(Ok(()), HandOver::send) {
                Ok(()) => gateway
                    .call("prompt.submit", submit)
                    .await
                    .map_err(Unsubmitted::Gateway),
                Err(withdrawn) => Err(Unsubmitted::Withdrawn(withdrawn)),
            };
            if answered.is_err() {
                detach_images(gateway, &live.runtime, &staged).await;
            }
            answered.map(|answer| (answer, staged))
        }
        Err(error) => Err(Unsubmitted::Gateway(error)),
    };
    let streaming = matches!(&answered, Ok((answer, _)) if answer["status"] == "streaming");
    if streaming {
        live.unadmitted.send_modify(|unadmitted| *unadmitted += 1);
    }
    if streaming && images {
        let live = Arc::clone(live);
        tokio::spawn(async move {
            admitted(&live).await;
            drop(staging);
        });
    }
    answered
}

/// Stages each image block for the runtime's next `prompt.submit`, which takes them all;
/// on a refusal, what was already staged is detached. Answers the staged paths.
async fn attach_images(
    gateway: &Gateway,
    runtime: &str,
    prompt: &[ContentBlock],
) -> Result<Vec<String>, GatewayError> {
    let mut staged = Vec::new();
    for block in prompt {
        let ContentBlock::Image(image) = block else {
            continue;
        };
        let mut attach = json!({"session_id": runtime, "content_base64": image.data});
        // Hermes takes `ext` over the bytes' own magic, so only a known type is named.
        let ext = uniji_server::upload::extension_for(image.mime_type.as_ref());
        if ext != "bin" {
            attach["ext"] = json!(ext);
        }
        match gateway.call("image.attach_bytes", attach).await {
            Ok(answer) => staged.extend(answer["path"].as_str().map(str::to_string)),
            Err(error) => {
                detach_images(gateway, runtime, &staged).await;
                return Err(error);
            }
        }
    }
    Ok(staged)
}

/// Until every turn Hermes answered `streaming` has started, or [`ADMISSION_WAIT`].
async fn admitted(live: &Live) {
    let mut unadmitted = live.unadmitted.subscribe();
    let _ = tokio::time::timeout(ADMISSION_WAIT, unadmitted.wait_for(|count| *count == 0)).await;
}

async fn detach_images(gateway: &Gateway, runtime: &str, staged: &[String]) {
    for path in staged {
        let _ = gateway
            .call("image.detach", json!({"session_id": runtime, "path": path}))
            .await;
    }
}

/// An upload a prompt links, copied out of the store for `file.attach`.
struct File {
    id: String,
    name: String,
    data_url: String,
}

/// Stages each file in the runtime's workspace, answering the `@file:` refs Hermes expands at
/// the turn. A staged file has no detach, so a refusal leaves those already written.
async fn attach_files(
    gateway: &Gateway,
    runtime: &str,
    files: &[File],
) -> Result<Vec<String>, GatewayError> {
    let mut refs = Vec::with_capacity(files.len());
    for file in files {
        let attach = json!({"session_id": runtime, "data_url": file.data_url, "name": file.name});
        let answer = gateway.call("file.attach", attach).await?;
        let Some(reference) = answer["ref_text"].as_str() else {
            return Err(GatewayError::Rpc {
                code: 5028,
                message: format!("Hermes attached {} without a reference", file.name),
                reason: None,
                data: Box::default(),
            });
        };
        refs.push(reference.to_string());
    }
    Ok(refs)
}

/// The refs, one per line, then the text, as Hermes Desktop composes them.
fn with_refs(refs: &[String], text: &str) -> String {
    let refs = refs.join("\n");
    match (refs.is_empty(), text.is_empty()) {
        (true, _) => text.to_string(),
        (false, true) => refs,
        (false, false) => format!("{refs}\n\n{text}"),
    }
}

/// `model.options`, layered over a named runtime's live provider; a catalogue Hermes
/// cannot read leaves the model select at the session's own model.
/// `explicit_only` leaves out providers Hermes seeded itself
/// § Session options).
async fn catalogue(gateway: &Gateway, mut params: Value) -> Value {
    params["explicit_only"] = Value::Bool(true);
    match gateway.call("model.options", params).await {
        Ok(catalogue) => catalogue,
        Err(error) => {
            tracing::warn!("reading Hermes' model catalogue: {error}");
            Value::Null
        }
    }
}

async fn command_catalog(gateway: &Gateway, params: Value) -> Option<commands::Catalog> {
    match gateway.call("commands.catalog", params).await {
        Ok(catalog) => Some(commands::Catalog::read(&catalog)),
        Err(error) => {
            tracing::warn!("reading Hermes' command catalog: {error}");
            None
        }
    }
}

fn accepted(entry: EntryId) -> Reply {
    serde_json::to_value(PromptResponse::new(fold::minted_message_id(entry)))
        .map_err(|error| RpcError::internal_error(error.to_string()))
}

/// Outside the protocol's method set: installing a push
/// companion.
pub const PUSH_INSTALL: &str = "_sh.uniji/push/install";
/// The capability that declares [`PUSH_INSTALL`] and its source.
pub const PUSH_INSTALL_KEY: &str = "sh.uniji/pushInstall";
/// Where a host installs the push plugin from.
pub const PUSH_SOURCE: &str = "non-identifie/uniji-hermes/plugin";
/// The plugin's id in its `plugin.yaml`.
const PUSH_PLUGIN: &str = "uniji";

/// A snapshot from the gateway's own socket, which names the runtime's generation; the
/// dashboard's socket names none.
fn relayed(snapshot: &Value) -> bool {
    snapshot.get("execution_generation").is_some()
}

fn gone(code: i64, reason: Option<&str>) -> bool {
    GONE.contains(&code) && reason.is_none_or(|reason| reason == NOT_FOUND)
}

/// A rewind whose target Hermes no longer holds names that row in `data.field`.
fn rewind_refusal(session_id: &str, error: GatewayError) -> RpcError {
    match error {
        GatewayError::Rpc { data, .. } if data["field"] == "target_message_id" => {
            RpcError::no_fork_point(
                data["detail"]
                    .as_str()
                    .unwrap_or("Hermes no longer holds the prompt this rewind cuts before"),
                None,
            )
        }
        error => refusal(session_id, error),
    }
}

/// Waits, for at most [`SETTLE`], for an interrupted turn to end.
async fn settled(live: &Live) {
    let _ = tokio::time::timeout(SETTLE, async {
        while live.transcript.lock().await.running {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
}

/// `session.close` on the dashboard's socket; the gateway's serves none, and hands a runtime
/// back by `session.detach`.
async fn let_go_of(gateway: &Gateway, runtime: &str, relayed: bool, subscription: Option<&str>) {
    let _ = match (relayed, subscription) {
        (false, _) => {
            gateway
                .call("session.close", json!({"session_id": runtime}))
                .await
        }
        (true, Some(subscription)) => {
            gateway
                .call(
                    "session.detach",
                    json!({"session_id": runtime, "subscription_id": subscription}),
                )
                .await
        }
        (true, None) => return,
    };
}

fn refusal(session_id: &str, error: GatewayError) -> RpcError {
    match error {
        GatewayError::Rpc { code, reason, .. } if gone(code, reason.as_deref()) => {
            RpcError::unknown_session(session_id)
        }
        error => gateway_failure(&error),
    }
}

/// A request Hermes never answered may have been taken: the protocol specification's *Steering* page
fn steer_failure(session_id: &str, error: GatewayError) -> RpcError {
    match error {
        error @ (GatewayError::Closed | GatewayError::Unreachable(_)) => {
            RpcError::unanswered(error.to_string())
        }
        error => refusal(session_id, error),
    }
}

/// Hermes' own clone deadline (`plugins.clone_timeout_seconds`, 300 by default), with room to
/// enable and load the plugin after it.
const INSTALL_TIMEOUT: Duration = Duration::from_secs(360);

/// One profile's install, or the enable of a plugin it already holds.
async fn install_in(gateway: &Gateway, profile: &Profile) -> Result<(), RpcError> {
    let scoped = |mut params: Value| {
        if let Some(name) = profile.param() {
            params["profile"] = json!(name);
        }
        params
    };
    let install = scoped(json!({"action": "install", "repo": PUSH_SOURCE, "enable": true}));
    let answer = match gateway
        .call_within("plugins.manage", install, INSTALL_TIMEOUT)
        .await
    {
        Err(GatewayError::Rpc {
            reason: Some(reason),
            ..
        }) if reason == "exists" => {
            let enable = scoped(json!({"action": "toggle", "name": PUSH_PLUGIN, "enable": true}));
            gateway
                .call_within("plugins.manage", enable, INSTALL_TIMEOUT)
                .await
        }
        answer => answer,
    };
    let in_profile = |why: &str| match profile.param() {
        Some(_) => format!("{} ({}): {why}", profile.label, profile.name),
        None => why.to_string(),
    };
    let answer = answer.map_err(|error| match &error {
        GatewayError::Rpc { message, .. } => {
            let why = in_profile(message);
            RpcError::agent_failed(&why, Some(&why))
        }
        _ => gateway_failure(&error),
    })?;
    if answer["restart_required"] == true {
        let why = in_profile("Hermes installed the Uniji plugin, but needs a restart to load it");
        return Err(RpcError::agent_failed(&why, Some(&why)));
    }
    Ok(())
}

/// Hermes answering with a failure is `agentFailed`; anything else left no answer to read.
fn gateway_failure(error: &GatewayError) -> RpcError {
    match error {
        GatewayError::Rpc { message, .. } => RpcError::agent_failed(message, Some(message)),
        error => RpcError::unreachable(error.to_string()),
    }
}

#[derive(Debug, thiserror::Error)]
enum Opening {
    #[error(transparent)]
    Login(LoginError),
    #[error(transparent)]
    TooOld(TooOld),
    #[error(transparent)]
    Gateway(GatewayError),
}

impl Opening {
    /// Carries the failure plane up as the marker `uniji_server::pipe::OpenError` reads.
    fn classed(self) -> anyhow::Error {
        let reason = self.to_string();
        match self {
            Self::Login(LoginError::Refused) | Self::Gateway(GatewayError::Refused(_)) => {
                Refused(reason).into()
            }
            Self::Login(LoginError::Unreachable(_))
            | Self::Gateway(GatewayError::Unreachable(_)) => Unreachable(reason).into(),
            Self::TooOld(too_old) => too_old.into(),
            _ => anyhow::anyhow!(reason),
        }
    }
}

impl std::fmt::Debug for Hub {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Hub")
            .field("login", &self.login)
            .finish_non_exhaustive()
    }
}

impl Hub {
    /// Logs in once, so a wrong password or a dead dashboard fails here.
    ///
    /// # Errors
    ///
    /// When the login is refused, the dashboard does not answer, or its Hermes is too old.
    pub async fn connect(login: Login) -> Result<Arc<Self>> {
        Self::connect_through(login, None).await
    }

    /// [`Self::connect`], logging in through `session` with the other translators sharing it.
    ///
    /// # Errors
    ///
    /// As [`Self::connect`].
    pub async fn connect_sharing(login: Login, session: SharedSession) -> Result<Arc<Self>> {
        Self::connect_through(login, Some(session)).await
    }

    async fn connect_through(login: Login, shared: Option<SharedSession>) -> Result<Arc<Self>> {
        let hub = Arc::new_cyclic(|me| Self {
            me: me.clone(),
            person_titles: uniji_server::title::PersonTitles::default(),
            login,
            dashboard: SignedIn::through(shared),
            companion: StdMutex::new(None),
            root: StdMutex::new(None),
            kept_links: StdMutex::new(HashMap::new()),
            link: Mutex::new(None),
            upstream: UpstreamLinkGauge::default(),
            opening: StdMutex::new(HashMap::new()),
            sessions: Mutex::new(HashMap::new()),
            hand_overs: HandOvers::default(),
            submissions: Submissions::remembering(),
            queued: AtomicU64::new(0),
            held_before: StdMutex::new(HashSet::new()),
            let_go: StdMutex::new(HashSet::new()),
            runtimes: StdMutex::new(HashMap::new()),
            rows: StdMutex::new(HashMap::new()),
            roster: StdMutex::new(vec![profiles::fallback()]),
            avatar_stamps: StdMutex::new(HashMap::new()),
            described_models: bots::DescribedModels::default(),
            drafts: StdMutex::new(HashMap::new()),
            asks: Asks::default(),
            questions: Asks::default(),
            unplaced: StdMutex::new(VecDeque::new()),
            refreshing: AtomicBool::new(false),
            stale: AtomicBool::new(false),
            list_seq: AtomicU64::new(0),
            elicitations_raised: AtomicU64::new(0),
            events: broadcast::channel(uniji_server::serve::EVENT_BACKLOG).0,
            bot_idle: StdMutex::new(BOT_IDLE),
            uploads: StdMutex::new(Uploads::default()),
        });
        hub.open_gateway().await.map_err(Opening::classed)?;
        hub.read_companion().await;
        hub.read_default_cwd().await;
        Ok(hub)
    }

    /// Shortens how long a bot's chat may sit idle before its runtime is released.
    #[cfg(any(test, feature = "testing"))]
    pub fn set_bot_idle(&self, bound: Duration) {
        *locked(&self.bot_idle) = bound;
    }

    /// Every event the hub emits, from the moment of the call.
    pub fn events(&self) -> broadcast::Receiver<Emitted> {
        self.events.subscribe()
    }

    async fn gateway(&self) -> Result<Arc<Gateway>, RpcError> {
        self.open_gateway()
            .await
            .map_err(|error| RpcError::unreachable(error.to_string()))
    }

    async fn open_gateway(&self) -> Result<Arc<Gateway>, Opening> {
        let mut link = self.link.lock().await;
        if let Some(gateway) = link.as_ref().filter(|gateway| gateway.is_open()) {
            return Ok(Arc::clone(gateway));
        }
        // A call can see the socket closed before its pump does, whose `dropped` then finds
        // the link replaced and recovers nothing: recovery is this caller's.
        let recovering = link.take().is_some();
        if recovering {
            self.release_sessions().await;
        }
        let opened = self.dial().await;
        match &opened {
            Ok((gateway, _)) => {
                *link = Some(Arc::clone(gateway));
                self.upstream.live();
                self.replace_let_go().await;
            }
            Err(error) if recovering => {
                self.upstream
                    .lost(BackendLink::Reconnecting, error.to_string());
                drop(tokio::spawn(reconnect(self.me.clone())));
            }
            Err(_) => {}
        }
        drop(link);
        let (gateway, inbound) = opened?;
        tokio::spawn(pump(self.me.clone(), Arc::downgrade(&gateway), inbound));
        if recovering && let Some(hub) = self.me.upgrade() {
            tokio::spawn(async move { hub.recovered().await });
        }
        Ok(gateway)
    }

    /// A return to the foreground: suspension can kill the socket unnoticed, so it is asked
    /// now, and one that does not answer, or none held, is dialled at once rather than after
    /// the reconnect backoff.
    /// Probes under the link lock, so a call arriving meanwhile waits for the verdict rather
    /// than going out on a socket about to be given up.
    #[cfg(any(test, feature = "testing"))]
    pub async fn resumed(&self) {
        self.resumed_once_held(oneshot::channel().0).await;
    }

    /// `resumed`, telling `held` once the probe holds the link: a call made after that
    /// waits for the verdict, which a caller ordering its own frames behind the probe needs.
    pub async fn resumed_once_held(&self, held: oneshot::Sender<()>) {
        let link = self.link.lock().await;
        let _ = held.send(());
        if let Some(gateway) = link.as_ref().filter(|gateway| gateway.is_open())
            && gateway.probe(RESUME_PROBE).await
        {
            return;
        }
        drop(link);
        if let Err(error) = self.open_gateway().await {
            tracing::warn!("dialling Hermes on a return to the foreground: {error}");
        }
    }

    /// Reads the version first, so a Hermes too old for `client.capabilities` is never sent it.
    async fn dial(&self) -> Result<(Arc<Gateway>, mpsc::UnboundedReceiver<Inbound>), Opening> {
        let found = self.login.version().await.map_err(Opening::Login)?;
        version::check(found.as_deref()).map_err(Opening::TooOld)?;
        let ticket = self
            .dashboard
            .ticket(&self.login)
            .await
            .map_err(Opening::Login)?;
        gateway::connect(&self.login.url, &ticket)
            .await
            .map_err(Opening::Gateway)
    }

    /// Every session of every profile, as `session/list` answers.
    ///
    /// # Errors
    ///
    /// The request's refusal, as an [`RpcError`].
    pub async fn list_sessions(&self, params: ListSessionsRequest) -> Reply {
        self.listing(params).await.map(|(listed, _)| listed)
    }

    /// The `session/list` answer, and why it is partial when a named profile was left out.
    async fn listing(
        &self,
        params: ListSessionsRequest,
    ) -> Result<(Value, Option<GatewayError>), RpcError> {
        uniji_server::check_list_sessions(&params)?;
        let gateway = self.gateway().await?;
        let seq = self.list_seq.load(Ordering::Acquire);
        let roster = self.read_roster(&gateway).await;
        let stored = self.dashboard_rows().await;
        let (listed, left_out) = self
            .listed_rows(&gateway, &stored)
            .await
            .map_err(|error| gateway_failure(&error))?;
        let mut rows: Vec<Value> = listed
            .into_iter()
            .map(|mut row| {
                if let Some(stored) = row["id"].as_str().and_then(|id| stored.rows.get(id)) {
                    list::place(&mut row, stored);
                }
                row
            })
            .collect();
        match self.bot_rows(&gateway, roster.as_ref()).await {
            Some(bots) => rows.extend(bots),
            None => rows.extend(
                locked(&self.rows)
                    .values()
                    .filter(|row| bots::is_bot(row))
                    .cloned()
                    .collect::<Vec<_>>(),
            ),
        }
        {
            let mut drafts = locked(&self.drafts);
            drafts.retain(|id, _| !rows.iter().any(|row| row["id"] == id.as_str()));
            rows.extend(drafts.values().cloned());
        }
        {
            let mut cache = locked(&self.rows);
            cache.clear();
            for row in &rows {
                if let Some(id) = row["id"].as_str() {
                    cache.insert(id.to_string(), row.clone());
                }
            }
        }
        let mut sessions = Vec::new();
        let admits = params.admits();
        for row in &rows {
            let standing = match row["id"].as_str() {
                Some(id) => self.standing(id).await,
                None => None,
            };
            sessions.extend(list::summary(row, standing).filter(|row| admits(row)));
        }
        uniji_server::most_recent_first(&mut sessions);
        let result = ListSessionsResponse::new(sessions, seq);
        let result = serde_json::to_value(result)
            .map_err(|error| RpcError::internal_error(error.to_string()))?;
        Ok((result, left_out))
    }

    /// A session made since the last listing is not a row yet, so an id is refused as unknown only
    /// once every profile's sessions have been listed again.
    ///
    /// # Errors
    ///
    /// The request's refusal, as an [`RpcError`].
    pub async fn known_session(&self, id: &str) -> Result<(), RpcError> {
        let lists = || locked(&self.rows).contains_key(id) || locked(&self.drafts).contains_key(id);
        if lists() {
            return Ok(());
        }
        let (_, left_out) = self.listing(ListSessionsRequest::default()).await?;
        match left_out {
            _ if lists() => Ok(()),
            Some(error) => Err(gateway_failure(&error)),
            None => Err(RpcError::unknown_session(id)),
        }
    }

    /// A session's snapshot, as `_sh.uniji/session/open` answers.
    ///
    /// # Errors
    ///
    /// The request's refusal, as an [`RpcError`].
    pub async fn open_session(&self, params: OpenSessionRequest, hold: &SnapshotHold) -> Reply {
        uniji_server::page::refuse_empty(params.limit)?;
        let id = params.session_id;
        let was_held = self.sessions.lock().await.contains_key(id.as_str());
        let live = self.live(&id).await?;
        let transcript = live.transcript.lock().await;
        hold.begin();
        if was_held {
            self.recatalogue_later(&id, &live);
        }
        let pending = self.pending_permissions(&id);
        let pending_elicitations = self.pending_elicitations(&id);
        let page = uniji_server::page::newest(transcript.entries(), params.limit);
        let status = bound_status(self.holds(&id, AskScope::Turn), transcript.running);
        let opened = OpenSessionResponse {
            cursors: Vec::new(),
            session_id: id,
            transcript: page.entries,
            pending_permissions: pending,
            pending_elicitations,
            state: status,
            seq: transcript.seq(),
            config_options: uniji_server::model_config::present(&transcript.config_options),
            available_commands: transcript.commands.clone(),
            prompt_suggestions: Vec::new(),
            earlier: page.earlier,
        };
        serde_json::to_value(opened).map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// The protocol specification's *Session setup* page, § Paging a transcript
    ///
    /// # Errors
    ///
    /// The request's refusal, as an [`RpcError`].
    pub async fn page(&self, params: PageRequest, hold: &SnapshotHold) -> Reply {
        uniji_server::page::refuse_empty(Some(params.limit))?;
        let live = self.live(&params.session_id).await?;
        let transcript = live.transcript.lock().await;
        hold.begin();
        let page = uniji_server::page::before(transcript.entries(), params.before, params.limit);
        let paged = PageResponse {
            cursors: Vec::new(),
            session_id: params.session_id,
            transcript: page.entries,
            earlier: page.earlier,
            seq: transcript.seq(),
        };
        serde_json::to_value(paged).map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// Submits a prompt to its session, which starts a turn.
    ///
    /// # Errors
    ///
    /// The request's refusal, as an [`RpcError`].
    pub async fn prompt(&self, params: PromptRequest, withdrawal: Withdrawal) -> Reply {
        uniji_protocol::prompt::check_prompt(&params.prompt, &list::prompt_capabilities())?;
        let files = self.files(&params.session_id.0, &params.prompt)?;
        self.prompt_with(params, files, withdrawal).await
    }

    /// A prompt whose uploads were read out of the store, a fork's from its source's.
    async fn prompt_with(
        &self,
        params: PromptRequest,
        files: Vec<File>,
        withdrawal: Withdrawal,
    ) -> Reply {
        let text = params.text_of();
        let text_only = params
            .prompt
            .iter()
            .all(|block| matches!(block, ContentBlock::Text(_)));
        if text_only {
            let live = self.live(&params.session_id.0).await?;
            if locked(&live.commands).invokes(&text) {
                return self.run_command(&params, &live, text, withdrawal).await;
            }
        }
        self.submit(&params, text.clone(), text, &files, withdrawal)
            .await
    }

    /// Submits `text` after `files`' `@file:` refs, recording the prompt as `shown`.
    async fn submit(
        &self,
        params: &PromptRequest,
        text: String,
        shown: String,
        files: &[File],
        mut withdrawal: Withdrawal,
    ) -> Reply {
        let id = params.session_id.clone();
        let mut retried = false;
        loop {
            let attached = self.attached(&id.0, files, &text, &mut retried);
            let Some((live, gateway, text)) = attached.await? else {
                continue;
            };
            self.rewound(&id.0, &gateway, &live).await?;
            let queued = live.mark_running().await;
            let mut hand_over = (!queued).then(|| self.hand_overs.accept(&id.0));
            let submitting = Submitting::new(&live);
            // Without `queued`, Hermes redirects a turn another client is running into this prompt.
            let mut submit = json!({"session_id": live.runtime, "text": text, "queued": true});
            let cut = locked(&live.cut).take();
            if let Some(cut) = &cut {
                cut.carried_by(&mut submit);
            }
            let answered =
                submit_staged(&gateway, &live, &params.prompt, submit, hand_over.as_ref()).await;
            match (&answered, cut) {
                (Ok((answer, _)), Some(_)) => {
                    if let Some(survivors) = answer["survivor_user_row_ids"].as_array() {
                        live.rebind(survivors).await;
                    }
                }
                (Err(_), Some(cut)) => {
                    locked(&live.cut).get_or_insert(cut);
                }
                (_, None) => {}
            }
            let entry = match answered {
                Ok((answer, staged)) if queued || answer["status"] == "queued" => {
                    let (entry, started) = oneshot::channel();
                    {
                        // `wind_down` sets `gone` under this lock, so no waiter outlives the clear.
                        let mut waiting = locked_queue(&live.waiting);
                        if !live.gone.load(Ordering::Acquire) {
                            waiting.push_back(Waiting {
                                id: self.queued.fetch_add(1, Ordering::Relaxed),
                                admission: answer["admission_id"].as_str().map(ToString::to_string),
                                text: text.clone(),
                                shown: shown.clone(),
                                images: self.prompt_links(&id.0, &params.prompt, files),
                                staged,
                                entry,
                            });
                        }
                    }
                    drop(submitting);
                    if let Some(queued) = withdrawal.queued() {
                        let _ = queued.send(());
                    }
                    self.stop_if_cancelled(&id.0, &live, hand_over.take()).await;
                    started.await.map_err(|_| {
                        RpcError::unreachable(
                            "the Hermes connection closed before the prompt started",
                        )
                    })??
                }
                Ok((answer, _)) => {
                    let row = answer["user_row_id"].as_u64();
                    if let Some(row) = row {
                        let mut last = locked(&live.last_user_row);
                        *last = (*last).max(row);
                    }
                    let images = self.prompt_links(&id.0, &params.prompt, files);
                    let entry = self
                        .record_prompt(&id.0, &live, shown.clone(), images, row)
                        .await;
                    submitting.start();
                    entry
                }
                Err(Unsubmitted::Gateway(GatewayError::Rpc { code, reason, .. }))
                    if gone(code, reason.as_deref()) && !retried =>
                {
                    retried = true;
                    drop(submitting);
                    live.transcript.lock().await.running = false;
                    self.forget(&id.0, &live, "prompt refused, runtime gone")
                        .await;
                    continue;
                }
                Err(unsubmitted) => {
                    drop(submitting);
                    if !queued {
                        live.transcript.lock().await.running = false;
                    }
                    return Err(match unsubmitted {
                        Unsubmitted::Gateway(error) => refusal(&id.0, error),
                        Unsubmitted::Withdrawn(error) => {
                            self.changed(&id.0).await;
                            error
                        }
                    });
                }
            };
            self.changed(&id.0).await;
            self.stop_if_cancelled(&id.0, &live, hand_over).await;
            return accepted(entry);
        }
    }

    /// The session, the gateway, and `text` after the `@file:` refs of `files` staged on its
    /// runtime; `None` once a runtime found gone is let go, for the caller to resume it once.
    async fn attached(
        &self,
        id: &str,
        files: &[File],
        text: &str,
        retried: &mut bool,
    ) -> Result<Option<(Held, Arc<Gateway>, String)>, RpcError> {
        let live = self.live(id).await?;
        let gateway = self.gateway().await?;
        match attach_files(&gateway, &live.runtime, files).await {
            Ok(refs) => Ok(Some((live, gateway, with_refs(&refs, text)))),
            Err(GatewayError::Rpc { code, reason, .. })
                if gone(code, reason.as_deref()) && !*retried =>
            {
                *retried = true;
                self.forget(id, &live, "file attach refused, runtime gone")
                    .await;
                Ok(None)
            }
            Err(error) => Err(refusal(id, error)),
        }
    }

    /// Interrupts the turn running once Hermes took a prompt, if a cancel landed meanwhile.
    async fn stop_if_cancelled(&self, id: &str, live: &Live, hand_over: Option<HandOver<'_>>) {
        if hand_over.is_some_and(HandOver::taken)
            && let Err(error) = self.interrupt(id, live).await
        {
            tracing::warn!(session_id = %id, ?error, "could not stop a turn cancelled as it was handed over");
        }
    }

    /// Runs a slash command through `slash.exec`: what it prints is a turn recorded here, and
    /// what it asks to send is submitted.
    async fn run_command(
        &self,
        params: &PromptRequest,
        live: &Held,
        typed: String,
        withdrawal: Withdrawal,
    ) -> Reply {
        let id = &params.session_id;
        let commanding = live.commanding.lock().await;
        if std::mem::replace(&mut live.transcript.lock().await.running, true) {
            return Err(RpcError::turn_running(&id.0));
        }
        let directive = self.dispatch(&id.0, live, &typed).await;
        if !matches!(directive, Ok(Directive::Output(_))) {
            live.transcript.lock().await.running = false;
        }
        match directive? {
            Directive::Output(output) => {
                let entry = self
                    .record_prompt(&id.0, live, typed, Vec::new(), None)
                    .await;
                {
                    let sink = self.sink(&id.0, live, Origin::default());
                    let mut turn = live.turn.lock().await;
                    let reply = translate::Translated::Reply(output);
                    translate::apply(&sink, &mut turn, reply, true).await;
                    self.link_open_turn(live, &sink).await;
                    let end = translate::Translated::TurnEnd {
                        stop_reason: uniji_server::transcript::END_TURN.to_string(),
                    };
                    translate::apply(&sink, &mut turn, end, true).await;
                }
                self.changed(&id.0).await;
                accepted(entry)
            }
            Directive::Send { message, shown } => {
                drop(commanding);
                let shown = shown.unwrap_or(typed);
                self.submit(params, message, shown, &[], withdrawal).await
            }
            Directive::Alias(target) => Err(RpcError::agent_failed(
                format!("Hermes answered a command with an alias of an alias, /{target}"),
                None,
            )),
        }
    }

    /// What `slash.exec` answers `typed`, or `command.dispatch` when `slash.exec` refuses it
    /// (a skill: 4018), following an alias once, as Hermes Desktop does.
    async fn dispatch(&self, id: &str, live: &Live, typed: &str) -> Result<Directive, RpcError> {
        let gateway = self.gateway().await?;
        let exec = async |command: String| {
            let exec = json!({"session_id": live.runtime, "command": command});
            let (code, message) = match gateway.call("slash.exec", exec).await {
                Ok(answer) => return Ok(Directive::read(&answer)),
                Err(GatewayError::Rpc {
                    code,
                    message,
                    reason,
                    ..
                }) if !gone(code, reason.as_deref()) => (code, message),
                Err(error) => return Err(refusal(id, error)),
            };
            let (name, arg) = commands::split(&command);
            let dispatch = json!({"session_id": live.runtime, "name": name, "arg": arg});
            match gateway.call("command.dispatch", dispatch).await {
                Ok(answer) => Ok(Directive::read(&answer)),
                Err(GatewayError::Rpc {
                    message: routing, ..
                }) if commands::names_no_dispatched_command(&routing) => Err(refusal(
                    id,
                    GatewayError::Rpc {
                        code,
                        message,
                        reason: None,
                        data: Box::default(),
                    },
                )),
                Err(error) => Err(refusal(id, error)),
            }
        };
        let directive = exec(typed.to_string()).await?;
        let Directive::Alias(target) = directive else {
            return Ok(directive);
        };
        let target = target.trim_start_matches('/');
        let command = match typed.split_once(char::is_whitespace) {
            Some((_, args)) if !args.trim().is_empty() => format!("/{target} {}", args.trim()),
            _ => format!("/{target}"),
        };
        exec(command).await
    }

    async fn record_prompt(
        &self,
        id: &str,
        live: &Live,
        text: String,
        images: Vec<v2::ContentBlock>,
        row: Option<u64>,
    ) -> uniji_protocol::entry::EntryId {
        let sink = self.sink(id, live, Origin::default());
        let mut turn = live.turn.lock().await;
        let entry = translate::user(&sink, &mut turn, text, images).await;
        drop(turn);
        if let Some(row) = row {
            live.remember_row(entry, row);
        }
        entry
    }

    /// The uploads `prompt` links, held for `owner`.
    fn files(&self, owner: &str, prompt: &[ContentBlock]) -> Result<Vec<File>, RpcError> {
        let uploads = locked(&self.uploads);
        let mut files: Vec<File> = Vec::new();
        for block in prompt {
            let ContentBlock::ResourceLink(link) = block else {
                continue;
            };
            let Some(id) = upload_id(&link.uri) else {
                continue;
            };
            let held = uploads
                .unsent(owner, id)
                .ok_or_else(|| RpcError::upload_gone(&link.name))?;
            if !files.iter().any(|file| file.id == id) {
                files.push(File {
                    id: id.to_string(),
                    name: link.name.clone(),
                    data_url: format!("data:{};base64,{}", held.mime_type, held.base64),
                });
            }
        }
        Ok(files)
    }

    /// Holds each image `prompt` carried and marks `files` sent, answering the links its
    /// `user_message` shows, in the prompt's order.
    fn prompt_links(
        &self,
        session_id: &str,
        prompt: &[ContentBlock],
        files: &[File],
    ) -> Vec<v2::ContentBlock> {
        let mut uploads = locked(&self.uploads);
        let ids: Vec<String> = files.iter().map(|file| file.id.clone()).collect();
        uploads.sent(&ids);
        let mut images = 0;
        prompt
            .iter()
            .filter_map(|block| match block {
                ContentBlock::Image(image) => {
                    images += 1;
                    let mime_type = image.mime_type.to_string();
                    let name = format!(
                        "image-{images}.{}",
                        uniji_server::upload::extension_for(&mime_type)
                    );
                    let link = uploads.keep_sent(session_id, &name, &mime_type, image.data.clone());
                    serde_json::from_value(link).ok()
                }
                ContentBlock::ResourceLink(link)
                    if upload_id(&link.uri).is_some_and(|id| ids.iter().any(|sent| sent == id)) =>
                {
                    Some(block.clone())
                }
                _ => None,
            })
            .collect()
    }

    ///
    /// # Errors
    ///
    /// The request's refusal, as an [`RpcError`].
    pub fn upload(&self, params: UploadFileRequest) -> Reply {
        let bytes = uniji_server::upload::decode_upload(&params, MAX_UPLOAD)?;
        let id = locked(&self.uploads).keep(Upload::new(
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

    /// A steer with no turn running, or one whose turn ended before Hermes read it, is a prompt.
    ///
    /// # Errors
    ///
    /// The request's refusal, as an [`RpcError`].
    pub async fn steer(&self, params: PromptRequest, withdrawal: Withdrawal) -> Reply {
        let id = params.session_id.0.clone();
        let live = match self.running(&id).await {
            Ok(live) => live,
            Err(error) if error.code == uniji_protocol::envelope::error_code::NO_TURN_RUNNING => {
                return self.prompt(params, withdrawal).await;
            }
            Err(error) => return Err(error),
        };
        let mut steer = live.fences.fenced(json!({"session_id": live.runtime}));
        uniji_protocol::prompt::check_prompt(
            &params.prompt,
            &uniji_protocol::prompt::PromptCapabilities::new(),
        )?;
        if let Some(link) = params.prompt.iter().find_map(|block| match block {
            ContentBlock::ResourceLink(link) if upload_id(&link.uri).is_some() => Some(link),
            _ => None,
        }) {
            let mime_type = link.mime_type.as_ref().map(ToString::to_string);
            return Err(RpcError::unsupported_content(
                "a steer into Hermes' running turn takes text, not a file",
                Some("resource_link"),
                mime_type.as_deref(),
                Some(&link.name),
            ));
        }
        let gateway = self.gateway().await?;
        let text = params.text_of();
        steer["text"] = json!(text);
        let steering = Steering::new(&live);
        let answered = gateway.call("session.steer", steer).await;
        let answered = match answered {
            Err(GatewayError::Rpc { reason, .. }) if reason.as_deref() == Some(STALE) => {
                json!({"status": "rejected"})
            }
            answered => answered.map_err(|error| steer_failure(&id, error))?,
        };
        match answered["status"].as_str() {
            Some("queued") => {}
            Some("rejected") => {
                drop(steering);
                return self.prompt(params, withdrawal).await;
            }
            other => {
                return Err(RpcError::unanswered(format!(
                    "Hermes answered the steer with {}, which may have delivered it",
                    other.unwrap_or("no status")
                )));
            }
        }
        let mut turn = live.turn.lock().await;
        if live.gone.load(Ordering::Acquire) {
            return Err(RpcError::unanswered(
                "the session was let go of while Hermes answered the steer",
            ));
        }
        let sink = self.sink(&id, &live, Origin::default());
        let entry = translate::user(&sink, &mut turn, text, Vec::new()).await;
        drop(turn);
        drop(steering);
        accepted(entry)
    }

    /// Interrupts the session's running turn.
    ///
    /// # Errors
    ///
    /// The request's refusal, as an [`RpcError`].
    pub async fn cancel(&self, params: CancelSessionNotification) -> Reply {
        let id = params.session_id;
        let live = self.running(&id.0).await?;
        if !self.hand_overs.cancel(&id.0) {
            self.interrupt(&id.0, &live).await?;
        }
        Ok(json!({}))
    }

    async fn interrupt(&self, id: &str, live: &Live) -> Result<(), RpcError> {
        let stop = live.fences.fenced(json!({"session_id": live.runtime}));
        let gateway = self.gateway().await?;
        let queued: Vec<u64> = locked_queue(&live.waiting)
            .iter()
            .map(|prompt| prompt.id)
            .collect();
        let answered = gateway
            .call("session.interrupt", stop)
            .await
            .map_err(|error| refusal(id, error))?;
        if answered["status"] == "interrupted" {
            // Hermes purges its queue with the turn.
            let mut waiting = locked_queue(&live.waiting);
            for prompt in take_queued(&mut waiting, &queued) {
                let _ = prompt.entry.send(Err(RpcError::request_cancelled(
                    "Hermes dropped the queued prompt with the turn it waited behind",
                )));
            }
        }
        Ok(())
    }

    ///
    /// # Errors
    ///
    /// The request's refusal, as an [`RpcError`].
    pub async fn rewind(&self, params: RewindRequest) -> Reply {
        let grant = list::rewind_capability();
        let live = self.live(&params.session_id).await?;
        let running = live.transcript.lock().await.running;
        uniji_server::rewind::admit(&params, Some(&grant), running)?;
        self.cut(&params.session_id, &live, &params.message_id)
            .await?;
        Ok(json!({}))
    }

    /// Cuts the transcript before the prompt `message_id`, and holds the cut for the next submit.
    async fn cut(&self, id: &str, live: &Live, message_id: &str) -> Result<(), RpcError> {
        {
            let mut turn = live.turn.lock().await;
            let mut transcript = live.transcript.lock().await;
            let prompts = prompts(transcript.entries());
            let Some(at) = prompts
                .iter()
                .position(|prompt| prompt.message_id == message_id)
            else {
                return Err(RpcError::no_fork_point(
                    format!("no prompt {message_id} in this session's transcript"),
                    None,
                ));
            };
            let Some(row) = locked(&live.prompt_rows).get(message_id).copied() else {
                return Err(RpcError::no_fork_point(
                    format!("Hermes named no stored row for prompt {message_id}"),
                    None,
                ));
            };
            let cut = Cut {
                row,
                kept: at,
                dropped: prompts[at].text.clone(),
                everything: at == 0,
                deep: prompts.len() - at > 1,
            };
            transcript.truncate(prompts[at].index);
            *turn = translate::Turn::default();
            locked(&live.prompt_rows).retain(|kept, _| {
                prompts[..at]
                    .iter()
                    .any(|prompt| prompt.message_id == *kept)
            });
            let dropped: Vec<String> = prompts[at..]
                .iter()
                .map(|prompt| prompt.message_id.clone())
                .collect();
            self.submissions.forget_messages(id, &dropped);
            *locked(&live.cut) = Some(cut);
        }
        let _ = self.events.send((
            Event::TranscriptReplaced(TranscriptReplacedNotification {
                session_id: id.to_string(),
            }),
            None,
        ));
        Ok(())
    }

    /// Hermes branches the whole stored session, so a fork before a prompt is rewound there
    /// after, at the branch's prompt of the same place and text. A fork that fails past the
    /// branch deletes it, so a refused fork leaves no session.
    ///
    /// # Errors
    ///
    /// The request's refusal, as an [`RpcError`].
    pub async fn fork(&self, params: ForkSessionRequest) -> Reply {
        let source = params.session_id.clone();
        let uniji = params.uniji();
        let prompt = uniji.prompt.filter(|prompt| !prompt.is_empty());
        let prompt = match prompt {
            Some(prompt) => {
                uniji_protocol::prompt::check_prompt(&prompt, &list::prompt_capabilities())?;
                let files = self.files(&source, &prompt)?;
                Some((prompt, files))
            }
            None => None,
        };
        let before = self
            .fork_point(&source, uniji.message_id.as_deref())
            .await?;
        let mut branch = json!({"parent_session_id": source});
        if let Some(cwd) = &params.cwd {
            let cwd = Path::new(cwd);
            uniji_server::check_cwd(cwd)?;
            branch["cwd"] = json!(lexical(cwd));
            branch["cwd_explicit"] = json!(true);
        }
        let branch = self.scoped(&source, branch);
        let gateway = self.gateway().await?;
        let branched = self.branch(&gateway, &source, branch).await?;
        let Some(id) = branched["stored_session_id"].as_str().map(str::to_string) else {
            return Err(RpcError::agent_failed(
                "Hermes branched a session without its id",
                None,
            ));
        };
        let mut row = json!({
            "id": id,
            "title": "",
            "started_at": uniji_server::time::now_ms() / 1000,
            "message_count": branched["message_count"],
        });
        if let Some(profile) = self.profile_of(&source) {
            row[profiles::ROW_KEY] = json!(profile);
        }
        locked(&self.drafts).insert(id.clone(), row.clone());
        locked(&self.rows).insert(id.clone(), row);
        if let Some(cwd) = &params.cwd {
            self.move_relayed_branch(&gateway, &id, cwd).await?;
        }
        let opened = self
            .open_fork(&id, before, &params.config_options, prompt)
            .await;
        let live = match opened {
            Ok(live) => live,
            Err(error) => {
                let _ = self.delete(DeleteSessionRequest::new(id.clone())).await;
                return Err(error);
            }
        };
        let transcript = live.transcript.lock().await;
        serde_json::to_value(
            uniji_protocol::session::forked(id, ForkHistory::Verbatim)
                .config_options(uniji_server::model_config::present(
                    &transcript.config_options,
                ))
                .available_commands(transcript.commands.clone()),
        )
        .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// `session.branch_stored`'s answer. The gateway's socket serves none, and branches a held
    /// source by `session.mutate`, into the source's directory
    /// § The relayed socket
    async fn branch(
        &self,
        gateway: &Gateway,
        source: &str,
        branch: Value,
    ) -> Result<Value, RpcError> {
        match gateway.call("session.branch_stored", branch).await {
            Err(GatewayError::Rpc {
                reason: Some(reason),
                ..
            }) if reason == UNKNOWN_METHOD => {
                let live = self.live(source).await?;
                let branched = self
                    .mutate_held(gateway, source, &live, "branch", json!({}))
                    .await
                    .map_err(|error| refusal(source, error))?;
                Ok(json!({
                    "stored_session_id": branched["branched_session_id"],
                    "message_count": branched["copied_messages"],
                }))
            }
            answered => answered.map_err(|error| refusal(source, error)),
        }
    }

    /// Which prompt of the source a fork starts before, by place and text: the one named, or
    /// the first one a rewind not yet sent to Hermes dropped, since Hermes still stores it.
    async fn fork_point(
        &self,
        source: &str,
        message_id: Option<&str>,
    ) -> Result<Option<(usize, Option<String>)>, RpcError> {
        let Some(message_id) = message_id else {
            let held = self.sessions.lock().await.get(source).cloned();
            return Ok(held.and_then(|live| {
                locked(&live.cut)
                    .as_ref()
                    .map(|cut| (cut.kept, cut.dropped.clone()))
            }));
        };
        let live = self.live(source).await?;
        let transcript = live.transcript.lock().await;
        let prompts = prompts(transcript.entries());
        let at = prompts
            .iter()
            .position(|prompt| prompt.message_id == message_id)
            .ok_or_else(|| {
                RpcError::no_fork_point(
                    format!("no prompt {message_id} in this session's transcript"),
                    None,
                )
            })?;
        Ok(Some((at, prompts[at].text.clone())))
    }

    /// A branch on the gateway's socket keeps its source's directory, so a fork into another one
    /// moves it once held. A branch it cannot move is deleted unpublished, as a refused fork must
    /// be.
    async fn move_relayed_branch(
        &self,
        gateway: &Gateway,
        id: &str,
        cwd: &str,
    ) -> Result<(), RpcError> {
        let live = match self.live(id).await {
            Ok(live) if live.relayed() => live,
            Ok(_) => return Ok(()),
            Err(error) => {
                let _ = self.delete(DeleteSessionRequest::new(id.to_string())).await;
                return Err(error);
            }
        };
        let cwd = lexical(Path::new(cwd));
        let moved = self
            .mutate_held(gateway, id, &live, "workspace", json!({"cwd": cwd}))
            .await;
        match moved {
            Ok(moved) => {
                for rows in [&self.rows, &self.drafts] {
                    if let Some(row) = locked(rows).get_mut(id) {
                        row["cwd"] = moved["cwd"].clone();
                    }
                }
                Ok(())
            }
            Err(error) => {
                self.release(gateway, id, &live).await;
                let _ = self.mutated_away(gateway, id, &live).await;
                locked(&self.drafts).remove(id);
                locked(&self.rows).remove(id);
                Err(match error {
                    GatewayError::Rpc {
                        reason: Some(reason),
                        ..
                    } if reason == "invalid_params" => RpcError::cwd_unavailable(
                        cwd.display(),
                        format!("Hermes cannot run a session in {}", cwd.display()),
                        None,
                    ),
                    error => refusal(id, error),
                })
            }
        }
    }

    async fn open_fork(
        &self,
        id: &str,
        before: Option<(usize, Option<String>)>,
        config: &[InitialSessionConfigOption],
        prompt: Option<(Vec<ContentBlock>, Vec<File>)>,
    ) -> Result<Held, RpcError> {
        let live = self.live(id).await?;
        if let Some((at, text)) = before {
            let target = {
                let transcript = live.transcript.lock().await;
                prompts(transcript.entries())
                    .into_iter()
                    .nth(at)
                    .filter(|prompt| prompt.text == text)
                    .map(|prompt| prompt.message_id)
            };
            let Some(target) = target else {
                return Err(RpcError::agent_failed(
                    "Hermes' branch does not hold the prompt the fork starts before",
                    None,
                ));
            };
            self.cut(id, &live, &target).await?;
        }
        self.take_starting_values(id, &live, config).await;
        self.changed(id).await;
        if let Some((prompt, files)) = prompt {
            let (_, _, withdrawal) = Withdrawal::new();
            self.prompt_with(
                PromptRequest::new(id.to_string(), prompt),
                files,
                withdrawal,
            )
            .await?;
        }
        Ok(live)
    }

    async fn take_starting_values(
        &self,
        id: &str,
        live: &Live,
        values: &[InitialSessionConfigOption],
    ) {
        for value in values {
            if let Err(error) = self
                .configure(id, live, &value.config_id.0, &value.value)
                .await
            {
                tracing::warn!(%id, config_id = %value.config_id.0, "a starting value Hermes did not take: {error:?}");
            }
        }
    }

    /// Creates a session.
    ///
    /// # Errors
    ///
    /// The request's refusal, as an [`RpcError`].
    pub async fn new_session(&self, params: NewSessionRequest) -> Reply {
        let uniji = params.uniji();
        let profile = self.profile_for(uniji.adapter.as_deref()).await?;
        if uniji.worktree.is_some() {
            return Err(RpcError::no_worktrees(
                "this server makes no worktrees",
                None,
            ));
        }
        let cwd = match &params.cwd {
            Some(cwd) => {
                uniji_server::check_cwd(cwd)?;
                Some(lexical(cwd))
            }
            None => None,
        };
        let mut create = cwd.as_ref().map_or_else(
            || json!({}),
            |cwd| json!({"cwd": cwd, "cwd_explicit": true}),
        );
        if let Some(name) = profile.param() {
            create["profile"] = json!(name);
        }
        let gateway = self.gateway().await?;
        let created = gateway
            .call("session.create", create)
            .await
            .map_err(|error| gateway_failure(&error))?;
        let (Some(runtime), Some(id)) = (
            created["session_id"].as_str(),
            created["stored_session_id"].as_str(),
        ) else {
            return Err(RpcError::agent_failed(
                "Hermes created a session without its ids",
                None,
            ));
        };
        if let Some(name) = profile.param().filter(|_| relayed(&created)) {
            gateway.route(runtime, name);
        }
        if let Some(cwd) = &cwd
            && created["info"]["cwd"].as_str().map(Path::new) != Some(cwd.as_path())
        {
            let subscription = created["subscription_id"].as_str();
            let_go_of(&gateway, runtime, relayed(&created), subscription).await;
            gateway.unroute(runtime);
            return Err(RpcError::cwd_unavailable(
                cwd.display(),
                format!("Hermes cannot run a session in {}", cwd.display()),
                None,
            ));
        }
        let mut row = json!({
            "id": id,
            "title": "",
            "started_at": uniji_server::time::now_ms() / 1000,
            "message_count": 0,
            "cwd": created["info"]["cwd"],
        });
        if let Some(name) = profile.param() {
            row[profiles::ROW_KEY] = json!(name);
        }
        locked(&self.drafts).insert(id.to_string(), row.clone());
        locked(&self.rows).insert(id.to_string(), row);
        let live = {
            let opening = self.opening(id);
            let _opening = opening.lock().await;
            let history = History {
                info: &created["info"],
                ..History::EMPTY
            };
            self.hold(&gateway, id, runtime.to_string(), history, &[])
                .await?
        };
        live.subscribed(&created);
        self.take_starting_values(id, &live, &params.config_options)
            .await;
        self.changed(id).await;
        let transcript = live.transcript.lock().await;
        serde_json::to_value(
            NewSessionResponse::new(id.to_string())
                .config_options(uniji_server::model_config::present(
                    &transcript.config_options,
                ))
                .available_commands(transcript.commands.clone()),
        )
        .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    ///
    /// # Errors
    ///
    /// The request's refusal, as an [`RpcError`].
    pub async fn set_config_option(&self, params: SetSessionConfigOptionRequest) -> Reply {
        let id = params.session_id.0.to_string();
        let live = self.live(&id).await?;
        if self
            .configure(&id, &live, &params.config_id.0, &params.value)
            .await?
        {
            self.changed(&id).await;
        }
        let options = live.transcript.lock().await.config_options.clone();
        serde_json::to_value(SetSessionConfigOptionResponse::new(
            uniji_server::model_config::present(&options),
        ))
        .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    async fn configure(
        &self,
        id: &str,
        live: &Live,
        config_id: &str,
        value: &SessionConfigOptionValue,
    ) -> Result<bool, RpcError> {
        let Some(set) = locked(&live.settings).set(config_id, value)? else {
            return Ok(false);
        };
        let gateway = self.gateway().await?;
        let answer = gateway
            .call(
                "config.set",
                json!({"session_id": live.runtime, "key": set.key, "value": set.value}),
            )
            .await
            .map_err(|error| match error {
                GatewayError::Rpc { code, message, .. } if code == UNKNOWN_VALUE => {
                    RpcError::option_refused(message.clone(), Some(&message))
                }
                error => refusal(id, error),
            })?;
        if answer["confirm_required"].as_bool() == Some(true) {
            return Err(RpcError::option_refused(
                answer["confirm_message"]
                    .as_str()
                    .unwrap_or("Hermes asks for a confirmation Uniji cannot give")
                    .to_string(),
                answer["confirm_message"].as_str(),
            ));
        }
        locked(&live.settings).chose(config_id, value);
        Ok(self.reconfigured(id, live).await)
    }

    /// Re-reads a held session's catalogue off the open: Hermes lists account-gated models
    /// (Astra) only once it has checked the account. Only `session/open`, whose snapshot hold
    /// delivers the update after its answer; a resume's set-up drops it. Publishes under the
    /// turn lock, so a hold `wind_down` ended publishes nothing.
    fn recatalogue_later(&self, id: &str, live: &Held) {
        let (hub, id, live) = (self.me.clone(), id.to_string(), Arc::clone(live));
        tokio::spawn(async move {
            let Some(hub) = hub.upgrade() else { return };
            let Ok(gateway) = hub.gateway().await else {
                return;
            };
            let read = catalogue(&gateway, json!({"session_id": live.runtime})).await;
            let opening = hub.opening(&id);
            let _opening = opening.lock().await;
            let current = hub
                .sessions
                .lock()
                .await
                .get(&id)
                .is_some_and(|held| Arc::ptr_eq(held, &live));
            let _turn = live.turn.lock().await;
            if !current || live.gone.load(Ordering::Acquire) {
                return;
            }
            locked(&live.settings).recatalogue(&read);
            if hub.reconfigured(&id, &live).await {
                hub.changed(&id).await;
            }
        });
    }

    /// Republishes `live`'s options when what it runs on changed them, saying whether it did.
    async fn reconfigured(&self, id: &str, live: &Live) -> bool {
        let options = locked(&live.settings).options();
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

    ///
    /// # Errors
    ///
    /// The request's refusal, as an [`RpcError`].
    pub async fn session_options(&self, params: SessionOptionsRequest) -> Reply {
        let uniji = params.uniji();
        let profile = self.profile_for(uniji.adapter.as_deref()).await?;
        if let Some(cwd) = &params.cwd {
            uniji_server::check_cwd(cwd)?;
        }
        let gateway = self.gateway().await?;
        let scope = profile
            .param()
            .map_or_else(|| json!({}), |name| json!({"profile": name}));
        let mut settings = options::Settings::preview(&catalogue(&gateway, scope.clone()).await);
        let commands = command_catalog(&gateway, scope).await.unwrap_or_default();
        for value in &uniji.config_options {
            if let Ok(Some(_)) = settings.set(&value.config_id.0, &value.value) {
                settings.chose(&value.config_id.0, &value.value);
            }
        }
        serde_json::to_value(
            SessionOptionsResponse::new()
                .config_options(uniji_server::model_config::present(&settings.options()))
                .available_commands(commands.offered().to_vec()),
        )
        .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// `session.title` names a runtime, so a session renamed here is resumed and held.
    ///
    /// # Errors
    ///
    /// The request's refusal, as an [`RpcError`].
    pub async fn rename(&self, params: SetSessionTitleRequest) -> Reply {
        self.refuse_on_bot(&params.session_id.0, "renamed").await?;
        let id = params.session_id.clone();
        let title = uniji_server::title::checked(&params.title)?;
        let collapsed = title.split_whitespace().collect::<Vec<_>>().join(" ");
        if collapsed.chars().count() > TITLE_LIMIT {
            return Err(RpcError::title_too_long(TITLE_LIMIT));
        }
        let live = self.live(&id.0).await?;
        let mut person_titles = self.person_titles.lock().await;
        if let Some(kept) = person_titles.kept(&params) {
            return kept;
        }
        let gateway = self.gateway().await?;
        let renamed = if live.relayed() {
            self.mutate_held(&gateway, &id.0, &live, "rename", json!({"title": title}))
                .await
        } else {
            gateway
                .call(
                    "session.title",
                    json!({"session_id": live.runtime, "title": title}),
                )
                .await
        };
        let renamed = renamed.map_err(|error| match error {
            GatewayError::Rpc { code, message, .. } if TITLE_REFUSED.contains(&code) => {
                RpcError::invalid_params(message)
            }
            error => refusal(&id.0, error),
        })?;
        let title = renamed["title"].as_str().unwrap_or(title);
        for rows in [&self.rows, &self.drafts] {
            if let Some(row) = locked(rows).get_mut(&*id.0) {
                row["title"] = json!(title);
            }
        }
        self.changed(&id.0).await;
        person_titles.record(&params, title);
        uniji_server::title::persisted(title)
    }

    /// Archived rows leave `session.list`, so a closed session leaves the list too.
    ///
    /// # Errors
    ///
    /// The request's refusal, as an [`RpcError`].
    pub async fn archive(&self, params: ArchiveSessionRequest) -> Reply {
        self.refuse_on_bot(&params.session_id.0, "closed").await?;
        let id = params.session_id;
        let gateway = self.gateway().await?;
        if !locked(&self.rows).contains_key(&*id.0) {
            let _ = self.list_sessions(ListSessionsRequest::default()).await;
        }
        let held = self.sessions.lock().await.get(&*id.0).cloned();
        let archived = match &held {
            Some(live) if live.relayed() => {
                self.mutate_held(&gateway, &id.0, live, "archive", json!({"archived": true}))
                    .await
            }
            held => {
                let target = held
                    .as_ref()
                    .map_or(id.0.as_ref(), |live| live.runtime.as_str());
                let params = json!({"session_id": target, "archived": true});
                Self::set_archived(&gateway, self.scoped(&id.0, params)).await
            }
        };
        archived.map_err(|error| refusal(&id.0, error))?;
        if let Some(live) = held {
            self.release(&gateway, &id.0, &live).await;
        }
        locked(&self.drafts).remove(&*id.0);
        let row = locked(&self.rows)
            .remove(&*id.0)
            .unwrap_or_else(|| json!({"id": id}));
        if let Some(mut session) = list::summary(&row, None) {
            session.uniji.archived_at = Some(uniji_server::time::now_ms());
            session.archived = Some(true);
            let seq = self.list_seq.fetch_add(1, Ordering::AcqRel) + 1;
            let _ = self.events.send((
                Event::SessionChanged(SessionChangedNotification { session }),
                Some(seq),
            ));
        }
        Ok(json!({}))
    }

    /// The state a resume sends before it answers, read off the session it holds.
    ///
    /// # Errors
    ///
    /// The request's refusal, as an [`RpcError`].
    pub async fn current_state(
        &self,
        id: &str,
    ) -> Result<uniji_server::backend::History, RpcError> {
        let live = self.live(id).await?;
        let transcript = live.transcript.lock().await;
        let status = bound_status(self.holds(id, AskScope::Turn), transcript.running);
        Ok((
            uniji_server::replay::state(&id.to_string(), &status, None),
            0,
        ))
    }

    /// A resume holds the session as an open does, clearing its archive first: an archived row
    /// is the one `session.list` leaves out. A bot's chat is never archived, so it lists nothing;
    /// another cached row may have been archived from Hermes since, as `relist` keeps it.
    ///
    /// # Errors
    ///
    /// The request's refusal, as an [`RpcError`].
    pub async fn resume(&self, params: ResumeSessionRequest) -> Reply {
        let id = params.session_id;
        let bot = locked(&self.rows)
            .get(id.as_str())
            .is_some_and(bots::is_bot);
        if !bot && !self.sessions.lock().await.contains_key(id.as_str()) {
            let _ = self.list_sessions(ListSessionsRequest::default()).await;
            let listed = locked(&self.rows).contains_key(id.as_str())
                || locked(&self.drafts).contains_key(id.as_str());
            if !listed {
                self.unarchive(UnarchiveSessionRequest::new(id.clone()))
                    .await?;
            }
        }
        let live = self.live(&id).await?;
        self.take_starting_values(&id, &live, &params.config_options)
            .await;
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

    /// Hermes clears its archive flag by the stored id, which returns the row to
    /// `session.list`; nothing is bound until the next prompt.
    ///
    /// # Errors
    ///
    /// The request's refusal, as an [`RpcError`].
    pub async fn unarchive(&self, params: UnarchiveSessionRequest) -> Reply {
        self.refuse_on_bot(&params.session_id.0, "unarchived")
            .await?;
        let id = params.session_id;
        let gateway = self.gateway().await?;
        self.unarchive_stored(&gateway, &id.0)
            .await
            .map_err(|error| refusal(&id.0, error))?;
        let _ = self.list_sessions(ListSessionsRequest::default()).await;
        let row = locked(&self.rows).get(&*id.0).cloned();
        let standing = self.standing(&id.0).await;
        if let Some(session) = row.and_then(|row| list::summary(&row, standing)) {
            let seq = self.list_seq.fetch_add(1, Ordering::AcqRel) + 1;
            let _ = self.events.send((
                Event::SessionChanged(SessionChangedNotification { session }),
                Some(seq),
            ));
        }
        Ok(json!({}))
    }

    /// An archived row is listed by no profile, so one whose profile is not held is looked for
    /// in each profile's store in turn.
    async fn unarchive_stored(&self, gateway: &Gateway, id: &str) -> Result<Value, GatewayError> {
        let unarchive = json!({"session_id": id, "archived": false});
        let mut answered = Self::set_archived(gateway, self.scoped(id, unarchive.clone())).await;
        if self.profile_of(id).is_some() {
            return answered;
        }
        for profile in self.roster() {
            let Some(name) = profile.param() else {
                continue;
            };
            if !matches!(&answered, Err(GatewayError::Rpc { code, reason, .. }) if gone(*code, reason.as_deref()))
            {
                break;
            }
            let mut scoped = unarchive.clone();
            scoped["profile"] = json!(name);
            answered = Self::set_archived(gateway, scoped).await;
        }
        answered
    }

    /// Hermes refuses to delete a session any client holds a runtime of.
    ///
    /// # Errors
    ///
    /// The request's refusal, as an [`RpcError`].
    pub async fn delete(&self, params: DeleteSessionRequest) -> Reply {
        self.refuse_on_bot(&params.session_id.0, "deleted").await?;
        let id = params.session_id;
        let gateway = self.gateway().await?;
        let held = self.sessions.lock().await.get(&*id.0).cloned();
        if let Some(live) = &held {
            self.release(&gateway, &id.0, live).await;
            if live.relayed() {
                let deleted = self.mutated_away(&gateway, &id.0, live).await?;
                self.forget_all_deleted(&gateway, &id.0, &deleted).await;
                return Ok(json!({}));
            }
        }
        let deleted = match gateway
            .call(
                "session.delete",
                self.scoped(&id.0, json!({"session_id": id})),
            )
            .await
        {
            Ok(_) => true,
            Err(GatewayError::Rpc { code, reason, .. }) if gone(code, reason.as_deref()) => false,
            Err(GatewayError::Rpc {
                reason: Some(reason),
                ..
            }) if reason == UNKNOWN_METHOD => {
                let deleted = match self.live(&id.0).await {
                    Ok(live) => {
                        self.release(&gateway, &id.0, &live).await;
                        self.mutated_away(&gateway, &id.0, &live).await?
                    }
                    Err(error) if error == RpcError::unknown_session(&id.0) => Vec::new(),
                    Err(error) => return Err(error),
                };
                self.forget_all_deleted(&gateway, &id.0, &deleted).await;
                return Ok(json!({}));
            }
            Err(GatewayError::Rpc {
                code: STILL_OPEN, ..
            }) => {
                return Err(RpcError::agent_failed(
                    "Hermes will not delete a session another client has open",
                    None,
                ));
            }
            Err(error) => return Err(refusal(&id.0, error)),
        };
        self.forget_deleted(&id.0, deleted);
        Ok(json!({}))
    }

    /// Forgets a session Hermes deleted, or no longer had, telling clients that listed it.
    fn forget_deleted(&self, id: &str, deleted: bool) {
        locked(&self.drafts).remove(id);
        let listed = locked(&self.rows).remove(id).is_some();
        if deleted || listed {
            let seq = self.list_seq.fetch_add(1, Ordering::AcqRel) + 1;
            let _ = self.events.send((
                Event::SessionDeleted(SessionDeletedNotification {
                    session_id: id.to_string(),
                }),
                Some(seq),
            ));
        }
    }

    /// Deletes on the gateway's socket, which serves no `session.delete`, answering every id
    /// Hermes deleted with it: its compression lineage and delegated descendants go too. None when
    /// Hermes no longer had the session.
    async fn mutated_away(
        &self,
        gateway: &Gateway,
        id: &str,
        live: &Live,
    ) -> Result<Vec<String>, RpcError> {
        match self
            .mutate_held(gateway, id, live, "delete", json!({}))
            .await
        {
            Ok(answer) => {
                let mut deleted: Vec<String> = answer["deleted_ids"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .map(ToString::to_string)
                    .collect();
                if !deleted.iter().any(|deleted| deleted == id) {
                    deleted.push(id.to_string());
                }
                Ok(deleted)
            }
            Err(GatewayError::Rpc { code, reason, .. }) if gone(code, reason.as_deref()) => {
                Ok(Vec::new())
            }
            Err(error) => Err(refusal(id, error)),
        }
    }

    /// Forgets `id` and every other session its delete took, letting go of any still held.
    async fn forget_all_deleted(&self, gateway: &Gateway, id: &str, deleted: &[String]) {
        for other in deleted.iter().filter(|other| *other != id) {
            let held = self.sessions.lock().await.get(other).cloned();
            if let Some(live) = held {
                self.release(gateway, other, &live).await;
            }
            self.forget_deleted(other, true);
        }
        self.forget_deleted(id, !deleted.is_empty());
    }

    /// `session.mutate` of a runtime this connection holds, at its fences.
    async fn mutate_held(
        &self,
        gateway: &Gateway,
        id: &str,
        live: &Live,
        operation: &str,
        payload: Value,
    ) -> Result<Value, GatewayError> {
        let target = self.scoped(id, json!({"session_id": live.runtime}));
        Self::mutate(gateway, target, &live.fences, operation, payload).await
    }

    /// Sets Hermes' archive flag on `params`' session. The gateway's socket serves no
    /// `session.archive`, and takes it as a `session.mutate` the stored row's revision fences, which
    /// its first refusal names.
    async fn set_archived(gateway: &Gateway, params: Value) -> Result<Value, GatewayError> {
        match gateway.call("session.archive", params.clone()).await {
            Err(GatewayError::Rpc {
                reason: Some(reason),
                ..
            }) if reason == UNKNOWN_METHOD => {
                let mut target = params;
                let archived = target
                    .as_object_mut()
                    .and_then(|target| target.remove("archived"));
                let payload = json!({"archived": archived});
                Self::mutate(gateway, target, &Fences::default(), "archive", payload).await
            }
            answered => answered,
        }
    }

    /// `session.mutate` of the session `target` names, at the fences `fences` holds, sent once
    /// more at those a refusal names as moved.
    async fn mutate(
        gateway: &Gateway,
        target: Value,
        fences: &Fences,
        operation: &str,
        payload: Value,
    ) -> Result<Value, GatewayError> {
        let mut retried = false;
        loop {
            let mut params = target.clone();
            params["request_id"] = json!(Uuid::new_v4().to_string());
            params["expected_revision"] = json!(locked(&fences.revision).unwrap_or_default());
            params["operation"] = json!(operation);
            params["payload"] = payload.clone();
            if let Some(generation) = *locked(&fences.generation) {
                params["expected_generation"] = json!(generation);
            }
            match gateway.call("session.mutate", params).await {
                Ok(answer) => {
                    fences.fence(&answer);
                    fences.revised(&answer);
                    return Ok(answer);
                }
                Err(GatewayError::Rpc {
                    reason: Some(reason),
                    data,
                    ..
                }) if !retried && MOVED.contains(&reason.as_str()) => {
                    retried = true;
                    fences.fence(&data);
                    fences.revised(&data);
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// Applies a held cut ahead of the submit that would carry it: the gateway's socket takes a
    /// rewind as a mutation of its own, and refuses the submit keys the dashboard's socket reads.
    async fn rewound(&self, id: &str, gateway: &Gateway, live: &Live) -> Result<(), RpcError> {
        if !live.relayed() {
            return Ok(());
        }
        let Some(cut) = locked(&live.cut).take() else {
            return Ok(());
        };
        let rewind = json!({"target_message_id": cut.row});
        match self.mutate_held(gateway, id, live, "rewind", rewind).await {
            Ok(_) => Ok(()),
            Err(error) => {
                locked(&live.cut).get_or_insert(cut);
                Err(rewind_refusal(id, error))
            }
        }
    }

    /// Ends the runtime for every client attached to it: Hermes holds one per session.
    /// A runtime Hermes cannot close does not fail the caller.
    async fn release(&self, gateway: &Gateway, id: &str, live: &Held) {
        if live.transcript.lock().await.running {
            let _ = gateway
                .call(
                    "session.interrupt",
                    live.fences.fenced(json!({"session_id": live.runtime})),
                )
                .await;
            if live.relayed() {
                settled(live).await;
            }
        }
        let subscription = locked(&live.subscription).clone();
        let_go_of(
            gateway,
            &live.runtime,
            live.relayed(),
            subscription.as_deref(),
        )
        .await;
        {
            let mut sessions = self.sessions.lock().await;
            if sessions
                .get(id)
                .is_some_and(|current| Arc::ptr_eq(current, live))
            {
                sessions.remove(id);
            }
        }
        locked(&self.runtimes).remove(&live.runtime);
        gateway.unroute(&live.runtime);
        self.wind_down(id, live, Some(translate::CANCELLED)).await;
    }

    /// The session, if it has a turn to steer or cancel.
    async fn running(&self, id: &str) -> Result<Held, RpcError> {
        let live = self.sessions.lock().await.get(id).cloned();
        match live {
            Some(live) if live.transcript.lock().await.running => Ok(live),
            Some(_) => Err(RpcError::no_turn_running(id)),
            None if locked(&self.rows).contains_key(id) => Err(RpcError::no_turn_running(id)),
            None => Err(RpcError::unknown_session(id)),
        }
    }

    fn sink<'a>(&'a self, id: &'a str, live: &'a Live, origin: Origin) -> Sink<'a, ()> {
        Sink {
            session_id: id,
            transcript: &live.transcript,
            events: &self.events,
            origin,
        }
    }

    /// Resumes a session on the gateway the first time it is asked for.
    async fn live(&self, id: &str) -> Result<Held, RpcError> {
        let opening = self.opening(id);
        let _opening = opening.lock().await;
        let gateway = self.gateway().await?;
        if let Some(held) = self.sessions.lock().await.get(id) {
            held.touch();
            return Ok(Arc::clone(held));
        }
        if !locked(&self.rows).contains_key(id) && !locked(&self.drafts).contains_key(id) {
            let _ = self.list_sessions(ListSessionsRequest::default()).await;
        }
        let profile = self.profile_of(id);
        let resumed = self
            .resume_stored(&gateway, id)
            .await
            .map_err(|error| refusal(id, error))?;
        let runtime = resumed["session_id"]
            .as_str()
            .ok_or_else(|| RpcError::agent_failed("Hermes resumed a session without an id", None))?
            .to_string();
        let running = resumed["running"].as_bool().unwrap_or(false);
        let messages = translate::resumed_rows(&resumed);
        let open_requests = resumed["open_requests"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        let history = History {
            messages: &messages,
            todo_state: &resumed["todo_state"],
            running,
            info: &resumed["info"],
        };
        if let Some(profile) = profile.filter(|_| relayed(&resumed)) {
            gateway.route(&runtime, &profile);
        }
        let held = self
            .hold(&gateway, id, runtime, history, &open_requests)
            .await?;
        held.subscribed(&resumed);
        if locked(&self.rows).get(id).is_some_and(bots::is_bot) {
            tokio::spawn(let_go_when_idle(
                self.me.clone(),
                id.to_string(),
                Arc::clone(&held),
            ));
        }
        Ok(held)
    }

    fn opening(&self, id: &str) -> Arc<Mutex<()>> {
        Arc::clone(locked(&self.opening).entry(id.to_string()).or_default())
    }

    /// Holds a runtime `gateway` resumed or created, and raises the requests it still waits on.
    /// History folds unheard: the open's snapshot carries it, or `transcript_replaced` on a re-hold.
    /// Refused once `gateway` has closed: `release_sessions` has already let go of its sessions.
    async fn hold(
        &self,
        gateway: &Arc<Gateway>,
        id: &str,
        runtime: String,
        history: History<'_>,
        open_requests: &[Value],
    ) -> Result<Held, RpcError> {
        let History {
            messages,
            todo_state,
            running,
            info,
        } = history;
        let catalogue = catalogue(gateway, json!({"session_id": runtime})).await;
        let settings = options::Settings::read(info, &catalogue);
        let commands = command_catalog(gateway, json!({"session_id": runtime}))
            .await
            .unwrap_or_default();
        let mut transcript = Transcript::default();
        transcript.config_options = settings.options();
        transcript.commands = commands.offered().to_vec();
        let live = Arc::new(Live {
            runtime: runtime.clone(),
            transcript: Mutex::new(transcript),
            turn: Mutex::new(translate::Turn::default()),
            waiting: StdMutex::new(VecDeque::new()),
            submits: watch::Sender::new(Submits::default()),
            last_user_row: StdMutex::new(newest_user_row(messages)),
            admissions: StdMutex::new(Admissions::default()),
            gone: AtomicBool::new(false),
            steers: watch::Sender::new(0),
            prompt_rows: StdMutex::new(HashMap::new()),
            cut: StdMutex::new(None),
            staging: Arc::new(Mutex::new(())),
            unadmitted: watch::Sender::new(0),
            settings: StdMutex::new(settings),
            commands: StdMutex::new(commands),
            commanding: Mutex::new(()),
            subscription: StdMutex::new(None),
            touched: StdMutex::new(Instant::now()),
            rereads: AtomicUsize::new(0),
            read: StdMutex::new(None),
            fences: Fences::default(),
            relayed: AtomicBool::new(false),
        });
        {
            let mut turn = live.turn.lock().await;
            let history = History {
                messages,
                todo_state,
                running,
                info: &Value::Null,
            };
            self.fold_unheard(id, &live, &mut turn, &history).await;
        }
        live.transcript.lock().await.running = running;
        let (queue, inbox) = mpsc::unbounded_channel();
        {
            let mut sessions = self.sessions.lock().await;
            if !gateway.is_open() {
                return Err(RpcError::unreachable(
                    "the Hermes connection closed while the session was opening",
                ));
            }
            sessions.insert(id.to_string(), Arc::clone(&live));
            reraise(gateway, open_requests, &queue);
            // Under the lock `route` places frames by, so the early events stay ahead of later ones.
            let mut unplaced = locked(&self.unplaced);
            let (mine, rest): (VecDeque<_>, VecDeque<_>) = unplaced
                .drain(..)
                .partition(|event| event.session_id == runtime);
            *unplaced = rest;
            for event in mine {
                let _ = queue.send(Work::Event(event));
            }
            locked(&self.runtimes).insert(
                runtime,
                Route {
                    id: id.to_string(),
                    queue,
                },
            );
        }
        if !locked(&self.held_before).insert(id.to_string()) {
            self.replaced(id);
        }
        tokio::spawn(fold_queue(
            self.me.clone(),
            id.to_string(),
            Arc::clone(&live),
            inbox,
        ));
        Ok(live)
    }

    async fn standing(&self, id: &str) -> Option<Standing> {
        let live = self.sessions.lock().await.get(id).cloned()?;
        let (running, settings) = {
            let transcript = live.transcript.lock().await;
            (
                transcript.running,
                uniji_server::model_config::readings(&transcript.config_options),
            )
        };
        Some(Standing {
            running,
            blocking: self.holds(id, AskScope::Turn),
            background_ask: self.holds(id, AskScope::Background),
            settings: Some(settings),
        })
    }

    fn holds(&self, session_id: &str, scope: AskScope) -> bool {
        self.asks
            .holds(scope, |asking| asking.asked.session_id == session_id)
            || self.questions.holds(scope, |questioning| {
                questioning.asked.session_id == session_id
            })
    }

    fn pending_permissions(&self, session_id: &str) -> Vec<PermissionRequestedNotification> {
        self.asks
            .waiting(|asking| (asking.asked.session_id == session_id).then(|| asking.asked.clone()))
    }

    /// What `session_id` holds pending, read without asking Hermes anything.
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

    /// Hermes asks every attached client for an approval or a clarify, which is raised as the
    /// session's question. Any other request is not served.
    fn route_request(&self, gateway: &Arc<Gateway>, id: String, method: &str, params: Value) {
        let routed = RAISED
            .contains(&method)
            .then(|| params["session_id"].as_str())
            .flatten()
            .and_then(|runtime| {
                locked(&self.runtimes)
                    .get(runtime)
                    .map(|route| route.queue.clone())
            });
        let work = Work::Request {
            gateway: Arc::clone(gateway),
            id,
            method: method.to_string(),
            params,
        };
        let unsent = match routed {
            Some(queue) => queue.send(work).err().map(|unsent| unsent.0),
            None => Some(work),
        };
        if let Some(Work::Request { gateway, id, .. }) = unsent {
            gateway.refuse(&id);
        }
    }

    async fn requested(
        &self,
        gateway: &Arc<Gateway>,
        stored: &str,
        live: &Live,
        id: String,
        params: Value,
    ) {
        let options: Vec<v2::PermissionOption> = params["choices"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|choice| choice.as_str().and_then(option))
            .collect();
        if !uniji_server::permission::raisable(&options) {
            gateway.fail(
                &id,
                uniji_protocol::envelope::error_code::INVALID_PARAMS,
                "an approval must offer at least one choice",
            );
            return;
        }
        let command = params["command"].as_str().unwrap_or_default();
        let title = params["description"]
            .as_str()
            .filter(|description| !description.is_empty())
            .unwrap_or(command);
        let request_id = params["request_id"].as_str().unwrap_or(&id);
        let permission_id = uniji_server::question_id::of(stored, &format!("hermes-{request_id}"));
        let sink = self.sink(stored, live, Origin::default());
        let call = match running_command(&sink, command).await {
            Some(reported) => v2::ToolCallUpdate::new(reported),
            None => v2::ToolCallUpdate::new(permission_id.clone()).title(command),
        };
        let asked = PermissionRequestedNotification {
            session_id: stored.to_string(),
            permission_id,
            title: title.to_string(),
            description: None,
            subject: Some(v2::RequestPermissionSubject::from(call)),
            options,
            meta: None,
        };
        let scope = AskScope::arriving(live.transcript.lock().await.running);
        let mut turn = live.turn.lock().await;
        // `wind_down` withdraws under this lock, so an ask held after it would never end.
        if live.gone.load(Ordering::Acquire) {
            gateway.refuse(&id);
            return;
        }
        uniji_server::permission::raise(&sink, &self.events, &asked, turn.fold_state(), || {
            self.asks.hold(
                &asked.permission_id,
                Asking {
                    gateway: Arc::clone(gateway),
                    request: id,
                    asked: asked.clone(),
                },
                scope,
            );
        })
        .await;
        self.changed(stored).await;
    }

    /// Answers a pending permission request.
    ///
    /// # Errors
    ///
    /// The request's refusal, as an [`RpcError`].
    pub async fn respond_permission(&self, params: RespondPermissionRequest) -> Reply {
        let option_id = params.selected_option()?;
        let id = &params.permission_id;
        let settled = self.asks.settle(id, |asking| {
            let mut offered = asking.asked.options.iter();
            if !offered.any(|option| option.option_id.to_string() == option_id) {
                return Err(RpcError::invalid_params(format!(
                    "option {option_id} was not offered"
                )));
            }
            let choice = json!({"choice": option_id, "all": false});
            if !asking.gateway.answer(&asking.request, choice) {
                return Err(connection_closed());
            }
            Ok(self.announce(
                &asking.asked,
                uniji_server::permission::selected(&option_id),
            ))
        })?;
        let Some((asking, outcome)) = settled else {
            let resolution = self.asks.resolution(id);
            return Err(RpcError::unknown_permission(id, resolution.as_ref()));
        };
        self.decided(&asking.asked, &outcome).await;
        Ok(json!({}))
    }

    fn announce(
        &self,
        asked: &PermissionRequestedNotification,
        outcome: v2::RequestPermissionOutcome,
    ) -> v2::RequestPermissionOutcome {
        uniji_server::permission::announce(&self.events, asked, &outcome);
        outcome
    }

    fn announce_response(
        &self,
        asked: &ElicitationRequestedNotification,
        response: CreateElicitationResponse,
    ) -> CreateElicitationResponse {
        uniji_server::elicitation::announce(&self.events, asked, &response);
        response
    }

    async fn clarify(
        &self,
        gateway: &Arc<Gateway>,
        stored: &str,
        live: &Live,
        id: String,
        params: &Value,
    ) {
        let Some((questions, requested_schema)) = clarify::form(params) else {
            gateway.fail(
                &id,
                uniji_protocol::envelope::error_code::INVALID_PARAMS,
                "a clarify must ask at least one question",
            );
            return;
        };
        let asked = ElicitationRequestedNotification {
            session_id: stored.to_string(),
            elicitation_id: ElicitationId::new(uniji_server::question_id::of(
                stored,
                &format!(
                    "hermes-elicitation-{}",
                    self.elicitations_raised.fetch_add(1, Ordering::AcqRel) + 1
                ),
            )),
            tool_call_id: None,
            mode: RaisedMode::Form,
            message: String::new(),
            requested_schema,
            url: None,
            deadline_at: None,
            meta: None,
        };
        let scope = AskScope::arriving(live.transcript.lock().await.running);
        let sink = self.sink(stored, live, Origin::default());
        uniji_server::elicitation::raise(&sink, &self.events, &asked, || {
            self.questions.hold(
                &asked.elicitation_id.0,
                Questioning {
                    gateway: Arc::clone(gateway),
                    request: id,
                    asked: asked.clone(),
                    questions,
                },
                scope,
            );
        })
        .await;
        self.changed(stored).await;
    }

    /// Answers a pending question.
    ///
    /// # Errors
    ///
    /// The request's refusal, as an [`RpcError`].
    pub async fn respond_elicitation(&self, params: RespondElicitationRequest) -> Reply {
        let id = params.elicitation_id.0.as_ref();
        let settled = self.questions.settle(id, |questioning| {
            uniji_protocol::elicitation::validate(
                &questioning.asked.requested_schema,
                &params.response,
            )
            .map_err(|unfit| unfit.refusal(id))?;
            let answer = clarify::answer(&questioning.questions, &params.response);
            if !questioning.gateway.answer(&questioning.request, answer) {
                return Err(connection_closed());
            }
            Ok(self.announce_response(&questioning.asked, params.response.clone()))
        })?;
        let Some((questioning, response)) = settled else {
            let resolution = self.questions.resolution(id);
            return Err(RpcError::unknown_elicitation(id, resolution.as_ref()));
        };
        self.answered(&questioning.asked, &response).await;
        Ok(json!({}))
    }

    async fn answered(
        &self,
        asked: &ElicitationRequestedNotification,
        response: &CreateElicitationResponse,
    ) {
        let Some(live) = self.sessions.lock().await.get(&asked.session_id).cloned() else {
            return;
        };
        let sink = self.sink(&asked.session_id, &live, Origin::default());
        uniji_server::elicitation::decide(&sink, asked, response).await;
        self.changed(&asked.session_id).await;
    }

    fn withdraw_questions(
        &self,
        is: impl Fn(&Questioning, AskScope) -> bool,
    ) -> Vec<(Questioning, CreateElicitationResponse)> {
        self.questions.settle_each(is, |questioning| {
            self.announce_response(&questioning.asked, uniji_server::elicitation::cancelled())
        })
    }

    fn withdraw_permissions(
        &self,
        is: impl Fn(&Asking, AskScope) -> bool,
    ) -> Vec<(Asking, v2::RequestPermissionOutcome)> {
        self.asks.settle_each(is, |asking| {
            self.announce(&asking.asked, uniji_server::permission::cancelled())
        })
    }

    /// Hermes withdrew the request: nobody answers it any more.
    async fn withdrawn(&self, request: &str) {
        for (questioning, response) in
            self.withdraw_questions(|questioning, _| questioning.request == request)
        {
            self.answered(&questioning.asked, &response).await;
        }
        for (asking, outcome) in self.withdraw_permissions(|asking, _| asking.request == request) {
            self.decided(&asking.asked, &outcome).await;
        }
    }

    async fn decided(
        &self,
        asked: &PermissionRequestedNotification,
        outcome: &v2::RequestPermissionOutcome,
    ) {
        let Some(live) = self.sessions.lock().await.get(&asked.session_id).cloned() else {
            return;
        };
        let sink = self.sink(&asked.session_id, &live, Origin::default());
        uniji_server::permission::decide_with_own_call(&sink, asked, outcome).await;
        self.changed(&asked.session_id).await;
    }

    /// The socket is gone: its turns can no longer be followed, its approvals can no
    /// longer be answered, and every session it held must be resumed again.
    /// Releases under the link lock, as `open_gateway` does, so no socket opens before the
    /// sessions it would replace are recorded.
    async fn dropped(&self, gateway: &Arc<Gateway>) {
        let mut link = self.link.lock().await;
        if !link
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, gateway))
        {
            return;
        }
        *link = None;
        self.upstream
            .lost(BackendLink::Reconnecting, "the Hermes connection closed");
        self.release_sessions().await;
        drop(link);
        tokio::spawn(reconnect(self.me.clone()));
    }

    /// Every session held on the lost socket is torn down before a new one replaces it. Hermes
    /// keeps a detached runtime and may finish its turn, so no turn is ended here:
    async fn release_sessions(&self) {
        let held: Vec<(String, Held)> = {
            let mut sessions = self.sessions.lock().await;
            locked(&self.runtimes).clear();
            sessions.drain().collect()
        };
        for (id, live) in &held {
            self.teardown(id, live, "socket dropped", None).await;
        }
        locked(&self.let_go).extend(held.into_iter().map(|(id, _)| id));
    }

    async fn recovered(&self) {
        self.read_companion().await;
        self.read_default_cwd().await;
        self.refresh_rows().await;
    }

    /// Under the link lock, as each socket opens and before anything slower: Hermes reaps a
    /// detached runtime after 20 seconds. A session held again since was replaced by its hold.
    /// Drains only once nothing is left to await, so a cancelled caller loses no session.
    async fn replace_let_go(&self) {
        let sessions = self.sessions.lock().await;
        let let_go: Vec<String> = locked(&self.let_go).drain().collect();
        for id in let_go {
            if !sessions.contains_key(&id) {
                self.announce_replaced(&id);
            }
        }
    }

    /// Hermes took the runtime back, or refused it: the session must be resumed again.
    async fn forget(&self, id: &str, live: &Held, cause: &str) {
        let mut sessions = self.sessions.lock().await;
        if sessions
            .get(id)
            .is_some_and(|current| Arc::ptr_eq(current, live))
        {
            sessions.remove(id);
        }
        drop(sessions);
        locked(&self.runtimes).retain(|_, route| route.id != id);
        // A connect in progress holds the link; a route it misses dies with the old socket.
        if let Ok(link) = self.link.try_lock()
            && let Some(gateway) = link.as_ref()
        {
            gateway.unroute(&live.runtime);
        }
        self.teardown(id, live, cause, Some(STOP_CANCELLED)).await;
    }

    /// Ends what the released runtime can no longer: its approvals, the prompts waiting
    /// behind it, and its turn when `stop_reason` names one. A runtime is a lease Hermes may take back, so the row
    /// reads `asleep`, never `lost` translator
    async fn teardown(&self, id: &str, live: &Held, cause: &str, stop_reason: Option<&str>) {
        let holding = live.holding().await;
        if !holding.is_empty() {
            tracing::warn!(
                session = id,
                cause,
                ?holding,
                "Hermes released a busy session"
            );
        }
        self.wind_down(id, live, stop_reason).await;
        self.changed(id).await;
    }

    /// Holds the turn lock from setting `gone` on, so nothing that checks `gone` under that
    /// lock records into the transcript after its turn was ended here.
    /// `None` lets go of a running turn without ending it.
    async fn wind_down(&self, id: &str, live: &Held, stop_reason: Option<&str>) {
        let mut turn = live.turn.lock().await;
        live.gone.store(true, Ordering::Release);
        let sink = self.sink(id, live, Origin::default());
        for (asking, outcome) in
            self.withdraw_permissions(|asking, _| asking.asked.session_id == id)
        {
            uniji_server::permission::decide_with_own_call(&sink, &asking.asked, &outcome).await;
        }
        for (questioning, response) in
            self.withdraw_questions(|questioning, _| questioning.asked.session_id == id)
        {
            uniji_server::elicitation::decide(&sink, &questioning.asked, &response).await;
        }
        if live.transcript.lock().await.running {
            match stop_reason {
                Some(reason) => end_turn(&sink, reason.into(), true).await,
                None => let_go_of_turn(&sink).await,
            }
        }
        *turn = translate::Turn::default();
        drop(turn);
        locked_queue(&live.waiting).clear();
    }

    /// Tells subscribers a listed session's row moved.
    async fn changed(&self, id: &str) {
        let Some(row) = locked(&self.rows).get(id).cloned() else {
            return;
        };
        let standing = self.standing(id).await;
        let Some(session) = list::summary(&row, standing) else {
            return;
        };
        let seq = self.list_seq.fetch_add(1, Ordering::AcqRel) + 1;
        let _ = self.events.send((
            Event::SessionChanged(SessionChangedNotification { session }),
            Some(seq),
        ));
    }

    /// Hermes' skills moved: every held session reads its commands again, and says so when
    /// they changed. A catalog Hermes does not answer keeps what the session had.
    async fn recatalog(&self) {
        let Ok(gateway) = self.gateway().await else {
            return;
        };
        let held: Vec<(String, Held)> = self
            .sessions
            .lock()
            .await
            .iter()
            .map(|(id, live)| (id.clone(), Arc::clone(live)))
            .collect();
        for (id, live) in held {
            let params = json!({"session_id": live.runtime});
            let Some(catalog) = command_catalog(&gateway, params).await else {
                continue;
            };
            if live.gone.load(Ordering::Acquire) || *locked(&live.commands) == catalog {
                continue;
            }
            let offered = catalog.offered().to_vec();
            *locked(&live.commands) = catalog;
            let update = v2::AvailableCommandsUpdate::new(offered);
            self.sink(&id, &live, Origin::default())
                .change_session(SessionChange::Commands(update))
                .await;
        }
    }

    /// Hands a frame to the session it names, so a slow fold of one session holds up no other.
    async fn route(&self, event: GatewayEvent) {
        match event.kind.as_str() {
            "sessions.changed" => {
                if let Some(hub) = self.me.upgrade() {
                    tokio::spawn(async move { hub.refresh_rows().await });
                }
                return;
            }
            "session.title" => {
                self.retitled(&event).await;
                return;
            }
            "skills.changed" => {
                tokio::spawn(recatalog(self.me.clone()));
                return;
            }
            // It names a request, not a session: every session hears it behind what it already holds.
            "request.cancel" => {
                for route in locked(&self.runtimes).values() {
                    let _ = route.queue.send(Work::Event(event.clone()));
                }
                return;
            }
            _ => {}
        }
        let reclaimed = event.kind == "session.reclaimed";
        let runtime = if reclaimed {
            event.payload["session_id"]
                .as_str()
                .unwrap_or_default()
                .to_string()
        } else {
            event.session_id.clone()
        };
        let mut unplaced = locked(&self.unplaced);
        if let Some(route) = locked(&self.runtimes).get(&runtime) {
            let _ = route.queue.send(Work::Event(event));
            return;
        }
        if !reclaimed && !event.session_id.is_empty() {
            if unplaced.len() == UNPLACED_CAP {
                unplaced.pop_front();
            }
            unplaced.push_back(event);
        }
    }

    async fn heard(&self, id: &str, live: &Held, event: GatewayEvent) {
        live.touch();
        live.fences.fence_at(event.generation);
        live.fences.fence(&event.payload);
        match event.kind.as_str() {
            "request.cancel" => {
                if let Some(request) = event.payload["id"].as_str() {
                    self.withdrawn(request).await;
                }
                return;
            }
            "session.reclaimed" => {
                self.forget(id, live, "reclaimed").await;
                return;
            }
            "session.info" => {
                live.fences.revised(&event.payload);
                if let Some(pending) = event.payload["pending"].as_array() {
                    locked(&live.admissions).pending = pending_prompts(pending);
                }
                locked(&live.settings).update(&event.payload);
                if self.reconfigured(id, live).await {
                    self.changed(id).await;
                }
                return;
            }
            _ => {}
        }
        let _ = live
            .steers
            .subscribe()
            .wait_for(|steers| *steers == 0)
            .await;
        if live.gone.load(Ordering::Acquire) {
            return;
        }
        let was_running = {
            let held = live.transcript.lock().await;
            if event.seq.is_some_and(|seq| held.holds(seq)) {
                return;
            }
            held.running
        };
        if event.kind == "message.start" {
            self.started(id, live, event.admission.as_deref()).await;
            if live.gone.load(Ordering::Acquire) {
                return;
            }
        }
        {
            let sink = self.sink(
                id,
                live,
                Origin {
                    seq: event.seq,
                    recorded_at: None,
                },
            );
            let mut turn = live.turn.lock().await;
            if live.gone.load(Ordering::Acquire) {
                return;
            }
            for item in translate::event(&event, id) {
                if matches!(
                    item,
                    translate::Translated::TurnEnd { .. } | translate::Translated::Failed(_)
                ) {
                    self.link_open_turn(live, &sink).await;
                }
                translate::apply(&sink, &mut turn, item, true).await;
            }
        }
        let running = {
            let mut held = live.transcript.lock().await;
            if let Some(seq) = event.seq {
                held.folded(seq);
            }
            held.running
        };
        if was_running && !running {
            self.bind_unstored(id, live).await;
            live.submits.send_modify(|submits| submits.started = 0);
            live.unadmitted.send_replace(0);
            self.withdraw_asks(id).await;
        }
        if running != was_running {
            self.changed(id).await;
        }
    }

    /// A turn began, whoever sent its prompt: the session is running, and its prompt,
    /// unless Hermes answered this translator's own prompt `streaming`, is recorded now.
    async fn started(&self, id: &str, live: &Held, admission: Option<&str>) {
        live.transcript.lock().await.running = true;
        live.unadmitted
            .send_modify(|unadmitted| *unadmitted = unadmitted.saturating_sub(1));
        let _ = live
            .submits
            .subscribe()
            .wait_for(|submits| submits.in_flight == 0 || submits.started > 0)
            .await;
        let ours = live.submits.send_if_modified(|submits| {
            let ours = submits.started > 0;
            submits.started = submits.started.saturating_sub(1);
            ours
        });
        if ours {
            return;
        }
        if let Some(waiting) = admission.and_then(|admission| admitted_prompt(live, admission)) {
            let entry = self
                .record_prompt(id, live, waiting.shown, waiting.images, None)
                .await;
            locked(&live.admissions).unstored.push(Unstored {
                entry,
                text: waiting.text,
                staged: waiting.staged,
            });
            let _ = waiting.entry.send(Ok(entry));
            return;
        }
        if let Some(text) =
            admission.and_then(|admission| locked(&live.admissions).pending.remove(admission))
        {
            let entry = self
                .record_prompt(id, live, text.clone(), Vec::new(), None)
                .await;
            locked(&live.admissions).unstored.push(Unstored {
                entry,
                text,
                staged: Vec::new(),
            });
            return;
        }
        let stored = self.stored_prompt(id, live).await;
        if live.gone.load(Ordering::Acquire) {
            return;
        }
        let waiting = match &stored {
            Stored::Prompt { text, .. } => {
                // Callers resume from their answers in any order, so the queue is not submission order.
                let stored = StoredPrompt(text);
                let mut waiting = locked_queue(&live.waiting);
                waiting
                    .iter()
                    .position(|queued| stored.is(&queued.text, &queued.staged))
                    .and_then(|at| waiting.remove(at))
            }
            Stored::Synthetic | Stored::Unread => None,
        };
        let row = match &stored {
            Stored::Prompt { row, .. } => Some(*row),
            Stored::Synthetic | Stored::Unread => None,
        };
        match (waiting, stored) {
            (Some(waiting), _) => {
                let entry = self
                    .record_prompt(id, live, waiting.shown, waiting.images, row)
                    .await;
                let _ = waiting.entry.send(Ok(entry));
            }
            (None, Stored::Prompt { text, .. }) => {
                self.record_prompt(id, live, text, Vec::new(), row).await;
            }
            (None, _) => {}
        }
    }

    /// The rows Hermes stored, at their turn's end, for prompts recorded by admission.
    async fn bind_unstored(&self, id: &str, live: &Live) {
        if locked(&live.admissions).unstored.is_empty() {
            return;
        }
        let Stored::Prompt { text, row } = self.stored_prompt(id, live).await else {
            return;
        };
        let mut admissions = locked(&live.admissions);
        let unstored = &mut admissions.unstored;
        let stored = StoredPrompt(&text);
        if let Some(at) = unstored
            .iter()
            .position(|prompt| stored.is(&prompt.text, &prompt.staged))
        {
            live.remember_row(unstored.remove(at).entry, row);
        }
        unstored.clear();
    }

    /// The prompt Hermes stored for the turn just started: no event carries its text.
    async fn stored_prompt(&self, id: &str, live: &Live) -> Stored {
        let scope = profile_scope(self.profile_of(id).as_deref());
        let path = format!("/api/sessions/{id}/messages?order=latest&limit={RECENT_ROWS}{scope}");
        let Some(page) = self.dashboard_get(&path).await else {
            return Stored::Unread;
        };
        let Some(rows) = page["messages"].as_array() else {
            return Stored::Unread;
        };
        let floor = *locked(&live.last_user_row);
        let newest = rows
            .iter()
            .filter_map(|row| Some((row["id"].as_u64()?, prompt_text(row)?)))
            .filter(|(row, _)| *row > floor)
            .max_by_key(|(row, _)| *row);
        let Some((row, text)) = newest else {
            return Stored::Synthetic;
        };
        *locked(&live.last_user_row) = row;
        Stored::Prompt { text, row }
    }

    /// The dashboard's own rows by id, a named profile's tagged with it, which carry the
    /// directory `session.list` omits; empty when it cannot be read.
    async fn dashboard_rows(&self) -> DashboardRows {
        let mut stored = DashboardRows::default();
        for profile in self.roster() {
            if !self
                .dashboard_rows_of(profile.param(), &mut stored.rows)
                .await
            {
                stored.unread.push(profile.param().map(ToString::to_string));
            }
        }
        stored
    }

    /// Whether every page of the profile's rows was read.
    async fn dashboard_rows_of(
        &self,
        profile: Option<&str>,
        rows: &mut HashMap<String, Value>,
    ) -> bool {
        let scope = profile_scope(profile);
        for offset in (0..LISTED).step_by(DASHBOARD_PAGE) {
            let path = format!(
                "/api/sessions?limit={DASHBOARD_PAGE}&offset={offset}&order=recent&min_messages=1&exclude_sources=cron{scope}"
            );
            let Some(page) = self.dashboard_get(&path).await else {
                return false;
            };
            let read = page["sessions"].as_array().cloned().unwrap_or_default();
            let count = read.len();
            for mut row in read {
                if let Some(name) = profile {
                    row[profiles::ROW_KEY] = json!(name);
                }
                if let Some(id) = row["id"].as_str() {
                    rows.insert(id.to_string(), row);
                }
            }
            if count < DASHBOARD_PAGE {
                break;
            }
        }
        true
    }

    async fn fold_stored(
        &self,
        id: &str,
        live: &Live,
        turn: &mut translate::Turn,
        history: &History<'_>,
        from: usize,
        events: &broadcast::Sender<Emitted>,
    ) {
        let History {
            messages,
            todo_state,
            running,
            ..
        } = *history;
        for (recorded_at, item) in translate::history(messages, from, todo_state, id, running) {
            let origin = Origin {
                seq: None,
                recorded_at,
            };
            let sink = Sink {
                session_id: id,
                transcript: &live.transcript,
                events,
                origin,
            };
            let row = match &item {
                translate::Translated::User { row, .. } => *row,
                _ => None,
            };
            let entry = translate::apply(&sink, turn, item, false).await;
            if let (Some(entry), Some(row)) = (entry, row) {
                live.remember_row(entry, row);
            }
        }
        let read = Read::of(
            messages.to_vec(),
            &*live.transcript.lock().await,
            todo_state,
        );
        *locked(&live.read) = Some(read);
    }

    async fn fold_unheard(
        &self,
        id: &str,
        live: &Live,
        turn: &mut translate::Turn,
        history: &History<'_>,
    ) {
        let (unheard, _) = broadcast::channel(1);
        self.fold_stored(id, live, turn, history, 0, &unheard).await;
        let sink = Sink {
            session_id: id,
            transcript: &live.transcript,
            events: &unheard,
            origin: Origin::default(),
        };
        self.relink(&sink).await;
    }

    /// A delivery names no turn and a compression changes rows, so an open bot's chat is read
    /// whole again delivery. A turn this client runs is folded
    /// live, and the row moves again when it ends; so does a turn the resume reports running or
    /// waiting on a request. Only rows extending the last read are folded as heard; a whole
    /// re-read is folded unheard, since the client reads it whole on `transcript_replaced`.
    /// Whether the chat is now what Hermes holds; `false` leaves it for the next change to retry.
    async fn reread_bot(&self, gateway: &Gateway, id: &str) -> bool {
        let rereading = {
            let opening = self.opening(id);
            let _opening = opening.lock().await;
            self.sessions
                .lock()
                .await
                .get(id)
                .cloned()
                .map(Rereading::new)
        };
        let Some(rereading) = rereading else {
            self.replaced(id);
            return true;
        };
        let live = Arc::clone(&rereading.0);
        let before = {
            let transcript = live.transcript.lock().await;
            if transcript.running {
                return false;
            }
            transcript.entries().len()
        };
        let Ok(resumed) = self.resume_stored(gateway, id).await else {
            return false;
        };
        live.subscribed(&resumed);
        let waiting = resumed["open_requests"]
            .as_array()
            .is_some_and(|requests| !requests.is_empty());
        if resumed["running"] == true || waiting {
            return false;
        }
        let messages = translate::resumed_rows(&resumed);
        let todo_state = &resumed["todo_state"];
        let history = History {
            messages: &messages,
            todo_state,
            running: false,
            info: &Value::Null,
        };
        let mut turn = live.turn.lock().await;
        let unshown = {
            let mut transcript = live.transcript.lock().await;
            if transcript.running || transcript.entries().len() != before {
                return false;
            }
            let unshown = locked(&live.read).as_ref().and_then(|read| {
                read.unshown(
                    &transcript,
                    &locked(&live.prompt_rows),
                    &messages,
                    todo_state,
                )
            });
            if unshown.is_none() {
                transcript.truncate(0);
            }
            unshown.map(<[Value]>::len)
        };
        *locked(&live.last_user_row) = newest_user_row(&messages);
        if let Some(unshown) = unshown {
            let from = messages.len() - unshown;
            self.fold_stored(id, &live, &mut turn, &history, from, &self.events)
                .await;
        } else {
            *turn = translate::Turn::default();
            locked(&live.prompt_rows).clear();
            self.fold_unheard(id, &live, &mut turn, &history).await;
        }
        drop(turn);
        if unshown.is_none() {
            self.replaced(id);
        }
        true
    }

    fn replaced(&self, id: &str) {
        self.submissions.forget_answered(id);
        self.announce_replaced(id);
    }

    /// Keeps the answered prompt keys: a reconnect changes no message a key names.
    fn announce_replaced(&self, id: &str) {
        let _ = self.events.send((
            Event::TranscriptReplaced(TranscriptReplacedNotification {
                session_id: id.to_string(),
            }),
            None,
        ));
    }

    /// Hands back the lease on a bot's chat nothing has touched for the idle bound, so a delivery
    /// Hermes has yet to import is not refused and read state.
    /// `true` once the watch is over: let go, replaced, or with no lease it could hand back.
    async fn let_go(&self, id: &str, live: &Held) -> bool {
        let opening = self.opening(id);
        let _opening = opening.lock().await;
        let held = self
            .sessions
            .lock()
            .await
            .get(id)
            .is_some_and(|current| Arc::ptr_eq(current, live));
        if !held || live.gone.load(Ordering::Acquire) {
            return true;
        }
        if live.idle_for() < *locked(&self.bot_idle) {
            return false;
        }
        let asked = self
            .asks
            .find(|asking| asking.asked.session_id == id)
            .or_else(|| {
                self.questions
                    .find(|questioning| questioning.asked.session_id == id)
            })
            .is_some();
        if asked || live.busy().await {
            live.touch();
            return false;
        }
        let Some(subscription) = locked(&live.subscription).clone() else {
            return true;
        };
        let Some(gateway) = self.link.lock().await.clone().filter(|link| link.is_open()) else {
            return true;
        };
        if gateway
            .call(
                "session.detach",
                json!({"session_id": live.runtime, "subscription_id": subscription}),
            )
            .await
            .is_err()
        {
            live.touch();
            return false;
        }
        {
            let mut sessions = self.sessions.lock().await;
            if sessions
                .get(id)
                .is_some_and(|current| Arc::ptr_eq(current, live))
            {
                sessions.remove(id);
            }
        }
        locked(&self.runtimes).remove(&live.runtime);
        gateway.unroute(&live.runtime);
        self.wind_down(id, live, Some(translate::CANCELLED)).await;
        self.keep_last_model(id, live);
        self.changed(id).await;
        true
    }

    fn keep_last_model(&self, id: &str, live: &Live) {
        let model = locked(&live.settings).model.clone();
        if let Some(row) = locked(&self.rows).get_mut(id)
            && !model.is_empty()
        {
            row["model"] = json!(model);
        }
    }

    /// Each profile's canonical chat, none when `profiles.list` cannot be read.
    /// `None` when `profiles.list` could not be read, which is not "no bots": a caller keeps the
    /// rows it holds, since dropping one would also drop its refusals.
    async fn bot_rows(&self, gateway: &Gateway, roster: Option<&Value>) -> Option<Vec<Value>> {
        let stamps = locked(&self.avatar_stamps).clone();
        let mut rows = bots::rows(roster?, &stamps);
        self.described_models.fill(gateway, &mut rows).await;
        for row in &mut rows {
            let Some(id) = row["id"].as_str().map(ToString::to_string) else {
                continue;
            };
            if let Some(stored) = self
                .dashboard_get(&row_path(&id, profiles::row_profile(row)))
                .await
            {
                list::place(row, &stored);
                row["source"] = stored["source"].clone();
            }
            if let Some(headline) = self
                .headline(&id, profiles::row_profile(row).map(ToString::to_string))
                .await
            {
                row[list::HEADLINE_KEY] = json!(headline);
            }
        }
        Some(rows)
    }

    /// Read off the chat's latest rows; `None` when they cannot be read, which leaves
    /// `profiles.list`'s preview to read, and `Some(None)` when the chat shows nothing.
    async fn headline(&self, id: &str, profile: Option<String>) -> Option<Option<String>> {
        let scope = profile_scope(profile.as_deref());
        let path = format!("/api/sessions/{id}/messages?order=latest&limit={HEADLINE_ROWS}{scope}");
        let page = self.dashboard_get(&path).await?;
        let rows = page["messages"].as_array()?;
        match bots::headline(rows) {
            Some(headline) => Some(Some(headline)),
            None if rows.len() < HEADLINE_ROWS => Some(None),
            None => None,
        }
    }

    /// Asks for the transcript as Hermes renders it, which only the gateway's own socket
    /// knows how to send relayed socket
    async fn resume_stored(&self, gateway: &Gateway, id: &str) -> Result<Value, GatewayError> {
        let mut params = self.resume_params(id);
        params[DISPLAY_PROJECTION] = json!(true);
        match gateway.call("session.resume", params).await {
            Err(GatewayError::Rpc { message, .. }) if message.contains(DISPLAY_PROJECTION) => {
                gateway.call("session.resume", self.resume_params(id)).await
            }
            answered => answered,
        }
    }

    /// A bot's chat is resumed under its own `source` and drop
    fn resume_params(&self, id: &str) -> Value {
        let mut params = self.scoped(id, json!({"session_id": id}));
        if let Some(row) = locked(&self.rows).get(id).filter(|row| bots::is_bot(row)) {
            params["source"] = row["source"].clone();
        }
        params
    }

    fn profile_of(&self, id: &str) -> Option<String> {
        locked(&self.rows)
            .get(id)
            .and_then(|row| profiles::row_profile(row).map(ToString::to_string))
    }

    /// A call naming a stored id is answered from its profile's store
    fn scoped(&self, id: &str, mut params: Value) -> Value {
        if let Some(profile) = self.profile_of(id) {
            params["profile"] = json!(profile);
        }
        params
    }

    /// Reads `profiles.list` and keeps its roster; `None` when Hermes cannot answer it.
    async fn read_roster(&self, gateway: &Gateway) -> Option<Value> {
        let answer = gateway.call("profiles.list", json!({})).await.ok()?;
        self.stamp_avatars(gateway, &answer).await;
        let stamps = locked(&self.avatar_stamps).clone();
        let mut roster = profiles::read(&answer);
        for profile in &mut roster {
            profile.avatar_stamp = stamps.get(&profile.name).cloned();
        }
        *locked(&self.roster) = roster;
        Some(answer)
    }

    /// `profiles.list` carries no avatar mtime or hash, so each read hashes the asset itself.
    /// A failed asset read keeps the profile's previous stamp.
    async fn stamp_avatars(&self, gateway: &Gateway, roster: &Value) {
        let mut stamps = HashMap::new();
        for profile in roster["profiles"].as_array().into_iter().flatten() {
            let Some(name) = profile["name"]
                .as_str()
                .filter(|_| profile["has_avatar"] == true)
            else {
                continue;
            };
            let read = gateway
                .call(
                    "profiles.get_asset",
                    json!({"name": name, "asset": "avatar"}),
                )
                .await;
            let stamp = match read {
                Ok(asset) => asset["data"].as_str().map(bots::avatar_stamp),
                Err(_) => locked(&self.avatar_stamps).get(name).cloned(),
            };
            if let Some(stamp) = stamp {
                stamps.insert(name.to_string(), stamp);
            }
        }
        *locked(&self.avatar_stamps) = stamps;
    }

    fn roster(&self) -> Vec<Profile> {
        locked(&self.roster).clone()
    }

    /// One agent per profile, read fresh, so a client connecting after a profile changed sees it.
    pub async fn agents(&self) -> Vec<AdvertisedAgent> {
        if let Ok(gateway) = self.gateway().await {
            self.read_roster(&gateway).await;
        }
        profiles::advertised(&self.roster())
    }

    /// The profile an agent id runs in, reading the roster again before refusing an id it lacks.
    async fn profile_for(&self, agent: Option<&str>) -> Result<Profile, RpcError> {
        let agent = agent.unwrap_or(list::ADAPTER);
        if let Some(profile) = profiles::resolve(&self.roster(), agent) {
            return Ok(profile.clone());
        }
        let gateway = self.gateway().await?;
        self.read_roster(&gateway).await;
        let roster = self.roster();
        profiles::resolve(&roster, agent).cloned().ok_or_else(|| {
            let known: Vec<String> = roster.iter().map(Profile::agent_id).collect();
            RpcError::unknown_agent(
                agent,
                format!("this server has no agent {agent}"),
                Some(&known),
            )
        })
    }

    /// Every profile's rows `session.list` shows, a named profile's tagged with it. A named
    /// profile that cannot be listed is left out, its error beside the rows; the default one
    /// failing fails the list.
    async fn listed_rows(
        &self,
        gateway: &Gateway,
        stored: &DashboardRows,
    ) -> Result<(Vec<Value>, Option<GatewayError>), GatewayError> {
        let mut rows = Vec::new();
        let mut left_out = None;
        for profile in self.roster() {
            let mut params = json!({"limit": LISTED});
            if let Some(name) = profile.param() {
                params["profile"] = json!(name);
            }
            let listed = match gateway.call("session.list", params).await {
                Ok(listed) => listed,
                Err(error) if profile.is_default => return Err(error),
                Err(error) => {
                    tracing::warn!(profile = %profile.name, "listing a profile's sessions: {error}");
                    left_out = Some(error);
                    continue;
                }
            };
            let from = rows.len();
            rows.extend(
                listed["sessions"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter(|row| list::shown(row))
                    .map(|row| {
                        let mut row = row.clone();
                        if let Some(name) = profile.param() {
                            row[profiles::ROW_KEY] = json!(name);
                        }
                        row
                    }),
            );
            if list::live_only(&listed) {
                let held: HashSet<String> = rows[from..]
                    .iter()
                    .filter_map(|row| row["id"].as_str().map(ToString::to_string))
                    .collect();
                let unread = stored
                    .unread
                    .iter()
                    .any(|unread| unread.as_deref() == profile.param());
                let cached;
                let source = if unread {
                    tracing::warn!(profile = %profile.name, "the dashboard's session list could not be read");
                    left_out = Some(GatewayError::Unreachable(anyhow::anyhow!(
                        "the dashboard's session list could not be read"
                    )));
                    cached = locked(&self.rows).clone();
                    &cached
                } else {
                    &stored.rows
                };
                rows.extend(
                    source
                        .iter()
                        .filter(|(id, row)| {
                            !held.contains(*id)
                                && profiles::row_profile(row) == profile.param()
                                && !bots::is_bot(row)
                                && list::shown_unheld(row)
                        })
                        .map(|(_, row)| row.clone()),
                );
            }
        }
        Ok((rows, left_out))
    }

    /// Whether this is a bot's chat, listing once when the row is not known yet.
    async fn refuse_on_bot(&self, id: &str, action: &str) -> Result<(), RpcError> {
        if !locked(&self.rows).contains_key(id) {
            let _ = self.list_sessions(ListSessionsRequest::default()).await;
        }
        let cached = locked(&self.rows).get(id).cloned();
        let is_bot = match cached {
            Some(row) => bots::is_bot(&row),
            None => self
                .dashboard_get(&row_path(id, None))
                .await
                .is_some_and(|stored| bots::is_canonical(&stored)),
        };
        if is_bot {
            return Err(crate::bot::session_is_bot(format!(
                "a bot's chat cannot be {action}: it is the bot's own"
            )));
        }
        Ok(())
    }

    /// The protocol specification's *Files* page, § Fetching a file: a bot's avatar, an image a prompt carried, or
    /// a text file under the dashboard's default directory.
    ///
    /// # Errors
    ///
    /// The request's refusal, as an [`RpcError`].
    pub async fn fetch(&self, params: FetchFileRequest) -> Reply {
        if let Some(path) = file_path(&params.uri) {
            return self.fetch_path(&params, &path).await;
        }
        let Some(profile) = bots::avatar_profile(&params.uri) else {
            let held = locked(&self.uploads).fetched(&params.uri)?;
            let fetched = fetch_answer(&params.uri, held, params.preview, MAX_UPLOAD)?;
            return serde_json::to_value(fetched)
                .map_err(|error| RpcError::internal_error(error.to_string()));
        };
        let gateway = self.gateway().await?;
        let asset = gateway
            .call(
                "profiles.get_asset",
                json!({"name": profile, "asset": "avatar"}),
            )
            .await
            .map_err(|error| gateway_failure(&error))?;
        let (mime, blob) = asset["data"]
            .as_str()
            .and_then(bots::data_url)
            .ok_or_else(|| RpcError::invalid_params(format!("{profile} has no avatar")))?;
        serde_json::to_value(BlobResourceContents::new(blob, &params.uri).mime_type(mime))
            .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// The protocol specification's *Session setup* page, § Pinning or parking a session
    ///
    /// # Errors
    ///
    /// The request's refusal, as an [`RpcError`].
    pub async fn set_mark(&self, params: SetMarkRequest) -> Reply {
        let pinned = match params.mark {
            SessionMark::Pinned => true,
            SessionMark::Unmarked => false,
            other => {
                return Err(RpcError::invalid_params(format!(
                    "Hermes holds no {other:?} mark"
                )));
            }
        };
        self.write_flags(&params.session_id, json!({"pinned": pinned}))
            .await?;
        Ok(json!({}))
    }

    /// The protocol specification's *Session setup* page, § Marking a session read
    ///
    /// # Errors
    ///
    /// The request's refusal, as an [`RpcError`].
    pub async fn mark_read(&self, params: MarkReadRequest) -> Reply {
        self.write_flags(&params.session_id, json!({"unread": false}))
            .await?;
        serde_json::to_value(MarkReadResponse::default())
            .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// A fenced write of the row's flags, then the row as it reads now:
    async fn write_flags(&self, id: &str, flags: Value) -> Result<(), RpcError> {
        let profile = self.profile_of(id);
        let read = row_path(id, profile.as_deref());
        let path = format!("/api/sessions/{id}");
        for _ in 0..WRITE_ATTEMPTS {
            let row = self
                .dashboard_get(&read)
                .await
                .ok_or_else(|| RpcError::unknown_session(id))?;
            let mut body = flags.clone();
            if let Some(profile) = &profile {
                body["profile"] = json!(profile);
            }
            body["request_id"] = json!(Uuid::new_v4().to_string());
            body["expected_revision"] = row["runtime_revision"].clone();
            body["expected_generation"] = row["runtime_generation"].clone();
            match self.dashboard_patch(&path, &body).await? {
                PatchAnswer::Done(_) => {
                    let Some(now) = self.dashboard_get(&read).await else {
                        return Ok(());
                    };
                    if let Some(row) = locked(&self.rows).get_mut(id) {
                        list::place(row, &now);
                    }
                    self.changed(id).await;
                    return Ok(());
                }
                PatchAnswer::Conflict => {}
                PatchAnswer::Refused(status) => {
                    return Err(RpcError::agent_failed(
                        format!("Hermes answered {status} to a session write"),
                        None,
                    ));
                }
            }
        }
        Err(RpcError::agent_failed(
            "Hermes kept moving the session under the write",
            None,
        ))
    }

    /// The dashboard's access cookie, logging in for one when none is held.
    async fn access_cookie(&self) -> Result<String, RpcError> {
        self.dashboard
            .cookie(&self.login)
            .await
            .map_err(|error| RpcError::agent_failed(error.to_string(), None))
    }

    /// A dashboard REST write, logging in again once when the cookie has lapsed.
    async fn dashboard_patch(&self, path: &str, body: &Value) -> Result<PatchAnswer, RpcError> {
        let failed = |error: String| RpcError::agent_failed(error, None);
        for _ in 0..2 {
            let current = self.access_cookie().await?;
            match self
                .login
                .patch(path, &current, body)
                .await
                .map_err(|error| failed(format!("{error:#}")))?
            {
                PatchAnswer::Refused(401 | 403) => {
                    self.dashboard.forget(&current).await;
                }
                answer => return Ok(answer),
            }
        }
        Ok(PatchAnswer::Refused(401))
    }

    /// The push plugin's version, when its routes answer.
    pub fn companion(&self) -> Option<String> {
        locked(&self.companion).clone()
    }

    async fn read_companion(&self) {
        let found = match self.plugin(hyper::Method::GET, "version", None, None).await {
            Ok(PluginAnswer::Done(body)) => body["version"].as_str().map(ToString::to_string),
            Ok(PluginAnswer::Absent) => None,
            Ok(answer) => {
                tracing::warn!("reading the push plugin's version: {answer:?}");
                None
            }
            Err(error) => {
                tracing::warn!("reading the push plugin's version: {}", error.message);
                None
            }
        };
        *locked(&self.companion) = found;
    }

    /// Every profile holds its own plugins, so each listed one gets the install:
    ///
    /// # Errors
    ///
    /// The request's refusal, as an [`RpcError`].
    pub async fn install_push(&self) -> Reply {
        let gateway = self.gateway().await?;
        self.read_roster(&gateway).await;
        for profile in self.roster() {
            install_in(&gateway, &profile).await?;
        }
        self.read_companion().await;
        let version = self.companion().ok_or_else(|| {
            RpcError::agent_failed(
                "Hermes installed the Uniji plugin, but the plugin does not answer",
                Some("Hermes installed the Uniji plugin, but the plugin does not answer"),
            )
        })?;
        Ok(json!({ "version": version }))
    }

    /// companion
    ///
    /// # Errors
    ///
    /// The request's refusal, as an [`RpcError`].
    pub async fn push_register(&self, params: PushRegisterRequest) -> Reply {
        if let Some(why) = uniji_server::push_url::refusal_of(&params.push_url) {
            return Err(RpcError::invalid_params(why));
        }
        let mut bound: Option<Vec<PushEvent>> = None;
        for answer in self.forward_push("push/register", &params).await? {
            let answer: PushRegisterResponse = serde_json::from_value(answer).map_err(|error| {
                RpcError::agent_failed(format!("the Uniji plugin's answer: {error}"), None)
            })?;
            match &mut bound {
                Some(events) => events.retain(|event| answer.events.contains(event)),
                None => bound = Some(answer.events),
            }
        }
        Ok(json!(PushRegisterResponse {
            events: bound.unwrap_or_default()
        }))
    }

    /// Tells the push plugin whether a client is looking, so it pushes only when none is.
    pub async fn presence(&self, params: ClientPresenceNotification) {
        if self.companion().is_none() {
            return;
        }
        let body = json!(params);
        for profile in self.roster() {
            match self
                .plugin(
                    hyper::Method::POST,
                    "presence",
                    profile.param(),
                    Some(&body),
                )
                .await
            {
                Ok(PluginAnswer::Absent) if profile.is_default => *locked(&self.companion) = None,
                Ok(PluginAnswer::Done(_) | PluginAnswer::Absent) => {}
                Ok(answer) => tracing::warn!("reporting presence to the push plugin: {answer:?}"),
                Err(error) => {
                    tracing::warn!("reporting presence to the push plugin: {}", error.message);
                }
            }
        }
    }

    /// What each profile's plugin answered, one at least.
    async fn forward_push(
        &self,
        path: &str,
        params: &impl serde::Serialize,
    ) -> Result<Vec<Value>, RpcError> {
        let verb = format!("_sh.uniji/{path}");
        if self.companion().is_none() {
            return Err(RpcError::method_not_found(&verb));
        }
        let body = json!(params);
        let mut answers = Vec::new();
        for profile in self.roster() {
            match self
                .plugin(hyper::Method::POST, path, profile.param(), Some(&body))
                .await?
            {
                PluginAnswer::Done(answer) => answers.push(answer),
                PluginAnswer::Absent if profile.is_default => *locked(&self.companion) = None,
                PluginAnswer::Absent => {}
                PluginAnswer::Refused(reason) => return Err(RpcError::invalid_params(reason)),
                PluginAnswer::Unauthorized => {
                    return Err(RpcError::agent_failed(
                        "the dashboard refused the session cookie",
                        None,
                    ));
                }
            }
        }
        if answers.is_empty() {
            return Err(RpcError::method_not_found(&verb));
        }
        Ok(answers)
    }

    /// A push plugin route, logging in again once when the cookie has lapsed.
    async fn plugin(
        &self,
        method: hyper::Method,
        path: &str,
        profile: Option<&str>,
        body: Option<&Value>,
    ) -> Result<PluginAnswer, RpcError> {
        let path = match profile {
            Some(profile) => format!(
                "/api/plugins/uniji/{path}?profile={}",
                query_escaped(profile)
            ),
            None => format!("/api/plugins/uniji/{path}"),
        };
        let answer = self.signed_in(method, &path, body).await?;
        PluginAnswer::read(answer, &path)
            .map_err(|error| RpcError::agent_failed(format!("{error:#}"), None))
    }

    /// A dashboard route, logging in again once when the cookie has lapsed.
    async fn signed_in(
        &self,
        method: hyper::Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<RouteAnswer, RpcError> {
        let failed = |error: String| RpcError::agent_failed(error, None);
        for _ in 0..2 {
            let current = self.access_cookie().await?;
            match self
                .login
                .route(method.clone(), path, &current, body)
                .await
                .map_err(|error| failed(format!("{error:#}")))?
            {
                RouteAnswer::Unauthorized => {
                    self.dashboard.forget(&current).await;
                }
                answer => return Ok(answer),
            }
        }
        Ok(RouteAnswer::Unauthorized)
    }

    /// A dashboard REST read, logging in again once when the cookie has lapsed.
    async fn dashboard_get(&self, path: &str) -> Option<Value> {
        for _ in 0..2 {
            let current = match self.dashboard.cookie(&self.login).await {
                Ok(current) => current,
                Err(error) => {
                    tracing::warn!("logging in to read {path}: {error}");
                    return None;
                }
            };
            match self.login.get(path, &current).await {
                Ok(Some(body)) => return Some(body),
                Ok(None) => self.dashboard.forget(&current).await,
                Err(error) => {
                    tracing::warn!("reading {path}: {error:#}");
                    return None;
                }
            }
        }
        None
    }

    /// Hermes announced a change to its session list: rows it has added or renamed reach clients.
    async fn refresh_rows(&self) {
        if self.refreshing.swap(true, Ordering::AcqRel) {
            self.stale.store(true, Ordering::Release);
            return;
        }
        loop {
            self.stale.store(false, Ordering::Release);
            self.relist().await;
            if !self.stale.swap(false, Ordering::AcqRel) {
                break;
            }
        }
        self.refreshing.store(false, Ordering::Release);
    }

    async fn relist(&self) {
        if locked(&self.rows).is_empty() {
            return;
        }
        let Some(gateway) = self.link.lock().await.clone().filter(|link| link.is_open()) else {
            return;
        };
        let roster = self.read_roster(&gateway).await;
        let stored = self.dashboard_rows().await;
        let Ok((listed, _)) = self.listed_rows(&gateway, &stored).await else {
            return;
        };
        let bots_now = self.bot_rows(&gateway, roster.as_ref()).await;
        let roster_read = bots_now.is_some();
        let bots_now = bots_now.unwrap_or_default();
        let mut moved = Vec::new();
        let mut gone = Vec::new();
        let mut rewritten = Vec::new();
        {
            let mut cache = locked(&self.rows);
            for mut row in listed {
                let Some(id) = row["id"].as_str().map(ToString::to_string) else {
                    continue;
                };
                let id = id.as_str();
                if let Some(placed) = stored.rows.get(id).or_else(|| cache.get(id)) {
                    list::place(&mut row, placed);
                }
                let same = cache.get(id).is_some_and(|held| {
                    ["title", "message_count"]
                        .iter()
                        .chain(list::PLACED)
                        .all(|key| held.get(key) == row.get(key))
                });
                if !same {
                    cache.insert(id.to_string(), row);
                    moved.push(id.to_string());
                }
            }
            for row in &bots_now {
                let Some(id) = row["id"].as_str() else {
                    continue;
                };
                let held = cache.get(id);
                if held.is_some_and(|held| {
                    held["message_count"] != row["message_count"]
                        || held["last_active"] != row["last_active"]
                }) {
                    rewritten.push(id.to_string());
                }
                if held != Some(row) {
                    cache.insert(id.to_string(), row.clone());
                    moved.push(id.to_string());
                }
            }
            cache.retain(|id, row| {
                let kept = !roster_read
                    || !bots::is_bot(row)
                    || bots_now.iter().any(|now| now["id"] == id.as_str());
                if !kept {
                    gone.push(id.clone());
                }
                kept
            });
        }
        for id in moved {
            self.changed(&id).await;
        }
        for id in rewritten {
            if !self.reread_bot(&gateway, &id).await
                && let Some(row) = locked(&self.rows).get_mut(&id)
            {
                row["message_count"] = Value::Null;
            }
        }
        for id in gone {
            let seq = self.list_seq.fetch_add(1, Ordering::AcqRel) + 1;
            let _ = self.events.send((
                Event::SessionDeleted(SessionDeletedNotification { session_id: id }),
                Some(seq),
            ));
        }
    }

    async fn retitled(&self, event: &GatewayEvent) {
        let (Some(id), Some(title)) = (
            event.payload["session_id"].as_str(),
            event.payload["title"].as_str(),
        ) else {
            return;
        };
        if let Some(row) = locked(&self.drafts).get_mut(id) {
            row["title"] = json!(title);
        }
        let known = {
            let mut cache = locked(&self.rows);
            cache.get_mut(id).map(|row| row["title"] = json!(title))
        };
        if known.is_some() {
            self.changed(id).await;
        }
    }

    /// The turn is over, so nobody can still answer its approvals or clarifies.
    async fn withdraw_asks(&self, id: &str) {
        let of_the_turn = |session_id: &str, scope| session_id == id && scope == AskScope::Turn;
        for (asking, outcome) in
            self.withdraw_permissions(|asking, scope| of_the_turn(&asking.asked.session_id, scope))
        {
            self.decided(&asking.asked, &outcome).await;
        }
        for (questioning, response) in self.withdraw_questions(|questioning, scope| {
            of_the_turn(&questioning.asked.session_id, scope)
        }) {
            self.answered(&questioning.asked, &response).await;
        }
    }
}

/// Holds the gateway weakly: a dropped hub must drop its gateway, whose last
/// sender going is what closes the dashboard socket.
async fn pump(
    hub: Weak<Hub>,
    gateway: Weak<Gateway>,
    mut inbound: tokio::sync::mpsc::UnboundedReceiver<Inbound>,
) {
    while let Some(frame) = inbound.recv().await {
        let (Some(hub), Some(gateway)) = (hub.upgrade(), gateway.upgrade()) else {
            return;
        };
        match frame {
            Inbound::Event(event) => hub.route(event).await,
            Inbound::Request { id, method, params } => {
                hub.route_request(&gateway, id, &method, params);
            }
            Inbound::Closed(why) => {
                tracing::debug!(?why, "the gateway socket closed");
                hub.dropped(&gateway).await;
                return;
            }
        }
    }
}

/// Boxed for the reason [`reconnect`] is: the catalog read can open the gateway.
fn recatalog(hub: Weak<Hub>) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send>> {
    Box::pin(async move {
        if let Some(hub) = hub.upgrade() {
            hub.recatalog().await;
        }
    })
}

/// Folds what the pump routed to one session, in order, until its route is dropped.
async fn let_go_when_idle(hub: Weak<Hub>, id: String, live: Held) {
    loop {
        let Some(bound) = hub.upgrade().map(|hub| *locked(&hub.bot_idle)) else {
            return;
        };
        tokio::time::sleep(bound.saturating_sub(live.idle_for())).await;
        let Some(hub) = hub.upgrade() else { return };
        if hub.let_go(&id, &live).await {
            return;
        }
    }
}

async fn fold_queue(
    hub: Weak<Hub>,
    id: String,
    live: Held,
    mut queue: mpsc::UnboundedReceiver<Work>,
) {
    while let Some(work) = queue.recv().await {
        let Some(hub) = hub.upgrade() else { return };
        match work {
            Work::Request {
                gateway,
                id: request,
                ..
            } if live.gone.load(Ordering::Acquire) => {
                gateway.refuse(&request);
            }
            _ if live.gone.load(Ordering::Acquire) => {}
            Work::Event(event) => hub.heard(&id, &live, event).await,
            Work::Request {
                gateway,
                id: request,
                method,
                params,
            } if method == "clarify" => hub.clarify(&gateway, &id, &live, request, &params).await,
            Work::Request {
                gateway,
                id: request,
                params,
                ..
            } => hub.requested(&gateway, &id, &live, request, params).await,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::testing::FakeHermes;

    #[test]
    fn a_stored_prompt_is_its_text_or_its_caption_and_the_images_staged_with_it() {
        let staged = |paths: &[&str]| paths.iter().map(ToString::to_string).collect::<Vec<_>>();
        let both = staged(&["/h/my shot.png", "/h/upload_1.png"]);
        let rewritten = StoredPrompt(
            "What is this?\n@image:/h/upload_1.png\n@image:\"/h/my shot.png\"\n[screenshot]\n[screenshot]",
        );

        assert!(rewritten.is("What is this?", &both));
        assert!(!rewritten.is("What is this?", &staged(&["/h/upload_1.png"])));
        assert!(!rewritten.is("What?", &both));
        assert!(StoredPrompt("What is this?").is("What is this?", &both));
        let literal = "Hermes writes\n@image:/h/a.png";
        assert!(StoredPrompt(literal).is(literal, &[]));
        assert!(!StoredPrompt(literal).is("Hermes writes", &[]));
        let appended = format!("{literal}\n@image:/h/upload_1.png\n[screenshot]");
        assert!(StoredPrompt(&appended).is(literal, &staged(&["/h/upload_1.png"])));
    }

    #[test]
    fn only_the_prompts_queued_when_the_turn_was_interrupted_are_taken() {
        let prompt = |id| Waiting {
            id,
            admission: None,
            text: String::new(),
            shown: String::new(),
            images: Vec::new(),
            staged: Vec::new(),
            entry: oneshot::channel().0,
        };
        let mut waiting: VecDeque<Waiting> = [2, 3].map(prompt).into();

        let taken = take_queued(&mut waiting, &[1, 2]);

        let ids = |prompts: &mut dyn Iterator<Item = &Waiting>| -> Vec<u64> {
            prompts.map(|prompt| prompt.id).collect()
        };
        assert_eq!(ids(&mut taken.iter()), [2], "1 started meanwhile");
        assert_eq!(ids(&mut waiting.iter()), [3], "3 was queued meanwhile");
    }

    #[test]
    fn a_profile_name_is_escaped_in_the_query() {
        assert_eq!(
            row_path("s1", Some("ops & dev=1")),
            "/api/sessions/s1?profile=ops%20%26%20dev%3D1"
        );
        assert_eq!(
            row_path("s1", Some("ops-2_b.c~")),
            "/api/sessions/s1?profile=ops-2_b.c~"
        );
    }

    #[tokio::test]
    async fn a_call_that_finds_the_socket_closed_first_reads_the_list_again() {
        let fake = FakeHermes::start("operator", "secret").await;
        fake.play(include_str!("../tests/fixtures/recorded.tape.jsonl"));
        let hub = Hub::connect(Login {
            url: fake.url(),
            username: "operator".into(),
            password: "secret".into(),
        })
        .await
        .expect("connects");
        let listed = hub
            .list_sessions(ListSessionsRequest::default())
            .await
            .expect("lists");
        let mut rows: Vec<Value> = locked(&hub.rows).values().cloned().collect();
        let id = listed["sessions"][0]["sessionId"]
            .as_str()
            .expect("a session")
            .to_string();
        let row = rows
            .iter_mut()
            .find(|row| row["id"] == id.as_str())
            .expect("its row");
        row["title"] = json!("Renamed while away");
        let (unpumped, _inbound) = hub.dial().await.expect("dials");
        *hub.link.lock().await = Some(Arc::clone(&unpumped));
        fake.drop_connections();
        tokio::time::timeout(Duration::from_secs(5), async {
            while unpumped.is_open() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the socket closes");
        let mut events = hub.events();

        fake.answer_next("session.list", Ok(json!({"sessions": rows})));
        hub.gateway().await.expect("a gateway");

        let renamed = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Ok((Event::SessionChanged(changed), _)) = events.recv().await
                    && changed.session.title == "Renamed while away"
                {
                    return changed.session.id;
                }
            }
        })
        .await
        .expect("the row reaches clients");
        assert_eq!(renamed, id);
    }

    #[tokio::test]
    async fn a_resume_answered_on_a_socket_that_then_dropped_holds_no_session() {
        let fake = FakeHermes::start("operator", "secret").await;
        fake.play(include_str!("../tests/fixtures/recorded.tape.jsonl"));
        let hub = Hub::connect(Login {
            url: fake.url(),
            username: "operator".into(),
            password: "secret".into(),
        })
        .await
        .expect("connects");
        let gateway = hub.gateway().await.expect("a gateway");

        fake.drop_connections();
        tokio::time::timeout(Duration::from_secs(5), async {
            while gateway.is_open() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the socket closes");
        let held = hub
            .hold(&gateway, "s1", "r1".into(), History::EMPTY, &[])
            .await;

        assert!(held.is_err());
        assert!(hub.sessions.lock().await.is_empty());
        assert!(locked(&hub.runtimes).is_empty());
    }
}
