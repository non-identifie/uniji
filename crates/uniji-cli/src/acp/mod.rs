//! `uniji acp`: an editor that starts its agent over stdio reaches a Uniji session, local or
//! on a server the daemon relays.
//!
//! Editors speak ACP v1, and the daemon the Uniji protocol, which is ACP v2's, so this is
//! not a splice: it is a client of the daemon that plays a one-client ACP v1 agent toward
//! its editor, and lowers each session's stream to v1 as it goes (`lower`).

mod lifecycle;
mod lower;
mod media;
mod questions;
mod subagents;
mod terminals;

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use agent_client_protocol::v1::schema::{
    CancelNotification, CloseSessionRequest, CloseSessionResponse, CompleteElicitationNotification,
    DeleteSessionRequest, DeleteSessionResponse, ForkSessionRequest, ForkSessionResponse,
    InitializeRequest, InitializeResponse, ListSessionsRequest, ListSessionsResponse,
    LoadSessionRequest, LoadSessionResponse, NewSessionRequest, NewSessionResponse, PromptRequest,
    PromptResponse, ResumeSessionRequest, ResumeSessionResponse, SessionNotification,
    SessionUpdate, SetSessionConfigOptionRequest, SetSessionConfigOptionResponse,
    SetSessionTitleRequest, SetSessionTitleResponse, StopReason,
};
use agent_client_protocol::v1::{ConnectionTo, Responder};
use agent_client_protocol::{Agent, Client, ConnectTo as _, Lines};
use anyhow::Result;
use futures::Stream;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt as _, AsyncRead, AsyncWrite, AsyncWriteExt as _, BufReader};
use tokio::sync::{mpsc, oneshot};
use uniji_client::questions::{Heard, Questions};
use uniji_client::{DaemonWriter, Incoming, LineReader, UnixLink};
use uniji_protocol::envelope::{Envelope, RequestId, ResponsePayload, RpcError};
use uniji_protocol::initialize::{
    InitializeRequest as DaemonInitialize, InitializeRequestExt as _,
};
use uniji_protocol::method::{FILE_FETCH, OPEN_SESSION, PAGE};
use uniji_protocol::notification::{SERVER_STOPPING, SESSION_CHANGED};
use uniji_protocol::question::{CANCEL_REQUEST, COMPLETE_ELICITATION};
use uniji_protocol::sequence::Seq;
use uniji_protocol::session::OpenSessionResponse;
use uniji_protocol::update::{EntryMeta, SESSION_UPDATE, SessionUpdateNotification};

use crate::exit::{ExitKind, Failure};

use lower::Lowering;
use questions::{Asked, Lowered, Shows};
use subagents::Place;

/// The ACP versions the editor side speaks.
const SUPPORTED: [u64; 1] = [1];

/// ACP v2's `-32022`. The SDK's v1 agent answers a newer version with v1, so a v2 editor is
/// refused before the SDK reads its `initialize`.
const UNSUPPORTED_PROTOCOL_VERSION: i64 = -32022;

/// How long what is already answered has to reach the editor once either side closed.
const DRAIN: std::time::Duration = std::time::Duration::from_secs(1);

/// How long an image waits on the daemon before it is sent as the link it was, since every
/// update behind it waits too.
const FETCH_WITHIN: std::time::Duration = std::time::Duration::from_secs(30);

/// JSON-RPC's `-32602`, which a server that replays no history refuses a replay with.
const INVALID_PARAMS: i32 = -32602;

/// JSON-RPC's `-32603`, a failed turn's code when its agent gave none.
const INTERNAL_ERROR: i32 = -32603;

/// ACP's `-32800`: a prompt that left before the daemon handed it to the agent.
const REQUEST_CANCELLED: i32 = -32800;

#[derive(clap::Args)]
pub(crate) struct AcpArgs {
    /// The agent the editor's new sessions start on, by the id the daemon declares.
    /// Defaults to the daemon's default; an editor lists one entry per agent it wants.
    #[arg(long, value_name = "ID")]
    agent: Option<String>,
}

/// [`serve`] on the process's standard input and output.
pub(crate) async fn run(args: AcpArgs, instance: &uniji_config::Instance) -> Result<()> {
    serve(
        instance,
        args.agent,
        crate::connect::detached_stdin(),
        tokio::io::stdout(),
    )
    .await
}

/// Serves the editor on `input` and `output` until either it or the daemon closes.
/// Never starts a daemon: one an editor started would die with it.
///
/// # Errors
///
/// When nothing listens and no supervisor job runs the daemon, naming
/// `uniji-service install`; when the daemon refuses the handshake, or closes the connection
/// before the editor does; when the editor's connection fails.
pub async fn serve(
    instance: &uniji_config::Instance,
    agent_named: Option<String>,
    input: impl AsyncRead + Unpin + Send + 'static,
    output: impl AsyncWrite + Unpin + Send + 'static,
) -> Result<()> {
    let Some(stream) = uniji_client::daemon::reach_socket(instance).await? else {
        return Err(Failure::error(
            ExitKind::NoDaemon,
            format!(
                "no Uniji daemon is running at {}, and `uniji acp` starts none: \
                 run `uniji-service install` on this host so a supervisor keeps one up",
                instance.socket().display()
            ),
        ));
    };
    let daemon = uniji_client::handshake_with(
        UnixLink::new(stream),
        DaemonInitialize::uniji_client(crate::client_implementation()).showing_urls(),
    )
    .await?;
    let bridge = Arc::new(Bridge::new(daemon.writer, agent_named));

    let (lines, written) = mpsc::unbounded_channel::<String>();
    let writing = tokio::spawn(write_lines(written, output));
    let outgoing = futures::sink::unfold(lines.clone(), async |lines, line: String| {
        lines.send(line).map_err(std::io::Error::other)?;
        Ok::<_, std::io::Error>(lines)
    });
    let transport = Lines::new(Box::pin(outgoing), editor_lines(input, lines));

    let (editor, connected) = oneshot::channel();
    let served = agent(&bridge, editor).connect_to(transport);
    let ended = tokio::select! {
        served = served => {
            served.map_err(|error| anyhow::anyhow!("the editor's connection failed: {error}"))
        }
        closed = pump(&bridge, daemon.lines, connected) => closed,
    };
    drop(bridge);
    let _ = tokio::time::timeout(DRAIN, writing).await;
    ended
}

async fn write_lines(
    mut lines: mpsc::UnboundedReceiver<String>,
    mut output: impl AsyncWrite + Unpin,
) -> std::io::Result<()> {
    while let Some(line) = lines.recv().await {
        output.write_all(line.as_bytes()).await?;
        output.write_all(b"\n").await?;
        output.flush().await?;
    }
    Ok(())
}

/// The editor's lines, less an `initialize` asking a newer version, which is refused here.
fn editor_lines(
    input: impl AsyncRead + Unpin + Send + 'static,
    refusals: mpsc::UnboundedSender<String>,
) -> impl Stream<Item = std::io::Result<String>> + Send + 'static {
    futures::stream::unfold(BufReader::new(input), move |mut input| {
        let refusals = refusals.clone();
        async move {
            loop {
                let mut bytes = Vec::new();
                match input.read_until(b'\n', &mut bytes).await {
                    Ok(0) => return None,
                    Ok(_) => {}
                    Err(error) => return Some((Err(error), input)),
                }
                let line = String::from_utf8_lossy(&bytes).trim_end().to_owned();
                match refusal(&line) {
                    Some(refused) => {
                        let _ = refusals.send(refused);
                    }
                    None => return Some((Ok(line), input)),
                }
            }
        }
    })
}

fn refusal(line: &str) -> Option<String> {
    let message: Value = serde_json::from_str(line).ok()?;
    if message["method"] != "initialize" {
        return None;
    }
    let requested = message["params"]["protocolVersion"].as_u64()?;
    if SUPPORTED.iter().all(|version| requested <= *version) {
        return None;
    }
    Some(
        json!({"jsonrpc": "2.0", "id": message["id"], "error": {
            "code": UNSUPPORTED_PROTOCOL_VERSION,
            "message": "Unsupported protocol version",
            "data": {"requested": requested, "supported": SUPPORTED},
        }})
        .to_string(),
    )
}

/// What the bridge holds between the editor's requests and the daemon's lines.
#[derive(Debug)]
struct Bridge {
    writer: tokio::sync::Mutex<DaemonWriter>,
    waiting: Mutex<HashMap<RequestId, Waiter>>,
    sessions: Mutex<HashMap<String, Session>>,
    /// The sessions a list or a creation on this connection named, which the daemon's hub
    /// routes to the server holding them; any other goes to its core.
    named: Mutex<HashSet<String>>,
    shows: Mutex<Shows>,
    questions: Mutex<Questions>,
    /// The editor's request for each question asked of it, withdrawn by a send. The sender sent is
    /// answered once the withdrawal is on its way to the editor.
    withdrawals: Mutex<HashMap<RequestId, oneshot::Sender<oneshot::Sender<()>>>>,
    /// Held while a session is loaded or resumed: a second load starts once the first settled.
    loads: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// The questions of a session the editor is loading, asked once its load is answered.
    opening: Mutex<HashMap<String, Vec<Asked>>>,
    /// The URL elicitations the editor was asked, until the daemon completes them.
    pages: Mutex<HashSet<String>>,
    turn_ids: AtomicU64,
    /// The daemon's lines are no longer read, so no fetch is answered.
    read_closed: AtomicBool,
    /// The daemon's agent a new session starts on, its default when absent.
    agent: Option<String>,
}

#[derive(Debug)]
enum Waiter {
    Plain(oneshot::Sender<ResponsePayload>),
    /// A page of the session list, whose rows are read in order with those pushed.
    List(oneshot::Sender<ResponsePayload>),
    /// What the stream's next update waits on, so answered as it arrives.
    Fetch(oneshot::Sender<ResponsePayload>),
    /// The editor's prompt, whose answer names the `user_message` the editor already shows.
    Prompt {
        session: String,
        turn: u64,
        answered: oneshot::Sender<ResponsePayload>,
    },
    /// A session's snapshot, whose transcript holds every entry update raised before its
    /// answer.
    Snapshot {
        session: String,
        answered: oneshot::Sender<ResponsePayload>,
    },
}

#[derive(Debug, Default)]
struct Session {
    place: Place,
    /// The editor's load of the session, or of the one above it, is not answered.
    loading: bool,
    lowering: Lowering,
    /// The editor's prompts not yet answered, each answered on its turn's `idle`.
    turns: HashMap<u64, Turn>,
    /// The prompts of `turns` the daemon inserted, in the order it did: the first one's turn
    /// is the one a turn's `idle` ends.
    inserted: VecDeque<Inserted>,
    replayed: Replayed,
    held: Vec<SessionUpdate>,
    own: HashSet<String>,
    /// The session's updates while its transcript is read, less the entry updates raised
    /// before the read's answer, shown once the transcript is; or while it is unplaced.
    reading: Option<Vec<SessionUpdateNotification>>,
    /// The `seq` of the transcript read: an update at or below it is already shown.
    shown: Option<Seq>,
    /// The title the editor was last sent, which a row's other changes leave unsent.
    title: Option<String>,
}

#[derive(Debug)]
struct Turn {
    ended: oneshot::Sender<Value>,
    /// The editor shows the prompt, as it does not once it loads the session over it.
    shown: bool,
}

#[derive(Debug)]
struct Inserted {
    turn: u64,
    /// The `user_message` it was recorded as.
    message: Option<String>,
    /// Inserted before the load now running, whose transcript therefore holds it.
    before_load: bool,
}

/// What a load reads of the turns its session's prompts wait on. A turn's `idle` alone does not
/// say which turn it ends here, since the daemon leaves out one its replay covers.
#[derive(Debug, Default)]
struct Replayed {
    open: Vec<String>,
    /// What ended each `user_message`'s turn, shaped as the `idle` that would have.
    ends: HashMap<String, Value>,
    error: Option<Value>,
    states: Vec<Value>,
}

impl Replayed {
    fn read(&mut self, entry: &Value) {
        match entry["sessionUpdate"].as_str() {
            // One raised just before the replay is read again in its place there.
            Some("user_message") => {
                if let Some(message) = entry["messageId"].as_str() {
                    self.ends.remove(message);
                    self.open.retain(|open| open != message);
                    self.open.push(message.to_owned());
                }
            }
            Some("_sh.uniji/error") => self.error = Some(turn_error(entry)),
            Some("_sh.uniji/turn_end") => {
                let mut end = json!({"stopReason": entry["stopReason"]});
                if let Some(error) = self.error.take() {
                    end["error"] = error;
                }
                let closed = self.open.drain(..).map(|message| (message, end.clone()));
                self.ends.extend(closed);
            }
            _ => {}
        }
    }
}

/// A turn's error as its `idle` carries it, from the entry that recorded it.
fn turn_error(entry: &Value) -> Value {
    if entry["failure"].is_object() {
        return json!({"code": INTERNAL_ERROR, "message": entry["message"],
            "data": {"sessionFailure": entry["failure"]}});
    }
    let code = entry["code"].as_str();
    match code.and_then(|code| code.parse::<i32>().ok()) {
        Some(code) => json!({"code": code, "message": entry["message"]}),
        None => json!({"code": INTERNAL_ERROR, "message": entry["message"],
            "data": {"code": code}}),
    }
}

impl Session {
    /// The editor starts over on the session, whose prompts still wait on their turns.
    fn reloading(held: Option<Self>) -> Self {
        let mut held = held.unwrap_or_default();
        for turn in held.turns.values_mut() {
            turn.shown = false;
        }
        for prompt in &mut held.inserted {
            prompt.before_load = true;
        }
        Self {
            loading: true,
            turns: held.turns,
            inserted: held.inserted,
            ..Self::default()
        }
    }

    fn end_next(&mut self, idle: &Value) {
        if let Some(prompt) = self.inserted.pop_front() {
            self.end(&prompt, idle);
        }
    }

    fn end(&mut self, prompt: &Inserted, idle: &Value) {
        if let Some(turn) = self.turns.remove(&prompt.turn) {
            let _ = turn.ended.send(idle.clone());
        }
    }

    /// The load is over: answers each prompt whose turn ended during it, from the transcript
    /// when it was `read`, else from each `idle` in turn.
    fn answer_replayed(&mut self, read: bool) {
        let Replayed {
            open,
            mut ends,
            states,
            ..
        } = std::mem::take(&mut self.replayed);
        let ended = |state: &&Value| state["state"] == "idle" && !state["stopReason"].is_null();
        if !read {
            for idle in states.iter().filter(ended) {
                self.end_next(idle);
            }
            return;
        }
        // A prompt a rewind took off the transcript has no other end than the session's `idle`.
        let resting = states.last().filter(|state| state["state"] == "idle");
        let gone = resting.map(|last| states.iter().rfind(ended).unwrap_or(last));
        for prompt in std::mem::take(&mut self.inserted) {
            let message = prompt.message.as_ref();
            let end = message.and_then(|id| ends.remove(id)).or_else(|| {
                let missing = prompt.before_load && message.is_none_or(|id| !open.contains(id));
                gone.filter(|_| missing).cloned()
            });
            match end {
                Some(end) => self.end(&prompt, &end),
                None => self.inserted.push_back(prompt),
            }
        }
        if self.turns.len() > self.inserted.len() {
            self.replayed.ends = ends;
        }
    }

    /// The daemon inserted the prompt of `turn`, whose turn a load may have read the end of
    /// before this was heard.
    fn insert(&mut self, turn: u64, message: Option<&str>) {
        if !self.turns.contains_key(&turn) {
            return;
        }
        let prompt = Inserted {
            turn,
            message: message.map(str::to_owned),
            before_load: false,
        };
        let ended = message
            .filter(|_| !self.loading)
            .and_then(|id| self.replayed.ends.remove(id));
        match ended {
            Some(end) => self.end(&prompt, &end),
            None => self.inserted.push_back(prompt),
        }
    }

    fn unplaced() -> Self {
        Self {
            place: Place::Unplaced(None),
            reading: Some(Vec::new()),
            ..Self::default()
        }
    }

    /// A prompt the editor shows is not yet inserted, so a user message may be its own.
    fn inserting(&self) -> bool {
        self.turns
            .iter()
            .any(|(id, turn)| turn.shown && self.inserted.iter().all(|prompt| prompt.turn != *id))
    }
}

impl Bridge {
    fn new(writer: DaemonWriter, agent: Option<String>) -> Self {
        Self {
            writer: tokio::sync::Mutex::new(writer),
            waiting: Mutex::default(),
            sessions: Mutex::default(),
            named: Mutex::default(),
            shows: Mutex::default(),
            questions: Mutex::default(),
            withdrawals: Mutex::default(),
            loads: Mutex::default(),
            opening: Mutex::default(),
            pages: Mutex::default(),
            turn_ids: AtomicU64::new(0),
            read_closed: AtomicBool::new(false),
            agent,
        }
    }

    fn questions(&self) -> std::sync::MutexGuard<'_, Questions> {
        self.questions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn waiting(&self) -> std::sync::MutexGuard<'_, HashMap<RequestId, Waiter>> {
        self.waiting.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn withdrawals(
        &self,
    ) -> std::sync::MutexGuard<'_, HashMap<RequestId, oneshot::Sender<oneshot::Sender<()>>>> {
        self.withdrawals
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    async fn load_alone(&self, session: &str) -> tokio::sync::OwnedMutexGuard<()> {
        let load = {
            let mut loads = self.loads.lock().unwrap_or_else(PoisonError::into_inner);
            Arc::clone(loads.entry(session.to_owned()).or_default())
        };
        load.lock_owned().await
    }

    fn opening(&self) -> std::sync::MutexGuard<'_, HashMap<String, Vec<Asked>>> {
        self.opening.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn pages(&self) -> std::sync::MutexGuard<'_, HashSet<String>> {
        self.pages.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn reply(&self, reply: &Envelope) {
        let _ = self.writer.lock().await.reply(reply).await;
    }

    fn shows(&self) -> Shows {
        *self.shows.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn named(&self) -> std::sync::MutexGuard<'_, HashSet<String>> {
        self.named.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn list(&self, params: Value) -> Result<Value, agent_client_protocol::Error> {
        let (answered, answer) = oneshot::channel();
        self.send("session/list", params, Waiter::List(answered))
            .await?;
        let listed = settled(answer.await)?;
        self.named().extend(
            listed["sessions"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|row| !is_subagent(row))
                .filter_map(|row| row["sessionId"].as_str().map(str::to_owned)),
        );
        Ok(listed)
    }

    /// Lists until `session` is named, archived or not, so the hub routes it to a relayed
    /// server holding it even when the editor opens it without listing first.
    async fn name(&self, session: &str) -> Result<(), agent_client_protocol::Error> {
        self.refuse_subagent(session)?;
        let mut params = json!({"archived": "include"});
        while !self.named().contains(session) {
            let listed = self.list(params).await?;
            let Some(cursor) = listed["nextCursor"].as_str() else {
                break;
            };
            params = json!({"archived": "include", "cursor": cursor});
        }
        self.refuse_subagent(session)
    }

    /// v1 lets an editor send nothing for a sub-agent but its cancel.
    fn refuse_subagent(&self, session: &str) -> Result<(), agent_client_protocol::Error> {
        match self.sessions().get(session).map(|held| &held.place) {
            Some(Place::Child(_) | Place::Hidden | Place::Unplaced(Some(_))) => {
                Err(agent_client_protocol::Error::invalid_params()
                    .data(format!("session {session} is a sub-agent's")))
            }
            _ => Ok(()),
        }
    }

    /// Reads the list for the sub-agents running now, whose rows are placed as they are read,
    /// then for the ended ones above them, which no list holds.
    async fn list_subagents(&self, editor: &ConnectionTo<Client>) {
        let mut params = json!({});
        loop {
            let listed = match self.list(params).await {
                Ok(listed) => listed,
                Err(error) => {
                    dropped("the sub-agents the session list holds", &error);
                    break;
                }
            };
            let Some(cursor) = listed["nextCursor"].as_str() else {
                break;
            };
            params = json!({"cursor": cursor});
        }
        let mut read = HashSet::new();
        loop {
            let missing = subagents::missing_parents(&self.sessions());
            let Some(id) = missing
                .into_iter()
                .find(|id| !self.named().contains(id) && !read.contains(id))
            else {
                break;
            };
            self.read_parent(&id).await;
            read.insert(id);
        }
        subagents::place_known(&mut self.sessions(), editor, self.shows());
    }

    /// Reads whose sub-agent each session `update`'s call names is: the call alone does not say,
    /// since a fork's history holds its source's calls.
    async fn read_parents(&self, update: &Value) {
        if !self.shows().subagents {
            return;
        }
        let strangers = subagents::strangers(&self.sessions(), update);
        for id in strangers {
            self.read_parent(&id).await;
        }
    }

    /// A sub-agent's transcript opens on the message its parent delegated with.
    async fn read_parent(&self, id: &str) {
        let first = json!({"sessionId": id, "before": 2, "limit": 1});
        let Some(page) = self.fetch(PAGE, first).await else {
            return;
        };
        let opening = &page["transcript"][0]["body"];
        if opening["sessionUpdate"] == "session_message"
            && let Some(parent) = opening["senderSessionId"].as_str()
        {
            subagents::started_by(&mut self.sessions(), id, parent.to_owned());
        }
    }

    fn sessions(&self) -> std::sync::MutexGuard<'_, HashMap<String, Session>> {
        self.sessions.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn request(
        &self,
        method: &'static str,
        params: Value,
    ) -> Result<Value, agent_client_protocol::Error> {
        let (answered, answer) = oneshot::channel();
        self.send(method, params, Waiter::Plain(answered)).await?;
        settled(answer.await)
    }

    async fn send(
        &self,
        method: &'static str,
        params: Value,
        waiter: Waiter,
    ) -> Result<RequestId, agent_client_protocol::Error> {
        let mut writer = self.writer.lock().await;
        let id = writer.next_id();
        self.waiting().insert(id.clone(), waiter);
        if let Err(error) = writer.send_method(method, params).await {
            self.waiting().remove(&id);
            return Err(daemon_gone(&error));
        }
        Ok(id)
    }

    async fn notify(
        &self,
        method: &str,
        params: Value,
    ) -> Result<(), agent_client_protocol::Error> {
        self.writer
            .lock()
            .await
            .reply(&Envelope::notification(method, params))
            .await
            .map_err(|error| daemon_gone(&error))
    }

    /// An image `update` links is sent as the image: its `uniji://media/` link is one only a
    /// client of the daemon resolves. A link the daemon does not resolve stays a link.
    async fn inline_media(&self, session: &str, update: &mut Value) {
        for member in ["content", "summary"] {
            let Some(blocks) = update.get_mut(member) else {
                continue;
            };
            for link in media::image_links(blocks) {
                if let Some(image) = self.fetched_image(session, link).await {
                    *link = image;
                }
            }
        }
    }

    async fn fetched_image(&self, session: &str, link: &Value) -> Option<Value> {
        let params = json!({"uri": link["uri"], "sessionId": session});
        media::image(link, &self.fetch(FILE_FETCH, params).await?)
    }

    async fn fetch(&self, method: &'static str, params: Value) -> Option<Value> {
        let (answered, answer) = oneshot::channel();
        let id = self
            .send(method, params, Waiter::Fetch(answered))
            .await
            .ok()?;
        if self.read_closed.load(Ordering::Acquire) {
            self.forget(&id);
            return None;
        }
        let Ok(answer) = tokio::time::timeout(FETCH_WITHIN, answer).await else {
            self.forget(&id);
            return None;
        };
        settled(answer).ok()
    }

    fn forget(&self, id: &RequestId) {
        self.waiting().remove(id);
    }

    /// The editor starts over on a session it opens, but for the prompts it waits on.
    fn open(&self, session: &str) {
        let mut sessions = self.sessions();
        subagents::forget(&mut sessions, session);
        let held = sessions.remove(session);
        sessions.insert(session.to_owned(), Session::reloading(held));
    }

    /// The editor no longer holds `session`: a prompt still waiting on its turn is answered
    /// cancelled, since the daemon may drop the `idle` that would end it.
    fn release(&self, session: &str) {
        self.opening().remove(session);
        let mut sessions = self.sessions();
        subagents::forget(&mut sessions, session);
        if let Some(held) = sessions.remove(session) {
            for (_, turn) in held.turns {
                let _ = turn.ended.send(json!({"stopReason": "cancelled"}));
            }
        }
    }

    /// The session is held by the editor, keeping any state a prompt or an update made, and
    /// showing what it raised before the editor knew of it.
    fn hold(&self, editor: &ConnectionTo<Client>, session: &str) {
        let mut sessions = self.sessions();
        let held = sessions.entry(session.to_owned()).or_default();
        if matches!(held.place, Place::Unplaced(_)) {
            held.place = Place::Opened;
            subagents::flush(&mut sessions, editor, session, self.shows());
        }
    }

    async fn resume_and_open(
        &self,
        session: &str,
    ) -> Result<(Value, OpenSessionResponse), agent_client_protocol::Error> {
        let resumed = self
            .request("session/resume", json!({"sessionId": session}))
            .await?;
        Ok((resumed, self.snapshot(session).await?))
    }

    async fn snapshot(
        &self,
        session: &str,
    ) -> Result<OpenSessionResponse, agent_client_protocol::Error> {
        let (answered, answer) = oneshot::channel();
        let waiter = Waiter::Snapshot {
            session: session.to_owned(),
            answered,
        };
        self.send(OPEN_SESSION, json!({"sessionId": session}), waiter)
            .await?;
        read(settled(answer.await)?)
    }

    /// Resumes `session` without a replay and reads its transcript, sending the editor the
    /// transcript, then what the session raised meanwhile that the transcript does not hold.
    /// The resume comes first, so the transcript holds what was raised before.
    async fn read_transcript(
        &self,
        editor: &ConnectionTo<Client>,
        session: &str,
    ) -> Result<Value, agent_client_protocol::Error> {
        if let Some(held) = self.sessions().get_mut(session) {
            held.reading = Some(Vec::new());
        }
        let opened = self.resume_and_open(session).await;
        let (resumed, snapshot) = match opened {
            Ok(opened) => opened,
            Err(error) => {
                subagents::flush(&mut self.sessions(), editor, session, self.shows());
                return Err(error);
            }
        };
        self.show_snapshot(editor, session, &snapshot).await;
        Ok(resumed)
    }

    /// Sends the editor `snapshot`'s transcript, then what `session` raised above it.
    async fn show_snapshot(
        &self,
        editor: &ConnectionTo<Client>,
        session: &str,
        snapshot: &OpenSessionResponse,
    ) {
        for entry in &snapshot.transcript {
            let mut body = match serde_json::to_value(&entry.body) {
                Ok(body) => body,
                Err(error) => {
                    dropped("a transcript entry", &error);
                    continue;
                }
            };
            self.inline_media(session, &mut body).await;
            self.read_parents(&body).await;
            let mut sessions = self.sessions();
            if let Some(held) = sessions.get_mut(session) {
                held.replayed.read(&body);
            }
            let meta = EntryMeta::add(entry);
            for update in lowered(
                &mut sessions,
                editor,
                session,
                &body,
                Some(&meta),
                self.shows(),
            ) {
                send(editor, session, update);
            }
        }
        let mut sessions = self.sessions();
        if let Some(held) = sessions.get_mut(session) {
            held.shown = Some(snapshot.seq);
        }
        subagents::flush(&mut sessions, editor, session, self.shows());
    }

    /// Replays the transcript of each sub-agent under `root`, those a transcript read here names
    /// included. One the daemon no longer reads stays announced without its history.
    async fn replay_subagents(&self, editor: &ConnectionTo<Client>, root: &str) {
        self.list_subagents(editor).await;
        loop {
            let Some(child) = subagents::unread(&self.sessions(), root) else {
                return;
            };
            match self.snapshot(&child).await {
                Ok(snapshot) => self.show_snapshot(editor, &child, &snapshot).await,
                Err(_) => {
                    subagents::flush(&mut self.sessions(), editor, &child, self.shows());
                }
            }
        }
    }
}

fn settled(
    answer: Result<ResponsePayload, oneshot::error::RecvError>,
) -> Result<Value, agent_client_protocol::Error> {
    match answer {
        Ok(ResponsePayload::Result(result)) => Ok(result),
        Ok(ResponsePayload::Error(error)) => Err(editor_error(&error)),
        Ok(_) => Err(agent_client_protocol::Error::internal_error()
            .data("the Uniji daemon answered in a shape this build does not read")),
        Err(_) => Err(agent_client_protocol::Error::internal_error()
            .data("the Uniji daemon closed the connection")),
    }
}

fn editor_error(error: &RpcError) -> agent_client_protocol::Error {
    serde_json::to_value(error)
        .ok()
        .and_then(|error| serde_json::from_value(error).ok())
        .unwrap_or_else(|| {
            agent_client_protocol::Error::internal_error().data(error.message.clone())
        })
}

fn daemon_gone(error: &anyhow::Error) -> agent_client_protocol::Error {
    agent_client_protocol::Error::internal_error()
        .data(format!("the Uniji daemon is unreachable: {error}"))
}

fn read<T: DeserializeOwned>(value: Value) -> Result<T, agent_client_protocol::Error> {
    serde_json::from_value(value).map_err(agent_client_protocol::Error::into_internal_error)
}

// One builder chain, a handler per method: its type cannot be named to split it.
#[allow(clippy::too_many_lines)]
fn agent(
    bridge: &Arc<Bridge>,
    editor: oneshot::Sender<ConnectionTo<Client>>,
) -> impl agent_client_protocol::ConnectTo<Client> {
    let (init, new, load, list, prompt, cancel, set) = (
        Arc::clone(bridge),
        Arc::clone(bridge),
        Arc::clone(bridge),
        Arc::clone(bridge),
        Arc::clone(bridge),
        Arc::clone(bridge),
        Arc::clone(bridge),
    );
    let (resume, fork, close, delete, title) = (
        Arc::clone(bridge),
        Arc::clone(bridge),
        Arc::clone(bridge),
        Arc::clone(bridge),
        Arc::clone(bridge),
    );
    Agent
        .v1()
        .name("uniji-acp")
        .on_receive_request(
            async move |request: InitializeRequest, responder: Responder<InitializeResponse>, _| {
                *init.shows.lock().unwrap_or_else(PoisonError::into_inner) =
                    Shows::of(&request.client_capabilities);
                responder.respond(initialized()?)
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |request: NewSessionRequest,
                        responder: Responder<NewSessionResponse>,
                        cx: ConnectionTo<Client>| {
                let bridge = Arc::clone(&new);
                let editor = cx.clone();
                cx.spawn(async move {
                    announced(
                        &bridge,
                        responder,
                        &editor,
                        new_session(&bridge, &request).await,
                    )
                })
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |request: LoadSessionRequest,
                        responder: Responder<LoadSessionResponse>,
                        cx: ConnectionTo<Client>| {
                let bridge = Arc::clone(&load);
                let editor = cx.clone();
                cx.spawn(async move {
                    let session = request.session_id.to_string();
                    let _alone = bridge.load_alone(&session).await;
                    let opened = load_session(&bridge, &editor, &request).await;
                    let read = opened.is_ok();
                    let answered = announced(&bridge, responder, &editor, opened);
                    loaded(&bridge, &editor, &session, read);
                    answered
                })
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |request: ListSessionsRequest,
                        responder: Responder<ListSessionsResponse>,
                        cx: ConnectionTo<Client>| {
                let bridge = Arc::clone(&list);
                cx.spawn(async move {
                    responder.respond_with_result(list_sessions(&bridge, &request).await)
                })
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |request: PromptRequest,
                        responder: Responder<PromptResponse>,
                        cx: ConnectionTo<Client>| {
                let bridge = Arc::clone(&prompt);
                let editor = cx.clone();
                cx.spawn(async move {
                    responder.respond_with_result(run_prompt(&bridge, &editor, request).await)
                })
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |request: SetSessionConfigOptionRequest,
                        responder: Responder<SetSessionConfigOptionResponse>,
                        cx: ConnectionTo<Client>| {
                let bridge = Arc::clone(&set);
                cx.spawn(async move {
                    responder.respond_with_result(set_config_option(&bridge, &request).await)
                })
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |request: ResumeSessionRequest,
                        responder: Responder<ResumeSessionResponse>,
                        cx: ConnectionTo<Client>| {
                let bridge = Arc::clone(&resume);
                let editor = cx.clone();
                cx.spawn(async move {
                    let session = request.session_id.to_string();
                    let _alone = bridge.load_alone(&session).await;
                    let opened = lifecycle::resume_session(&bridge, &editor, &request).await;
                    let read = opened.is_ok();
                    let answered = announced(&bridge, responder, &editor, opened);
                    loaded(&bridge, &editor, &session, read);
                    answered
                })
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |request: ForkSessionRequest,
                        responder: Responder<ForkSessionResponse>,
                        cx: ConnectionTo<Client>| {
                let bridge = Arc::clone(&fork);
                let editor = cx.clone();
                cx.spawn(async move {
                    announced(
                        &bridge,
                        responder,
                        &editor,
                        lifecycle::fork_session(&bridge, &request).await,
                    )
                })
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |request: CloseSessionRequest,
                        responder: Responder<CloseSessionResponse>,
                        cx: ConnectionTo<Client>| {
                let bridge = Arc::clone(&close);
                cx.spawn(async move {
                    responder.respond_with_result(lifecycle::close_session(&bridge, &request).await)
                })
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |request: DeleteSessionRequest,
                        responder: Responder<DeleteSessionResponse>,
                        cx: ConnectionTo<Client>| {
                let bridge = Arc::clone(&delete);
                cx.spawn(async move {
                    responder
                        .respond_with_result(lifecycle::delete_session(&bridge, &request).await)
                })
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |request: SetSessionTitleRequest,
                        responder: Responder<SetSessionTitleResponse>,
                        cx: ConnectionTo<Client>| {
                let bridge = Arc::clone(&title);
                cx.spawn(async move {
                    responder.respond_with_result(lifecycle::set_title(&bridge, &request).await)
                })
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_notification(
            async move |notification: CancelNotification, _| {
                cancel
                    .notify(
                        "session/cancel",
                        json!({"sessionId": notification.session_id}),
                    )
                    .await
            },
            agent_client_protocol::on_receive_notification!(),
        )
        .with_spawned(move |cx| async move {
            let _ = editor.send(cx);
            Ok(())
        })
}

fn initialized() -> Result<InitializeResponse, agent_client_protocol::Error> {
    read(json!({
        "protocolVersion": 1,
        "agentCapabilities": {
            "loadSession": true,
            "promptCapabilities": {"image": true, "embeddedContext": true},
            "sessionCapabilities": {
                "list": {}, "resume": {}, "close": {}, "delete": {}, "title": {}, "fork": {},
            },
        },
        "agentInfo": {"name": "uniji", "version": env!("CARGO_PKG_VERSION")},
    }))
}

/// The editor's `mcpServers` stay with the editor: the session's agent runs on the
/// daemon's host and is handed the daemon's own servers.
async fn new_session(
    bridge: &Bridge,
    request: &NewSessionRequest,
) -> Result<Opened<NewSessionResponse>, agent_client_protocol::Error> {
    let mut params = json!({"cwd": request.cwd});
    if let Some(agent) = &bridge.agent {
        params["_meta"] = json!({"sh.uniji/sessionNew": {"agent": agent}});
    }
    let created = bridge.request("session/new", params).await?;
    if let Some(session) = created["sessionId"].as_str() {
        bridge.named().insert(session.to_owned());
    }
    Ok(Opened {
        response: read(json!({
            "sessionId": created["sessionId"],
            "configOptions": lower::config_options(&created, bridge.shows()),
        }))?,
        session: created["sessionId"].as_str().unwrap_or_default().to_owned(),
        commands: commands_of(&created),
    })
}

/// The daemon answers a session's commands with the session, and v1 only sends them as an
/// update, so they follow the answer.
fn commands_of(answer: &Value) -> Option<SessionUpdate> {
    let update = json!({
        "sessionUpdate": "available_commands_update",
        "availableCommands": answer.get("availableCommands")?,
    });
    Lowering::default()
        .lower(&update, None, Shows::default())
        .pop()
}

/// What a session's opening answers, and the commands that follow the answer.
struct Opened<T> {
    response: T,
    session: String,
    commands: Option<SessionUpdate>,
}

fn announced<T: agent_client_protocol::JsonRpcResponse>(
    bridge: &Bridge,
    responder: Responder<T>,
    editor: &ConnectionTo<Client>,
    opened: Result<Opened<T>, agent_client_protocol::Error>,
) -> Result<(), agent_client_protocol::Error> {
    match opened {
        Ok(opened) => {
            responder.respond(opened.response)?;
            if let Some(commands) = opened.commands {
                send(editor, &opened.session, commands);
            }
            bridge.hold(editor, &opened.session);
            Ok(())
        }
        Err(error) => responder.respond_with_error(error),
    }
}

/// v1's load replays the session before it answers, as the daemon's resume does from
/// the start. A server that replays no history refuses that resume, and its transcript is
/// read instead.
async fn load_session(
    bridge: &Bridge,
    editor: &ConnectionTo<Client>,
    request: &LoadSessionRequest,
) -> Result<Opened<LoadSessionResponse>, agent_client_protocol::Error> {
    let session = request.session_id.to_string();
    bridge.name(&session).await?;
    bridge.open(&session);
    bridge.opening().insert(session.clone(), Vec::new());
    let replayed = bridge
        .request(
            "session/resume",
            json!({"sessionId": session, "replayFrom": {"type": "start"}}),
        )
        .await;
    let resumed = match replayed {
        Err(refused) if i32::from(refused.code) == INVALID_PARAMS => {
            bridge.read_transcript(editor, &session).await?
        }
        resumed => resumed?,
    };
    if bridge.shows().subagents {
        bridge.replay_subagents(editor, &session).await;
    }
    Ok(Opened {
        response: read(json!({"configOptions": lower::config_options(&resumed, bridge.shows())}))?,
        session,
        commands: commands_of(&resumed),
    })
}

/// v1's set request is v2's, less the value's `type`, which v1 leaves off a select's id and
/// v2 requires.
async fn set_config_option(
    bridge: &Bridge,
    request: &SetSessionConfigOptionRequest,
) -> Result<SetSessionConfigOptionResponse, agent_client_protocol::Error> {
    bridge.refuse_subagent(&request.session_id.to_string())?;
    let mut params =
        serde_json::to_value(request).map_err(agent_client_protocol::Error::into_internal_error)?;
    if params.get("type").is_none() {
        params["type"] = "id".into();
    }
    let set = bridge.request("session/set_config_option", params).await?;
    read(json!({"configOptions": lower::config_options(&set, bridge.shows())}))
}

fn is_subagent(row: &Value) -> bool {
    row["_meta"]["sh.uniji/session"]["subagent"] == true
}

/// v1 requires a session's directory, so a row with none, which a session created from
/// another device may have, is left out. So is a sub-agent's, which v1 names on its parent alone.
async fn list_sessions(
    bridge: &Bridge,
    request: &ListSessionsRequest,
) -> Result<ListSessionsResponse, agent_client_protocol::Error> {
    let mut params = json!({});
    if let Some(cwd) = &request.cwd {
        params["cwd"] = json!(cwd);
    }
    if let Some(cursor) = &request.cursor {
        params["cursor"] = json!(cursor);
    }
    let listed = bridge.list(params).await?;
    let sessions: Vec<Value> = listed["sessions"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|row| row["cwd"].is_string() && !is_subagent(row))
        .map(|row| {
            json!({"sessionId": row["sessionId"], "cwd": row["cwd"], "title": row["title"],
                "updatedAt": row["updatedAt"]})
        })
        .collect();
    read(json!({"sessions": sessions, "nextCursor": listed["nextCursor"]}))
}

/// A v1 prompt is answered when its turn ends, and the daemon's when the prompt is handed
/// to the agent, so the editor's answer waits for the turn's `idle`.
async fn run_prompt(
    bridge: &Bridge,
    editor: &ConnectionTo<Client>,
    request: PromptRequest,
) -> Result<PromptResponse, agent_client_protocol::Error> {
    let session = request.session_id.to_string();
    bridge.refuse_subagent(&session)?;
    bridge.hold(editor, &session);
    let (ended, end) = oneshot::channel();
    let turn = bridge.turn_ids.fetch_add(1, Ordering::Relaxed);
    bridge
        .sessions()
        .entry(session.clone())
        .or_default()
        .turns
        .insert(turn, Turn { ended, shown: true });
    let (answered, answer) = oneshot::channel();
    let params = json!({"sessionId": session, "prompt": request.prompt});
    let waiter = Waiter::Prompt {
        session: session.clone(),
        turn,
        answered,
    };
    let inserted = match bridge.send("session/prompt", params, waiter).await {
        Ok(_) => settled(answer.await),
        Err(error) => Err(error),
    };
    if let Err(error) = inserted {
        if let Some(held) = bridge.sessions().get_mut(&session) {
            held.turns.remove(&turn);
        }
        if i32::from(error.code) == REQUEST_CANCELLED {
            return Ok(PromptResponse::new(StopReason::Cancelled));
        }
        return Err(error);
    }
    let idle = end.await.map_err(|_| {
        agent_client_protocol::Error::internal_error()
            .data("the Uniji daemon closed the connection")
    })?;
    if idle["stopReason"] == "error" {
        return Err(read(idle["error"].clone())
            .unwrap_or_else(|_| agent_client_protocol::Error::internal_error()));
    }
    let stop_reason =
        serde_json::from_value(idle["stopReason"].clone()).unwrap_or(StopReason::EndTurn);
    Ok(PromptResponse::new(stop_reason))
}

/// Carries the daemon's lines to the editor until the daemon closes. One task reads them,
/// answering a file's fetch at once, and another handles the rest in order, which may wait
/// on a fetch.
///
/// # Errors
///
/// When the daemon closes, with its reason.
async fn pump(
    bridge: &Arc<Bridge>,
    mut lines: LineReader,
    connected: oneshot::Receiver<ConnectionTo<Client>>,
) -> Result<()> {
    let Ok(editor) = connected.await else {
        return Ok(());
    };
    let (ordered, queue) = mpsc::unbounded_channel::<Envelope>();
    let reading = async {
        let mut stopping = None;
        let reason = loop {
            let line = match lines.next_incoming().await {
                Incoming::Line(line) => line,
                Incoming::Closed { reason } => break reason.or(stopping),
                Incoming::Refused { reason } => break Some(reason),
            };
            match serde_json::from_str(&line) {
                Ok(Envelope::Notification { method, .. }) if method == SERVER_STOPPING => {
                    stopping = Some("it is stopping".to_owned());
                }
                Ok(envelope) => {
                    if let Some(envelope) = fetched(bridge, envelope) {
                        let _ = ordered.send(envelope);
                    }
                }
                Err(error) => dropped("a line from the daemon", &error),
            }
        };
        bridge.read_closed.store(true, Ordering::Release);
        bridge
            .waiting()
            .retain(|_, waiter| !matches!(waiter, Waiter::Fetch(_)));
        drop(ordered);
        reason
    };
    let (reason, ()) = tokio::join!(reading, handle(bridge, &editor, queue));
    bridge.waiting().clear();
    bridge.withdrawals().clear();
    let said = reason.map_or_else(String::new, |reason| format!(": {reason}"));
    Err(Failure::error(
        ExitKind::NoDaemon,
        format!("the Uniji daemon closed the connection{said}"),
    ))
}

/// Names on stderr, on one line, what neither side is sent.
fn dropped(what: &str, reason: &impl std::fmt::Display) {
    let reason = reason.to_string();
    let words: Vec<&str> = reason.split_whitespace().collect();
    eprintln!("uniji acp: dropped {what}: {}", words.join(" "));
}

/// `envelope`, unless it answers a fetch, which is passed to its waiter.
fn fetched(bridge: &Bridge, envelope: Envelope) -> Option<Envelope> {
    let Envelope::Response {
        id: Some(id),
        payload,
    } = &envelope
    else {
        return Some(envelope);
    };
    let mut waiting = bridge.waiting();
    if !matches!(waiting.get(id), Some(Waiter::Fetch(_))) {
        return Some(envelope);
    }
    if let Some(Waiter::Fetch(answered)) = waiting.remove(id) {
        let _ = answered.send(payload.clone());
    }
    None
}

async fn handle(
    bridge: &Arc<Bridge>,
    editor: &ConnectionTo<Client>,
    mut queue: mpsc::UnboundedReceiver<Envelope>,
) {
    while let Some(envelope) = queue.recv().await {
        match envelope {
            Envelope::Response {
                id: Some(id),
                payload,
            } => answer(bridge, editor, &id, payload),
            Envelope::Notification {
                method,
                params: Some(params),
            } if method == SESSION_UPDATE => match serde_json::from_value(params) {
                Ok(update) => session_update(bridge, editor, update).await,
                Err(error) => dropped("a session/update", &error),
            },
            Envelope::Notification {
                method,
                params: Some(params),
            } if method == SESSION_CHANGED => {
                let row = &params["session"];
                if !subagents::row(&mut bridge.sessions(), editor, row, bridge.shows()) {
                    retitled(bridge, editor, row);
                }
            }
            envelope => heard(bridge, editor, envelope).await,
        }
    }
}

/// A question the daemon asks, or its withdrawal, which also withdraws the editor's request
/// and leaves the editor's answer to it unsent.
async fn heard(bridge: &Arc<Bridge>, editor: &ConnectionTo<Client>, envelope: Envelope) {
    // Before the wait on the editor's request: an answer read during it finds nothing to answer.
    let heard = bridge.questions().heard(&envelope);
    if let Envelope::Notification {
        method,
        params: Some(params),
    } = &envelope
        && method == CANCEL_REQUEST
        && let Ok(id) = serde_json::from_value::<RequestId>(params["requestId"].clone())
    {
        withdraw(bridge, &id).await;
    }
    if let Envelope::Notification {
        method,
        params: Some(params),
    } = &envelope
        && method == COMPLETE_ELICITATION
        && let Some(page) = params["elicitationId"].as_str()
        && bridge.pages().remove(page)
    {
        let _ = editor.send_notification(CompleteElicitationNotification::new(page.to_owned()));
    }
    match (heard, envelope) {
        (Heard::Reply(reply), _) => bridge.reply(&reply).await,
        (Heard::Held, Envelope::Request { id, method, params }) => ask(
            bridge,
            editor,
            Asked {
                id,
                method,
                params: params.unwrap_or_default(),
            },
        ),
        _ => {}
    }
}

/// Returns once the withdrawal is sent, so what the daemon says next, such as the turn's end,
/// reaches the editor after it.
async fn withdraw(bridge: &Bridge, id: &RequestId) {
    let Some(withdraw) = bridge.withdrawals().remove(id) else {
        return;
    };
    let (sent, withdrawn) = oneshot::channel();
    if withdraw.send(sent).is_ok() {
        let _ = withdrawn.await;
    }
}

/// Asks the editor `asked`, unless its session is loading or the editor cannot show it.
fn ask(bridge: &Arc<Bridge>, editor: &ConnectionTo<Client>, mut asked: Asked) {
    if let Some(session) = asked.session()
        && let Some(held) = bridge.opening().get_mut(session)
    {
        held.push(asked);
        return;
    }
    let child = asked
        .session()
        .zip(asked.tool_call())
        .and_then(|(root, call)| subagents::asker(&bridge.sessions(), root, call));
    if let Some(child) = child {
        asked.params["sessionId"] = child.into();
    }
    let lowered = match Lowered::of(&asked, bridge.shows()) {
        Ok(Some(lowered)) => lowered,
        Ok(None) => return,
        Err(error) => {
            let what = format!("a {} that does not read as ACP v1", asked.method);
            return dropped(&what, &error);
        }
    };
    let (withdraw, withdrawn) = oneshot::channel();
    bridge.withdrawals().insert(asked.id.clone(), withdraw);
    // Read once a withdrawal can find the request, since a load asks from a task of its own.
    if !bridge.questions().holds(&asked.id) {
        bridge.withdrawals().remove(&asked.id);
        return;
    }
    if let Some(page) = asked.page() {
        bridge.pages().insert(page.to_owned());
    }
    let (bridge, editor) = (Arc::clone(bridge), editor.clone());
    let Asked { id, method, .. } = asked;
    tokio::spawn(async move {
        let answer = tokio::select! {
            answer = lowered.ask(&editor) => answer,
            sent = withdrawn => {
                if let Ok(sent) = sent {
                    let _ = sent.send(());
                }
                return;
            }
        };
        bridge.withdrawals().remove(&id);
        match answer {
            Ok(result) => {
                if bridge.questions().answered(&id) {
                    bridge.reply(&Envelope::result(id, result)).await;
                }
            }
            Err(error) if left(&error) => {}
            Err(error) => dropped(&format!("the editor's error to a {method}"), &error),
        }
    });
}

/// The editor closed before answering, so `error` is none of its own.
fn left(error: &agent_client_protocol::Error) -> bool {
    agent_client_protocol::is_incoming_transport_closed(error)
        || agent_client_protocol::is_connection_terminated(error)
}

/// A session's questions, and its sub-agents' state, reach the editor after the answer to its
/// load, and so does the end of a prompt whose turn ended during it. `read` is whether the load
/// succeeded, its transcript read whole.
fn loaded(bridge: &Arc<Bridge>, editor: &ConnectionTo<Client>, session: &str, read: bool) {
    let mut sessions = bridge.sessions();
    subagents::settle(&mut sessions, editor, session, bridge.shows());
    if let Some(opened) = sessions.get_mut(session) {
        opened.answer_replayed(read);
    }
    drop(sessions);
    let held = bridge.opening().remove(session).unwrap_or_default();
    for asked in held {
        ask(bridge, editor, asked);
    }
}

fn answer(
    bridge: &Bridge,
    editor: &ConnectionTo<Client>,
    id: &RequestId,
    payload: ResponsePayload,
) {
    let Some(waiter) = bridge.waiting().remove(id) else {
        return;
    };
    match waiter {
        Waiter::Plain(answered) | Waiter::Fetch(answered) => {
            let _ = answered.send(payload);
        }
        Waiter::List(answered) => {
            if let ResponsePayload::Result(listed) = &payload {
                let mut sessions = bridge.sessions();
                for row in listed["sessions"].as_array().into_iter().flatten() {
                    subagents::row(&mut sessions, editor, row, bridge.shows());
                }
            }
            let _ = answered.send(payload);
        }
        Waiter::Prompt {
            session,
            turn,
            answered,
        } => {
            if let ResponsePayload::Result(result) = &payload {
                inserted(bridge, editor, &session, turn, result["messageId"].as_str());
            }
            let _ = answered.send(payload);
        }
        Waiter::Snapshot { session, answered } => {
            let mut sessions = bridge.sessions();
            if let ResponsePayload::Result(snapshot) = &payload {
                subagents::moved(&mut sessions, editor, &session, &ended_as(snapshot));
                if let Some(raised) = sessions
                    .get_mut(&session)
                    .and_then(|held| held.reading.as_mut())
                {
                    raised.retain(|update| {
                        update.meta.as_ref().is_none_or(|meta| meta.entry.is_none())
                    });
                }
            }
            let _ = answered.send(payload);
        }
    }
}

/// The editor shows the prompt it sent, so the `user_message` it was recorded as is not
/// echoed back, wherever it fell around the answer.
fn inserted(
    bridge: &Bridge,
    editor: &ConnectionTo<Client>,
    session: &str,
    turn: u64,
    message: Option<&str>,
) {
    let mut sessions = bridge.sessions();
    let Some(held) = sessions.get_mut(session) else {
        return;
    };
    let shown = held.turns.get(&turn).is_none_or(|turn| turn.shown);
    held.insert(turn, message);
    if let Some(message) = message
        && shown
    {
        held.own.insert(message.to_owned());
    }
    for update in std::mem::take(&mut held.held) {
        if !is_own(&held.own, &update) {
            send(editor, session, update);
        }
    }
}

/// A session's row, pushed on any change, reaches an editor showing the session as v1's
/// `session_info_update` when its title moved.
fn retitled(bridge: &Bridge, editor: &ConnectionTo<Client>, row: &Value) {
    let (Some(session), Some(title)) = (row["sessionId"].as_str(), row["title"].as_str()) else {
        return;
    };
    let mut sessions = bridge.sessions();
    let Some(held) = sessions.get_mut(session) else {
        return;
    };
    if held.title.as_deref() == Some(title) {
        return;
    }
    held.title = Some(title.to_owned());
    let mut update = json!({"sessionUpdate": "session_info_update", "title": title});
    if let Some(at) = row["updatedAt"].as_str() {
        update["updatedAt"] = at.into();
    }
    if let Ok(update) = serde_json::from_value(update) {
        send(editor, session, update);
    }
}

/// A session's state as its snapshot has it, with the stop reason its transcript ends on.
fn ended_as(snapshot: &Value) -> Value {
    let last = snapshot["transcript"].as_array().and_then(|all| all.last());
    let mut state = json!({"state": snapshot["state"]});
    if let Some(entry) = last.filter(|_| snapshot["state"] == "idle")
        && entry["body"]["sessionUpdate"] == "_sh.uniji/turn_end"
    {
        state["stopReason"] = entry["body"]["stopReason"].clone();
    }
    state
}

async fn session_update(
    bridge: &Bridge,
    editor: &ConnectionTo<Client>,
    mut notification: SessionUpdateNotification,
) {
    bridge
        .inline_media(&notification.session_id, &mut notification.update)
        .await;
    bridge.read_parents(&notification.update).await;
    let mut sessions = bridge.sessions();
    let held = sessions
        .entry(notification.session_id.clone())
        .or_insert_with(Session::unplaced);
    match &mut held.reading {
        _ if matches!(held.place, Place::Hidden) => {}
        Some(raised) => raised.push(notification),
        None => show(&mut sessions, editor, &notification, bridge.shows()),
    }
}

/// `update` as v1 has it, once each sub-agent it names is announced.
fn lowered(
    sessions: &mut HashMap<String, Session>,
    editor: &ConnectionTo<Client>,
    session: &str,
    update: &Value,
    entry: Option<&EntryMeta>,
    shows: Shows,
) -> Vec<SessionUpdate> {
    let Some(held) = sessions.get_mut(session) else {
        return Vec::new();
    };
    let updates = held.lowering.lower(update, entry, shows);
    for delegation in held.lowering.delegations() {
        subagents::delegated(sessions, editor, session, delegation, shows);
    }
    updates
}

fn show(
    sessions: &mut HashMap<String, Session>,
    editor: &ConnectionTo<Client>,
    notification: &SessionUpdateNotification,
    shows: Shows,
) {
    let session = &notification.session_id;
    let Some(held) = sessions.get_mut(session) else {
        return;
    };
    let meta = notification.meta.as_ref();
    if let (Some(seq), Some(shown)) = (meta.and_then(|meta| meta.seq.as_ref()), held.shown)
        && seq.seq <= shown
    {
        return;
    }
    let entry = meta.and_then(|meta| meta.entry.as_ref());
    if entry.is_none() && notification.update["sessionUpdate"] == "state_update" {
        if subagents::moved(sessions, editor, session, &notification.update) {
            return;
        }
        if let Some(held) = sessions.get_mut(session) {
            if held.loading {
                held.replayed.states.push(notification.update.clone());
            } else if notification.update["state"] == "idle" {
                held.end_next(&notification.update);
            }
        }
        return;
    }
    if held.loading {
        held.replayed.read(&notification.update);
    }
    let updates = lowered(
        sessions,
        editor,
        session,
        &notification.update,
        entry,
        shows,
    );
    let Some(held) = sessions.get_mut(session) else {
        return;
    };
    for update in updates {
        if is_own(&held.own, &update) {
            continue;
        }
        if held.inserting() && matches!(update, SessionUpdate::UserMessageChunk(_)) {
            held.held.push(update);
        } else {
            send(editor, session, update);
        }
    }
}

fn is_own(own: &HashSet<String>, update: &SessionUpdate) -> bool {
    match update {
        SessionUpdate::UserMessageChunk(chunk) => chunk
            .message_id
            .as_ref()
            .is_some_and(|message| own.contains(&message.to_string())),
        _ => false,
    }
}

fn send(editor: &ConnectionTo<Client>, session: &str, update: SessionUpdate) {
    let _ = editor.send_notification(SessionNotification::new(session.to_owned(), update));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_openings_commands_follow_it_as_a_v1_update() {
        let answer = json!({"sessionId": "s", "availableCommands": [
            {"type": "command", "name": "review", "description": "Review the diff"}
        ]});
        let Some(SessionUpdate::AvailableCommandsUpdate(update)) = commands_of(&answer) else {
            panic!("no commands update for {answer}");
        };
        assert_eq!(update.available_commands[0].name, "review");
        assert!(commands_of(&json!({"sessionId": "s"})).is_none());
    }

    /// Two prompts sent before a load, `m1` inserted before it and `m2` during it.
    fn loading() -> (Session, oneshot::Receiver<Value>, oneshot::Receiver<Value>) {
        let mut held = Session::default();
        let ((first, one), (second, two)) = (oneshot::channel(), oneshot::channel());
        for (id, ended) in [(1, first), (2, second)] {
            held.turns.insert(id, Turn { ended, shown: true });
        }
        let prompt = |turn, message: &str| Inserted {
            turn,
            message: Some(message.to_owned()),
            before_load: false,
        };
        held.inserted.push_back(prompt(1, "m1"));
        let mut held = Session::reloading(Some(held));
        held.inserted.push_back(prompt(2, "m2"));
        (held, one, two)
    }

    fn asked(message: &str) -> Value {
        json!({"sessionUpdate": "user_message", "messageId": message})
    }

    fn turn_end(reason: &str) -> Value {
        json!({"sessionUpdate": "_sh.uniji/turn_end", "stopReason": reason})
    }

    fn idle(reason: &str) -> Value {
        json!({"state": "idle", "stopReason": reason})
    }

    #[test]
    fn a_loads_transcript_says_which_turn_ended_whatever_idle_arrives() {
        let (mut held, mut one, mut two) = loading();
        held.replayed.states.push(idle("end_turn"));
        let raised = asked("m2");
        for entry in [&raised, &asked("m1"), &turn_end("cancelled"), &raised] {
            held.replayed.read(entry);
        }
        held.answer_replayed(true);
        assert_eq!(one.try_recv().expect("ended")["stopReason"], "cancelled");
        assert!(two.try_recv().is_err(), "its turn runs on");
        held.end_next(&idle("end_turn"));
        assert_eq!(two.try_recv().expect("ended")["stopReason"], "end_turn");
    }

    #[test]
    fn a_prompt_whose_insertion_is_heard_after_the_load_ends_as_the_transcript_said() {
        let (mut held, _one, mut two) = loading();
        held.inserted.pop_back();
        for entry in [asked("m2"), turn_end("cancelled")] {
            held.replayed.read(&entry);
        }
        held.answer_replayed(true);
        held.loading = false;
        assert!(two.try_recv().is_err(), "not yet known by its message");
        held.insert(2, Some("m2"));
        assert_eq!(two.try_recv().expect("ended")["stopReason"], "cancelled");
    }

    #[test]
    fn a_failed_load_ends_its_prompts_by_each_idle_in_turn() {
        let (mut held, mut one, mut two) = loading();
        held.replayed.states = vec![idle("cancelled"), json!({"state": "running"})];
        held.answer_replayed(false);
        assert_eq!(one.try_recv().expect("ended")["stopReason"], "cancelled");
        assert!(two.try_recv().is_err(), "its turn runs on");
    }

    #[test]
    fn a_prompt_rewound_off_the_transcript_ends_with_the_session_at_rest() {
        let (mut held, mut one, mut two) = loading();
        held.replayed.states = vec![idle("cancelled"), json!({"state": "idle"})];
        held.answer_replayed(true);
        assert_eq!(one.try_recv().expect("ended")["stopReason"], "cancelled");
        assert!(two.try_recv().is_err(), "inserted since, it may yet run");
    }

    #[test]
    fn a_turn_that_failed_during_a_load_keeps_its_error() {
        let failure = json!({"category": "limit"});
        for (recorded, error) in [
            (
                json!({"code": "-32004"}),
                json!({"code": -32004, "message": "busy"}),
            ),
            (
                json!({"code": "rate_limit"}),
                json!({"code": -32603, "message": "busy", "data": {"code": "rate_limit"}}),
            ),
            (
                json!({"code": "session_failure", "failure": failure}),
                json!({"code": -32603, "message": "busy", "data": {"sessionFailure": failure}}),
            ),
        ] {
            let mut entry = recorded;
            entry["sessionUpdate"] = "_sh.uniji/error".into();
            entry["message"] = "busy".into();
            let (mut held, mut one, _two) = loading();
            held.replayed.read(&asked("m1"));
            held.replayed.read(&entry);
            held.replayed.read(&turn_end("error"));
            held.answer_replayed(true);
            assert_eq!(one.try_recv().expect("ended")["error"], error);
        }
    }

    #[test]
    fn only_a_newer_initialize_is_refused() {
        let initialize = |version: u64| {
            json!({"jsonrpc": "2.0", "id": "a", "method": "initialize", "params": {"protocolVersion": version}})
                .to_string()
        };
        assert_eq!(refusal(&initialize(1)), None);
        let refused: Value =
            serde_json::from_str(&refusal(&initialize(2)).expect("refused")).expect("json");
        assert_eq!(refused["error"]["code"], -32022);
        assert_eq!(refused["id"], "a");
    }
}
