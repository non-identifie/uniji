//! `uniji acp`: an editor that starts its agent over stdio reaches a Uniji session, local or
//! on a server the daemon relays.
//!
//! Editors speak ACP v1, and the daemon the Uniji protocol, which is ACP v2's, so this is
//! not a splice: it is a client of the daemon that plays a one-client ACP v1 agent toward
//! its editor, and lowers each session's stream to v1 as it goes (`lower`).

mod lifecycle;
mod lower;
mod media;
mod prompts;
mod questions;
mod subagents;
mod terminals;

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use agent_client_protocol::v1::schema::{
    CancelNotification, CloseSessionRequest, CloseSessionResponse, DeleteSessionRequest,
    DeleteSessionResponse, ForkSessionRequest, ForkSessionResponse, InitializeRequest,
    InitializeResponse, ListSessionsRequest, ListSessionsResponse, LoadSessionRequest,
    LoadSessionResponse, NewSessionRequest, NewSessionResponse, PromptRequest, PromptResponse,
    ResumeSessionRequest, ResumeSessionResponse, SessionNotification, SessionUpdate,
    SetSessionConfigOptionRequest, SetSessionConfigOptionResponse, SetSessionTitleRequest,
    SetSessionTitleResponse, StopReason,
};
use agent_client_protocol::v1::{ConnectionTo, Responder};
use agent_client_protocol::{Agent, Client, ConnectTo as _, Lines};
use anyhow::Result;
use futures::Stream;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt as _, AsyncRead, AsyncWrite, AsyncWriteExt as _, BufReader};
use tokio::sync::{mpsc, oneshot};
use uniji_client::{DaemonWriter, Incoming, LineReader, UnixLink};
use uniji_protocol::envelope::{Envelope, RequestId, ResponsePayload, RpcError};
use uniji_protocol::event::Event;
use uniji_protocol::initialize::{
    InitializeRequest as DaemonInitialize, InitializeRequestExt as _,
};
use uniji_protocol::method::{FILE_FETCH, OPEN_SESSION, PAGE};
use uniji_protocol::notification::{SERVER_STOPPING, SESSION_CHANGED};
use uniji_protocol::sequence::Seq;
use uniji_protocol::session::OpenSessionResponse;
use uniji_protocol::update::{EntryMeta, SESSION_UPDATE, SessionUpdateNotification};

use crate::exit::{ExitKind, Failure};

use lower::Lowering;
use prompts::{End, Ended, Prompts};
use questions::{Questions, Shows};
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
    /// The sessions a list showed to be no sub-agent's.
    roots: Mutex<HashSet<String>>,
    shows: Mutex<Shows>,
    questions: Questions,
    /// Held while a session is loaded or resumed: a second load starts once the first settled.
    loads: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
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
    prompts: Prompts<oneshot::Sender<End>>,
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

impl Session {
    /// The editor starts over on the session, whose prompts still wait on their turns.
    fn reloading(held: Option<Self>) -> Self {
        let mut prompts = held.map(|held| held.prompts).unwrap_or_default();
        prompts.load();
        Self {
            loading: true,
            prompts,
            ..Self::default()
        }
    }

    fn unplaced() -> Self {
        Self {
            place: Place::Unplaced(None),
            reading: Some(Vec::new()),
            ..Self::default()
        }
    }
}

impl Bridge {
    fn new(writer: DaemonWriter, agent: Option<String>) -> Self {
        Self {
            writer: tokio::sync::Mutex::new(writer),
            waiting: Mutex::default(),
            sessions: Mutex::default(),
            roots: Mutex::default(),
            shows: Mutex::default(),
            questions: Questions::default(),
            loads: Mutex::default(),
            turn_ids: AtomicU64::new(0),
            read_closed: AtomicBool::new(false),
            agent,
        }
    }

    fn waiting(&self) -> std::sync::MutexGuard<'_, HashMap<RequestId, Waiter>> {
        self.waiting.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn load_alone(&self, session: &str) -> tokio::sync::OwnedMutexGuard<()> {
        let load = {
            let mut loads = self.loads.lock().unwrap_or_else(PoisonError::into_inner);
            Arc::clone(loads.entry(session.to_owned()).or_default())
        };
        load.lock_owned().await
    }

    async fn reply(&self, reply: &Envelope) {
        let _ = self.writer.lock().await.reply(reply).await;
    }

    fn shows(&self) -> Shows {
        *self.shows.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn list(&self, params: Value) -> Result<Value, agent_client_protocol::Error> {
        let (answered, answer) = oneshot::channel();
        self.send("session/list", params, Waiter::List(answered))
            .await?;
        let listed = settled(answer.await)?;
        let rows = listed["sessions"].as_array().into_iter().flatten();
        self.roots().extend(
            rows.filter(|row| !is_subagent(row))
                .filter_map(|row| row["sessionId"].as_str().map(str::to_owned)),
        );
        Ok(listed)
    }

    fn roots(&self) -> std::sync::MutexGuard<'_, HashSet<String>> {
        self.roots.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Reads the whole list, placing the sub-agents in it.
    async fn list_all(&self) -> Result<(), agent_client_protocol::Error> {
        let mut params = json!({});
        loop {
            let listed = self.list(params).await?;
            let Some(cursor) = listed["nextCursor"].as_str() else {
                return Ok(());
            };
            params = json!({"cursor": cursor});
        }
    }

    /// Refuses a sub-agent's session, reading the list for one the bridge knows nothing of: only
    /// its row says it is a sub-agent's.
    async fn refuse_listed_subagent(
        &self,
        session: &str,
    ) -> Result<(), agent_client_protocol::Error> {
        let is_known = self.sessions().contains_key(session) || self.roots().contains(session);
        if !is_known {
            self.list_all().await?;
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
        if let Err(error) = self.list_all().await {
            dropped("the sub-agents the session list holds", &error);
        }
        let mut read = HashSet::new();
        loop {
            let missing = subagents::missing_parents(&self.sessions());
            let Some(id) = missing
                .into_iter()
                .find(|id| !self.roots().contains(id) && !read.contains(id))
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
    /// cancelled.
    fn release(&self, session: &str) {
        self.questions.forget(session);
        let mut sessions = self.sessions();
        subagents::forget(&mut sessions, session);
        if let Some(held) = sessions.remove(session) {
            held.prompts.released().for_each(answer_prompt);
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

    /// Resumes a session the editor opens, taking it out of the archive first where the daemon
    /// refuses the resume for that.
    async fn resume(&self, params: Value) -> Result<Value, agent_client_protocol::Error> {
        let session = params["sessionId"].clone();
        match self.request("session/resume", params.clone()).await {
            Err(refused) if is_archived(&refused) => {
                self.request("session/unarchive", json!({"sessionId": session}))
                    .await?;
                self.request("session/resume", params).await
            }
            resumed => resumed,
        }
    }

    async fn resume_and_open(
        &self,
        session: &str,
    ) -> Result<(Value, OpenSessionResponse), agent_client_protocol::Error> {
        let resumed = self.resume(json!({"sessionId": session})).await?;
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
                held.prompts.read(&body);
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
    bridge.refuse_listed_subagent(&session).await?;
    bridge.open(&session);
    bridge.questions.hold(&session);
    let replayed = bridge
        .resume(json!({"sessionId": session, "replayFrom": {"type": "start"}}))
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

fn is_archived(refused: &agent_client_protocol::Error) -> bool {
    let reason = refused
        .data
        .as_ref()
        .and_then(|data| data["reason"].as_str());
    reason == Some(uniji_protocol::RpcError::SESSION_ARCHIVED)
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
        .prompts
        .sent(turn, ended);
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
            held.prompts.refused(turn);
        }
        if i32::from(error.code) == REQUEST_CANCELLED {
            return Ok(PromptResponse::new(StopReason::Cancelled));
        }
        return Err(error);
    }
    let end = end.await.map_err(|_| {
        agent_client_protocol::Error::internal_error()
            .data("the Uniji daemon closed the connection")
    })?;
    end.answer()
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
    bridge.questions.close();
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
            envelope => questions::heard(bridge, editor, envelope).await,
        }
    }
}

/// A session's questions, and its sub-agents' state, reach the editor after the answer to its
/// load, and so does the end of a prompt whose turn ended during it. `read` is whether the load
/// succeeded, its transcript read whole.
fn loaded(bridge: &Arc<Bridge>, editor: &ConnectionTo<Client>, session: &str, read: bool) {
    let mut sessions = bridge.sessions();
    subagents::settle(&mut sessions, editor, session, bridge.shows());
    if let Some(opened) = sessions.get_mut(session) {
        opened
            .prompts
            .loaded(read)
            .into_iter()
            .for_each(answer_prompt);
    }
    drop(sessions);
    questions::ask_held(bridge, editor, session);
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
                subagents::moved(
                    &mut sessions,
                    editor,
                    &session,
                    &prompts::ended_as(snapshot),
                );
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
    let shown = held.prompts.is_shown(turn);
    if let Some(ended) = held.prompts.inserted(turn, message) {
        answer_prompt(ended);
    }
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

fn answer_prompt(ended: Ended<oneshot::Sender<End>>) {
    let _ = ended.answer.send(ended.end);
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
        if let Some(held) = sessions.get_mut(session)
            && let Some(event) = state_event(notification)
            && let Some(ended) = held.prompts.moved(&event)
        {
            answer_prompt(ended);
        }
        return;
    }
    held.prompts.read(&notification.update);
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
        if held.prompts.inserting() && matches!(update, SessionUpdate::UserMessageChunk(_)) {
            held.held.push(update);
        } else {
            send(editor, session, update);
        }
    }
}

fn state_event(notification: &SessionUpdateNotification) -> Option<Event> {
    let event = serde_json::to_value(notification)
        .and_then(|params| Event::from_notification(SESSION_UPDATE, params).transpose());
    event
        .inspect_err(|error| dropped("a state_update", error))
        .ok()
        .flatten()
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
