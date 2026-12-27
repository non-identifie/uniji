//! A scripted hydra-acp daemon: enough of its `/acp` WebSocket to be
//! connected to with a token, attached to with each history policy, and
//! dropped, with every recorded frame stamped as hydra stamps it.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::{Notify, mpsc};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};
use tokio_tungstenite::tungstenite::http::{HeaderValue, StatusCode};
use uniji_server::http;
use uniji_server::serve::websocket_config;

use crate::upstream::{SUBPROTOCOL, TOKEN_PREFIX};

mod extension;

/// hydra's `seq` is a record time in milliseconds, bumped to stay unique:
/// increasing, never dense.
const FIRST_SEQ: u64 = 1_760_000_000_000;
const SEQ_STRIDE: u64 = 7;

/// Dropping it closes every connection, as a daemon that died would.
pub struct FakeHydra {
    /// The `ws://` address the fake listens on.
    pub url: String,
    state: Arc<Mutex<State>>,
    hanging: Arc<Notify>,
    serving: JoinHandle<()>,
}

impl Drop for FakeHydra {
    fn drop(&mut self) {
        self.serving.abort();
    }
}

#[derive(Default)]
struct State {
    token: String,
    next_seq: u64,
    sessions: HashMap<String, Session>,
    connections: HashMap<usize, Connection>,
    next_connection: usize,
    attaches: Vec<Value>,
    closes: Vec<Value>,
    deletes: Vec<Value>,
    delete_refusal: Option<Value>,
    close_refusal: Option<Value>,
    attach_refusal: Option<Value>,
    cancels: Vec<Value>,
    prompt_cancels: Vec<Value>,
    set_config_options: Vec<Value>,
    steerings: Vec<Value>,
    prompts: Vec<Value>,
    /// Sessions whose prompts never reach hydra.
    losing: HashSet<String>,
    lost_prompts: usize,
    /// The session whose turn an amend cancelled, ended after the steering reply.
    amended: Option<String>,
    /// A steering request held until the next request on its connection.
    parked: Option<Value>,
    /// Recorded for every client right behind each `session/set_config_option` reply.
    after_config_reply: Option<Value>,
    news: Vec<Value>,
    holding_news: bool,
    attaching: Attaching,
    held_news: Vec<(usize, Value)>,
    new_declaration: Option<Value>,
    on_new: Option<Value>,
    default_cwd: Option<String>,
    version: Option<String>,
    absent_dirs: std::collections::HashSet<String>,
    /// Each directory no workspace can be made of, and why.
    unisolable: HashMap<String, String>,
    subprotocols: Vec<String>,
    /// `GET /v1/sessions`' rows, each with the tick it last changed at.
    rows: HashMap<String, (Value, u32)>,
    removed: Vec<(String, u32)>,
    tick: u32,
    polls: Vec<Option<String>>,
    patches: Vec<(String, Value)>,
    /// The session of every `GET /v1/sessions/:id/history/page` heard, in order.
    history_reads: Vec<String>,
    history_pages: HistoryPages,
    prompts_seen: u32,
    /// Replies clients sent to requests the daemon made of them.
    answers: Vec<Value>,
    permissions_asked: u32,
    /// `GET /v1/agents`' `agents`; `None` answers 404, as a hydra without
    /// the route would.
    agents: Option<Vec<Value>>,
    default_agent: Option<String>,
    config_route: ConfigRoute,
    /// Every connection is refused, as a daemon that is not running refuses them.
    down: bool,
    /// Every connection stops reading, its socket left open, as a hung daemon's is.
    hung: bool,
    rewinding: Rewinding,
    rewinds: Vec<Value>,
    forking: Forking,
    forks: Vec<Value>,
    /// What each new fork's first rewind is refused with.
    seeding_forks: Option<(i64, String)>,
    /// The connection that last sent `hydra-acp/mcp_tools/register`, and its params.
    registered: Option<(usize, Value)>,
    invokes: u32,
}

#[derive(Default, PartialEq, Eq)]
enum ConfigRoute {
    #[default]
    Served,
    /// `GET /v1/config` answers 500.
    Failing,
}

#[derive(Default, PartialEq, Eq)]
enum HistoryPages {
    #[default]
    Answered,
    FailingOnce,
    Hung,
}

#[derive(Default, PartialEq, Eq)]
enum Forking {
    #[default]
    Synthesising,
    Copying,
    Unadvertised,
}

#[derive(Default, PartialEq, Eq)]
enum Attaching {
    #[default]
    Answered,
    /// `session/attach` is heard and never answered.
    Held,
}

#[derive(Default, PartialEq, Eq)]
enum Rewinding {
    #[default]
    Answered,
    /// `initialize` leaves out `session.rewind`, as a hydra before 0.1.207 does.
    Unadvertised,
    /// `hydra-acp/session/rewind` is heard and never answered or applied.
    Held,
    /// The cut is made and nothing more, as a connection lost right after it.
    Unanswered,
}

#[derive(Default)]
struct Session {
    history: Vec<(u64, Value)>,
    forgotten: HashSet<u64>,
    busy: bool,
    queue: VecDeque<Queued>,
    held: bool,
    stalled: bool,
    steering: Option<Value>,
    running: Option<Queued>,
    reply: Option<Vec<Value>>,
    failing: Option<String>,
    refusing: Option<(i64, String)>,
    refusing_rewind: Option<(i64, String)>,
    declaration: Option<Value>,
    after_attach: Option<Value>,
}

struct Queued {
    message_id: String,
    connection: usize,
    /// `None` for a steer hydra turned into a turn of its own.
    request_id: Option<Value>,
    prompt: Vec<Value>,
    /// The session `_meta["hydra-acp"].sentBy` named.
    sent_from: Option<String>,
}

impl State {
    fn session(&mut self, id: &str) -> &mut Session {
        self.sessions.entry(id.to_string()).or_default()
    }

    fn set_row_status(&mut self, id: &str, status: &str) {
        self.tick += 1;
        let tick = self.tick;
        if let Some((row, changed)) = self.rows.get_mut(id)
            && row["status"] != status
        {
            row["status"] = json!(status);
            *changed = tick;
        }
    }

    fn viewing(&self, connection: usize, id: &str) -> bool {
        self.connections
            .get(&connection)
            .is_some_and(|held| held.viewing.contains(id))
    }

    fn record(&mut self, id: &str, update: Value, except: Option<usize>) -> u64 {
        let seq = self.next_seq;
        self.next_seq += SEQ_STRIDE;
        let frame = notification(id, &update, Some(seq));
        self.session(id).history.push((seq, update));
        self.send_attached(id, &frame, except);
        seq
    }

    fn send_attached(&self, id: &str, frame: &Message, except: Option<usize>) {
        for (number, connection) in &self.connections {
            if connection.attached.contains(id) && Some(*number) != except {
                let _ = connection.out.send(frame.clone());
            }
        }
    }

    fn announce(&self, id: &str, method: &str, params: &Value) {
        let frame = Message::text(
            json!({"jsonrpc": "2.0", "method": method, "params": params}).to_string(),
        );
        self.send_attached(id, &frame, None);
    }

    /// `PROTOCOL.md` § Prompt-queue surface: `added` on enqueue,
    /// `removed {started}` when it becomes the turn.
    fn enqueue(
        &mut self,
        id: &str,
        connection: usize,
        request_id: Value,
        prompt: Vec<Value>,
        sent_from: Option<String>,
    ) {
        self.promote(id);
        self.push_prompt(id, connection, Some(request_id), prompt, None);
        if let Some(queued) = self.session(id).queue.back_mut() {
            queued.sent_from = sent_from;
        }
        self.run_queue(id);
    }

    /// hydra's amend for an agent without native steering: the running turn
    /// is cancelled and the steer runs next, its `turn_complete` sent to the
    /// steerer too, with no `session/prompt` to answer (`Session.steer`).
    /// The steer is queued, marked as amending the running turn, ahead of the
    /// steering reply; that turn ends only after it ([`Self::end_amended`]).
    fn amend_on_head(&mut self, id: &str, connection: usize, prompt: Vec<Value>) {
        let amending = self
            .session(id)
            .running
            .as_ref()
            .map(|turn| turn.message_id.clone());
        self.push_prompt(id, connection, None, prompt, amending.as_deref());
        if let Some(steer) = self.session(id).queue.pop_back() {
            self.session(id).queue.push_front(steer);
        }
        self.amended = Some(id.to_string());
    }

    fn end_amended(&mut self) {
        let Some(id) = self.amended.take() else {
            return;
        };
        if let Some(turn) = self.session(&id).running.take() {
            self.finish_turn(&id, &turn, "cancelled");
        }
        self.run_queue(&id);
    }

    fn push_prompt(
        &mut self,
        id: &str,
        connection: usize,
        request_id: Option<Value>,
        prompt: Vec<Value>,
        amending: Option<&str>,
    ) {
        self.prompts_seen += 1;
        let message_id = format!("msg_{}", self.prompts_seen);
        let position = self.session(id).queue.len();
        let mut added = json!({
            "sessionId": id,
            "messageId": message_id,
            "originator": {"clientId": format!("cli_{connection}")},
            "prompt": prompt,
            "position": position,
            "queueDepth": position + 1,
        });
        if let Some(amending) = amending {
            added["_meta"] = json!({"hydra-acp": {"amending": amending}});
        }
        self.announce(id, "hydra-acp/prompt_queue/added", &added);
        self.session(id).queue.push_back(Queued {
            message_id,
            connection,
            request_id,
            prompt,
            sent_from: None,
        });
    }

    /// Runs every queued prompt to its end; the sender hears neither its
    /// prompt's echo nor `turn_complete`, but the reply to `session/prompt`.
    fn run_queue(&mut self, id: &str) {
        while !self.session(id).held && self.session(id).running.is_none() {
            let Some(turn) = self.session(id).queue.pop_front() else {
                return;
            };
            self.announce(
                id,
                "hydra-acp/prompt_queue/removed",
                &json!({"sessionId": id, "messageId": turn.message_id, "reason": "started"}),
            );
            let sender = Some(turn.connection);
            let mut sent_by = json!({"clientId": format!("cli_{}", turn.connection)});
            if let Some(from) = &turn.sent_from {
                sent_by["fromSession"] = json!(from);
                if let Some((row, _)) = self.rows.get(from) {
                    sent_by["fromSessionTitle"] = row["title"].clone();
                }
            }
            self.record(
                id,
                json!({"sessionUpdate": "prompt_received", "sentBy": sent_by}),
                sender,
            );
            for block in &turn.prompt {
                self.record(
                    id,
                    json!({"sessionUpdate": "user_message_chunk", "content": block, "messageId": turn.message_id}),
                    sender,
                );
            }
            let reply = self.session(id).reply.clone().unwrap_or_else(|| {
                vec![json!({
                    "sessionUpdate": "agent_message_chunk",
                    "content": {"type": "text", "text": "ok"},
                    "messageId": format!("reply-{}", turn.message_id),
                })]
            });
            for update in reply {
                self.record(id, update, None);
            }
            if self.session(id).stalled {
                self.session(id).running = Some(turn);
                return;
            }
            self.finish_turn(id, &turn, "end_turn");
        }
    }

    fn finish_turn(&mut self, id: &str, turn: &Queued, stop_reason: &str) {
        let Some(request_id) = &turn.request_id else {
            self.record(
                id,
                json!({"sessionUpdate": "turn_complete", "stopReason": stop_reason}),
                None,
            );
            return;
        };
        let answer = if let Some(message) = self.session(id).failing.take() {
            json!({"jsonrpc": "2.0", "id": request_id, "error": {"code": -32603, "message": message}})
        } else {
            self.record(
                id,
                json!({"sessionUpdate": "turn_complete", "stopReason": stop_reason}),
                Some(turn.connection),
            );
            json!({"jsonrpc": "2.0", "id": request_id, "result": {"stopReason": stop_reason}})
        };
        if let Some(connection) = self.connections.get(&turn.connection) {
            let _ = connection.out.send(Message::text(answer.to_string()));
        }
    }

    /// The running turn ends `cancelled`; with none of ours running, another
    /// client's turn is taken to be the one in flight.
    fn cancel(&mut self, id: &str) {
        match self.session(id).running.take() {
            Some(turn) => self.finish_turn(id, &turn, "cancelled"),
            None => {
                self.record(
                    id,
                    json!({"sessionUpdate": "turn_complete", "stopReason": "cancelled"}),
                    None,
                );
            }
        }
        self.run_queue(id);
    }

    /// `PROTOCOL.md` § `hydra-acp/prompt/cancel`: the prompt leaves the queue
    /// `removed {cancelled}`, then its `session/prompt` is answered `cancelled`.
    fn cancel_queued(&mut self, params: &Value) -> Value {
        self.prompt_cancels.push(params.clone());
        let id = params["sessionId"].as_str().unwrap_or_default().to_string();
        let message_id = params["messageId"].as_str().unwrap_or_default();
        let session = self.session(&id);
        if session
            .running
            .as_ref()
            .is_some_and(|turn| turn.message_id == message_id)
        {
            return json!({"cancelled": false, "reason": "already_running"});
        }
        let Some(at) = session
            .queue
            .iter()
            .position(|queued| queued.message_id == message_id)
        else {
            return json!({"cancelled": false, "reason": "not_found"});
        };
        let Some(queued) = session.queue.remove(at) else {
            return json!({"cancelled": false, "reason": "not_found"});
        };
        self.announce(
            &id,
            "hydra-acp/prompt_queue/removed",
            &json!({"sessionId": id, "messageId": message_id, "reason": "cancelled"}),
        );
        if let (Some(request_id), Some(connection)) =
            (&queued.request_id, self.connections.get(&queued.connection))
        {
            let answer =
                json!({"jsonrpc": "2.0", "id": request_id, "result": {"stopReason": "cancelled"}});
            let _ = connection.out.send(Message::text(answer.to_string()));
        }
        json!({"cancelled": true, "reason": "ok"})
    }

    /// `rewindSession`: refused while anything runs or is queued, else the cut.
    fn rewind(&mut self, params: &Value) -> Result<Value, Value> {
        self.rewinds.push(params.clone());
        let id = params["sessionId"].as_str().unwrap_or_default().to_string();
        if !self.sessions.contains_key(&id) {
            return Err(json!({"code": -32001, "message": format!("session not found: {id}")}));
        }
        let session = self.session(&id);
        if let Some((code, message)) = session.refusing_rewind.take() {
            return Err(json!({"code": code, "message": message}));
        }
        if session.busy || session.running.is_some() || !session.queue.is_empty() {
            return Err(json!({
                "code": -32600,
                "message": "the session is busy; wait for the current turn and queued prompts to finish, then try again",
            }));
        }
        self.cut_after_turn(&id, params["keepThrough"].as_str(), true)
    }

    /// `forkSession`, then `forkAndAttach`: the forker hears the replay ahead
    /// of the reply. A synthesis fork here writes no summary.
    fn fork(
        &mut self,
        connection: usize,
        out: &mpsc::UnboundedSender<Message>,
        params: &Value,
    ) -> Result<Value, Value> {
        if self.forking == Forking::Unadvertised {
            return Err(
                json!({"code": -32601, "message": "method not found: hydra-acp/session/fork"}),
            );
        }
        self.forks.push(params.clone());
        let source = params["sessionId"].as_str().unwrap_or_default().to_string();
        let Some(session) = self.sessions.get(&source) else {
            return Err(
                json!({"code": -32001, "message": format!("source session not found: {source}")}),
            );
        };
        let history = &session.history;
        let kept = match params["forkAt"].as_str() {
            Some(fork_at) => {
                let Some(at) = history.iter().rposition(|(_, update)| {
                    update["sessionUpdate"] == "user_message_chunk"
                        && update["messageId"] == fork_at
                }) else {
                    return Err(json!({
                        "code": -32602,
                        "message": format!("forkAt messageId not found in source history: {fork_at}"),
                    }));
                };
                history[at..]
                    .iter()
                    .position(|(_, update)| update["sessionUpdate"] == "turn_complete")
                    .map_or(history.len(), |end| at + end + 1)
            }
            None if params["mode"] == "verbatim" => history
                .iter()
                .rposition(|(_, update)| update["sessionUpdate"] == "turn_complete")
                .map_or(0, |end| end + 1),
            None => history.len(),
        };
        let copied: Vec<Value> = history[..kept]
            .iter()
            .map(|(_, update)| update.clone())
            .collect();
        let declaration = session.declaration.clone();
        let forked = format!("hydra_fork_{}", self.forks.len());
        for update in copied {
            let seq = self.next_seq;
            self.next_seq += SEQ_STRIDE;
            let _ = out.send(notification(&forked, &update, Some(seq)));
            self.session(&forked).history.push((seq, update));
        }
        self.session(&forked).declaration = declaration;
        if let Some(seeding) = self.seeding_forks.clone() {
            self.session(&forked).refusing_rewind = Some(seeding);
        }
        if let Some(attached) = self.connections.get_mut(&connection) {
            attached.attached.insert(forked.clone());
        }
        if let Some((row, _)) = self.rows.get(&source) {
            let mut row = row.clone();
            row["sessionId"] = json!(forked);
            row["forkedFromSessionId"] = json!(source);
            row["status"] = json!("warm");
            row["interactive"] = json!(false);
            self.tick += 1;
            let tick = self.tick;
            self.rows.insert(forked.clone(), (row, tick));
        }
        Ok(
            json!({"sessionId": forked, "forkedFromSessionId": source, "forkedAt": params["forkAt"].as_str().unwrap_or_default()}),
        )
    }

    /// A prompt makes a session interactive, as hydra's `Session.prompt` does
    /// to a fork, which it creates otherwise.
    fn promote(&mut self, id: &str) {
        let Some((row, changed)) = self.rows.get_mut(id) else {
            return;
        };
        if row["interactive"] != json!(true) {
            row["interactive"] = json!(true);
            self.tick += 1;
            *changed = self.tick;
        }
    }

    /// `truncateAfterTurn`: the turn holding `keep` stays whole, and every
    /// attached client hears `_hydra_history_truncated`, unrecorded.
    fn cut_after_turn(
        &mut self,
        id: &str,
        keep: Option<&str>,
        announced: bool,
    ) -> Result<Value, Value> {
        let history = &self.session(id).history;
        let cut = match keep {
            None => 0,
            Some(keep) => {
                let Some(at) = history.iter().rposition(|(_, update)| {
                    update["sessionUpdate"] == "user_message_chunk" && update["messageId"] == keep
                }) else {
                    return Err(json!({
                        "code": -32602,
                        "message": format!("keepThrough messageId not found in the session's recent history: {keep}"),
                    }));
                };
                history[at..]
                    .iter()
                    .position(|(_, update)| update["sessionUpdate"] == "turn_complete")
                    .map_or(history.len(), |end| at + end + 1)
            }
        };
        let removed = history.len() - cut;
        self.session(id).history.truncate(cut);
        if announced && removed > 0 {
            let truncated =
                json!({"sessionUpdate": "_hydra_history_truncated", "keepThrough": keep});
            self.send_attached(id, &notification(id, &truncated, None), None);
        }
        Ok(json!({"sessionId": id, "removed": removed}))
    }

    fn set_config_option(&mut self, connection: usize, params: &Value) -> Result<Value, Value> {
        self.set_config_options.push(params.clone());
        let id = params["sessionId"].as_str().unwrap_or_default().to_string();
        let mut options = self
            .session(&id)
            .declaration
            .as_ref()
            .and_then(|declared| declared.get("configOptions"))
            .cloned()
            .unwrap_or_else(|| json!([]));
        if let Some(option) = options
            .as_array_mut()
            .into_iter()
            .flatten()
            .find(|option| option["id"] == params["configId"])
        {
            option["currentValue"] = params["value"].clone();
        } else {
            return Err(
                json!({"code": -32602, "message": format!("unknown configId {}", params["configId"])}),
            );
        }
        if let Some(Value::Object(declared)) = self.session(&id).declaration.as_mut() {
            declared.insert("configOptions".into(), options.clone());
        }
        self.record(
            &id,
            json!({"sessionUpdate": "config_option_update", "configOptions": options}),
            Some(connection),
        );
        Ok(json!({"configOptions": options}))
    }
}

struct Connection {
    out: mpsc::UnboundedSender<Message>,
    attached: HashSet<String>,
    viewing: HashSet<String>,
}

impl std::fmt::Debug for FakeHydra {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FakeHydra")
            .field("url", &self.url)
            .finish_non_exhaustive()
    }
}

impl FakeHydra {
    /// # Panics
    /// When no loopback port can be bound.
    #[expect(
        clippy::expect_used,
        reason = "a fixture with no loopback port has nothing to serve on"
    )]
    pub async fn start(token: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("a loopback port");
        let port = listener.local_addr().expect("bound").port();
        let state = Arc::new(Mutex::new(State {
            token: token.to_string(),
            next_seq: FIRST_SEQ,
            ..State::default()
        }));
        let hanging = Arc::new(Notify::new());
        let serving = tokio::spawn(serve(listener, Arc::clone(&state), Arc::clone(&hanging)));
        Self {
            url: format!("ws://127.0.0.1:{port}/acp"),
            state,
            hanging,
            serving,
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Adds a session with nothing recorded.
    pub fn add_session(&self, id: &str) {
        self.state().sessions.entry(id.to_string()).or_default();
    }

    /// Sets whether a session's row reads busy.
    pub fn set_busy(&self, id: &str, busy: bool) {
        self.state()
            .sessions
            .entry(id.to_string())
            .or_default()
            .busy = busy;
    }

    /// Records `update` as hydra would, sends it to every connection attached
    /// to `id`, and returns the `seq` it was stamped with.
    pub fn record(&self, id: &str, update: Value) -> u64 {
        self.state().record(id, update, None)
    }

    /// Sends `update` unrecorded and unstamped, as hydra's
    /// `broadcastSyntheticText` does.
    pub fn notify(&self, id: &str, update: &Value) {
        let state = self.state();
        state.send_attached(id, &notification(id, update, None), None);
    }

    /// Fields merged into each later `session/attach` result for `id`, as
    /// `{"configOptions": [...], "modes": {...}}`.
    pub fn declare(&self, id: &str, declaration: Value) {
        self.state().session(id).declaration = Some(declaration);
    }

    /// Records `update` on the same connection right behind the next attach
    /// reply for `id`, as an agent a resurrecting attach started would.
    pub fn record_after_attach(&self, id: &str, update: Value) {
        self.state().session(id).after_attach = Some(update);
    }

    /// What the agent answers each prompt in `id` with; one text chunk when unset.
    pub fn reply_with(&self, id: &str, updates: Vec<Value>) {
        self.state().session(id).reply = Some(updates);
    }

    /// Prompts queue in `id` and none starts until [`Self::release`].
    pub fn hold_prompts(&self, id: &str) {
        self.state().session(id).held = true;
    }

    /// Prompts to `id` never reach hydra, as one written to a socket that
    /// already died does not.
    pub fn lose_prompts(&self, id: &str) {
        self.state().losing.insert(id.to_string());
    }

    /// How many prompts [`Self::lose_prompts`] kept from hydra.
    pub fn lost_prompts(&self) -> usize {
        self.state().lost_prompts
    }

    /// A started turn in `id` streams its reply and runs on until cancelled.
    pub fn stall_turns(&self, id: &str) {
        self.state().session(id).stalled = true;
    }

    /// Fields merged into each later `session/new` result, as [`Self::declare`] takes.
    pub fn declare_new(&self, declaration: Value) {
        self.state().new_declaration = Some(declaration);
    }

    /// Recorded right behind each later `session/new` reply, as hydra sends its
    /// attach replay once the reply is flushed (`acp-ws.ts`, `setImmediate`).
    pub fn announce_on_new(&self, update: Value) {
        self.state().on_new = Some(update);
    }

    /// Every `session/new` heard, in order.
    pub fn news(&self) -> Vec<Value> {
        self.state().news.clone()
    }

    /// Every later `session/attach` is heard and never answered.
    pub fn hold_attaches(&self) {
        self.state().attaching = Attaching::Held;
    }

    /// Later `session/new` requests go unanswered until [`Self::release_news`].
    pub fn hold_news(&self) {
        self.state().holding_news = true;
    }

    /// How many `session/new` requests are held.
    pub fn held_news(&self) -> usize {
        self.state().held_news.len()
    }

    /// Answers every held `session/new`, and stops holding.
    pub fn release_news(&self) {
        let mut state = self.state();
        state.holding_news = false;
        for (connection, request) in std::mem::take(&mut state.held_news) {
            let Some(out) = state
                .connections
                .get(&connection)
                .map(|held| held.out.clone())
            else {
                continue;
            };
            answer(&mut state, connection, &out, &request);
        }
    }

    /// `GET /v1/config` answers 500 from now on.
    pub fn fail_config(&self) {
        self.state().config_route = ConfigRoute::Failing;
    }

    /// The working directory the fake names for new sessions.
    pub fn set_default_cwd(&self, cwd: &str) {
        self.state().default_cwd = Some(cwd.to_string());
    }

    /// The `agentInfo.version` `initialize` answers with, 0.1.203 unless set.
    pub fn set_version(&self, version: &str) {
        self.state().version = Some(version.to_string());
    }

    /// A `session/new` in `cwd` fails as hydra 0.1.207's does for a directory
    /// that does not exist: Node blames the agent's command.
    pub fn lack_directory(&self, cwd: &str) {
        self.state().absent_dirs.insert(cwd.to_string());
    }

    /// A workspace asked for in `cwd` fails as hydra 0.1.207's git provider
    /// does outside a repository.
    pub fn outside_repository(&self, cwd: &str) {
        self.refuse_workspaces(
            cwd,
            &format!("{cwd} is not a git repository (or git is unavailable)"),
        );
    }

    /// A workspace asked for in `cwd` fails for `reason`.
    pub fn refuse_workspaces(&self, cwd: &str, reason: &str) {
        self.state()
            .unisolable
            .insert(cwd.to_string(), reason.to_string());
    }

    /// The next `_session/steering` reply in `id`. `"enqueue": true` also runs
    /// the steer as hydra's amend does, and `"park": true` holds the request
    /// until the next one on its connection; both are stripped from the reply.
    pub fn steer_with(&self, id: &str, reply: Value) {
        self.state().session(id).steering = Some(reply);
    }

    /// Recorded for every client right behind the next `session/set_config_option` reply.
    pub fn record_after_config_reply(&self, update: Value) {
        self.state().after_config_reply = Some(update);
    }

    /// Every `_session/steering` heard, in order.
    pub fn steerings(&self) -> Vec<Value> {
        self.state().steerings.clone()
    }

    /// Every `session/prompt`'s `prompt` heard, in order.
    pub fn prompts(&self) -> Vec<Value> {
        self.state().prompts.clone()
    }

    /// Every `session/cancel` heard, in order.
    pub fn cancels(&self) -> Vec<Value> {
        self.state().cancels.clone()
    }

    /// Every `hydra-acp/prompt/cancel` heard, in order.
    pub fn prompt_cancels(&self) -> Vec<Value> {
        self.state().prompt_cancels.clone()
    }

    /// Every `session/set_config_option` heard, in order.
    pub fn set_config_options(&self) -> Vec<Value> {
        self.state().set_config_options.clone()
    }

    /// The agent ends the running turn in `id`, as it would with no client
    /// attached: the sender, if still connected, gets the `session/prompt` reply.
    pub fn end_turn(&self, id: &str, stop_reason: &str) {
        let mut state = self.state();
        if let Some(turn) = state.session(id).running.take() {
            state.finish_turn(id, &turn, stop_reason);
        }
        state.run_queue(id);
    }

    /// Lets a held session's queued work run.
    pub fn release(&self, id: &str) {
        let mut state = self.state();
        state.session(id).held = false;
        state.run_queue(id);
    }

    /// Sends `session/request_permission` to every connection attached to
    /// `id`, as hydra fans one out, and returns the request's id.
    pub fn ask_permission(&self, id: &str, tool_call_id: &str) -> String {
        self.ask_permission_with(id, tool_call_id, json!({}))
    }

    /// [`Self::ask_permission`], with `overrides` laid over its params.
    pub fn ask_permission_with(&self, id: &str, tool_call_id: &str, overrides: Value) -> String {
        let mut state = self.state();
        state.permissions_asked += 1;
        let request_id = format!("perm-{}", state.permissions_asked);
        let mut params = json!({
            "sessionId": id,
            "toolCall": {"toolCallId": tool_call_id, "title": "Run ls", "kind": "execute"},
            "options": [
                {"optionId": "allow_once", "name": "Allow", "kind": "allow_once"},
                {"optionId": "reject_once", "name": "Reject", "kind": "reject_once"},
            ],
        });
        if let (Some(params), Value::Object(overrides)) = (params.as_object_mut(), overrides) {
            params.extend(overrides);
        }
        let request = json!({
            "jsonrpc": "2.0",
            "id": request_id,
            "method": "session/request_permission",
            "params": params,
        });
        state.send_attached(id, &Message::text(request.to_string()), None);
        request_id
    }

    /// Another client answered first.
    pub fn resolve_elsewhere(&self, id: &str, tool_call_id: &str, option_id: &str) {
        let update = json!({
            "sessionUpdate": "permission_resolved",
            "toolCallId": tool_call_id,
            "outcome": {"kind": "selected", "optionId": option_id},
            "chosenOptionId": option_id,
            "resolvedBy": {"clientId": "cli_other"},
        });
        self.state()
            .send_attached(id, &notification(id, &update, None), None);
    }

    /// Every reply a client sent to a request the daemon made of it.
    pub fn answers(&self) -> Vec<Value> {
        self.state().answers.clone()
    }

    /// The next prompt in `id` is refused with this error before it is queued.
    pub fn refuse_next_prompt(&self, id: &str, code: i64, message: &str) {
        self.state().session(id).refusing = Some((code, message.to_string()));
    }

    /// The next prompt in `id` ends in a JSON-RPC error instead of a stop reason.
    pub fn fail_next_prompt(&self, id: &str, message: &str) {
        self.state().session(id).failing = Some(message.to_string());
    }

    /// `initialize` stops advertising `session.rewind`, for later connections.
    pub fn lack_rewind(&self) {
        self.state().rewinding = Rewinding::Unadvertised;
    }

    /// The next `hydra-acp/session/rewind` in `id` is refused with this error.
    pub fn refuse_next_rewind(&self, id: &str, code: i64, message: &str) {
        self.state().session(id).refusing_rewind = Some((code, message.to_string()));
    }

    /// Later rewinds are recorded and never answered or applied.
    pub fn hold_rewinds(&self) {
        self.state().rewinding = Rewinding::Held;
    }

    /// Later rewinds cut the history, then are neither announced nor answered.
    pub fn cut_rewinds_unanswered(&self) {
        self.state().rewinding = Rewinding::Unanswered;
    }

    /// Every `hydra-acp/session/rewind` heard, in order.
    pub fn rewinds(&self) -> Vec<Value> {
        self.state().rewinds.clone()
    }

    /// Another client rewinds `id` to keep through `keep`, or to nothing.
    pub fn rewind_elsewhere(&self, id: &str, keep: Option<&str>) {
        let _ = self.state().cut_after_turn(id, keep, true);
    }

    /// `initialize` stops advertising `session.fork`, for later connections.
    pub fn lack_fork(&self) {
        self.state().forking = Forking::Unadvertised;
    }

    /// `initialize` advertises `session.fork` without `synthesis`, for later connections.
    pub fn fork_without_synthesis(&self) {
        self.state().forking = Forking::Copying;
    }

    /// Each later fork refuses its first rewind as one still seeding its agent
    /// does (`Session.seedFromFork`).
    pub fn seed_forks(&self) {
        self.state().seeding_forks = Some((
            -32600,
            "hydra is driving the agent right now (compaction seed or transcript injection); this clears by itself, so try again in a moment".to_string(),
        ));
    }

    /// Every `hydra-acp/session/fork` heard, in order.
    pub fn forks(&self) -> Vec<Value> {
        self.state().forks.clone()
    }

    /// As compaction does: `seq` no longer names a resume point.
    pub fn forget(&self, id: &str, seq: u64) {
        self.state()
            .sessions
            .entry(id.to_string())
            .or_default()
            .forgotten
            .insert(seq);
    }

    /// Closes every open connection; the daemon goes on listening.
    pub fn drop_connections(&self) {
        for (_, connection) in self.state().connections.drain() {
            let _ = connection.out.send(Message::Close(None));
        }
    }

    /// The daemon stops: every connection closes and new ones are refused
    /// until [`Self::come_back`]. Its sessions and rows are kept, as on disk,
    /// and every running turn is lost with its agent, recording no end.
    pub fn go_down(&self) {
        let mut state = self.state();
        state.down = true;
        for session in state.sessions.values_mut() {
            session.running = None;
        }
        drop(state);
        self.drop_connections();
    }

    /// Accepts connections again after going down.
    pub fn come_back(&self) {
        self.state().down = false;
    }

    /// Every connection, open or later, stops reading and answering —
    /// pings included — and is never closed.
    pub fn hang(&self) {
        self.state().hung = true;
        self.hanging.notify_waiters();
    }

    /// How many connections are open.
    pub fn connections(&self) -> usize {
        self.state().connections.len()
    }

    /// Every `session/attach` heard, in order.
    pub fn attaches(&self) -> Vec<Value> {
        self.state().attaches.clone()
    }

    /// Every `session/close` heard, in order.
    pub fn closes(&self) -> Vec<Value> {
        self.state().closes.clone()
    }

    /// Refuses the next `session/attach`.
    pub fn refuse_next_attach(&self) {
        self.state().attach_refusal = Some(json!({"code": -32603, "message": "attach refused"}));
    }

    /// Refuses the next `session/close`.
    pub fn refuse_next_close(&self) {
        self.state().close_refusal = Some(json!({"code": -32603, "message": "close refused"}));
    }

    /// Refuses the next `session/delete` with `code` and `message`.
    pub fn refuse_next_delete(&self, code: i64, message: &str) {
        self.state().delete_refusal = Some(json!({"code": code, "message": message}));
    }

    /// Every `session/delete` heard, in order.
    pub fn deletes(&self) -> Vec<Value> {
        self.state().deletes.clone()
    }

    /// Adds or replaces a row of `GET /v1/sessions`, keyed by its `sessionId`,
    /// `interactive` unless it says otherwise.
    pub fn put_row(&self, mut row: Value) {
        if row.get("interactive").is_none() {
            row["interactive"] = json!(true);
        }
        let mut state = self.state();
        state.tick += 1;
        let tick = state.tick;
        let id = row["sessionId"].as_str().unwrap_or_default().to_string();
        state.rows.insert(id, (row, tick));
    }

    /// The row turns cold with no change since the last cursor, so an
    /// incremental poll leaves it out.
    pub fn cool_unchanged(&self, id: &str) {
        if let Some((row, _)) = self.state().rows.get_mut(id) {
            row["status"] = json!("cold");
        }
    }

    /// Takes a session off the listing, recorded as removed.
    pub fn remove_row(&self, id: &str) {
        let mut state = self.state();
        state.tick += 1;
        let tick = state.tick;
        state.rows.remove(id);
        state.removed.push((id.to_string(), tick));
    }

    /// Drops the row without naming it in `removed`, as hydra does for a
    /// record deleted while it was stopped.
    pub fn remove_row_unannounced(&self, id: &str) {
        self.state().rows.remove(id);
    }

    /// The `since` of every `GET /v1/sessions` heard, in order.
    pub fn polls(&self) -> Vec<Option<String>> {
        self.state().polls.clone()
    }

    /// Every `PATCH /v1/sessions/:id` heard, as its path and body, in order.
    pub fn patches(&self) -> Vec<(String, Value)> {
        self.state().patches.clone()
    }

    /// Every history read heard, in order.
    pub fn history_reads(&self) -> Vec<String> {
        self.state().history_reads.clone()
    }

    /// Fails the next history page read.
    pub fn fail_next_history_page(&self) {
        self.state().history_pages = HistoryPages::FailingOnce;
    }

    /// Never answers a history page read.
    pub fn hang_history_pages(&self) {
        self.state().history_pages = HistoryPages::Hung;
    }

    /// `GET /v1/agents`'s listing.
    pub fn put_agents(&self, agents: Vec<Value>) {
        self.state().agents = Some(agents);
    }

    /// `GET /v1/config`'s `defaultAgent`; unset, the route answers 404.
    pub fn set_default_agent(&self, id: &str) {
        self.state().default_agent = Some(id.to_string());
    }

    /// The subprotocols of the last upgrade the daemon accepted or refused.
    pub fn subprotocols(&self) -> Vec<String> {
        self.state().subprotocols.clone()
    }
}

fn notification(session_id: &str, update: &Value, seq: Option<u64>) -> Message {
    let mut params = json!({"sessionId": session_id, "update": update});
    if let Some(seq) = seq {
        params["_meta"] = json!({"hydra-acp": {"seq": seq, "recordedAt": seq}});
    }
    Message::text(
        json!({"jsonrpc": "2.0", "method": "session/update", "params": params}).to_string(),
    )
}

// tungstenite's `Callback` fixes the refusal's type at `ErrorResponse`.
#[allow(clippy::result_large_err)]
async fn serve(listener: TcpListener, state: Arc<Mutex<State>>, hanging: Arc<Notify>) {
    while let Ok((mut stream, _)) = listener.accept().await {
        if state.lock().unwrap_or_else(PoisonError::into_inner).down {
            continue;
        }
        let state = Arc::clone(&state);
        let hanging = Arc::clone(&hanging);
        tokio::spawn(async move {
            let Ok(Some(head)) = http::read_head(&mut stream).await else {
                return;
            };
            if !head.is_websocket_upgrade() {
                let (verb, target) = head
                    .method_and_target()
                    .map(|(verb, target)| (verb.to_string(), target.to_string()))
                    .unwrap_or_default();
                let read = head.into_read_bytes();
                let authorized = bearer(&read).is_some_and(|token| {
                    token == state.lock().unwrap_or_else(PoisonError::into_inner).token
                });
                let reply = if !authorized {
                    None
                } else if verb == "PATCH" {
                    let body = read_body(&mut stream, read).await;
                    Some(patch(
                        &mut state.lock().unwrap_or_else(PoisonError::into_inner),
                        &target,
                        &body,
                    ))
                } else {
                    let replied = {
                        let mut state = state.lock().unwrap_or_else(PoisonError::into_inner);
                        rest(&mut state, &target)
                    };
                    let hung = target.contains("/history/page")
                        && state
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .history_pages
                            == HistoryPages::Hung;
                    if hung {
                        std::future::pending::<()>().await;
                    }
                    Some(replied)
                };
                let reply = if let Some(reply) = reply {
                    reply
                } else {
                    http::response(
                        401,
                        "Unauthorized",
                        "application/json",
                        br#"{"error":"missing or invalid bearer"}"#,
                    )
                };
                let _ = stream.write_all(&reply).await;
                return;
            }
            let stream = http::Replay::new(head.into_read_bytes(), stream);
            let checking = Arc::clone(&state);
            let check = move |request: &Request, mut response: Response| {
                let offered: Vec<String> = request
                    .headers()
                    .get("Sec-WebSocket-Protocol")
                    .and_then(|value| value.to_str().ok())
                    .map(|value| {
                        value
                            .split(',')
                            .map(|item| item.trim().to_string())
                            .collect()
                    })
                    .unwrap_or_default();
                let mut state = checking.lock().unwrap_or_else(PoisonError::into_inner);
                let token = format!("{TOKEN_PREFIX}{}", state.token);
                state.subprotocols.clone_from(&offered);
                if !offered.iter().any(|item| item == SUBPROTOCOL) || !offered.contains(&token) {
                    let mut refused = ErrorResponse::new(Some("unauthorized".into()));
                    *refused.status_mut() = StatusCode::UNAUTHORIZED;
                    return Err(refused);
                }
                response.headers_mut().insert(
                    "Sec-WebSocket-Protocol",
                    HeaderValue::from_static(SUBPROTOCOL),
                );
                Ok(response)
            };
            let Ok(socket) = tokio_tungstenite::accept_hdr_async_with_config(
                stream,
                check,
                Some(websocket_config()),
            )
            .await
            else {
                return;
            };
            connection(socket, state, hanging).await;
        });
    }
}

/// The JSON body after the head, `Content-Length` bytes of it.
async fn read_body<S: AsyncRead + Unpin>(stream: &mut S, read: Vec<u8>) -> Value {
    let Some(head_end) = read.windows(4).position(|window| window == b"\r\n\r\n") else {
        return Value::Null;
    };
    let length = std::str::from_utf8(&read[..head_end])
        .ok()
        .and_then(|head| {
            head.lines().find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.trim()
                    .eq_ignore_ascii_case("content-length")
                    .then(|| value.trim().parse::<usize>().ok())
                    .flatten()
            })
        })
        .unwrap_or(0);
    let mut body = read[head_end + 4..].to_vec();
    while body.len() < length {
        let mut chunk = vec![0; length - body.len()];
        match stream.read(&mut chunk).await {
            Ok(0) | Err(_) => break,
            Ok(count) => body.extend_from_slice(&chunk[..count]),
        }
    }
    serde_json::from_slice(&body).unwrap_or(Value::Null)
}

/// `PROTOCOL.md` § `PATCH /v1/sessions/:id`: one field per call, 204 on success.
fn patch(state: &mut State, target: &str, body: &Value) -> Vec<u8> {
    state.patches.push((target.to_string(), body.clone()));
    let refused = |status: u16, reason: &str, error: &str| {
        http::response(
            status,
            reason,
            "application/json",
            json!({"error": error}).to_string().as_bytes(),
        )
    };
    let Some(id) = target.strip_prefix("/v1/sessions/") else {
        return refused(404, "Not Found", "not found");
    };
    let id = id.to_string();
    if !state.rows.contains_key(&id) {
        return refused(404, "Not Found", "session not found");
    }
    let field = match (body.get("read"), body.get("title")) {
        (Some(Value::Bool(read)), _) => ("unread", json!(!read)),
        (None, Some(Value::String(title))) if !title.trim().is_empty() => ("title", json!(title)),
        _ => return refused(400, "Bad Request", "title must be a non-empty string"),
    };
    state.tick += 1;
    let tick = state.tick;
    if let Some((row, changed)) = state.rows.get_mut(&id) {
        row[field.0] = field.1;
        *changed = tick;
    }
    http::response_head(204, "No Content", "application/json", 0, "no-store")
}

fn bearer(head: &[u8]) -> Option<String> {
    let text = std::str::from_utf8(head).ok()?;
    text.lines().find_map(|line| {
        let (name, value) = line.split_once(':')?;
        name.trim()
            .eq_ignore_ascii_case("authorization")
            .then(|| {
                value
                    .trim()
                    .strip_prefix("Bearer ")
                    .map(ToString::to_string)
            })
            .flatten()
    })
}

/// hydra's `pageBefore`: the newest `turns` turns, each opening at its
/// `prompt_received`.
fn history_page(state: &State, id: &str, query: &str) -> Value {
    let turns: usize = query
        .split('&')
        .find_map(|pair| pair.strip_prefix("turns="))
        .and_then(|turns| turns.parse().ok())
        .unwrap_or(10);
    let history = state
        .sessions
        .get(id)
        .map(|session| session.history.as_slice())
        .unwrap_or_default();
    let opening = history
        .iter()
        .enumerate()
        .rev()
        .filter(|(_, (_, update))| update["sessionUpdate"] == "prompt_received")
        .nth(turns.saturating_sub(1))
        .map_or(0, |(at, _)| at);
    let entries: Vec<Value> = history[opening..]
        .iter()
        .map(|(seq, update)| {
            json!({
                "method": "session/update",
                "params": {"sessionId": id, "update": update},
                "recordedAt": seq,
                "seq": seq,
            })
        })
        .collect();
    json!({"entries": entries, "hasMore": opening > 0})
}

/// `PROTOCOL.md` § `GET /v1/sessions`: every warm row, the cold rows changed
/// at or after `since`, and the ids removed since; only interactive ones
/// unless `includeNonInteractive=1`.
fn rest(state: &mut State, target: &str) -> Vec<u8> {
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let not_found = || {
        http::response(
            404,
            "Not Found",
            "application/json",
            br#"{"error":"not found"}"#,
        )
    };
    let ok =
        |body: Value| http::response(200, "OK", "application/json", body.to_string().as_bytes());
    if let Some(id) = path
        .strip_prefix("/v1/sessions/")
        .and_then(|rest| rest.strip_suffix("/history/page"))
    {
        state.history_reads.push(id.to_string());
        if state.history_pages == HistoryPages::FailingOnce {
            state.history_pages = HistoryPages::Answered;
            return http::response(
                500,
                "Internal Server Error",
                "application/json",
                br#"{"error":"failed"}"#,
            );
        }
        return ok(history_page(state, id, query));
    }
    match path {
        "/v1/sessions" => {}
        "/v1/agents" => {
            return match &state.agents {
                Some(agents) => ok(json!({
                    "version": "1.0.0",
                    "fetchedAt": FIRST_SEQ,
                    "agents": agents,
                })),
                None => not_found(),
            };
        }
        "/v1/config" => {
            if state.config_route == ConfigRoute::Failing {
                return http::response(
                    500,
                    "Internal Server Error",
                    "application/json",
                    br#"{"error":"failed"}"#,
                );
            }
            if state.default_agent.is_none() && state.default_cwd.is_none() {
                return not_found();
            }
            let mut config = json!({});
            if let Some(id) = &state.default_agent {
                config["defaultAgent"] = json!(id);
            }
            if let Some(cwd) = &state.default_cwd {
                config["defaultCwd"] = json!(cwd);
            }
            return ok(config);
        }
        _ => return not_found(),
    }
    let since = query
        .split('&')
        .find_map(|pair| pair.strip_prefix("since="))
        .map(ToString::to_string);
    state.polls.push(since.clone());
    let from = since
        .as_deref()
        .and_then(|since| since.parse::<f64>().ok())
        .unwrap_or(0.0);
    let changed_since = |tick: u32| since.is_none() || f64::from(tick) >= from;
    let every = query
        .split('&')
        .any(|pair| pair == "includeNonInteractive=1");
    let sessions: Vec<&Value> = state
        .rows
        .values()
        .filter(|(row, _)| every || row["interactive"] == json!(true))
        .filter(|(row, tick)| row["status"] == "warm" || changed_since(*tick))
        .map(|(row, _)| row)
        .collect();
    let removed: Vec<&String> = state
        .removed
        .iter()
        .filter(|(_, tick)| since.is_some() && changed_since(*tick))
        .map(|(id, _)| id)
        .collect();
    let page = json!({
        "sessions": sessions,
        "removed": removed,
        "cursor": f64::from(state.tick) + 0.5,
    });
    ok(page)
}

async fn connection<S: AsyncRead + AsyncWrite + Send + Unpin + 'static>(
    socket: tokio_tungstenite::WebSocketStream<S>,
    state: Arc<Mutex<State>>,
    hanging: Arc<Notify>,
) {
    let (mut sink, mut stream) = socket.split();
    let (out, mut out_rx) = mpsc::unbounded_channel::<Message>();
    let id = {
        let mut held = state.lock().unwrap_or_else(PoisonError::into_inner);
        let id = held.next_connection;
        held.next_connection += 1;
        held.connections.insert(
            id,
            Connection {
                out: out.clone(),
                attached: HashSet::new(),
                viewing: HashSet::new(),
            },
        );
        id
    };
    let writer = tokio::spawn(async move {
        while let Some(message) = out_rx.recv().await {
            let closing = matches!(message, Message::Close(_));
            if sink.send(message).await.is_err() || closing {
                break;
            }
        }
        let _ = sink.close().await;
    });
    loop {
        let hang = hanging.notified();
        tokio::pin!(hang);
        hang.as_mut().enable();
        if state.lock().unwrap_or_else(PoisonError::into_inner).hung {
            std::future::pending::<()>().await;
        }
        let message = tokio::select! {
            () = &mut hang => std::future::pending().await,
            message = stream.next() => message,
        };
        let text = match message {
            Some(Ok(Message::Text(text))) => text,
            Some(Ok(Message::Ping(_) | Message::Pong(_))) => continue,
            _ => break,
        };
        let Ok(request) = serde_json::from_str::<Value>(&text) else {
            continue;
        };
        let mut held = state.lock().unwrap_or_else(PoisonError::into_inner);
        if request.get("method").is_none() {
            held.answers.push(request);
            continue;
        }
        answer(&mut held, id, &out, &request);
    }
    state
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .connections
        .remove(&id);
    writer.abort();
}

/// Holds a steering request scripted `"park": true`, and answers a held one
/// ahead of the next request, or behind it when also scripted `"late": true`;
/// `true` when `request` was held or already answered.
fn park(
    state: &mut State,
    connection: usize,
    out: &mpsc::UnboundedSender<Message>,
    request: &Value,
) -> bool {
    let params = &request["params"];
    if request["method"] == "_session/steering"
        && state
            .sessions
            .get(params["sessionId"].as_str().unwrap_or_default())
            .and_then(|session| session.steering.as_ref())
            .is_some_and(|scripted| scripted.get("park") == Some(&json!(true)))
    {
        state.steerings.push(params.clone());
        state.parked = Some(request.clone());
        return true;
    }
    let Some(mut held) = state.parked.take() else {
        return false;
    };
    let mut late = false;
    if let Some(scripted) = held["params"]["sessionId"]
        .as_str()
        .and_then(|session| state.sessions.get_mut(session))
        .and_then(|session| session.steering.as_mut())
        .and_then(Value::as_object_mut)
    {
        scripted.remove("park");
        late = scripted.remove("late") == Some(json!(true));
    }
    held["unparked"] = json!(true);
    if late {
        answer(state, connection, out, request);
    }
    answer(state, connection, out, &held);
    late
}

/// `None` when the prompt is queued, or never reached hydra: no reply yet.
fn prompt(
    state: &mut State,
    connection: usize,
    id: Value,
    params: &Value,
) -> Option<Result<Value, Value>> {
    let session_id = params["sessionId"].as_str().unwrap_or_default().to_string();
    if state.losing.contains(&session_id) {
        state.lost_prompts += 1;
        return None;
    }
    state.prompts.push(params["prompt"].clone());
    let attached = state
        .connections
        .get(&connection)
        .is_some_and(|held| held.attached.contains(&session_id));
    let refused = state.session(&session_id).refusing.take();
    if let Some((code, message)) = refused {
        Some(Err(json!({"code": code, "message": message})))
    } else if state.viewing(connection, &session_id) {
        Some(Err(
            json!({"code": -32011, "message": "session/prompt not permitted on a read-only attachment"}),
        ))
    } else if attached {
        let prompt = params["prompt"].as_array().cloned().unwrap_or_default();
        let sent_from = params
            .pointer("/_meta/hydra-acp/sentBy/sessionId")
            .and_then(Value::as_str)
            .map(str::to_string);
        state.enqueue(&session_id, connection, id, prompt, sent_from);
        None
    } else {
        Some(Err(
            json!({"code": -32001, "message": format!("not attached to {session_id}")}),
        ))
    }
}

fn answer(
    state: &mut State,
    connection: usize,
    out: &mpsc::UnboundedSender<Message>,
    request: &Value,
) {
    let Some(id) = request.get("id").cloned() else {
        return;
    };
    let params = request.get("params").cloned().unwrap_or(Value::Null);
    let method = request.get("method").and_then(Value::as_str);
    if park(state, connection, out, request) {
        return;
    }
    if method == Some("hydra-acp/session/rewind") && state.rewinding != Rewinding::Answered {
        state.rewinds.push(params.clone());
        if state.rewinding == Rewinding::Unanswered {
            let id = params["sessionId"].as_str().unwrap_or_default().to_string();
            let keep = params["keepThrough"].as_str().map(ToString::to_string);
            let cut = state.cut_after_turn(&id, keep.as_deref(), false);
            debug_assert!(cut.is_ok(), "{cut:?}");
        }
        return;
    }
    if method == Some("session/attach") && state.attaching == Attaching::Held {
        state.attaches.push(params);
        return;
    }
    if method == Some("session/new") && state.holding_news {
        state.held_news.push((connection, request.clone()));
        return;
    }
    let reply = match method {
        Some("initialize") => Ok(hello(state)),
        Some("session/attach") => attach(state, connection, out, &params),
        Some("session/prompt") => match prompt(state, connection, id.clone(), &params) {
            Some(reply) => reply,
            None => return,
        },
        Some("session/close") => close(state, connection, &params),
        Some("session/cancel") => {
            state.cancels.push(params.clone());
            let session_id = params["sessionId"].as_str().unwrap_or_default().to_string();
            state.cancel(&session_id);
            Ok(Value::Null)
        }
        Some("session/set_config_option") => state.set_config_option(connection, &params),
        Some("session/new") => new_or_unstartable(state, connection, &params),
        Some("_session/steering") => {
            if request.get("unparked").is_none() {
                state.steerings.push(params.clone());
            }
            Ok(steering(state, connection, &params))
        }
        Some("session/delete") => {
            if let Some(refusal) = state.delete_refusal.take() {
                state.deletes.push(params.clone());
                Err(refusal)
            } else {
                Ok(delete(state, &params))
            }
        }
        Some("hydra-acp/session/rewind") => state.rewind(&params),
        Some("hydra-acp/prompt/cancel") => Ok(state.cancel_queued(&params)),
        Some("hydra-acp/session/fork") => state.fork(connection, out, &params),
        Some("hydra-acp/mcp_tools/register") => {
            let registered = params["tools"].as_array().map_or(0, Vec::len);
            state.registered = Some((connection, params.clone()));
            Ok(json!({"ok": true, "registered": registered}))
        }
        Some(other) => {
            Err(json!({"code": -32601, "message": format!("method not found: {other}")}))
        }
        None => return,
    };
    let attached = reply.is_ok() && method == Some("session/attach");
    let created = match (&reply, method) {
        (Ok(result), Some("session/new")) => result["sessionId"].as_str().map(ToString::to_string),
        _ => None,
    };
    let frame = match reply {
        Ok(result) => json!({"jsonrpc": "2.0", "id": id, "result": result}),
        Err(error) => json!({"jsonrpc": "2.0", "id": id, "error": error}),
    };
    let _ = out.send(Message::text(frame.to_string()));
    if attached {
        let session_id = params["sessionId"].as_str().unwrap_or_default();
        if let Some(update) = state.session(session_id).after_attach.take() {
            state.record(session_id, update, None);
        }
    }
    if let (Some(session_id), Some(update)) = (created, state.on_new.clone()) {
        state.record(&session_id, update, None);
    }
    if method == Some("_session/steering") {
        state.end_amended();
    }
    if method == Some("session/set_config_option")
        && let Some(update) = state.after_config_reply.take()
    {
        let session_id = params["sessionId"].as_str().unwrap_or_default();
        state.record(session_id, update, None);
    }
}

fn hello(state: &State) -> Value {
    let mut hello = json!({
        "protocolVersion": 1,
        "agentInfo": {"name": "hydra", "version": state.version.as_deref().unwrap_or("0.1.203")},
        "agentCapabilities": {"loadSession": true},
    });
    if state.rewinding != Rewinding::Unadvertised {
        hello["_meta"]["hydra-acp"]["session"]["rewind"] = json!({});
    }
    let synthesis = match state.forking {
        Forking::Synthesising => Some(true),
        Forking::Copying => Some(false),
        Forking::Unadvertised => None,
    };
    if let Some(synthesis) = synthesis {
        hello["_meta"]["hydra-acp"]["session"]["fork"] =
            json!({"forkAt": true, "agentSwap": true, "synthesis": synthesis, "model": true});
    }
    hello
}

/// The agent stops and every attachment is dropped; the session stays, cold.
fn close(state: &mut State, connection: usize, params: &Value) -> Result<Value, Value> {
    state.closes.push(params.clone());
    if let Some(refusal) = state.close_refusal.take() {
        return Err(refusal);
    }
    let session_id = params["sessionId"].as_str().unwrap_or_default().to_string();
    if state.viewing(connection, &session_id) {
        return Err(
            json!({"code": -32011, "message": "session/close not permitted on a read-only attachment"}),
        );
    }
    let Some(session) = state.sessions.get_mut(&session_id) else {
        return Err(json!({"code": -32001, "message": format!("session {session_id} not found")}));
    };
    session.busy = false;
    state.announce(
        &session_id,
        "hydra-acp/session/closed",
        &json!({"sessionId": session_id}),
    );
    for connection in state.connections.values_mut() {
        connection.attached.remove(&session_id);
        connection.viewing.remove(&session_id);
    }
    state.set_row_status(&session_id, "cold");
    Ok(json!({}))
}

/// `injected` unless scripted, recorded for everyone but the steerer, as
/// hydra's `recordSteerAsUserMessageChunk` does.
fn steering(state: &mut State, connection: usize, params: &Value) -> Value {
    let id = params["sessionId"].as_str().unwrap_or_default().to_string();
    let prompt = params["prompt"].as_array().cloned().unwrap_or_default();
    let Some(mut scripted) = state.session(&id).steering.take() else {
        let text: String = prompt
            .iter()
            .filter_map(|block| block["text"].as_str())
            .collect();
        state.record(
            &id,
            json!({
                "sessionUpdate": "user_message_chunk",
                "content": {"type": "text", "text": text},
                "_meta": {"hydra-acp": {"steered": true}},
            }),
            Some(connection),
        );
        return json!({"outcome": "injected"});
    };
    let enqueue = scripted
        .as_object_mut()
        .and_then(|fields| fields.remove("enqueue"))
        == Some(json!(true));
    if enqueue {
        state.amend_on_head(&id, connection, prompt);
    }
    scripted
}

/// hydra attaches the creator itself, and lists the session warm only when it
/// was created interactive (`effectiveInteractive`, `session-manager.ts`).
fn new_or_unstartable(
    state: &mut State,
    connection: usize,
    params: &Value,
) -> Result<Value, Value> {
    match params["cwd"].as_str() {
        Some(cwd) if state.absent_dirs.contains(cwd) => {
            let agent = params
                .pointer("/_meta/hydra-acp/agentId")
                .and_then(Value::as_str)
                .unwrap_or("claude-acp");
            Err(json!({
                "code": -32603,
                "message": format!(
                    "agent {agent} failed to start: spawn {agent} ENOENT\nto reproduce: (cd {cwd} && {agent})"
                ),
            }))
        }
        Some(cwd)
            if state.unisolable.contains_key(cwd)
                && params.pointer("/_meta/hydra-acp/workspace").is_some() =>
        {
            let reason = state.unisolable[cwd].clone();
            if params.pointer("/_meta/hydra-acp/workspace/required") == Some(&json!(true)) {
                Err(json!({
                    "code": -32603,
                    "message": format!("isolation required but unavailable: {reason}"),
                }))
            } else {
                let mut created = new_session(state, connection, params);
                created["_meta"]["hydra-acp"]["workspaceError"] = json!(reason);
                Ok(created)
            }
        }
        _ => Ok(new_session(state, connection, params)),
    }
}

/// hydra's git provider: a worktree on `hydra/<label>` under
/// `~/.hydra-acp/workspaces/`, which becomes the session's `cwd`
/// (`PROTOCOL.md` § Workspace isolation).
fn workspace(params: &Value) -> Option<Value> {
    let asked = params.pointer("/_meta/hydra-acp/workspace")?;
    let source = params["cwd"].as_str().unwrap_or("/");
    let label = asked["label"].as_str().unwrap_or("s-0a1b2c3d");
    Some(json!({
        "path": format!("/Users/someone/.hydra-acp/workspaces/ab12cd34/{label}"),
        "sourceCwd": source,
        "label": label,
        "provider": "git",
        "snapshot": "4f2a9c1",
        "vcs": {"kind": "git", "branch": format!("hydra/{label}"), "base": "4f2a9c1", "repoRoot": source},
        "clean": true,
    }))
}

fn new_session(state: &mut State, connection: usize, params: &Value) -> Value {
    state.news.push(params.clone());
    let session_id = format!("hydra_new_{}", state.news.len());
    let declaration = state.new_declaration.clone();
    state
        .session(&session_id)
        .declaration
        .clone_from(&declaration);
    if let Some(attached) = state.connections.get_mut(&connection) {
        attached.attached.insert(session_id.clone());
    }
    let isolated = workspace(params).filter(|_| {
        params["cwd"]
            .as_str()
            .is_none_or(|cwd| !state.unisolable.contains_key(cwd))
    });
    let cwd = isolated.as_ref().map_or_else(
        || params["cwd"].clone(),
        |isolated| isolated["path"].clone(),
    );
    if params.pointer("/_meta/hydra-acp/interactive") == Some(&json!(true)) {
        state.tick += 1;
        let tick = state.tick;
        let mut row = json!({
            "sessionId": session_id,
            "agentId": params.pointer("/_meta/hydra-acp/agentId").cloned().unwrap_or(Value::Null),
            "cwd": cwd,
            "title": "",
            "status": "warm",
            "busy": false,
            "awaitingInput": false,
            "updatedAt": "2026-10-17T09:00:00.000Z",
            "interactive": true,
        });
        if let Some(isolated) = &isolated {
            row["workspace"] = isolated.clone();
        }
        state.rows.insert(session_id.clone(), (row, tick));
    }
    let mut created = json!({
        "sessionId": session_id,
        "configOptions": [],
        "_meta": {"hydra-acp": {"clientId": format!("cli_{connection}"), "cwd": cwd}},
    });
    if let Some(isolated) = isolated {
        created["_meta"]["hydra-acp"]["workspaceInfo"] = isolated;
    }
    if let (Some(Value::Object(fields)), Some(reply)) = (declaration, created.as_object_mut()) {
        reply.extend(fields);
    }
    created
}

/// ACP's delete answers `{}` for a session it never held.
fn delete(state: &mut State, params: &Value) -> Value {
    state.deletes.push(params.clone());
    let session_id = params["sessionId"].as_str().unwrap_or_default().to_string();
    state.sessions.remove(&session_id);
    for connection in state.connections.values_mut() {
        connection.attached.remove(&session_id);
        connection.viewing.remove(&session_id);
    }
    if state.rows.remove(&session_id).is_some() {
        state.tick += 1;
        let tick = state.tick;
        state.removed.push((session_id, tick));
    }
    json!({})
}

/// The replay goes out ahead of the reply, as hydra's does.
fn attach(
    state: &mut State,
    connection: usize,
    out: &mpsc::UnboundedSender<Message>,
    params: &Value,
) -> Result<Value, Value> {
    state.attaches.push(params.clone());
    if let Some(refusal) = state.attach_refusal.take() {
        return Err(refusal);
    }
    let session_id = params
        .get("sessionId")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let Some(session) = state.sessions.get(&session_id) else {
        return Err(json!({"code": -32001, "message": format!("session not found: {session_id}")}));
    };
    let after = params
        .get("afterSeq")
        .and_then(Value::as_u64)
        .filter(|_| params.get("historyPolicy") == Some(&json!("after_message")));
    let resumable = after.filter(|after| {
        !session.forgotten.contains(after) && session.history.iter().any(|(seq, _)| seq == after)
    });
    let (policy, replay): (&str, Vec<&(u64, Value)>) = match resumable {
        Some(after) => (
            "after_message",
            session
                .history
                .iter()
                .filter(|(seq, _)| *seq > after)
                .collect(),
        ),
        None => ("full", session.history.iter().collect()),
    };
    for (seq, update) in &replay {
        let _ = out.send(notification(&session_id, update, Some(*seq)));
    }
    let replayed = replay.len();
    let busy = session.busy || session.running.is_some();
    let declaration = session.declaration.clone();
    let readonly = params.pointer("/_meta/hydra-acp/readonly") == Some(&json!(true));
    if let Some(attached) = state.connections.get_mut(&connection) {
        attached.attached.insert(session_id.clone());
        if readonly {
            attached.viewing.insert(session_id.clone());
        } else {
            attached.viewing.remove(&session_id);
        }
    }
    if !readonly {
        state.set_row_status(&session_id, "warm");
    }
    let mut attached = json!({
        "sessionId": session_id,
        "clientId": format!("cli_{connection}"),
        "connectedClients": [format!("cli_{connection}")],
        "historyPolicy": policy,
        "replayed": replayed,
        "_meta": {"hydra-acp": {"status": "live", "busy": busy, "awaitingInput": false, "attachedClients": 1}},
    });
    if let (Some(Value::Object(fields)), Some(reply)) = (declaration, attached.as_object_mut()) {
        reply.extend(fields);
    }
    Ok(attached)
}
