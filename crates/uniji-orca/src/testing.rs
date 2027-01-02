//! A loopback Orca host that answers the handshake and replays frames shaped as a
//! real one's (`tests/fixtures/host.json`, forged from what `tools/record.ts` prints), with
//! session journals a test scripts from the shapes of Orca's journal types.

mod journal;

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard};

use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use futures::{SinkExt as _, StreamExt as _};
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::{WebSocketStream, accept_async};
use uniji_server::sync::locked;

use crate::e2ee::{
    Bytes32, Direction, Framer, Hello, Ready, public_key, schedule, shared_secret, transcript,
};

use journal::Journal;

const HOST_SECRET: Bytes32 = [0x22; 32];
const DEVICE_TOKEN: &str = "5ca1ab1e5ca1ab1e5ca1ab1e5ca1ab1e5ca1ab1e5ca1ab1e";

#[derive(Debug, Default, PartialEq)]
enum OptionsAfterSet {
    #[default]
    Read,
    Lost,
}

/// What an `agentSession.rewind` does.
#[derive(Debug, Default)]
enum Rewinds {
    #[default]
    All,
    FilesKept,
    Refused(String),
}

#[derive(Debug, Default)]
struct Script {
    answers_with_key: Option<Bytes32>,
    silent: bool,
    revoked: bool,
    auth_reply: Option<Value>,
    status: Option<Value>,
    rows: Option<Value>,
    more_frames: Vec<Value>,
    journals: HashMap<String, Journal>,
    page_size: Option<usize>,
    connections: Vec<mpsc::UnboundedSender<Outgoing>>,
    subscribers: Vec<Subscriber>,
    listers: Vec<(Value, mpsc::UnboundedSender<Outgoing>)>,
    requests: Vec<Value>,
    sends: Sends,
    queued: HashMap<String, Vec<(String, Value)>>,
    /// The `clientMessageId` each handed-over card was sent as.
    handed: HashMap<String, String>,
    paused: HashSet<String>,
    queued_send_refusal: Option<String>,
    /// Written before the next `queuedMessageSend` is read, the card it names taken first.
    before_queued_send: Option<Vec<Value>>,
    options: HashMap<String, Value>,
    catalog: Option<Value>,
    unlisted: Option<Listing>,
    whole_items: Vec<Value>,
    worktrees: Vec<Value>,
    repos: Vec<Value>,
    worktree_refusal: Option<String>,
    agents: Option<(Value, Value)>,
    /// The `capabilities` an agent is registered with, none by default.
    agent_capabilities: HashMap<String, Value>,
    rewinds: Rewinds,
    send_refusal: Option<String>,
    /// Refuses the session list until a chat is created.
    no_chat_host: bool,
    /// What `files.browseServerDir` answers per path asked for.
    folders: HashMap<String, Value>,
    /// Paths `files.stat` and `files.readChunk` deny, as Orca does one outside its roots.
    denied: HashSet<String>,
    create_refusal: Option<Value>,
    /// Paths whose `files.readChunk` answer carries no bytes and no `eof`.
    garbled: HashSet<String>,
    /// The methods the host reads and never answers.
    unanswered: HashSet<String>,
    /// The requests of each held method, and where their answers go.
    held: HashMap<String, Vec<(Value, mpsc::UnboundedSender<Outgoing>)>>,
    /// The host's files, those committed to the attachment store among them.
    files: HashMap<String, Vec<u8>>,
    uploading: HashMap<String, (String, Vec<u8>)>,
    uploads_started: usize,
    /// The bytes one image reply holds, past which Orca refuses it as `file_too_large`.
    reply_limit: Option<usize>,
    /// `Value::Null` refuses the read.
    bots: Option<Value>,
    avatars: HashMap<String, Vec<u8>>,
    /// The open `runtime.clientEvents.subscribe` streams.
    watchers: Vec<(Value, mpsc::UnboundedSender<Outgoing>)>,
    /// The census `session.tabs.subscribeAll` starts from; `None` is a host without the method.
    tabs: Option<Value>,
    tab_watchers: Vec<(Value, mpsc::UnboundedSender<Outgoing>)>,
    /// The acknowledged panes; `None` is a host without `agentActivity.marks`.
    marks: Option<serde_json::Map<String, Value>>,
    delete_refusal: Option<String>,
    delete_error: Option<String>,
    options_after_set: OptionsAfterSet,
    card_delete_refusal: Option<String>,
    frame_fields: HashMap<String, Value>,
    commands: HashMap<String, Value>,
}

/// Where the fake host's attachment store is, spaced as a macOS `userData` directory is.
pub const STORE_ROOT: &str = "/orca/Application Support/agent-session-attachments";

/// What the host does with an `agentSession.send`.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum Sends {
    #[default]
    Accept,
    Echo,
    Queue,
}

#[derive(Debug)]
enum Outgoing {
    Frame(Value),
    Drop,
    Freeze,
}

#[derive(Debug)]
struct Subscriber {
    session_id: String,
    request_id: Value,
    out: mpsc::UnboundedSender<Outgoing>,
}

/// What the fake host replays, shaped as a real host's frames and forged.
///
/// # Panics
///
/// When the fixture does not read as JSON.
pub fn recording() -> Value {
    serde_json::from_str(include_str!("../tests/fixtures/host.json"))
        .unwrap_or_else(|error| panic!("tests/fixtures/host.json: {error}"))
}

/// A host listening on a loopback port until dropped.
#[derive(Debug)]
pub struct FakeOrca {
    port: u16,
    script: Arc<Mutex<Script>>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for FakeOrca {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl FakeOrca {
    /// A host answering as the recording did.
    ///
    /// # Panics
    ///
    /// When no loopback port can be bound.
    pub async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap_or_else(|error| panic!("bind: {error}"));
        let port = listener
            .local_addr()
            .unwrap_or_else(|error| panic!("local_addr: {error}"))
            .port();
        let script = Arc::new(Mutex::new(Script::default()));
        let serving = Arc::clone(&script);
        let task = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(serve(stream, Arc::clone(&serving)));
            }
        });
        Self { port, script, task }
    }

    fn script(&self) -> MutexGuard<'_, Script> {
        locked(&self.script)
    }

    /// The link `orca pair --json` would print for this host.
    pub fn pairing_link(&self) -> String {
        let code = json!({
            "v": 2,
            "endpoint": format!("ws://127.0.0.1:{}", self.port),
            "deviceToken": DEVICE_TOKEN,
            "publicKeyB64": STANDARD.encode(public_key(&HOST_SECRET)),
            "scope": "runtime",
        });
        format!(
            "orca://pair?code={}",
            URL_SAFE_NO_PAD.encode(code.to_string())
        )
    }

    /// Answers the next hellos with another host's key.
    pub fn rekey(&self) {
        self.script().answers_with_key = Some(public_key(&[0x66; 32]));
    }

    /// Accepts the WebSocket and answers no hello until [`Self::speak_again`].
    pub fn go_silent(&self) {
        self.script().silent = true;
    }

    /// Answers the hellos held since [`Self::go_silent`], and those to come.
    pub fn speak_again(&self) {
        self.script().silent = false;
    }

    /// Refuses the link's token from now on, as `orca pair revoke` makes the host do.
    pub fn revoke(&self) {
        self.script().revoked = true;
    }

    /// Answers `e2ee_auth` with `reply` from now on.
    pub fn answer_auth(&self, reply: Value) {
        self.script().auth_reply = Some(reply);
    }

    /// Answers `files.readChunk` of `path` with neither its bytes nor `eof`.
    pub fn garble_file(&self, path: &str) {
        self.script().garbled.insert(path.to_string());
    }

    /// Reads `method` from now on and never answers it.
    pub fn never_answer(&self, method: &str) {
        self.script().unanswered.insert(method.to_string());
    }

    /// Reads `method` from now on and answers it at the next `release`.
    pub fn hold(&self, method: &str) {
        self.script().held.insert(method.to_string(), Vec::new());
    }

    /// Answers each `method` request held, and those to come at once.
    pub fn release(&self, method: &str) {
        let held = self.script().held.remove(method).unwrap_or_default();
        for (request, out) in held {
            for frame in answers(&request, &self.script, &out) {
                let _ = out.send(Outgoing::Frame(frame));
            }
        }
    }

    /// Answers `status.get` with `status`, in place of the recorded one.
    pub fn replace_status(&self, status: Value) {
        self.script().status = Some(status);
    }

    /// The rows a session list subscribed from now on starts from, in place of the recorded ones.
    pub fn list_rows(&self, rows: Value) {
        let mut script = self.script();
        script.no_chat_host = false;
        script.rows = Some(rows);
    }

    /// Sends `frames` on the session list after the recorded ones.
    pub fn then_send(&self, frames: Vec<Value>) {
        self.script().more_frames = frames;
    }

    /// Sends `event` on every open session list, as the host does when a chat starts or changes.
    pub fn send_status(&self, event: &Value) {
        stream(&mut self.script().listers, event);
    }

    /// What `bots.list` answers from now on, in place of a host with no bot.
    pub fn bots(&self, listed: Value) {
        self.script().bots = Some(listed);
    }

    /// Refuses each `bots.list`.
    pub fn refuse_bots(&self) {
        self.script().bots = Some(Value::Null);
    }

    /// The uploaded picture `bots.avatar.read` answers for `bot_id`.
    pub fn avatar(&self, bot_id: &str, png: &[u8]) {
        self.script()
            .avatars
            .insert(bot_id.to_string(), png.to_vec());
    }

    /// Sends `event` on every open client events stream.
    pub fn send_client_event(&self, event: &Value) {
        stream(&mut self.script().watchers, event);
    }

    /// The workspaces and their tabs a tab stream opened from now on starts from, in place of a
    /// host that streams none.
    pub fn tabs(&self, snapshots: Value) {
        self.script().tabs = Some(snapshots);
    }

    /// Sends `event` on every open tab stream.
    pub fn send_tabs(&self, event: &Value) {
        stream(&mut self.script().tab_watchers, event);
    }

    /// How many tab streams are open.
    pub fn tab_watchers(&self) -> usize {
        let mut script = self.script();
        script.tab_watchers.retain(|(_, out)| !out.is_closed());
        script.tab_watchers.len()
    }

    /// When each pane was last read, from now on, in place of a host with no marks.
    ///
    /// # Panics
    ///
    /// When `acknowledged` does not read as marks.
    pub fn marks(&self, acknowledged: Value) {
        let marks = serde_json::from_value(acknowledged)
            .unwrap_or_else(|error| panic!("not marks: {error}"));
        self.script().marks = Some(marks);
    }

    /// Refuses each `agentSession.delete` for `reason`.
    pub fn refuse_deletes(&self, reason: &str) {
        self.script().delete_refusal = Some(reason.to_string());
    }

    /// Fails each `agentSession.delete` with an error of `code`.
    pub fn fail_deletes(&self, code: &str) {
        self.script().delete_error = Some(code.to_string());
    }

    /// Forgets a chat's options as one is set, so every later read of them fails.
    pub fn lose_options_on_set(&self) {
        self.script().options_after_set = OptionsAfterSet::Lost;
    }

    /// Refuses each `agentSession.queuedMessageDelete` as `message`.
    pub fn refuse_card_deletes(&self, message: &str) {
        self.script().card_delete_refusal = Some(message.to_string());
    }

    /// The method of every request, in the order they came.
    pub fn methods(&self) -> Vec<String> {
        self.script()
            .requests
            .iter()
            .filter_map(|request| request["method"].as_str().map(ToString::to_string))
            .collect()
    }

    /// How many client events streams are open.
    pub fn watchers(&self) -> usize {
        let mut script = self.script();
        script.watchers.retain(|(_, out)| !out.is_closed());
        script.watchers.len()
    }

    /// Gives `session_id` a journal holding `items`, each written as its own row.
    pub fn journal(&self, session_id: &str, items: Vec<Value>) {
        let mut journal = Journal::new("epoch-1");
        for item in items {
            journal.write(vec![item]);
        }
        self.script()
            .journals
            .insert(session_id.to_string(), journal);
    }

    /// Sends at most `size` items in a snapshot, leaving the rest to `agentSession.history`.
    pub fn snapshot_size(&self, size: usize) {
        self.script().page_size = Some(size);
    }

    /// Writes `items` to `session_id`'s journal as one row, and sends it to its subscribers.
    ///
    /// # Panics
    ///
    /// When the session has no journal.
    pub fn write(&self, session_id: &str, items: Vec<Value>) {
        let mut script = self.script();
        let journal = script
            .journals
            .get_mut(session_id)
            .unwrap_or_else(|| panic!("no journal for {session_id}"));
        let written = journal.write(items);
        let batch = batch_of(session_id, journal, &written);
        broadcast(&mut script, session_id, &batch);
    }

    /// Removes `item_ids` from `session_id`'s journal as one row, and says so to its subscribers.
    ///
    /// # Panics
    ///
    /// When the session has no journal.
    pub fn remove(&self, session_id: &str, item_ids: &[&str]) {
        let mut script = self.script();
        let journal = script
            .journals
            .get_mut(session_id)
            .unwrap_or_else(|| panic!("no journal for {session_id}"));
        journal.remove(item_ids);
        let mut batch = batch_of(session_id, journal, &[]);
        batch["batch"]["removedItemIds"] = item_ids.into();
        broadcast(&mut script, session_id, &batch);
    }

    /// Writes without telling anyone, as a host does while a client is away.
    ///
    /// # Panics
    ///
    /// When the session has no journal.
    pub fn write_unseen(&self, session_id: &str, items: Vec<Value>) {
        self.script()
            .journals
            .get_mut(session_id)
            .unwrap_or_else(|| panic!("no journal for {session_id}"))
            .write(items);
    }

    /// Starts a new epoch, as a host does when it rebuilds the journal.
    ///
    /// # Panics
    ///
    /// When the session has no journal.
    pub fn new_epoch(&self, session_id: &str) {
        self.script()
            .journals
            .get_mut(session_id)
            .unwrap_or_else(|| panic!("no journal for {session_id}"))
            .epoch = "epoch-2".into();
    }

    /// Compacts the journal: a cursor before its head can no longer be replayed.
    ///
    /// # Panics
    ///
    /// When the session has no journal.
    pub fn compact(&self, session_id: &str) {
        let mut script = self.script();
        let journal = script
            .journals
            .get_mut(session_id)
            .unwrap_or_else(|| panic!("no journal for {session_id}"));
        journal.compacted_through = journal.head;
    }

    /// How many authenticated sockets are open.
    pub fn connections(&self) -> usize {
        let mut script = self.script();
        script.connections.retain(|out| !out.is_closed());
        script.connections.len()
    }

    /// Closes every socket, as a dropped network does.
    pub fn drop_connections(&self) {
        let mut script = self.script();
        for connection in script.connections.drain(..) {
            let _ = connection.send(Outgoing::Drop);
        }
        script.subscribers.clear();
        script.listers.clear();
        script.watchers.clear();
        script.tab_watchers.clear();
    }

    /// Leaves every open socket up and reads or writes nothing on it again, as a host asleep does.
    pub fn freeze_connections(&self) {
        for connection in &self.script().connections {
            let _ = connection.send(Outgoing::Freeze);
        }
    }

    /// Answers each `agentSession.send` by writing the message to the journal, with a running turn.
    pub fn echo_sends(&self) {
        self.script().sends = Sends::Echo;
    }

    /// Answers each `agentSession.send` with a queued card, as a host does while a turn runs.
    pub fn queue_sends(&self) {
        self.script().sends = Sends::Queue;
    }

    /// Hands the first queued card to the agent: its message is written to the journal, under a
    /// new id that its submission links to the card.
    ///
    /// # Panics
    ///
    /// When nothing is queued for the session, or it has no journal.
    pub fn dispatch_queued(&self, session_id: &str) {
        let mut script = self.script();
        assert!(
            hand_first(&mut script, session_id),
            "nothing queued for {session_id}"
        );
    }

    /// How many cards wait in `session_id`'s queue.
    pub fn queued(&self, session_id: &str) -> usize {
        self.script().queued.get(session_id).map_or(0, Vec::len)
    }

    /// Pauses `session_id`'s queue, as a host does after a failure or a restart.
    pub fn pause_queue(&self, session_id: &str) {
        let mut script = self.script();
        script.paused.insert(session_id.to_string());
        publish_queue(&mut script, session_id);
    }

    /// Refuses each `agentSession.queuedMessageSend` with `message`.
    pub fn refuse_queued_sends(&self, message: &str) {
        self.script().queued_send_refusal = Some(message.to_string());
    }

    /// Ends the turn before the next `agentSession.queuedMessageSend` is read: `ended` is written
    /// and the card is taken by the queue.
    pub fn end_turn_before_queued_send(&self, ended: Vec<Value>) {
        self.script().before_queued_send = Some(ended);
    }

    /// Sends every later subscription of `session_id` `fields` on its frames, a caught-up one
    /// in an empty batch.
    pub fn frame_fields(&self, session_id: &str, fields: Value) {
        self.script()
            .frame_fields
            .insert(session_id.to_string(), fields);
    }

    /// Sends `session_id`'s subscribers an empty batch carrying `fields`.
    ///
    /// # Panics
    ///
    /// When the session has no journal.
    pub fn send_fields(&self, session_id: &str, fields: Value) {
        let mut script = self.script();
        let journal = script
            .journals
            .get(session_id)
            .unwrap_or_else(|| panic!("no journal for {session_id}"));
        let event = with_fields(batch_of(session_id, journal, &[]), Some(fields));
        broadcast(&mut script, session_id, &event);
    }

    /// What `agentSession.commands` answers for `session_id`.
    pub fn commands(&self, session_id: &str, answer: Value) {
        self.script()
            .commands
            .insert(session_id.to_string(), answer);
    }

    /// What `agentSession.options` answers for `session_id`, and what `setOption` changes.
    pub fn options(&self, session_id: &str, answer: Value) {
        self.script().options.insert(session_id.to_string(), answer);
    }

    /// What `agentSession.item` answers for `item`'s `itemId`, the journal holding it shortened.
    /// An item not given here reads as `null`.
    pub fn whole_item(&self, item: Value) {
        self.script().whole_items.push(item);
    }

    /// The workspaces `worktree.ps` lists, shaped as its `worktrees` rows are.
    pub fn workspaces(&self, worktrees: Vec<Value>) {
        self.script().worktrees = worktrees;
    }

    /// The repositories `repo.list` lists, shaped as its `repos` rows are.
    pub fn repos(&self, repos: Vec<Value>) {
        self.script().repos = repos;
    }

    /// Refuses each `worktree.create` with `message`.
    pub fn refuse_worktrees(&self, message: &str) {
        self.script().worktree_refusal = Some(message.to_string());
    }

    /// What `agentSession.agents` and `preflight.installedAgents` answer, in place of Claude and
    /// Codex registered and installed.
    pub fn agents(&self, registered: &[&str], installed: Value) {
        self.script().agents = Some((registrations(registered), installed));
    }

    /// Fails each `agentSession.agents` and `preflight.installedAgents`.
    pub fn fail_agents(&self) {
        self.script().agents = Some((Value::Null, Value::Null));
    }

    /// What `agentSession.agents` says `agent` can do, shaped as its `capabilities` is.
    pub fn agent_capabilities(&self, agent: &str, capabilities: Value) {
        self.script()
            .agent_capabilities
            .insert(agent.to_string(), capabilities);
    }

    /// Refuses each `agentSession.rewind` for `reason`, an `AgentSessionRewindReason`.
    pub fn refuse_rewinds(&self, reason: &str) {
        self.script().rewinds = Rewinds::Refused(reason.to_string());
    }

    /// Rewinds the conversation and fails to put the files back.
    pub fn keep_files(&self) {
        self.script().rewinds = Rewinds::FilesKept;
    }

    /// Refuses each `agentSession.send` with `message`.
    pub fn refuse_sends(&self, message: &str) {
        self.script().send_refusal = Some(message.to_string());
    }

    /// A host no chat ever started on: its session list is refused until one is created.
    pub fn without_a_chat(&self) {
        let mut script = self.script();
        script.no_chat_host = true;
        script.rows = Some(json!([]));
    }

    /// What `agentSession.modelCatalog` answers.
    pub fn catalog(&self, answer: Value) {
        self.script().catalog = Some(answer);
    }

    /// Models Orca is still listing: a plain `agentSession.modelCatalog` read answers `held`, and
    /// one with `waitForListing` answers `listed`, or nothing at all for `None`.
    pub fn listing_catalog(&self, held: Value, listed: Option<Value>) {
        let mut script = self.script();
        script.catalog = Some(held);
        script.unlisted = Some(listed.map_or(Listing::Stalled, Listing::Settles));
    }

    /// A file the host reads back, at `path`.
    pub fn host_file(&self, path: &str, bytes: &[u8]) {
        self.script().files.insert(path.to_string(), bytes.to_vec());
    }

    /// What `files.browseServerDir` answers for `path`, `""` being the home. Another path is
    /// refused as missing.
    pub fn folder(&self, path: &str, answer: Value) {
        self.script().folders.insert(path.to_string(), answer);
    }

    /// Denies `files.stat` and `files.readChunk` of the file at `path`.
    pub fn deny_file(&self, path: &str) {
        self.script().denied.insert(path.to_string());
    }

    /// Refuses each `agentSession.create` as Orca refuses one that started nothing.
    pub fn refuse_creates(&self) {
        self.script().create_refusal = Some(json!({"ok": false, "refusal": {
            "code": "structured_agent_session_unsupported",
            "message": "Claude chat could not be started. Try again."}}));
    }

    /// The file the host holds at `path`.
    pub fn held_file(&self, path: &str) -> Option<Vec<u8>> {
        self.script().files.get(path).cloned()
    }

    /// Refuses an image of more than `bytes` in one reply.
    pub fn reply_limit(&self, bytes: usize) {
        self.script().reply_limit = Some(bytes);
    }

    /// The params of every request for `method`, in the order they came.
    pub fn requests(&self, method: &str) -> Vec<Value> {
        self.script()
            .requests
            .iter()
            .filter(|request| request["method"] == method)
            .map(|request| request["params"].clone())
            .collect()
    }

    /// How many subscriptions to `session_id`'s journal are open.
    pub fn subscribers(&self, session_id: &str) -> usize {
        let mut script = self.script();
        script
            .subscribers
            .retain(|subscriber| !subscriber.out.is_closed());
        script
            .subscribers
            .iter()
            .filter(|subscriber| subscriber.session_id == session_id)
            .count()
    }
}

fn registrations(agents: &[&str]) -> Value {
    let rows: Vec<Value> = agents
        .iter()
        .map(|agent| json!({"agent": agent, "capabilities": {}}))
        .collect();
    json!({ "agents": rows })
}

/// The queue's fields of a subscription frame, published together.
fn queue_fields(script: &Script, session_id: &str) -> Value {
    let paused = script.paused.contains(session_id);
    let cards: Vec<Value> = script
        .queued
        .get(session_id)
        .into_iter()
        .flatten()
        .enumerate()
        .map(|(position, (card, blocks))| {
            json!({"messageId": card, "position": position, "state": "waiting",
                "queuePaused": paused,
                "body": {"kind": "message", "role": "user", "blocks": blocks}})
        })
        .collect();
    let pause = (paused && !cards.is_empty()).then(|| json!({"reason": "stopped"}));
    json!({"queuedMessages": cards, "queuePause": pause})
}

fn with_queue(script: &Script, session_id: &str, event: Value) -> Value {
    with_fields(event, Some(queue_fields(script, session_id)))
}

fn publish_batch(script: &mut Script, session_id: &str, items: &[Value], submissions: &[Value]) {
    let Some(journal) = script.journals.get(session_id) else {
        return;
    };
    let mut batch = batch_of(session_id, journal, items);
    batch["batch"]["submissions"] = submissions.into();
    let event = with_queue(script, session_id, batch);
    broadcast(script, session_id, &event);
}

fn publish_queue(script: &mut Script, session_id: &str) {
    publish_batch(script, session_id, &[], &[]);
}

/// Sends `card` to the agent as `message`, and answers its submission.
fn hand_off(script: &mut Script, session_id: &str, card: &str, message: &str) -> Option<Value> {
    let cards = script.queued.get_mut(session_id)?;
    let at = cards.iter().position(|(held, _)| held == card)?;
    let (card, blocks) = cards.remove(at);
    let written = script
        .journals
        .get_mut(session_id)?
        .write(vec![json!({"itemId": format!("orca:{message}"), "body": {
            "kind": "message", "role": "user", "blocks": blocks}})]);
    script.handed.insert(card.clone(), message.to_string());
    let submission = json!({"clientMessageId": message, "queuedMessageId": card,
        "dispatchState": "accepted"});
    publish_batch(
        script,
        session_id,
        &written,
        std::slice::from_ref(&submission),
    );
    Some(submission)
}

fn hand_first(script: &mut Script, session_id: &str) -> bool {
    let first = script
        .queued
        .get(session_id)
        .and_then(|cards| cards.first())
        .map(|(card, _)| card.clone());
    first.is_some_and(|card| hand_off(script, session_id, &card, &format!("sent-{card}")).is_some())
}

fn broadcast(script: &mut Script, session_id: &str, event: &Value) {
    script.subscribers.retain(|subscriber| {
        if subscriber.session_id != session_id {
            return true;
        }
        send_streamed(&subscriber.out, &subscriber.request_id, event)
    });
}

/// Sends `event` on each of `streams`, dropping those that have closed.
fn stream(streams: &mut Vec<(Value, mpsc::UnboundedSender<Outgoing>)>, event: &Value) {
    streams.retain(|(request_id, out)| send_streamed(out, request_id, event));
}

/// Sends `event` as the stream `request_id`'s next frame, unless the stream has closed.
fn send_streamed(out: &mpsc::UnboundedSender<Outgoing>, request_id: &Value, event: &Value) -> bool {
    let frame = json!({"id": request_id, "ok": true, "streaming": true, "result": event});
    out.send(Outgoing::Frame(frame)).is_ok()
}

type Socket = WebSocketStream<TcpStream>;

async fn serve(stream: TcpStream, script: Arc<Mutex<Script>>) {
    let Ok(mut socket) = accept_async(stream).await else {
        return;
    };
    let Some(Ok(Message::Text(hello))) = socket.next().await else {
        return;
    };
    let Ok(hello) = serde_json::from_str::<Hello>(&hello) else {
        return;
    };
    while locked(&script).silent {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let desktop_nonce = [0x44; 32];
    let served_key = locked(&script)
        .answers_with_key
        .unwrap_or_else(|| public_key(&HOST_SECRET));
    let ready = Ready::answering(&hello, &served_key, &desktop_nonce);
    if socket
        .send(Message::text(json!(ready).to_string()))
        .await
        .is_err()
    {
        return;
    }
    let (Some(client_key), Some(client_nonce)) = (hello.client_public_key(), hello.client_nonce())
    else {
        return;
    };
    let keys = schedule(
        &shared_secret(&HOST_SECRET, &client_key),
        &transcript(&hello, &ready),
        &client_nonce,
        &desktop_nonce,
    );
    let mut opener = Framer::new(&keys, Direction::ToHost);
    let mut sealer = Framer::new(&keys, Direction::ToClient);
    let Some(auth) = next_open(&mut socket, &mut opener).await else {
        return;
    };
    let authentic = auth["deviceToken"] == DEVICE_TOKEN
        && auth["transcriptHashB64"] == keys.transcript_hash_b64()
        && !locked(&script).revoked;
    if !authentic {
        refuse(&mut socket, &mut sealer).await;
        return;
    }
    let scripted = locked(&script).auth_reply.clone();
    let authenticated = scripted.unwrap_or_else(|| {
        json!({
            "type": "e2ee_authenticated",
            "v": 2,
            "transcriptHashB64": keys.transcript_hash_b64(),
        })
    });
    if socket
        .send(Message::text(sealer.seal_text(&authenticated.to_string())))
        .await
        .is_err()
    {
        return;
    }
    let (out, mut outgoing) = mpsc::unbounded_channel();
    locked(&script).connections.push(out.clone());
    loop {
        let replies = tokio::select! {
            request = next_open(&mut socket, &mut opener) => match request {
                Some(request) if record(&request, &script, &out) => {
                    answers(&request, &script, &out)
                }
                Some(_) => Vec::new(),
                None => return,
            },
            next = outgoing.recv() => match next {
                Some(Outgoing::Frame(frame)) => vec![frame],
                Some(Outgoing::Freeze) => return std::future::pending().await,
                Some(Outgoing::Drop) | None => {
                    let _ = socket.close(None).await;
                    return;
                }
            },
        };
        for reply in replies {
            if socket
                .send(Message::text(sealer.seal_text(&reply.to_string())))
                .await
                .is_err()
            {
                return;
            }
        }
    }
}

async fn refuse(socket: &mut Socket, sealer: &mut Framer) {
    let refusal = &recording()["unauthorized"];
    let _ = socket
        .send(Message::text(
            sealer.seal_text(&refusal["reply"].to_string()),
        ))
        .await;
    let code = refusal["close"]["code"].as_u64().unwrap_or(4001);
    let _ = socket
        .send(Message::Close(Some(CloseFrame {
            code: CloseCode::from(u16::try_from(code).unwrap_or(4001)),
            reason: refusal["close"]["reason"]
                .as_str()
                .unwrap_or_default()
                .into(),
        })))
        .await;
}

/// Notes `request`, and whether it is answered now.
fn record(request: &Value, script: &Mutex<Script>, out: &mpsc::UnboundedSender<Outgoing>) -> bool {
    let mut script = locked(script);
    script.requests.push(request.clone());
    let method = request["method"].as_str().unwrap_or_default();
    if let Some(held) = script.held.get_mut(method) {
        held.push((request.clone(), out.clone()));
        return false;
    }
    !script.unanswered.contains(method)
}

fn answers(
    request: &Value,
    script: &Mutex<Script>,
    out: &mpsc::UnboundedSender<Outgoing>,
) -> Vec<Value> {
    let id = &request["id"];
    let recorded = recording();
    let meta = json!({"runtimeId": recorded["status"]["runtimeId"]});
    let params = &request["params"];
    let answer =
        |result: Value| vec![json!({"id": id, "ok": true, "result": result, "_meta": meta})];
    match request["method"].as_str() {
        Some("agentSession.subscribe") => subscribe(id, params, script, out)
            .into_iter()
            .map(|event| json!({"id": id, "ok": true, "streaming": true, "result": event}))
            .collect(),
        Some("agentSession.history") => match history_read(params, script) {
            Some(page) => answer(page),
            None => vec![json!({"id": id, "ok": false, "error": {
                "code": "session_not_found", "message": "no such session"}})],
        },
        Some(
            method @ ("agentSession.send"
            | "agentSession.cancel"
            | "agentSession.create"
            | "agentSession.queuedMessageDelete"
            | "agentSession.queuedMessageSend"
            | "agentSession.queuedMessagesResume"
            | "agentSession.rewind"
            | "agentSession.respondToApproval"
            | "agentSession.respondToQuestion"
            | "agentSession.setOption"),
        ) => answer(write(method, params, script)),
        Some(method @ ("agentSession.options" | "agentSession.modelCatalog")) => {
            option_answer(id, method, params, script)
        }
        Some("agentSession.item") => answer(item_read(params, script)),
        Some("agentSession.commands") => answer(command_read(params, script)),
        Some("bots.list") => vec![bot_list(id, script)],
        Some("bots.avatar.read") => answer(avatar_read(params, script)),
        Some("runtime.clientEvents.subscribe") => {
            locked(script).watchers.push((id.clone(), out.clone()));
            vec![json!({"id": id, "ok": true, "streaming": true, "result": {
                "type": "ready", "subscriptionId": "runtime-client-events-1-1",
                "snapshot": {}}})]
        }
        Some(method @ ("agentSession.agents" | "preflight.installedAgents")) => {
            vec![agents_read(id, method, script)]
        }
        Some(
            method @ ("worktree.ps" | "worktree.show" | "worktree.create" | "worktree.set"
            | "repo.list"),
        ) => match workspace_verb(method, params, script) {
            Ok(listed) => answer(listed),
            Err(message) => vec![json!({"id": id, "ok": false, "error": {
                    "code": "runtime_error", "message": message}})],
        },
        Some("agentSession.delete") if locked(script).delete_error.is_some() => {
            vec![json!({"id": id, "ok": false, "error": {
                "code": locked(script).delete_error, "message": "the delete failed"}})]
        }
        Some(
            method @ ("agentSession.rename"
            | "agentSession.close"
            | "agentSession.delete"
            | "agentSession.acknowledgeAttention"),
        ) => answer(chat_verb(method, params, script)),
        Some(method @ ("agentActivity.marks" | "agentActivity.mark")) => {
            activity_marks(method, params, script)
                .map_or_else(|| unanswerable(id, Some(method)), answer)
        }
        Some(method @ ("session.tabs.subscribeAll" | "session.tabs.listAll")) => {
            tab_frames(method, id, script, out)
        }
        Some(
            method @ ("agentSessionAttachment.uploadStart"
            | "agentSessionAttachment.uploadAppend"
            | "agentSessionAttachment.uploadCommit"
            | "agentSessionAttachment.uploadAbort"),
        ) => answer(upload(method, params, script)),
        Some(
            method @ ("agentSessionAttachment.read"
            | "agentSessionAttachment.readTextChunk"
            | "files.readChatImage"
            | "files.browseServerDir"
            | "files.stat"
            | "files.readChunk"),
        ) => match file_read(method, params, script) {
            Ok(read) => answer(read),
            Err(message) => vec![json!({"id": id, "ok": false, "error": {
                "code": "runtime_error", "message": message}})],
        },
        Some("status.get") => {
            let status = locked(script)
                .status
                .clone()
                .unwrap_or_else(|| recorded["status"].clone());
            vec![json!({"id": id, "ok": true, "result": status, "_meta": meta})]
        }
        Some("agentSession.subscribeStatus") => list_frames(id, script, out),
        method => unanswerable(id, method),
    }
}

fn bot_list(id: &Value, script: &Mutex<Script>) -> Value {
    let none = || json!({"bots": [], "botsEnabled": true});
    match locked(script).bots.clone().unwrap_or_else(none) {
        Value::Null => json!({"id": id, "ok": false, "error": {
            "code": "runtime_error", "message": "bots are unreadable"}}),
        listed => json!({"id": id, "ok": true, "result": listed,
            "_meta": {"runtimeId": recording()["status"]["runtimeId"]}}),
    }
}

fn history_read(params: &Value, script: &Mutex<Script>) -> Option<Value> {
    let session_id = params["sessionId"].as_str().unwrap_or_default();
    let script = locked(script);
    let journal = script.journals.get(session_id)?;
    let before = params["cursor"]["sequence"]
        .as_u64()
        .unwrap_or(journal.head + 1);
    let limit = usize::try_from(params["limit"].as_u64().unwrap_or(40)).unwrap_or(40);
    let mut read = json!({"ok": true, "page": journal.before(session_id, before, limit)});
    let head = &recorded_row(&script, session_id)["providerSession"];
    if head.is_object() {
        read["providerSession"] = head.clone();
    }
    Some(read)
}

/// The session list's row for `session_id`, null when it starts with none.
fn recorded_row(script: &Script, session_id: &str) -> Value {
    let recorded = recording();
    let rows = script
        .rows
        .as_ref()
        .unwrap_or(&recorded["sessionFrames"][2]["sessions"]);
    rows.as_array()
        .into_iter()
        .flatten()
        .find(|row| row["sessionId"] == session_id)
        .cloned()
        .unwrap_or_default()
}

fn unanswerable(id: &Value, method: Option<&str>) -> Vec<Value> {
    vec![json!({"id": id, "ok": false, "error": {
        "code": "method_not_found",
        "message": format!("the fake host does not answer {method:?}"),
    }})]
}

fn tab_frames(
    method: &str,
    id: &Value,
    script: &Mutex<Script>,
    out: &mpsc::UnboundedSender<Outgoing>,
) -> Vec<Value> {
    let mut script = locked(script);
    let Some(snapshots) = script.tabs.clone() else {
        return unanswerable(id, Some(method));
    };
    if method == "session.tabs.listAll" {
        return vec![json!({"id": id, "ok": true, "result": {"snapshots": snapshots}})];
    }
    script.tab_watchers.push((id.clone(), out.clone()));
    vec![json!({"id": id, "ok": true, "streaming": true, "result": {
        "type": "snapshots", "snapshots": snapshots}})]
}

fn chat_verb(method: &str, params: &Value, script: &Mutex<Script>) -> Value {
    match method {
        "agentSession.rename" => json!({"applied": true,
            "name": params["name"].as_str().unwrap_or_default().trim()}),
        "agentSession.delete" => delete_chat(params, script),
        "agentSession.close" => {
            close_tabs(params["sessionId"].as_str().unwrap_or_default(), script);
            json!({"ok": true})
        }
        _ => json!({"acknowledged": true}),
    }
}

fn delete_chat(params: &Value, script: &Mutex<Script>) -> Value {
    let mut script = locked(script);
    if let Some(reason) = &script.delete_refusal {
        return json!({"outcome": "refused", "reason": reason});
    }
    let session_id = params["sessionId"].as_str().unwrap_or_default();
    script.journals.remove(session_id);
    let event = json!({"type": "removed", "sessionIds": [session_id]});
    stream(&mut script.listers, &event);
    json!({"outcome": "deleted"})
}

/// Drops the chat's tabs and tells the tab streams, as closing a chat does.
fn close_tabs(session_id: &str, script: &Mutex<Script>) {
    let mut script = locked(script);
    let Some(Value::Array(snapshots)) = &mut script.tabs else {
        return;
    };
    let mut changed = Vec::new();
    for snapshot in snapshots {
        let Some(tabs) = snapshot["tabs"].as_array_mut() else {
            continue;
        };
        let held = tabs.len();
        tabs.retain(|tab| tab["sessionId"] != session_id);
        if tabs.len() < held {
            let mut update = snapshot.clone();
            update["type"] = "updated".into();
            changed.push(update);
        }
    }
    for event in changed {
        stream(&mut script.tab_watchers, &event);
    }
}

/// `agentActivity.marks` and `agentActivity.mark`, the second telling the client events streams
/// as the host's registry does.
fn activity_marks(method: &str, params: &Value, script: &Mutex<Script>) -> Option<Value> {
    let mut script = locked(script);
    let acknowledged = script.marks.as_mut()?;
    if method == "agentActivity.marks" {
        return Some(json!({"epoch": "marks-1", "revision": 1, "reset": true,
            "marks": {"acknowledgedAgentsByPaneKey": acknowledged}}));
    }
    let patch = params["patch"]["acknowledgedAgentsByPaneKey"].as_object();
    acknowledged.extend(patch.cloned().unwrap_or_default());
    stream(
        &mut script.watchers,
        &json!({"type": "activityMarksChanged"}),
    );
    Some(json!({"epoch": "marks-1", "revision": 2}))
}

fn upload(method: &str, params: &Value, script: &Mutex<Script>) -> Value {
    let mut script = locked(script);
    let id = params["uploadId"].as_str().unwrap_or_default().to_string();
    match method {
        "agentSessionAttachment.uploadStart" => {
            script.uploads_started += 1;
            let id = format!("00000000-0000-4000-8000-{:012}", script.uploads_started);
            let name = params["name"].as_str().unwrap_or("attachment").to_string();
            script.uploading.insert(id.clone(), (name, Vec::new()));
            json!({"uploadId": id})
        }
        "agentSessionAttachment.uploadAppend" => {
            let chunk = STANDARD
                .decode(params["contentBase64"].as_str().unwrap_or_default())
                .unwrap_or_else(|error| panic!("a chunk that is not base64: {error}"));
            let Some((_, held)) = script.uploading.get_mut(&id) else {
                return json!({});
            };
            held.extend(chunk);
            json!({"receivedBytes": held.len()})
        }
        "agentSessionAttachment.uploadCommit" => {
            let (name, held) = script.uploading.remove(&id).unwrap_or_default();
            let path = format!("{STORE_ROOT}/{id}/{name}");
            let length = held.len();
            script.files.insert(path.clone(), held);
            json!({"path": path, "name": name, "byteLength": length})
        }
        _ => json!({"aborted": true}),
    }
}

/// The attachment store's two reads and `files.readChatImage`, refusing as the message of a
/// `runtime_error`.
fn file_read(method: &str, params: &Value, script: &Mutex<Script>) -> Result<Value, String> {
    if matches!(
        method,
        "files.browseServerDir" | "files.stat" | "files.readChunk"
    ) {
        return host_read(method, params, script);
    }
    let script = locked(script);
    let path = params["path"].as_str().unwrap_or_default();
    let stored = method != "files.readChatImage";
    let bytes = script
        .files
        .get(path)
        .filter(|_| !stored || path.starts_with(STORE_ROOT))
        .ok_or(if stored {
            "Not an attachment image"
        } else {
            "not_an_image"
        })?;
    if method == "agentSessionAttachment.readTextChunk" {
        let mut answer = chunk(bytes, params);
        answer["snapshot"] = "a".repeat(64).into();
        return Ok(answer);
    }
    if script.reply_limit.is_some_and(|limit| bytes.len() > limit) {
        return Err("file_too_large".into());
    }
    let extension = path.rsplit('.').next().unwrap_or_default();
    Ok(
        json!({"content": STANDARD.encode(bytes), "isBinary": true, "isImage": true,
        "mimeType": format!("image/{extension}")}),
    )
}

/// The server browser and the workspace reads, refusing as the message of a `runtime_error`.
fn host_read(method: &str, params: &Value, script: &Mutex<Script>) -> Result<Value, String> {
    let script = locked(script);
    if method == "files.browseServerDir" {
        let path = params["path"].as_str().unwrap_or_default();
        let home = || json!({"resolvedPath": "/Users/demo", "entries": [], "pathFlavor": "posix"});
        return script
            .folders
            .get(path)
            .cloned()
            .or_else(|| path.is_empty().then(home))
            .ok_or_else(|| format!("ENOENT: no such file or directory, stat '{path}'"));
    }
    let id = params["worktree"]
        .as_str()
        .and_then(|selector| selector.strip_prefix("id:"));
    let root = script
        .worktrees
        .iter()
        .find(|row| row["worktreeId"].as_str() == id)
        .and_then(|row| row["path"].as_str())
        .ok_or("selector_not_found")?;
    let relative = params["relativePath"].as_str().unwrap_or_default();
    if relative.split('/').any(|part| part == "..") {
        return Err("invalid_relative_path".into());
    }
    let path = format!("{root}/{relative}");
    if script.denied.contains(&path) {
        return Err("Access denied: path resolves outside allowed directories.".into());
    }
    let Some(bytes) = script.files.get(&path) else {
        let below = format!("{path}/");
        if method == "files.stat" && script.files.keys().any(|held| held.starts_with(&below)) {
            return Ok(json!({"size": 96, "isDirectory": true}));
        }
        return Err(format!("ENOENT: no such file or directory, stat '{path}'"));
    };
    if method == "files.stat" {
        return Ok(json!({"size": bytes.len(), "isDirectory": false}));
    }
    if script.garbled.contains(&path) {
        return Ok(json!({"size": bytes.len()}));
    }
    Ok(chunk(bytes, params))
}

/// The part of `bytes` that `params` asks for, as both chunked reads answer it.
fn chunk(bytes: &[u8], params: &Value) -> Value {
    let asked = |key: &str| usize::try_from(params[key].as_u64().unwrap_or(0)).unwrap_or(0);
    let start = asked("offset").min(bytes.len());
    let part = &bytes[start..start.saturating_add(asked("length")).min(bytes.len())];
    json!({"contentBase64": STANDARD.encode(part), "bytesRead": part.len(),
        "eof": start + part.len() == bytes.len(), "size": bytes.len()})
}

fn avatar_read(params: &Value, script: &Mutex<Script>) -> Value {
    let bot = params["botId"].as_str().unwrap_or_default();
    let png = locked(script)
        .avatars
        .get(bot)
        .map(|png| STANDARD.encode(png));
    json!({"png": png, "avatar": null})
}

fn agents_read(id: &Value, method: &str, script: &Mutex<Script>) -> Value {
    let script = locked(script);
    let (mut registered, installed) = script.agents.clone().unwrap_or_else(|| {
        (
            registrations(&["claude", "codex"]),
            json!({"agents": ["claude", "codex"], "settings": {}}),
        )
    });
    if registered.is_null() {
        return json!({"id": id, "ok": false, "error": {
            "code": "runtime_error", "message": "the agents could not be read"}});
    }
    let result = if method == "agentSession.agents" {
        for row in registered["agents"].as_array_mut().into_iter().flatten() {
            let agent = row["agent"].as_str().unwrap_or_default();
            if let Some(capabilities) = script.agent_capabilities.get(agent) {
                row["capabilities"] = capabilities.clone();
            }
        }
        registered
    } else {
        installed
    };
    json!({"id": id, "ok": true, "result": result})
}

fn list_frames(
    id: &Value,
    script: &Mutex<Script>,
    out: &mpsc::UnboundedSender<Outgoing>,
) -> Vec<Value> {
    let recorded = recording();
    let mut script = locked(script);
    if script.no_chat_host {
        return vec![json!({"id": id, "ok": false, "error": {
            "code": "runtime_error",
            "message": "structured_agent_session_unsupported"}})];
    }
    script.listers.push((id.clone(), out.clone()));
    recorded["sessionFrames"]
        .as_array()
        .into_iter()
        .flatten()
        .cloned()
        .map(|mut frame| {
            if let Some(rows) = &script.rows
                && crate::list::is_rows_snapshot(&frame)
            {
                frame["sessions"] = rows.clone();
            }
            frame
        })
        .chain(script.more_frames.clone())
        .map(|frame| {
            json!({"id": id, "ok": true, "streaming": true, "result": frame,
                "_meta": {"runtimeId": recorded["status"]["runtimeId"]}})
        })
        .collect()
}

fn item_read(params: &Value, script: &Mutex<Script>) -> Value {
    let item = locked(script)
        .whole_items
        .iter()
        .rev()
        .find(|item| item["itemId"] == params["itemId"])
        .cloned();
    json!({ "item": item })
}

fn workspaces_listed(script: &Mutex<Script>) -> Value {
    let worktrees = locked(script).worktrees.clone();
    json!({"worktrees": worktrees, "totalCount": worktrees.len(), "truncated": false})
}

fn workspace_verb(method: &str, params: &Value, script: &Mutex<Script>) -> Result<Value, String> {
    Ok(match method {
        "worktree.create" => worktree_made(params, script)?,
        "worktree.show" | "worktree.set" => worktree_shown(params, script),
        "repo.list" => json!({"repos": locked(script).repos.clone()}),
        _ => workspaces_listed(script),
    })
}

/// `worktree.show`'s record of a listed workspace, whose `head` a test may give its row.
fn worktree_shown(params: &Value, script: &Mutex<Script>) -> Value {
    let script = locked(script);
    let row = script.worktrees.iter().find(|row| {
        params["worktree"] == format!("id:{}", row["worktreeId"].as_str().unwrap_or_default())
    });
    json!({"worktree": row.map(|row| json!({"id": row["worktreeId"], "repoId": row["repoId"],
        "path": row["path"], "branch": row["branch"], "head": row["head"]}))})
}

/// Makes a worktree under `/worktrees`, listed by `worktree.ps` from then on.
fn worktree_made(params: &Value, script: &Mutex<Script>) -> Result<Value, String> {
    let mut script = locked(script);
    if let Some(refusal) = &script.worktree_refusal {
        return Err(refusal.clone());
    }
    let repo_id = params["repo"]
        .as_str()
        .unwrap_or_default()
        .trim_start_matches("id:");
    let repo = script.worktrees.iter().find(|row| row["repoId"] == repo_id);
    let repo = repo.map(|row| row["repo"].clone());
    let name = params["name"].as_str().unwrap_or_default();
    let path = format!("/worktrees/{name}");
    let id = format!("{repo_id}::{path}");
    let branch = format!("refs/heads/{name}");
    script.worktrees.push(
        json!({"worktreeId": id, "workspaceKind": "git", "repoId": repo_id,
        "repo": repo, "path": path, "branch": branch, "isMainWorktree": false}),
    );
    Ok(
        json!({"worktree": {"id": id, "repoId": repo_id, "path": path, "branch": branch},
        "lineage": null, "warnings": []}),
    )
}

/// What a wait for the models of an agent not listed yet comes to.
#[derive(Debug)]
enum Listing {
    Settles(Value),
    Stalled,
}

fn option_answer(id: &Value, method: &str, params: &Value, script: &Mutex<Script>) -> Vec<Value> {
    if method == "agentSession.modelCatalog" && params["waitForListing"] == true {
        match &locked(script).unlisted {
            Some(Listing::Stalled) => return Vec::new(),
            Some(Listing::Settles(listed)) => {
                return vec![json!({"id": id, "ok": true, "result": listed})];
            }
            None => {}
        }
    }
    match option_read(method, params, script) {
        Some(read) => vec![json!({"id": id, "ok": true, "result": read})],
        None => vec![json!({"id": id, "ok": false, "error": {
            "code": "method_not_found", "message": "no options for this session"}})],
    }
}

fn option_read(method: &str, params: &Value, script: &Mutex<Script>) -> Option<Value> {
    let script = locked(script);
    if method == "agentSession.modelCatalog" {
        return Some(
            script
                .catalog
                .clone()
                .unwrap_or(json!({"origin": "unknown"})),
        );
    }
    script
        .options
        .get(params["sessionId"].as_str().unwrap_or_default())
        .cloned()
}

fn command_read(params: &Value, script: &Mutex<Script>) -> Value {
    let session_id = params["sessionId"].as_str().unwrap_or_default();
    let held = locked(script).commands.get(session_id).cloned();
    held.unwrap_or_else(|| json!({}))
}

/// A `batch` frame at the journal's head, under fence 1, carrying `items` and nothing else.
fn batch_of(session_id: &str, journal: &Journal, items: &[Value]) -> Value {
    json!({"type": "batch", "sessionId": session_id, "fence": 1, "batch": {
        "cursor": journal.cursor(journal.head), "items": items,
        "removedItemIds": [], "submissions": [],
    }})
}

fn with_fields(mut event: Value, fields: Option<Value>) -> Value {
    if let (Some(event), Some(Value::Object(fields))) = (event.as_object_mut(), fields) {
        event.extend(fields);
    }
    event
}

fn subscribe(
    id: &Value,
    params: &Value,
    script: &Mutex<Script>,
    out: &mpsc::UnboundedSender<Outgoing>,
) -> Vec<Value> {
    let session_id = params["sessionId"].as_str().unwrap_or_default();
    let mut script = locked(script);
    let size = script.page_size;
    let Some(journal) = script.journals.get(session_id) else {
        return vec![json!({"type": "end"})];
    };
    let tail = || journal.tail(session_id, size);
    let cursor = &params["cursor"];
    let events = if cursor.is_null() {
        vec![json!({"type": "snapshot", "sessionId": session_id, "fence": 1, "page": tail()})]
    } else if cursor["epoch"] != journal.epoch.as_str() {
        vec![json!({"type": "reset", "sessionId": session_id, "fence": 1,
            "reset": "epoch_changed", "page": tail()})]
    } else if cursor["sequence"].as_u64().unwrap_or(0) < journal.compacted_through {
        vec![json!({"type": "reset", "sessionId": session_id, "fence": 1,
            "reset": "cursor_compacted", "page": tail()})]
    } else {
        let after = cursor["sequence"].as_u64().unwrap_or(0);
        let items = journal.written_after(after);
        let removed = journal.removed_after(after);
        let queue_waits = script
            .queued
            .get(session_id)
            .is_some_and(|cards| !cards.is_empty());
        if items.is_empty() && removed.is_empty() && !queue_waits {
            Vec::new()
        } else {
            let mut batch = batch_of(session_id, journal, &items);
            batch["batch"]["removedItemIds"] = removed.into();
            vec![batch]
        }
    };
    let fields = script.frame_fields.get(session_id);
    let events = if events.is_empty() && fields.is_some() {
        vec![batch_of(session_id, journal, &[])]
    } else {
        events
    };
    let events = events
        .into_iter()
        .map(|event| with_queue(&script, session_id, with_fields(event, fields.cloned())))
        .collect();
    script.subscribers.push(Subscriber {
        session_id: session_id.to_string(),
        request_id: id.clone(),
        out: out.clone(),
    });
    events
}

fn queue_card(script: &mut Script, session_id: &str, card: (String, Value)) -> Value {
    let operation = card.0.clone();
    let cards = script.queued.entry(session_id.to_string()).or_default();
    cards.push(card);
    let position = cards.len() - 1;
    publish_queue(script, session_id);
    json!({"clientMessageId": operation, "queued": {"messageId": operation,
        "position": position, "state": "waiting"}})
}

fn delete_card(script: &mut Script, session_id: &str, params: &Value) -> Value {
    let id = &params["messageId"];
    let cards = script.queued.entry(session_id.to_string()).or_default();
    let before = cards.len();
    cards.retain(|(card, _)| *id != card.as_str());
    if cards.len() < before {
        publish_queue(script, session_id);
        return json!({"deleted": true, "messageId": id});
    }
    let handed = id
        .as_str()
        .is_some_and(|card| script.handed.contains_key(card));
    json!({"deleted": false, "messageId": id,
        "disposition": if handed { "dispatched" } else { "missing" }})
}

fn card_write(
    method: &str,
    script: &mut Script,
    session_id: &str,
    operation: &str,
    params: &Value,
) -> Result<Value, Value> {
    if method == "agentSession.queuedMessageSend" {
        return send_card(script, session_id, operation, params);
    }
    match &script.card_delete_refusal {
        Some(message) => Err(json!({"ok": false, "refusal": {
            "code": "agent_session_operation_invalid", "message": message}})),
        None => Ok(delete_card(script, session_id, params)),
    }
}

/// `agentSession.queuedMessageSend`: hands the card over under this write's own id, or answers
/// the submission a queue already took it as.
fn send_card(
    script: &mut Script,
    session_id: &str,
    operation: &str,
    params: &Value,
) -> Result<Value, Value> {
    let refused = |message: &str| {
        json!({"ok": false, "refusal": {
            "code": "agent_session_operation_invalid", "message": message}})
    };
    let card = params["messageId"].as_str().unwrap_or_default();
    if let Some(ended) = script.before_queued_send.take() {
        if let Some(journal) = script.journals.get_mut(session_id) {
            let written = journal.write(ended);
            publish_batch(script, session_id, &written, &[]);
        }
        hand_off(script, session_id, card, &format!("sent-{card}"));
    }
    if let Some(message) = &script.queued_send_refusal {
        return Err(refused(message));
    }
    let submission = match script.handed.get(card) {
        Some(message) => Some(json!({"clientMessageId": message,
            "queuedMessageId": card, "dispatchState": "accepted"})),
        None => hand_off(script, session_id, card, operation),
    }
    .ok_or_else(|| refused("No queued message by that id."))?;
    Ok(json!({"clientMessageId": submission["clientMessageId"], "submission": submission}))
}

fn resume_queue(script: &mut Script, session_id: &str) -> Value {
    let resumed = script.paused.remove(session_id);
    if resumed {
        publish_queue(script, session_id);
        hand_first(script, session_id);
    }
    json!({"resumed": resumed})
}

/// Stops the running turn, which pauses a queue that holds cards.
fn stop_turn(script: &mut Script, session_id: &str, params: &Value) -> Value {
    let holds = script
        .queued
        .get(session_id)
        .is_some_and(|cards| !cards.is_empty());
    if holds {
        script.paused.insert(session_id.to_string());
        publish_queue(script, session_id);
    }
    json!({"turnId": params["turnId"], "cancelled": true})
}

fn is_root_message(item: &Value, role: &str) -> bool {
    item["agentId"].is_null() && item["body"]["kind"] == "message" && item["body"]["role"] == role
}

/// `agentSession.create` with `forkFrom`: the source's rows through the end of the named reply's
/// turn, then the synthetic row Orca shows after them.
/// `structured-agent-session-fork-boundary.ts`, `agent-session-fork-marker.ts`
fn fork_chat(script: &mut Script, session_id: &str, params: &Value) -> Result<Journal, Value> {
    let refused = |reason: &str, message: &str| {
        json!({"ok": false, "refusal": {"code": "agent_session_operation_invalid",
            "details": {"reason": reason}, "message": message}})
    };
    let from = &params["forkFrom"];
    let source = from["sessionId"].as_str().unwrap_or_default();
    let items: Vec<Value> = script
        .journals
        .get(source)
        .map(|journal| journal.items.iter().map(|(item, _)| item.clone()).collect())
        .unwrap_or_default();
    let floor = items
        .iter()
        .rposition(|item| !item["body"]["contextClear"].is_null())
        .map_or(0, |at| at + 1);
    let through = items
        .iter()
        .position(|item| item["itemId"] == from["throughItemId"])
        .filter(|&at| at >= floor && is_root_message(&items[at], "assistant"))
        .ok_or_else(|| {
            refused(
                "savedConversationMissing",
                "Claude could not find this response in the current chat.",
            )
        })?;
    let turn = items[..through]
        .iter()
        .rfind(|item| item["body"]["kind"] == "turn");
    if turn.is_some_and(|turn| turn["body"]["state"] == "running") {
        return Err(refused(
            "turnActive",
            "Claude can only fork a finished response. Wait for it to finish, then try again.",
        ));
    }
    let end = items[through + 1..]
        .iter()
        .position(|item| {
            item["body"]["kind"] == "turn"
                || (is_root_message(item, "user") && item["turnScope"]["kind"] != "turn")
        })
        .map_or(items.len(), |next| through + 1 + next);
    let row = recorded_row(script, source);
    let checkpoint = script
        .agent_capabilities
        .get(row["agent"].as_str().unwrap_or_default())
        .is_some_and(|can| can["fork"] == "checkpoint");
    let original = items[through..]
        .iter()
        .find_map(|item| item["body"]["forkedFrom"]["sessionId"].as_str());
    if checkpoint
        && row["providerSession"].is_object()
        && original.is_some_and(|original| !script.journals.contains_key(original))
    {
        return Err(
            json!({"ok": false, "refusal": {"code": "agent_session_identity_required",
            "details": {"reason": "recordMissing"},
            "message": "The original chat is no longer on this computer."}}),
        );
    }
    let mut forked = Journal::new("epoch-1");
    for item in &items[..end] {
        forked.write(vec![item.clone()]);
    }
    forked.write(vec![json!({"itemId": "orca:forked-from", "body": {
        "kind": "status", "presentation": "forked-from", "text": "Forked from the source",
        "forkedFrom": {"sessionId": source}}})]);
    if let mut row @ Value::Object(_) = row {
        row["sessionId"] = session_id.into();
        row["forkedFrom"] = json!({"sessionId": source, "plainName": true});
        let event = json!({"type": "status", "session": row});
        stream(&mut script.listers, &event);
    }
    Ok(forked)
}

/// `agentSession.rewind`: past a context clear the cut is a batch of removed items, otherwise the
/// journal goes on under a new epoch, its kept rows as they were.
/// `structured-agent-session-rewind.ts`
fn rewind_chat(script: &mut Script, session_id: &str, params: &Value) -> Value {
    let refused = |reason: &str| {
        let (code, kind) = match reason {
            "outcome-unknown" => ("agent_session_operation_unknown", "rewindUnconfirmed"),
            _ => ("agent_session_operation_invalid", "rewindRefused"),
        };
        json!({"ok": false, "refusal": {"code": code,
            "details": {"reason": kind, "rewindReason": reason},
            "message": format!("agent_session_rewind:{reason}")}})
    };
    if let Rewinds::Refused(reason) = &script.rewinds {
        return refused(reason);
    }
    let restores = matches!(script.rewinds, Rewinds::All);
    let Some(journal) = script.journals.get_mut(session_id) else {
        return refused("unsupported");
    };
    if params["expectedEpoch"] != journal.epoch.as_str() {
        return refused("stale-epoch");
    }
    let items: Vec<Value> = journal.items.iter().map(|(item, _)| item.clone()).collect();
    let cleared = items
        .iter()
        .rposition(|item| !item["body"]["contextClear"].is_null());
    let Some(cut) = items.iter().position(|item| {
        item["itemId"] == params["itemId"]
            && is_root_message(item, "user")
            && item["turnScope"]["kind"] != "turn"
    }) else {
        return refused("invalid-target");
    };
    if cleared.is_some_and(|cleared| cut < cleared) {
        return refused("invalid-target");
    }
    let gone: Vec<&str> = items[cut..]
        .iter()
        .filter_map(|item| item["itemId"].as_str())
        .collect();
    journal.remove(&gone);
    let event = if cleared.is_some() {
        let mut batch = batch_of(session_id, journal, &[]);
        batch["fence"] = 2.into();
        batch["batch"]["removedItemIds"] = gone.into();
        batch
    } else {
        journal.epoch = format!("context-v1:{}", journal.head);
        json!({"type": "reset", "sessionId": session_id, "fence": 2,
            "reset": "epoch_changed", "page": journal.tail(session_id, None)})
    };
    let mut value = json!({"itemId": params["itemId"], "epoch": journal.epoch});
    if cleared.is_some() {
        value["sequence"] = journal.head.into();
    }
    if params["restoreFiles"] == true {
        value["filesRestored"] = restores.into();
    }
    let answer = json!({"ok": true, "replayed": false, "fence": 2,
        "cursor": journal.cursor(journal.head), "value": value});
    broadcast(script, session_id, &event);
    answer
}

fn create_chat(script: &mut Script, session_id: &str, params: &Value) -> Result<Value, Value> {
    if let Some(refusal) = &script.create_refusal {
        return Err(refusal.clone());
    }
    if std::mem::take(&mut script.no_chat_host) {
        script.rows = Some(json!([{"sessionId": session_id, "agent": params["agent"],
            "workspaceId": "wt:1", "status": null, "latestPrompt": "",
            "updatedAt": 1_797_505_000_000_u64}]));
    }
    let journal = if params["forkFrom"].is_object() {
        fork_chat(script, session_id, params)?
    } else {
        Journal::new("epoch-1")
    };
    let page = journal.tail(session_id, None);
    script.journals.insert(session_id.to_string(), journal);
    Ok(
        json!({"sessionId": session_id, "fence": 1, "unconfirmedClientMessageIds": [],
        "page": page}),
    )
}

fn write(method: &str, params: &Value, script: &Mutex<Script>) -> Value {
    let envelope = &params["envelope"];
    let session_id = envelope["sessionId"]
        .as_str()
        .unwrap_or_default()
        .to_string();
    let operation = envelope["clientOperationId"]
        .as_str()
        .unwrap_or_default()
        .to_string();
    let mut script = locked(script);
    if method == "agentSession.send"
        && let Some(message) = &script.send_refusal
    {
        return json!({"ok": false, "refusal": {
            "code": "agent_session_operation_invalid", "message": message}});
    }
    if method == "agentSession.rewind" {
        return rewind_chat(&mut script, &session_id, params);
    }
    let value = match method {
        "agentSession.send" if script.sends == Sends::Queue => {
            let card = (operation.clone(), params["body"]["blocks"].clone());
            queue_card(&mut script, &session_id, card)
        }
        "agentSession.queuedMessageDelete" | "agentSession.queuedMessageSend" => {
            match card_write(method, &mut script, &session_id, &operation, params) {
                Ok(value) => value,
                Err(refusal) => return refusal,
            }
        }
        "agentSession.queuedMessagesResume" => resume_queue(&mut script, &session_id),
        "agentSession.send" => {
            if script.sends == Sends::Echo
                && let Some(journal) = script.journals.get_mut(&session_id)
            {
                let written = journal.write(vec![
                    json!({"itemId": format!("orca:{operation}"), "body": {
                        "kind": "message", "role": "user", "blocks": params["body"]["blocks"]}}),
                    json!({"itemId": format!("turn-{operation}"), "body": {
                        "kind": "turn", "turnId": format!("t-{operation}"), "state": "running"}}),
                ]);
                let batch = batch_of(&session_id, journal, &written);
                broadcast(&mut script, &session_id, &batch);
            }
            json!({"clientMessageId": operation, "submission": {"clientMessageId": operation,
                "fence": 1, "payloadFingerprint": envelope["payloadFingerprint"],
                "dispatchState": "accepted"}})
        }
        "agentSession.respondToApproval" | "agentSession.respondToQuestion" => {
            let mut resolution = json!({"state": "resolved", "resolvedBy": "fake-client",
                "resolvedAt": 1_797_505_100_000_u64});
            if method == "agentSession.respondToApproval" {
                resolution["selectedOptionId"] = params["optionId"].clone();
            } else {
                resolution["selectedOptionId"] = json!("question-group:");
                resolution["answers"] = params["answers"].clone();
            }
            match resolve_prompt(&mut script, &session_id, params, resolution) {
                Ok(value) => value,
                Err(refusal) => return refusal,
            }
        }
        "agentSession.cancel" if params["prompt"].is_object() => {
            let resolution = json!({"state": "cancelled", "selectedOptionId": null,
                "resolvedBy": "fake-client", "resolvedAt": 1_797_505_100_000_u64,
                "cancelCause": "dismissed"});
            match resolve_prompt(&mut script, &session_id, &params["prompt"], resolution) {
                Ok(_) => json!({"cancelled": true}),
                Err(refusal) => return refusal,
            }
        }
        "agentSession.setOption" => {
            let key = params["key"].as_str().unwrap_or_default().to_string();
            if script.options_after_set == OptionsAfterSet::Lost {
                script.options.remove(&session_id);
            }
            if let Some(options) = script.options.get_mut(&session_id) {
                // Written as a string and reported as a boolean. `agent-session-options-result.ts`
                options["current"][&key] = if key == "fastMode" {
                    (params["value"] == "true").into()
                } else {
                    params["value"].clone()
                };
            }
            json!({"key": key, "value": params["value"]})
        }
        "agentSession.cancel" => stop_turn(&mut script, &session_id, params),
        _ => match create_chat(&mut script, &session_id, params) {
            Ok(value) => value,
            Err(refusal) => return refusal,
        },
    };
    json!({"ok": true, "replayed": false, "fence": 1,
        "cursor": {"epoch": "epoch-1", "sequence": 1}, "value": value})
}

/// Resolves the prompt item `target` names at the revision it names, as the host's
/// compare-and-set does, and tells the session's subscribers.
fn resolve_prompt(
    script: &mut Script,
    session_id: &str,
    target: &Value,
    resolution: Value,
) -> Result<Value, Value> {
    let refused = |code: &str| json!({"ok": false, "refusal": {"code": code, "message": "the prompt moved on"}});
    let journal = script
        .journals
        .get_mut(session_id)
        .ok_or_else(|| refused("session_not_found"))?;
    let held = journal
        .held(&target["itemId"])
        .ok_or_else(|| refused("agent_session_prompt_not_found"))?;
    if held["revision"] != target["expectedRevision"]
        || held["body"]["resolution"]["state"] != "pending"
    {
        return Err(refused("agent_session_prompt_stale"));
    }
    let mut revised = held.clone();
    revised["body"]["resolution"] = resolution;
    let written = journal.write(vec![revised]);
    let batch = batch_of(session_id, journal, &written);
    let item = &batch["batch"]["items"][0];
    let value = json!({"itemId": item["itemId"], "revision": item["revision"],
        "resolution": item["body"]["resolution"]});
    broadcast(script, session_id, &batch);
    Ok(value)
}

async fn next_open(socket: &mut Socket, opener: &mut Framer) -> Option<Value> {
    loop {
        match socket.next().await? {
            Ok(Message::Text(text)) => {
                return serde_json::from_str(&opener.open_text(&text)?).ok();
            }
            Ok(Message::Close(_)) | Err(_) => return None,
            Ok(_) => {}
        }
    }
}
