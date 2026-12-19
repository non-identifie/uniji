//! One client connection served from the daemon core and every relayed server, frame by
//! frame.
//!
//! Each client connection gets a link of its own to the core and to each relayed server, so
//! a session's activity, a request id and a question stay where the server that owns them
//! already keeps them. The hub forwards each request under an id it mints, to the server
//! whose list holds the request's session, and answers it under the client's id. What it
//! cannot route by session goes to the core. A server's requests to the client are renumbered
//! the same way, so two servers' `question-1` never meet, and one scoped to a client's request
//! names it by the client's id.
//!
//! `session/list`, `_sh.uniji/agent/list` and `_sh.uniji/account/list` ask every server and
//! concatenate their answers, the core's first; a later server's row whose id is already held
//! is left out and logged. The `sessions` and `accounts` topics are counted by the hub
//! (`hub/sequence.rs`), the `auth` topic is the core's alone, and `initialize` advertises the
//! core's capabilities, with each relayed server's own on its entry, or to an ACP client what
//! every server serves (`hub/capabilities.rs`). A relayed server's agent and account names reach
//! the client as `<server>/<name>`, and a `session/new` naming one reaches that server with the
//! name it knows.
//!
//! Each relayed server is a backend the handshake lists after the core (`hub/links.rs`), and a
//! move of its link is pushed as `_sh.uniji/backend/changed`. The hub never redials: a link
//! that closed stays down until the client connects again.
//!
//! The relayed servers are greeted only once the core has accepted a client's handshake, and
//! only for the client profile: a connection the daemon trusts is served by the core alone, and
//! opens no link to them.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use serde::Deserialize as _;
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio::task::JoinSet;

use uniji_config::{Credential, SecretStore, UserBackend};
use uniji_protocol::backend::{BackendChangedNotification, BackendLink};
use uniji_protocol::envelope::{Envelope, RequestId, ResponsePayload, RpcError};
use uniji_protocol::initialize::{AgentCapabilities, Implementation, InitializeRequestMeta};
use uniji_protocol::meta::key;
use uniji_protocol::question::{CANCEL_REQUEST, CREATE_ELICITATION};
use uniji_protocol::{error_code, method, notification};

use crate::Refused;
use crate::backends::{Connectors, Declared, Linking};
use crate::link::{Incoming, LineSink, LineSource, Link};
use crate::merge::{BackendId, Merge, Reach};
use known::KnownRows;
use links::RelayedBackend;
use sequence::{Sequencer, Topic};

mod capabilities;
mod known;
mod links;
mod names;
mod sequence;

/// How long a relayed server has to be reached, and to answer its part of a list.
const WITHIN: Duration = Duration::from_secs(10);

/// How long the relayed servers have to answer the client's handshake: well inside the
/// client's own deadline for it, [`crate::HANDSHAKE_TIMEOUT`].
const GREETED_WITHIN: Duration = Duration::from_secs(5);

/// How many events wait for the hub before a server's or the client's reader waits too.
const QUEUED: usize = 256;

/// The servers a daemon relays, opened afresh for each client connection through their
/// kind's connector.
#[derive(Debug)]
pub struct Relays {
    connectors: Arc<Connectors>,
    declared: Vec<Declared>,
    /// Why a declared server is not reached at all, by id.
    unreachable: HashMap<BackendId, String>,
}

impl Relays {
    /// Relays `declared`, in that order, reached through `connectors`.
    pub fn new(connectors: Arc<Connectors>, declared: Vec<Declared>) -> Self {
        Self {
            connectors,
            declared,
            unreachable: HashMap::new(),
        }
    }

    /// Relays the servers `backends` marks for it, each with the credential `secrets` keeps.
    /// One without a credential is listed all the same, down with that reason.
    pub fn read(
        connectors: Arc<Connectors>,
        backends: &BTreeMap<String, UserBackend>,
        secrets: &SecretStore,
    ) -> Self {
        let mut relays = Self::new(connectors, Vec::new());
        let relayed: Vec<_> = backends
            .iter()
            .filter(|(_, backend)| backend.is_relayed())
            .collect();
        if relayed.is_empty() {
            return relays;
        }
        let mut kept = secrets.servers().map_err(|error| {
            tracing::warn!("no relayed server is reached: {error}");
        });
        for (id, backend) in relayed {
            let id = BackendId(id.clone());
            let credential = match &mut kept {
                Ok(kept) => kept.remove(&id.0).ok_or_else(|| {
                    format!(
                        "{id} has no credential in the daemon's secrets: run `uniji server add \
                         {id} --relay` on its machine, then restart the daemon"
                    )
                }),
                Err(()) => Err("the daemon cannot read its secrets.json".to_string()),
            };
            let credential = credential.unwrap_or_else(|reason| {
                tracing::warn!("{reason}");
                relays.unreachable.insert(id.clone(), reason);
                Credential::default()
            });
            relays.declared.push(Declared {
                id,
                backend: backend.clone(),
                credential,
            });
        }
        relays
    }

    /// Whether nothing is relayed.
    pub fn is_empty(&self) -> bool {
        self.declared.is_empty()
    }

    /// One link to every relayed server, announcing `client`, held apart from any client
    /// connection and dialled again each time it is lost. A server listed down from the start
    /// stays down.
    ///
    /// Must be called within a Tokio runtime.
    pub fn watch(&self, client: &Implementation) -> Merge {
        Merge::reaching(
            self.declared
                .iter()
                .map(|declared| {
                    let reach = if let Some(reason) = self.unreachable.get(&declared.id) {
                        let refused = Refused(reason.clone());
                        Reach::Dialling(Box::pin(async move { Err(refused.into()) }))
                    } else {
                        Reach::Redialled {
                            connected: None,
                            redial: self.connectors.redial(declared.clone(), client.clone()),
                        }
                    };
                    (declared.id.clone(), reach)
                })
                .collect(),
        )
    }

    /// Opens a link to `declared` once the returned function is called, and not before: a
    /// connector may start a process.
    fn opener(&self, declared: &Declared) -> Opener {
        if let Some(reason) = self.unreachable.get(&declared.id) {
            let refused = Refused(reason.clone());
            return Box::new(|| Box::pin(async move { Err(refused.into()) }));
        }
        let connectors = Arc::clone(&self.connectors);
        let declared = declared.clone();
        Box::new(move || connectors.link(declared))
    }
}

type Opener = Box<dyn FnOnce() -> Linking + Send>;

/// Serves `client` from `core` and every server `relays` names, until the core closes or the
/// client does and every request it sent is answered.
pub async fn serve(client: Box<dyn Link>, core: Box<dyn Link>, relays: &Relays) {
    let (events, mut incoming) = mpsc::channel(QUEUED);
    let mut tasks = JoinSet::new();
    let (to_client, client_source) = client.split();
    tasks.spawn(read(client_source, From::Client, events.clone()));

    let mut servers = vec![Server::open(
        BackendId::from(CORE),
        None,
        Box::new(|| Box::pin(std::future::ready(Ok(core)))),
        CORE_INDEX,
        &events,
        &mut tasks,
    )];
    for (index, declared) in relays.declared.iter().enumerate() {
        servers.push(Server::open(
            declared.id.clone(),
            Some(RelayedBackend::new(declared)),
            relays.opener(declared),
            index + 1,
            &events,
            &mut tasks,
        ));
    }

    let mut hub = Hub::new(to_client, servers, events, tasks);
    while let Some((from, arrived)) = incoming.recv().await {
        let goes_on = match (from, arrived) {
            (From::Client, Incoming::Line(line)) => hub.client_line(&line).await,
            (From::Client, _) => hub.client_closed(),
            (From::Server(index), Incoming::Line(line)) => hub.server_line(index, &line).await,
            (From::Server(index), Incoming::Closed { reason }) => hub.closed(index, reason).await,
            (From::Server(index), Incoming::Refused { reason }) => {
                hub.closed(index, Some(reason)).await
            }
            (From::Deadline(gathering), _) => hub.deadline(gathering).await,
            (From::Drain, _) => false,
        };
        if !goes_on || hub.drained() {
            break;
        }
    }
    hub.tasks.abort_all();
}

const CORE: &str = "core";
const CORE_INDEX: usize = 0;

/// Methods that go to the server whose list holds the session their `sessionId` names.
const BY_SESSION: &[&str] = &[
    method::OPEN_SESSION,
    method::PAGE,
    method::PROMPT,
    method::FILE_UPLOAD,
    method::SET_TITLE,
    method::TOOL_CALL_CANCEL,
    method::TERMINAL_CANCEL,
    method::REWIND,
    method::FORK,
    method::CLOSE,
    method::RESUME,
    method::DELETE,
    method::ARCHIVE,
    method::UNARCHIVE,
    method::MARK_READ,
    method::SET_MARK,
    method::SET_CONFIG_OPTION,
    method::FILE_FETCH,
    method::SESSION_OPTIONS,
];

/// The members of `_meta["sh.uniji/initialize"]` a relayed server is handed; the rest, a
/// credential the daemon issued among them, stay with the core.
const GREETING_MEMBERS: &[&str] = &["profile", "version"];

#[derive(Debug, Clone, Copy)]
enum From {
    Client,
    Server(usize),
    Deadline(u64),
    /// Past it, a client that closed its input waits no longer on the relayed servers.
    Drain,
}

type Events = mpsc::Sender<(From, Incoming)>;

async fn read(mut source: Box<dyn LineSource>, from: From, events: Events) {
    loop {
        let incoming = source.next_incoming().await;
        let ended = !matches!(incoming, Incoming::Line(_));
        if events.send((from, incoming)).await.is_err() || ended {
            return;
        }
    }
}

#[derive(Debug)]
struct Server {
    id: BackendId,
    /// `None` for the core, which lists itself.
    backend: Option<RelayedBackend>,
    /// The agents it last advertised, by the names it gives them.
    agents: Option<Value>,
    /// The topics it advertises; `None` until it answers a handshake.
    topics: Option<Vec<String>>,
    lines: Option<mpsc::UnboundedSender<String>>,
}

impl Server {
    /// The link is made when the first line is sent, and lines wait for it. Once the hub stops sending, the link's
    /// sending end closes and its replies are still read.
    fn open(
        id: BackendId,
        backend: Option<RelayedBackend>,
        opener: Opener,
        index: usize,
        events: &Events,
        tasks: &mut JoinSet<()>,
    ) -> Self {
        let (lines, mut outgoing) = mpsc::unbounded_channel::<String>();
        let events = events.clone();
        let named = id.clone();
        tasks.spawn(async move {
            let Some(first) = outgoing.recv().await else {
                let closed = Incoming::Closed { reason: None };
                let _ = events.send((From::Server(index), closed)).await;
                return;
            };
            let closed = |reason: String| {
                (
                    From::Server(index),
                    Incoming::Closed {
                        reason: Some(reason),
                    },
                )
            };
            let link = match tokio::time::timeout(WITHIN, opener()).await {
                Ok(Ok(link)) => link,
                Ok(Err(error)) => {
                    tracing::warn!(server = %named, "could not reach a relayed server: {error:#}");
                    let _ = events.send(closed(format!("{error:#}"))).await;
                    return;
                }
                Err(_) => {
                    tracing::warn!(server = %named, "a relayed server was not reached in time");
                    let _ = events
                        .send(closed(format!("{named} was not reached in time")))
                        .await;
                    return;
                }
            };
            let (mut sink, source) = link.split();
            let writing = async move {
                let mut next = Some(first);
                while let Some(line) = next {
                    if sink.send_line(&line).await.is_err() {
                        return;
                    }
                    next = outgoing.recv().await;
                }
                drop(sink);
                std::future::pending::<()>().await;
            };
            tokio::select! {
                () = read(source, From::Server(index), events.clone()) => {}
                () = writing => {
                    let _ = events.send(closed(format!("could not write to {named}"))).await;
                }
            }
        });
        Self {
            id,
            backend,
            agents: None,
            topics: None,
            lines: Some(lines),
        }
    }

    fn send(&self, envelope: &Envelope) -> bool {
        serde_json::to_string(envelope).is_ok_and(|line| self.send_line(line))
    }

    fn send_line(&self, line: String) -> bool {
        self.lines
            .as_ref()
            .is_some_and(|lines| lines.send(line).is_ok())
    }

    fn is_open(&self) -> bool {
        self.lines.is_some()
    }

    /// Whether it advertises `topic`, or has not said what it does.
    fn publishes(&self, topic: &str) -> bool {
        self.topics
            .as_ref()
            .is_none_or(|topics| topics.iter().any(|held| held == topic))
    }

    fn not_connected(&self) -> RpcError {
        RpcError::new(
            error_code::INTERNAL_ERROR,
            format!("{} is not connected", self.id),
        )
    }
}

#[derive(Debug)]
enum Pending {
    /// A client's request. `routes` when its answer names a session the server just made;
    /// `greets` holds the handshake the relayed servers get once the core accepts the client.
    Forward {
        client: RequestId,
        routes: bool,
        greets: Option<Value>,
    },
    Part {
        gathering: u64,
    },
    /// A relayed server's handshake, whose answer says the server is reached even past its
    /// gathering's deadline.
    Greeting {
        gathering: u64,
    },
}

#[derive(Debug)]
enum Part {
    /// A server this connection does not reach, which adds nothing.
    Absent,
    Waiting,
    Answered(Value),
    Failed(RpcError),
}

/// What a gathering asks every server for, and how their answers merge.
#[derive(Debug)]
enum Gathered {
    /// A `session/list`, with the params whose filters a down server's known rows go through.
    Sessions(Option<Value>),
    Agents,
    Accounts,
    /// The core's answer to the client's handshake, which the relayed servers' agents join.
    Initialize {
        accepted: Value,
        /// Whether the client is a Uniji client, which hears a backend change.
        uniji: bool,
    },
    /// A `_sh.uniji/subscribe` to the topic named.
    Subscribe(String),
}

impl Gathered {
    /// The merged topic whose `seq` the answer names.
    fn topic(&self) -> Option<Topic> {
        match self {
            Self::Sessions(_) => Some(Topic::Sessions),
            Self::Accounts => Some(Topic::Accounts),
            Self::Subscribe(topic) => Topic::named(topic),
            Self::Agents | Self::Initialize { .. } => None,
        }
    }

    /// What a server's answer must hold to count as its part, as an error names it.
    fn expected(&self) -> &'static str {
        match self {
            Self::Sessions(_) => "sessions",
            Self::Agents => "agents",
            Self::Accounts => "accounts",
            Self::Initialize { .. } => "capabilities",
            Self::Subscribe(_) => "topic and seq",
        }
    }

    fn accepts(&self, result: &Value) -> bool {
        match self {
            Self::Sessions(_) | Self::Agents | Self::Accounts => result[self.expected()].is_array(),
            Self::Initialize { .. } => result.is_object(),
            Self::Subscribe(_) => {
                result.get("topic").is_some_and(Value::is_string)
                    && result.get("seq").is_some_and(Value::is_u64)
            }
        }
    }
}

/// One client request answered from every server's part.
#[derive(Debug)]
struct Gathering {
    client: RequestId,
    kind: Gathered,
    parts: Vec<Part>,
}

/// Where the client's handshake with the relayed servers stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Greeted {
    No,
    /// No other request has followed, so the client may send the handshake again.
    Repeatable,
    Settled,
}

#[derive(Debug)]
struct Hub {
    to_client: Box<dyn LineSink>,
    servers: Vec<Server>,
    events: Events,
    tasks: JoinSet<()>,
    next_id: i64,
    pending: HashMap<(usize, i64), Pending>,
    /// Where each client request still waiting went, for its `$/cancel_request`.
    forwarded: HashMap<RequestId, Vec<(usize, i64)>>,
    /// Each server request, by the id the client was sent it under.
    asked: HashMap<i64, (usize, RequestId)>,
    /// Which server holds each session.
    routes: HashMap<String, usize>,
    /// The server whose agent the merged handshake made the default.
    default_server: usize,
    sequencer: Sequencer,
    /// What each relayed server last made known of its rows: what it lists while its link
    /// is down.
    known: HashMap<usize, KnownRows>,
    /// Which server raised each permission and elicitation id.
    questions: HashMap<String, usize>,
    next_gathering: u64,
    gatherings: HashMap<u64, Gathering>,
    greeted: Greeted,
    /// The client holds the backends its handshake listed, and is told when one changes.
    tells_backends: bool,
    /// The client closed its input: the hub ends once what it sent is answered.
    ending: bool,
}

impl Hub {
    fn new(
        to_client: Box<dyn LineSink>,
        servers: Vec<Server>,
        events: Events,
        tasks: JoinSet<()>,
    ) -> Self {
        Self {
            to_client,
            servers,
            events,
            tasks,
            next_id: 1,
            pending: HashMap::new(),
            forwarded: HashMap::new(),
            asked: HashMap::new(),
            routes: HashMap::new(),
            questions: HashMap::new(),
            default_server: CORE_INDEX,
            sequencer: Sequencer::default(),
            known: HashMap::new(),
            next_gathering: 1,
            gatherings: HashMap::new(),
            greeted: Greeted::No,
            tells_backends: false,
            ending: false,
        }
    }

    fn mint(&mut self) -> i64 {
        let id = self.next_id;
        self.next_id += 1;
        id
    }

    /// The servers this connection uses: the core, and the relayed ones once greeted.
    fn reached(&self) -> std::ops::Range<usize> {
        0..if self.greeted == Greeted::No {
            1
        } else {
            self.servers.len()
        }
    }

    async fn tell_client(&mut self, envelope: &Envelope) -> bool {
        match serde_json::to_string(envelope) {
            Ok(line) => self.to_client.send_line(&line).await.is_ok(),
            Err(_) => true,
        }
    }

    fn request(
        &mut self,
        server: usize,
        method: &str,
        params: Option<Value>,
        pending: Pending,
    ) -> Option<i64> {
        let id = self.mint();
        let sent = self.servers[server].send(&Envelope::Request {
            id: RequestId::Number(id),
            method: method.to_string(),
            params,
        });
        sent.then(|| {
            self.pending.insert((server, id), pending);
            id
        })
    }

    fn client_closed(&mut self) -> bool {
        self.ending = true;
        self.after(WITHIN, From::Drain);
        for server in &mut self.servers {
            server.lines = None;
        }
        true
    }

    fn drained(&self) -> bool {
        self.ending
            && self.gatherings.is_empty()
            && self
                .pending
                .values()
                .all(|pending| matches!(pending, Pending::Greeting { .. }))
    }

    async fn client_line(&mut self, line: &str) -> bool {
        let Ok(envelope) = serde_json::from_str::<Envelope>(line) else {
            // The core answers what does not parse, as it would with no hub in front.
            return self.servers[CORE_INDEX].send_line(line.to_string());
        };
        match envelope {
            Envelope::Request { id, method, params } => {
                self.client_request(id, &method, params).await
            }
            Envelope::Notification { method, params } => {
                self.client_notification(&method, params);
                true
            }
            Envelope::Response {
                id: Some(RequestId::Number(asked)),
                payload,
            } if self.asked.contains_key(&asked) => {
                if let Some((server, id)) = self.asked.remove(&asked) {
                    self.servers[server].send(&Envelope::Response {
                        id: Some(id),
                        payload,
                    });
                }
                true
            }
            _ => self.servers[CORE_INDEX].send_line(line.to_string()),
        }
    }

    async fn client_request(
        &mut self,
        id: RequestId,
        method: &str,
        mut params: Option<Value>,
    ) -> bool {
        if method != method::INITIALIZE {
            if self.greeted == Greeted::Repeatable {
                self.greeted = Greeted::Settled;
            }
        } else if self.greeted == Greeted::Settled {
            let refused = RpcError::already_initialized();
            return self.tell_client(&Envelope::error(id, refused)).await;
        }
        let gathered = match method {
            method::LIST_SESSIONS => Some(Gathered::Sessions(params.clone())),
            method::LIST_AGENTS => Some(Gathered::Agents),
            method::LIST_ACCOUNTS => Some(Gathered::Accounts),
            method::SUBSCRIBE => Some(
                params
                    .as_ref()
                    .and_then(|params| params.get("topic"))
                    .and_then(Value::as_str)
                    .unwrap_or_default(),
            )
            .filter(|topic| *topic != capabilities::THE_CORES_TOPIC)
            .map(|topic| Gathered::Subscribe(topic.to_string())),
            _ => None,
        };
        if let Some(kind) = gathered {
            self.gather(id, kind, method, params.as_ref());
            return true;
        }
        let greets = (method == method::INITIALIZE && self.servers.len() > 1)
            .then(|| greeting(params.as_ref()))
            .flatten();
        let server = match self.route_by_agent(method, &mut params) {
            Some(server) => server,
            None => self.route(method, params.as_ref()),
        };
        let pending = Pending::Forward {
            client: id.clone(),
            routes: method == method::NEW_SESSION || method == method::FORK,
            greets,
        };
        if let Some(sent) = self.request(server, method, params, pending) {
            self.forwarded.entry(id).or_default().push((server, sent));
            return true;
        }
        let refused = self.servers[server].not_connected();
        self.tell_client(&Envelope::error(id, refused)).await
    }

    /// The server holding the request's session or question, else the core.
    fn route(&self, method: &str, params: Option<&Value>) -> usize {
        let named = |field: &str| {
            params
                .and_then(|params| params.get(field))
                .and_then(Value::as_str)
        };
        let held = if BY_SESSION.contains(&method) {
            named("sessionId").and_then(|session| self.routes.get(session))
        } else if method == method::PERMISSION_RESPOND {
            named("permissionId").and_then(|asked| self.questions.get(asked))
        } else if method == method::ELICITATION_RESPOND {
            named("elicitationId").and_then(|asked| self.questions.get(asked))
        } else {
            None
        };
        held.copied().unwrap_or(CORE_INDEX)
    }

    /// The relayed server whose agent a request naming no session asks for by its prefixed name,
    /// which is cut back to the server's own. A session started or previewed on no agent asks for
    /// the default, which may be a relayed server's; a listing or a fetch naming none is the
    /// core's.
    fn route_by_agent(&self, method: &str, params: &mut Option<Value>) -> Option<usize> {
        let names_a_session = params
            .as_ref()
            .and_then(|params| params.get("sessionId"))
            .is_some_and(|session| !session.is_null());
        let (member, unnamed) = match method {
            method::NEW_SESSION => (Some(key::SESSION_NEW), self.default_server),
            method::SESSION_OPTIONS if !names_a_session => {
                (Some(key::SESSION_OPTIONS), self.default_server)
            }
            method::LIST_DIRECTORY => (None, CORE_INDEX),
            method::FILE_FETCH if !names_a_session => (None, CORE_INDEX),
            _ => return None,
        };
        let holder = match member {
            Some(member) => params
                .as_mut()
                .and_then(|params| params.get_mut("_meta"))
                .and_then(|meta| meta.get_mut(member)),
            None => params.as_mut(),
        };
        let agent = holder
            .and_then(|holder| holder.get_mut("agent"))
            .filter(|agent| !agent.is_null());
        let Some(agent) = agent else {
            return (unnamed != CORE_INDEX).then_some(unnamed);
        };
        let relayed = self
            .reached()
            .skip(1)
            .map(|server| (server, &self.servers[server].id));
        let (server, bare) = names::split(relayed, agent.as_str()?)?;
        *agent = Value::String(bare);
        Some(server)
    }

    fn client_notification(&mut self, method: &str, params: Option<Value>) {
        if method == CANCEL_REQUEST {
            let withdrawn = params
                .as_ref()
                .and_then(|params| params.get("requestId"))
                .and_then(|id| serde_json::from_value::<RequestId>(id.clone()).ok())
                .and_then(|id| self.forwarded.get(&id).cloned())
                .unwrap_or_default();
            for (server, id) in withdrawn {
                self.servers[server].send(&Envelope::notification(
                    CANCEL_REQUEST,
                    json!({ "requestId": id }),
                ));
            }
            return;
        }
        let server = if method == notification::CANCEL {
            params
                .as_ref()
                .and_then(|params| params.get("sessionId"))
                .and_then(Value::as_str)
                .and_then(|session| self.routes.get(session).copied())
                .unwrap_or(CORE_INDEX)
        } else {
            CORE_INDEX
        };
        let envelope = Envelope::Notification {
            method: method.to_string(),
            params,
        };
        if method == notification::CLIENT_PRESENCE {
            for server in self.reached() {
                self.servers[server].send(&envelope);
            }
        } else {
            self.servers[server].send(&envelope);
        }
    }

    /// Asks every server this connection reaches; one it does not reach adds nothing.
    fn gather(&mut self, client: RequestId, kind: Gathered, method: &str, params: Option<&Value>) {
        let gathering = self.next_gathering;
        self.next_gathering += 1;
        if let Some(topic) = kind.topic() {
            self.sequencer.hold(topic);
        }
        let mut parts = Vec::with_capacity(self.servers.len());
        for server in 0..self.servers.len() {
            if !self.reached().contains(&server) {
                parts.push(Part::Absent);
                continue;
            }
            let sent = self.request(server, method, params.cloned(), Pending::Part { gathering });
            parts.push(match sent {
                Some(_) => Part::Waiting,
                None => Part::Failed(self.servers[server].not_connected()),
            });
        }
        self.gatherings.insert(
            gathering,
            Gathering {
                client,
                kind,
                parts,
            },
        );
        self.after(WITHIN, From::Deadline(gathering));
    }

    fn after(&self, within: Duration, from: From) {
        let events = self.events.clone();
        tokio::spawn(async move {
            tokio::time::sleep(within).await;
            let _ = events.send((from, Incoming::Closed { reason: None })).await;
        });
    }

    async fn deadline(&mut self, gathering: u64) -> bool {
        let Some(held) = self.gatherings.get_mut(&gathering) else {
            return true;
        };
        let late: Vec<usize> = held
            .parts
            .iter()
            .enumerate()
            .filter(|(_, part)| matches!(part, Part::Waiting))
            .map(|(server, _)| server)
            .collect();
        for server in &late {
            let named = self.servers[*server].id.clone();
            held.parts[*server] = Part::Failed(RpcError::new(
                error_code::INTERNAL_ERROR,
                format!("{named} did not answer in time"),
            ));
        }
        self.pending.retain(
            |_, pending| !matches!(pending, Pending::Part { gathering: at } if *at == gathering),
        );
        self.finish(gathering).await
    }

    async fn server_line(&mut self, server: usize, line: &str) -> bool {
        if !self.reached().contains(&server) {
            return true;
        }
        let Ok(envelope) = serde_json::from_str::<Envelope>(line) else {
            tracing::debug!(server = %self.servers[server].id, "a line that is not a message");
            return true;
        };
        match envelope {
            Envelope::Response {
                id: Some(RequestId::Number(id)),
                payload,
            } => match self.pending.remove(&(server, id)) {
                Some(pending) => self.answered(server, id, pending, payload).await,
                None => true,
            },
            Envelope::Response { id: None, payload } if server == CORE_INDEX => {
                self.tell_client(&Envelope::Response { id: None, payload })
                    .await
            }
            Envelope::Request {
                id,
                method,
                mut params,
            } => {
                if method == CREATE_ELICITATION {
                    self.name_the_clients_request(server, params.as_mut());
                }
                let asked = self.mint();
                self.asked.insert(asked, (server, id));
                self.tell_client(&Envelope::Request {
                    id: RequestId::Number(asked),
                    method,
                    params,
                })
                .await
            }
            Envelope::Notification { method, params } => {
                let Some(envelope) = self.server_notification(server, &method, params) else {
                    return true;
                };
                match self.sequencer.arrived(server, envelope) {
                    Ok(Some(envelope)) => self.tell_client(&envelope).await,
                    Ok(None) => true,
                    Err(sequence::Overflow) => {
                        tracing::warn!(
                            "closing a client connection: too many events waited on a snapshot"
                        );
                        false
                    }
                }
            }
            _ => true,
        }
    }

    /// A question scoped to a forwarded request names it by the id the hub sent it under.
    fn name_the_clients_request(&self, server: usize, params: Option<&mut Value>) {
        let Some(named) = params.and_then(|params| params.get_mut("requestId")) else {
            return;
        };
        let sent = named
            .as_i64()
            .and_then(|id| self.pending.get(&(server, id)));
        if let Some(Pending::Forward { client, .. }) = sent {
            *named = json!(client);
        }
    }

    async fn answered(
        &mut self,
        server: usize,
        id: i64,
        pending: Pending,
        payload: ResponsePayload,
    ) -> bool {
        match pending {
            Pending::Forward {
                client,
                routes,
                greets,
            } => {
                if let Some(waiting) = self.forwarded.get_mut(&client) {
                    waiting.retain(|sent| *sent != (server, id));
                    if waiting.is_empty() {
                        self.forwarded.remove(&client);
                    }
                }
                if let ResponsePayload::Result(result) = &payload {
                    if routes && let Some(session) = result.get("sessionId").and_then(Value::as_str)
                    {
                        self.claims(server, session);
                    }
                    self.learn_questions(server, result);
                    if let Some(greeting) = greets {
                        return self.greet(client, result.clone(), &greeting).await;
                    }
                }
                self.tell_client(&Envelope::Response {
                    id: Some(client),
                    payload,
                })
                .await
            }
            Pending::Part { gathering } => {
                let Some(kind) = self.gatherings.get(&gathering).map(|held| &held.kind) else {
                    return true;
                };
                let part = match payload {
                    ResponsePayload::Result(result) if kind.accepts(&result) => {
                        if let Gathered::Sessions(params) = kind
                            && server != CORE_INDEX
                            && !self.is_unlive(server)
                            && let Some(rows) = result["sessions"].as_array()
                        {
                            let params = params.clone();
                            self.known
                                .entry(server)
                                .or_default()
                                .listed(params.as_ref(), rows);
                        }
                        Part::Answered(result)
                    }
                    ResponsePayload::Error(error) => Part::Failed(error),
                    _ => Part::Failed(RpcError::new(
                        error_code::INTERNAL_ERROR,
                        format!(
                            "{} answered with no {}",
                            self.servers[server].id,
                            kind.expected()
                        ),
                    )),
                };
                self.part(gathering, server, part).await
            }
            Pending::Greeting { gathering } => {
                let part = match payload {
                    ResponsePayload::Result(mut result) if declares_capabilities(&result) => {
                        let answered = &mut self.servers[server];
                        answered.agents = agents_of(&mut result).cloned();
                        answered.topics = Some(capabilities::topics(&result["capabilities"]));
                        if let Some(backend) = &mut answered.backend
                            && let Some(served) = capabilities::relayed(&result["capabilities"])
                        {
                            backend.serves(served);
                        }
                        Part::Answered(result)
                    }
                    ResponsePayload::Error(error) => Part::Failed(error),
                    _ => Part::Failed(RpcError::new(
                        error_code::INTERNAL_ERROR,
                        format!("{} answered with no capabilities", self.servers[server].id),
                    )),
                };
                let moved = match &part {
                    Part::Failed(refused) => {
                        self.moved(server, BackendLink::Down, Some(refused.message.clone()))
                    }
                    _ => self.moved(server, BackendLink::Live, None),
                };
                if let Some(changed) = moved
                    && !self.tell_client(&changed).await
                {
                    return false;
                }
                self.part(gathering, server, part).await
            }
        }
    }

    /// Moves a relayed server's link, and answers what to tell a client that holds its last
    /// state. One whose handshake is not answered yet reads the move in the answer.
    fn moved(
        &mut self,
        server: usize,
        link: BackendLink,
        reason: Option<String>,
    ) -> Option<Envelope> {
        let backend = self.servers[server].backend.as_mut()?;
        let changed = backend.moved(link, reason);
        (changed && self.tells_backends).then(|| backend.changed())
    }

    /// A relayed server whose link is not live, however it is told: its rows are last known.
    fn is_unlive(&self, server: usize) -> bool {
        self.servers[server]
            .backend
            .as_ref()
            .is_some_and(|backend| !backend.is_live())
    }

    fn is_down(&self, server: usize) -> bool {
        self.servers[server]
            .backend
            .as_ref()
            .is_some_and(RelayedBackend::is_down)
    }

    /// Keeps the agents each server answered with, and answers for one whose link is down with
    /// those it last advertised, none of which can run: its sessions' rows still name them. One
    /// that is up and answers no list still runs those it advertised.
    fn last_known_agents(&mut self, parts: Vec<Part>) -> Vec<Part> {
        parts
            .into_iter()
            .enumerate()
            .map(|(server, part)| {
                if let Part::Answered(answer) = &part {
                    self.servers[server].agents = answer.get("agents").cloned();
                }
                match &self.servers[server].agents {
                    Some(agents) if self.is_down(server) => {
                        Part::Answered(json!({"agents": unavailable(agents.clone())}))
                    }
                    Some(agents) if matches!(part, Part::Failed(_)) => {
                        Part::Answered(json!({"agents": agents}))
                    }
                    _ => part,
                }
            })
            .collect()
    }

    /// The core accepted the client: the relayed servers follow the connection from here, and
    /// the client is answered once each has, so their agents join the core's.
    async fn greet(&mut self, client: RequestId, accepted: Value, greeting: &Value) -> bool {
        self.greeted = Greeted::Repeatable;
        let gathering = self.next_gathering;
        self.next_gathering += 1;
        let mut parts = vec![Part::Absent];
        for server in 1..self.servers.len() {
            let sent = self.request(
                server,
                method::INITIALIZE,
                Some(greeting.clone()),
                Pending::Greeting { gathering },
            );
            parts.push(match sent {
                Some(_) => Part::Waiting,
                None => Part::Failed(self.servers[server].not_connected()),
            });
        }
        self.gatherings.insert(
            gathering,
            Gathering {
                client,
                kind: Gathered::Initialize {
                    accepted,
                    uniji: declares_uniji(greeting),
                },
                parts,
            },
        );
        self.after(GREETED_WITHIN, From::Deadline(gathering));
        self.finish(gathering).await
    }

    /// Questions a session already waits on when it is opened, which no live notification
    /// announces on this connection.
    fn learn_questions(&mut self, server: usize, result: &Value) {
        for (list, field) in [
            ("pendingPermissions", "permissionId"),
            ("pendingElicitations", "elicitationId"),
        ] {
            for question in result
                .get(list)
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
            {
                if let Some(asked) = question.get(field).and_then(Value::as_str) {
                    self.questions.insert(asked.to_string(), server);
                }
            }
        }
    }

    async fn part(&mut self, gathering: u64, server: usize, part: Part) -> bool {
        let Some(held) = self.gatherings.get_mut(&gathering) else {
            return true;
        };
        held.parts[server] = part;
        self.finish(gathering).await
    }

    async fn finish(&mut self, gathering: u64) -> bool {
        let done = self
            .gatherings
            .get(&gathering)
            .is_some_and(|held| !held.parts.iter().any(|part| matches!(part, Part::Waiting)));
        if !done {
            return true;
        }
        let Some(done) = self.gatherings.remove(&gathering) else {
            return true;
        };
        let topic = done.kind.topic();
        let done_list = matches!(done.kind, Gathered::Sessions(_));
        let merged = match done.kind {
            Gathered::Sessions(params) => {
                let parts = self.known_for_down(params.as_ref(), done.parts);
                self.merged(parts)
            }
            Gathered::Agents => {
                let parts = self.last_known_agents(done.parts);
                self.union(parts, "agents", names::prefix_agents)
            }
            Gathered::Accounts => self.union(done.parts, "accounts", names::prefix_accounts),
            Gathered::Initialize { accepted, uniji } => {
                self.tells_backends = uniji;
                Ok(self.handshake(accepted, done.parts, uniji))
            }
            Gathered::Subscribe(topic) => self.subscribed(&topic, done.parts),
        };
        let answer = match (merged, topic) {
            (Ok(mut result), Some(topic)) => {
                let seq = self.sequencer.snapshot(topic);
                if done_list {
                    set_list_meta(&mut result, "seq", seq.into());
                } else {
                    result["seq"] = seq.into();
                }
                Envelope::result(done.client, result)
            }
            (Ok(result), None) => Envelope::result(done.client, result),
            (Err(error), _) => Envelope::error(done.client, error),
        };
        if !self.tell_client(&answer).await {
            return false;
        }
        let waited = topic.map(|topic| self.sequencer.release(topic));
        for (server, event) in waited.into_iter().flatten() {
            if self.taken_over(server, &event) {
                continue;
            }
            if !self.tell_client(&event).await {
                return false;
            }
        }
        true
    }

    /// A deletion that waited on a snapshot, of a session another server has listed since:
    /// sent on, it would remove that server's row.
    fn taken_over(&self, server: usize, event: &Envelope) -> bool {
        let Envelope::Notification {
            method,
            params: Some(params),
        } = event
        else {
            return false;
        };
        method == notification::SESSION_DELETED
            && params
                .get("sessionId")
                .and_then(Value::as_str)
                .and_then(|session| self.routes.get(session))
                .is_some_and(|held| *held != server)
    }

    /// Subscribed only when every server still connected that advertises `topic` accepted, with
    /// the first refusal.
    fn subscribed(&self, topic: &str, parts: Vec<Part>) -> Result<Value, RpcError> {
        let mut accepted = None;
        let mut refused = None;
        for (server, part) in parts.into_iter().enumerate() {
            match part {
                Part::Answered(answer) => {
                    accepted.get_or_insert(answer);
                }
                Part::Failed(error) if self.servers[server].is_open() => {
                    if self.servers[server].publishes(topic) {
                        return Err(error);
                    }
                    refused.get_or_insert(error);
                }
                Part::Failed(_) | Part::Absent | Part::Waiting => {}
            }
        }
        accepted.ok_or_else(|| {
            refused.unwrap_or_else(|| {
                RpcError::new(
                    error_code::INTERNAL_ERROR,
                    "no server accepted the subscription",
                )
            })
        })
    }

    /// Every server's `member`, the core's first and as it sent them, the relayed servers'
    /// renamed by `prefix`; the rest of the answer is the first server's that answered. Failed
    /// only when every server failed, with the first server's error.
    fn union(
        &self,
        parts: Vec<Part>,
        member: &str,
        prefix: fn(&BackendId, &mut Value),
    ) -> Result<Value, RpcError> {
        let mut merged: Option<Value> = None;
        let mut items = Vec::new();
        let mut first_error = None;
        for (server, part) in parts.into_iter().enumerate() {
            let mut answer = match part {
                Part::Answered(answer) => answer,
                Part::Failed(error) => {
                    first_error.get_or_insert(error);
                    continue;
                }
                Part::Absent | Part::Waiting => continue,
            };
            let mut held = answer.get_mut(member).map(Value::take).unwrap_or_default();
            if let Some(relayed) = self.relayed_id(server) {
                prefix(&relayed, &mut held);
            }
            if let Value::Array(held) = held {
                items.extend(held);
            }
            merged.get_or_insert(answer);
        }
        let mut merged = match (merged, first_error) {
            (Some(merged), _) => merged,
            (None, Some(error)) => return Err(error),
            (None, None) => json!({}),
        };
        merged[member] = Value::Array(items);
        Ok(merged)
    }

    /// The core's handshake, its backends followed by every relayed server, and its agents by
    /// those of each one that answered, or last known of one that is down.
    fn handshake(&mut self, mut accepted: Value, parts: Vec<Part>, uniji: bool) -> Value {
        self.servers[CORE_INDEX].topics = Some(capabilities::topics(&accepted["capabilities"]));
        let mut agents = Vec::new();
        self.default_server = CORE_INDEX;
        let mut defaulted = agents_of(&mut accepted).is_some_and(|own| offers_one(own));
        let mut served = Vec::new();
        for (server, part) in parts.into_iter().enumerate() {
            let Some(relayed) = self.relayed_id(server) else {
                continue;
            };
            let answered = match part {
                Part::Answered(mut answer) => {
                    served.push(answer["capabilities"].take());
                    true
                }
                _ => false,
            };
            let known = self.servers[server].agents.clone();
            let mut held = match known {
                Some(agents) if self.is_down(server) => unavailable(agents),
                Some(agents) if answered => agents,
                _ => continue,
            };
            if !defaulted && offers_one(&held) {
                self.default_server = server;
                defaulted = true;
            }
            names::prefix_agents(&relayed, &mut held);
            if let Value::Array(held) = held {
                agents.extend(held);
            }
        }
        if let Some(capabilities) = accepted.get_mut("capabilities") {
            if uniji {
                capabilities::join(capabilities, &served);
            } else {
                capabilities::meet(capabilities, &served);
            }
        }
        let relayed = self
            .servers
            .iter()
            .filter_map(|server| server.backend.as_ref())
            .map(RelayedBackend::advertised);
        let backends = &mut accepted["capabilities"]["_meta"][key::BACKENDS];
        match backends.as_array_mut() {
            Some(own) => own.extend(relayed),
            None => *backends = relayed.collect(),
        }
        if agents.is_empty() {
            return accepted;
        }
        match agents_of(&mut accepted).and_then(Value::as_array_mut) {
            Some(own) => own.extend(agents),
            None => accepted["capabilities"]["_meta"][key::AGENTS] = Value::Array(agents),
        }
        accepted
    }

    /// Answers for each server whose link is down with the rows it last made known, through
    /// the list's filters. Its part reads as partial, as does a part from a server whose link
    /// closed since it answered: both are last known.
    fn known_for_down(&self, params: Option<&Value>, parts: Vec<Part>) -> Vec<Part> {
        parts
            .into_iter()
            .enumerate()
            .map(|(server, part)| {
                if server == CORE_INDEX
                    || (self.servers[server].is_open() && !self.is_unlive(server))
                {
                    return part;
                }
                let cut_off = !self.servers[server].is_open();
                let rows = match (&part, self.known.get(&server)) {
                    (Part::Answered(answer), _) if cut_off => answer["sessions"].clone(),
                    (_, Some(known)) => Value::Array(known.matching(params)),
                    (Part::Answered(answer), None) => answer["sessions"].clone(),
                    _ => return part,
                };
                Part::Answered(json!({"sessions": rows,
                    "_meta": {key::SESSION_LIST: {"partial": true}}}))
            })
            .collect()
    }

    /// Failed only when every server failed, with the first server's error.
    fn merged(&mut self, parts: Vec<Part>) -> Result<Value, RpcError> {
        let mut merged: Option<Value> = None;
        let mut rows = Vec::new();
        let mut listed = HashSet::new();
        let mut partial = false;
        let mut first_error = None;
        let mut parts: Vec<(usize, Part)> = parts.into_iter().enumerate().collect();
        parts.sort_by_key(|(server, _)| !self.servers[*server].is_open());
        for (server, part) in parts {
            let mut answer = match part {
                Part::Answered(answer) => answer,
                Part::Failed(error) => {
                    partial = true;
                    first_error.get_or_insert(error);
                    continue;
                }
                Part::Absent | Part::Waiting => continue,
            };
            partial |= answer
                .get("_meta")
                .and_then(|meta| meta.get(key::SESSION_LIST))
                .and_then(|list| list.get("partial"))
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let Some(Value::Array(held)) = answer.get_mut("sessions").map(Value::take) else {
                continue;
            };
            for row in held {
                let Some(session) = row.get("sessionId").and_then(Value::as_str) else {
                    continue;
                };
                if listed.contains(session) || !self.claims(server, session) {
                    self.left_out(server, session);
                    continue;
                }
                listed.insert(session.to_string());
                let mut row = row;
                if let Some(relayed) = self.relayed_id(server) {
                    names::prefix_row(&relayed, &mut row);
                }
                rows.push(row);
            }
            if merged.is_none() && answer.get("_meta").is_some_and(Value::is_object) {
                merged = Some(answer);
            }
        }
        if rows.is_empty()
            && merged.is_none()
            && let Some(error) = first_error
        {
            return Err(error);
        }
        let mut merged = merged.unwrap_or_else(|| json!({}));
        merged["sessions"] = Value::Array(rows);
        if partial {
            set_list_meta(&mut merged, "partial", Value::Bool(true));
        }
        Ok(merged)
    }

    /// The id a relayed server's names carry; `None` for the core, whose names stay bare.
    fn relayed_id(&self, server: usize) -> Option<BackendId> {
        (server != CORE_INDEX).then(|| self.servers[server].id.clone())
    }

    fn left_out(&self, server: usize, session: &str) {
        tracing::warn!(
            server = %self.servers[server].id,
            session,
            "left out a session whose id another server already lists"
        );
    }

    /// `None` keeps the notification from the client.
    fn server_notification(
        &mut self,
        server: usize,
        method: &str,
        mut params: Option<Value>,
    ) -> Option<Envelope> {
        let field = |params: &Option<Value>, pointer: &str| {
            params
                .as_ref()
                .and_then(|params| params.pointer(pointer))
                .and_then(Value::as_str)
                .map(str::to_string)
        };
        match method {
            notification::SERVER_STOPPING if server != CORE_INDEX => {
                return self.moved(server, BackendLink::Restarting, None);
            }
            // A relayed server's word on its own link to what it speaks to; it names no other.
            notification::BACKEND_CHANGED if server != CORE_INDEX => {
                let reported = params
                    .and_then(|params| {
                        serde_json::from_value::<BackendChangedNotification>(params).ok()
                    })
                    .map(|changed| changed.backend)?;
                return self.moved(server, reported.link, reported.reason);
            }
            notification::SESSION_CHANGED => {
                let session = field(&params, "/session/sessionId")?;
                if !self.claims(server, &session) {
                    self.left_out(server, &session);
                    return None;
                }
                if server != CORE_INDEX
                    && let Some(row) = params.as_ref().and_then(|params| params.get("session"))
                {
                    self.known.entry(server).or_default().changed(row);
                }
                if let (Some(relayed), Some(row)) = (
                    self.relayed_id(server),
                    params.as_mut().and_then(|params| params.get_mut("session")),
                ) {
                    names::prefix_row(&relayed, row);
                }
            }
            notification::SESSION_DELETED => {
                let session = field(&params, "/sessionId")?;
                if let Some(known) = self.known.get_mut(&server) {
                    known.deleted(&session);
                }
                if !self.claims(server, &session) {
                    self.left_out(server, &session);
                    return None;
                }
                self.routes.remove(&session);
                self.forget_listed(server, &session);
            }
            notification::PERMISSION_REQUESTED => {
                if let Some(asked) = field(&params, "/permissionId") {
                    self.questions.insert(asked, server);
                }
            }
            notification::ELICITATION_REQUESTED => {
                if let Some(asked) = field(&params, "/elicitationId") {
                    self.questions.insert(asked, server);
                }
            }
            notification::ACCOUNT_CHANGED => {
                if let (Some(relayed), Some(account)) = (
                    self.relayed_id(server),
                    params.as_mut().and_then(|params| params.get_mut("account")),
                ) {
                    names::prefix_account(&relayed, account);
                }
            }
            notification::ACCOUNT_REMOVED => {
                if let (Some(relayed), Some(params)) = (self.relayed_id(server), params.as_mut()) {
                    names::prefix_account(&relayed, params);
                }
            }
            CANCEL_REQUEST => {
                let withdrawn = params
                    .as_ref()
                    .and_then(|params| params.get("requestId"))
                    .and_then(|id| serde_json::from_value::<RequestId>(id.clone()).ok())?;
                let asked = self
                    .asked
                    .iter()
                    .find(|(_, held)| **held == (server, withdrawn.clone()))
                    .map(|(asked, _)| *asked)?;
                self.asked.remove(&asked);
                params = Some(json!({ "requestId": asked }));
            }
            _ => {}
        }
        Some(Envelope::Notification {
            method: method.to_string(),
            params,
        })
    }

    /// A deletion overtakes a list part `server` already answered with the session in it.
    fn forget_listed(&mut self, server: usize, session: &str) {
        for gathering in self.gatherings.values_mut() {
            if !matches!(gathering.kind, Gathered::Sessions(_)) {
                continue;
            }
            if let Some(Part::Answered(answer)) = gathering.parts.get_mut(server)
                && let Some(rows) = answer.get_mut("sessions").and_then(Value::as_array_mut)
            {
                rows.retain(|row| row.get("sessionId").and_then(Value::as_str) != Some(session));
            }
        }
    }

    /// Whether `session` is `server`'s, routing it there unless another server still
    /// connected holds it.
    fn claims(&mut self, server: usize, session: &str) -> bool {
        match self.routes.get(session) {
            Some(held) if *held != server && self.servers[*held].is_open() => false,
            Some(held) if *held == server => true,
            _ => {
                self.routes.insert(session.to_string(), server);
                true
            }
        }
    }

    /// Answers what waits on a server whose link closed, withdraws its questions, and sends
    /// it nothing more. The core closing ends the connection unless the client already did.
    async fn closed(&mut self, server: usize, reason: Option<String>) -> bool {
        let name = self.servers[server].id.clone();
        if server == CORE_INDEX && !self.ending {
            tracing::debug!(?reason, "the daemon core closed the connection");
            return false;
        }
        tracing::info!(server = %name, ?reason, "a server's link closed");
        self.servers[server].lines = None;
        let why = reason.unwrap_or_else(|| "the connection closed".to_string());
        // The hub hung up itself on a client that closed its input.
        if !self.ending
            && let Some(changed) = self.moved(server, BackendLink::Down, Some(why))
            && !self.tell_client(&changed).await
        {
            return false;
        }
        let waiting: Vec<_> = self
            .pending
            .keys()
            .filter(|(at, _)| *at == server)
            .copied()
            .collect();
        for key in waiting {
            let Some(pending) = self.pending.remove(&key) else {
                continue;
            };
            let refused = RpcError::new(
                error_code::INTERNAL_ERROR,
                format!("{name} closed the connection"),
            );
            let goes_on = match pending {
                Pending::Forward { client, .. } => {
                    self.forwarded.remove(&client);
                    self.tell_client(&Envelope::error(client, refused)).await
                }
                Pending::Part { gathering } | Pending::Greeting { gathering } => {
                    self.part(gathering, server, Part::Failed(refused)).await
                }
            };
            if !goes_on {
                return false;
            }
        }
        let withdrawn: Vec<i64> = self
            .asked
            .iter()
            .filter(|(_, (at, _))| *at == server)
            .map(|(asked, _)| *asked)
            .collect();
        for asked in withdrawn {
            self.asked.remove(&asked);
            let cancel = Envelope::notification(CANCEL_REQUEST, json!({ "requestId": asked }));
            if !self.tell_client(&cancel).await {
                return false;
            }
        }
        true
    }
}

/// Sets `member` of a list answer's `_meta["sh.uniji/sessionList"]`, making each level an
/// object whatever a server put there.
fn set_list_meta(answer: &mut Value, member: &str, value: Value) {
    if !answer.is_object() {
        *answer = json!({});
    }
    if !answer["_meta"].is_object() {
        answer["_meta"] = json!({});
    }
    if !answer["_meta"][key::SESSION_LIST].is_object() {
        answer["_meta"][key::SESSION_LIST] = json!({});
    }
    answer["_meta"][key::SESSION_LIST][member] = value;
}

fn unavailable(mut agents: Value) -> Value {
    for agent in agents.as_array_mut().into_iter().flatten() {
        if let Some(agent) = agent.as_object_mut() {
            agent.insert("available".to_string(), false.into());
        }
    }
    agents
}

/// Whether any of `agents` can run, so the first of them is the server's default.
fn offers_one(agents: &Value) -> bool {
    agents.as_array().is_some_and(|agents| {
        agents
            .iter()
            .any(|agent| agent.get("available") != Some(&Value::Bool(false)))
    })
}

fn agents_of(handshake: &mut Value) -> Option<&mut Value> {
    handshake
        .get_mut("capabilities")?
        .get_mut("_meta")?
        .get_mut(key::AGENTS)
}

fn declares_capabilities(handshake: &Value) -> bool {
    handshake
        .get("capabilities")
        .is_some_and(|declared| AgentCapabilities::deserialize(declared).is_ok())
}

fn declares_uniji(greeting: &Value) -> bool {
    greeting
        .get("_meta")
        .and_then(|meta| meta.get(key::INITIALIZE))
        .is_some_and(|members| InitializeRequestMeta::deserialize(members).is_ok())
}

/// What the relayed servers are greeted with: the client's handshake, for the client profile
/// only, its Uniji members cut to [`GREETING_MEMBERS`].
fn greeting(params: Option<&Value>) -> Option<Value> {
    let mut greeting = params?.clone();
    if let Some(members) = greeting
        .get_mut("_meta")
        .and_then(|meta| meta.get_mut(key::INITIALIZE))
        .and_then(Value::as_object_mut)
    {
        if members
            .get("profile")
            .is_some_and(|profile| profile != "client")
        {
            return None;
        }
        members.retain(|member, _| GREETING_MEMBERS.contains(&member.as_str()));
    }
    Some(greeting)
}

#[cfg(test)]
mod tests;
