//! One client connection served from the daemon core and every relayed server, frame by
//! frame.
//!
//! Each client connection gets a link of its own to the core and to each relayed server, so
//! a session's activity, a request id and a question stay where the server that owns them
//! already keeps them. The hub forwards each request under an id it mints, to the server
//! whose list holds the request's session, asking every server for its list when none has named
//! it (`hub/lookup.rs`), and answers it under the client's id. What it cannot route by session
//! goes to the core. A server's requests to the client are renumbered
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
//! move of its link is pushed as `_sh.uniji/backend/changed`. A relayed daemon's own servers
//! follow its entry, nested under its id; one that already lists this daemon is refused, since
//! relaying it would loop. A link that closes is
//! `reconnecting` and dialled again on a backoff, sent nothing but the client's handshake until
//! it answers, then handed the client's subscriptions, its sessions active on this connection
//! and its presence; one refused is `down` until the client connects again.
//!
//! The relayed servers are greeted only once the core has accepted a client's handshake, and
//! only for the client profile: a connection the daemon trusts is served by the core alone, and
//! opens no link to them.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio::task::{AbortHandle, JoinSet};

use uniji_config::{Credential, SecretStore, UserBackend};
use uniji_protocol::active;
use uniji_protocol::backend::{BackendChangedNotification, BackendLink};
use uniji_protocol::envelope::{Envelope, RequestId, ResponsePayload, RpcError};
use uniji_protocol::initialize::Implementation;
use uniji_protocol::meta::key;
use uniji_protocol::question::{CANCEL_REQUEST, CREATE_ELICITATION};
use uniji_protocol::{error_code, method, notification};

use crate::backends::{Connectors, Declared, Linking};
use crate::link::{Incoming, LineSink, Link};
use crate::merge::{BackendId, Merge, Reach};
use crate::panicked::caught;
use crate::{Away, Refused};
use activity::{Activity, Asked};
use events::{Ended, Events, From, read};
use frames::{
    agents_of, declares_capabilities, declares_uniji, greeting, is_partial, listed_backends,
    offers_one, set_list_meta, unavailable,
};
use gathering::{Gathered, Gathering, Part};
use known::KnownRows;
use links::RelayedBackend;
use lookup::{Held, Lookups};
use sequence::Sequencer;

mod activity;
mod attention;
mod capabilities;
mod events;
mod frames;
mod gathering;
mod known;
mod links;
mod lookup;
mod names;
mod owed;
mod prompts;
mod routing;
mod sequence;

pub use attention::{Attentions, RowAttention};
pub use names::relayed_row;
pub use prompts::{PersonPrompt, PersonPrompted};
pub use routing::RefuseStart;

/// How long a relayed server has to be reached, and to answer its part of a list.
const WITHIN: Duration = Duration::from_secs(10);

/// How long the relayed servers have to answer the client's handshake: well inside the
/// client's own deadline for it, [`crate::HANDSHAKE_TIMEOUT`].
const GREETED_WITHIN: Duration = Duration::from_secs(5);

/// How long the relayed servers have to answer a connection's first `session/list`: with
/// [`GREETED_WITHIN`], inside the app's 8 s connect attempt, which reads that list. A later
/// list, such as the reread a partial one prompts, waits [`WITHIN`].
const FIRST_LISTED_WITHIN: Duration = Duration::from_secs(2);

/// How many events wait for the hub before a server's or the client's reader waits too.
const QUEUED: usize = 256;

/// How long a translator the daemon starts for a relayed server waits for its backend. The
/// hub answers the client's handshake without a server still opening, and pushes it live
/// once it answers, so this is bounded by no client deadline.
pub const RELAYED_OPEN_WITHIN: Duration = Duration::from_secs(60);

/// The first wait before a lost relayed link is dialled again; each failure doubles it.
const REDIAL_FIRST: Duration = Duration::from_secs(1);

/// The longest wait between two redials, so a server that comes back is found within it.
const REDIAL_CEILING: Duration = Duration::from_secs(30);

/// The servers a daemon relays, opened afresh for each client connection through their
/// kind's connector.
#[derive(Debug)]
pub struct Relays {
    connectors: Arc<Connectors>,
    declared: Vec<Declared>,
    /// Why a declared server is not reached at all, by id.
    unreachable: HashMap<BackendId, String>,
    redial_first: Duration,
    nested_as: Option<String>,
}

impl Relays {
    /// Relays `declared`, in that order, reached through `connectors`.
    pub fn new(connectors: Arc<Connectors>, declared: Vec<Declared>) -> Self {
        Self {
            connectors,
            declared,
            unreachable: HashMap::new(),
            redial_first: REDIAL_FIRST,
            nested_as: None,
        }
    }

    /// Waits `first` before the first redial of a lost link, rather than a second.
    #[must_use]
    pub fn redialling_after(mut self, first: Duration) -> Self {
        self.redial_first = first;
        self
    }

    /// Relays the servers `backends` marks for it, each with the credential `secrets` keeps.
    /// One without a credential its kind needs is listed all the same, down with that reason.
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
                _ if !backend.kind.needs_credential() => Ok(Credential::default()),
                Ok(kept) => kept.remove(&id.0).ok_or_else(|| {
                    format!(
                        "{id} has no credential in the daemon's secrets: run `uniji server add \
                         {id}` on its machine to move or ask for it, then restart the daemon"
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

    /// The relayed servers, in declared order.
    pub fn declared(&self) -> &[Declared] {
        &self.declared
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

    /// Opens a link to `declared` each time the returned function is called, and not before: a
    /// connector may start a process.
    fn opener(&self, declared: &Declared) -> Opener {
        if let Some(reason) = self.unreachable.get(&declared.id) {
            let refused = Refused(reason.clone());
            return Arc::new(move || {
                let refused = refused.clone();
                Box::pin(async move { Err(refused.into()) })
            });
        }
        let connectors = Arc::clone(&self.connectors);
        let declared = declared.clone();
        Arc::new(move || connectors.link(declared.clone()))
    }
}

type Opener = Arc<dyn Fn() -> Linking + Send + Sync>;
type OpenOnce = Box<dyn FnOnce() -> Linking + Send>;

/// How a lost relayed link is made again.
#[derive(Clone)]
struct Reopen(Opener);

impl std::fmt::Debug for Reopen {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Reopen")
    }
}

/// Serves `client` from `core` and every server `relays` names, until the core closes or the
/// client does and every request it sent is answered. A `session/new` bound for a relayed
/// server is sent there when `refuse_start` returns `None`, else answered with the error it returns.
/// `person_prompted` is told of each prompt a person sends a relayed server, and of its acceptance.
/// `attentions` holds what those servers' agents ask of a person, and takes its dismissal.
pub async fn serve(
    client: Box<dyn Link>,
    core: Box<dyn Link>,
    relays: &Relays,
    refuse_start: RefuseStart,
    person_prompted: PersonPrompted,
    attentions: Arc<dyn Attentions>,
) {
    let mut moved = attentions.changes();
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
        let opener = relays.opener(declared);
        let mut server = Server::open(
            declared.id.clone(),
            Some(RelayedBackend::new(declared).nesting(relays.nested_as.as_ref())),
            once(&opener),
            index + 1,
            &events,
            &mut tasks,
        );
        server.reopen = Some(Reopen(opener));
        servers.push(server);
    }

    let mut hub = Hub::new(
        to_client,
        servers,
        events,
        tasks,
        refuse_start,
        person_prompted,
        attentions,
    );
    hub.redial_first = relays.redial_first;
    loop {
        let (from, arrived) = tokio::select! {
            Some(event) = incoming.recv() => event,
            Some((server, session)) = moved.recv() => {
                if hub.attention_changed(&server, &session).await {
                    continue;
                }
                break;
            }
            else => break,
        };
        let goes_on = match (from, arrived) {
            (From::Client, Incoming::Line(line)) => hub.client_line(&line).await,
            (From::Client, _) => hub.client_closed(),
            (From::Server(index), Incoming::Line(line)) => hub.server_line(index, &line).await,
            (From::Server(index), Incoming::Closed { reason }) => {
                hub.closed(index, reason, Ended::Lost).await
            }
            (From::Server(index), Incoming::Refused { reason }) => {
                hub.closed(index, Some(reason), Ended::Refused).await
            }
            (From::Away { server, closed }, Incoming::Closed { reason }) => {
                hub.closed(server, reason, Ended::Away { closed }).await
            }
            (From::Away { .. }, _) => true,
            (From::Deadline(gathering), _) => hub.deadline(gathering).await,
            (From::Lookup(number), _) => hub.lookup_deadline(number).await,
            (From::Redial(index), _) => hub.redial(index),
            (From::Drain, _) => false,
        };
        if !goes_on || hub.drained() {
            break;
        }
    }
    hub.unanswered_prompts(|_| true);
    hub.tasks.abort_all();
}

const CORE: &str = "core";
const CORE_INDEX: usize = 0;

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
    /// What reads and writes the link, which ends it when aborted.
    link_task: Option<AbortHandle>,
    /// `None` for the core.
    reopen: Option<Reopen>,
    /// It answers a dismissal of the requests it raises itself.
    dismisses: bool,
    /// The redials since the link was last live.
    redials: u32,
    /// Dialled again and not greeted yet: it is sent nothing but its handshake.
    greeting_back: bool,
}

fn once(opener: &Opener) -> OpenOnce {
    let opener = Arc::clone(opener);
    Box::new(move || opener())
}

impl Server {
    fn open(
        id: BackendId,
        backend: Option<RelayedBackend>,
        opener: OpenOnce,
        index: usize,
        events: &Events,
        tasks: &mut JoinSet<()>,
    ) -> Self {
        let (lines, link_task) = Self::connect(id.clone(), opener, index, events, tasks);
        Self {
            id,
            backend,
            agents: None,
            topics: None,
            lines: Some(lines),
            link_task: Some(link_task),
            reopen: None,
            dismisses: false,
            redials: 0,
            greeting_back: false,
        }
    }

    /// The link is made when the first line is sent, and lines wait for it. Once the hub stops sending, the link's
    /// sending end closes and its replies are still read.
    fn connect(
        named: BackendId,
        opener: OpenOnce,
        index: usize,
        events: &Events,
        tasks: &mut JoinSet<()>,
    ) -> (mpsc::UnboundedSender<String>, AbortHandle) {
        let (lines, outgoing) = mpsc::unbounded_channel::<String>();
        let events = events.clone();
        let link_task = tasks.spawn(async move {
            let linked = Self::link(&named, opener, index, outgoing, &events);
            if let Err(reason) = caught(linked).await {
                tracing::warn!(server = %named, "{reason}");
                let closed = Incoming::Closed {
                    reason: Some(reason),
                };
                let _ = events.send((From::Server(index), closed)).await;
            }
        });
        (lines, link_task)
    }

    async fn link(
        named: &BackendId,
        opener: OpenOnce,
        index: usize,
        mut outgoing: mpsc::UnboundedReceiver<String>,
        events: &Events,
    ) {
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
                if let Some(&Away { closed, .. }) = Away::within(&error) {
                    let away = From::Away {
                        server: index,
                        closed,
                    };
                    let reason = Some(format!("{error:#}"));
                    let _ = events.send((away, Incoming::Closed { reason })).await;
                    return;
                }
                tracing::warn!(server = %named, "could not reach a relayed server: {error:#}");
                let reason = format!("{error:#}");
                let ended = if Refused::within(&error) {
                    (From::Server(index), Incoming::Refused { reason })
                } else {
                    closed(reason)
                };
                let _ = events.send(ended).await;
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
    }

    fn send(&self, envelope: &Envelope) -> bool {
        serde_json::to_string(envelope).is_ok_and(|line| self.send_line(line))
    }

    fn send_line(&self, line: String) -> bool {
        !self.greeting_back
            && self
                .lines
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
    /// A client's request. `greets` holds the handshake the relayed servers get once the core
    /// accepts the client.
    Forward {
        client: RequestId,
        asked: Option<Box<Asked>>,
        greets: Option<Value>,
        /// The session it names.
        session: Option<String>,
        /// It is a prompt a person sent to a relayed server.
        person_prompts: bool,
    },
    /// A list read to find which server holds a session.
    Lookup(u64),
    Part {
        gathering: u64,
    },
    /// A relayed server's handshake, whose answer says the server is reached even past its
    /// gathering's deadline.
    Greeting {
        gathering: u64,
    },
    /// A redialled server's handshake, which no client request waits on.
    Regreeting,
    /// A subscription or resume made again on a redialled link, whose answer the client
    /// already had, with the session a resume names.
    Restored(Option<String>),
}

impl Pending {
    /// Whether the client waits on its answer.
    fn awaited(&self) -> bool {
        matches!(self, Self::Forward { .. } | Self::Part { .. })
    }
}

/// Where the client's handshake with the relayed servers stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Greeted {
    No,
    /// No other request has followed, so the client may send the handshake again.
    Repeatable,
    Settled,
}

struct Hub {
    refuse_start: RefuseStart,
    person_prompted: PersonPrompted,
    attentions: Arc<dyn Attentions>,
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
    lookups: Lookups,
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
    /// A `session/list` was gathered on this connection.
    listed: bool,
    greeted: Greeted,
    /// What the relayed servers were greeted with, for one dialled again.
    greeting: Option<Value>,
    /// The topics the client subscribed to, with its params, for a server dialled again.
    subscriptions: Vec<(String, Option<Value>)>,
    /// The client's last presence, for a server dialled again.
    presence: Option<Envelope>,
    /// The sessions active on this connection, for a server dialled again.
    activity: Activity,
    redial_first: Duration,
    /// The client holds the backends its handshake listed, and is told when one changes.
    tells_backends: bool,
    /// The core's own `id` in `sh.uniji/backends`, by which a list names the core's part partial.
    own_backend: Option<String>,
    /// The client closed its input: the hub ends once what it sent is answered.
    ending: bool,
}

impl Hub {
    fn new(
        to_client: Box<dyn LineSink>,
        servers: Vec<Server>,
        events: Events,
        tasks: JoinSet<()>,
        refuse_start: RefuseStart,
        person_prompted: PersonPrompted,
        attentions: Arc<dyn Attentions>,
    ) -> Self {
        Self {
            refuse_start,
            person_prompted,
            attentions,
            to_client,
            servers,
            events,
            tasks,
            next_id: 1,
            pending: HashMap::new(),
            forwarded: HashMap::new(),
            asked: HashMap::new(),
            routes: HashMap::new(),
            lookups: Lookups::default(),
            questions: HashMap::new(),
            default_server: CORE_INDEX,
            sequencer: Sequencer::default(),
            known: HashMap::new(),
            next_gathering: 1,
            gatherings: HashMap::new(),
            listed: false,
            greeted: Greeted::No,
            greeting: None,
            subscriptions: Vec::new(),
            presence: None,
            activity: Activity::default(),
            redial_first: REDIAL_FIRST,
            tells_backends: false,
            own_backend: None,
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
        if self.lookups.is_empty() {
            self.hang_up();
        }
        true
    }

    /// Sends the servers nothing more, and waits a while for what they still owe.
    fn hang_up(&mut self) {
        self.after(WITHIN, From::Drain);
        for server in &mut self.servers {
            server.lines = None;
        }
    }

    fn drained(&self) -> bool {
        self.ending
            && self.lookups.is_empty()
            && self.gatherings.is_empty()
            && self.pending.values().all(|pending| !pending.awaited())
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
                if method == CANCEL_REQUEST
                    && let Some(id) = withdrawn_id(params.as_ref())
                    && self.lookups.withdraw(&id)
                {
                    return self.withdrawn(id).await;
                }
                if method == notification::CANCEL
                    && let Some(session) = active::named(params.as_ref().unwrap_or(&Value::Null))
                    && self.lookups.is_running(session)
                {
                    let session = session.to_string();
                    return self
                        .hold(session, Held::Notification { method, params })
                        .await;
                }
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

    async fn client_request(&mut self, id: RequestId, method: &str, params: Option<Value>) -> bool {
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
        if let Some(Gathered::Subscribe(topic)) = &gathered
            && !self.subscriptions.iter().any(|(held, _)| held == topic)
        {
            self.subscriptions.push((topic.clone(), params.clone()));
        }
        if let Some(kind) = gathered {
            self.gather(id, kind, method, params.as_ref());
            return true;
        }
        if let Some(session) = self.unplaced(method, params.as_ref()) {
            let method = method.to_string();
            return self
                .hold(session, Held::Request { id, method, params })
                .await;
        }
        self.forward(id, method, params).await
    }

    /// Sends a request to the one server it is for.
    async fn forward(&mut self, id: RequestId, method: &str, mut params: Option<Value>) -> bool {
        let greets = (method == method::INITIALIZE && self.servers.len() > 1)
            .then(|| greeting(params.as_ref()))
            .flatten();
        let server = match self.route_by_agent(method, &mut params) {
            Some(server) => server,
            None => self.route(method, params.as_ref()),
        };
        if method == method::NEW_SESSION
            && let Some(refused) = self.refused_start(server, params.as_ref())
        {
            return self.tell_client(&Envelope::error(id, refused)).await;
        }
        if method == method::NEW_SESSION {
            self.drop_foreign_parent(server, params.as_mut());
        }
        if method == method::DISMISS_ATTENTION
            && let Some(answered) = self.dismissed_here(server, params.as_ref())
        {
            let answer = match answered {
                Ok(result) => Envelope::result(id, result),
                Err(refused) => Envelope::error(id, refused),
            };
            return self.tell_client(&answer).await;
        }
        let session = routing::session_of(method, params.as_ref()).map(str::to_string);
        let person_prompts =
            self.person_prompts(server, method, params.as_ref(), session.as_deref());
        if let (true, Some(session)) = (person_prompts, &session) {
            self.unarchive_owed(server, session);
        }
        let pending = Pending::Forward {
            client: id.clone(),
            asked: Asked::of(method, params.as_ref()).map(Box::new),
            greets,
            session,
            person_prompts,
        };
        if let Some(sent) = self.request(server, method, params, pending) {
            self.forwarded.entry(id).or_default().push((server, sent));
            return true;
        }
        let refused = self.servers[server].not_connected();
        self.tell_client(&Envelope::error(id, refused)).await
    }

    fn client_notification(&mut self, method: &str, params: Option<Value>) {
        if method == CANCEL_REQUEST {
            let withdrawn = withdrawn_id(params.as_ref())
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
            self.presence = Some(envelope);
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
        let within = match kind {
            Gathered::Sessions(_) if !self.listed => FIRST_LISTED_WITHIN,
            _ => WITHIN,
        };
        if matches!(kind, Gathered::Sessions(_)) {
            self.listed = true;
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
        self.after(within, From::Deadline(gathering));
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
                self.pass_on(server, &method, params).await
            }
            _ => true,
        }
    }

    /// Sends the client a server's notification as it reads it, once no snapshot is in the way.
    async fn pass_on(&mut self, server: usize, method: &str, params: Option<Value>) -> bool {
        let Some(envelope) = self.server_notification(server, method, params) else {
            return true;
        };
        match self.sequencer.arrived(server, envelope) {
            Ok(Some(envelope)) => self.tell_client(&envelope).await,
            Ok(None) => true,
            Err(sequence::Overflow) => {
                tracing::warn!("closing a client connection: too many events waited on a snapshot");
                false
            }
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
                asked,
                greets,
                session,
                person_prompts,
            } => {
                if let (true, Some(session), ResponsePayload::Result(_)) =
                    (person_prompts, &session, &payload)
                {
                    (self.person_prompted)(session, PersonPrompt::Taken);
                }
                if let (Some(session), ResponsePayload::Error(refused)) = (&session, &payload)
                    && refused.code == error_code::RESOURCE_NOT_FOUND
                {
                    self.lookups.refused(session);
                }
                if let Some(waiting) = self.forwarded.get_mut(&client) {
                    waiting.retain(|sent| *sent != (server, id));
                    if waiting.is_empty() {
                        self.forwarded.remove(&client);
                    }
                }
                self.forward_answered(server, client, asked, greets, payload)
                    .await
            }
            Pending::Lookup(number) => self.lookup_answered(number, server, payload).await,
            Pending::Part { gathering } => {
                let Some(kind) = self.gatherings.get(&gathering).map(|held| &held.kind) else {
                    return true;
                };
                let part = match payload {
                    ResponsePayload::Result(result) if kind.accepts(&result) => {
                        if let Gathered::Sessions(params) = kind {
                            let params = params.clone();
                            self.keep_listed(server, params.as_ref(), &result);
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
                let (part, _) = self.greeted_by(server, payload);
                if !self.tell_greeted(server, &part).await {
                    return false;
                }
                self.part(gathering, server, part).await
            }
            Pending::Regreeting => {
                self.servers[server].greeting_back = false;
                let (part, moved) = self.greeted_by(server, payload);
                if matches!(part, Part::Answered(_)) {
                    self.servers[server].redials = 0;
                    self.restore(server);
                }
                if !self.tell_greeted(server, &part).await {
                    return false;
                }
                for changed in moved {
                    if self.tells_backends && !self.tell_client(&changed).await {
                        return false;
                    }
                }
                true
            }
            Pending::Restored(resumed) => {
                self.restored(server, resumed, &payload);
                true
            }
        }
    }

    /// Keeps what a forwarded request's answer says of its session and questions, and passes it
    /// on to the client, or greets the relayed servers with an accepted handshake.
    async fn forward_answered(
        &mut self,
        server: usize,
        client: RequestId,
        asked: Option<Box<Asked>>,
        greets: Option<Value>,
        payload: ResponsePayload,
    ) -> bool {
        let result = match &payload {
            ResponsePayload::Result(result) => Some(result),
            _ => None,
        };
        if let Some(asked) = asked {
            if let Some(made) = result.and_then(|result| asked.made(result)) {
                self.claims(server, made);
            }
            self.activity.settle(*asked, result);
        }
        if let Some(result) = result {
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

    /// A relayed server's answer to its handshake, learning what it advertises from one that
    /// greets, with a change for each server behind it that moved. One that lists this
    /// daemon among its servers is refused and its link ended, since relaying it would loop.
    fn greeted_by(&mut self, server: usize, payload: ResponsePayload) -> (Part, Vec<Envelope>) {
        match payload {
            ResponsePayload::Result(mut result) if declares_capabilities(&result) => {
                let listed = listed_backends(&result);
                if let Some(own) = &self.own_backend
                    && let Some(backend) = &self.servers[server].backend
                    && backend.reaches_hub(&listed, own)
                {
                    let refused = RpcError::new(
                        error_code::INTERNAL_ERROR,
                        format!(
                            "{} already reaches this daemon ({own}), so relaying it would loop",
                            self.servers[server].id
                        ),
                    );
                    self.end_link(server);
                    return (Part::Failed(refused), Vec::new());
                }
                self.known.entry(server).or_default().greeted(&result);
                let answered = &mut self.servers[server];
                answered.dismisses = attention::serves_dismissal(&result["capabilities"]);
                attention::declare_dismissal(&mut result["capabilities"]);
                let moved = answered
                    .backend
                    .as_mut()
                    .map(|backend| backend.listed(&listed))
                    .unwrap_or_default();
                answered.agents = agents_of(&mut result).cloned();
                answered.topics = Some(capabilities::topics(&result["capabilities"]));
                if let Some(backend) = &mut answered.backend
                    && let Some(served) = capabilities::relayed(&result["capabilities"])
                {
                    backend.serves(served);
                }
                (Part::Answered(result), moved)
            }
            ResponsePayload::Error(error) => (Part::Failed(error), Vec::new()),
            _ => (
                Part::Failed(RpcError::new(
                    error_code::INTERNAL_ERROR,
                    format!("{} answered with no capabilities", self.servers[server].id),
                )),
                Vec::new(),
            ),
        }
    }

    /// Ends a relayed server's link for good: it is sent nothing and not dialled again.
    fn end_link(&mut self, server: usize) {
        let ended = &mut self.servers[server];
        ended.lines = None;
        ended.reopen = None;
        if let Some(link_task) = ended.link_task.take() {
            link_task.abort();
        }
    }

    /// Moves a greeted server live, or down with its refusal, and tells the client.
    async fn tell_greeted(&mut self, server: usize, part: &Part) -> bool {
        let moved = match part {
            Part::Failed(refused) => {
                self.moved(server, BackendLink::Down, Some(refused.message.clone()))
            }
            _ => self.moved(server, BackendLink::Live, None),
        };
        match moved {
            Some(changed) => self.tell_client(&changed).await,
            None => true,
        }
    }

    /// Hands a redialled server what the client held on the lost link: each topic it
    /// subscribed to that the server publishes, each of the server's sessions active on this
    /// connection, and its presence.
    fn restore(&mut self, server: usize) {
        let topics: Vec<_> = self
            .subscriptions
            .iter()
            .filter(|(topic, _)| self.servers[server].publishes(topic))
            .cloned()
            .collect();
        for (_, params) in topics {
            self.request(server, method::SUBSCRIBE, params, Pending::Restored(None));
        }
        let resumed: Vec<_> = self
            .activity
            .resumes()
            .filter(|(session, _)| self.routes.get(*session) == Some(&server))
            .map(|(session, _)| session.clone())
            .collect();
        for session in resumed {
            self.resume_again(server, &session);
        }
        if let Some(presence) = &self.presence {
            self.servers[server].send(presence);
        }
    }

    /// Dials a lost relayed server again and greets it as the client was greeted.
    fn redial(&mut self, server: usize) -> bool {
        let Some(reopen) = self.servers[server].reopen.as_ref() else {
            return true;
        };
        if self.ending || self.servers[server].is_open() {
            return true;
        }
        let Some(greeting) = self.greeting.clone() else {
            return true;
        };
        let opener = once(&reopen.0);
        let named = self.servers[server].id.clone();
        let attempt = self.servers[server].redials;
        tracing::info!(server = %named, attempt, "redialling a relayed server");
        let (lines, link_task) =
            Server::connect(named, opener, server, &self.events, &mut self.tasks);
        self.servers[server].lines = Some(lines);
        self.servers[server].link_task = Some(link_task);
        self.request(
            server,
            method::INITIALIZE,
            Some(greeting),
            Pending::Regreeting,
        );
        self.servers[server].greeting_back = true;
        true
    }

    /// How long to wait before the `attempt`th redial in a row.
    fn redial_wait(&self, attempt: u32) -> Duration {
        let doublings = attempt.saturating_sub(1).min(16);
        self.redial_first
            .saturating_mul(1 << doublings)
            .min(REDIAL_CEILING.max(self.redial_first))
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

    fn went_away(&mut self, server: usize, reason: String) -> Option<Envelope> {
        let backend = self.servers[server].backend.as_mut()?;
        let changed = backend.went_away(reason);
        (changed && self.tells_backends).then(|| backend.changed())
    }

    /// A relayed server whose link is not live, however it is told: its rows are last known.
    fn is_unlive(&self, server: usize) -> bool {
        self.servers[server]
            .backend
            .as_ref()
            .is_some_and(|backend| !backend.is_live())
    }

    /// A relayed server down, or whose link is lost while it is dialled again: none of its
    /// agents can run.
    fn is_cut_off(&self, server: usize) -> bool {
        !self.servers[server].is_open()
            || self.servers[server].greeting_back
            || self.servers[server]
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
                    Some(agents) if self.is_cut_off(server) => {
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
        self.own_backend = listed_backends(&accepted)
            .into_iter()
            .next()
            .map(|own| own.id);
        self.greeted = Greeted::Repeatable;
        self.greeting = Some(greeting.clone());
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
                self.union(parts, "agents", |server, relayed, agents| {
                    names::prefix_agents(
                        relayed,
                        |theirs| self.agent_backend(server, theirs),
                        agents,
                    );
                })
            }
            Gathered::Accounts => self.union(done.parts, "accounts", |_, relayed, accounts| {
                names::prefix_accounts(relayed, accounts);
            }),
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
        prefix: impl Fn(usize, &BackendId, &mut Value),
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
                prefix(server, &relayed, &mut held);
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
        let relayed: Vec<Value> = self
            .servers
            .iter_mut()
            .filter_map(|server| server.backend.as_mut())
            .flat_map(RelayedBackend::tell)
            .collect();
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
                Some(agents) if self.is_cut_off(server) => unavailable(agents),
                Some(agents) if answered => agents,
                _ => continue,
            };
            if !defaulted && offers_one(&held) {
                self.default_server = server;
                defaulted = true;
            }
            names::prefix_agents(
                &relayed,
                |theirs| self.agent_backend(server, theirs),
                &mut held,
            );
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
        let backends = &mut accepted["capabilities"]["_meta"][key::BACKENDS];
        match backends.as_array_mut() {
            Some(own) => own.extend(relayed),
            None => *backends = Value::Array(relayed),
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

    /// Keeps a live relayed server's list answer as the rows it last made known.
    fn keep_listed(&mut self, server: usize, params: Option<&Value>, listed: &Value) {
        if server != CORE_INDEX && !self.is_unlive(server) {
            let known = self.known.entry(server).or_default();
            known.listed(params, listed);
        }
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
        let mut partial_backends = Some(Vec::new());
        let mut first_error = None;
        let mut answered = false;
        let mut parts: Vec<(usize, Part)> = parts.into_iter().enumerate().collect();
        parts.sort_by_key(|(server, _)| !self.servers[*server].is_open());
        for (server, part) in parts {
            let mut answer = match part {
                Part::Answered(answer) => answer,
                Part::Failed(error) => {
                    partial = true;
                    self.name_partial(server, &mut partial_backends);
                    first_error.get_or_insert(error);
                    continue;
                }
                Part::Absent | Part::Waiting => continue,
            };
            if is_partial(&answer) {
                partial = true;
                self.name_partial(server, &mut partial_backends);
            }
            let Some(Value::Array(held)) = answer.get_mut("sessions").map(Value::take) else {
                continue;
            };
            answered = true;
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
                    self.mark_row(&relayed, &mut row);
                }
                rows.push(row);
            }
            if merged.is_none() && answer.get("_meta").is_some_and(Value::is_object) {
                merged = Some(answer);
            }
        }
        if !answered && let Some(error) = first_error {
            return Err(error);
        }
        let mut merged = merged.unwrap_or_else(|| json!({}));
        merged["sessions"] = Value::Array(rows);
        if partial {
            set_list_meta(&mut merged, "partial", Value::Bool(true));
            if let Some(named) = partial_backends {
                set_list_meta(&mut merged, "partialBackends", named.into());
            }
        }
        Ok(merged)
    }

    /// Names `server`'s part partial; `None` when the core's own `id` is unknown.
    fn name_partial(&self, server: usize, named: &mut Option<Vec<String>>) {
        let id = self.relayed_id(server).map(|relayed| relayed.to_string());
        let id = id.or_else(|| self.own_backend.clone());
        match (id, named.as_mut()) {
            (Some(id), Some(held)) if !held.contains(&id) => held.push(id),
            (None, _) => *named = None,
            _ => {}
        }
    }

    /// The `backend` a relayed server's agent on `theirs` reads.
    fn agent_backend(&self, server: usize, theirs: Option<&str>) -> String {
        match &self.servers[server].backend {
            Some(backend) => backend.backend_of(theirs),
            None => self.servers[server].id.0.clone(),
        }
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
            // One server's part of the list, which a client would take for the whole of it.
            notification::AGENTS_CHANGED => return None,
            notification::SERVER_STOPPING if server != CORE_INDEX => {
                return self.moved(server, BackendLink::Restarting, None);
            }
            // A relayed server's word on its own link to what it speaks to, or on a server
            // behind it, which a relayed daemon lists.
            notification::BACKEND_CHANGED if server != CORE_INDEX => {
                let reported = params
                    .and_then(|params| {
                        serde_json::from_value::<BackendChangedNotification>(params).ok()
                    })
                    .map(|changed| changed.backend)?;
                let backend = self.servers[server].backend.as_mut()?;
                if !backend.is_own(&reported.id) {
                    let changed = backend.moved_behind(&reported);
                    return changed.filter(|_| self.tells_backends);
                }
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
                    if !known::is_archived(row) {
                        self.resume_owed(server, &session);
                    }
                }
                if let (Some(relayed), Some(row)) = (
                    self.relayed_id(server),
                    params.as_mut().and_then(|params| params.get_mut("session")),
                ) {
                    names::prefix_row(&relayed, row);
                    self.mark_row(&relayed, row);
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
                self.activity.end(&session);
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
                let withdrawn = withdrawn_id(params.as_ref())?;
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
    /// it nothing more until it is dialled again. The core closing ends the connection unless
    /// the client already did.
    async fn closed(&mut self, server: usize, reason: Option<String>, ended: Ended) -> bool {
        let name = self.servers[server].id.clone();
        if server == CORE_INDEX && !self.ending {
            tracing::debug!(?reason, "the daemon core closed the connection");
            return false;
        }
        tracing::info!(server = %name, ?reason, ?ended, "a server's link closed");
        self.servers[server].lines = None;
        self.servers[server].greeting_back = false;
        let why = reason.unwrap_or_else(|| "the connection closed".to_string());
        let redials = ended != Ended::Refused
            && self.servers[server].reopen.is_some()
            && self.greeting.is_some();
        // The hub hung up itself on a client that closed its input.
        if self.ending {
            self.unanswered_prompts(|at| at == server);
        } else {
            if redials {
                let attempt = self.servers[server].redials + 1;
                self.servers[server].redials = attempt;
                self.after(self.redial_wait(attempt), From::Redial(server));
            }
            let changed = match ended {
                Ended::Away { closed: true } if redials => self.went_away(server, why),
                Ended::Lost if redials => self.moved(server, BackendLink::Reconnecting, Some(why)),
                _ => self.moved(server, BackendLink::Down, Some(why)),
            };
            if let Some(changed) = changed
                && !self.tell_client(&changed).await
            {
                return false;
            }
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
                Pending::Lookup(number) => self.lookup_heard(number, server, false).await,
                Pending::Part { gathering } | Pending::Greeting { gathering } => {
                    self.part(gathering, server, Part::Failed(refused)).await
                }
                Pending::Regreeting | Pending::Restored(_) => true,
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

/// The request a `$/cancel_request` withdraws.
fn withdrawn_id(params: Option<&Value>) -> Option<RequestId> {
    serde_json::from_value(params?.get("requestId")?.clone()).ok()
}

#[cfg(test)]
mod tests;
