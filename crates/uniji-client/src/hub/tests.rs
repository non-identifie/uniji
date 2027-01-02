#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::HashSet;
use std::sync::Mutex;
use std::time::Duration;

use uniji_config::{BackendKind, Credential};

use super::*;
use crate::captured::Captured;
use crate::link::ChannelLink;
use crate::link::LineSource;

const SOON: Duration = Duration::from_secs(5);
const MEMORY: BackendKind = BackendKind::named("memory");

/// A server whose list always fails.
const BROKEN: &str = "broken";

/// Every frame one server received.
type Received = Arc<Mutex<Vec<Value>>>;

/// A server without accounts.
const BARE: &str = "bare";

/// A server still reading its agents' list: every list it answers is partial.
const READING: &str = "reading";

/// Renaming a session to it stops the server: it closes its link and answers nothing.
const STOP: &str = "stop";

/// A server that answers with something other than an object.
const ODD: &str = "odd";

/// A server that lists its sessions without `_meta`, as a foreign one may.
const NO_META: &str = "no-meta";

/// A server whose handshake carries no capabilities.
const EMPTY: &str = "empty";

/// A server that closes its link on a repeated `initialize`.
const ONCE: &str = "once";

/// A server that never answers `initialize`.
const SILENT: &str = "silent";

/// A server that answers `initialize` once [`LATE_BY`] has passed.
const LATE: &str = "late";

/// A server that answers a repeated `initialize` once [`LATE_BY`] has passed.
const LATE_AGAIN: &str = "late-again";

/// Past the hub's own wait for a greeting.
const LATE_BY: Duration = Duration::from_secs(20);

/// A server that answers its first `session/list` once [`SLOW_BY`] has passed.
const SLOW: &str = "slow";

/// A server whose sessions are archived once it is dialled again, until one is unarchived.
const FILED: &str = "filed";

/// Past a connection's first-list wait, inside a later list's.
const SLOW_BY: Duration = Duration::from_secs(5);

/// Past every test's own waits, so a lost link stays lost unless a test redials it.
const NOT_REDIALLED: Duration = Duration::from_secs(24 * 60 * 60);

/// A server that closes its link on `initialize`.
const GONE: &str = "gone";

/// Renaming a session to it announces a stop, names a backend of the server's own, and
/// closes the link.
const RESTART: &str = "restart";

/// Renaming a session to it has the server report its own link to what it speaks to as lost,
/// and keep its link to the hub open.
const UPSTREAM_DOWN: &str = "upstream-down";

/// Renaming a session to it has the server report that link as reached again.
const UPSTREAM_UP: &str = "upstream-up";

/// A server whose one agent cannot run.
const NO_AGENT: &str = "no-agent";

/// A server that refuses to end a session's activity.
const HOLDS_ON: &str = "holds-on";

/// A server that refuses every `session/resume`.
const NO_RESUME: &str = "no-resume";

/// A server that never answers `session/list`.
const SILENT_LIST: &str = "silent-list";

/// A server that never answers `session/prompt`.
const SILENT_PROMPT: &str = "silent-prompt";

/// A server that refuses every `session/prompt`.
const NO_PROMPT: &str = "no-prompt";

/// A server that dismisses the requests it raises itself.
const DISMISSES: &str = "dismisses";

/// A session whose own server says a person is awaited.
const AWAITING: &str = "awaiting";

/// A server that knows no session it is asked to open.
const HOLDS_NONE: &str = "holds-none";

mod attention;
mod daemons;
mod lookup;
mod parents;
mod partial;
mod prompts;
mod redial;
mod shared;

fn sent_to(received: &Received, method: &str) -> usize {
    let frames = received.lock().unwrap();
    frames
        .iter()
        .filter(|frame| frame["method"] == method)
        .count()
}

/// Whether the server closes its link on this request, after what it says first. [`LATE`]'s
/// wait is here too.
async fn hangs_up(
    name: &str,
    frame: &Value,
    received: &Received,
    sink: &mut Box<dyn LineSink>,
) -> bool {
    let method = frame["method"].as_str().unwrap_or_default();
    let again = name == LATE_AGAIN && sent_to(received, method) > 1;
    if method == method::INITIALIZE && (name == LATE || again) {
        tokio::time::sleep(LATE_BY).await;
    }
    if method == method::INITIALIZE {
        return name == GONE || (name == ONCE && sent_to(received, method) > 1);
    }
    if method == method::AUTH_LOGIN {
        let page = json!({"jsonrpc": "2.0", "id": "page-1", "method": "elicitation/create",
            "params": {"requestId": frame["id"]}});
        let unrelated = json!({"jsonrpc": "2.0", "id": "other-1", "method": "_example/ask",
            "params": {"requestId": frame["id"]}});
        for asked in [page, unrelated] {
            sink.send_line(&asked.to_string()).await.unwrap();
        }
    }
    if method != method::SET_TITLE {
        return false;
    }
    let title = &frame["params"]["title"];
    if title == UPSTREAM_DOWN || title == UPSTREAM_UP {
        let mut backend = own_backend(name);
        if title == UPSTREAM_DOWN {
            backend["link"] = json!("reconnecting");
            backend["reason"] = json!("the server stopped");
        }
        let told = json!({"jsonrpc": "2.0", "method": notification::BACKEND_CHANGED,
            "params": {"backend": backend}});
        sink.send_line(&told.to_string()).await.unwrap();
        return false;
    }
    if frame["params"]["title"] == RESTART {
        for told in [
            json!({"jsonrpc": "2.0", "method": notification::BACKEND_CHANGED,
                "params": {"backend": own_backend(name)}}),
            json!({"jsonrpc": "2.0", "method": notification::SERVER_STOPPING, "params": {}}),
        ] {
            sink.send_line(&told.to_string()).await.unwrap();
        }
        return true;
    }
    frame["params"]["title"] == STOP
}

fn refused(name: &str, method: &str, frame: &Value, received: &Received) -> Option<RpcError> {
    let archived = name == FILED
        && sent_to(received, method::INITIALIZE) > 1
        && sent_to(received, method::UNARCHIVE) == 0;
    if archived && method == method::RESUME {
        return Some(RpcError::session_archived("archived"));
    }
    refusal(name, method, frame).map(|(code, message)| RpcError::new(code, message))
}

fn stays_silent(name: &str, method: &str) -> bool {
    matches!(
        (name, method),
        (SILENT, method::INITIALIZE)
            | (SILENT_LIST, method::LIST_SESSIONS)
            | (SILENT_PROMPT, method::PROMPT)
    )
}

fn refusal(name: &str, method: &str, frame: &Value) -> Option<(i64, &'static str)> {
    let of_accounts = frame["params"]["topic"] == "accounts";
    match (name, method) {
        (BROKEN, method::INITIALIZE | method::LIST_SESSIONS | method::LIST_AGENTS) => {
            Some((-32603, "broken"))
        }
        (HOLDS_ON, method::CLOSE | method::ARCHIVE | method::DELETE) => Some((-32603, "busy")),
        (HOLDS_NONE, method::OPEN_SESSION) => Some((-32002, "no such session")),
        (NO_RESUME, method::RESUME) | (NO_PROMPT, method::PROMPT) => Some((-32603, "not now")),
        (BARE, method::LIST_ACCOUNTS) => Some((-32601, "no accounts")),
        (LEAN, method::LIST_AGENTS) => Some((-32601, "no agent list")),
        (BARE | LEAN, method::SUBSCRIBE) if of_accounts => Some((-32602, "no accounts topic")),
        _ => None,
    }
}

/// Lists `sessions`, each on agent `claude` under account `acct`, and runs that one agent
/// and account. It counts each topic from 100 when it is the core and from 5 otherwise,
/// and stamps each event with that count. Subscribed to `accounts`, it reports the
/// account changed and then removed; to anything else, it asks the client `question-1`.
/// Renaming a session reports it changed.
fn server(name: &'static str, sessions: &[&str], received: Received) -> ChannelLink {
    let (hub_side, server_side) = ChannelLink::pair();
    let rows: Vec<Value> = sessions.iter().map(|id| row(id)).collect();
    tokio::spawn(async move {
        let (mut sink, mut source) = Box::new(server_side).split();
        let base = if name == CORE { 100 } else { 5 };
        let (mut listed, mut accounted) = (base, base);
        let mut slowed = false;
        let stamped = |method: &str, mut params: Value, seq: u64, topic: &str| {
            params["_meta"]["sh.uniji/seq"] = json!({"seq": seq, "topic": topic});
            json!({"jsonrpc": "2.0", "method": method, "params": params})
        };
        while let Incoming::Line(line) = source.next_incoming().await {
            let frame: Value = serde_json::from_str(&line).unwrap();
            received.lock().unwrap().push(frame.clone());
            let (Some(id), Some(method)) = (frame.get("id"), frame["method"].as_str()) else {
                continue;
            };
            if stays_silent(name, method) {
                continue;
            }
            if method == method::LIST_SESSIONS && name == SLOW && !slowed {
                slowed = true;
                tokio::time::sleep(SLOW_BY).await;
            }
            if hangs_up(name, &frame, &received, &mut sink).await {
                return;
            }
            if let Some(error) = refused(name, method, &frame, &received) {
                let refused = json!({"jsonrpc": "2.0", "id": id, "error": error});
                sink.send_line(&refused.to_string()).await.unwrap();
                continue;
            }
            let mut told = Vec::new();
            let agents = agents_of(name);
            let answered = |result: Value| json!({"jsonrpc": "2.0", "id": id, "result": result});
            let answer = match method {
                method::INITIALIZE | method::LIST_SESSIONS | method::SUBSCRIBE if name == ODD => {
                    answered(json!(7))
                }
                method::INITIALIZE if name == EMPTY => answered(json!({"protocolVersion": 1})),
                method::INITIALIZE => answered(handshake_of(name, agents)),
                method::SUBSCRIBE if frame["params"]["topic"] == "accounts" => {
                    let reply = answered(json!({"topic": "accounts", "seq": accounted}));
                    accounted += 1;
                    told.push(stamped(
                        notification::ACCOUNT_CHANGED,
                        json!({"account": account()}),
                        accounted,
                        "accounts",
                    ));
                    accounted += 1;
                    told.push(stamped(
                        notification::ACCOUNT_REMOVED,
                        json!({"accountId": "acct"}),
                        accounted,
                        "accounts",
                    ));
                    reply
                }
                method::SUBSCRIBE => {
                    told.push(json!({"jsonrpc": "2.0", "id": "question-1",
                        "method": "session/request_permission", "params": {"from": name}}));
                    answered(json!({"topic": frame["params"]["topic"], "seq": listed}))
                }
                method::LIST_SESSIONS if name == NO_META => answered(json!({"sessions": rows})),
                method::LIST_SESSIONS if name == READING => answered(json!({"sessions": rows,
                    "_meta": {"sh.uniji/sessionList": {"seq": listed, "partial": true}}})),
                method::LIST_SESSIONS => answered(json!({"sessions": rows,
                    "_meta": {"sh.uniji/sessionList": {"seq": listed}}})),
                method::LIST_AGENTS => answered(json!({"agents": agents})),
                method::LIST_ACCOUNTS => {
                    answered(json!({"accounts": [account()], "seq": accounted}))
                }
                method::NEW_SESSION | method::SET_TITLE | method::UNARCHIVE => {
                    let session = frame["params"]["sessionId"]
                        .as_str()
                        .map_or_else(|| format!("{name}-new"), str::to_string);
                    listed += 1;
                    let mut changed = row(&session);
                    changed["title"] = frame["params"]["title"].clone();
                    told.push(stamped(
                        notification::SESSION_CHANGED,
                        json!({"session": changed}),
                        listed,
                        "sessions",
                    ));
                    answered(json!({"sessionId": session}))
                }
                _ => answered(json!({})),
            };
            sink.send_line(&answer.to_string()).await.unwrap();
            for frame in told {
                sink.send_line(&frame.to_string()).await.unwrap();
            }
        }
    });
    hub_side
}

/// A server that serves less than [`rich`]: no accounts, and no agent list.
const LEAN: &str = "lean";

fn rich() -> Value {
    json!({
        "loadSession": true,
        "session": {"delete": {}, "fork": {},
            "_meta": {"sh.uniji/mark": {"marks": ["pinned", "set_aside"]}}},
        "_meta": {
            "sh.uniji/home": "/rich",
            "sh.uniji/upload": {"maxSize": 100},
            "sh.uniji/accounts": {},
            "sh.uniji/subscriptions": {"topics": ["sessions", "accounts"]}
        }
    })
}

fn lean() -> Value {
    json!({
        "loadSession": true,
        "session": {"delete": {}, "_meta": {"sh.uniji/mark": {"marks": ["pinned"]}}},
        "_meta": {
            "sh.uniji/home": "/lean",
            "sh.uniji/upload": {"maxSize": 50},
            "sh.uniji/subscriptions": {"topics": ["sessions"]}
        }
    })
}

fn handshake_of(name: &str, agents: Value) -> Value {
    let mut capabilities = if name == LEAN { lean() } else { rich() };
    if name == DISMISSES {
        capabilities["session"]["_meta"]["sh.uniji/attention"] = json!({});
    }
    capabilities["_meta"]["sh.uniji/agents"] = agents;
    capabilities["_meta"]["sh.uniji/backends"] = json!([own_backend(name)]);
    json!({"protocolVersion": 1, "capabilities": capabilities})
}

/// The entry a server lists itself under, by its name.
fn own_backend(name: &str) -> Value {
    json!({"id": name, "name": name, "kind": "uniji", "link": "live"})
}

fn agents_of(name: &str) -> Value {
    json!([{"name": "claude", "command": "c", "available": name != NO_AGENT, "backend": name}])
}

fn row(id: &str) -> Value {
    let mut row = json!({"sessionId": id, "cwd": "/tmp",
        "_meta": {"sh.uniji/session": {"agent": "claude", "account": "acct"}}});
    if id == AWAITING {
        row["_meta"]["sh.uniji/session"]["needsUser"] = json!("The server asks");
    }
    row
}

fn account() -> Value {
    json!({"accountId": "acct", "agents": ["claude"]})
}

struct Hubbed {
    sink: Box<dyn LineSink>,
    source: Box<dyn LineSource>,
    received: HashMap<&'static str, Received>,
    /// The sessions whose person's prompt the hub told of.
    /// The sessions whose person's prompt was taken.
    prompted: Arc<Mutex<Vec<String>>>,
    sent: Arc<Mutex<Vec<String>>>,
}

impl Hubbed {
    /// A hub in front of `core`, relaying `relayed`, each named with its sessions.
    fn serving(core: &[&str], relayed: &[(&'static str, &'static [&'static str])]) -> Self {
        Self::serving_as(CORE, core, relayed)
    }

    /// [`Self::serving`] with a core that behaves as the server `as_named`; its frames are
    /// still read under [`CORE`].
    fn serving_as(
        as_named: &'static str,
        core: &[&str],
        relayed: &[(&'static str, &'static [&'static str])],
    ) -> Self {
        let mut received = HashMap::new();
        let core_log = Received::default();
        received.insert(CORE, core_log.clone());
        let core = Box::new(server(as_named, core, core_log));
        let mut held = HashMap::new();
        for (name, sessions) in relayed {
            let log = Received::default();
            received.insert(*name, log.clone());
            held.insert((*name).to_string(), (*name, *sessions, log));
        }
        let connectors = Connectors::new().with(MEMORY, move |declared: Declared| {
            let (name, sessions, log) = held[&declared.id.0].clone();
            let link: Box<dyn Link> = Box::new(server(name, sessions, log));
            async move { Ok(link) }
        });
        let names: Vec<&str> = relayed.iter().map(|(name, _)| *name).collect();
        Self::through(core, connectors, &names, received)
    }

    /// A hub in front of `core`, relaying the servers `names` through `connectors`.
    fn through(
        core: Box<dyn Link>,
        connectors: Connectors,
        names: &[&str],
        received: HashMap<&'static str, Received>,
    ) -> Self {
        let declared = names
            .iter()
            .map(|name| Declared {
                id: BackendId::from(*name),
                backend: serde_json::from_value(json!({"kind": "memory", "address": name}))
                    .unwrap(),
                credential: Credential::default(),
            })
            .collect();
        Self::relaying(core, Relays::new(Arc::new(connectors), declared), received)
    }

    fn relaying(
        core: Box<dyn Link>,
        relays: Relays,
        received: HashMap<&'static str, Received>,
    ) -> Self {
        Self::redialling(core, relays.redialling_after(NOT_REDIALLED), received)
    }

    fn redialling(
        core: Box<dyn Link>,
        relays: Relays,
        received: HashMap<&'static str, Received>,
    ) -> Self {
        Self::marked(core, relays, received, Arc::default())
    }

    /// [`Self::redialling`], the daemon keeping `attentions`.
    fn marked(
        core: Box<dyn Link>,
        relays: Relays,
        received: HashMap<&'static str, Received>,
        attentions: Arc<attention::Kept>,
    ) -> Self {
        let (client, hub_side) = ChannelLink::pair();
        let prompted = Arc::new(Mutex::new(Vec::new()));
        let told = Arc::clone(&prompted);
        let sent = Arc::new(Mutex::new(Vec::new()));
        let told_sent = Arc::clone(&sent);
        let person_prompted = move |session: &str, prompt: PersonPrompt| {
            let told = match prompt {
                PersonPrompt::Sent => &told_sent,
                PersonPrompt::Taken => &told,
            };
            told.lock().unwrap().push(session.to_string());
        };
        tokio::spawn(async move {
            let person_prompted = Box::new(person_prompted);
            serve(
                Box::new(hub_side),
                core,
                &relays,
                Box::new(|_, _| None),
                person_prompted,
                attentions,
            )
            .await;
        });
        let (sink, source) = Box::new(client).split();
        Self {
            sink,
            source,
            received,
            prompted,
            sent,
        }
    }

    /// Completes the handshake, which greets the relayed servers.
    async fn greeted(mut self) -> Self {
        self.send(
            &json!({"jsonrpc": "2.0", "id": 0, "method": method::INITIALIZE,
            "params": {"protocolVersion": 1}}),
        )
        .await;
        while self.next().await["id"] != 0 {}
        self
    }

    async fn send(&mut self, frame: &Value) {
        self.sink.send_line(&frame.to_string()).await.unwrap();
    }

    async fn next(&mut self) -> Value {
        let line = tokio::time::timeout(SOON, self.source.next_incoming())
            .await
            .expect("the hub sends");
        let Incoming::Line(line) = line else {
            panic!("the hub closed: {line:?}");
        };
        serde_json::from_str(&line).unwrap()
    }
}

#[tokio::test]
async fn a_second_servers_session_under_a_listed_id_is_left_out_and_logged() {
    let captured = Captured::start();
    let mut hub = Hubbed::serving(&["shared"], &[("beta", &["shared", "beta-1"])])
        .greeted()
        .await;

    hub.send(&json!({"jsonrpc": "2.0", "id": 7, "method": method::LIST_SESSIONS}))
        .await;
    let listed = hub.next().await;

    assert_eq!(listed["id"], 7);
    assert_eq!(listed_ids(&listed), [json!("shared"), json!("beta-1")]);
    let log = captured.log();
    assert!(log.contains("left out a session"), "{log}");
    assert!(
        log.contains("server=beta") && log.contains("session=\"shared\""),
        "{log}"
    );
}

#[tokio::test]
async fn two_servers_asking_under_one_id_each_get_their_own_answer() {
    let mut hub = Hubbed::serving(&[], &[("beta", &[])]).greeted().await;

    let subscribe = json!({"jsonrpc": "2.0", "id": 1, "method": method::SUBSCRIBE,
        "params": {"topic": "sessions"}});
    hub.send(&subscribe).await;
    let mut asked = HashMap::new();
    while asked.len() < 2 {
        let frame = hub.next().await;
        if frame["method"] == "session/request_permission" {
            asked.insert(
                frame["params"]["from"].as_str().unwrap().to_string(),
                frame["id"].clone(),
            );
        }
    }
    assert_ne!(
        asked[CORE], asked["beta"],
        "the client is asked under ids of the hub's"
    );
    for (from, id) in &asked {
        hub.send(&json!({"jsonrpc": "2.0", "id": id, "result": {"to": from}}))
            .await;
    }
    hub.send(&json!({"jsonrpc": "2.0", "id": 2, "method": method::LIST_SESSIONS}))
        .await;
    while hub.next().await["id"] != 2 {}

    for from in [CORE, "beta"] {
        let received = hub.received[from].lock().unwrap();
        let answers: Vec<_> = received
            .iter()
            .filter(|frame| frame.get("method").is_none())
            .collect();
        assert_eq!(answers.len(), 1, "{from}: {answers:?}");
        assert_eq!(answers[0]["id"], "question-1", "{from}");
        assert_eq!(answers[0]["result"]["to"], from);
    }
}

async fn listed(hub: &mut Hubbed) -> Value {
    hub.send(&json!({"jsonrpc": "2.0", "id": 9, "method": method::LIST_SESSIONS}))
        .await;
    loop {
        let frame = hub.next().await;
        if frame["id"] == 9 {
            return frame;
        }
    }
}

#[tokio::test]
async fn a_relayed_server_whose_list_fails_makes_the_merged_list_partial_by_name() {
    let mut hub = Hubbed::serving(&["own"], &[(BROKEN, &[])]).greeted().await;

    let listed = listed(&mut hub).await;

    assert_eq!(
        listed["result"]["sessions"][0]["sessionId"], "own",
        "{listed}"
    );
    assert_eq!(
        listed["result"]["_meta"]["sh.uniji/sessionList"]["partial"], true,
        "{listed}"
    );
    assert_eq!(
        listed["result"]["_meta"]["sh.uniji/sessionList"]["partialBackends"],
        json!([BROKEN]),
        "only the failed server's part may yet hold a row: {listed}"
    );
    assert_eq!(
        listed["result"]["_meta"]["sh.uniji/sessionList"]["seq"], 0,
        "the hub's own count, before any event: {listed}"
    );
}

#[tokio::test]
async fn an_empty_list_without_meta_is_an_answer_beside_a_failed_server() {
    let mut hub = Hubbed::serving_as(NO_META, &[], &[(BROKEN, &[])])
        .greeted()
        .await;

    let listed = listed(&mut hub).await;

    assert!(listed.get("error").is_none(), "{listed}");
    assert_eq!(listed["result"]["sessions"], json!([]), "{listed}");
    assert_eq!(
        listed["result"]["_meta"]["sh.uniji/sessionList"]["partial"], true,
        "{listed}"
    );
}

/// Sends a request and waits for its answer, setting aside what arrives before it.
async fn call(hub: &mut Hubbed, id: i64, method: &str, params: Value) -> (Value, Vec<Value>) {
    hub.send(&json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}))
        .await;
    let mut before = Vec::new();
    loop {
        let frame = hub.next().await;
        if frame["id"] == id && frame.get("method").is_none() {
            return (frame, before);
        }
        before.push(frame);
    }
}

fn meta_of(row: &Value) -> (Value, Value) {
    let meta = &row["_meta"]["sh.uniji/session"];
    (meta["agent"].clone(), meta["account"].clone())
}

#[tokio::test]
async fn relayed_rows_name_their_servers_agent_and_account() {
    let mut hub = Hubbed::serving(&["own"], &[("beta", &["beta-1"])])
        .greeted()
        .await;

    let listed = listed(&mut hub).await;

    let rows = listed["result"]["sessions"].as_array().unwrap();
    assert_eq!(meta_of(&rows[0]), (json!("claude"), json!("acct")));
    assert_eq!(
        meta_of(&rows[1]),
        (json!("beta/claude"), json!("beta/acct"))
    );
}

fn new_session(agent: &str) -> Value {
    json!({"cwd": "/tmp", "_meta": {"sh.uniji/sessionNew": {"agent": agent}}})
}

fn sent(hub: &Hubbed, server: &str, method: &str) -> Vec<Value> {
    hub.received[server]
        .lock()
        .unwrap()
        .iter()
        .filter(|frame| frame["method"] == method)
        .cloned()
        .collect()
}

#[tokio::test]
async fn a_new_session_on_a_prefixed_agent_reaches_its_server_with_the_bare_name() {
    let mut hub = Hubbed::serving(&[], &[("beta", &[])]).greeted().await;

    let (made, _) = call(&mut hub, 1, method::NEW_SESSION, new_session("beta/claude")).await;
    let changed = loop {
        let frame = hub.next().await;
        if frame["method"] == notification::SESSION_CHANGED {
            break frame;
        }
    };
    call(
        &mut hub,
        2,
        method::PROMPT,
        json!({"sessionId": "beta-new", "prompt": []}),
    )
    .await;

    assert_eq!(made["result"]["sessionId"], "beta-new");
    assert_eq!(sent(&hub, CORE, method::NEW_SESSION), Vec::<Value>::new());
    let asked = sent(&hub, "beta", method::NEW_SESSION);
    assert_eq!(
        asked[0]["params"]["_meta"]["sh.uniji/sessionNew"]["agent"],
        "claude"
    );
    assert_eq!(
        meta_of(&changed["params"]["session"]),
        (json!("beta/claude"), json!("beta/acct"))
    );
    assert_eq!(sent(&hub, "beta", method::PROMPT).len(), 1);
}

#[tokio::test]
async fn an_unprefixed_or_unknown_agent_goes_to_the_core_as_sent() {
    let mut hub = Hubbed::serving(&[], &[("beta", &[])]).greeted().await;

    call(&mut hub, 1, method::NEW_SESSION, new_session("claude")).await;
    call(
        &mut hub,
        2,
        method::NEW_SESSION,
        new_session("gamma/claude"),
    )
    .await;
    call(&mut hub, 3, method::NEW_SESSION, json!({"cwd": "/tmp"})).await;

    let agents: Vec<_> = sent(&hub, CORE, method::NEW_SESSION)
        .iter()
        .map(|frame| frame["params"]["_meta"]["sh.uniji/sessionNew"]["agent"].clone())
        .collect();
    assert_eq!(
        agents,
        [json!("claude"), json!("gamma/claude"), Value::Null]
    );
    assert_eq!(sent(&hub, "beta", method::NEW_SESSION), Vec::<Value>::new());
}

#[tokio::test]
async fn a_rewind_at_a_cursor_reaches_the_server_holding_the_session() {
    let mut hub = Hubbed::serving(&[], &[("beta", &["beta-1"])])
        .greeted()
        .await;
    listed(&mut hub).await;

    call(
        &mut hub,
        1,
        method::SESSION_REWIND,
        json!({"sessionId": "beta-1", "cursorId": "cursor-1"}),
    )
    .await;

    assert_eq!(
        sent(&hub, CORE, method::SESSION_REWIND),
        Vec::<Value>::new()
    );
    assert_eq!(sent(&hub, "beta", method::SESSION_REWIND).len(), 1);
}

#[tokio::test]
async fn a_verb_routed_to_every_server_reaches_a_relayed_one() {
    let mut hub = Hubbed::serving(&[], &[("beta", &[])]).greeted().await;
    assert_eq!(sent(&hub, "beta", method::INITIALIZE).len(), 1);

    for (id, name) in (1..).zip(method::ALL.iter().copied()) {
        if method::route(name) != Some(method::Route::Every) || name == method::INITIALIZE {
            continue;
        }
        call(&mut hub, id, name, json!({"topic": "sessions"})).await;

        assert_ne!(sent(&hub, "beta", name), Vec::<Value>::new(), "{name}");
    }
}

#[tokio::test]
async fn session_options_without_a_session_routes_by_its_agent() {
    let mut hub = Hubbed::serving(&[], &[("beta", &[])]).greeted().await;

    call(
        &mut hub,
        1,
        method::SESSION_OPTIONS,
        json!({"_meta": {"sh.uniji/sessionOptions": {"agent": "beta/claude"}}}),
    )
    .await;

    assert_eq!(
        sent(&hub, CORE, method::SESSION_OPTIONS),
        Vec::<Value>::new()
    );
    let asked = sent(&hub, "beta", method::SESSION_OPTIONS);
    assert_eq!(
        asked[0]["params"]["_meta"]["sh.uniji/sessionOptions"]["agent"],
        "claude"
    );
}

const ICON: &str = "uniji://media/bot-avatar/marcel?v=1";

#[tokio::test]
async fn a_listing_and_a_session_less_fetch_reach_the_server_of_the_agent_they_name() {
    let mut hub = Hubbed::serving(&[], &[("beta", &[])]).greeted().await;

    let listing = json!({"path": "/work", "agent": "beta/claude"});
    call(&mut hub, 1, method::LIST_DIRECTORY, listing).await;
    let icon = json!({"uri": ICON, "agent": "beta/claude"});
    call(&mut hub, 2, method::FILE_FETCH, icon).await;

    for method in [method::LIST_DIRECTORY, method::FILE_FETCH] {
        assert_eq!(sent(&hub, CORE, method), Vec::<Value>::new(), "{method}");
        let asked = sent(&hub, "beta", method);
        assert_eq!(asked[0]["params"]["agent"], "claude", "{method}");
    }
}

#[tokio::test]
async fn a_listing_or_a_fetch_naming_no_relayed_agent_is_the_cores() {
    let mut hub = Hubbed::serving(&[], &[("beta", &[])]).greeted().await;

    for (id, method, params) in [
        (1, method::LIST_DIRECTORY, json!({})),
        (2, method::LIST_DIRECTORY, json!({"agent": null})),
        (3, method::LIST_DIRECTORY, json!({"agent": "claude"})),
        (4, method::FILE_FETCH, json!({"uri": ICON})),
        (
            5,
            method::FILE_FETCH,
            json!({"uri": ICON, "agent": "gamma/claude"}),
        ),
    ] {
        call(&mut hub, id, method, params).await;
    }

    assert_eq!(sent(&hub, CORE, method::LIST_DIRECTORY).len(), 3);
    assert_eq!(sent(&hub, CORE, method::FILE_FETCH).len(), 2);
    assert_eq!(
        sent(&hub, "beta", method::LIST_DIRECTORY),
        Vec::<Value>::new()
    );
    assert_eq!(sent(&hub, "beta", method::FILE_FETCH), Vec::<Value>::new());
}

#[tokio::test]
async fn a_fetch_naming_a_session_goes_to_its_server_whatever_agent_it_names() {
    let mut hub = Hubbed::serving(&["one"], &[("beta", &["two"])])
        .greeted()
        .await;
    call(&mut hub, 1, method::LIST_SESSIONS, json!({})).await;

    let named = json!({"uri": ICON, "sessionId": "one", "agent": "beta/claude"});
    call(&mut hub, 2, method::FILE_FETCH, named).await;

    assert_eq!(sent(&hub, CORE, method::FILE_FETCH).len(), 1);
    assert_eq!(sent(&hub, "beta", method::FILE_FETCH), Vec::<Value>::new());
}

#[tokio::test]
async fn relayed_account_notifications_carry_the_prefix() {
    let mut hub = Hubbed::serving(&[], &[("beta", &[])]).greeted().await;

    hub.send(
        &json!({"jsonrpc": "2.0", "id": 1, "method": method::SUBSCRIBE,
        "params": {"topic": "accounts"}}),
    )
    .await;
    let mut changed = Vec::new();
    let mut removed = Vec::new();
    while changed.len() < 2 || removed.len() < 2 {
        let frame = hub.next().await;
        if frame["method"] == notification::ACCOUNT_CHANGED {
            changed.push(frame["params"]["account"].clone());
        } else if frame["method"] == notification::ACCOUNT_REMOVED {
            removed.push(frame["params"]["accountId"].clone());
        }
    }
    changed.sort_by_key(ToString::to_string);
    removed.sort_by_key(ToString::to_string);

    assert_eq!(
        changed,
        [
            json!({"accountId": "acct", "agents": ["claude"]}),
            json!({"accountId": "beta/acct", "agents": ["beta/claude"]}),
        ]
    );
    assert_eq!(removed, [json!("acct"), json!("beta/acct")]);
}

fn names(listed: &Value, pointer: &str, field: &str) -> Vec<Value> {
    listed
        .pointer(pointer)
        .and_then(Value::as_array)
        .unwrap_or_else(|| panic!("{pointer} in {listed}"))
        .iter()
        .map(|item| item[field].clone())
        .collect()
}

const ADVERTISED: &str = "/result/capabilities/_meta/sh.uniji~1agents";

#[tokio::test]
async fn initialize_lists_every_servers_agents_with_relayed_ones_prefixed() {
    let mut hub = Hubbed::serving(&[], &[("beta", &[])]);

    let (accepted, _) = call(
        &mut hub,
        0,
        method::INITIALIZE,
        json!({"protocolVersion": 1}),
    )
    .await;

    assert_eq!(
        names(&accepted, ADVERTISED, "name"),
        [json!("claude"), json!("beta/claude")]
    );
}

#[tokio::test]
async fn initialize_leaves_out_a_relayed_server_that_fails_its_greeting() {
    let mut hub = Hubbed::serving(&[], &[(BROKEN, &[]), ("beta", &[])]);

    let (accepted, _) = call(
        &mut hub,
        0,
        method::INITIALIZE,
        json!({"protocolVersion": 1}),
    )
    .await;

    assert_eq!(
        names(&accepted, ADVERTISED, "name"),
        [json!("claude"), json!("beta/claude")]
    );
}

#[tokio::test]
async fn agent_list_is_the_union_with_relayed_names_prefixed() {
    let mut hub = Hubbed::serving(&[], &[("beta", &[])]).greeted().await;

    let (listed, _) = call(&mut hub, 1, method::LIST_AGENTS, Value::Null).await;

    assert_eq!(
        names(&listed, "/result/agents", "name"),
        [json!("claude"), json!("beta/claude")]
    );
}

#[tokio::test]
async fn account_list_is_the_union_and_a_server_without_accounts_adds_none() {
    let mut hub = Hubbed::serving(&[], &[(BARE, &[]), ("beta", &[])])
        .greeted()
        .await;

    let (listed, _) = call(&mut hub, 1, method::LIST_ACCOUNTS, Value::Null).await;

    assert_eq!(
        names(&listed, "/result/accounts", "accountId"),
        [json!("acct"), json!("beta/acct")]
    );
    assert_eq!(listed["result"]["seq"], 0, "{listed}");
}

#[tokio::test(start_paused = true)]
async fn initialize_answers_within_the_clients_deadline_while_a_relay_stays_silent() {
    let mut hub = Hubbed::serving(&[], &[(SILENT, &[]), ("beta", &[])]);
    hub.send(
        &json!({"jsonrpc": "2.0", "id": 0, "method": method::INITIALIZE,
        "params": {"protocolVersion": 1}}),
    )
    .await;
    let started = tokio::time::Instant::now();

    let line = tokio::time::timeout(crate::HANDSHAKE_TIMEOUT, hub.source.next_incoming())
        .await
        .expect("answered before the client gives up");
    let Incoming::Line(line) = line else {
        panic!("the hub closed: {line:?}");
    };
    let accepted: Value = serde_json::from_str(&line).unwrap();

    assert!(
        started.elapsed() < crate::HANDSHAKE_TIMEOUT,
        "{:?}",
        started.elapsed()
    );
    assert_eq!(
        names(&accepted, ADVERTISED, "name"),
        [json!("claude"), json!("beta/claude")]
    );
}

#[tokio::test]
async fn session_options_with_a_null_session_routes_by_its_agent() {
    let mut hub = Hubbed::serving(&[], &[("beta", &[])]).greeted().await;

    call(
        &mut hub,
        1,
        method::SESSION_OPTIONS,
        json!({"sessionId": null,
            "_meta": {"sh.uniji/sessionOptions": {"agent": "beta/claude"}}}),
    )
    .await;

    let asked = sent(&hub, "beta", method::SESSION_OPTIONS);
    assert_eq!(
        asked[0]["params"]["_meta"]["sh.uniji/sessionOptions"]["agent"],
        "claude"
    );
}

#[tokio::test]
async fn a_new_session_naming_no_agent_goes_to_the_advertised_default() {
    let mut hub = Hubbed::serving_as(NO_AGENT, &[], &[("beta", &[])])
        .greeted()
        .await;

    call(&mut hub, 1, method::NEW_SESSION, json!({"cwd": "/tmp"})).await;

    assert_eq!(sent(&hub, CORE, method::NEW_SESSION), Vec::<Value>::new());
    assert_eq!(sent(&hub, "beta", method::NEW_SESSION).len(), 1);
}

fn stamp(frame: &Value) -> (Value, Value) {
    let stamp = &frame["params"]["_meta"]["sh.uniji/seq"];
    (stamp["topic"].clone(), stamp["seq"].clone())
}

#[tokio::test]
async fn two_servers_session_changes_reach_the_client_on_one_ascending_count() {
    let mut hub = Hubbed::serving(&["own"], &[("beta", &["beta-1"])])
        .greeted()
        .await;
    let listed = listed(&mut hub).await;
    let from = listed["result"]["_meta"]["sh.uniji/sessionList"]["seq"]
        .as_u64()
        .unwrap();

    let mut stamps = Vec::new();
    for (id, session) in [(1, "own"), (2, "beta-1"), (3, "own")] {
        let (_, told) = call(
            &mut hub,
            id,
            method::SET_TITLE,
            json!({"sessionId": session, "title": "t"}),
        )
        .await;
        let mut more = told;
        while more
            .iter()
            .all(|frame| frame["method"] != notification::SESSION_CHANGED)
        {
            more.push(hub.next().await);
        }
        stamps.extend(
            more.iter()
                .filter(|frame| frame["method"] == notification::SESSION_CHANGED)
                .map(stamp),
        );
    }

    assert_eq!(
        stamps,
        [1, 2, 3].map(|n| (json!("sessions"), json!(from + n)))
    );
}

#[tokio::test]
async fn two_servers_account_events_follow_one_subscription_on_one_ascending_count() {
    let mut hub = Hubbed::serving(&[], &[("beta", &[])]).greeted().await;

    let (subscribed, _) = call(&mut hub, 1, method::SUBSCRIBE, json!({"topic": "accounts"})).await;
    let mut stamps = Vec::new();
    while stamps.len() < 4 {
        let frame = hub.next().await;
        if frame["method"] == notification::ACCOUNT_CHANGED
            || frame["method"] == notification::ACCOUNT_REMOVED
        {
            stamps.push(stamp(&frame).1.as_u64().unwrap());
        }
    }

    let from = subscribed["result"]["seq"].as_u64().unwrap();
    assert_eq!(subscribed["result"]["topic"], "accounts");
    assert_eq!(stamps, [from + 1, from + 2, from + 3, from + 4]);
}

#[tokio::test]
async fn a_page_names_the_clients_own_request_and_another_methods_params_are_kept() {
    let mut hub = Hubbed::serving(&[], &[("beta", &[])]).greeted().await;

    let (_, before) = call(&mut hub, 41, method::AUTH_LOGIN, json!({"agent": "claude"})).await;

    let page = before
        .iter()
        .find(|frame| frame["method"] == "elicitation/create")
        .expect("the page is asked before the login is answered");
    assert_eq!(page["params"], json!({"requestId": 41}));
    let unrelated = before
        .iter()
        .find(|frame| frame["method"] == "_example/ask")
        .expect("the server asks it before it answers");
    assert_ne!(unrelated["params"], json!({"requestId": 41}));
}

#[tokio::test]
async fn the_auth_topic_is_the_cores_alone() {
    let mut hub = Hubbed::serving(&[], &[("beta", &[])]).greeted().await;

    let (subscribed, _) = call(&mut hub, 1, method::SUBSCRIBE, json!({"topic": "auth"})).await;

    assert_eq!(subscribed["result"], json!({"topic": "auth", "seq": 100}));
    assert_eq!(sent_to(&hub.received["beta"], method::SUBSCRIBE), 0);
}

#[tokio::test]
async fn an_acp_client_is_offered_a_capability_only_where_every_server_serves_it() {
    let mut hub = Hubbed::serving(&[], &[(LEAN, &[])]);

    let (accepted, _) = call(
        &mut hub,
        0,
        method::INITIALIZE,
        json!({"protocolVersion": 1}),
    )
    .await;

    let capabilities = &accepted["result"]["capabilities"];
    assert_eq!(capabilities["session"].get("fork"), None, "{capabilities}");
    assert_eq!(
        capabilities["session"]["_meta"]["sh.uniji/mark"]["marks"],
        json!(["pinned"])
    );
    let own = &capabilities["_meta"];
    assert_eq!(own["sh.uniji/upload"]["maxSize"], 50);
    assert_eq!(own.get("sh.uniji/accounts"), None, "{own}");
    assert_eq!(own["sh.uniji/subscriptions"]["topics"], json!(["sessions"]));
    assert_eq!(own["sh.uniji/home"], "/rich", "the core's own");
}

#[tokio::test]
async fn a_uniji_client_reads_each_servers_capabilities_on_its_own() {
    let mut hub = Hubbed::serving(&[], &[(LEAN, &[])]);

    let accepted = greet(&mut hub).await;

    let own = &accepted["result"]["capabilities"];
    assert_eq!(own["session"], rich()["session"]);
    assert_eq!(own["_meta"]["sh.uniji/upload"]["maxSize"], 100);
    assert_eq!(
        own["_meta"]["sh.uniji/subscriptions"]["topics"],
        json!(["sessions", "accounts"])
    );
    let entries = accepted.pointer(BACKENDS).unwrap();
    assert_eq!(entries[0].get("capabilities"), None, "the connection's");
    assert_eq!(entries[1]["capabilities"], served_by(LEAN));
}

#[tokio::test]
async fn a_server_without_a_topic_does_not_refuse_it_for_the_rest() {
    let mut hub = Hubbed::serving(&[], &[(LEAN, &[])]).greeted().await;

    let (subscribed, _) = call(&mut hub, 1, method::SUBSCRIBE, json!({"topic": "accounts"})).await;

    assert_eq!(subscribed["result"]["topic"], "accounts", "{subscribed}");
}

#[tokio::test]
async fn a_server_that_serves_no_agent_list_keeps_the_agents_it_greeted_with() {
    let mut hub = Hubbed::serving(&[], &[(LEAN, &[])]).greeted().await;

    let (listed, _) = call(&mut hub, 1, method::LIST_AGENTS, Value::Null).await;

    assert_eq!(
        names(&listed, "/result/agents", "name"),
        [json!("claude"), json!("lean/claude")]
    );
}

#[tokio::test]
async fn a_subscription_a_live_server_refuses_is_refused() {
    let mut hub = Hubbed::serving(&[], &[(BARE, &[])]).greeted().await;

    let (refused, _) = call(&mut hub, 1, method::SUBSCRIBE, json!({"topic": "accounts"})).await;

    assert_eq!(refused["error"]["code"], -32602, "{refused}");
}

#[tokio::test]
async fn a_relayed_server_answering_with_no_object_counts_as_failed() {
    let mut hub = Hubbed::serving(&["own"], &[(ODD, &[])]);

    let (accepted, _) = call(
        &mut hub,
        0,
        method::INITIALIZE,
        json!({"protocolVersion": 1}),
    )
    .await;
    let listed = listed(&mut hub).await;
    let (subscribed, _) = call(&mut hub, 2, method::SUBSCRIBE, json!({"topic": "sessions"})).await;

    assert_eq!(names(&accepted, ADVERTISED, "name"), [json!("claude")]);
    assert_eq!(listed["result"]["sessions"], json!([row("own")]));
    assert_eq!(
        listed["result"]["_meta"]["sh.uniji/sessionList"]["partial"],
        true
    );
    assert!(subscribed.get("error").is_some(), "{subscribed}");
}

#[tokio::test]
async fn a_relayed_server_that_stops_keeps_its_rows_and_refuses_by_name() {
    let mut hub = Hubbed::serving(&["own"], &[("beta", &["beta-1"])])
        .greeted()
        .await;
    listed(&mut hub).await;

    let (stopped, _) = call(
        &mut hub,
        1,
        method::SET_TITLE,
        json!({"sessionId": "beta-1", "title": STOP}),
    )
    .await;
    let after = listed(&mut hub).await;
    let (refused, _) = call(
        &mut hub,
        2,
        method::PROMPT,
        json!({"sessionId": "beta-1", "prompt": []}),
    )
    .await;

    assert!(stopped.get("error").is_some(), "{stopped}");
    assert_eq!(
        listed_ids(&after),
        [json!("own"), json!("beta-1")],
        "{after}"
    );
    assert_eq!(
        meta_of(&after["result"]["sessions"][1]),
        (json!("beta/claude"), json!("beta/acct"))
    );
    assert_eq!(
        after["result"]["_meta"]["sh.uniji/sessionList"]["partial"],
        true
    );
    assert_eq!(
        after["result"]["_meta"]["sh.uniji/sessionList"]["partialBackends"],
        json!(["beta"]),
        "the core's part is whole: {after}"
    );
    let message = refused["error"]["message"].as_str().unwrap_or_default();
    assert!(message.contains("beta"), "{refused}");
}

#[tokio::test]
async fn a_stopped_servers_rows_read_as_it_last_reported_them() {
    let mut hub = Hubbed::serving(&[], &[("beta", &["beta-1"])])
        .greeted()
        .await;
    listed(&mut hub).await;
    call(
        &mut hub,
        1,
        method::SET_TITLE,
        json!({"sessionId": "beta-1", "title": "renamed"}),
    )
    .await;

    call(
        &mut hub,
        2,
        method::SET_TITLE,
        json!({"sessionId": "beta-1", "title": STOP}),
    )
    .await;
    let after = listed(&mut hub).await;

    assert_eq!(
        after["result"]["sessions"][0]["title"], "renamed",
        "{after}"
    );
}

async fn stop(hub: &mut Hubbed, id: i64, session: &str) {
    call(
        hub,
        id,
        method::SET_TITLE,
        json!({"sessionId": session, "title": STOP}),
    )
    .await;
}

fn listed_ids(listed: &Value) -> Vec<Value> {
    listed["result"]["sessions"]
        .as_array()
        .unwrap_or_else(|| panic!("{listed}"))
        .iter()
        .map(|row| row["sessionId"].clone())
        .collect()
}

#[tokio::test]
async fn a_stopped_server_lists_a_session_it_made_after_its_list_and_answers_a_reread() {
    let mut hub = Hubbed::serving(&[], &[("beta", &["beta-1"])])
        .greeted()
        .await;
    listed(&mut hub).await;
    call(&mut hub, 1, method::NEW_SESSION, new_session("beta/claude")).await;
    stop(&mut hub, 2, "beta-1").await;

    let after = listed(&mut hub).await;
    let (reread, _) = call(
        &mut hub,
        3,
        method::LIST_SESSIONS,
        json!({"_meta": {"sh.uniji/sessionList": {"reread": true}}}),
    )
    .await;

    assert_eq!(listed_ids(&after), [json!("beta-new"), json!("beta-1")]);
    assert_eq!(listed_ids(&reread), listed_ids(&after));
}

#[tokio::test]
async fn a_live_servers_row_wins_over_a_stopped_ones_under_one_id() {
    let mut hub = Hubbed::serving(&[], &[("alpha", &["dup", "alpha-1"]), ("beta", &["dup"])])
        .greeted()
        .await;
    listed(&mut hub).await;
    stop(&mut hub, 1, "alpha-1").await;

    let after = listed(&mut hub).await;
    call(
        &mut hub,
        2,
        method::PROMPT,
        json!({"sessionId": "dup", "prompt": []}),
    )
    .await;

    assert_eq!(listed_ids(&after), [json!("dup"), json!("alpha-1")]);
    assert_eq!(meta_of(&after["result"]["sessions"][0]).0, "beta/claude");
    assert_eq!(sent(&hub, "beta", method::PROMPT).len(), 1);
}

#[test]
fn list_meta_is_made_an_object_whatever_a_server_sent() {
    let mut answer = json!({"sessions": [], "_meta": 5});
    set_list_meta(&mut answer, "partial", Value::Bool(true));
    set_list_meta(&mut answer, "seq", json!(3));
    assert_eq!(
        answer["_meta"],
        json!({"sh.uniji/sessionList": {"partial": true, "seq": 3}})
    );
}

async fn handshake(hub: &mut Hubbed, profile: &str) {
    hub.send(
        &json!({"jsonrpc": "2.0", "id": 0, "method": method::INITIALIZE, "params": {
        "protocolVersion": 1,
        "_meta": {"sh.uniji/initialize": {
            "profile": profile, "version": "1", "pluginToken": "secret"}}}}),
    )
    .await;
    while hub.next().await["id"] != 0 {}
}

#[tokio::test]
async fn a_client_handshake_reaches_a_relayed_server_without_the_daemons_credentials() {
    let mut hub = Hubbed::serving(&[], &[("beta", &["beta-1"])]);
    handshake(&mut hub, "client").await;

    let listed = listed(&mut hub).await;

    assert_eq!(
        listed["result"]["sessions"][0]["sessionId"], "beta-1",
        "{listed}"
    );
    let received = hub.received["beta"].lock().unwrap();
    let greeting = received
        .iter()
        .find(|frame| frame["method"] == method::INITIALIZE)
        .expect("beta is greeted");
    assert_eq!(
        greeting["params"]["_meta"]["sh.uniji/initialize"],
        json!({"profile": "client", "version": "1"})
    );
}

#[tokio::test]
async fn a_trusted_connection_is_served_by_the_core_alone() {
    let mut hub = Hubbed::serving(&["own"], &[("beta", &["beta-1"])]);
    handshake(&mut hub, "trusted").await;

    let listed = listed(&mut hub).await;

    assert_eq!(listed["result"]["sessions"], json!([row("own")]));
    let (agents, _) = call(&mut hub, 2, method::LIST_AGENTS, Value::Null).await;
    assert_eq!(names(&agents, "/result/agents", "name"), [json!("claude")]);
    assert!(hub.received["beta"].lock().unwrap().is_empty());
}

/// What the entry of the relayed server `name` says it serves.
fn served_by(name: &str) -> Value {
    let advertised = if name == LEAN { lean() } else { rich() };
    let mut meta = advertised["_meta"].clone();
    meta.as_object_mut()
        .unwrap()
        .remove("sh.uniji/subscriptions");
    let mut session = advertised["session"].clone();
    session["_meta"]["sh.uniji/attention"] = json!({});
    json!({"session": session, "_meta": meta})
}

const BACKENDS: &str = "/result/capabilities/_meta/sh.uniji~1backends";

/// Greets the hub as a Uniji client, which hears a backend change only once this answers.
async fn greet(hub: &mut Hubbed) -> Value {
    let (accepted, before) = call(
        hub,
        0,
        method::INITIALIZE,
        json!({"protocolVersion": 1, "_meta": {"sh.uniji/initialize": {"version": "0.1.1"}}}),
    )
    .await;
    assert_eq!(before, Vec::<Value>::new(), "nothing precedes the answer");
    accepted
}

/// The next backend the hub reports changed.
async fn backend_changed(hub: &mut Hubbed) -> Value {
    loop {
        let frame = hub.next().await;
        if frame["method"] == notification::BACKEND_CHANGED {
            return frame["params"]["backend"].clone();
        }
    }
}

#[tokio::test]
async fn the_hub_lists_the_core_and_each_relayed_backend() {
    let mut hub = Hubbed::serving(&[], &[("beta", &[])]);

    let accepted = greet(&mut hub).await;
    let (listed, _) = call(&mut hub, 1, method::LIST_AGENTS, Value::Null).await;

    assert_eq!(
        accepted.pointer(BACKENDS).unwrap(),
        &json!([
            {"id": CORE, "name": CORE, "kind": "uniji", "link": "live"},
            {"id": "beta", "name": "beta", "kind": "memory", "link": "live",
             "capabilities": served_by("beta")},
        ])
    );
    assert_eq!(
        names(&accepted, ADVERTISED, "backend"),
        [json!(CORE), json!("beta")]
    );
    assert_eq!(
        names(&listed, "/result/agents", "backend"),
        [json!(CORE), json!("beta")]
    );
}

#[tokio::test]
async fn a_relayed_server_refusing_its_greeting_is_listed_down() {
    let mut hub = Hubbed::serving(&[], &[(BROKEN, &[])]);

    let accepted = greet(&mut hub).await;

    let refused = &accepted.pointer(BACKENDS).unwrap()[1];
    assert_eq!(
        (&refused["id"], &refused["link"], &refused["reason"]),
        (&json!(BROKEN), &json!("down"), &json!("broken"))
    );
    assert!(refused["since"].is_u64(), "{refused}");
}

#[tokio::test(start_paused = true)]
async fn a_relayed_server_that_never_answers_is_still_listed() {
    let mut hub = Hubbed::serving(&[], &[(SILENT, &[])]);
    hub.send(
        &json!({"jsonrpc": "2.0", "id": 0, "method": method::INITIALIZE,
        "params": {"protocolVersion": 1}}),
    )
    .await;

    let line = tokio::time::timeout(crate::HANDSHAKE_TIMEOUT, hub.source.next_incoming()).await;
    let Ok(Incoming::Line(line)) = line else {
        panic!("not answered: {line:?}");
    };
    let accepted: Value = serde_json::from_str(&line).unwrap();

    let silent = &accepted.pointer(BACKENDS).unwrap()[1];
    assert_eq!(
        (&silent["id"], &silent["link"]),
        (&json!(SILENT), &json!("reconnecting"))
    );
}

#[tokio::test(start_paused = true)]
async fn a_handshake_answered_past_the_deadline_is_pushed_as_live() {
    let mut hub = Hubbed::serving(&[], &[(LATE, &[])]);
    hub.send(
        &json!({"jsonrpc": "2.0", "id": 0, "method": method::INITIALIZE,
        "params": {"protocolVersion": 1,
            "_meta": {"sh.uniji/initialize": {"version": "0.1.1"}}}}),
    )
    .await;
    let mut frames = Vec::new();
    while frames.len() < 2 {
        let line = tokio::time::timeout(LATE_BY * 2, hub.source.next_incoming()).await;
        let Ok(Incoming::Line(line)) = line else {
            panic!("nothing more after {frames:?}");
        };
        frames.push(serde_json::from_str::<Value>(&line).unwrap());
    }

    assert_eq!(
        frames[0].pointer(BACKENDS).unwrap()[1]["link"],
        "reconnecting"
    );
    assert_eq!(
        frames[1]["params"]["backend"],
        json!({"id": LATE, "name": LATE, "kind": "memory", "link": "live",
            "capabilities": served_by(LATE)})
    );
}

#[tokio::test]
async fn a_relayed_backends_lost_link_is_pushed_as_reconnecting() {
    let mut hub = Hubbed::serving(&[], &[("beta", &["beta-1"])]);
    greet(&mut hub).await;
    listed(&mut hub).await;

    hub.send(
        &json!({"jsonrpc": "2.0", "id": 1, "method": method::SET_TITLE,
        "params": {"sessionId": "beta-1", "title": STOP}}),
    )
    .await;
    let lost = backend_changed(&mut hub).await;

    assert_eq!(
        (&lost["id"], &lost["link"]),
        (&json!("beta"), &json!("reconnecting"))
    );
    assert!(
        lost["since"].is_u64() && lost["reason"].is_string(),
        "{lost}"
    );
}

#[tokio::test]
async fn a_relayed_server_reporting_its_upstream_lost_is_pushed_and_keeps_its_rows() {
    let mut hub = Hubbed::serving(&[], &[("beta", &["beta-1"])]);
    greet(&mut hub).await;
    listed(&mut hub).await;

    hub.send(
        &json!({"jsonrpc": "2.0", "id": 1, "method": method::SET_TITLE,
        "params": {"sessionId": "beta-1", "title": UPSTREAM_DOWN}}),
    )
    .await;
    let down = backend_changed(&mut hub).await;
    let (listing, _) = call(&mut hub, 2, method::LIST_SESSIONS, json!({})).await;

    assert_eq!(
        (&down["id"], &down["link"], &down["reason"]),
        (
            &json!("beta"),
            &json!("reconnecting"),
            &json!("the server stopped")
        )
    );
    assert!(down["since"].is_u64(), "{down}");
    assert_eq!(listed_ids(&listing), [json!("beta-1")], "{listing}");

    assert_eq!(
        listing["result"]["_meta"]["sh.uniji/sessionList"]["partial"], true,
        "{listing}"
    );

    hub.send(
        &json!({"jsonrpc": "2.0", "id": 3, "method": method::SET_TITLE,
        "params": {"sessionId": "beta-1", "title": UPSTREAM_UP}}),
    )
    .await;
    let live = backend_changed(&mut hub).await;
    assert_eq!(live["link"], "live");
    assert!(live.get("since").is_none(), "{live}");
}

#[tokio::test]
async fn a_relayed_server_announcing_its_stop_is_pushed_as_restarting() {
    let mut hub = Hubbed::serving(&[], &[("beta", &["beta-1"])]);
    greet(&mut hub).await;
    listed(&mut hub).await;

    hub.send(
        &json!({"jsonrpc": "2.0", "id": 1, "method": method::SET_TITLE,
        "params": {"sessionId": "beta-1", "title": RESTART}}),
    )
    .await;
    let restarting = backend_changed(&mut hub).await;
    let lost = backend_changed(&mut hub).await;

    assert_eq!(restarting["id"], "beta", "not the one beta names itself");
    assert_eq!(restarting["link"], "restarting");
    assert_eq!(lost["link"], "reconnecting");
    assert_eq!(lost["capabilities"], served_by("beta"), "as last known");
    assert_eq!(lost["since"], restarting["since"], "one drop, one date");
}

#[tokio::test]
async fn a_link_lost_before_the_handshake_is_answered_is_in_the_answer_alone() {
    let mut hub = Hubbed::serving(&[], &[(GONE, &[])]);

    let accepted = greet(&mut hub).await;
    let (_, told) = call(&mut hub, 1, method::LIST_AGENTS, Value::Null).await;

    assert_eq!(
        accepted.pointer(BACKENDS).unwrap()[1]["link"],
        "reconnecting"
    );
    assert_eq!(told, Vec::<Value>::new());
}

#[tokio::test]
async fn an_acp_client_is_told_no_backend_change() {
    let mut hub = Hubbed::serving(&[], &[("beta", &["beta-1"])])
        .greeted()
        .await;
    listed(&mut hub).await;

    let (stopped, mut told) = call(
        &mut hub,
        1,
        method::SET_TITLE,
        json!({"sessionId": "beta-1", "title": STOP}),
    )
    .await;
    told.extend(call(&mut hub, 2, method::LIST_AGENTS, Value::Null).await.1);

    assert!(stopped.get("error").is_some(), "{stopped}");
    assert!(
        told.iter()
            .all(|frame| frame["method"] != notification::BACKEND_CHANGED),
        "{told:?}"
    );
}

#[tokio::test]
async fn a_down_backends_agents_stay_listed_as_unavailable() {
    let mut hub = Hubbed::serving(&[], &[("beta", &["beta-1"])]);
    greet(&mut hub).await;
    listed(&mut hub).await;
    hub.send(
        &json!({"jsonrpc": "2.0", "id": 1, "method": method::SET_TITLE,
        "params": {"sessionId": "beta-1", "title": STOP}}),
    )
    .await;
    backend_changed(&mut hub).await;

    let (agents, _) = call(&mut hub, 2, method::LIST_AGENTS, Value::Null).await;

    let down = &agents["result"]["agents"][1];
    assert_eq!(
        (&down["name"], &down["backend"], &down["available"]),
        (&json!("beta/claude"), &json!("beta"), &json!(false)),
        "{agents}"
    );
}

#[tokio::test]
async fn a_handshake_after_another_request_is_refused_and_reaches_no_server() {
    let mut hub = Hubbed::serving(&[], &[("beta", &[])]);
    greet(&mut hub).await;
    greet(&mut hub).await;
    let on_beta =
        json!({"cwd": "/tmp", "_meta": {"sh.uniji/sessionNew": {"agent": "beta/claude"}}});
    call(&mut hub, 1, method::NEW_SESSION, on_beta).await;

    let (refused, _) = call(
        &mut hub,
        2,
        method::INITIALIZE,
        json!({"protocolVersion": 1}),
    )
    .await;

    assert_eq!(
        refused["error"]["data"]["reason"], "alreadyInitialized",
        "{refused}"
    );
    assert_eq!(sent(&hub, "beta", method::INITIALIZE).len(), 2);
    assert_eq!(sent(&hub, CORE, method::INITIALIZE).len(), 2);
}

#[tokio::test(start_paused = true)]
async fn a_backend_the_hub_hung_up_on_is_not_listed_down() {
    let mut hub = Hubbed::serving(&[], &[("beta", &[]), (SILENT, &[])]);
    hub.send(
        &json!({"jsonrpc": "2.0", "id": 0, "method": method::INITIALIZE,
        "params": {"protocolVersion": 1}}),
    )
    .await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let Hubbed {
        sink, mut source, ..
    } = hub;
    drop(sink);

    let Incoming::Line(line) = source.next_incoming().await else {
        panic!("the handshake is not answered");
    };

    let accepted: Value = serde_json::from_str(&line).unwrap();
    assert_eq!(
        accepted.pointer(BACKENDS).unwrap()[1]["link"],
        "live",
        "{accepted}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_client_that_left_waits_on_no_unanswered_greeting() {
    let mut hub = Hubbed::serving(&[], &[(LATE, &[])]);
    hub.send(
        &json!({"jsonrpc": "2.0", "id": 0, "method": method::INITIALIZE,
        "params": {"protocolVersion": 1}}),
    )
    .await;
    assert!(matches!(
        hub.source.next_incoming().await,
        Incoming::Line(_)
    ));
    let left = tokio::time::Instant::now();
    let Hubbed {
        sink, mut source, ..
    } = hub;
    drop(sink);

    while let Incoming::Line(_) = source.next_incoming().await {}

    assert!(
        left.elapsed() < Duration::from_secs(1),
        "{:?}",
        left.elapsed()
    );
}

#[tokio::test]
async fn a_relayed_server_answering_no_capabilities_is_listed_down() {
    let mut hub = Hubbed::serving(&[], &[(EMPTY, &[])]);

    let accepted = greet(&mut hub).await;

    assert_eq!(accepted.pointer(BACKENDS).unwrap()[1]["link"], "down");
}

/// Sends a Uniji client's handshake, and reads nothing.
async fn send_greeting(hub: &mut Hubbed) {
    hub.send(
        &json!({"jsonrpc": "2.0", "id": 0, "method": method::INITIALIZE,
        "params": {"protocolVersion": 1,
            "_meta": {"sh.uniji/initialize": {"version": "0.1.1"}}}}),
    )
    .await;
}

async fn next_unhurried(hub: &mut Hubbed) -> Value {
    let line = tokio::time::timeout(LATE_BY * 2, hub.source.next_incoming()).await;
    let Ok(Incoming::Line(line)) = line else {
        panic!("the hub sends nothing: {line:?}");
    };
    serde_json::from_str(&line).unwrap()
}

#[tokio::test(start_paused = true)]
async fn a_link_lost_during_a_repeated_handshake_is_pushed_and_keeps_its_agents() {
    let mut hub = Hubbed::serving(&[], &[(ONCE, &[]), (SILENT, &[])]);
    send_greeting(&mut hub).await;
    assert_eq!(next_unhurried(&mut hub).await["id"], 0);

    send_greeting(&mut hub).await;
    let pushed = next_unhurried(&mut hub).await;
    let accepted = next_unhurried(&mut hub).await;

    assert_eq!(pushed["method"], notification::BACKEND_CHANGED, "{pushed}");
    assert_eq!(pushed["params"]["backend"]["link"], "reconnecting");
    let lost = &accepted.pointer(ADVERTISED).unwrap()[1];
    assert_eq!(
        (&lost["name"], &lost["available"]),
        (&json!("once/claude"), &json!(false)),
        "{accepted}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_late_backend_lost_again_keeps_its_agents() {
    let mut hub = Hubbed::serving(&[], &[(LATE, &["late-1"])]);
    send_greeting(&mut hub).await;
    assert_eq!(next_unhurried(&mut hub).await["id"], 0);
    let live = next_unhurried(&mut hub).await;
    assert_eq!(live["params"]["backend"]["link"], "live");
    listed(&mut hub).await;
    hub.send(
        &json!({"jsonrpc": "2.0", "id": 1, "method": method::SET_TITLE,
        "params": {"sessionId": "late-1", "title": STOP}}),
    )
    .await;
    backend_changed(&mut hub).await;

    let (agents, _) = call(&mut hub, 2, method::LIST_AGENTS, Value::Null).await;

    assert_eq!(
        names(&agents, "/result/agents", "available"),
        [json!(true), json!(false)]
    );
}

/// A hub relaying what `source` declares, with what `secrets` holds, each server in memory.
fn configured(source: &str, secrets: &str) -> Hubbed {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("secrets.json");
    std::fs::write(&path, secrets).unwrap();
    let config =
        uniji_config::UserConfig::parse(source, std::path::Path::new("config.toml")).unwrap();
    let connectors = Connectors::new().with(MEMORY, |declared: Declared| async move {
        assert_eq!(declared.credential.token.as_deref(), Some("t"));
        let link: Box<dyn Link> = Box::new(server("beta", &["beta-1"], Received::default()));
        Ok(link)
    });
    let relays = Relays::read(
        Arc::new(connectors),
        &config.backends,
        &SecretStore::at(&path),
    );
    let core = Box::new(server(CORE, &["own"], Received::default()));
    Hubbed::relaying(core, relays, HashMap::new())
}

const THREE: &str = "[servers.beta]\nkind = \"memory\"\naddress = \"b\"\nrelay = true\n\
    [servers.bare]\nkind = \"memory\"\naddress = \"c\"\nrelay = true\n\
    [servers.direct]\nkind = \"memory\"\naddress = \"d\"\n\
    [servers.resting]\nkind = \"memory\"\naddress = \"e\"\nrelay = true\noff = true\n";

#[tokio::test]
async fn a_relayed_server_without_a_credential_is_down_naming_it_and_the_others_are_served() {
    let mut hub = configured(THREE, r#"{"servers": {"beta": {"token": "t"}}}"#);

    let accepted = greet(&mut hub).await;

    let backends = accepted.pointer(BACKENDS).unwrap().as_array().unwrap();
    let links: Vec<_> = backends
        .iter()
        .map(|backend| {
            (
                backend["id"].as_str().unwrap(),
                backend["link"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(links, [(CORE, "live"), ("bare", "down"), ("beta", "live")]);
    let reason = backends[1]["reason"].as_str().unwrap();
    assert!(
        reason.contains("bare") && reason.contains("uniji server add bare`"),
        "{reason}"
    );
    assert_eq!(
        listed_ids(&listed(&mut hub).await),
        [json!("own"), json!("beta-1")]
    );
}

#[tokio::test]
async fn a_relayed_vscode_needs_no_credential_and_no_readable_secrets() {
    for secrets in [r#"{"servers": {}}"#, r#"{"servers": "hunter2"}"#] {
        let mut hub = configured(
            "[servers.editor]\nkind = \"vscode\"\nrelay = true\n",
            secrets,
        );
        let accepted = greet(&mut hub).await;
        let editor = &accepted.pointer(BACKENDS).unwrap()[1];
        assert_eq!(
            editor["reason"], "this build leaves out vscode servers",
            "it is dialled: {editor}"
        );
    }
}

#[tokio::test]
async fn unreadable_secrets_leave_every_relayed_server_down_and_quote_nothing() {
    let mut hub = configured(THREE, r#"{"servers": "hunter2"}"#);

    let accepted = greet(&mut hub).await;

    for backend in &accepted.pointer(BACKENDS).unwrap().as_array().unwrap()[1..] {
        assert_eq!(backend["link"], "down", "{backend}");
        let reason = backend["reason"].as_str().unwrap();
        assert!(reason.contains("secrets.json"), "{reason}");
        assert!(!reason.contains("hunter2"), "{reason}");
    }
}

#[tokio::test]
async fn a_connection_that_greets_no_relayed_server_opens_no_link_to_one() {
    let opened = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&opened);
    let connectors = Connectors::new().with(MEMORY, move |_: Declared| {
        counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let link: Box<dyn Link> = Box::new(server("beta", &["beta-1"], Received::default()));
        async move { Ok(link) }
    });
    let connectors = Arc::new(connectors);
    for (profile, links) in [("trusted", 0), ("client", 1)] {
        let declared = Declared {
            id: BackendId::from("beta"),
            backend: serde_json::from_value(json!({"kind": "memory", "address": "b"})).unwrap(),
            credential: Credential::default(),
        };
        let relays = Relays::new(Arc::clone(&connectors), vec![declared]);
        let core = Box::new(server(CORE, &["own"], Received::default()));
        let mut hub = Hubbed::relaying(core, relays, HashMap::new());
        handshake(&mut hub, profile).await;
        listed(&mut hub).await;
        assert_eq!(
            opened.load(std::sync::atomic::Ordering::SeqCst),
            links,
            "{profile}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_connections_first_list_leaves_out_a_slow_relay_within_the_connect_budget() {
    let mut hub = Hubbed::serving(&["core-1"], &[(SLOW, &["slow-1"])])
        .greeted()
        .await;
    let started = tokio::time::Instant::now();

    let (listed, _) = call(&mut hub, 1, method::LIST_SESSIONS, json!({})).await;

    assert!(started.elapsed() < SLOW_BY, "{:?}", started.elapsed());
    assert_eq!(
        names(&listed, "/result/sessions", "sessionId"),
        [json!("core-1")]
    );
    assert_eq!(
        listed["result"]["_meta"]["sh.uniji/sessionList"]["partial"],
        true
    );
}

#[tokio::test(start_paused = true)]
async fn a_later_list_waits_for_a_slow_relay() {
    let mut hub = Hubbed::serving(&["core-1"], &[(SLOW, &["slow-1"])])
        .greeted()
        .await;
    call(&mut hub, 1, method::LIST_SESSIONS, json!({})).await;

    let (listed, _) = call(&mut hub, 2, method::LIST_SESSIONS, json!({})).await;

    assert_eq!(
        names(&listed, "/result/sessions", "sessionId"),
        [json!("core-1"), json!("slow-1")]
    );
}
