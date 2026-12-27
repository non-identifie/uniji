//! A hub pushes for the relayed servers that do not push themselves, read off a watch link
//! with no client connected. Each relayed server is a daemon in process, its greeting
//! rewritten to say whether it serves push.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::TcpListener;
use uniji_client::backends::{Connectors, Declared};
use uniji_client::hub::Relays;
use uniji_client::{ChannelLink, Link};
use uniji_config::{BackendKind, Credential};
use uniji_daemon::ipc::{handle_daemon_request, handle_request};
use uniji_daemon::push::{Timings, follow_relays};
use uniji_daemon::state::{SharedState, TurnControl};
use uniji_daemon::testing::{Gate, brief_stub_runner, harness_pushing};
use uniji_daemon::transport::{ByteLines, ByteSink};
use uniji_protocol::daemon::{DaemonRequest, NeedsUserRequest};
use uniji_protocol::meta::key;
use uniji_protocol::{
    method,
    prompt::{PromptRequest, PromptRequestExt},
    push::{PushEvent, PushRegisterRequest},
    request::ClientRequest,
    session::{NewSessionRequest, NewSessionResponse, SessionId},
};

use crate::hub::Client;
use crate::relayed_tools::bound;

/// Generous, since only a failure waits it out and the gate runs under load.
const SOON: Duration = Duration::from_secs(30);
/// Long enough for the watch link to read a running turn before the test ends it.
const SEEN: Duration = Duration::from_secs(1);
const NEVER: Duration = Duration::from_millis(500);
const QUICK: Timings = Timings {
    hold: Duration::from_millis(50),
    debounce: Duration::from_millis(50),
    request_timeout: Duration::from_millis(300),
};
const RELAYED: BackendKind = BackendKind::named("relayed");

/// What a relayed server's greeting says of push.
#[derive(Clone, Copy)]
enum Greeting {
    /// Nothing, as a translator whose backend has no push companion.
    Translator,
    /// The daemon's own, as a relayed daemon sends it.
    Daemon,
    /// A version, as a translator sends while its backend's push companion answers.
    Companion,
}

struct Server {
    state: Arc<SharedState>,
    turn: Gate,
    _dir: tempfile::TempDir,
}

impl Server {
    fn start(name: &'static str) -> Self {
        let dir = tempfile::tempdir().expect("a temp dir");
        let turn = Gate::closed();
        let (state, _events) = harness_pushing(
            dir.path(),
            vec![(
                "stub".to_string(),
                brief_stub_runner(name, Some(turn.clone())),
            )],
            QUICK,
        );
        Self {
            state,
            turn,
            _dir: dir,
        }
    }

    /// Runs one turn on a new session, held open until the hub's watch link has read it.
    async fn turn(&self) -> SessionId {
        let session = self.session().await;
        self.starts_a_turn(&session).await;
        tokio::time::sleep(SEEN).await;
        self.turn.open();
        self.until(&session, false).await;
        session
    }

    async fn session(&self) -> SessionId {
        let created = handle_request(
            ClientRequest::NewSession(NewSessionRequest::default()),
            &self.state,
        )
        .await
        .expect("the adapter starts");
        serde_json::from_value::<NewSessionResponse>(created)
            .expect("decodes")
            .session_id
            .to_string()
    }

    async fn starts_a_turn(&self, session: &SessionId) {
        let prompting = Arc::clone(&self.state);
        let prompted = session.clone();
        tokio::spawn(async move {
            let _ = handle_request(
                ClientRequest::Prompt(PromptRequest::text(prompted, "go".to_string())),
                &prompting,
            )
            .await;
        });
        self.until(session, true).await;
    }

    /// Ends the running turn on `session`, holding the next one.
    async fn ends_its_turn(&self, session: &SessionId) {
        self.turn.open();
        self.until(session, false).await;
        self.turn.close();
    }

    async fn until(&self, session: &str, running: bool) {
        tokio::time::timeout(SOON, async {
            loop {
                let now = self.state.sessions.lock().await[session]
                    .turn
                    .as_ref()
                    .is_some_and(TurnControl::is_running);
                if now == running {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{session} never reads running: {running}"));
    }
}

/// A link to `server` whose `initialize` answer says of push what `greeting` says.
fn linked(server: Arc<SharedState>, greeting: Greeting) -> ChannelLink {
    let (hub_side, server_side) = ChannelLink::pair();
    let (ours, theirs) = tokio::io::duplex(1 << 20);
    let (read, write) = tokio::io::split(theirs);
    tokio::spawn(uniji_daemon::ipc::serve_connection(
        ByteLines::new(read),
        ByteSink(write),
        server,
    ));
    let (from_server, mut to_server) = tokio::io::split(ours);
    let (mut sink, mut source) = Box::new(server_side).split();
    tokio::spawn(async move {
        while let uniji_client::Incoming::Line(line) = source.next_incoming().await {
            let line = format!("{line}\n");
            if to_server.write_all(line.as_bytes()).await.is_err() {
                return;
            }
        }
    });
    tokio::spawn(async move {
        let mut lines = BufReader::new(from_server).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            let mut frame: Value = serde_json::from_str(&line).expect("json");
            if frame["result"].get("protocolVersion").is_some() {
                greet(&mut frame["result"], greeting);
            }
            if sink.send_line(&frame.to_string()).await.is_err() {
                return;
            }
        }
    });
    hub_side
}

fn greet(value: &mut Value, greeting: Greeting) {
    let Some(object) = value.as_object_mut() else {
        return;
    };
    if object.contains_key(key::PUSH) {
        match greeting {
            Greeting::Translator => {
                object.remove(key::PUSH);
            }
            Greeting::Daemon => {}
            Greeting::Companion => {
                object.insert(key::PUSH.to_string(), json!({"version": "0.1.0"}));
            }
        }
    }
    for nested in object.values_mut() {
        greet(nested, greeting);
    }
}

fn relay(hub: &Arc<SharedState>, servers: &[(&str, &Server, Greeting)]) {
    let held: HashMap<String, (Arc<SharedState>, Greeting)> = servers
        .iter()
        .map(|(id, server, greeting)| ((*id).to_string(), (Arc::clone(&server.state), *greeting)))
        .collect();
    let connectors = Connectors::new().with(RELAYED, move |declared: Declared| {
        let (state, greeting) = held[&declared.id.0].clone();
        let link: Box<dyn Link> = Box::new(linked(state, greeting));
        async move { Ok(link) }
    });
    let declared = servers
        .iter()
        .map(|(id, _, _)| Declared {
            id: (*id).into(),
            backend: serde_json::from_value(json!({"kind": "relayed", "address": id}))
                .expect("a server table"),
            credential: Credential::default(),
        })
        .collect();
    assert!(
        hub.relays
            .relay(Relays::new(Arc::new(connectors), declared))
    );
    follow_relays(hub);
}

#[derive(Clone, Default)]
struct PushService {
    url: String,
    events: Arc<Mutex<VecDeque<String>>>,
}

impl PushService {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("binds");
        let service = Self {
            url: format!("http://{}", listener.local_addr().expect("bound")),
            ..Self::default()
        };
        let events = Arc::clone(&service.events);
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(record(stream, Arc::clone(&events)));
            }
        });
        service
    }

    fn events(&self) -> Vec<String> {
        self.events
            .lock()
            .expect("unpoisoned")
            .iter()
            .cloned()
            .collect()
    }

    async fn until_pushed(&self, count: usize) {
        tokio::time::timeout(SOON, async {
            while self.events().len() < count {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{count} pushes, got {:?}", self.events()));
    }
}

async fn record(stream: tokio::net::TcpStream, events: Arc<Mutex<VecDeque<String>>>) {
    let mut reader = BufReader::new(stream);
    let mut length = 0;
    loop {
        let mut header = String::new();
        reader.read_line(&mut header).await.expect("a header");
        if header.trim().is_empty() {
            break;
        }
        if let Some((name, value)) = header.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            length = value.trim().parse().expect("a length");
        }
    }
    let mut body = vec![0; length];
    reader.read_exact(&mut body).await.expect("a body");
    let body: Value = serde_json::from_slice(&body).expect("json");
    events
        .lock()
        .expect("unpoisoned")
        .push_back(body["event"].as_str().expect("an event").to_string());
    let reply = "HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n";
    let _ = reader.get_mut().write_all(reply.as_bytes()).await;
}

/// A hub with no client connected, its phone registered with `service`.
async fn hub(service: &PushService) -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("a temp dir");
    let (state, _events) = harness_pushing(
        dir.path(),
        vec![("stub".to_string(), brief_stub_runner("core", None))],
        QUICK,
    );
    state
        .push
        .register(
            PushRegisterRequest {
                push_url: service.url.clone(),
                send_token: "token".to_string(),
                events: vec![
                    PushEvent::NeedsUser,
                    PushEvent::Finished,
                    PushEvent::Failed,
                    PushEvent::Lost,
                ],
                key: None,
            },
            None,
        )
        .await
        .expect("registered");
    (state, dir)
}

#[tokio::test]
async fn a_relayed_translators_turn_ending_pushes_once() {
    let service = PushService::start().await;
    let (hub, _dir) = hub(&service).await;
    let translator = Server::start("translator");
    relay(&hub, &[("translator", &translator, Greeting::Translator)]);

    translator.turn().await;
    service.until_pushed(1).await;
    tokio::time::sleep(NEVER).await;

    assert_eq!(service.events(), ["finished"]);
}

#[tokio::test]
async fn a_relayed_daemon_and_a_server_with_a_push_companion_push_themselves() {
    let service = PushService::start().await;
    let (hub, _dir) = hub(&service).await;
    let daemon = Server::start("daemon");
    let companion = Server::start("companion");
    let translator = Server::start("translator");
    relay(
        &hub,
        &[
            ("daemon", &daemon, Greeting::Daemon),
            ("companion", &companion, Greeting::Companion),
            ("translator", &translator, Greeting::Translator),
        ],
    );

    daemon.turn().await;
    companion.turn().await;
    translator.turn().await;
    service.until_pushed(1).await;
    tokio::time::sleep(NEVER).await;

    assert_eq!(
        service.events(),
        ["finished"],
        "only the translator's turn, the last, pushes"
    );
}

const REASON: &str = "Pull request ready to merge";

/// The agent of `session` asks for a person during its turn, which then ends; answers the call.
async fn asks_in_a_turn(hub: &Arc<SharedState>, server: &Server, session: &SessionId) -> Value {
    let request = NeedsUserRequest {
        token: bound(hub, session),
        reason: REASON.to_string(),
        details: None,
    };
    let answer = handle_daemon_request(DaemonRequest::NeedsUser(request), hub)
        .await
        .expect("asked");
    server.ends_its_turn(session).await;
    answer
}

#[tokio::test]
async fn a_relayed_sessions_request_pushes_once_unless_its_server_pushes_itself() {
    let service = PushService::start().await;
    let (hub, _dir) = hub(&service).await;
    let companion = Server::start("companion");
    let translator = Server::start("translator");
    relay(
        &hub,
        &[
            ("companion", &companion, Greeting::Companion),
            ("translator", &translator, Greeting::Translator),
        ],
    );

    for server in [&companion, &translator] {
        let session = server.session().await;
        server.starts_a_turn(&session).await;
        asks_in_a_turn(&hub, server, &session).await;
    }
    service.until_pushed(1).await;
    tokio::time::sleep(NEVER).await;

    assert_eq!(service.events(), ["needsUser"], "the translator's alone");
}

#[tokio::test]
async fn a_relayed_reason_repeated_pushes_nothing_once_dismissed_and_again_once_a_person_wrote() {
    let service = PushService::start().await;
    let (hub, _dir) = hub(&service).await;
    let translator = Server::start("translator");
    relay(&hub, &[("translator", &translator, Greeting::Translator)]);
    let session = translator.session().await;
    translator.starts_a_turn(&session).await;
    asks_in_a_turn(&hub, &translator, &session).await;
    service.until_pushed(1).await;
    let mut person = Client::to(&hub).await;
    let resumed = json!({"sessionId": session});
    person.call(method::RESUME, resumed).await;
    let dismissal = json!({"sessionId": session, "reason": REASON});
    person.call(method::DISMISS_ATTENTION, dismissal).await;

    translator.starts_a_turn(&session).await;
    let answer = asks_in_a_turn(&hub, &translator, &session).await;
    assert_eq!(answer, json!({"dismissed": true}));
    tokio::time::sleep(NEVER).await;
    assert_eq!(service.events(), ["needsUser"], "not even a finish");

    let prompt = PromptRequest::text(session.clone(), "go on".to_string());
    let prompt = serde_json::to_value(prompt).expect("encodes");
    let asked = person.ask(method::PROMPT, prompt).await;
    translator.until(&session, true).await;
    person.answer(asked).await;
    let answer = asks_in_a_turn(&hub, &translator, &session).await;
    assert_eq!(answer, json!({}));
    service.until_pushed(2).await;
    assert_eq!(service.events(), ["needsUser", "needsUser"]);
}

#[tokio::test]
async fn a_turn_queued_behind_a_relayed_request_pushes_its_own_end_and_no_request() {
    let service = PushService::start().await;
    let (hub, _dir) = hub(&service).await;
    let translator = Server::start("translator");
    relay(&hub, &[("translator", &translator, Greeting::Translator)]);
    let session = translator.session().await;
    translator.starts_a_turn(&session).await;
    let queued = tokio::spawn({
        let server = Arc::clone(&translator.state);
        let prompt = PromptRequest::text(session.clone(), "and the docs".to_string());
        async move { handle_request(ClientRequest::Prompt(prompt), &server).await }
    });
    tokio::time::timeout(SOON, async {
        while translator.state.sessions.lock().await[&session]
            .turn
            .as_ref()
            .map(TurnControl::accepted_turns)
            != Some(2)
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the prompt waits behind the turn");
    let request = NeedsUserRequest {
        token: bound(&hub, &session),
        reason: REASON.to_string(),
        details: None,
    };
    handle_daemon_request(DaemonRequest::NeedsUser(request), &hub)
        .await
        .expect("asked");

    translator.turn.open();
    queued.await.expect("joins").expect("accepted");
    service.until_pushed(1).await;
    tokio::time::sleep(NEVER).await;

    assert_eq!(service.events(), ["finished"]);
}
