//! Signing an agent in and out: the protocol's accounts page § An agent's sign-in.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use agent_client_protocol::util::MatchDispatch;
use agent_client_protocol::v1;
use agent_client_protocol::v1::schema::{
    AgentAuthCapabilities, AgentCapabilities, AuthAccount, AuthMethod, AuthMethodAgent,
    AuthMethodTerminal, AuthState, AuthStatusCapabilities, AuthStatusRequest, AuthStatusResponse,
    AuthStatusUpdateNotification, AuthenticateRequest, AuthenticateResponse,
    CompleteElicitationNotification, CreateElicitationRequest, ElicitationFormMode,
    ElicitationRequestScope, ElicitationSchema, ElicitationUrlMode, InitializeRequest,
    InitializeResponse, LogoutCapabilities, LogoutRequest, LogoutResponse, NewSessionRequest,
    NewSessionResponse,
};
use agent_client_protocol::{Agent, Client, ConnectTo, Error};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::net::UnixStream;
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::mpsc;
use uniji_daemon::acp::run_agent_connection;
use uniji_daemon::adapter::{AdapterCtx, AdapterRunner};
use uniji_daemon::ipc;
use uniji_daemon::proxy::TraceLog;
use uniji_daemon::testing::harness_at;
use uniji_protocol::initialize::InitializeRequestExt as _;
use uniji_protocol::initialize::{Implementation, InitializeRequest as Greeting};

const SOON: Duration = Duration::from_secs(5);
const STATUS: &str = "_sh.uniji/auth/status";
const LOGIN: &str = "_sh.uniji/auth/login";
const LOGOUT: &str = "_sh.uniji/auth/logout";
const CHANGED: &str = "_sh.uniji/auth/changed";
const AGENTS_PAGE: &str = "agents-page";

#[derive(Clone, Copy, PartialEq)]
enum Serves {
    Everything,
    /// Neither `auth/status` nor `logout`.
    SignInAlone,
    /// Everything, with an `auth/status` and a `logout` it never finishes.
    NoAnswer,
    /// Everything, with an `auth/status` it fails once it has pushed a reading.
    FailingStatus,
}

type Heard = mpsc::UnboundedSender<String>;

async fn authenticated(
    request: AuthenticateRequest,
    responder: v1::Responder<AuthenticateResponse>,
    cx: v1::ConnectionTo<Client>,
    heard: Heard,
) -> Result<(), Error> {
    let method = request.method_id.0.to_string();
    let _ = heard.send(format!("authenticate {method}"));
    let scope = ElicitationRequestScope::new(responder.id().clone());
    let asked = match method.as_str() {
        "browser" => CreateElicitationRequest::new(
            ElicitationUrlMode::new(scope, AGENTS_PAGE, "https://example.com/authorize"),
            "Sign in",
        ),
        "form" => CreateElicitationRequest::new(
            ElicitationFormMode::new(scope, ElicitationSchema::default()),
            "Your key",
        ),
        "waiting" => {
            responder.cancellation().cancelled().await;
            let _ = heard.send("cancelled".to_string());
            return responder.respond_with_result(Err(Error::request_cancelled()));
        }
        _ => return responder.respond_with_result(Err(Error::new(-32603, "no account"))),
    };
    let answer = cx.send_request(asked).block_task().await;
    let _ = heard.send(match &answer {
        Ok(answer) => json!(answer)["action"].to_string(),
        Err(error) => i32::from(error.code).to_string(),
    });
    cx.send_notification(CompleteElicitationNotification::new(AGENTS_PAGE))?;
    for state in [AuthState::Unknown, AuthState::Authenticated] {
        cx.send_notification(
            AuthStatusUpdateNotification::new(state).accounts(vec![AuthAccount::new("Max")]),
        )?;
    }
    responder.respond(AuthenticateResponse::new())
}

async fn never_answered<T: agent_client_protocol::JsonRpcResponse>(
    responder: agent_client_protocol::Responder<T>,
    heard: Heard,
) -> Result<(), Error> {
    responder.cancellation().cancelled().await;
    let _ = heard.send("cancelled".to_string());
    responder.respond_with_result(Err(Error::request_cancelled()))
}

fn signing_agent(serves: Serves, heard: Heard) -> impl ConnectTo<Client> + use<> {
    let mut auth = AgentAuthCapabilities::new();
    if serves != Serves::SignInAlone {
        auth = auth
            .status(AuthStatusCapabilities::new())
            .logout(LogoutCapabilities::new());
    }
    Agent.v1().name("signing-agent").on_receive_dispatch(
        async move |dispatch: v1::Dispatch, cx: v1::ConnectionTo<Client>| {
            MatchDispatch::new(dispatch.into_raw())
                .if_request(async |request: InitializeRequest, responder| {
                    let described =
                        AuthMethodAgent::new("browser", "Browser").description("Opens a page".to_string());
                    responder.respond(
                        InitializeResponse::new(request.protocol_version)
                            .agent_capabilities(AgentCapabilities::new().auth(auth.clone()))
                            .auth_methods(vec![
                                AuthMethod::Agent(described),
                                AuthMethod::Agent(AuthMethodAgent::new("waiting", "Waiting")),
                                AuthMethod::Agent(AuthMethodAgent::new("form", "Form")),
                                AuthMethod::Agent(AuthMethodAgent::new("broken", "Broken")),
                                AuthMethod::Terminal(AuthMethodTerminal::new("cli", "Terminal")),
                            ]),
                    )
                })
                .await
                .if_request(async |_: NewSessionRequest, responder| {
                    responder.respond(NewSessionResponse::new("s-1"))
                })
                .await
                .if_request(async |_: AuthStatusRequest, responder: agent_client_protocol::Responder<AuthStatusResponse>| {
                    match serves {
                        Serves::NoAnswer => {
                            let _ = heard.send("status".to_string());
                            return cx.clone().spawn(never_answered(responder, heard.clone()));
                        }
                        Serves::FailingStatus => {
                            cx.send_notification(AuthStatusUpdateNotification::new(
                                AuthState::Authenticated,
                            ))?;
                            return responder.respond_with_result(Err(Error::new(-32603, "no reading")));
                        }
                        Serves::Everything | Serves::SignInAlone => {}
                    }
                    responder.respond(
                        AuthStatusResponse::new(AuthState::Authenticated)
                            .accounts(vec![AuthAccount::new("Max")]),
                    )
                })
                .await
                .if_request(async |_: LogoutRequest, responder: agent_client_protocol::Responder<LogoutResponse>| {
                    let _ = heard.send("logout".to_string());
                    if serves == Serves::NoAnswer {
                        return cx.clone().spawn(never_answered(responder, heard.clone()));
                    }
                    responder.respond(LogoutResponse::new())
                })
                .await
                .if_request(
                    async |request: AuthenticateRequest,
                           responder: agent_client_protocol::Responder<
                        AuthenticateResponse,
                    >| {
                        let (cx, heard) = (cx.clone(), heard.clone());
                        let responder = responder.into_protocol()?;
                        cx.clone()
                            .spawn(authenticated(request, responder, cx, heard))
                    },
                )
                .await
                .if_response_to::<CreateElicitationRequest, _>(async |result, router| {
                    router.route_with_result(result)
                })
                .await
                .otherwise_ignore()
        },
        agent_client_protocol::on_receive_dispatch!(),
    )
}

fn signing_runner(serves: Serves, heard: Heard) -> AdapterRunner {
    Arc::new(move |ctx: AdapterCtx| {
        let heard = heard.clone();
        Box::pin(async move {
            let _ = heard.send("started".to_string());
            run_agent_connection(
                ctx.name,
                ctx.generation,
                signing_agent(serves, heard),
                TraceLog::new(),
                ctx.cmd_rx,
                ctx.state,
                ctx.ready,
            )
            .await
        })
    })
}

struct Daemon {
    socket: PathBuf,
    dir: tempfile::TempDir,
    heard: mpsc::UnboundedReceiver<String>,
}

impl Daemon {
    async fn running(serves: Serves) -> Self {
        let dir = tempfile::tempdir().expect("temp dir");
        let (tell, heard) = mpsc::unbounded_channel();
        let (state, _events) = harness_at(
            dir.path().to_path_buf(),
            vec![("claude".to_string(), signing_runner(serves, tell))],
        );
        let socket = dir.path().join("daemon.sock");
        let path = socket.clone();
        tokio::spawn(async move {
            let _ = ipc::serve(path, state).await;
        });
        tokio::time::timeout(SOON, async {
            while UnixStream::connect(&socket).await.is_err() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the daemon listens");
        Self { socket, dir, heard }
    }

    async fn heard(&mut self) -> String {
        tokio::time::timeout(SOON, self.heard.recv())
            .await
            .expect("the agent hears it in time")
            .expect("the agent is there")
    }

    async fn connect(&self, opens_pages: bool) -> Wire {
        let mut greeting = json!(Greeting::uniji_client(Implementation::new("other", "0")));
        greeting["capabilities"]["elicitation"] = if opens_pages {
            json!({"url": {}})
        } else {
            json!({})
        };
        let (read, write) = UnixStream::connect(&self.socket)
            .await
            .expect("connects")
            .into_split();
        let mut wire = Wire {
            lines: BufReader::new(read).lines(),
            write,
            next_id: 1,
            heard: Vec::new(),
        };
        let agreed = wire.asked("initialize", greeting).await;
        let declared = &agreed["result"]["capabilities"]["_meta"]["sh.uniji/auth"];
        assert_eq!(declared, &json!({}), "{agreed}");
        wire
    }

    /// A connection whose agent already runs.
    async fn bound(&mut self, opens_pages: bool) -> Wire {
        let mut wire = self.connect(opens_pages).await;
        let cwd = self.dir.path().to_path_buf();
        let made = wire.asked("session/new", json!({"cwd": cwd})).await;
        assert!(made["result"]["sessionId"].is_string(), "{made}");
        assert_eq!(self.heard().await, "started");
        wire
    }
}

struct Wire {
    lines: Lines<BufReader<OwnedReadHalf>>,
    write: OwnedWriteHalf,
    next_id: i64,
    heard: Vec<Value>,
}

impl Wire {
    async fn send(&mut self, mut frame: Value) {
        frame["jsonrpc"] = json!("2.0");
        self.write
            .write_all(format!("{frame}\n").as_bytes())
            .await
            .expect("writes");
    }

    async fn next_frame(&mut self) -> Value {
        let line = tokio::time::timeout(SOON, self.lines.next_line())
            .await
            .expect("the daemon speaks in time")
            .expect("reads")
            .expect("the connection stays open");
        serde_json::from_str(&line).expect("json")
    }

    async fn ask(&mut self, method: &str, params: Value) -> i64 {
        let id = self.next_id;
        self.next_id += 1;
        self.send(json!({"id": id, "method": method, "params": params}))
            .await;
        id
    }

    async fn response(&mut self, id: i64) -> Value {
        loop {
            let frame = self.next_frame().await;
            if frame.get("method").is_none() && frame["id"] == id {
                return frame;
            }
            self.heard.push(frame);
        }
    }

    async fn asked(&mut self, method: &str, params: Value) -> Value {
        let id = self.ask(method, params).await;
        self.response(id).await
    }

    async fn login(&mut self, method_id: &str) -> i64 {
        self.ask(LOGIN, json!({"agent": "claude", "methodId": method_id}))
            .await
    }

    async fn told(&mut self, method: &str) -> Value {
        if let Some(at) = self
            .heard
            .iter()
            .position(|frame| frame["method"] == method)
        {
            return self.heard.remove(at);
        }
        loop {
            let frame = self.next_frame().await;
            if frame["method"] == method {
                return frame;
            }
            self.heard.push(frame);
        }
    }
}

fn claude() -> Value {
    json!({"agent": "claude"})
}

#[tokio::test]
async fn a_status_is_the_agents_reading_with_the_ways_to_sign_it_in() {
    let mut daemon = Daemon::running(Serves::Everything).await;
    let mut wire = daemon.bound(false).await;

    let status = wire.asked(STATUS, claude()).await["result"].clone();

    assert_eq!(status["state"], "authenticated", "{status}");
    assert_eq!(status["accounts"][0]["label"], "Max");
    assert_eq!(status["signOut"], true);
    assert_eq!(status["seq"], 0);
    assert_eq!(
        status["methods"][0],
        json!({"methodId": "browser", "name": "Browser", "description": "Opens a page",
            "kind": "agent"})
    );
    assert_eq!(
        status["methods"][4],
        json!({"methodId": "cli", "name": "Terminal", "kind": "terminal"})
    );
}

#[tokio::test]
async fn an_agent_with_no_live_connection_reads_unknown_and_is_not_started() {
    let mut daemon = Daemon::running(Serves::Everything).await;
    let mut wire = daemon.connect(false).await;

    let status = wire.asked(STATUS, claude()).await;

    assert_eq!(
        status["result"],
        json!({"state": "unknown", "methods": [], "signOut": false, "seq": 0})
    );
    assert!(daemon.heard.try_recv().is_err(), "the agent stays down");
}

#[tokio::test]
async fn an_agent_that_serves_no_status_still_lists_its_methods() {
    let mut daemon = Daemon::running(Serves::SignInAlone).await;
    let mut wire = daemon.bound(false).await;

    let status = wire.asked(STATUS, claude()).await["result"].clone();

    assert_eq!(status["state"], "unknown", "{status}");
    assert_eq!(status["methods"].as_array().map(Vec::len), Some(5));
    assert_eq!(status["signOut"], false);
    let refused = wire.asked(LOGOUT, claude()).await;
    assert_eq!(refused["error"]["code"], -32601, "{refused}");
}

#[tokio::test]
async fn an_agent_the_daemon_does_not_declare_is_refused() {
    let daemon = Daemon::running(Serves::Everything).await;
    let mut wire = daemon.connect(false).await;
    for (method, params) in [
        (STATUS, json!({"agent": "nobody"})),
        (LOGIN, json!({"agent": "nobody", "methodId": "browser"})),
        (LOGOUT, json!({"agent": "nobody"})),
    ] {
        let refused = wire.asked(method, params).await;
        assert_eq!(refused["error"]["code"], -32602, "{method}: {refused}");
    }
}

#[tokio::test]
async fn a_login_starts_the_agent_and_its_page_reaches_only_the_caller() {
    let mut daemon = Daemon::running(Serves::Everything).await;
    let mut other = daemon.connect(true).await;
    let mut caller = daemon.connect(true).await;

    let login = caller.login("browser").await;

    assert_eq!(daemon.heard().await, "started");
    assert_eq!(daemon.heard().await, "authenticate browser");
    let page = caller.told("elicitation/create").await;
    assert_eq!(page["params"]["requestId"], login, "{page}");
    assert_eq!(page["params"]["mode"], "url");
    assert_eq!(page["params"]["url"], "https://example.com/authorize");
    assert_eq!(page["params"]["message"], "Sign in");
    let shown = page["params"]["elicitationId"].clone();
    assert_ne!(shown, AGENTS_PAGE, "the id is the daemon's own");

    caller
        .send(json!({"id": page["id"], "result": {"action": "accept"}}))
        .await;
    assert_eq!(daemon.heard().await, "\"accept\"");
    let completed = caller.told("elicitation/complete").await;
    assert_eq!(completed["params"]["elicitationId"], shown);
    assert_eq!(caller.response(login).await["result"], json!({}));

    other.asked("session/list", json!({})).await;
    let leaked = other.heard.iter().any(|frame| {
        frame["method"]
            .as_str()
            .is_some_and(|m| m.starts_with("elicitation/"))
    });
    assert!(!leaked, "{:?}", other.heard);
}

#[tokio::test]
async fn a_page_the_client_cannot_answer_is_cancelled_to_the_agent() {
    let mut daemon = Daemon::running(Serves::Everything).await;
    let mut wire = daemon.bound(true).await;
    wire.login("browser").await;
    assert_eq!(daemon.heard().await, "authenticate browser");
    let page = wire.told("elicitation/create").await;

    wire.send(json!({"id": page["id"], "error": {"code": -32603, "message": "no browser"}}))
        .await;

    assert_eq!(daemon.heard().await, "\"cancel\"");
}

#[tokio::test]
async fn a_question_no_login_can_show_is_refused_to_the_agent() {
    let mut daemon = Daemon::running(Serves::Everything).await;
    let mut without_pages = daemon.bound(false).await;
    let mut with_pages = daemon.connect(true).await;
    without_pages.login("browser").await;
    assert_eq!(daemon.heard().await, "authenticate browser");
    assert_eq!(daemon.heard().await, "-32602");
    with_pages.login("form").await;
    assert_eq!(daemon.heard().await, "authenticate form");
    assert_eq!(daemon.heard().await, "-32602");
}

#[tokio::test]
async fn cancelling_a_login_cancels_the_agents_and_answers_request_cancelled() {
    let mut daemon = Daemon::running(Serves::Everything).await;
    let mut wire = daemon.bound(true).await;
    let login = wire.login("waiting").await;
    assert_eq!(daemon.heard().await, "authenticate waiting");
    let listed = wire.asked("session/list", json!({})).await;
    assert!(listed.get("result").is_some(), "served beside the login");

    wire.send(json!({"method": "$/cancel_request", "params": {"requestId": login}}))
        .await;

    let answered = wire.response(login).await;
    assert_eq!(answered["error"]["code"], -32800, "{answered}");
    assert_eq!(daemon.heard().await, "cancelled");
}

#[tokio::test]
async fn a_connection_that_drops_cancels_its_login() {
    let mut daemon = Daemon::running(Serves::Everything).await;
    let mut wire = daemon.bound(true).await;
    wire.login("waiting").await;
    assert_eq!(daemon.heard().await, "authenticate waiting");

    drop(wire);

    assert_eq!(daemon.heard().await, "cancelled");
}

#[tokio::test]
async fn a_login_the_agent_refuses_says_why_and_one_it_cannot_run_is_invalid() {
    let mut daemon = Daemon::running(Serves::Everything).await;
    let mut wire = daemon.bound(true).await;

    let login = wire.login("broken").await;
    let refused = wire.response(login).await;
    assert_eq!(
        refused["error"]["data"]["reason"], "agentFailed",
        "{refused}"
    );
    assert!(refused.to_string().contains("no account"), "{refused}");
    assert_eq!(daemon.heard().await, "authenticate broken");

    for method_id in ["cli", "nowhere"] {
        let login = wire.login(method_id).await;
        let refused = wire.response(login).await;
        assert_eq!(refused["error"]["code"], -32602, "{method_id}: {refused}");
    }
    assert!(daemon.heard.try_recv().is_err(), "the agent is not asked");
}

#[tokio::test]
async fn a_logout_signs_the_agent_out() {
    let mut daemon = Daemon::running(Serves::Everything).await;
    let mut wire = daemon.bound(false).await;
    assert_eq!(wire.asked(LOGOUT, claude()).await["result"], json!({}));
    assert_eq!(daemon.heard().await, "logout");
}

#[tokio::test]
async fn cancelling_a_status_or_a_logout_cancels_the_agents() {
    for (method, reached) in [(STATUS, "status"), (LOGOUT, "logout")] {
        let mut daemon = Daemon::running(Serves::NoAnswer).await;
        let mut wire = daemon.bound(false).await;
        let asked = wire.ask(method, claude()).await;
        assert_eq!(daemon.heard().await, reached);

        wire.send(json!({"method": "$/cancel_request", "params": {"requestId": asked}}))
            .await;

        assert_eq!(wire.response(asked).await["error"]["code"], -32800);
        assert_eq!(daemon.heard().await, "cancelled", "{method}");
    }
}

#[tokio::test]
async fn a_status_the_agent_fails_replaces_no_reading_pushed_meanwhile() {
    let mut daemon = Daemon::running(Serves::FailingStatus).await;
    let mut wire = daemon.bound(false).await;
    wire.asked("_sh.uniji/subscribe", json!({"topic": "auth"}))
        .await;

    let status = wire.asked(STATUS, claude()).await["result"].clone();

    let pushed = wire.told(CHANGED).await["params"].clone();
    assert_eq!(pushed["_meta"]["sh.uniji/seq"]["seq"], 1, "{pushed}");
    assert_eq!(
        (&status["state"], &status["seq"]),
        (&json!("unknown"), &json!(0)),
        "a client drops what is below the last it applied"
    );
}

#[tokio::test]
async fn every_reading_the_agent_pushes_is_numbered_on_the_auth_topic() {
    let mut daemon = Daemon::running(Serves::Everything).await;
    let mut wire = daemon.bound(true).await;
    let mut unsubscribed = daemon.connect(true).await;
    let subscribed = wire
        .asked("_sh.uniji/subscribe", json!({"topic": "auth"}))
        .await;
    assert_eq!(subscribed["result"], json!({"topic": "auth", "seq": 0}));

    wire.login("browser").await;
    let page = wire.told("elicitation/create").await;
    wire.send(json!({"id": page["id"], "result": {"action": "decline"}}))
        .await;

    for (state, seq) in [("unknown", 1), ("authenticated", 2)] {
        let changed = wire.told(CHANGED).await["params"].clone();
        assert_eq!(changed["agent"], "claude", "{changed}");
        assert_eq!(changed["state"], state);
        assert_eq!(changed["accounts"][0]["label"], "Max");
        assert_eq!(changed["_meta"]["sh.uniji/seq"]["seq"], seq, "{changed}");
    }
    let status = wire.asked(STATUS, claude()).await;
    assert_eq!(status["result"]["seq"], 2);
    unsubscribed.asked("session/list", json!({})).await;
    let leaked = unsubscribed
        .heard
        .iter()
        .any(|frame| frame["method"] == CHANGED);
    assert!(!leaked, "only a subscriber hears the topic");
}
