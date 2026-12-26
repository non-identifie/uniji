//! `mcp-tool` hooks, answered by a fake MCP server over stdio and over HTTP.

use std::convert::Infallible;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::broadcast;
use tokio::task::JoinSet;
use tracing_subscriber::layer::SubscriberExt as _;
use uniji_config::{SecretStore, UserConfig};
use uniji_daemon::agent_plugins::Found;
use uniji_daemon::declared_setup::DeclaredSetup;
use uniji_daemon::ipc::{handle_daemon_request, handle_request};
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{
    CancelLog, NewSessionLog, PromptLog, Wake, fixture_git, harness_hooked_calling,
    logging_stub_runner, waking_stub_runner,
};
use uniji_protocol::RpcError;
use uniji_protocol::daemon::{DaemonRequest, HookDecision, RunHooksRequest, RunHooksResponse};
use uniji_protocol::event::Event;
use uniji_protocol::prompt::{PromptRequest, PromptRequestExt};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{
    ArchiveSessionRequest, GenerateTitleRequest, NewSessionRequest, NewSessionResponse, NewWorktree,
};

const SOON: Duration = Duration::from_secs(10);
const SECRET: &str = "sk-\"kept\"-482913";

/// What a fake answers `tools/call` with. `TOKEN` in it is the secret the server was handed.
#[derive(Clone)]
enum Said {
    Result(Value),
    Hang,
    Exit,
}

fn text(said: &str) -> Said {
    Said::Result(json!({"content": [{"type": "text", "text": said}]}))
}

fn structured(said: &Value) -> Said {
    Said::Result(json!({
        "content": [{"type": "text", "text": "read the structured content"}],
        "structuredContent": said,
    }))
}

fn tool_error(said: &str) -> Said {
    Said::Result(json!({"content": [{"type": "text", "text": said}], "isError": true}))
}

fn initialized(id: &Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "result": {
        "protocolVersion": "2025-06-18",
        "capabilities": {"tools": {}},
        "serverInfo": {"name": "fake", "version": "0"},
    }})
}

/// A server that is a shell script in a directory of its own, told what to say by files there.
struct Stdio(tempfile::TempDir);

const SCRIPT: &str = r#"
cd "$1"
echo "$$" >> starts
while read -r line; do
  id=$(printf '%s' "$line" | jq -c .id)
  case $(printf '%s' "$line" | jq -r .method) in
    initialize) sed "s/ID/$id/" initialized ;;
    tools/call)
      printf '%s\n' "$line" >> calls
      if [ -e hang ]; then sleep 60; fi
      if [ -e exit ]; then exit 0; fi
      awk -v id="$id" '{ gsub(/"ID"/, id); at = index($0, "TOKEN");
        while (at) { $0 = substr($0, 1, at - 1) ENVIRON["GATE_TOKEN"] substr($0, at + 5); at = index($0, "TOKEN") }
        print }' result ;;
  esac
done
"#;

impl Stdio {
    fn new(said: Said) -> Self {
        let server = Self(tempfile::tempdir().expect("temp dir"));
        std::fs::write(server.path("server"), SCRIPT).expect("writes");
        let hello = initialized(&json!("ID"))
            .to_string()
            .replace("\"ID\"", "ID");
        std::fs::write(server.path("initialized"), hello + "\n").expect("writes");
        server.say(said);
        server
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.path().join(name)
    }

    fn say(&self, said: Said) {
        for flag in ["hang", "exit"] {
            match std::fs::remove_file(self.path(flag)) {
                Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                    panic!("clearing `{flag}`: {error}")
                }
                _ => {}
            }
        }
        match said {
            Said::Hang => std::fs::write(self.path("hang"), "").expect("writes"),
            Said::Exit => std::fs::write(self.path("exit"), "").expect("writes"),
            Said::Result(result) => {
                let line = json!({"jsonrpc": "2.0", "id": "ID", "result": result});
                std::fs::write(self.path("result"), format!("{line}\n")).expect("writes");
            }
        }
    }

    fn lines(&self, name: &str) -> Vec<String> {
        let read = match std::fs::read_to_string(self.path(name)) {
            Ok(read) => read,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => String::new(),
            Err(error) => panic!("`{name}`: {error}"),
        };
        read.lines().map(str::to_string).collect()
    }

    fn table(&self) -> String {
        let quoted = |path: &Path| shell_words::quote(&path.to_string_lossy()).into_owned();
        let command = format!(
            "/bin/sh {} {}",
            quoted(&self.path("server")),
            quoted(self.0.path())
        );
        format!("[tools.gate]\ncommand = {}\n", Value::from(command))
    }

    fn table_with_secret(&self) -> String {
        self.table() + "env = { GATE_TOKEN = { secret = \"gate\" } }\n"
    }
}

#[derive(Default)]
struct Served {
    said: Option<Said>,
    refusal: Option<(StatusCode, &'static str)>,
    sessions: Vec<String>,
    starts: usize,
    calls: Vec<Value>,
    authorized: Vec<String>,
}

struct Http {
    at: SocketAddr,
    listener: Arc<TcpListener>,
    served: Arc<Mutex<Served>>,
    serving: JoinSet<()>,
}

impl Http {
    async fn new(said: Said) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("binds");
        let mut server = Self {
            at: listener.local_addr().expect("bound"),
            listener: Arc::new(listener),
            served: Arc::default(),
            serving: JoinSet::new(),
        };
        server.served.lock().unwrap().said = Some(said);
        server.serve();
        server
    }

    fn serve(&mut self) {
        let listener = Arc::clone(&self.listener);
        let served = Arc::clone(&self.served);
        self.serving.spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                let (stream, _) = listener.accept().await.expect("accepts");
                let served = Arc::clone(&served);
                connections.spawn(async move {
                    let service = service_fn(move |request| answered(request, Arc::clone(&served)));
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
    }

    /// Ends every connection and forgets the sessions. The port stays bound:
    /// binding it again fails while a child another test forks holds a copy.
    async fn restart(&mut self) {
        self.serving.shutdown().await;
        self.served.lock().unwrap().sessions.clear();
        self.serve();
    }

    fn table(&self) -> String {
        format!("[tools.gate]\nurl = \"http://{}/mcp\"\n", self.at)
    }

    fn table_with_secret(&self) -> String {
        self.table() + "headers = { Authorization = { secret = \"gate\" } }\n"
    }
}

async fn answered(
    request: Request<Incoming>,
    served: Arc<Mutex<Served>>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let empty = |status| {
        let mut response = Response::new(Full::default());
        *response.status_mut() = status;
        response
    };
    if request.method() != Method::POST {
        return Ok(empty(StatusCode::METHOD_NOT_ALLOWED));
    }
    let header = |name: &str| {
        let value = request.headers().get(name)?;
        Some(value.to_str().expect("text").to_string())
    };
    let (token, session) = (
        header("authorization").unwrap_or_default(),
        header("mcp-session-id"),
    );
    let body = request.collect().await.expect("reads").to_bytes();
    let asked: Value = serde_json::from_slice(&body).expect("json");
    let said = {
        let mut served = served.lock().unwrap();
        served.authorized.push(token.clone());
        if let Some((status, body)) = served.refusal {
            let mut response = empty(status);
            let echoed = format!("text/x; token={token}").parse().unwrap();
            response.headers_mut().insert("content-type", echoed);
            *response.body_mut() = Full::from(body.replace("TOKEN", &token));
            return Ok(response);
        }
        if asked["method"] == "initialize" {
            served.starts += 1;
            let session = format!("s{}", served.starts);
            served.sessions.push(session.clone());
            let mut response = Response::new(Full::from(initialized(&asked["id"]).to_string()));
            let headers = response.headers_mut();
            headers.insert("content-type", "application/json".parse().unwrap());
            headers.insert("mcp-session-id", session.parse().unwrap());
            return Ok(response);
        }
        if !session.is_some_and(|session| served.sessions.contains(&session)) {
            return Ok(empty(StatusCode::NOT_FOUND));
        }
        if asked["method"] != "tools/call" {
            return Ok(empty(StatusCode::ACCEPTED));
        }
        served.calls.push(asked["params"].clone());
        served.said.clone().expect("told what to say")
    };
    let result = match said {
        Said::Result(result) => result,
        Said::Hang => return std::future::pending().await,
        Said::Exit => panic!("only the stdio server exits"),
    };
    let escaped = Value::from(token).to_string();
    let answer = json!({"jsonrpc": "2.0", "id": asked["id"], "result": result})
        .to_string()
        .replace("TOKEN", &escaped[1..escaped.len() - 1]);
    let mut response = Response::new(Full::from(answer));
    let json = "application/json".parse().unwrap();
    response.headers_mut().insert("content-type", json);
    Ok(response)
}

fn hook(event: &str, more: &str) -> String {
    format!(
        "[[hooks]]\nevent = \"{event}\"\nmcp-tool = {{ server = \"gate\", tool = \"check\" }}\n{more}\n"
    )
}

struct Daemon {
    state: Arc<SharedState>,
    events: broadcast::Receiver<SequencedEvent>,
    prompts: PromptLog,
    _dir: tempfile::TempDir,
}

impl Daemon {
    fn new(config: &str) -> Self {
        Self::keeping(config, &[])
    }

    fn keeping(config: &str, secrets: &[(&str, &str)]) -> Self {
        let dir = tempfile::tempdir().expect("temp dir");
        let store = SecretStore::at(dir.path().join("secrets.json"));
        for (name, value) in secrets {
            store.set(name, (*value).to_string()).expect("keeps");
        }
        let config = UserConfig::parse(config, Path::new("config.toml")).expect("parses");
        let sessions = dir.path().join("sessions");
        std::fs::create_dir_all(&sessions).expect("the sessions directory");
        let prompts = PromptLog::new();
        let runner = waking_stub_runner(
            "acp",
            None,
            CancelLog::new(),
            Wake::new(),
            prompts.clone(),
            None,
        );
        let (state, events) = harness_hooked_calling(
            sessions,
            vec![("claude".to_string(), runner)],
            config.hooks.clone(),
            &DeclaredSetup::from_config(&config, &store),
        );
        Self {
            state,
            events,
            prompts,
            _dir: dir,
        }
    }

    async fn session(&self) -> String {
        let created = handle_request(
            ClientRequest::NewSession(NewSessionRequest::default()),
            &self.state,
        )
        .await
        .expect("starts");
        let created: NewSessionResponse = serde_json::from_value(created).expect("decodes");
        created.session_id.to_string()
    }

    async fn prompt(&self, session: &str) {
        let request = PromptRequest::text(session.to_string(), "work".to_string());
        handle_request(ClientRequest::Prompt(request), &self.state)
            .await
            .expect("accepted");
    }

    /// The text of every prompt the agent was handed, once it has at least `count`.
    async fn prompted(&self, count: usize) -> Vec<String> {
        until("the agent was handed the prompts", || {
            self.prompts.prompts().len() >= count
        })
        .await;
        let prompts = self.prompts.prompts();
        let text = |block| {
            serde_json::to_value(block).ok()?["text"]
                .as_str()
                .map(String::from)
        };
        prompts.iter().flatten().filter_map(text).collect()
    }

    /// What the hooks answer a `Bash` `PreToolUse`.
    async fn call(&self) -> RunHooksResponse {
        let Value::Object(input) = json!({
            "hook_event_name": "PreToolUse", "agent": "claude", "tool_use_id": "u1",
            "tool_name": "Bash", "tool_input": {"command": "ls"},
            "tool_profile": {"name": "shell", "input": {"command": "ls"}},
        }) else {
            unreachable!()
        };
        let request = DaemonRequest::RunHooks(RunHooksRequest {
            input,
            adapter: None,
            cwd: None,
            timeout: None,
        });
        let answered = tokio::time::timeout(SOON, handle_daemon_request(request, &self.state));
        let answered = answered.await.expect("in time").expect("answers");
        serde_json::from_value(answered).expect("decodes")
    }

    async fn notice(&mut self) -> String {
        let shown = async {
            loop {
                let event = self.events.recv().await.expect("the bus stays open").event;
                if let Event::SessionNotice(notice) = event {
                    return notice.notice.description.unwrap_or_default();
                }
            }
        };
        tokio::time::timeout(SOON, shown).await.expect("a notice")
    }
}

async fn until(what: &str, mut holds: impl FnMut() -> bool) {
    tokio::time::timeout(SOON, async {
        while !holds() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what}"));
}

fn going_on(reason: &str) -> Value {
    json!({"decision": "continue", "reason": reason})
}

fn deny(reason: &str) -> String {
    json!({"decision": "deny", "reason": reason}).to_string()
}

#[tokio::test]
async fn a_stop_hook_reads_its_answer_from_a_stdio_server_it_keeps_until_it_exits() {
    let server = Stdio::new(structured(&going_on("run the tests")));
    let daemon = Daemon::new(&(server.table() + &hook("Stop", "")));
    let session = daemon.session().await;

    daemon.prompt(&session).await;
    assert_eq!(daemon.prompted(2).await, ["work", "run the tests"]);
    until("the hook's own turn ends too", || {
        server.lines("calls").len() == 2
    })
    .await;
    let calls: Vec<Value> = server
        .lines("calls")
        .iter()
        .map(|line| serde_json::from_str(line).expect("json"))
        .collect();
    assert_eq!(calls[0]["params"]["name"], "check");
    let fed = &calls[0]["params"]["arguments"];
    assert_eq!(fed["hook_event_name"], "Stop");
    assert_eq!(fed["session_id"], json!(session));
    assert_eq!(fed["stop_reason"], "end_turn");
    assert_eq!(calls[1]["params"]["arguments"]["continuation_active"], true);
    let starts = server.lines("starts");
    assert_eq!(starts.len(), 1, "one process answered both turns");

    let first: i32 = starts[0].parse().expect("a pid");
    let first = rustix::process::Pid::from_raw(first).expect("a pid");
    rustix::process::kill_process(first, rustix::process::Signal::KILL).expect("kills");
    server.say(text(&going_on("again").to_string()));
    daemon.prompt(&session).await;
    let prompted = daemon.prompted(4).await;
    assert_eq!(prompted[2..], ["work", "again"]);
    assert_eq!(server.lines("starts").len(), 2, "started again");
}

#[tokio::test]
async fn a_stop_hook_reads_its_answer_from_an_http_server_it_keeps_until_it_exits() {
    let mut server = Http::new(structured(&going_on("run the tests"))).await;
    let daemon = Daemon::keeping(
        &(server.table_with_secret() + &hook("Stop", "")),
        &[("gate", "Bearer t0")],
    );
    let session = daemon.session().await;

    daemon.prompt(&session).await;
    assert_eq!(daemon.prompted(2).await, ["work", "run the tests"]);
    until("the hook's own turn ends too", || {
        server.served.lock().unwrap().calls.len() == 2
    })
    .await;
    {
        let seen = server.served.lock().unwrap();
        assert_eq!(seen.calls[0]["arguments"]["hook_event_name"], "Stop");
        assert_eq!(seen.starts, 1, "one MCP session answered both turns");
        assert!(
            seen.authorized.iter().all(|sent| sent == "Bearer t0"),
            "every request carried the header"
        );
    }

    server.restart().await;
    server.served.lock().unwrap().said = Some(text(&going_on("again").to_string()));
    daemon.prompt(&session).await;
    assert_eq!(daemon.prompted(4).await[2..], ["work", "again"]);
    assert_eq!(server.served.lock().unwrap().starts, 2, "opened again");
}

#[tokio::test]
async fn a_server_that_exits_mid_call_fails_that_hook_and_answers_the_next() {
    let server = Stdio::new(Said::Exit);
    let daemon = Daemon::new(&(server.table() + &hook("PreToolUse", "")));
    let ran = daemon.call().await;
    assert_eq!(ran.answer.decision, None);
    assert!(ran.failures[0].detail.contains("got no answer"), "{ran:?}");
    assert_eq!(server.lines("calls").len(), 1, "the call is not sent twice");

    server.say(text(&deny("no")));
    let ran = daemon.call().await;
    assert_eq!(ran.answer.reason.as_deref(), Some("no"));
    assert_eq!(server.lines("starts").len(), 2);
}

#[tokio::test]
async fn a_text_result_is_read_as_a_commands_output() {
    let server = Stdio::new(text(&format!("\n {} \n", deny("not here"))));
    let daemon = Daemon::new(&(server.table() + &hook("PreToolUse", "")));
    let ran = daemon.call().await;
    assert_eq!(ran.answer.decision, Some(HookDecision::Deny));
    assert_eq!(ran.answer.reason.as_deref(), Some("not here"));

    server.say(Said::Result(json!({"content": []})));
    let ran = daemon.call().await;
    assert_eq!(ran, RunHooksResponse::default(), "nothing is no opinion");

    let image = json!({"type": "image", "data": "AA==", "mimeType": "image/png"});
    server.say(Said::Result(json!({"content": [image]})));
    let ran = daemon.call().await;
    assert!(
        ran.failures[0]
            .detail
            .contains("neither structured content nor text")
    );

    server.say(text("looks fine"));
    let ran = daemon.call().await;
    assert!(ran.failures[0].detail.contains("not a JSON object"));

    server.say(text(&" x".repeat(40_000)));
    let ran = daemon.call().await;
    assert!(ran.failures[0].detail.contains("more than 65536 bytes"));
    assert_eq!(server.lines("starts").len(), 1);
}

/// Runs a failing hook on a tool call under each policy, and answers what the failure said.
async fn failing(tables: &str) -> String {
    let daemon = Daemon::new(&(tables.to_string() + &hook("PreToolUse", "timeout = 1")));
    let ran = Box::pin(daemon.call()).await;
    assert_eq!(ran.answer.decision, None, "a tool event falls open");
    let [failure] = ran.failures.as_slice() else {
        panic!("one failure: {ran:?}");
    };
    assert_eq!(failure.hook, "check");

    let denying = hook("PreToolUse", "timeout = 1\non-failure = \"deny\"");
    let held = Box::pin(Daemon::new(&(tables.to_string() + &denying)).call()).await;
    assert_eq!(held.answer.decision, Some(HookDecision::Deny));
    let reason = held.answer.reason.expect("a reason");
    assert!(reason.contains("`check`"), "{reason}");

    let daemon = Daemon::new(&(tables.to_string() + &hook("SessionTitle", "timeout = 1")));
    let session = Box::pin(daemon.session()).await;
    let refused = Box::pin(titled(&daemon, &session))
        .await
        .expect_err("falls closed");
    assert!(refused.to_string().contains(&failure.detail), "{refused}");
    failure.detail.clone()
}

async fn titled(daemon: &Daemon, session: &str) -> Result<Value, RpcError> {
    let request = GenerateTitleRequest::new(session.to_string());
    handle_request(ClientRequest::GenerateTitle(request), &daemon.state).await
}

#[tokio::test]
async fn a_tool_error_takes_the_events_failure_policy() {
    let server = Stdio::new(tool_error("the rules file is gone"));
    let said = failing(&server.table()).await;
    assert_eq!(
        said,
        "got no answer: its tool reported an error: the rules file is gone"
    );
}

#[tokio::test]
async fn a_timeout_takes_the_events_failure_policy_over_either_transport() {
    let server = Stdio::new(Said::Hang);
    assert_eq!(failing(&server.table()).await, "did not finish in 1s");
    let server = Http::new(Said::Hang).await;
    assert_eq!(failing(&server.table()).await, "did not finish in 1s");
}

#[tokio::test]
async fn a_server_that_timed_out_is_started_again() {
    let server = Stdio::new(Said::Hang);
    let daemon = Daemon::new(&(server.table() + &hook("PreToolUse", "timeout = 1")));
    daemon.call().await;
    let hung: i32 = server.lines("starts")[0].parse().expect("a pid");
    let hung = rustix::process::Pid::from_raw(hung).expect("a pid");
    until("the hung server is killed", || {
        rustix::process::test_kill_process(hung).is_err()
    })
    .await;

    server.say(text(&deny("no")));
    assert_eq!(daemon.call().await.answer.reason.as_deref(), Some("no"));
}

#[tokio::test]
async fn an_unreachable_server_takes_the_events_failure_policy() {
    let said = failing("[tools.gate]\ncommand = \"/nonexistent/gate\"\n").await;
    assert!(said.contains("`gate` did not start"), "{said}");

    let said = failing("[tools.gate]\nurl = \"http://127.0.0.1:1/mcp\"\n").await;
    assert!(said.contains("`gate` did not open a connection"), "{said}");
}

#[tokio::test]
async fn a_missing_secret_takes_the_events_failure_policy() {
    let server = Stdio::new(text(""));
    let said = failing(&server.table_with_secret()).await;
    assert!(said.contains("missing the secret `gate`"), "{said}");
    assert_eq!(server.lines("starts"), [] as [&str; 0]);
}

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Log {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn a_secret_is_cut_from_what_an_answer_says_and_never_from_what_it_decides() {
    let server = Stdio::new(structured(
        &json!({"decision": "deny", "reason": "deny it"}),
    ));
    let config = server.table_with_secret() + &hook("PreToolUse", "");
    let ran = Daemon::keeping(&config, &[("gate", "deny")]).call().await;
    assert_eq!(ran.answer.decision, Some(HookDecision::Deny), "{ran:?}");
    assert_eq!(ran.answer.reason.as_deref(), Some("… it"));

    server.say(text(
        r#"{"decision": "deny", "reason": "ask with \u0073k-482913"}"#,
    ));
    let ran = Daemon::keeping(&config, &[("gate", "sk-482913")])
        .call()
        .await;
    assert_eq!(ran.answer.reason.as_deref(), Some("ask with …"));
}

#[tokio::test]
async fn a_secret_the_server_repeats_reaches_no_log_no_answer_and_no_failure() {
    let log = Log::default();
    let writer = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_max_level(tracing_subscriber::filter::LevelFilter::TRACE)
        .with_writer(move || writer.clone())
        .finish()
        .with(tracing_subscriber::filter::filter_fn(
            uniji_daemon::hooks::may_log,
        ));
    let _guard = tracing::subscriber::set_default(subscriber);
    let bearer = format!("Bearer {SECRET}");
    let mut shown = Vec::new();

    let results = [
        tool_error("TOKEN is refused"),
        text("TOKEN is no answer"),
        structured(&json!({"decision": "TOKEN"})),
        structured(&json!({"decision": "deny", "reason": "ask with TOKEN"})),
        structured(&json!({"decision": "allow", "updated_input": {"TOKEN": ["TOKEN"]}})),
        structured(&json!({"TOKEN": "TOKEN"})),
    ];
    let stdio = Stdio::new(Said::Hang);
    let http = Http::new(Said::Hang).await;
    for result in results {
        stdio.say(result.clone());
        http.served.lock().unwrap().said = Some(result);
        for (table, secret) in [
            (stdio.table_with_secret(), "sk-482913"),
            (http.table_with_secret(), &bearer),
        ] {
            let config = table + &hook("PreToolUse", "") + &hook("Stop", "");
            let mut daemon = Daemon::keeping(&config, &[("gate", secret)]);
            let ran = daemon.call().await;
            shown.push(serde_json::to_string(&ran).expect("encodes"));
            let session = daemon.session().await;
            daemon.prompt(&session).await;
            shown.push(daemon.notice().await);
        }
    }
    for refusal in [
        (StatusCode::BAD_REQUEST, "TOKEN is not known"),
        (StatusCode::FORBIDDEN, "TOKEN is not known"),
        (StatusCode::BAD_GATEWAY, "TOKEN is not known"),
        (StatusCode::OK, "TOKEN is not known"),
    ] {
        http.served.lock().unwrap().refusal = Some(refusal);
        let config = http.table_with_secret() + &hook("PreToolUse", "");
        let ran = Daemon::keeping(&config, &[("gate", &bearer)]).call().await;
        assert_eq!(ran.failures.len(), 1, "{refusal:?}");
        shown.push(ran.failures[0].detail.clone());
    }

    let sent = http.served.lock().unwrap().authorized.clone();
    assert!(sent.contains(&bearer), "the server had the secret");
    let logged = String::from_utf8(log.0.lock().unwrap().clone()).expect("utf-8");
    assert!(logged.contains("got no answer"), "the failures are logged");
    shown.push(logged);
    let shown = shown.join("\n");
    assert!(
        shown.contains("… is refused"),
        "the failure says what is left"
    );
    let leaks: Vec<_> = shown
        .lines()
        .filter(|line| line.contains("482913"))
        .collect();
    assert_eq!(leaks, [] as [&str; 0]);
}

#[tokio::test]
async fn an_archive_guard_and_a_title_are_answered_by_a_tool() {
    let server = Stdio::new(text(&deny("a review is waiting")));
    let config = server.table() + &hook("PreArchive", "") + &hook("SessionTitle", "");
    let daemon = Daemon::new(&config);
    let session = daemon.session().await;
    let archive = ArchiveSessionRequest::new(session.clone());
    let refused = handle_request(ClientRequest::Archive(archive), &daemon.state)
        .await
        .expect_err("held");
    assert!(
        serde_json::to_string(&refused)
            .expect("encodes")
            .contains("a review is waiting"),
        "{refused:?}"
    );

    server.say(structured(&json!({"title": "Named by a tool"})));
    titled(&daemon, &session).await.expect("titled");
    let sessions = daemon.state.sessions.lock().await;
    assert_eq!(sessions[&session].label, "Named by a tool");
}

#[tokio::test]
async fn a_new_worktree_and_an_archive_are_told_to_a_tool() {
    let server = Stdio::new(text(""));
    let config = server.table() + &hook("PostWorktreeCreate", "") + &hook("PostArchive", "");
    let config = UserConfig::parse(&config, Path::new("config.toml")).expect("parses");
    let dir = tempfile::tempdir().expect("temp dir");
    let root = dir.path().join("project");
    std::fs::create_dir(&root).expect("the repo dir");
    std::fs::write(root.join("f"), "x").expect("a file");
    for args in [
        &["init", "-q", "-b", "main"][..],
        &["add", "f"],
        &["commit", "-qm", "first"],
    ] {
        let ran = fixture_git(&root).args(args).output().expect("git runs");
        assert!(ran.status.success(), "{ran:?}");
    }
    let sessions = dir.path().join("data/sessions");
    std::fs::create_dir_all(&sessions).expect("the sessions directory");
    let runner = logging_stub_runner("acp", None, NewSessionLog::new());
    let store = SecretStore::at(dir.path().join("secrets.json"));
    let (state, _events) = harness_hooked_calling(
        sessions,
        vec![("claude".to_string(), runner)],
        config.hooks.clone(),
        &DeclaredSetup::from_config(&config, &store),
    );
    let new = |cwd: &Path, worktree: bool| {
        let request = NewSessionRequest {
            cwd: Some(cwd.to_path_buf()),
            ..NewSessionRequest::default()
        };
        ClientRequest::NewSession(if worktree {
            request.with_worktree(NewWorktree {})
        } else {
            request
        })
    };
    handle_request(new(&root, true), &state)
        .await
        .expect("starts");
    assert!(server.lines("calls")[0].contains("\"PostWorktreeCreate\""));

    server.say(text(&deny("no trees today")));
    let refused = handle_request(new(&root, true), &state)
        .await
        .expect_err("refused");
    let refused = serde_json::to_string(&refused).expect("encodes");
    assert!(refused.contains("no trees today"), "{refused}");

    let created = handle_request(new(&root, false), &state)
        .await
        .expect("starts");
    let created: NewSessionResponse = serde_json::from_value(created).expect("decodes");
    let archive = ArchiveSessionRequest::new(created.session_id);
    handle_request(ClientRequest::Archive(archive), &state)
        .await
        .expect("archives");
    until("the archive is told", || server.lines("calls").len() == 3).await;
    assert!(server.lines("calls")[2].contains("\"PostArchive\""));
}

#[tokio::test]
async fn with_no_daemon_a_tool_fails_in_the_files_order_and_its_server_is_never_started() {
    let server = Stdio::new(text(&deny("never asked")));
    let command = "[[hooks]]\nevent = \"PreToolUse\"\ncommand = \"sh -c 'echo no >&2; exit 2'\"\n";
    let closed = hook("PreToolUse", "on-failure = \"deny\"");
    let refusal = "the hook `check` needs a running Uniji daemon, and none answered";
    for (hooks, reason, failures) in [
        (closed.clone() + command, refusal, 1),
        (command.to_string() + &closed, "no", 0),
        (hook("PreToolUse", "") + command, "no", 1),
    ] {
        let hooks = UserConfig::parse(&(server.table() + &hooks), Path::new("config.toml"))
            .expect("parses")
            .hooks;
        let input = json!({
            "hook_event_name": "PreToolUse", "agent": "claude", "tool_use_id": "u1",
            "tool_name": "Bash", "tool_input": {"command": "ls"},
        });
        let input = uniji_config::HookInput::Tool(serde_json::from_value(input).expect("decodes"));
        let ran = uniji_daemon::hooks::run_alone(
            &hooks,
            &Found::default(),
            input,
            uniji_daemon::hooks::Caller::default(),
            None,
        )
        .await;
        assert_eq!(ran.answer.reason.as_deref(), Some(reason));
        assert_eq!(ran.failures.len(), failures, "{ran:?}");
    }
    assert_eq!(server.lines("starts"), [] as [&str; 0]);
}
