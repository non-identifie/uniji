//! The MCP servers `[tools.<name>]` declares and the roots `[sessions] directories`
//! lists, read where they land: the agent's own `session/new`, `session/load`,
//! `session/resume`, `session/fork` and `session/options`.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use agent_client_protocol::v1::schema::McpServer;
use serde_json::{Value, json};
use uniji_config::{Instance, SecretStore, UserConfig};
use uniji_daemon::adapter::AdapterRunner;
use uniji_daemon::declared_setup::DeclaredSetup;
use uniji_daemon::ipc::handle_request;
use uniji_daemon::state::{SharedState, TurnControl};
use uniji_daemon::testing::{
    CONFIG_MODELS, ConfigOptionsStub, ForkLog, LoadLog, NewSessionLog, SetupLog,
    cut_reader_packages, forking_stub_runner, harness, logging_stub_runner,
    session_options_stub_runner,
};
use uniji_protocol::{
    RpcError,
    entry::EntryBody,
    error_code,
    prompt::{PromptRequest, PromptRequestExt},
    request::ClientRequest,
    session::{
        CloseSessionRequest, ForkSessionRequest, ListSessionsRequest, NewSessionRequest,
        NewSessionResponse, OpenSessionRequest, OpenSessionResponse, ResumeSessionRequest,
        RewindMode, RewindRequest, SessionId,
    },
    session_options::{InitialSessionConfigOption, SessionConfigOptionValue},
};

const SOON: Duration = Duration::from_secs(5);

const BOTH: &str = "[tools.files]\ncommand = \"/opt/mcp-files\"\n\
                    [tools.docs]\nurl = \"https://docs.example\"\n";

const ROOTS: &str = "[sessions]\ndirectories = [\"/srv/notes\", \"/srv/lib\"]\n";

fn daemon(config: &str, adapter: AdapterRunner) -> Arc<SharedState> {
    daemon_keeping(
        &SecretStore::at("/nonexistent/secrets.json"),
        config,
        adapter,
    )
}

fn daemon_keeping(secrets: &SecretStore, config: &str, adapter: AdapterRunner) -> Arc<SharedState> {
    let config = UserConfig::parse(config, Path::new("config.toml")).expect("parses");
    let (state, _events) = harness(vec![("claude".to_string(), adapter)]);
    state
        .extensions
        .declare(DeclaredSetup::from_config(&config, secrets));
    state
        .extensions
        .serve_at(PathBuf::from("/tmp/uniji-declared-servers.sock"));
    state
}

fn restoring(loads: LoadLog, setups: &SetupLog) -> AdapterRunner {
    logging_stub_runner(
        "acp",
        Some(loads),
        NewSessionLog::with_setups(setups.clone()),
    )
}

fn stdio(name: &str) -> Value {
    json!({"type": "stdio", "name": name, "command": "/usr/bin/true", "args": [], "env": []})
}

async fn new_session(state: &Arc<SharedState>, servers: Value) -> Result<SessionId, RpcError> {
    let params = serde_json::from_value::<NewSessionRequest>(json!({"mcpServers": servers}))
        .expect("decodes");
    let result = handle_request(ClientRequest::NewSession(params), state).await?;
    Ok(serde_json::from_value::<NewSessionResponse>(result)
        .expect("decodes")
        .session_id
        .to_string())
}

async fn new_rooted_session(state: &Arc<SharedState>) -> SessionId {
    let params =
        serde_json::from_value(json!({"additionalDirectories": ["/mine"]})).expect("decodes");
    let result = handle_request(ClientRequest::NewSession(params), state)
        .await
        .expect("created");
    serde_json::from_value::<NewSessionResponse>(result)
        .expect("decodes")
        .session_id
        .to_string()
}

async fn fork(state: &Arc<SharedState>, session_id: &str) {
    handle_request(
        ClientRequest::Fork(ForkSessionRequest::new(session_id.to_string())),
        state,
    )
    .await
    .expect("forks");
}

async fn rewind_to_the_first_prompt(state: &Arc<SharedState>, session_id: &str) {
    let opened = handle_request(
        ClientRequest::OpenSession(OpenSessionRequest {
            session_id: session_id.to_string(),
            limit: None,
        }),
        state,
    )
    .await
    .expect("opens");
    let first_prompt = serde_json::from_value::<OpenSessionResponse>(opened)
        .expect("decodes")
        .transcript
        .iter()
        .find_map(|entry| match &entry.body {
            EntryBody::UserMessage(message) => Some(message.message_id.to_string()),
            _ => None,
        })
        .expect("a prompt");

    handle_request(
        ClientRequest::Rewind(RewindRequest {
            session_id: session_id.to_string(),
            message_id: first_prompt,
            mode: RewindMode::Conversation,
        }),
        state,
    )
    .await
    .expect("rewinds");
}

/// The method and roots of each request the agent was sent.
fn roots_sent(setups: &SetupLog) -> Vec<(&'static str, Vec<PathBuf>)> {
    setups
        .sent()
        .into_iter()
        .map(|(method, _, roots)| (method, roots))
        .collect()
}

fn paths(paths: &[&str]) -> Vec<PathBuf> {
    paths.iter().map(PathBuf::from).collect()
}

async fn close(state: &Arc<SharedState>, session_id: &str) {
    handle_request(
        ClientRequest::Close(CloseSessionRequest::new(session_id.to_string())),
        state,
    )
    .await
    .expect("closes");
}

async fn resume(state: &Arc<SharedState>, params: Value) -> Result<Value, RpcError> {
    let params = serde_json::from_value::<ResumeSessionRequest>(params).expect("decodes");
    handle_request(ClientRequest::Resume(params), state).await
}

async fn rebind(state: &Arc<SharedState>, session_id: &str) {
    close(state, session_id).await;
    resume(state, json!({"sessionId": session_id}))
        .await
        .expect("resumed");
    prompt(state, session_id).await;
}

async fn prompt(state: &Arc<SharedState>, session_id: &str) {
    handle_request(
        ClientRequest::Prompt(PromptRequest::text(session_id.to_string(), "go")),
        state,
    )
    .await
    .expect("prompted");
    tokio::time::timeout(SOON, async {
        while state
            .sessions
            .lock()
            .await
            .get(session_id)
            .and_then(|entry| entry.turn.as_ref())
            .is_some_and(TurnControl::is_running)
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the turn ends");
}

fn refused_as_taken(error: &RpcError, name: &str) {
    assert_eq!(error.code, error_code::INVALID_PARAMS, "{error:?}");
    assert_eq!(error.reason(), Some("mcpServerNameTaken"), "{error:?}");
    assert_eq!(error.data.as_ref().expect("data")["name"], name);
}

fn names(names: &[&str]) -> Vec<String> {
    names.iter().map(ToString::to_string).collect()
}

#[tokio::test]
async fn declared_servers_reach_a_new_a_loaded_and_a_resumed_session_before_the_clients() {
    for (loads, restored) in [
        (LoadLog::new(), "session/load"),
        (LoadLog::resume_only(), "session/resume"),
    ] {
        let setups = SetupLog::taking_all();
        let state = daemon(BOTH, restoring(loads, &setups));

        let session = new_session(&state, json!([stdio("mine")]))
            .await
            .expect("created");
        rebind(&state, &session).await;

        let handed = names(&["uniji", "docs", "files", "mine"]);
        assert_eq!(
            setups.sent(),
            [
                ("session/new", handed.clone(), Vec::new()),
                (restored, handed, Vec::new()),
            ]
        );
    }
}

#[tokio::test]
async fn declared_servers_reach_a_fork_before_the_clients() {
    let forks = ForkLog::with_setups(SetupLog::taking_all());
    let state = daemon(
        BOTH,
        forking_stub_runner("acp", cut_reader_packages()[1].clone(), forks.clone()),
    );

    let source = new_session(&state, json!([stdio("mine")]))
        .await
        .expect("created");
    prompt(&state, &source).await;
    fork(&state, &source).await;

    assert_eq!(forks.forks().len(), 1);
    let handed = forks.servers();
    let [_, fork] = handed.as_slice() else {
        panic!("a new session and its fork: {handed:?}");
    };
    let [
        McpServer::Stdio(own),
        McpServer::Http(docs),
        McpServer::Stdio(files),
        McpServer::Stdio(mine),
    ] = fork.as_slice()
    else {
        panic!("{fork:?}");
    };
    assert_eq!((&*own.name, &*mine.name), ("uniji", "mine"));
    assert_eq!((&*docs.name, &*docs.url), ("docs", "https://docs.example"));
    assert_eq!(files.command, PathBuf::from("/opt/mcp-files"));
}

const WITH_SECRETS: &str = "[tools.files]\ncommand = \"/opt/mcp-files\"\n\
     env = { FILES_TOKEN = { secret = \"files\" } }\n\
     [tools.docs]\nurl = \"https://docs.example\"\n\
     headers = { Authorization = { secret = \"docs\" } }\n";

#[tokio::test]
async fn an_agent_is_handed_the_secrets_kept_in_secrets_json() {
    let dir = tempfile::tempdir().expect("temp dir");
    let secrets = Instance::at(dir.path()).secrets();
    std::fs::write(
        dir.path().join("secrets.json"),
        r#"{"files": "kept-files", "docs": "Bearer kept-docs"}"#,
    )
    .expect("writes");
    let forks = ForkLog::with_setups(SetupLog::taking_all());
    let state = daemon_keeping(
        &secrets,
        WITH_SECRETS,
        forking_stub_runner("acp", cut_reader_packages()[1].clone(), forks.clone()),
    );

    new_session(&state, json!([])).await.expect("created");

    let handed = forks.servers();
    let [
        McpServer::Stdio(_),
        McpServer::Http(docs),
        McpServer::Stdio(files),
    ] = handed[0].as_slice()
    else {
        panic!("{handed:?}");
    };
    assert_eq!(
        (&*docs.headers[0].name, &*docs.headers[0].value),
        ("Authorization", "Bearer kept-docs")
    );
    assert_eq!(
        (&*files.env[0].name, &*files.env[0].value),
        ("FILES_TOKEN", "kept-files")
    );
}

#[tokio::test]
async fn a_server_left_out_for_its_secret_leaves_its_name_to_a_client() {
    let dir = tempfile::tempdir().expect("temp dir");
    let secrets = Instance::at(dir.path()).secrets();
    secrets.set("docs", "kept-docs".into()).expect("sets");
    let setups = SetupLog::taking_all();
    let state = daemon_keeping(&secrets, WITH_SECRETS, restoring(LoadLog::new(), &setups));

    new_session(&state, json!([stdio("files")]))
        .await
        .expect("created");

    assert_eq!(
        setups.sent(),
        [(
            "session/new",
            names(&["uniji", "docs", "files"]),
            Vec::new()
        )]
    );
}

#[tokio::test]
async fn a_declared_http_server_is_left_out_for_an_agent_that_takes_no_http() {
    let setups = SetupLog::stdio_only();
    let state = daemon(BOTH, restoring(LoadLog::new(), &setups));

    let session = new_session(&state, json!([])).await.expect("created");
    rebind(&state, &session).await;

    let handed = names(&["uniji", "files"]);
    assert_eq!(
        setups.sent(),
        [
            ("session/new", handed.clone(), Vec::new()),
            ("session/load", handed, Vec::new()),
        ]
    );
}

#[tokio::test]
async fn a_client_cannot_take_a_declared_servers_name() {
    let setups = SetupLog::taking_all();
    let state = daemon(BOTH, restoring(LoadLog::new(), &setups));

    let refused = new_session(&state, json!([stdio("files")]))
        .await
        .expect_err("refused");
    refused_as_taken(&refused, "files");
    assert_eq!(setups.sent(), []);

    let session = new_session(&state, json!([])).await.expect("created");
    close(&state, &session).await;
    let refused = resume(
        &state,
        json!({"sessionId": session, "mcpServers": [stdio("docs")]}),
    )
    .await
    .expect_err("refused");
    refused_as_taken(&refused, "docs");
}

#[tokio::test]
async fn a_declared_server_an_agent_cannot_take_still_holds_its_name() {
    let setups = SetupLog::stdio_only();
    let state = daemon(BOTH, restoring(LoadLog::new(), &setups));

    let refused = new_session(&state, json!([stdio("docs")]))
        .await
        .expect_err("refused");
    refused_as_taken(&refused, "docs");

    let session = new_session(&state, json!([])).await.expect("created");
    close(&state, &session).await;
    let refused = resume(
        &state,
        json!({"sessionId": session, "mcpServers": [stdio("docs")]}),
    )
    .await
    .expect_err("refused");
    refused_as_taken(&refused, "docs");
}

#[tokio::test]
async fn declared_servers_reach_a_rewound_session() {
    let forks = ForkLog::with_setups(SetupLog::taking_all());
    let state = daemon(
        BOTH,
        forking_stub_runner("acp", cut_reader_packages()[1].clone(), forks.clone()),
    );
    let session = new_session(&state, json!([stdio("mine")]))
        .await
        .expect("created");
    prompt(&state, &session).await;
    rewind_to_the_first_prompt(&state, &session).await;

    let handed = forks.servers();
    assert_eq!(handed.len(), 2, "{handed:?}");
    let handed: Vec<_> = handed[1]
        .iter()
        .map(|server| match server {
            McpServer::Http(server) => &*server.name,
            McpServer::Stdio(server) => &*server.name,
            other => panic!("unexpected {other:?}"),
        })
        .collect();
    assert_eq!(handed, ["uniji", "docs", "files", "mine"]);
}

#[tokio::test]
async fn a_declared_server_turned_off_is_handed_to_no_session_and_frees_its_name() {
    let setups = SetupLog::taking_all();
    let state = daemon(
        "[tools.files]\ncommand = \"/opt/mcp-files\"\noff = true\n",
        restoring(LoadLog::new(), &setups),
    );

    new_session(&state, json!([])).await.expect("created");
    new_session(&state, json!([stdio("files")]))
        .await
        .expect("created");

    let handed: Vec<_> = setups.sent().into_iter().map(|sent| sent.1).collect();
    assert_eq!(handed, [names(&["uniji"]), names(&["uniji", "files"])]);
}

#[tokio::test]
async fn declared_roots_reach_a_new_a_loaded_and_a_resumed_session_before_the_clients() {
    for (loads, restored) in [
        (LoadLog::new(), "session/load"),
        (LoadLog::resume_only(), "session/resume"),
    ] {
        let setups = SetupLog::taking_all();
        let state = daemon(ROOTS, restoring(loads, &setups));

        let session = new_rooted_session(&state).await;
        rebind(&state, &session).await;

        let handed = paths(&["/srv/notes", "/srv/lib", "/mine"]);
        assert_eq!(
            roots_sent(&setups),
            [("session/new", handed.clone()), (restored, handed)]
        );
    }
}

#[tokio::test]
async fn declared_roots_reach_a_fork_and_a_rewound_session_once_before_the_clients() {
    let setups = SetupLog::taking_all();
    let state = daemon(
        ROOTS,
        forking_stub_runner(
            "acp",
            cut_reader_packages()[1].clone(),
            ForkLog::with_setups(setups.clone()),
        ),
    );

    let source = new_rooted_session(&state).await;
    prompt(&state, &source).await;
    fork(&state, &source).await;
    rewind_to_the_first_prompt(&state, &source).await;

    let handed = paths(&["/srv/notes", "/srv/lib", "/mine"]);
    assert_eq!(
        roots_sent(&setups),
        [
            ("session/new", handed.clone()),
            ("session/fork", handed.clone()),
            ("session/new", handed),
        ]
    );
}

#[tokio::test]
async fn declared_roots_are_left_out_for_an_agent_that_takes_none() {
    let loaded = SetupLog::stdio_only();
    let state = daemon(ROOTS, restoring(LoadLog::new(), &loaded));
    let session = new_session(&state, json!([])).await.expect("created");
    rebind(&state, &session).await;
    assert_eq!(
        roots_sent(&loaded),
        [("session/new", Vec::new()), ("session/load", Vec::new())]
    );

    let resumed = SetupLog::stdio_only();
    let state = daemon(ROOTS, restoring(LoadLog::resume_only(), &resumed));
    let session = new_session(&state, json!([])).await.expect("created");
    rebind(&state, &session).await;
    assert_eq!(
        roots_sent(&resumed),
        [("session/new", Vec::new()), ("session/resume", Vec::new())]
    );

    let forked = SetupLog::stdio_only();
    let state = daemon(
        ROOTS,
        forking_stub_runner(
            "acp",
            cut_reader_packages()[1].clone(),
            ForkLog::with_setups(forked.clone()),
        ),
    );
    let source = new_session(&state, json!([])).await.expect("created");
    prompt(&state, &source).await;
    fork(&state, &source).await;
    assert_eq!(
        roots_sent(&forked),
        [("session/new", Vec::new()), ("session/fork", Vec::new())]
    );
}

#[tokio::test]
async fn a_sessions_row_lists_the_clients_roots_alone() {
    let setups = SetupLog::taking_all();
    let state = daemon(ROOTS, restoring(LoadLog::new(), &setups));
    new_rooted_session(&state).await;

    let listed = handle_request(
        ClientRequest::ListSessions(ListSessionsRequest::default()),
        &state,
    )
    .await
    .expect("lists");
    assert_eq!(
        listed["sessions"][0]["additionalDirectories"],
        json!(["/mine"])
    );
}

#[tokio::test]
async fn a_preview_is_asked_with_the_declared_roots() {
    let setups = SetupLog::taking_all();
    let (stub, _log) = ConfigOptionsStub::new()
        .with_setups(setups.clone())
        .advertising_options();
    let state = daemon(ROOTS, session_options_stub_runner("acp", stub));

    for named in [json!([]), json!(["/mine"])] {
        let params =
            serde_json::from_value(json!({"additionalDirectories": named})).expect("decodes");
        handle_request(ClientRequest::SessionOptions(params), &state)
            .await
            .expect("previews");
    }

    assert_eq!(
        roots_sent(&setups),
        [
            ("session/options", paths(&["/srv/notes", "/srv/lib"])),
            (
                "session/options",
                paths(&["/srv/notes", "/srv/lib", "/mine"])
            ),
        ]
    );
}

#[tokio::test]
async fn starting_values_are_read_with_the_roots_the_session_opens_with() {
    let setups = SetupLog::taking_all();
    let (stub, _log) = ConfigOptionsStub::new()
        .with_setups(setups.clone())
        .advertising_options();
    let state = daemon(ROOTS, session_options_stub_runner("acp", stub));

    let params = NewSessionRequest {
        additional_directories: paths(&["/mine"]),
        config_options: vec![InitialSessionConfigOption::new(
            "model",
            SessionConfigOptionValue::id(CONFIG_MODELS[1].0),
        )],
        ..NewSessionRequest::default()
    };
    handle_request(ClientRequest::NewSession(params), &state)
        .await
        .expect("created");

    let handed = paths(&["/srv/notes", "/srv/lib", "/mine"]);
    assert_eq!(
        roots_sent(&setups),
        [("session/options", handed.clone()), ("session/new", handed)]
    );
}
