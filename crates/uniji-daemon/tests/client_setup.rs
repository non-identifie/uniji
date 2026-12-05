//! A client's `mcpServers` and `additionalDirectories`, read where they land:
//! the agent's own `session/new`, `session/load` and the session's row.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde_json::{Value, json};
use uniji_daemon::adapter::AdapterRunner;
use uniji_daemon::ipc::handle_request;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{
    LoadLog, NewSessionLog, SetupLog, boot_restored, harness, harness_at, logging_stub_runner,
};
use uniji_protocol::{
    RpcError, error_code,
    prompt::{PromptRequest, PromptRequestExt},
    request::ClientRequest,
    session::{
        ArchiveSessionRequest, CloseSessionRequest, ListSessionsRequest, ListSessionsResponse,
        NewSessionRequest, NewSessionResponse, ResumeSessionRequest, SessionId, SessionInfo,
    },
};

fn adapters(setups: &SetupLog) -> Vec<(String, AdapterRunner)> {
    vec![(
        "claude".to_string(),
        logging_stub_runner(
            "acp",
            Some(LoadLog::new()),
            NewSessionLog::with_setups(setups.clone()),
        ),
    )]
}

fn serving(state: Arc<SharedState>) -> Arc<SharedState> {
    state
        .extensions
        .serve_at(PathBuf::from("/tmp/uniji-client-setup.sock"));
    state
}

fn daemon(setups: &SetupLog) -> Arc<SharedState> {
    serving(harness(adapters(setups)).0)
}

fn http(name: &str) -> Value {
    json!({"type": "http", "name": name, "url": "https://mcp.example/x", "headers": []})
}

fn stdio(name: &str) -> Value {
    json!({"type": "stdio", "name": name, "command": "/usr/bin/true", "args": [], "env": []})
}

async fn new_session(state: &Arc<SharedState>, params: Value) -> Result<SessionId, RpcError> {
    let params = serde_json::from_value::<NewSessionRequest>(params).expect("decodes");
    let result = handle_request(ClientRequest::NewSession(params), state).await?;
    Ok(serde_json::from_value::<NewSessionResponse>(result)
        .expect("decodes")
        .session_id
        .to_string())
}

async fn resume(state: &Arc<SharedState>, params: Value) -> Result<Value, RpcError> {
    let params = serde_json::from_value::<ResumeSessionRequest>(params).expect("decodes");
    handle_request(ClientRequest::Resume(params), state).await
}

async fn prompt(state: &Arc<SharedState>, session_id: &str) {
    handle_request(
        ClientRequest::Prompt(PromptRequest::text(
            session_id.to_string(),
            "go".to_string(),
        )),
        state,
    )
    .await
    .expect("prompted");
}

async fn close(state: &Arc<SharedState>, session_id: &str) {
    handle_request(
        ClientRequest::Close(CloseSessionRequest::new(session_id.to_string())),
        state,
    )
    .await
    .expect("closes");
}

async fn rows(state: &Arc<SharedState>) -> Vec<SessionInfo> {
    let result = handle_request(
        ClientRequest::ListSessions(ListSessionsRequest::default()),
        state,
    )
    .await
    .expect("lists");
    serde_json::from_value::<ListSessionsResponse>(result)
        .expect("decodes")
        .sessions
}

fn refused_as(error: &RpcError, reason: &str) {
    assert_eq!(error.code, error_code::INVALID_PARAMS, "{error:?}");
    assert_eq!(error.reason(), Some(reason), "{error:?}");
}

fn names(names: &[&str]) -> Vec<String> {
    names.iter().map(ToString::to_string).collect()
}

#[tokio::test]
async fn a_clients_servers_reach_its_agent_beside_the_daemons_and_again_at_each_rebind() {
    let setups = SetupLog::taking_all();
    let state = daemon(&setups);

    let session = new_session(&state, json!({"mcpServers": [http("docs"), stdio("fs")]}))
        .await
        .expect("created");
    close(&state, &session).await;
    resume(&state, json!({"sessionId": session}))
        .await
        .expect("resumed");
    assert_eq!(setups.sent().len(), 1, "a resume binds nothing");
    prompt(&state, &session).await;

    let handed = names(&["uniji", "docs", "fs"]);
    assert_eq!(
        setups.sent(),
        [
            ("session/new", handed.clone(), Vec::new()),
            ("session/load", handed, Vec::new()),
        ]
    );
}

#[tokio::test]
async fn a_transport_or_a_name_the_session_cannot_take_makes_no_session() {
    let setups = SetupLog::stdio_only();
    let state = daemon(&setups);

    for (params, reason) in [
        (
            json!({"mcpServers": [http("docs")]}),
            "mcpServerUnsupported",
        ),
        (
            json!({"mcpServers": [{"type": "sse", "name": "old", "url": "https://x", "headers": []}]}),
            "mcpServerUnsupported",
        ),
        (
            json!({"mcpServers": [stdio("uniji")]}),
            "mcpServerNameTaken",
        ),
        (
            json!({"mcpServers": [stdio("fs"), stdio("fs")]}),
            "mcpServerNameTaken",
        ),
        (
            json!({"additionalDirectories": ["/elsewhere"]}),
            "additionalDirectoriesUnsupported",
        ),
    ] {
        let refused = new_session(&state, params.clone())
            .await
            .expect_err("refused");
        refused_as(&refused, reason);
    }

    assert_eq!(rows(&state).await.len(), 0);
    assert_eq!(setups.sent(), []);
}

#[tokio::test]
async fn a_sessions_roots_reach_its_agent_and_its_row() {
    let setups = SetupLog::taking_all();
    let state = daemon(&setups);
    let roots = vec![PathBuf::from("/elsewhere"), PathBuf::from("/also")];

    let session = new_session(&state, json!({"additionalDirectories": roots}))
        .await
        .expect("created");
    close(&state, &session).await;
    resume(&state, json!({"sessionId": session}))
        .await
        .expect("resumed");
    prompt(&state, &session).await;

    let own = names(&["uniji"]);
    assert_eq!(
        setups.sent(),
        [
            ("session/new", own.clone(), roots.clone()),
            ("session/load", own, roots.clone()),
        ]
    );
    assert_eq!(rows(&state).await[0].additional_directories, roots);
    assert_eq!(
        serde_json::to_value(&rows(&state).await[0]).expect("serializes")["additionalDirectories"],
        json!(["/elsewhere", "/also"])
    );
}

#[tokio::test]
async fn a_relative_root_is_refused() {
    let setups = SetupLog::taking_all();
    let state = daemon(&setups);

    let refused = new_session(&state, json!({"additionalDirectories": ["elsewhere"]}))
        .await
        .expect_err("refused");

    refused_as(&refused, "notAbsolute");
    assert_eq!(setups.sent(), []);
}

#[tokio::test]
async fn a_bound_session_keeps_the_servers_it_was_bound_with() {
    let setups = SetupLog::taking_all();
    let state = daemon(&setups);
    let session = new_session(&state, json!({"mcpServers": [http("docs")]}))
        .await
        .expect("created");

    resume(
        &state,
        json!({"sessionId": session, "mcpServers": [http("docs")]}),
    )
    .await
    .expect("the same list resumes");
    let refused = resume(&state, json!({"sessionId": session, "mcpServers": []}))
        .await
        .expect_err("refused");

    refused_as(&refused, "setupBound");
    assert_eq!(refused.data.expect("data")["member"], "mcpServers");
}

#[tokio::test]
async fn a_resume_naming_a_list_replaces_an_unbound_sessions_own() {
    let setups = SetupLog::taking_all();
    let state = daemon(&setups);
    let session = new_session(&state, json!({"mcpServers": [http("docs")]}))
        .await
        .expect("created");
    close(&state, &session).await;

    resume(
        &state,
        json!({"sessionId": session, "mcpServers": [stdio("fs")]}),
    )
    .await
    .expect("resumed");
    prompt(&state, &session).await;

    assert_eq!(
        setups.sent().last().map(|sent| sent.1.clone()),
        Some(names(&["uniji", "fs"]))
    );
}

#[tokio::test]
async fn a_restart_forgets_the_list_until_a_resume_names_it_again() {
    let dir = tempfile::tempdir().expect("temp dir");
    let setups = SetupLog::taking_all();
    let roots = vec![PathBuf::from("/elsewhere")];
    let session = {
        let state = serving(harness_at(dir.path().to_path_buf(), adapters(&setups)).0);
        new_session(
            &state,
            json!({"mcpServers": [http("docs")], "additionalDirectories": roots}),
        )
        .await
        .expect("created")
    };

    let state = restarted(dir.path(), &setups).await;
    resume(&state, json!({"sessionId": session}))
        .await
        .expect("resumed");
    prompt(&state, &session).await;
    close(&state, &session).await;
    resume(
        &state,
        json!({"sessionId": session, "mcpServers": [http("docs")], "additionalDirectories": roots}),
    )
    .await
    .expect("resumed");
    prompt(&state, &session).await;

    let sent = setups.sent();
    assert_eq!(
        sent[1..],
        [
            ("session/load", names(&["uniji"]), Vec::new()),
            ("session/load", names(&["uniji", "docs"]), roots),
        ]
    );
}

async fn restarted(dir: &Path, setups: &SetupLog) -> Arc<SharedState> {
    serving(boot_restored(dir, adapters(setups)).await.0)
}

#[tokio::test]
async fn a_resume_naming_a_server_the_daemon_holds_leaves_an_archived_session_archived() {
    let setups = SetupLog::taking_all();
    let state = daemon(&setups);
    let session = new_session(&state, json!({})).await.expect("created");
    handle_request(
        ClientRequest::Archive(ArchiveSessionRequest::new(session.clone())),
        &state,
    )
    .await
    .expect("archives");

    let refused = resume(
        &state,
        json!({"sessionId": session, "mcpServers": [stdio("uniji")]}),
    )
    .await
    .expect_err("refused");

    refused_as(&refused, "mcpServerNameTaken");
    let listed = handle_request(
        ClientRequest::ListSessions(
            serde_json::from_value(json!({"archived": "only"})).expect("decodes"),
        ),
        &state,
    )
    .await
    .expect("lists");
    assert_eq!(
        serde_json::from_value::<ListSessionsResponse>(listed)
            .expect("decodes")
            .sessions
            .len(),
        1
    );
}

#[tokio::test]
async fn a_sessions_options_are_read_with_its_own_roots() {
    let setups = SetupLog::taking_all();
    let state = daemon(&setups);
    let roots = json!(["/elsewhere"]);
    let session = new_session(&state, json!({"additionalDirectories": roots}))
        .await
        .expect("created");
    let options = |roots: Value| {
        serde_json::from_value(json!({"sessionId": session, "additionalDirectories": roots}))
            .expect("decodes")
    };

    handle_request(
        ClientRequest::SessionOptions(options(roots.clone())),
        &state,
    )
    .await
    .expect("its own roots read");
    let refused = handle_request(
        ClientRequest::SessionOptions(options(json!(["/other"]))),
        &state,
    )
    .await
    .expect_err("refused");

    assert_eq!(refused.code, error_code::INVALID_PARAMS, "{refused:?}");
    assert_eq!(refused.reason(), None, "{refused:?}");
}
