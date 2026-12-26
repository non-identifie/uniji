//! `_sh.uniji/self/*` across relayed servers: a daemon session starting a session on a relayed
//! agent, a relayed session acting through its own token, and a relayed server whose calls
//! name no session.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

use uniji_config::UserConfig;
use uniji_daemon::adapter::AdapterRunner;
use uniji_daemon::ipc::{handle_daemon_request, handle_request};
use uniji_daemon::proxy::TraceLog;
use uniji_daemon::relay_callers;
use uniji_daemon::state::{SharedState, TurnControl};
use uniji_daemon::testing::{
    Gate, ToolCaller, harness, harness_hooked, relay_daemons, relay_silent, said, stub_runner,
};
use uniji_protocol::daemon::{
    ArchiveSelfRequest, DaemonRequest, ListSelfRequest, SendSelfRequest, SetSelfTitleRequest,
    StartSelfRequest,
};
use uniji_protocol::entry::{EntryBody, TranscriptEntry};
use uniji_protocol::prompt::{PromptRequest, PromptRequestExt as _};
use uniji_protocol::{RpcError, method};
use uniji_protocol::{
    request::ClientRequest,
    session::{
        ListSessionsRequest, ListSessionsResponse, NewSessionRequest, NewSessionResponse,
        OpenSessionRequest, OpenSessionResponse, SessionId, SessionInfo,
    },
};

use crate::hub::Client;

const SOON: Duration = Duration::from_secs(10);

fn adapter(name: &str, prefix: &'static str) -> Vec<(String, AdapterRunner)> {
    gated_adapter(name, prefix, None)
}

fn gated_adapter(
    name: &str,
    prefix: &'static str,
    gate: Option<Gate>,
) -> Vec<(String, AdapterRunner)> {
    let runner = stub_runner(prefix, gate, TraceLog::new(), Arc::new(AtomicUsize::new(0)));
    vec![(name.to_string(), runner)]
}

struct Hub {
    state: Arc<SharedState>,
    relayed: Arc<SharedState>,
    tokens: BTreeMap<String, String>,
    dir: tempfile::TempDir,
}

const CALLER_KEY: &str = "example.test/sessionID";

const GUARD: &str = "[[hooks]]\nevent = \"PreToolUse\"\ncommand = \"no-push.sh --key s3cret\"\n";
const OBSERVER: &str = "[[hooks]]\nevent = \"PostToolUse\"\ncommand = \"no-push.sh\"\n";

/// A daemon running `claude`, relaying one daemon running `build` as server `id`.
fn hub(id: &'static str, caller: Option<ToolCaller>) -> Hub {
    hub_over(id, caller, adapter("build", "b"))
}

fn hub_over(
    id: &'static str,
    caller: Option<ToolCaller>,
    agents: Vec<(String, AdapterRunner)>,
) -> Hub {
    let (state, _events) = harness(adapter("claude", "c"));
    let dir = tempfile::tempdir().expect("tempdir");
    relaying(state, dir, id, caller, agents)
}

/// [`hub`], the relaying daemon declaring `hooks` and running `agents`.
fn hub_declaring(hooks: &str, agents: Vec<(String, AdapterRunner)>) -> Hub {
    let hooks = UserConfig::parse(hooks, std::path::Path::new("config.toml"))
        .expect("the file is accepted")
        .hooks;
    let dir = tempfile::tempdir().expect("tempdir");
    let (state, _events) = harness_hooked(dir.path().join("sessions"), agents, hooks);
    relaying(state, dir, "relayed", None, adapter("build", "b"))
}

fn relaying(
    state: Arc<SharedState>,
    dir: tempfile::TempDir,
    id: &'static str,
    caller: Option<ToolCaller>,
    agents: Vec<(String, AdapterRunner)>,
) -> Hub {
    let (relayed, _events) = harness(agents);
    let file = dir.path().join("relay-tokens.json");
    relay_daemons(&state, &[(id, caller, Arc::clone(&relayed))], &file);
    let tokens = std::fs::read(&file)
        .ok()
        .map(|bytes| serde_json::from_slice(&bytes).expect("a token map"))
        .unwrap_or_default();
    Hub {
        state,
        relayed,
        tokens,
        dir,
    }
}

async fn new_session(state: &Arc<SharedState>, cwd: &std::path::Path) -> SessionId {
    let created = handle_request(
        ClientRequest::NewSession(NewSessionRequest {
            cwd: Some(cwd.to_path_buf()),
            ..NewSessionRequest::default()
        }),
        state,
    )
    .await
    .expect("starts");
    serde_json::from_value::<NewSessionResponse>(created)
        .expect("decodes")
        .session_id
        .to_string()
}

async fn call(
    state: &Arc<SharedState>,
    request: DaemonRequest,
) -> Result<serde_json::Value, RpcError> {
    handle_daemon_request(request, state).await
}

async fn row(state: &Arc<SharedState>, session_id: &str) -> SessionInfo {
    let listed = handle_request(
        ClientRequest::ListSessions(ListSessionsRequest::default()),
        state,
    )
    .await
    .expect("lists");
    serde_json::from_value::<ListSessionsResponse>(listed)
        .expect("decodes")
        .sessions
        .into_iter()
        .find(|row| row.id == session_id)
        .unwrap_or_else(|| panic!("{session_id} is listed"))
}

async fn transcript_once_it_reads(
    state: &Arc<SharedState>,
    session_id: &str,
    text: &str,
) -> Vec<TranscriptEntry> {
    tokio::time::timeout(SOON, async {
        loop {
            let opened = handle_request(
                ClientRequest::OpenSession(OpenSessionRequest {
                    session_id: session_id.to_string(),
                    limit: None,
                }),
                state,
            )
            .await
            .expect("opens");
            let transcript = serde_json::from_value::<OpenSessionResponse>(opened)
                .expect("decodes")
                .transcript;
            if transcript
                .iter()
                .filter_map(said)
                .any(|(_, said)| said.ends_with(text))
            {
                return transcript;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{session_id} never reads {text:?}"))
}

fn sender(transcript: &[TranscriptEntry]) -> Option<String> {
    transcript.iter().find_map(|entry| match &entry.body {
        EntryBody::SessionMessage(message) => {
            message.sender_session_id.value().map(ToString::to_string)
        }
        _ => None,
    })
}

#[tokio::test]
async fn a_session_starts_and_prompts_a_session_on_a_relayed_agent() {
    let hub = hub("relayed", None);
    let parent = new_session(&hub.state, hub.dir.path()).await;
    let tokens = hub.state.extensions.session_tokens();
    let token = tokens.mint().expect("mints");
    tokens.bind(&token, parent.clone());

    let started = call(
        &hub.state,
        DaemonRequest::StartSelf(StartSelfRequest {
            token,
            adapter: Some("relayed/build".to_string()),
            title: Some("Relayed work".to_string()),
            prompt: Some("take this on".to_string()),
            ..StartSelfRequest::default()
        }),
    )
    .await
    .expect("starts on the relayed server");
    let child = serde_json::from_value::<NewSessionResponse>(started)
        .expect("decodes")
        .session_id
        .to_string();

    let started = row(&hub.relayed, &child).await;
    assert_eq!(started.uniji.adapter, "build");
    assert_eq!(started.title, "Relayed work");
    assert_eq!(started.cwd.as_deref(), Some(hub.dir.path()));
    let transcript = transcript_once_it_reads(&hub.relayed, &child, "take this on").await;
    let prompt = transcript
        .iter()
        .filter_map(said)
        .map(|(_, said)| said)
        .find(|said| said.ends_with("take this on"))
        .expect("prompted");
    assert!(
        prompt.contains(&parent),
        "the first prompt names the calling session, which its server does not list: {prompt}"
    );
}

async fn start_from_a_session(hub: &Hub) -> Result<serde_json::Value, RpcError> {
    let tokens = hub.state.extensions.session_tokens();
    let token = tokens.mint().expect("mints");
    let parent = new_session(&hub.state, hub.dir.path()).await;
    tokens.bind(&token, parent);
    let request = StartSelfRequest {
        token,
        adapter: Some("relayed/build".to_string()),
        ..StartSelfRequest::default()
    };
    call(&hub.state, DaemonRequest::StartSelf(request)).await
}

async fn start_from_a_client(hub: &Hub, agent: Option<&str>) -> serde_json::Value {
    let mut request = NewSessionRequest {
        cwd: Some(hub.dir.path().to_path_buf()),
        ..NewSessionRequest::default()
    };
    if let Some(agent) = agent {
        request = request.with_adapter(agent.to_string());
    }
    let params = serde_json::to_value(request).expect("encodes");
    let mut client = Client::to(&hub.state).await;
    client.call(method::NEW_SESSION, params).await
}

async fn sessions_on(state: &Arc<SharedState>) -> usize {
    let request = ClientRequest::ListSessions(ListSessionsRequest::default());
    let listed = handle_request(request, state).await.expect("lists");
    let listed = serde_json::from_value::<ListSessionsResponse>(listed).expect("decodes");
    listed.sessions.len()
}

fn assert_guarded(refused: &serde_json::Value, name: &str) {
    assert_eq!(refused["data"]["reason"], "hooksNotLoaded", "{refused}");
    assert_eq!(refused["data"]["name"], name, "{refused}");
    for said in [&refused["message"], &refused["data"]["detail"]] {
        let said = said.as_str().expect("a sentence");
        assert!(said.contains("`no-push.sh`"), "names the guard: {said}");
        assert!(!said.contains("s3cret"), "keeps its arguments: {said}");
    }
}

#[tokio::test]
async fn a_guard_on_calls_refuses_a_session_tools_start_on_a_relayed_server() {
    let hub = hub_declaring(GUARD, adapter("claude", "c"));

    let refused = start_from_a_session(&hub).await.expect_err("is refused");

    let refused = serde_json::to_value(refused).expect("encodes");
    assert_guarded(&refused, "relayed/build");
    assert_eq!(sessions_on(&hub.relayed).await, 0);
}

#[tokio::test]
async fn a_guard_on_calls_refuses_a_clients_start_on_a_relayed_server() {
    let hub = hub_declaring(GUARD, adapter("claude", "c"));

    let refused = start_from_a_client(&hub, Some("relayed/build")).await;

    assert_guarded(&refused["error"], "relayed/build");
    assert_eq!(sessions_on(&hub.relayed).await, 0);
    let own = start_from_a_client(&hub, Some("claude")).await;
    assert!(own["result"]["sessionId"].is_string(), "{own}");
}

#[tokio::test]
async fn a_guard_on_calls_refuses_a_clients_start_on_a_relayed_default_agent() {
    let hub = hub_declaring(GUARD, Vec::new());

    let refused = start_from_a_client(&hub, None).await;

    assert_guarded(&refused["error"], "relayed");
    assert_eq!(sessions_on(&hub.relayed).await, 0);
}

#[tokio::test]
async fn a_hook_after_calls_alone_lets_a_relayed_session_start() {
    let hub = hub_declaring(OBSERVER, adapter("claude", "c"));

    start_from_a_session(&hub).await.expect("starts");
    let started = start_from_a_client(&hub, Some("relayed/build")).await;

    assert!(started["result"]["sessionId"].is_string(), "{started}");
    assert_eq!(sessions_on(&hub.relayed).await, 2);
}

#[tokio::test]
async fn a_relayed_session_acts_through_its_own_token() {
    let hub = hub("named", Some(ToolCaller::Named(CALLER_KEY)));
    let relayed = new_session(&hub.relayed, hub.dir.path()).await;
    let token = hub
        .state
        .extensions
        .session_tokens()
        .mint_unkept(relayed.clone())
        .expect("mints");

    call(
        &hub.state,
        DaemonRequest::SetSelfTitle(SetSelfTitleRequest {
            token: token.clone(),
            title: Some("Named on its server".to_string()),
        }),
    )
    .await
    .expect("renames");
    assert_eq!(
        row(&hub.relayed, &relayed).await.title,
        "Named on its server"
    );

    let started = call(
        &hub.state,
        DaemonRequest::StartSelf(StartSelfRequest {
            token: token.clone(),
            adapter: Some("claude".to_string()),
            prompt: Some("from a relayed session".to_string()),
            ..StartSelfRequest::default()
        }),
    )
    .await
    .expect("starts a session of the daemon's own");
    let child = serde_json::from_value::<NewSessionResponse>(started)
        .expect("decodes")
        .session_id
        .to_string();
    let started = row(&hub.state, &child).await;
    assert_eq!(started.uniji.parent.as_deref(), Some(relayed.as_str()));
    assert_eq!(started.cwd.as_deref(), Some(hub.dir.path()));

    let listed = call(
        &hub.state,
        DaemonRequest::ListSelf(ListSelfRequest {
            token: token.clone(),
            archived: None,
        }),
    )
    .await
    .expect("lists");
    assert_eq!(listed["caller"], relayed.as_str());
    assert!(
        listed["sessions"]
            .as_array()
            .expect("rows")
            .iter()
            .any(|row| row["sessionId"] == relayed.as_str()),
        "the relayed caller is listed: {listed}"
    );

    let refused = call(
        &hub.state,
        DaemonRequest::ArchiveSelf(ArchiveSelfRequest {
            token,
            session_id: None,
            note: None,
            force: None,
        }),
    )
    .await
    .expect_err("archive is the daemon's own sessions'");
    assert!(refused.message.contains("relayed server"), "{refused:?}");
}

#[tokio::test]
async fn a_server_naming_no_caller_starts_a_person_s_session_where_it_is_told() {
    let hub = hub("unnamed", Some(ToolCaller::Unnamed));
    let token = hub.tokens["unnamed"].clone();

    let refused = call(
        &hub.state,
        DaemonRequest::StartSelf(StartSelfRequest {
            token: token.clone(),
            adapter: Some("claude".to_string()),
            prompt: Some("go".to_string()),
            ..StartSelfRequest::default()
        }),
    )
    .await
    .expect_err("no caller, no directory to default to");
    assert!(refused.message.contains("cwd"), "{refused:?}");

    let started = call(
        &hub.state,
        DaemonRequest::StartSelf(StartSelfRequest {
            token: token.clone(),
            adapter: Some("claude".to_string()),
            cwd: Some(hub.dir.path().display().to_string()),
            prompt: Some("go".to_string()),
            ..StartSelfRequest::default()
        }),
    )
    .await
    .expect("starts");
    let child = serde_json::from_value::<NewSessionResponse>(started)
        .expect("decodes")
        .session_id
        .to_string();
    assert_eq!(row(&hub.state, &child).await.uniji.parent, None);
    let transcript = transcript_once_it_reads(&hub.state, &child, "go").await;
    assert_eq!(sender(&transcript), None, "the prompt reads as a person's");

    let refused = call(
        &hub.state,
        DaemonRequest::SetSelfTitle(SetSelfTitleRequest {
            token,
            title: Some("mine".to_string()),
        }),
    )
    .await
    .expect_err("there is no calling session to rename");
    assert!(refused.message.contains("name none"), "{refused:?}");
}

#[tokio::test]
async fn a_server_that_names_its_caller_is_refused_a_call_made_as_itself() {
    let hub = hub("named", Some(ToolCaller::Named(CALLER_KEY)));

    let refused = call(
        &hub.state,
        DaemonRequest::StartSelf(StartSelfRequest {
            token: hub.tokens["named"].clone(),
            cwd: Some(hub.dir.path().display().to_string()),
            ..StartSelfRequest::default()
        }),
    )
    .await
    .expect_err("the server's token is not a session's");
    assert!(refused.message.contains("names its caller"), "{refused:?}");
}

fn bound(state: &Arc<SharedState>, session_id: &str) -> String {
    let tokens = state.extensions.session_tokens();
    let token = tokens.mint().expect("mints");
    tokens.bind(&token, session_id.to_string());
    token
}

fn send(token: String, to: &str) -> DaemonRequest {
    DaemonRequest::SendSelf(SendSelfRequest {
        token,
        session_id: to.to_string(),
        message: "and the docs".to_string(),
    })
}

#[tokio::test]
async fn a_message_to_an_idle_relayed_session_is_not_queued() {
    let hub = hub("relayed", None);
    let caller = new_session(&hub.state, hub.dir.path()).await;
    let recipient = new_session(&hub.relayed, hub.dir.path()).await;

    let answer = call(&hub.state, send(bound(&hub.state, &caller), &recipient))
        .await
        .expect("sent");

    assert_eq!(answer, serde_json::json!({"queued": false}));
    transcript_once_it_reads(&hub.relayed, &recipient, "and the docs").await;
}

#[tokio::test]
async fn a_message_to_a_busy_relayed_session_is_answered_queued_before_its_turn_ends() {
    let gate = Gate::closed();
    let hub = hub_over(
        "relayed",
        None,
        gated_adapter("build", "b", Some(gate.clone())),
    );
    let caller = new_session(&hub.state, hub.dir.path()).await;
    let recipient = new_session(&hub.relayed, hub.dir.path()).await;
    let turn = tokio::spawn({
        let relayed = Arc::clone(&hub.relayed);
        let request = PromptRequest::text(recipient.clone(), "work".to_string());
        async move { handle_request(ClientRequest::Prompt(request), &relayed).await }
    });
    tokio::time::timeout(SOON, async {
        while !relay_callers::row(&hub.state, &recipient)
            .await
            .expect("listed in time")
            .is_some_and(|row| row.status().has_turn())
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the hub lists the turn");

    let answer = Box::pin(tokio::time::timeout(
        Duration::from_secs(5),
        call(&hub.state, send(bound(&hub.state, &caller), &recipient)),
    ))
    .await
    .expect("answered while the turn still runs")
    .expect("sent");

    assert_eq!(answer, serde_json::json!({"queued": true}));
    tokio::time::timeout(SOON, async {
        while hub.relayed.sessions.lock().await[&recipient]
            .turn
            .as_ref()
            .map(TurnControl::accepted_turns)
            != Some(2)
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the message waits behind the turn");
    gate.open();
    turn.await.expect("joins").expect("accepted");
    transcript_once_it_reads(&hub.relayed, &recipient, "and the docs").await;
}

#[tokio::test(start_paused = true)]
async fn a_call_while_a_relayed_server_has_not_listed_says_it_did_not_answer() {
    let (state, _events) = harness(adapter("claude", "c"));
    relay_silent(&state, "slow");
    let token = bound(&state, "b:1:somewhere");

    let refused = call(
        &state,
        DaemonRequest::SetSelfTitle(SetSelfTitleRequest {
            token,
            title: Some("mine".to_string()),
        }),
    )
    .await
    .expect_err("the server never lists");

    assert!(
        refused.message.contains("slow did not answer"),
        "{refused:?}"
    );
}
