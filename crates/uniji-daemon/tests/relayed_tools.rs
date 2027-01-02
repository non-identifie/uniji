//! `_sh.uniji/self/*` across relayed servers: a daemon session starting a session on a relayed
//! agent, a relayed session acting through its own token, and a relayed server whose calls
//! name no session.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

use crate::calls::{bound, git, new_session_in, row, transcript};
use uniji_config::UserConfig;
use uniji_daemon::adapter::AdapterRunner;
use uniji_daemon::ipc::{handle_daemon_request, handle_request};
use uniji_daemon::message_hops::MESSAGE_HOPS_MAX;
use uniji_daemon::proxy::TraceLog;
use uniji_daemon::session_home;
use uniji_daemon::state::{SharedState, TurnControl};
use uniji_daemon::testing::{
    Altered, CancelLog, Gate, ToolCaller, cancellable_stub_runner, gated_erroring_stub_runner,
    harness, harness_at, harness_hooked, relay_daemons, relay_daemons_altered, relay_silent, said,
    stub_runner,
};
use uniji_protocol::daemon::{
    ArchiveSelfRequest, AttachSelfRequest, DaemonRequest, ListSelfRequest, SendSelfRequest,
    SetSelfTitleRequest, StartSelfRequest,
};
use uniji_protocol::entry::{EntryBody, TranscriptEntry};
use uniji_protocol::prompt::{CancelSessionNotification, PromptRequest, PromptRequestExt as _};
use uniji_protocol::{RpcError, error_code, method};
use uniji_protocol::{
    request::ClientRequest,
    session::{
        ArchiveSessionRequest, ListSessionsRequest, ListSessionsResponse, NewSessionRequest,
        NewSessionResponse, SessionId, SessionInfo,
    },
};

use crate::hub::Client;

pub(crate) const SOON: Duration = Duration::from_secs(10);

pub(crate) fn adapter(name: &str, prefix: &'static str) -> Vec<(String, AdapterRunner)> {
    gated_adapter(name, prefix, None)
}

pub(crate) fn gated_adapter(
    name: &str,
    prefix: &'static str,
    gate: Option<Gate>,
) -> Vec<(String, AdapterRunner)> {
    let runner = stub_runner(prefix, gate, TraceLog::new(), Arc::new(AtomicUsize::new(0)));
    vec![(name.to_string(), runner)]
}

pub(crate) struct Hub {
    pub(crate) state: Arc<SharedState>,
    pub(crate) relayed: Arc<SharedState>,
    tokens: BTreeMap<String, String>,
    pub(crate) dir: tempfile::TempDir,
}

pub(crate) const CALLER_KEY: &str = "example.test/sessionID";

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
    let (relayed, _events) = harness_at(dir.path().join("relayed/sessions"), agents);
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

pub(crate) async fn call(
    state: &Arc<SharedState>,
    request: DaemonRequest,
) -> Result<serde_json::Value, RpcError> {
    handle_daemon_request(request, state).await
}

async fn transcript_once_it_reads(
    state: &Arc<SharedState>,
    session_id: &str,
    text: &str,
) -> Vec<TranscriptEntry> {
    tokio::time::timeout(SOON, async {
        loop {
            let transcript = transcript(state, session_id).await;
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
    let parent = new_session_in(&hub.state, hub.dir.path()).await;
    let token = bound(&hub.state, &parent);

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
    assert_eq!(
        started.uniji.parent, None,
        "its server lists no such parent"
    );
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
    let parent = new_session_in(&hub.state, hub.dir.path()).await;
    tokens.bind(&token, parent);
    let request = StartSelfRequest {
        token,
        adapter: Some("relayed/build".to_string()),
        ..StartSelfRequest::default()
    };
    call(&hub.state, DaemonRequest::StartSelf(request)).await
}

#[tokio::test]
async fn a_relayed_start_in_a_worktree_names_no_source() {
    let hub = hub("relayed", None);
    let parent = new_session_in(&hub.state, hub.dir.path()).await;
    let token = bound(&hub.state, &parent);
    let repo = hub.dir.path().join("repo");
    std::fs::create_dir(&repo).expect("makes the repository");
    git(&repo, &["init", "-q"]);
    git(&repo, &["commit", "-q", "--allow-empty", "-m", "first"]);
    let request = StartSelfRequest {
        token,
        adapter: Some("relayed/build".to_string()),
        cwd: Some(repo.to_string_lossy().into_owned()),
        worktree: Some(true),
        ..StartSelfRequest::default()
    };

    let started = call(&hub.state, DaemonRequest::StartSelf(request))
        .await
        .expect("starts");

    assert!(started.get("sessionId").is_some(), "{started}");
    assert_eq!(started.get("worktreeSource"), None);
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
    let relayed = new_session_in(&hub.relayed, hub.dir.path()).await;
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

    let attach = AttachSelfRequest {
        token,
        path: "report.pdf".to_string(),
    };
    let refused = call(&hub.state, DaemonRequest::AttachSelf(attach))
        .await
        .expect_err("a file is attached to the daemon's own sessions");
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
async fn a_start_naming_no_agent_from_outside_the_daemon_runs_its_default() {
    let named = hub("named", Some(ToolCaller::Named(CALLER_KEY)));
    let relayed = new_session_in(&named.relayed, named.dir.path()).await;
    let tokens = named.state.extensions.session_tokens();
    let from_relayed = tokens.mint_unkept(relayed).expect("mints");
    let unnamed = hub("unnamed", Some(ToolCaller::Unnamed));
    let from_unnamed = unnamed.tokens["unnamed"].clone();

    for (hub, token) in [(&named, from_relayed), (&unnamed, from_unnamed)] {
        let request = StartSelfRequest {
            token: token.clone(),
            cwd: Some(hub.dir.path().display().to_string()),
            ..StartSelfRequest::default()
        };
        let started = call(&hub.state, DaemonRequest::StartSelf(request))
            .await
            .expect("starts");
        let child = started["sessionId"].as_str().expect("an id").to_string();
        assert_eq!(row(&hub.state, &child).await.uniji.adapter, "claude");

        let request = ListSelfRequest {
            token,
            archived: None,
        };
        let listed = call(&hub.state, DaemonRequest::ListSelf(request))
            .await
            .expect("lists");
        assert_eq!(listed.get("callerAgent"), None);
    }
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

pub(crate) fn send(token: String, to: &str) -> DaemonRequest {
    DaemonRequest::SendSelf(SendSelfRequest {
        token,
        session_id: to.to_string(),
        message: "and the docs".to_string(),
    })
}

#[tokio::test]
async fn a_message_to_an_idle_relayed_session_is_not_queued() {
    let hub = hub("relayed", None);
    let caller = new_session_in(&hub.state, hub.dir.path()).await;
    let recipient = new_session_in(&hub.relayed, hub.dir.path()).await;

    let answer = call(&hub.state, send(bound(&hub.state, &caller), &recipient))
        .await
        .expect("sent");

    assert_eq!(answer, serde_json::json!({"queued": false}));
    transcript_once_it_reads(&hub.relayed, &recipient, "and the docs").await;
}

pub(crate) async fn queued_behind_the_turn(hub: &Hub, session: &SessionId) {
    tokio::time::timeout(SOON, async {
        while hub.relayed.sessions.lock().await[session]
            .turn
            .as_ref()
            .map(TurnControl::accepted_turns)
            != Some(2)
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the prompt waits behind the turn");
}

#[tokio::test]
async fn a_message_to_a_busy_relayed_session_is_answered_queued_before_its_turn_ends() {
    let gate = Gate::closed();
    let hub = hub_over(
        "relayed",
        None,
        gated_adapter("build", "b", Some(gate.clone())),
    );
    let caller = new_session_in(&hub.state, hub.dir.path()).await;
    let recipient = new_session_in(&hub.relayed, hub.dir.path()).await;
    let turn = tokio::spawn({
        let relayed = Arc::clone(&hub.relayed);
        let request = PromptRequest::text(recipient.clone(), "work".to_string());
        async move { handle_request(ClientRequest::Prompt(request), &relayed).await }
    });
    tokio::time::timeout(SOON, async {
        while !session_home::row(&hub.state, &recipient)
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
    queued_behind_the_turn(&hub, &recipient).await;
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

/// A daemon's session and a relayed one, each with the token its agent calls with.
struct Pair {
    hub: Hub,
    own: (SessionId, String),
    relayed: (SessionId, String),
}

async fn pair() -> Pair {
    let hub = hub("relayed", Some(ToolCaller::Named(CALLER_KEY)));
    let own = new_session_in(&hub.state, hub.dir.path()).await;
    let relayed = new_session_in(&hub.relayed, hub.dir.path()).await;
    let (own_token, relayed_token) = (bound(&hub.state, &own), bound(&hub.state, &relayed));
    Pair {
        hub,
        own: (own, own_token),
        relayed: (relayed, relayed_token),
    }
}

impl Pair {
    /// Sends the `nth` message of a conversation the daemon's session opens, and waits until
    /// its recipient has it.
    async fn message(&self, nth: u32) -> Result<(), RpcError> {
        let from_own = nth.is_multiple_of(2);
        let ((_, token), (to, _), state) = if from_own {
            (&self.own, &self.relayed, &self.hub.relayed)
        } else {
            (&self.relayed, &self.own, &self.hub.state)
        };
        let message = format!("message {nth}.");
        let request = SendSelfRequest {
            token: token.clone(),
            session_id: to.clone(),
            message: message.clone(),
        };
        call(&self.hub.state, DaemonRequest::SendSelf(request)).await?;
        transcript_once_it_reads(state, to, &message).await;
        Ok(())
    }

    async fn spend_the_budget(&self) {
        for nth in 0..MESSAGE_HOPS_MAX {
            self.message(nth)
                .await
                .unwrap_or_else(|error| panic!("message {nth} is sent: {error:?}"));
        }
        assert_over_budget(&self.message(MESSAGE_HOPS_MAX).await);
    }
}

fn assert_over_budget<T: std::fmt::Debug>(sent: &Result<T, RpcError>) {
    let refused = sent.as_ref().expect_err("past the budget");
    assert_eq!(refused.code, error_code::INVALID_REQUEST, "{refused:?}");
    assert!(
        refused.message.contains("since a person last wrote"),
        "{refused:?}"
    );
}

#[tokio::test]
async fn a_conversation_with_a_relayed_session_stops_at_the_budget() {
    let pair = pair().await;

    pair.spend_the_budget().await;

    let transcript =
        transcript_once_it_reads(&pair.hub.relayed, &pair.relayed.0, "message 6.").await;
    let past = format!("message {MESSAGE_HOPS_MAX}.");
    assert!(
        !transcript
            .iter()
            .filter_map(said)
            .any(|(_, said)| said.ends_with(&past)),
        "the refused message reached the relayed session"
    );
}

#[tokio::test]
async fn a_relayed_session_past_the_budget_is_refused_its_next_message_and_start_s_prompt() {
    let pair = pair().await;
    for nth in 1..=MESSAGE_HOPS_MAX {
        pair.message(nth).await.expect("sent");
    }

    assert_over_budget(&pair.message(MESSAGE_HOPS_MAX + 1).await);
    let start = StartSelfRequest {
        token: pair.relayed.1.clone(),
        adapter: Some("relayed/build".to_string()),
        prompt: Some("carry on".to_string()),
        ..StartSelfRequest::default()
    };
    assert_over_budget(&call(&pair.hub.state, DaemonRequest::StartSelf(start)).await);
}

#[tokio::test]
async fn a_persons_prompt_through_the_hub_resets_a_relayed_sessions_count() {
    let pair = pair().await;
    for nth in 1..=MESSAGE_HOPS_MAX {
        pair.message(nth).await.expect("sent");
    }
    assert_over_budget(&pair.message(MESSAGE_HOPS_MAX + 1).await);
    let mut person = Client::to(&pair.hub.state).await;
    let session = serde_json::json!({"sessionId": pair.relayed.0});
    person.call(method::RESUME, session).await;

    let prompt = PromptRequest::text(pair.relayed.0.clone(), "go on".to_string());
    let prompt = serde_json::to_value(prompt).expect("encodes");
    let answered = person.call(method::PROMPT, prompt).await;
    assert!(answered.get("result").is_some(), "{answered}");

    pair.message(MESSAGE_HOPS_MAX + 1)
        .await
        .expect("a person writing opens the budget again");
}

#[tokio::test]
async fn a_message_a_relayed_server_refuses_leaves_the_count_as_it_was() {
    let (state, _events) = harness(adapter("claude", "c"));
    let (relayed, _events) = harness(adapter("build", "b"));
    let dir = tempfile::tempdir().expect("tempdir");
    let servers = [("relayed", None, Arc::clone(&relayed))];
    let tokens = dir.path().join("relay-tokens.json");
    relay_daemons_altered(&state, &servers, &tokens, Altered::PromptsRefused);
    let own = new_session_in(&state, dir.path()).await;
    let recipient = new_session_in(&relayed, dir.path()).await;
    if let Some(entry) = state.sessions.lock().await.get_mut(&own) {
        entry.message_hops = MESSAGE_HOPS_MAX - 1;
    }

    let refused = call(&state, send(bound(&state, &own), &recipient))
        .await
        .expect_err("the server refuses the prompt");

    assert!(
        refused.message.contains("the prompt is refused"),
        "{refused:?}"
    );
    call(&state, send(bound(&state, &recipient), &own))
        .await
        .expect("a message never taken spends none of the budget");
}

async fn archive_on_its_server(hub: &Hub, session_id: &SessionId) {
    let request = ArchiveSessionRequest::new(session_id.clone());
    handle_request(ClientRequest::Archive(request), &hub.relayed)
        .await
        .expect("archives");
    tokio::time::timeout(SOON, async {
        while session_home::row(&hub.state, session_id)
            .await
            .expect("listed in time")
            .is_none_or(|row| row.uniji.archived_at.is_none())
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the hub lists the archive");
}

#[tokio::test]
async fn a_message_to_an_archived_relayed_session_is_refused_and_leaves_it_archived() {
    let hub = hub("relayed", None);
    let caller = new_session_in(&hub.state, hub.dir.path()).await;
    let recipient = new_session_in(&hub.relayed, hub.dir.path()).await;
    archive_on_its_server(&hub, &recipient).await;

    let refused = call(&hub.state, send(bound(&hub.state, &caller), &recipient))
        .await
        .expect_err("an archived session takes no message");

    assert_eq!(refused.code, error_code::INVALID_PARAMS, "{refused:?}");
    assert_eq!(
        refused.message,
        format!("session {recipient} is archived; unarchive it first")
    );
    let sessions = hub.relayed.sessions.lock().await;
    assert!(sessions[&recipient].archived_at.is_some());
}

async fn listed_by(state: &Arc<SharedState>, token: &str, archived: bool) -> Vec<SessionInfo> {
    let request = ListSelfRequest {
        token: token.to_string(),
        archived: archived.then_some(true),
    };
    let listed = call(state, DaemonRequest::ListSelf(request))
        .await
        .expect("lists");
    serde_json::from_value::<ListSessionsResponse>(listed)
        .expect("decodes")
        .sessions
}

#[tokio::test]
async fn an_archived_relayed_session_is_listed_only_when_asked() {
    let hub = hub("relayed", None);
    let caller = new_session_in(&hub.state, hub.dir.path()).await;
    let kept = new_session_in(&hub.relayed, hub.dir.path()).await;
    let archived = new_session_in(&hub.relayed, hub.dir.path()).await;
    archive_on_its_server(&hub, &archived).await;
    let token = bound(&hub.state, &caller);
    let has = |rows: &[SessionInfo], id: &SessionId| rows.iter().any(|row| row.id == *id);

    let open = listed_by(&hub.state, &token, false).await;
    let every = listed_by(&hub.state, &token, true).await;

    assert!(has(&open, &kept) && !has(&open, &archived), "{open:?}");
    assert!(has(&every, &kept) && has(&every, &archived), "{every:?}");
}

#[tokio::test]
async fn a_session_starts_with_the_agent_a_relayed_row_names() {
    let hub = hub("relayed", None);
    let caller = new_session_in(&hub.state, hub.dir.path()).await;
    let relayed = new_session_in(&hub.relayed, hub.dir.path()).await;
    session_home::row(&hub.state, &relayed)
        .await
        .expect("listed in time");
    let token = bound(&hub.state, &caller);

    let listed = listed_by(&hub.state, &token, false).await;
    let agent = listed
        .into_iter()
        .find(|row| row.id == relayed)
        .expect("listed")
        .uniji
        .adapter;

    assert_eq!(agent, "relayed/build");
    let start = StartSelfRequest {
        token,
        adapter: Some(agent),
        ..StartSelfRequest::default()
    };
    call(&hub.state, DaemonRequest::StartSelf(start))
        .await
        .expect("starts");
    assert_eq!(sessions_on(&hub.relayed).await, 2);
}

/// A relayed session whose turn runs until `gate` opens, with the token its agent calls with.
pub(crate) struct Working {
    pub(crate) hub: Hub,
    pub(crate) gate: Gate,
    pub(crate) session: SessionId,
    pub(crate) token: String,
}

/// Long enough for an archive wrongly armed to land.
pub(crate) const SETTLED: Duration = Duration::from_millis(500);

pub(crate) async fn working() -> Working {
    let gate = Gate::closed();
    working_on(gated_adapter("build", "b", Some(gate.clone())), gate, None).await
}

pub(crate) async fn working_on(
    agents: Vec<(String, AdapterRunner)>,
    gate: Gate,
    altered: Option<Altered>,
) -> Working {
    let caller = Some(ToolCaller::Named(CALLER_KEY));
    let hub = match altered {
        None => hub_over("relayed", caller, agents),
        Some(altered) => {
            let (state, _events) = harness(adapter("claude", "c"));
            let (relayed, _events) = harness(agents);
            let dir = tempfile::tempdir().expect("tempdir");
            let servers = [("relayed", caller, Arc::clone(&relayed))];
            let tokens = dir.path().join("relay-tokens.json");
            relay_daemons_altered(&state, &servers, &tokens, altered);
            Hub {
                state,
                relayed,
                tokens: BTreeMap::new(),
                dir,
            }
        }
    };
    let session = new_session_in(&hub.relayed, hub.dir.path()).await;
    let prompt = PromptRequest::text(session.clone(), "work".to_string());
    handle_request(ClientRequest::Prompt(prompt), &hub.relayed)
        .await
        .expect("accepted");
    let token = bound(&hub.state, &session);
    Working {
        hub,
        gate,
        session,
        token,
    }
}

impl Working {
    async fn archive(&self, id: Option<&str>) -> Result<serde_json::Value, RpcError> {
        let request = ArchiveSelfRequest::new(self.token.clone(), id.map(ToString::to_string));
        call(&self.hub.state, DaemonRequest::ArchiveSelf(request)).await
    }

    async fn arm(&self) {
        let answer = self.archive(None).await.expect("armed");
        assert_eq!(answer, serde_json::json!({"outcome": "armed"}));
        assert!(!self.is_archived().await);
    }

    async fn is_archived(&self) -> bool {
        let sessions = self.hub.relayed.sessions.lock().await;
        sessions[&self.session].archived_at.is_some()
    }

    async fn is_archived_soon(&self) {
        tokio::time::timeout(SOON, async {
            while !self.is_archived().await {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("its server archives it");
    }

    async fn stays_listed_once_its_turns_end(&self) {
        tokio::time::timeout(SOON, async {
            while session_home::row(&self.hub.state, &self.session)
                .await
                .expect("listed in time")
                .is_none_or(|row| row.status().has_turn())
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the hub lists the turn's end");
        tokio::time::sleep(SETTLED).await;
        assert!(!self.is_archived().await);
    }
}

#[tokio::test]
async fn a_relayed_session_archives_on_its_server_once_its_turn_ends() {
    let working = working().await;

    working.arm().await;
    tokio::time::sleep(SETTLED).await;
    assert!(!working.is_archived().await, "its turn still runs");
    working.gate.open();

    working.is_archived_soon().await;
}

#[tokio::test]
async fn a_relayed_session_naming_itself_twice_archives_once_its_turn_ends() {
    let working = working().await;

    working.arm().await;
    let again = working.archive(Some(&working.session)).await;
    assert_eq!(
        again.expect("armed"),
        serde_json::json!({"outcome": "armed"})
    );
    working.gate.open();

    working.is_archived_soon().await;
}

#[tokio::test]
async fn a_cancel_keeps_an_armed_relayed_session() {
    let gate = Gate::closed();
    let runner = cancellable_stub_runner("b", Some(gate.clone()), CancelLog::default());
    let working = working_on(vec![("build".to_string(), runner)], gate, None).await;
    working.arm().await;

    let cancel = CancelSessionNotification::new(working.session.clone());
    uniji_daemon::ipc::cancel_session(cancel, &working.hub.relayed)
        .await
        .expect("cancels");

    working.stays_listed_once_its_turns_end().await;
}

#[tokio::test]
async fn a_failed_turn_keeps_an_armed_relayed_session() {
    let gate = Gate::closed();
    let runner = gated_erroring_stub_runner("b", "out of tokens", gate.clone());
    let working = working_on(vec![("build".to_string(), runner)], gate, None).await;
    working.arm().await;

    working.gate.open();

    working.stays_listed_once_its_turns_end().await;
}

#[tokio::test]
async fn a_persons_prompt_during_the_turn_keeps_an_armed_relayed_session() {
    let working = working().await;
    working.arm().await;
    let mut person = Client::to(&working.hub.state).await;
    let session = serde_json::json!({"sessionId": working.session});
    person.call(method::RESUME, session).await;

    let prompt = PromptRequest::text(working.session.clone(), "one more".to_string());
    let prompt = serde_json::to_value(prompt).expect("encodes");
    let asked = person.ask(method::PROMPT, prompt).await;
    queued_behind_the_turn(&working.hub, &working.session).await;
    working.gate.open();
    let answered = person.answer(asked).await;
    assert!(answered.get("result").is_some(), "{answered}");

    working.stays_listed_once_its_turns_end().await;
}

#[tokio::test]
async fn a_prompt_sent_on_its_own_server_keeps_an_armed_relayed_session() {
    let working = working().await;
    working.arm().await;
    let later = tokio::spawn({
        let relayed = Arc::clone(&working.hub.relayed);
        let prompt = PromptRequest::text(working.session.clone(), "one more".to_string());
        async move { handle_request(ClientRequest::Prompt(prompt), &relayed).await }
    });
    queued_behind_the_turn(&working.hub, &working.session).await;

    working.gate.open();
    later.await.expect("joins").expect("accepted");

    working.stays_listed_once_its_turns_end().await;
}

#[tokio::test]
async fn a_relayed_session_its_server_does_not_open_is_not_armed() {
    let refused = refused_on(Altered::OpensRefused).await;

    assert!(
        refused.message.contains("the open is refused"),
        "{refused:?}"
    );
}

#[tokio::test]
async fn a_message_during_the_turn_keeps_an_armed_relayed_session() {
    let working = working().await;
    working.arm().await;
    let sender = new_session_in(&working.hub.state, working.hub.dir.path()).await;
    let message = send(bound(&working.hub.state, &sender), &working.session);

    call(&working.hub.state, message).await.expect("sent");
    working.gate.open();

    working.stays_listed_once_its_turns_end().await;
}

#[tokio::test]
async fn a_relayed_session_is_refused_the_archive_of_another() {
    let working = working().await;
    let other = new_session_in(&working.hub.relayed, working.hub.dir.path()).await;

    let refused = working.archive(Some(&other)).await.expect_err("refused");

    assert_eq!(refused.code, error_code::INVALID_REQUEST, "{refused:?}");
    assert!(refused.message.contains("only itself"), "{refused:?}");
    working.gate.open();
    working.stays_listed_once_its_turns_end().await;
    let sessions = working.hub.relayed.sessions.lock().await;
    assert_eq!(sessions[&other].archived_at, None);
}

async fn refused_on(altered: Altered) -> RpcError {
    let gate = Gate::closed();
    let agents = gated_adapter("build", "b", Some(gate.clone()));
    let working = working_on(agents, gate, Some(altered)).await;

    let refused = working.archive(None).await.expect_err("refused");

    working.gate.open();
    working.stays_listed_once_its_turns_end().await;
    refused
}

#[tokio::test]
async fn an_archive_its_server_does_not_offer_is_refused_at_the_call() {
    let refused = refused_on(Altered::NoArchive).await;

    assert_eq!(refused.code, error_code::INVALID_REQUEST, "{refused:?}");
    assert!(refused.message.contains("does not archive"), "{refused:?}");
}

#[tokio::test]
async fn an_archive_of_a_bots_chat_is_refused_at_the_call() {
    let refused = refused_on(Altered::BotRows).await;

    let refused = serde_json::to_value(refused).expect("encodes");
    assert_eq!(refused["data"]["reason"], "sessionIsBot", "{refused}");
}

#[tokio::test(start_paused = true)]
async fn an_archive_with_no_turn_listed_is_refused_and_archives_nothing() {
    let hub = hub("relayed", Some(ToolCaller::Named(CALLER_KEY)));
    let idle = new_session_in(&hub.relayed, hub.dir.path()).await;
    let request = ArchiveSelfRequest::new(bound(&hub.state, &idle), None);

    let refused = call(&hub.state, DaemonRequest::ArchiveSelf(request))
        .await
        .expect_err("refused");

    assert!(refused.message.contains("no running turn"), "{refused:?}");
    let sessions = hub.relayed.sessions.lock().await;
    assert_eq!(sessions[&idle].archived_at, None);
}
