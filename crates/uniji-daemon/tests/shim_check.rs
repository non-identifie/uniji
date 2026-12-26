//! A session is refused when its agent would skip the hooks on tool calls: under any of them
//! for an agent with a hook to install, under a `PreToolUse` guard for one with none.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde_json::{Value, json};
use uniji_config::{Hook, UserConfig};
use uniji_daemon::ipc::handle_request;
use uniji_daemon::proxy::TraceLog;
use uniji_daemon::session_meta::SessionMeta;
use uniji_daemon::shim::{Agent, Machine, Shims};
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{
    ForkLog, LoadLog, boot_restored_shimmed, cut_reader_packages, forking_stub_runner,
    harness_shimmed, loadable_stub_runner,
};
use uniji_protocol::RpcError;
use uniji_protocol::entry::EntryBody;
use uniji_protocol::prompt::{PromptRequest, PromptRequestExt as _};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{
    ForkSessionRequest, NewSessionRequest, NewSessionResponse, OpenSessionRequest,
    OpenSessionResponse, RewindMode, RewindRequest,
};

const ON_CALLS: &str = "[[hooks]]\nevent = \"PreToolUse\"\ncommand = \"true\"\n";
const AFTER_CALLS: &str = "[[hooks]]\nevent = \"PostToolUse\"\ncommand = \"true\"\n";
const ON_STOP: &str = "[[hooks]]\nevent = \"Stop\"\ncommand = \"true\"\n";

fn declared(source: &str) -> Vec<Hook> {
    UserConfig::parse(source, Path::new("config.toml"))
        .expect("the file is accepted")
        .hooks
}

struct Home(tempfile::TempDir);

impl Home {
    fn new() -> Self {
        let home = Self(tempfile::tempdir().expect("a home"));
        std::fs::create_dir(home.sessions()).expect("the sessions directory");
        home
    }

    fn hooked() -> Self {
        let home = Self::new();
        let machine = Machine {
            home: home.0.path(),
            var: &|_| None,
            uniji: Path::new("/bin/sh"),
            declared: &|_| None,
        };
        Agent::Claude.install(&machine).expect("installs");
        home
    }

    fn sessions(&self) -> PathBuf {
        self.0.path().join("sessions")
    }

    fn take_the_hook_out(&self) {
        std::fs::remove_file(self.0.path().join(".claude/settings.json")).expect("removes");
    }

    /// What an adapter finds here, its `CLAUDE_CONFIG_DIR` being `config` where there is one.
    fn shims(&self, config: Option<&str>) -> Shims {
        let config = config.map(str::to_string);
        Shims::new(
            self.0.path().to_path_buf(),
            Box::new(move |name| config.clone().filter(|_| name == "CLAUDE_CONFIG_DIR")),
        )
    }

    async fn restored(&self, meta: Value) -> Arc<SharedState> {
        let (hooks, shims) = (declared(ON_CALLS), self.shims(None));
        let meta = declared_meta(meta);
        let runner = loadable_stub_runner("acp", LoadLog::new(), TraceLog::new());
        let adapters = vec![("claude".to_string(), runner)];
        boot_restored_shimmed(&self.sessions(), adapters, hooks, shims, meta)
            .await
            .0
    }

    fn daemon(&self, hooks: &str, config: Option<&str>, meta: Value) -> Arc<SharedState> {
        let meta = declared_meta(meta);
        let shims = self.shims(config);
        harness_shimmed(self.sessions(), adapters(), declared(hooks), shims, meta).0
    }
}

fn declared_meta(meta: Value) -> SessionMeta {
    SessionMeta::from_declared([("claude".to_string(), meta)], Vec::new())
}

fn adapters() -> Vec<(String, uniji_daemon::adapter::AdapterRunner)> {
    let reader = cut_reader_packages()[0].clone();
    let runner = forking_stub_runner("acp", reader, ForkLog::new());
    vec![("claude".to_string(), runner)]
}

async fn start(state: &Arc<SharedState>) -> Result<String, RpcError> {
    let request = ClientRequest::NewSession(NewSessionRequest::default());
    let created = handle_request(request, state).await?;
    let created: NewSessionResponse = serde_json::from_value(created).expect("decodes");
    Ok(created.session_id.to_string())
}

async fn prompt(state: &Arc<SharedState>, session_id: &str) -> Result<Value, RpcError> {
    prompt_with(state, session_id, "hello").await
}

async fn prompt_with(
    state: &Arc<SharedState>,
    session_id: &str,
    text: &str,
) -> Result<Value, RpcError> {
    let prompt = PromptRequest::text(session_id.to_string(), text.to_string());
    handle_request(ClientRequest::Prompt(prompt), state).await
}

fn assert_refused(refused: &RpcError) {
    assert_eq!(refused.reason(), Some("hooksNotLoaded"), "{refused:?}");
    let data = refused.data.as_ref().expect("data");
    assert_eq!(data["name"], "claude");
    let detail = data["detail"].as_str().expect("a detail");
    assert!(detail.contains("uniji hooks install claude"), "{detail}");
}

#[tokio::test]
async fn a_session_whose_agent_would_skip_the_hooks_on_calls_does_not_start() {
    let missing = Home::new().daemon(ON_CALLS, None, json!({}));
    let elsewhere = Home::hooked().daemon(ON_CALLS, Some("/nowhere/claude"), json!({}));
    let sources = json!({"claudeCode": {"options": {"settingSources": ["project"]}}});
    let left_out = Home::hooked().daemon(ON_CALLS, None, sources);
    let observed = Home::new().daemon(AFTER_CALLS, None, json!({}));
    for state in [missing, elsewhere, left_out, observed] {
        assert_refused(&start(&state).await.expect_err("refused"));
        assert!(state.sessions.lock().await.is_empty());
    }
}

#[tokio::test]
async fn a_session_starts_with_the_hook_there_or_no_hook_on_calls() {
    let hooked = Home::hooked();
    start(&hooked.daemon(ON_CALLS, None, json!({})))
        .await
        .expect("its agent runs the hook");
    let unhooked = Home::new();
    for hooks in ["", ON_STOP] {
        start(&unhooked.daemon(hooks, None, json!({})))
            .await
            .expect("no hook to skip");
    }
}

#[tokio::test]
async fn an_agent_uniji_has_no_hook_for_is_refused_only_under_a_guard() {
    let daemon = |hooks: &str| {
        let home = Home::new();
        let runner = adapters().remove(0).1;
        harness_shimmed(
            home.sessions(),
            vec![("grok".to_string(), runner)],
            declared(hooks),
            home.shims(None),
            SessionMeta::default(),
        )
        .0
    };
    start(&daemon(AFTER_CALLS))
        .await
        .expect("a hook that only observes stops no session");
    for hooks in [ON_CALLS.to_string(), format!("{AFTER_CALLS}{ON_CALLS}")] {
        let refused = start(&daemon(&hooks)).await.expect_err("refused");
        assert_eq!(refused.reason(), Some("hooksNotLoaded"), "{refused:?}");
        assert_eq!(refused.data.expect("data")["name"], "grok");
    }
}

#[tokio::test]
async fn a_fork_and_a_rewind_are_refused_as_a_start_is() {
    let home = Home::hooked();
    let state = home.daemon(ON_CALLS, None, json!({}));
    let session_id = start(&state).await.expect("starts");
    prompt(&state, &session_id).await.expect("accepted");
    let opened = handle_request(
        ClientRequest::OpenSession(OpenSessionRequest {
            session_id: session_id.clone(),
            limit: None,
        }),
        &state,
    )
    .await
    .expect("opens");
    let opened: OpenSessionResponse = serde_json::from_value(opened).expect("decodes");
    let message_id = opened
        .transcript
        .iter()
        .find_map(|entry| match &entry.body {
            EntryBody::UserMessage(message) => Some(message.message_id.to_string()),
            _ => None,
        })
        .expect("a prompt");
    wait_for_the_turn(&state, &session_id).await;
    home.take_the_hook_out();

    let fork = ClientRequest::Fork(ForkSessionRequest::new(session_id.clone()));
    assert_refused(&handle_request(fork, &state).await.expect_err("refused"));
    prompt_with(&state, &session_id, "hold")
        .await
        .expect("a bound agent is prompted on");
    let rewind = ClientRequest::Rewind(RewindRequest {
        session_id: session_id.clone(),
        message_id,
        mode: RewindMode::Conversation,
    });
    assert_refused(&handle_request(rewind, &state).await.expect_err("refused"));
    let is_running = state.sessions.lock().await[&session_id]
        .turn
        .as_ref()
        .is_some_and(uniji_daemon::state::TurnControl::is_running);
    assert!(is_running, "a refused rewind stops nothing");
}

async fn wait_for_the_turn(state: &Arc<SharedState>, session_id: &str) {
    let ended = async {
        while state.sessions.lock().await[session_id]
            .turn
            .as_ref()
            .is_some_and(uniji_daemon::state::TurnControl::is_running)
        {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    };
    tokio::time::timeout(std::time::Duration::from_secs(5), ended)
        .await
        .expect("the turn ends");
}

#[tokio::test]
async fn a_session_kept_from_before_is_refused_at_its_next_prompt() {
    let home = Home::hooked();
    let session_id = start(&home.daemon(ON_CALLS, None, json!({})))
        .await
        .expect("starts");
    let restored = async || home.restored(json!({})).await;
    let hooked = restored().await;
    home.take_the_hook_out();
    assert_refused(&prompt(&hooked, &session_id).await.expect_err("refused"));

    let home_again = Home::hooked();
    std::fs::rename(
        home_again.0.path().join(".claude/settings.json"),
        home.0.path().join(".claude/settings.json"),
    )
    .expect("puts the hook back");
    prompt(&restored().await, &session_id)
        .await
        .expect("resumes");
}

#[tokio::test]
async fn a_resume_is_checked_without_the_meta_it_leaves_out() {
    let home = Home::new();
    let hooked = Home::hooked();
    let config = hooked.0.path().join(".claude");
    let meta = json!({"claudeCode": {"options": {"env": {"CLAUDE_CONFIG_DIR": config}}}});
    let before = home.daemon(ON_CALLS, None, meta.clone());
    let session_id = start(&before)
        .await
        .expect("a new session is given the directory that has the hook");
    prompt(&before, &session_id).await.expect("accepted");
    wait_for_the_turn(&before, &session_id).await;
    let restored = home.restored(meta).await;
    assert_refused(&prompt(&restored, &session_id).await.expect_err("refused"));
}

#[tokio::test]
async fn a_restored_session_is_checked_as_it_is_opened() {
    let home = Home::hooked();
    let session_id = start(&home.daemon(ON_CALLS, None, json!({})))
        .await
        .expect("starts");
    let left_out = json!({"claudeCode": {"options": {"settingSources": ["project"]}}});
    let loaded = home.restored(left_out.clone()).await;
    prompt(&loaded, &session_id)
        .await
        .expect("a load is given none of the `_meta`");

    let session_id = start(&home.daemon(ON_CALLS, None, json!({})))
        .await
        .expect("starts");
    let shims = home.shims(None);
    let meta = declared_meta(left_out);
    let (started_over, _) = boot_restored_shimmed(
        &home.sessions(),
        adapters(),
        declared(ON_CALLS),
        shims,
        meta,
    )
    .await;
    assert_refused(
        &prompt(&started_over, &session_id)
            .await
            .expect_err("refused"),
    );
}
