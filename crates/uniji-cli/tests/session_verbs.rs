//! `uniji session` verbs end to end, each against a daemon of in-process stub agents.

use crate::common::{self, TestDaemon, inside, listed, repository, row_of, stub};

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use uniji_cli::exit::code_of;
use uniji_cli::session::{self, Filters, StartRequest, Until, Which};
use uniji_daemon::state::TurnControl;
use uniji_daemon::testing::{
    Altered, CancelLog, ConfigOptionsStub, ForkLog, Gate, LifecycleLog, PermissionLog, PromptLog,
    SteerAnswer, SteerLog, UNPROMPTED_CHUNK, Wake, asking_stub_runner, cancellable_stub_runner,
    config_options_stub_runner, cut_reader_packages, fixture_git, forking_stub_runner,
    lifecycle_stub_runner, prompt_stub_runner, relay_daemons, relay_daemons_altered,
    session_options_stub_runner, steering_stub_runner, stoppable_runner, waking_stub_runner,
    writing_main,
};
use uniji_protocol::daemon::OptionChanges;
use uniji_protocol::entry::{self, EntryBody};
use uniji_protocol::session::{SessionInfo, SettingValue};

const SOON: Duration = Duration::from_secs(5);

fn outside(_: &str) -> Option<String> {
    None
}

async fn start_with(daemon: &TestDaemon, request: StartRequest) -> serde_json::Value {
    let mut out = Vec::new();
    session::start(
        &daemon.instance,
        &daemon.wanted,
        request,
        &outside,
        true,
        &mut out,
    )
    .await
    .expect("the session starts");
    serde_json::from_slice(&out).expect("one JSON document")
}

async fn start_in(daemon: &TestDaemon, cwd: &Path, prompt: Option<&str>) -> String {
    let started = start_with(
        daemon,
        StartRequest {
            cwd: cwd.to_path_buf(),
            prompt: prompt.map(str::to_string),
            ..StartRequest::default()
        },
    )
    .await;
    started["sessionId"].as_str().expect("an id").to_string()
}

async fn refused_start(daemon: &TestDaemon, request: StartRequest) -> String {
    let error = session::start(
        &daemon.instance,
        &daemon.wanted,
        request,
        &outside,
        false,
        &mut Vec::new(),
    )
    .await
    .expect_err("the start is refused");
    format!("{error:#}")
}

async fn until(what: &str, met: impl Fn() -> bool) {
    tokio::time::timeout(SOON, async {
        while !met() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect(what);
}

async fn running(daemon: &TestDaemon, id: &str) -> bool {
    daemon.state.sessions.lock().await[id]
        .turn
        .as_ref()
        .is_some_and(TurnControl::is_running)
}

async fn until_running(daemon: &TestDaemon, id: &str) {
    tokio::time::timeout(SOON, async {
        while !running(daemon, id).await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("a turn runs");
}

async fn wait_idle(daemon: &TestDaemon, id: &str) {
    tokio::time::timeout(
        SOON,
        session::wait(
            &daemon.instance.socket(),
            id,
            Until::Idle,
            None,
            false,
            &mut Vec::new(),
        ),
    )
    .await
    .expect("in time")
    .expect("the turn ends");
}

fn user_senders(transcript: &[entry::TranscriptEntry]) -> Vec<Option<String>> {
    transcript
        .iter()
        .filter_map(|entry| match &entry.body {
            EntryBody::UserMessage(_) => Some(None),
            EntryBody::SessionMessage(message) => {
                Some(message.sender_session_id.value().map(ToString::to_string))
            }
            _ => None,
        })
        .collect()
}

async fn transcript(daemon: &TestDaemon, id: &str) -> Vec<entry::TranscriptEntry> {
    daemon.state.sessions.lock().await[id]
        .transcript
        .lock()
        .await
        .clone()
}

#[tokio::test]
async fn start_runs_on_the_agent_in_the_directory_with_its_title_and_first_prompt() {
    let prompts = PromptLog::new();
    let daemon = common::start_daemon_with(vec![
        ("default".to_string(), stub("stub", None)),
        (
            "other".to_string(),
            prompt_stub_runner("other", None, prompts.clone()),
        ),
    ])
    .await;
    let dir = tempfile::tempdir().expect("temp dir");

    let started = start_with(
        &daemon,
        StartRequest {
            agent: Some("other".to_string()),
            cwd: dir.path().to_path_buf(),
            title: Some("Worker".to_string()),
            prompt: Some("hello".to_string()),
            ..StartRequest::default()
        },
    )
    .await;

    let id = started["sessionId"].as_str().expect("an id");
    assert_eq!(started["cwd"], serde_json::json!(dir.path()));
    let row = row_of(&daemon, id).await;
    assert_eq!(row.uniji.adapter, "other");
    assert_eq!(row.title, "Worker");
    assert_eq!(row.cwd.as_deref(), Some(dir.path()));
    assert!(uniji_protocol::daemon::is_scripted(&row));
    until("the first prompt reaches the agent", || {
        !prompts.prompts().is_empty()
    })
    .await;
}

#[tokio::test]
async fn start_inside_a_session_lists_under_it_and_names_it_on_the_first_prompt() {
    let prompts = PromptLog::new();
    let daemon = common::start_daemon(prompt_stub_runner("q", None, prompts.clone())).await;
    let dir = tempfile::tempdir().expect("temp dir");
    let parent = start_in(&daemon, dir.path(), None).await;
    let parent_row = row_of(&daemon, &parent).await;

    let mut out = Vec::new();
    session::start(
        &daemon.instance,
        &daemon.wanted,
        StartRequest {
            cwd: dir.path().to_path_buf(),
            prompt: Some("go".to_string()),
            ..StartRequest::default()
        },
        &inside(&parent_row),
        true,
        &mut out,
    )
    .await
    .expect("the session starts");
    let started: serde_json::Value = serde_json::from_slice(&out).expect("json");
    let child = started["sessionId"].as_str().expect("an id").to_string();

    assert_eq!(
        row_of(&daemon, &child).await.uniji.parent,
        Some(parent.clone())
    );
    assert_eq!(row_of(&daemon, &parent).await.uniji.parent, None);
    wait_idle(&daemon, &child).await;
    assert_eq!(
        user_senders(&transcript(&daemon, &child).await),
        vec![Some(parent)]
    );
}

#[tokio::test]
async fn start_inside_a_session_on_a_relayed_daemon_names_it_in_the_first_prompts_text() {
    let prompts = PromptLog::new();
    let remote = common::start_daemon_with(vec![(
        "worker".to_string(),
        prompt_stub_runner("w", None, prompts.clone()),
    )])
    .await;
    let daemon = common::start_daemon(stub("stub", None)).await;
    let dir = tempfile::tempdir().expect("temp dir");
    relay_daemons(
        &daemon.state,
        &[("remote", None, Arc::clone(&remote.state))],
        &dir.path().join("tokens.json"),
    );
    let caller = start_in(&daemon, dir.path(), None).await;
    let caller_row = row_of(&daemon, &caller).await;

    let mut out = Vec::new();
    session::start(
        &daemon.instance,
        &daemon.wanted,
        StartRequest {
            agent: Some("remote/worker".to_string()),
            cwd: dir.path().to_path_buf(),
            prompt: Some("go".to_string()),
            ..StartRequest::default()
        },
        &inside(&caller_row),
        true,
        &mut out,
    )
    .await
    .expect("the session starts");

    let started: serde_json::Value = serde_json::from_slice(&out).expect("json");
    let id = started["sessionId"].as_str().expect("an id");
    assert_eq!(row_of(&remote, id).await.uniji.parent, None);
    until("the first prompt reaches the agent", || {
        !prompts.prompts().is_empty()
    })
    .await;
    let said = format!("{:?}", prompts.prompts());
    assert!(said.contains(&caller) && said.contains("go"), "{said}");
}

#[tokio::test]
async fn start_reads_a_relative_cwd_against_the_current_directory() {
    let daemon = common::start_daemon(stub("stub", None)).await;
    let dir = tempfile::tempdir().expect("temp dir");
    std::fs::create_dir(dir.path().join("repo")).expect("repo dir");
    let context = uniji_cli::SessionContext {
        instance: &daemon.instance,
        wanted: Some(&daemon.wanted),
        env: &outside,
        cwd: dir.path(),
    };

    let mut out = Vec::new();
    uniji_cli::run_session_argv(
        ["uniji", "session", "start", "--cwd", "./repo", "--json"],
        &context,
        &mut out,
    )
    .await
    .expect("started");

    let started: serde_json::Value = serde_json::from_slice(&out).expect("json");
    assert_eq!(started["cwd"], serde_json::json!(dir.path().join("repo")));
}

#[tokio::test]
async fn a_session_verb_run_as_a_call_refuses_config_it_would_not_read() {
    let dir = tempfile::tempdir().expect("temp dir");
    let instance = uniji_config::Instance::at(dir.path().to_path_buf());
    let context = uniji_cli::SessionContext {
        instance: &instance,
        wanted: None,
        env: &outside,
        cwd: dir.path(),
    };

    let error = uniji_cli::run_session_argv(
        [
            "uniji",
            "session",
            "list",
            "--config",
            "agents.default=\"x\"",
        ],
        &context,
        &mut Vec::new(),
    )
    .await
    .expect_err("refused");

    assert!(error.to_string().contains("--config"), "{error:#}");
    assert_eq!(code_of(&error), 2);
}

#[tokio::test]
async fn start_takes_the_running_daemon_whatever_agents_this_command_would_declare() {
    let daemon = common::start_daemon(stub("stub", None)).await;
    let dir = tempfile::tempdir().expect("temp dir");
    let mut elsewhere = daemon.wanted.clone();
    elsewhere.adapters[0].command = "another-command".to_string();

    session::start(
        &daemon.instance,
        &elsewhere,
        StartRequest {
            cwd: dir.path().to_path_buf(),
            ..StartRequest::default()
        },
        &outside,
        true,
        &mut Vec::new(),
    )
    .await
    .expect("the daemon's agents are its own to declare");

    assert_eq!(daemon.session_ids().await.len(), 1);
}

#[tokio::test]
async fn an_unattended_start_reads_unattended_on_its_row() {
    let daemon = common::start_daemon(stub("stub", None)).await;
    let dir = tempfile::tempdir().expect("temp dir");
    let unattended = start_with(
        &daemon,
        StartRequest {
            cwd: dir.path().to_path_buf(),
            unattended: true,
            ..StartRequest::default()
        },
    )
    .await;
    let attended = start_in(&daemon, dir.path(), None).await;

    let id = unattended["sessionId"].as_str().expect("an id");
    assert!(row_of(&daemon, id).await.uniji.unattended);
    assert!(!row_of(&daemon, &attended).await.uniji.unattended);
}

#[tokio::test]
async fn start_with_a_worktree_prints_the_worktrees_directory() {
    let daemon =
        common::start_daemon_keeping(vec![("default".to_string(), stub("stub", None))]).await;
    let tmp = tempfile::tempdir().expect("temp dir");
    let repo = tmp.path().join("project");
    repository(&repo);

    let started = start_with(
        &daemon,
        StartRequest {
            cwd: repo.clone(),
            worktree: true,
            ..StartRequest::default()
        },
    )
    .await;

    let cwd = PathBuf::from(started["cwd"].as_str().expect("a directory"));
    assert_ne!(cwd, repo);
    assert!(cwd.join(".git").exists(), "{} is a worktree", cwd.display());
}

#[tokio::test]
async fn a_refused_start_in_a_worktree_removes_the_worktree_and_its_branch() {
    let daemon = common::start_daemon_keeping(vec![(
        "default".to_string(),
        config_options_stub_runner("conf"),
    )])
    .await;
    let tmp = tempfile::tempdir().expect("temp dir");
    let repo = tmp.path().join("project");
    repository(&repo);

    let error = refused_start(
        &daemon,
        StartRequest {
            cwd: repo.clone(),
            worktree: true,
            model: Some("enormous".to_string()),
            prompt: Some("hello".to_string()),
            ..StartRequest::default()
        },
    )
    .await;

    assert!(error.contains("with its worktree"), "{error}");
    let listed = fixture_git(&repo)
        .args(["worktree", "list", "--porcelain"])
        .output()
        .expect("git runs");
    let listed = String::from_utf8_lossy(&listed.stdout);
    assert_eq!(listed.matches("worktree ").count(), 1, "{listed}");
    let branches = fixture_git(&repo)
        .args(["branch", "--format=%(refname:short)"])
        .output()
        .expect("git runs");
    assert_eq!(String::from_utf8_lossy(&branches.stdout).trim(), "main");
}

fn mode_declaring_stub() -> uniji_daemon::adapter::AdapterRunner {
    uniji_daemon::testing::session_options_stub_runner(
        "conf",
        uniji_daemon::testing::ConfigOptionsStub::new().declaring_a_mode(),
    )
}

#[tokio::test]
async fn start_sets_the_model_the_effort_and_the_mode() {
    let daemon = common::start_daemon(mode_declaring_stub()).await;
    let dir = tempfile::tempdir().expect("temp dir");

    let started = start_with(
        &daemon,
        StartRequest {
            cwd: dir.path().to_path_buf(),
            model: Some("Large".to_string()),
            effort: Some("high".to_string()),
            mode: Some("read-only".to_string()),
            ..StartRequest::default()
        },
    )
    .await;

    let row = row_of(&daemon, started["sessionId"].as_str().expect("an id")).await;
    let label = |id: &str| {
        row.uniji
            .settings
            .iter()
            .flatten()
            .find(|reading| &*reading.config_id.0 == id)
            .map(|reading| reading.value.clone())
    };
    assert_eq!(
        label("model"),
        Some(SettingValue::Label("Large".to_string()))
    );
    assert_eq!(
        label("effort"),
        Some(SettingValue::Label("High".to_string()))
    );
    assert_eq!(
        label("mode"),
        Some(SettingValue::Label("Read-only".to_string()))
    );

    let error = refused_start(
        &daemon,
        StartRequest {
            cwd: dir.path().to_path_buf(),
            model: Some("enormous".to_string()),
            ..StartRequest::default()
        },
    )
    .await;
    assert!(error.contains("standard"), "{error}");
    assert_eq!(daemon.state.sessions.lock().await.len(), 1);
}

#[tokio::test]
async fn start_refuses_a_mode_the_agent_does_not_offer_and_starts_nothing() {
    let daemon = common::start_daemon(mode_declaring_stub()).await;
    let dir = tempfile::tempdir().expect("temp dir");

    let error = refused_start(
        &daemon,
        StartRequest {
            cwd: dir.path().to_path_buf(),
            mode: Some("read-olny".to_string()),
            prompt: Some("hello".to_string()),
            ..StartRequest::default()
        },
    )
    .await;

    assert!(error.contains("read-only"), "{error}");
    assert!(daemon.state.sessions.lock().await.is_empty());
}

#[tokio::test]
async fn start_with_no_preview_deletes_the_session_a_refused_model_made() {
    let daemon = common::start_daemon(config_options_stub_runner("conf")).await;
    let dir = tempfile::tempdir().expect("temp dir");

    let error = refused_start(
        &daemon,
        StartRequest {
            cwd: dir.path().to_path_buf(),
            model: Some("enormous".to_string()),
            prompt: Some("hello".to_string()),
            ..StartRequest::default()
        },
    )
    .await;

    assert!(error.contains("standard"), "{error}");
    assert!(error.contains("was deleted"), "{error}");
    assert!(daemon.state.sessions.lock().await.is_empty());
}

#[tokio::test]
async fn start_refuses_an_empty_title_before_making_the_session() {
    let daemon = common::start_daemon(stub("stub", None)).await;
    let dir = tempfile::tempdir().expect("temp dir");

    let error = refused_start(
        &daemon,
        StartRequest {
            cwd: dir.path().to_path_buf(),
            title: Some("  ".to_string()),
            prompt: Some("hello".to_string()),
            ..StartRequest::default()
        },
    )
    .await;

    assert!(error.contains("title"), "{error}");
    assert!(daemon.state.sessions.lock().await.is_empty());
}

#[tokio::test]
async fn start_refuses_a_model_the_preview_lacks_and_creates_nothing() {
    let (config, previews) = ConfigOptionsStub::new().advertising_options();
    let daemon = common::start_daemon(session_options_stub_runner("conf", config)).await;
    let dir = tempfile::tempdir().expect("temp dir");

    let error = refused_start(
        &daemon,
        StartRequest {
            cwd: dir.path().to_path_buf(),
            model: Some("enormous".to_string()),
            prompt: Some("hello".to_string()),
            ..StartRequest::default()
        },
    )
    .await;

    assert!(error.contains("standard"), "{error}");
    assert!(!previews.previews().is_empty(), "the preview was asked");
    assert!(daemon.state.sessions.lock().await.is_empty());
}

#[tokio::test]
async fn a_resent_first_prompt_is_inserted_once() {
    use uniji_protocol::request::ClientRequest;
    let prompts = PromptLog::new();
    let daemon = common::start_daemon(prompt_stub_runner("stub", None, prompts.clone())).await;
    let dir = tempfile::tempdir().expect("temp dir");
    let id = start_in(&daemon, dir.path(), None).await;
    let prompt = session::first_prompt(&id, "hello".to_string()).expect("a keyed prompt");
    assert!(prompt.idempotency_key.is_some());

    let sent =
        uniji_daemon::ipc::handle_request(ClientRequest::Prompt(prompt.clone()), &daemon.state)
            .await
            .expect("the prompt is accepted");
    let resent = uniji_daemon::ipc::handle_request(ClientRequest::Prompt(prompt), &daemon.state)
        .await
        .expect("the resend is answered");

    assert_eq!(sent, resent);
    until("the prompt reaches the agent", || {
        !prompts.prompts().is_empty()
    })
    .await;
    assert_eq!(user_senders(&transcript(&daemon, &id).await).len(), 1);
    assert_eq!(prompts.prompts().len(), 1);
}

#[tokio::test]
async fn rename_by_id_and_from_inside_both_replace_a_persons_title() {
    let daemon = common::start_daemon(stub("stub", None)).await;
    let dir = tempfile::tempdir().expect("temp dir");
    let socket = daemon.instance.socket();
    let started = start_with(
        &daemon,
        StartRequest {
            cwd: dir.path().to_path_buf(),
            title: Some("🧹 Tidy the notes".to_string()),
            ..StartRequest::default()
        },
    )
    .await;
    let id = started["sessionId"].as_str().expect("an id").to_string();
    assert_eq!(row_of(&daemon, &id).await.title, "🧹 Tidy the notes");

    session::rename(&socket, &Which::Id(id.clone()), &outside, "Mine")
        .await
        .expect("renamed");
    assert_eq!(row_of(&daemon, &id).await.title, "Mine");

    let row = row_of(&daemon, &id).await;
    session::rename(&socket, &Which::Calling, &inside(&row), "Fix the parser")
        .await
        .expect("renamed");
    assert_eq!(row_of(&daemon, &id).await.title, "Fix the parser");
}

#[tokio::test]
async fn show_inside_a_session_reports_it_and_outside_refuses_an_omitted_id() {
    let daemon = common::start_daemon(stub("stub", None)).await;
    let dir = tempfile::tempdir().expect("temp dir");
    let socket = daemon.instance.socket();
    let id = start_in(&daemon, dir.path(), None).await;
    let row = row_of(&daemon, &id).await;

    let mut out = Vec::new();
    session::show(&socket, &Which::Calling, &inside(&row), true, &mut out)
        .await
        .expect("shown");
    let shown: SessionInfo = serde_json::from_slice(&out).expect("the wire's row");
    assert_eq!(shown.id, id);
    assert!(uniji_protocol::daemon::is_scripted(&shown));

    let mut out = Vec::new();
    session::show(&socket, &Which::Calling, &inside(&row), false, &mut out)
        .await
        .expect("shown");
    let text = String::from_utf8(out).expect("utf-8");
    assert!(text.contains("\nstate      "), "{text}");

    for refused in [
        session::show(&socket, &Which::Calling, &outside, false, &mut Vec::new()).await,
        session::rename(&socket, &Which::Calling, &outside, "t").await,
        session::archive(&socket, &Which::Calling, &outside, &mut Vec::new()).await,
    ] {
        let error = refused.expect_err("no session to act on");
        assert_eq!(code_of(&error), 2, "{error:#}");
    }
}

#[tokio::test]
async fn every_verb_naming_a_session_the_daemon_lacks_exits_ten() {
    let daemon = common::start_daemon(stub("stub", None)).await;
    let socket = daemon.instance.socket();
    let ghost = "no-such-session";
    let named = Which::Id(ghost.to_string());

    for (verb, refused) in [
        (
            "show",
            session::show(&socket, &named, &outside, false, &mut Vec::new()).await,
        ),
        (
            "rename",
            session::rename(&socket, &named, &outside, "t").await,
        ),
        (
            "archive",
            session::archive(&socket, &named, &outside, &mut Vec::new()).await,
        ),
        (
            "cancel",
            session::cancel(&socket, ghost, &mut Vec::new()).await,
        ),
        ("close", session::close(&socket, ghost).await),
        (
            "send",
            session::send(&socket, ghost, "hi", false, &outside).await,
        ),
        (
            "fork",
            session::fork(&socket, ghost, false, &mut Vec::new()).await,
        ),
        (
            "tail",
            session::tail(
                &socket,
                ghost,
                None,
                false,
                &mut Vec::new(),
                &mut Vec::new(),
            )
            .await,
        ),
        (
            "wait",
            session::wait(&socket, ghost, Until::Idle, None, false, &mut Vec::new()).await,
        ),
    ] {
        let error = refused.expect_err(verb);
        assert_eq!(code_of(&error), 10, "{verb}: {error:#}");
        assert!(
            format!("{error:#}")
                .ends_with("no session no-such-session; `uniji session list` shows them"),
            "{verb}: {error:#}"
        );
    }
}

#[tokio::test]
async fn archive_by_id_and_from_inside() {
    let daemon = common::start_daemon(stub("stub", None)).await;
    let dir = tempfile::tempdir().expect("temp dir");
    let socket = daemon.instance.socket();
    let by_id = start_in(&daemon, dir.path(), None).await;
    let calling = start_in(&daemon, dir.path(), None).await;

    let mut said = Vec::new();
    session::archive(&socket, &Which::Id(by_id.clone()), &outside, &mut said)
        .await
        .expect("archived");
    assert_eq!(String::from_utf8_lossy(&said), "");
    let row = row_of(&daemon, &calling).await;
    session::archive(&socket, &Which::Calling, &inside(&row), &mut Vec::new())
        .await
        .expect("archived");

    assert_eq!(
        listed(&daemon, &Filters::default()).await,
        Vec::<String>::new()
    );
    assert_eq!(row_of(&daemon, &by_id).await.archived, Some(true));
    assert_eq!(row_of(&daemon, &calling).await.archived, Some(true));
}

#[tokio::test]
async fn an_archive_a_hook_holds_says_the_session_is_not_archived_yet() {
    let guard = uniji_config::Hook {
        event: uniji_config::HookEvent::PreArchive,
        tool: None,
        source: None,
        command: Some(r#"echo '{"decision":"continue","reason":"Check."}'"#.to_string()),
        followup: None,
        skill: None,
        side_chat: None,
        mcp_tool: None,
        timeout: None,
        on_failure: None,
    };
    let daemon = common::start_daemon_hooked(stub("stub", None), vec![guard]).await;
    let dir = tempfile::tempdir().expect("temp dir");
    let id = start_in(&daemon, dir.path(), None).await;

    let mut said = Vec::new();
    session::archive(
        &daemon.instance.socket(),
        &Which::Id(id.clone()),
        &outside,
        &mut said,
    )
    .await
    .expect("accepted");

    let said = String::from_utf8(said).expect("utf-8");
    assert!(said.starts_with("not archived yet: "), "{said}");
    assert_ne!(row_of(&daemon, &id).await.archived, Some(true));
}

fn settings(row: &SessionInfo) -> Vec<(String, SettingValue)> {
    row.uniji
        .settings
        .iter()
        .flatten()
        .map(|reading| (reading.config_id.to_string(), reading.value.clone()))
        .collect()
}

fn setting(row: &SessionInfo, id: &str) -> SettingValue {
    settings(row)
        .into_iter()
        .find_map(|(config_id, value)| (config_id == id).then_some(value))
        .unwrap_or_else(|| panic!("no {id} in {:?}", settings(row)))
}

fn named(value: &str) -> SettingValue {
    SettingValue::Label(value.to_string())
}

async fn set(daemon: &TestDaemon, id: &str, changes: OptionChanges) -> anyhow::Result<()> {
    let which = Which::Id(id.to_string());
    session::set(&daemon.instance.socket(), &which, &outside, &changes).await
}

#[tokio::test]
async fn set_changes_a_running_session_s_options_and_show_reports_them() {
    let gate = Gate::closed();
    let stub = ConfigOptionsStub::new()
        .declaring_a_mode()
        .holding_turns(gate.clone());
    let daemon = common::start_daemon(session_options_stub_runner("conf", stub)).await;
    let dir = tempfile::tempdir().expect("temp dir");
    let id = start_in(&daemon, dir.path(), Some("take a while")).await;
    until_running(&daemon, &id).await;

    let changes = OptionChanges {
        model: Some("Large".to_string()),
        effort: Some("low".to_string()),
        mode: Some("read-only".to_string()),
        options: [("fast".to_string(), "true".into())].into(),
    };
    set(&daemon, &id, changes).await.expect("changed");

    assert!(running(&daemon, &id).await, "the turn still runs");
    let row = row_of(&daemon, &id).await;
    assert_eq!(setting(&row, "model"), named("Large"));
    assert_eq!(setting(&row, "effort"), named("Low"));
    assert_eq!(setting(&row, "mode"), named("Read-only"));
    assert_eq!(setting(&row, "fast"), SettingValue::Toggle(true));

    let own = inside(&row);
    let changes = OptionChanges {
        model: Some("standard".to_string()),
        ..OptionChanges::default()
    };
    session::set(&daemon.instance.socket(), &Which::Calling, &own, &changes)
        .await
        .expect("the session it runs inside");
    let row = row_of(&daemon, &id).await;
    assert_eq!(setting(&row, "model"), named("Standard"));
    gate.open();
}

#[tokio::test]
async fn set_refuses_what_the_session_does_not_offer_and_changes_nothing() {
    let daemon = common::start_daemon(mode_declaring_stub()).await;
    let dir = tempfile::tempdir().expect("temp dir");
    let id = start_in(&daemon, dir.path(), None).await;
    let before = settings(&row_of(&daemon, &id).await);
    let low = || OptionChanges {
        effort: Some("low".to_string()),
        ..OptionChanges::default()
    };

    for (changes, said) in [
        (
            OptionChanges {
                mode: Some("read-olny".to_string()),
                ..low()
            },
            "mode: the agent offers no read-olny, only default, read-only",
        ),
        (
            OptionChanges {
                options: [("ultra".to_string(), "true".into())].into(),
                ..low()
            },
            "ultra: the session has no such option, only model, effort, fast, mode, style",
        ),
    ] {
        let refused = set(&daemon, &id, changes).await.expect_err("refused");
        assert_eq!(code_of(&refused), 2);
        assert!(format!("{refused:#}").contains(said), "{refused:#}");
    }

    assert_eq!(settings(&row_of(&daemon, &id).await), before);
}

#[tokio::test]
async fn set_starts_the_agent_of_a_session_whose_agent_is_not_running() {
    let daemon = common::start_daemon(mode_declaring_stub()).await;
    let dir = tempfile::tempdir().expect("temp dir");
    let id = start_in(&daemon, dir.path(), None).await;
    session::close(&daemon.instance.socket(), &id)
        .await
        .expect("closed");

    let changes = OptionChanges {
        model: Some("large".to_string()),
        ..OptionChanges::default()
    };
    set(&daemon, &id, changes).await.expect("changed");

    let row = row_of(&daemon, &id).await;
    assert!(row.status().is_bound());
    assert_eq!(setting(&row, "model"), named("Large"));
}

#[tokio::test]
async fn set_reports_a_value_a_person_has_to_confirm_and_confirms_nothing() {
    let remote = common::start_daemon(mode_declaring_stub()).await;
    let dir = tempfile::tempdir().expect("temp dir");
    let id = start_in(&remote, dir.path(), None).await;
    let hub = common::start_daemon(stub("stub", None)).await;
    relay_daemons_altered(
        &hub.state,
        &[("remote", None, Arc::clone(&remote.state))],
        &dir.path().join("tokens.json"),
        Altered::SetsUnconfirmed,
    );

    let changes = OptionChanges {
        model: Some("large".to_string()),
        ..OptionChanges::default()
    };
    let refused = set(&hub, &id, changes).await.expect_err("held");

    assert_eq!(code_of(&refused), 6);
    let said = format!("{refused:#}");
    assert!(said.contains("only once a person confirms it"), "{said}");
    let row = row_of(&remote, &id).await;
    assert_eq!(setting(&row, "model"), named("Standard"));
}

#[tokio::test]
async fn cancel_ends_the_running_turn() {
    let cancels = CancelLog::new();
    let daemon = common::start_daemon(cancellable_stub_runner(
        "cancel",
        Some(Gate::closed()),
        cancels.clone(),
    ))
    .await;
    let dir = tempfile::tempdir().expect("temp dir");
    let id = start_in(&daemon, dir.path(), Some("take a while")).await;
    until_running(&daemon, &id).await;

    session::cancel(&daemon.instance.socket(), &id, &mut Vec::new())
        .await
        .expect("cancelled");

    assert_eq!(
        tokio::time::timeout(SOON, cancels.cancelled(1))
            .await
            .expect("in time")
            .len(),
        1
    );
}

#[tokio::test]
async fn cancel_with_no_turn_running_is_not_refused() {
    let daemon = common::start_daemon(stub("stub", None)).await;
    let dir = tempfile::tempdir().expect("temp dir");
    let id = start_in(&daemon, dir.path(), None).await;

    session::cancel(&daemon.instance.socket(), &id, &mut Vec::new())
        .await
        .expect("a cancel is never answered, so never refused");
}

async fn archived_in(daemon: &TestDaemon, cwd: &Path) -> String {
    let id = start_in(daemon, cwd, None).await;
    let which = Which::Id(id.clone());
    session::archive(&daemon.instance.socket(), &which, &outside, &mut Vec::new())
        .await
        .expect("archived");
    id
}

#[tokio::test]
async fn cancel_leaves_an_archived_session_archived_and_says_so() {
    let daemon = common::start_daemon(stub("stub", None)).await;
    let dir = tempfile::tempdir().expect("temp dir");
    let id = archived_in(&daemon, dir.path()).await;

    let mut said = Vec::new();
    session::cancel(&daemon.instance.socket(), &id, &mut said)
        .await
        .expect("not a failure");

    assert_eq!(
        String::from_utf8_lossy(&said),
        format!("session {id} is archived, so no turn runs in it\n")
    );
    assert_eq!(row_of(&daemon, &id).await.archived, Some(true));
}

#[tokio::test]
async fn send_brings_an_archived_session_back() {
    let prompts = PromptLog::new();
    let daemon = common::start_daemon(prompt_stub_runner("q", None, prompts.clone())).await;
    let dir = tempfile::tempdir().expect("temp dir");
    let id = archived_in(&daemon, dir.path()).await;

    session::send(&daemon.instance.socket(), &id, "again", false, &outside)
        .await
        .expect("the prompt is taken");

    until("the prompt runs", || !prompts.prompts().is_empty()).await;
    assert_eq!(row_of(&daemon, &id).await.archived, Some(false));
}

#[tokio::test]
async fn close_stops_the_sessions_agent() {
    let closes = LifecycleLog::new();
    let daemon = common::start_daemon(lifecycle_stub_runner("life", closes.clone(), true)).await;
    let dir = tempfile::tempdir().expect("temp dir");
    let id = start_in(&daemon, dir.path(), None).await;

    session::close(&daemon.instance.socket(), &id)
        .await
        .expect("closed");

    until("the agent is sent close", || !closes.closed().is_empty()).await;
    assert!(!row_of(&daemon, &id).await.status().is_bound());
}

#[tokio::test]
async fn fork_prints_the_new_sessions_id() {
    let daemon = common::start_daemon(forking_stub_runner(
        "fork",
        cut_reader_packages()[0].clone(),
        ForkLog::new(),
    ))
    .await;
    let dir = tempfile::tempdir().expect("temp dir");
    let id = start_in(&daemon, dir.path(), Some("hello")).await;
    wait_idle(&daemon, &id).await;

    let mut out = Vec::new();
    session::fork(&daemon.instance.socket(), &id, true, &mut out)
        .await
        .expect("forked");

    let printed: serde_json::Value = serde_json::from_slice(&out).expect("json");
    let fork = printed["sessionId"].as_str().expect("an id");
    assert_ne!(fork, id);
    assert!(
        listed(&daemon, &Filters::default())
            .await
            .contains(&fork.to_string())
    );
}

#[tokio::test]
async fn send_queues_behind_a_running_turn_and_names_its_sender() {
    let gate = Gate::closed();
    let prompts = PromptLog::new();
    let daemon =
        common::start_daemon(prompt_stub_runner("q", Some(gate.clone()), prompts.clone())).await;
    let dir = tempfile::tempdir().expect("temp dir");
    let socket = daemon.instance.socket();
    let parent = start_in(&daemon, dir.path(), None).await;
    let worker = start_in(&daemon, dir.path(), Some("first")).await;
    until_running(&daemon, &worker).await;

    let parent_row = row_of(&daemon, &parent).await;
    tokio::time::timeout(
        SOON,
        session::send(&socket, &worker, "second", false, &inside(&parent_row)),
    )
    .await
    .expect("send returns while the turn still runs")
    .expect("the prompt is taken");
    assert!(running(&daemon, &worker).await);
    assert_eq!(
        prompts.prompts().len(),
        1,
        "the second prompt waits its turn"
    );

    gate.open();
    until("the queued prompt runs once the turn ends", || {
        prompts.prompts().len() >= 2
    })
    .await;
    let senders = user_senders(&transcript(&daemon, &worker).await);
    assert_eq!(senders.len(), 2);
    assert_eq!(senders[0], None);
    assert_eq!(senders[1], Some(parent));
}

#[tokio::test]
async fn send_steer_joins_the_running_turn_and_opens_one_on_an_idle_session() {
    let steers = SteerLog::answering(SteerAnswer::Injected);
    let daemon = common::start_daemon(steering_stub_runner(
        "acp",
        Some(Gate::closed()),
        steers.clone(),
        PromptLog::new(),
    ))
    .await;
    let dir = tempfile::tempdir().expect("temp dir");
    let socket = daemon.instance.socket();
    let busy = start_in(&daemon, dir.path(), Some("work")).await;
    let idle = start_in(&daemon, dir.path(), None).await;
    until_running(&daemon, &busy).await;

    session::send(&socket, &busy, "and the tests", true, &outside)
        .await
        .expect("steered");
    assert_eq!(steers.received().len(), 1);

    session::send(&socket, &idle, "and the tests", true, &outside)
        .await
        .expect("it opens a turn");
    assert_eq!(
        steers.received().len(),
        1,
        "the idle agent was asked nothing"
    );
    assert_eq!(user_senders(&transcript(&daemon, &idle).await).len(), 1);
}

#[tokio::test]
async fn send_steer_to_a_turn_that_takes_no_message_is_refused() {
    let daemon = common::start_daemon(stub("stub", Some(Gate::closed()))).await;
    let dir = tempfile::tempdir().expect("temp dir");
    let busy = start_in(&daemon, dir.path(), Some("work")).await;
    until_running(&daemon, &busy).await;

    let error = session::send(
        &daemon.instance.socket(),
        &busy,
        "and the tests",
        true,
        &outside,
    )
    .await
    .expect_err("the adapter serves no steering");

    assert!(
        format!("{error:#}").contains("without --steer"),
        "{error:#}"
    );
}

#[tokio::test]
async fn wait_returns_on_the_turns_end() {
    let gate = Gate::closed();
    let daemon = common::start_daemon(stub("stub", Some(gate.clone()))).await;
    let dir = tempfile::tempdir().expect("temp dir");
    let id = start_in(&daemon, dir.path(), Some("take a while")).await;
    until_running(&daemon, &id).await;
    let socket = daemon.instance.socket();
    let waiting = {
        let id = id.clone();
        tokio::spawn(async move {
            let mut out = Vec::new();
            let waited = session::wait(&socket, &id, Until::Idle, None, true, &mut out).await;
            (waited, out)
        })
    };
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!waiting.is_finished(), "the wait holds while the turn runs");

    gate.open();
    let (waited, out) = tokio::time::timeout(SOON, waiting)
        .await
        .expect("in time")
        .expect("joined");
    waited.expect("exits 0 on the turn's end");
    let row: SessionInfo = serde_json::from_slice(&out).expect("the wire's row");
    assert_eq!(row.id, id);
}

fn waiting_on(socket: PathBuf, id: &str) -> tokio::task::JoinHandle<anyhow::Result<()>> {
    let id = id.to_string();
    tokio::spawn(async move {
        session::wait(&socket, &id, Until::Idle, None, false, &mut Vec::new()).await
    })
}

#[tokio::test]
async fn wait_exits_4_when_the_adapter_dies_mid_turn() {
    let held = Gate::closed();
    let stop = Gate::closed();
    let daemon = common::start_daemon(stoppable_runner("stop", Some(held), stop.clone())).await;
    let dir = tempfile::tempdir().expect("temp dir");
    let id = start_in(&daemon, dir.path(), Some("take a while")).await;
    until_running(&daemon, &id).await;
    let waiting = waiting_on(daemon.instance.socket(), &id);
    tokio::time::sleep(Duration::from_millis(100)).await;

    stop.open();
    let error = tokio::time::timeout(SOON, waiting)
        .await
        .expect("in time")
        .expect("joined")
        .expect_err("an adapter that went away is not a turn's end");
    assert_eq!(code_of(&error), 4, "{error:#}");
}

#[tokio::test]
async fn wait_holds_across_a_row_pushed_mid_turn() {
    let gate = Gate::closed();
    let daemon = common::start_daemon(stub("stub", Some(gate.clone()))).await;
    let dir = tempfile::tempdir().expect("temp dir");
    let id = start_in(&daemon, dir.path(), Some("take a while")).await;
    until_running(&daemon, &id).await;
    let socket = daemon.instance.socket();
    let waiting = waiting_on(socket.clone(), &id);
    tokio::time::sleep(Duration::from_millis(100)).await;

    session::rename(
        &socket,
        &Which::Id(id.clone()),
        &outside,
        "Renamed mid-turn",
    )
    .await
    .expect("renamed");
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !waiting.is_finished(),
        "a row pushed mid-turn does not end the wait"
    );

    gate.open();
    tokio::time::timeout(SOON, waiting)
        .await
        .expect("in time")
        .expect("joined")
        .expect("exits 0 on the turn's end");
}

/// A socket in front of the test daemon that can go away and come back, as a
/// restarting daemon's does.
struct Restartable {
    socket: PathBuf,
    accepting: tokio::task::JoinHandle<()>,
    links: Arc<std::sync::Mutex<Vec<tokio::task::JoinHandle<()>>>>,
    /// What the daemon said, once the client has been handed it.
    relayed: tokio::sync::watch::Receiver<Vec<u8>>,
}

impl Restartable {
    fn open(socket: PathBuf, daemon: PathBuf) -> Self {
        let listener = tokio::net::UnixListener::bind(&socket).expect("binds");
        let links = Arc::new(std::sync::Mutex::new(Vec::new()));
        let held = Arc::clone(&links);
        let (told, relayed) = tokio::sync::watch::channel(Vec::new());
        let accepting = tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let upstream = tokio::net::UnixStream::connect(&daemon)
                    .await
                    .expect("the daemon accepts");
                let told = told.clone();
                held.lock().expect("links").push(tokio::spawn(async move {
                    let (mut asking, mut answered) = client.into_split();
                    let (mut answering, mut asked) = upstream.into_split();
                    let down = async {
                        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
                        let mut chunk = [0; 4096];
                        while let Ok(read @ 1..) = answering.read(&mut chunk).await {
                            if answered.write_all(&chunk[..read]).await.is_err() {
                                break;
                            }
                            told.send_modify(|said| said.extend_from_slice(&chunk[..read]));
                        }
                    };
                    tokio::select! {
                        () = down => {}
                        _ = tokio::io::copy(&mut asking, &mut asked) => {}
                    }
                }));
            }
        });
        Self {
            socket,
            accepting,
            links,
            relayed,
        }
    }

    async fn until_listing(&self, id: &str) {
        let mut relayed = self.relayed.clone();
        tokio::time::timeout(
            SOON,
            relayed.wait_for(|said| {
                String::from_utf8_lossy(said)
                    .split_inclusive('\n')
                    .any(|line| {
                        line.ends_with('\n') && line.contains("\"sessions\":") && line.contains(id)
                    })
            }),
        )
        .await
        .expect("in time")
        .expect("the relay runs");
    }

    fn go_away(&self) -> PathBuf {
        self.accepting.abort();
        for link in self.links.lock().expect("links").drain(..) {
            link.abort();
        }
        std::fs::remove_file(&self.socket).expect("the socket goes");
        self.socket.clone()
    }
}

#[tokio::test]
async fn wait_redials_a_daemon_that_restarts_mid_turn() {
    let gate = Gate::closed();
    let daemon = common::start_daemon(stub("stub", Some(gate.clone()))).await;
    let dir = tempfile::tempdir().expect("temp dir");
    let id = start_in(&daemon, dir.path(), Some("take a while")).await;
    until_running(&daemon, &id).await;
    let front = Restartable::open(dir.path().join("front.sock"), daemon.instance.socket());
    let waiting = waiting_on(front.socket.clone(), &id);
    front.until_listing(&id).await;

    let socket = front.go_away();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !waiting.is_finished(),
        "a closed connection is redialed, not reported"
    );
    let _back = Restartable::open(socket, daemon.instance.socket());
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!waiting.is_finished(), "the turn still runs");

    gate.open();
    tokio::time::timeout(SOON, waiting)
        .await
        .expect("in time")
        .expect("joined")
        .expect("exits 0 on the turn's end");
}

#[tokio::test]
async fn wait_exits_6_when_the_session_needs_the_person_and_8_on_the_timeout() {
    let daemon = common::start_daemon(asking_stub_runner(
        "ask",
        PermissionLog::new(),
        writing_main(),
    ))
    .await;
    let dir = tempfile::tempdir().expect("temp dir");
    let socket = daemon.instance.socket();
    let id = start_in(&daemon, dir.path(), Some("write main")).await;

    let needs = tokio::time::timeout(
        SOON,
        session::wait(
            &socket,
            &id,
            Until::RequiresAction,
            None,
            false,
            &mut Vec::new(),
        ),
    )
    .await
    .expect("in time")
    .expect_err("the session needs the person");
    assert_eq!(code_of(&needs), 6, "{needs:#}");

    let timed_out = session::wait(
        &socket,
        &id,
        Until::Idle,
        Some(Duration::from_millis(200)),
        false,
        &mut Vec::new(),
    )
    .await
    .expect_err("the turn waits on the person past the timeout");
    assert_eq!(code_of(&timed_out), 8, "{timed_out:#}");
}

#[tokio::test]
async fn tail_prints_the_last_agent_reply() {
    let daemon = common::start_daemon(stub("stub", None)).await;
    let dir = tempfile::tempdir().expect("temp dir");
    let id = start_in(&daemon, dir.path(), Some("hello")).await;
    wait_idle(&daemon, &id).await;

    let mut out = Vec::new();
    session::tail(
        &daemon.instance.socket(),
        &id,
        None,
        false,
        &mut out,
        &mut Vec::new(),
    )
    .await
    .expect("a reply");
    assert_eq!(
        String::from_utf8(out).expect("utf-8"),
        "hello from the stub\n"
    );

    let mut out = Vec::new();
    session::tail(
        &daemon.instance.socket(),
        &id,
        None,
        true,
        &mut out,
        &mut Vec::new(),
    )
    .await
    .expect("a reply");
    let printed: serde_json::Value = serde_json::from_slice(&out).expect("json");
    assert_eq!(printed["sessionId"], serde_json::json!(id));
    assert!(
        printed["transcript"]
            .as_array()
            .is_some_and(|entries| entries
                .iter()
                .any(|entry| entry["body"]["sessionUpdate"] == "agent_message")),
        "{printed}"
    );
}

fn waking(gate: Option<Gate>, wake: &Wake) -> uniji_daemon::adapter::AdapterRunner {
    waking_stub_runner(
        "wake",
        gate,
        CancelLog::new(),
        wake.clone(),
        PromptLog::new(),
        None,
    )
}

async fn tailed(daemon: &TestDaemon, id: &str) -> (serde_json::Value, String, String) {
    let socket = daemon.instance.socket();
    let mut out = Vec::new();
    session::tail(&socket, id, None, true, &mut out, &mut Vec::new())
        .await
        .expect("a reply");
    let printed = serde_json::from_slice(&out).expect("json");
    let (mut out, mut err) = (Vec::new(), Vec::new());
    session::tail(&socket, id, None, false, &mut out, &mut err)
        .await
        .expect("a reply");
    let text = |bytes| String::from_utf8(bytes).expect("utf-8");
    (printed, text(out), text(err))
}

#[tokio::test]
async fn tail_flags_a_running_turn_holding_a_reply_so_far() {
    let wake = Wake::new();
    let daemon = common::start_daemon(waking(None, &wake)).await;
    let dir = tempfile::tempdir().expect("temp dir");
    let id = start_in(&daemon, dir.path(), None).await;
    let acp = row_of(&daemon, &id)
        .await
        .uniji
        .agent_session_id
        .expect("the agent's id");

    wake.start(&acp).expect("the stub is up");
    until_running(&daemon, &id).await;
    let (printed, out, err) = tailed(&daemon, &id).await;
    assert_eq!(printed["running"], true, "{printed}");
    assert_eq!(out, format!("{UNPROMPTED_CHUNK}\n"));
    assert_eq!(err, "the turn is still running; this is its reply so far\n");

    wake.end(&acp).expect("the stub is up");
    wait_idle(&daemon, &id).await;
    let (printed, _, err) = tailed(&daemon, &id).await;
    assert_eq!(printed["running"], false, "{printed}");
    assert_eq!(err, "", "an ended turn needs no note");
}

#[tokio::test]
async fn tail_flags_a_running_turn_with_no_reply_yet() {
    let wake = Wake::new();
    let gate = Gate::closed();
    let daemon = common::start_daemon(waking(Some(gate.clone()), &wake)).await;
    let dir = tempfile::tempdir().expect("temp dir");
    let id = start_in(&daemon, dir.path(), None).await;
    let acp = row_of(&daemon, &id)
        .await
        .uniji
        .agent_session_id
        .expect("the agent's id");
    wake.start(&acp).expect("the stub is up");
    until_running(&daemon, &id).await;
    wake.end(&acp).expect("the stub is up");
    wait_idle(&daemon, &id).await;

    session::send(
        &daemon.instance.socket(),
        &id,
        "take a while",
        false,
        &outside,
    )
    .await
    .expect("sent");
    until_running(&daemon, &id).await;
    let (printed, out, err) = tailed(&daemon, &id).await;
    assert_eq!(printed["running"], false, "{printed}");
    assert_eq!(out, format!("{UNPROMPTED_CHUNK}\n"));
    assert_eq!(
        err,
        "a turn is running with no reply yet; this is the previous turn's reply\n"
    );
    gate.open();
}

async fn turns_of(daemon: &TestDaemon, id: &str, count: u32) -> (serde_json::Value, String) {
    let socket = daemon.instance.socket();
    let count = std::num::NonZeroU32::new(count);
    let (mut json, mut text, mut err) = (Vec::new(), Vec::new(), Vec::new());
    session::tail(&socket, id, count, true, &mut json, &mut err)
        .await
        .expect("turns");
    session::tail(&socket, id, count, false, &mut text, &mut err)
        .await
        .expect("turns");
    assert!(err.is_empty(), "the turns say what runs themselves");
    (
        serde_json::from_slice(&json).expect("json"),
        String::from_utf8(text).expect("utf-8"),
    )
}

const STUB_TURN: &str = "\
Reply:
hello from the stub

- Read src/lib.rs (completed)
";

#[tokio::test]
async fn tail_turns_prints_every_turn_of_a_session_holding_fewer() {
    let daemon = common::start_daemon(stub("stub", None)).await;
    let dir = tempfile::tempdir().expect("temp dir");
    let id = start_in(&daemon, dir.path(), Some("first")).await;
    wait_idle(&daemon, &id).await;
    session::send(&daemon.instance.socket(), &id, "second", false, &outside)
        .await
        .expect("sent");
    wait_idle(&daemon, &id).await;

    let (_, last) = turns_of(&daemon, &id, 1).await;
    assert!(!last.contains("first"), "{last}");
    assert!(
        last.contains(&format!("Prompt:\nsecond\n\n{STUB_TURN}")),
        "{last}"
    );

    let (printed, every) = turns_of(&daemon, &id, 9).await;
    let first = every.find(&format!("Prompt:\nfirst\n\n{STUB_TURN}"));
    let second = every.find(&format!("Prompt:\nsecond\n\n{STUB_TURN}"));
    assert!(first.is_some() && first < second, "{every}");
    assert_eq!(printed["running"], false);
    let held = daemon.state.sessions.lock().await[&id]
        .transcript
        .lock()
        .await
        .to_vec();
    assert_eq!(
        printed["transcript"],
        serde_json::to_value(held).expect("the wire's entries")
    );
}

#[tokio::test]
async fn tail_turns_reads_turns_a_page_does_not_hold() {
    let daemon = common::start_daemon(stub("stub", None)).await;
    let dir = tempfile::tempdir().expect("temp dir");
    let id = start_in(&daemon, dir.path(), Some("before")).await;
    wait_idle(&daemon, &id).await;
    {
        let sessions = daemon.state.sessions.lock().await;
        let mut held = sessions[&id].transcript.lock().await;
        let last = held.last().expect("a turn").clone();
        for at in 1..=750_u64 {
            let turn = last.turn + at.div_ceil(250);
            let text = format!("entry {at} of turn {turn}");
            held.push(entry::TranscriptEntry {
                id: last.id + at,
                turn,
                body: EntryBody::AgentMessage(
                    entry::v2::AgentMessage::new(format!("m{at}")).content(vec![text.into()]),
                ),
                ..last.clone()
            });
        }
    }

    let (printed, text) = turns_of(&daemon, &id, 2).await;

    assert_eq!(printed["transcript"].as_array().map(Vec::len), Some(500));
    assert_eq!(text.matches("=== Turn ").count(), 2, "{text}");
    assert!(!text.contains("entry 250 of"), "{text}");
    assert!(text.contains("entry 251 of") && text.contains("entry 750 of"));
}

#[tokio::test]
async fn tail_turns_marks_the_running_turn_and_lists_its_calls() {
    let gate = Gate::closed();
    let daemon = common::start_daemon(stub("stub", Some(gate.clone()))).await;
    let dir = tempfile::tempdir().expect("temp dir");
    let id = start_in(&daemon, dir.path(), Some("take a while")).await;
    until_running(&daemon, &id).await;
    {
        let sessions = daemon.state.sessions.lock().await;
        let mut held = sessions[&id].transcript.lock().await;
        let last = held.last().expect("the prompt").clone();
        let call = entry::v2::ToolCallUpdate::new("call")
            .title("cargo test".to_string())
            .status(entry::v2::ToolCallStatus::InProgress);
        held.push(entry::TranscriptEntry {
            id: last.id + 1,
            body: EntryBody::ToolCallUpdate(call),
            ..last
        });
    }

    let (printed, text) = turns_of(&daemon, &id, 3).await;

    assert_eq!(printed["running"], true, "{printed}");
    assert!(
        text.contains(", running ===\n\nPrompt:\ntake a while\n\n"),
        "{text}"
    );
    assert!(text.ends_with("- cargo test (in_progress)\n"), "{text}");
    gate.open();
}

#[tokio::test]
async fn tail_turns_says_a_session_holds_none() {
    let daemon = common::start_daemon(stub("stub", None)).await;
    let dir = tempfile::tempdir().expect("temp dir");
    let id = start_in(&daemon, dir.path(), None).await;

    let refused = session::tail(
        &daemon.instance.socket(),
        &id,
        std::num::NonZeroU32::new(2),
        false,
        &mut Vec::new(),
        &mut Vec::new(),
    )
    .await
    .expect_err("nothing to print");

    assert!(
        refused.to_string().contains("holds no turn yet"),
        "{refused:#}"
    );
}

const LITE_FIRST: [(&str, &str); 2] = [("lite", "Lite"), ("standard", "Standard")];

#[tokio::test]
async fn start_reads_the_effort_from_the_model_it_just_set() {
    let daemon = common::start_daemon(uniji_daemon::testing::config_options_stub_runner_declaring(
        "conf",
        &LITE_FIRST,
    ))
    .await;
    let dir = tempfile::tempdir().expect("temp dir");

    let started = start_with(
        &daemon,
        StartRequest {
            cwd: dir.path().to_path_buf(),
            model: Some("standard".to_string()),
            effort: Some("max".to_string()),
            ..StartRequest::default()
        },
    )
    .await;

    let row = row_of(&daemon, started["sessionId"].as_str().expect("an id")).await;
    let effort = row
        .uniji
        .settings
        .iter()
        .flatten()
        .find(|reading| &*reading.config_id.0 == "effort")
        .map(|reading| reading.value.clone());
    assert_eq!(effort, Some(SettingValue::Label("Max".to_string())));
}
