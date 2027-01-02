//! `[[hooks]]` as the daemon runs them at a turn's end.

use crate::calls::{listed, prompt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use crate::support::{archived, command_hook, started};
use agent_client_protocol::v1::schema::StopReason;
use serde_json::Value;
use tokio::sync::broadcast::{self, error::TryRecvError};
use uniji_config::{Hook, HookEvent, OnFailure, SideChat, SideChatContext, SideChatMode};
use uniji_daemon::ipc::{handle_daemon_request, handle_request};
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{
    CancelLog, ConfigOptionsStub, ForkLog, Gate, PermissionLog, PromptLog, StubProposal, Wake,
    asking_stub_runner, cancellable_stub_runner, erroring_stub_runner, forking_stub_runner,
    gated_erroring_stub_runner, harness_hooked, prompt_stub_runner, session_options_stub_runner,
    waking_stub_runner,
};
use uniji_protocol::daemon::{ArchiveSelfOutcome, ArchiveSelfRequest, DaemonRequest};
use uniji_protocol::entry::v2;
use uniji_protocol::event::Event;
use uniji_protocol::prompt::CancelSessionNotification;
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::ArchiveSessionRequest;

const SOON: Duration = Duration::from_secs(5);

fn hook(script: &str) -> Hook {
    command_hook(HookEvent::Stop, script)
}

fn prompting(text: &str) -> Hook {
    Hook {
        command: None,
        followup: Some(text.to_string()),
        ..hook("")
    }
}

fn skilled(name: &str) -> Hook {
    Hook {
        command: None,
        skill: Some(name.to_string()),
        ..hook("")
    }
}

fn answering_prompt(log: &Path, text: &str) -> Hook {
    let log = shell_words::quote(log.to_str().unwrap()).into_owned();
    hook(&format!(
        "cat >> {log}; echo >> {log}; echo '{{\"decision\":\"continue\",\"reason\":\"{text}\"}}'"
    ))
}

fn watched(
    dir: &Path,
    gate: Option<Gate>,
    prompts: &PromptLog,
    hooks: Vec<Hook>,
) -> (Arc<SharedState>, broadcast::Receiver<SequencedEvent>) {
    std::fs::create_dir_all(dir.join("sessions")).expect("the sessions directory");
    let runner = waking_stub_runner(
        "acp",
        gate,
        CancelLog::new(),
        Wake::new(),
        prompts.clone(),
        None,
    );
    harness_hooked(
        dir.join("sessions"),
        vec![("claude".to_string(), runner)],
        hooks,
    )
}

fn texts(prompts: &PromptLog) -> Vec<String> {
    prompts
        .prompts()
        .iter()
        .flatten()
        .filter_map(|block| {
            serde_json::to_value(block).expect("a block serializes")["text"]
                .as_str()
                .map(String::from)
        })
        .collect()
}

async fn until_prompts(prompts: &PromptLog, count: usize) {
    tokio::time::timeout(SOON, async {
        while prompts.prompts().len() < count {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the agent was handed the prompts");
}

fn lines(path: &Path) -> Vec<Value> {
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(error) => panic!("{}: {error}", path.display()),
    };
    text.lines()
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_str(line).expect("one JSON object a line"))
        .collect()
}

fn daemon(
    dir: &Path,
    gate: &Gate,
    hooks: Vec<Hook>,
) -> (Arc<SharedState>, broadcast::Receiver<SequencedEvent>) {
    harness_hooked(
        dir.join("sessions"),
        vec![(
            "claude".to_string(),
            cancellable_stub_runner("acp", Some(gate.clone()), CancelLog::new()),
        )],
        hooks,
    )
}

fn open_daemon(
    dir: &Path,
    hooks: Vec<Hook>,
) -> (Arc<SharedState>, broadcast::Receiver<SequencedEvent>) {
    let gate = Gate::closed();
    gate.open();
    daemon(dir, &gate, hooks)
}

async fn arm(state: &Arc<SharedState>, token: &str) {
    let armed = handle_daemon_request(
        DaemonRequest::ArchiveSelf(ArchiveSelfRequest {
            token: token.to_string(),
            session_id: None,
            note: None,
            force: None,
        }),
        state,
    )
    .await
    .expect("arms");
    let outcome = armed["outcome"].as_str().expect("an outcome").to_string();
    assert_eq!(
        serde_json::to_value(ArchiveSelfOutcome::Armed).expect("encodes"),
        Value::String(outcome)
    );
}

async fn until_exists(path: &Path) -> String {
    tokio::time::timeout(SOON, async {
        loop {
            if let Ok(text) = std::fs::read_to_string(path)
                && !text.is_empty()
            {
                return text;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the hook wrote its file")
}

async fn notice(events: &mut broadcast::Receiver<SequencedEvent>) -> v2::Notice {
    tokio::time::timeout(SOON, async {
        loop {
            let event = events.recv().await.expect("the bus stays open").event;
            if let Event::SessionNotice(notice) = event {
                return notice.notice;
            }
        }
    })
    .await
    .expect("the failure reaches the client as a notice")
}

fn out(dir: &Path, name: &str) -> PathBuf {
    dir.join(name)
}

#[tokio::test]
async fn a_turn_end_hook_reads_the_envelope_and_the_turn() {
    let dir = tempfile::tempdir().unwrap();
    let file = out(dir.path(), "input.json");
    let (state, _events) = open_daemon(
        dir.path(),
        vec![hook(&format!(
            "cat > {}",
            shell_words::quote(file.to_str().unwrap())
        ))],
    );
    let (session_id, _token) = started(&state).await;

    prompt(&state, &session_id, "work").await;

    let input: Value = serde_json::from_str(&until_exists(&file).await).expect("a JSON object");
    assert_eq!(input["hook_event_name"], "Stop");
    assert_eq!(input["agent"], "claude");
    assert_eq!(input["session_id"], session_id.as_str());
    assert_eq!(input["stop_reason"], "end_turn");
    assert_eq!(input["continuation_active"], false);
    assert_eq!(input["armed"], false);
    let path = Path::new(input["transcript_path"].as_str().expect("a path"));
    assert!(path.starts_with(dir.path()), "{input}");
    assert_eq!(path.extension().and_then(|ext| ext.to_str()), Some("jsonl"));
}

#[tokio::test]
async fn hooks_run_in_file_order_each_awaited() {
    let dir = tempfile::tempdir().unwrap();
    let file = out(dir.path(), "order.txt");
    let quoted = shell_words::quote(file.to_str().unwrap()).into_owned();
    let (state, _events) = open_daemon(
        dir.path(),
        vec![
            hook(&format!("sleep 0.3; echo first >> {quoted}")),
            hook(&format!("echo second >> {quoted}")),
        ],
    );
    let (session_id, _token) = started(&state).await;

    prompt(&state, &session_id, "work").await;

    tokio::time::timeout(SOON, async {
        while std::fs::read_to_string(&file).is_ok_and(|text| text.lines().count() < 2)
            || !file.exists()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("both ran");
    assert_eq!(std::fs::read_to_string(&file).unwrap(), "first\nsecond\n");
}

#[tokio::test]
async fn a_cancelled_turn_runs_no_hook() {
    let dir = tempfile::tempdir().unwrap();
    let file = out(dir.path(), "ran");
    let gate = Gate::closed();
    let (state, _events) = daemon(
        dir.path(),
        &gate,
        vec![hook(&format!(
            "touch {}",
            shell_words::quote(file.to_str().unwrap())
        ))],
    );
    let (session_id, _token) = started(&state).await;
    prompt(&state, &session_id, "work").await;

    uniji_daemon::ipc::cancel_session(CancelSessionNotification::new(session_id.clone()), &state)
        .await
        .expect("cancels");

    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!file.exists(), "a cancelled turn ran its hook");
}

#[tokio::test]
async fn a_failed_turn_runs_no_hook() {
    let dir = tempfile::tempdir().unwrap();
    let file = out(dir.path(), "ran");
    let gate = Gate::closed();
    let (state, _events) = harness_hooked(
        dir.path().join("sessions"),
        vec![(
            "claude".to_string(),
            gated_erroring_stub_runner("acp", "expired", gate.clone()),
        )],
        vec![hook(&format!(
            "touch {}",
            shell_words::quote(file.to_str().unwrap())
        ))],
    );
    let (session_id, _token) = started(&state).await;
    prompt(&state, &session_id, "work").await;

    gate.open();

    tokio::time::timeout(SOON, async {
        while state
            .sessions
            .lock()
            .await
            .get(&session_id)
            .is_some_and(|entry| entry.last_error.is_none())
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the turn failed");
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!file.exists(), "a failed turn ran its hook");
}

#[tokio::test]
async fn a_turn_cut_short_runs_the_hook_with_its_stop_reason() {
    for (reason, name) in [
        (StopReason::MaxTokens, "max_tokens"),
        (StopReason::Refusal, "refusal"),
        (StopReason::MaxTurnRequests, "max_turn_requests"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let file = out(dir.path(), "input.json");
        let prompts = PromptLog::new().ending_on([reason]);
        let (state, _events) = watched(
            dir.path(),
            None,
            &prompts,
            vec![hook(&format!(
                "cat > {}",
                shell_words::quote(file.to_str().unwrap())
            ))],
        );
        let (session_id, _token) = started(&state).await;

        prompt(&state, &session_id, "work").await;

        let input: Value = serde_json::from_str(&until_exists(&file).await).expect("a JSON object");
        assert_eq!(input["stop_reason"], name);
    }
}

#[tokio::test]
async fn a_max_tokens_turn_runs_the_hook_and_archives_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let file = out(dir.path(), "input.json");
    let prompts = PromptLog::new().ending_on([StopReason::MaxTokens]);
    let gate = Gate::closed();
    let (state, _events) = watched(
        dir.path(),
        Some(gate.clone()),
        &prompts,
        vec![hook(&format!(
            "cat > {}",
            shell_words::quote(file.to_str().unwrap())
        ))],
    );
    let (session_id, token) = started(&state).await;
    prompt(&state, &session_id, "work").await;
    arm(&state, &token).await;

    gate.open();

    let input: Value = serde_json::from_str(&until_exists(&file).await).expect("a JSON object");
    assert_eq!(input["stop_reason"], "max_tokens");
    assert_eq!(input["armed"], false);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!archived(&state, &session_id).await);
}

#[tokio::test]
async fn a_hooks_continue_after_a_max_tokens_turn_is_sent_and_the_arm_stays_dropped() {
    let dir = tempfile::tempdir().unwrap();
    let log = out(dir.path(), "inputs.jsonl");
    let prompts = PromptLog::new().ending_on([StopReason::MaxTokens]);
    let gate = Gate::closed();
    let (state, _events) = watched(
        dir.path(),
        Some(gate.clone()),
        &prompts,
        vec![answering_prompt(&log, "go on")],
    );
    let (session_id, token) = started(&state).await;
    prompt(&state, &session_id, "work").await;
    arm(&state, &token).await;

    gate.open();

    tokio::time::timeout(SOON, async {
        while lines(&log).len() < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the hook ran for both turns");
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(texts(&prompts), ["work", "go on"]);
    assert_eq!(lines(&log)[1]["armed"], false);
    assert!(!archived(&state, &session_id).await);
}

#[tokio::test]
async fn a_crash_a_timeout_and_bad_output_each_reach_the_client_as_a_notice() {
    for (script, timeout) in [
        ("exit 1", None),
        ("sleep 5", Some(1)),
        ("echo not json", None),
        (r#"echo '{"decision":"deny"}'"#, None),
        ("exit 2", None),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut failing = hook(script);
        failing.timeout = timeout;
        let (state, mut events) = open_daemon(dir.path(), vec![failing]);
        let (session_id, _token) = started(&state).await;

        prompt(&state, &session_id, "work").await;

        assert_eq!(notice(&mut events).await.title, "A hook failed", "{script}");
    }
}

#[tokio::test]
async fn a_failure_is_shown_once_per_session() {
    let dir = tempfile::tempdir().unwrap();
    let ran = out(dir.path(), "ran");
    let quoted = shell_words::quote(ran.to_str().unwrap()).into_owned();
    let failing = hook(&format!("echo ran >> {quoted}; exit 1"));
    let (state, mut events) = open_daemon(dir.path(), vec![failing]);
    let (session_id, _token) = started(&state).await;
    prompt(&state, &session_id, "work").await;
    notice(&mut events).await;

    prompt(&state, &session_id, "work").await;

    tokio::time::timeout(SOON, async {
        while std::fs::read_to_string(&ran).unwrap().lines().count() < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the hook failed a second time");
    let second = tokio::time::timeout(Duration::from_millis(700), notice(&mut events)).await;
    assert!(second.is_err(), "the second failure raised another notice");
}

#[tokio::test]
async fn a_failing_guard_is_shown_after_a_failing_turn_end_hook() {
    let dir = tempfile::tempdir().unwrap();
    let mut guard = hook("exit 1");
    guard.event = HookEvent::PreArchive;
    guard.on_failure = Some(OnFailure::Allow);
    let (state, mut events) = open_daemon(dir.path(), vec![hook("exit 1"), guard]);
    let (session_id, _token) = started(&state).await;
    prompt(&state, &session_id, "work").await;
    notice(&mut events).await;

    handle_request(
        ClientRequest::Archive(ArchiveSessionRequest::new(session_id.clone())),
        &state,
    )
    .await
    .expect("archives");

    assert_eq!(notice(&mut events).await.title, "A hook failed");
}

#[tokio::test]
async fn a_silent_or_allowing_hook_raises_no_notice() {
    let dir = tempfile::tempdir().unwrap();
    let (state, mut events) = open_daemon(
        dir.path(),
        vec![hook("true"), hook(r#"echo '{"decision":"allow"}'"#)],
    );
    let (session_id, _token) = started(&state).await;

    prompt(&state, &session_id, "work").await;

    let notice = tokio::time::timeout(Duration::from_millis(700), notice(&mut events)).await;
    assert!(notice.is_err(), "{notice:?}");
}

#[tokio::test]
async fn a_held_archive_names_the_hook_that_holds_it() {
    let dir = tempfile::tempdir().unwrap();
    let gate = Gate::closed();
    let mut holding = hook("exit 3");
    holding.on_failure = Some(OnFailure::Deny);
    let (state, mut events) = daemon(dir.path(), &gate, vec![hook("exit 1"), holding]);
    let (session_id, token) = started(&state).await;
    prompt(&state, &session_id, "work").await;
    arm(&state, &token).await;

    gate.open();

    let said = notice(&mut events).await.description.unwrap_or_default();
    assert!(said.contains("exited with 3"), "{said}");
    assert!(said.contains("1 more failed too."), "{said}");
    assert!(said.contains("The archive it guarded is held."), "{said}");
}

#[tokio::test]
async fn a_held_archive_is_shown_after_an_earlier_failure_in_the_session() {
    let dir = tempfile::tempdir().unwrap();
    let gate = Gate::closed();
    gate.open();
    let mut failing = hook("exit 1");
    failing.on_failure = Some(OnFailure::Deny);
    let (state, mut events) = daemon(dir.path(), &gate, vec![failing]);
    let (session_id, token) = started(&state).await;
    prompt(&state, &session_id, "work").await;
    let first = notice(&mut events).await.description.unwrap_or_default();
    assert!(!first.contains("held"), "{first}");
    gate.close();
    prompt(&state, &session_id, "work").await;
    arm(&state, &token).await;

    gate.open();

    let second = notice(&mut events).await.description.unwrap_or_default();
    assert!(
        second.contains("The archive it guarded is held."),
        "{second}"
    );
}

async fn archive_after_a_failing_hook(on_failure: Option<OnFailure>) -> bool {
    let dir = tempfile::tempdir().unwrap();
    let gate = Gate::closed();
    let mut failing = hook("exit 1");
    failing.on_failure = on_failure;
    let (state, mut events) = daemon(dir.path(), &gate, vec![failing]);
    let (session_id, token) = started(&state).await;
    prompt(&state, &session_id, "work").await;
    arm(&state, &token).await;

    gate.open();

    notice(&mut events).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    archived(&state, &session_id).await
}

#[tokio::test]
async fn a_failed_hook_falls_open_and_an_armed_archive_still_fires() {
    assert!(archive_after_a_failing_hook(None).await);
}

#[tokio::test]
async fn on_failure_deny_holds_the_armed_archive() {
    assert!(!archive_after_a_failing_hook(Some(OnFailure::Deny)).await);
}

#[tokio::test]
async fn an_armed_archive_fires_after_the_hooks_and_the_hook_reads_armed() {
    let dir = tempfile::tempdir().unwrap();
    let file = out(dir.path(), "input.json");
    let gate = Gate::closed();
    let (state, _events) = daemon(
        dir.path(),
        &gate,
        vec![hook(&format!(
            "cat > {}; sleep 0.5",
            shell_words::quote(file.to_str().unwrap())
        ))],
    );
    let (session_id, token) = started(&state).await;
    prompt(&state, &session_id, "work").await;
    arm(&state, &token).await;

    gate.open();

    let input: Value = serde_json::from_str(&until_exists(&file).await).expect("a JSON object");
    assert_eq!(input["armed"], true);
    assert!(
        !archived(&state, &session_id).await,
        "the archive fired before the hook finished"
    );
    tokio::time::timeout(SOON, async {
        while !archived(&state, &session_id).await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the archive fires once the hook is done");
}

#[tokio::test]
async fn an_oversized_answer_fails_the_hook_without_stalling_it() {
    let dir = tempfile::tempdir().unwrap();
    let (state, mut events) = open_daemon(
        dir.path(),
        vec![hook("head -c 200000 /dev/zero | tr '\\0' x; echo; exit 0")],
    );
    let (session_id, _token) = started(&state).await;

    prompt(&state, &session_id, "work").await;

    let notice = tokio::time::timeout(Duration::from_secs(3), notice(&mut events)).await;
    assert_eq!(
        notice.expect("answered without a timeout").title,
        "A hook failed"
    );
}

#[tokio::test]
async fn a_timeout_ends_the_commands_own_children() {
    let dir = tempfile::tempdir().unwrap();
    let file = out(dir.path(), "late");
    let mut slow = hook(&format!(
        "(sleep 2; touch {}) & wait",
        shell_words::quote(file.to_str().unwrap())
    ));
    slow.timeout = Some(1);
    let (state, mut events) = open_daemon(dir.path(), vec![slow]);
    let (session_id, _token) = started(&state).await;

    prompt(&state, &session_id, "work").await;

    notice(&mut events).await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(!file.exists(), "a child outlived the hook's deadline");
}

#[tokio::test]
async fn a_command_answering_prompt_sends_it_and_cannot_loop_the_agent() {
    let dir = tempfile::tempdir().unwrap();
    let log = out(dir.path(), "inputs.jsonl");
    let prompts = PromptLog::new();
    let (state, _events) = watched(
        dir.path(),
        None,
        &prompts,
        vec![answering_prompt(&log, "verify it")],
    );
    let (session_id, _token) = started(&state).await;

    prompt(&state, &session_id, "work").await;

    until_prompts(&prompts, 2).await;
    tokio::time::timeout(SOON, async {
        while lines(&log).len() < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("both turns ran the hook");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(texts(&prompts), ["work", "verify it"]);
    assert_eq!(
        crate::support::sent_by_hooks(&state, &session_id).await,
        [("Stop hook".to_string(), "verify it".to_string())]
    );
    let chain: Vec<_> = lines(&log)
        .iter()
        .map(|line| line["continuation_active"].clone())
        .collect();
    assert_eq!(chain, [false, true]);
}

#[tokio::test]
async fn a_followup_and_a_skill_handler_send_their_text_once_per_chain() {
    for (handler, sent) in [
        (prompting("check it"), "check it"),
        (skilled("verification"), "Use the verification skill."),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let prompts = PromptLog::new();
        let (state, _events) = watched(dir.path(), None, &prompts, vec![handler]);
        let (session_id, _token) = started(&state).await;

        prompt(&state, &session_id, "work").await;

        until_prompts(&prompts, 2).await;
        tokio::time::sleep(Duration::from_millis(800)).await;
        assert_eq!(texts(&prompts), ["work", sent]);
    }
}

#[tokio::test]
async fn a_skill_handler_asks_for_the_skill() {
    let dir = tempfile::tempdir().unwrap();
    let prompts = PromptLog::new();
    let (state, _events) = watched(dir.path(), None, &prompts, vec![skilled("verification")]);
    let (session_id, _token) = started(&state).await;

    prompt(&state, &session_id, "work").await;

    until_prompts(&prompts, 2).await;
    assert_eq!(texts(&prompts), ["work", "Use the verification skill."]);
}

#[tokio::test]
async fn the_first_prompt_wins_and_a_later_command_prompt_is_dropped() {
    let dir = tempfile::tempdir().unwrap();
    let log = out(dir.path(), "inputs.jsonl");
    let prompts = PromptLog::new();
    let (state, _events) = watched(
        dir.path(),
        None,
        &prompts,
        vec![prompting("first"), answering_prompt(&log, "second")],
    );
    let (session_id, _token) = started(&state).await;

    prompt(&state, &session_id, "work").await;

    until_prompts(&prompts, 2).await;
    tokio::time::timeout(SOON, async {
        while lines(&log).len() < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the later command ran at both turns' ends");
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert_eq!(texts(&prompts), ["work", "first"]);
}

#[tokio::test]
async fn an_armed_archive_stays_armed_through_a_hook_prompt_and_fires_at_the_chains_end() {
    let dir = tempfile::tempdir().unwrap();
    let log = out(dir.path(), "inputs.jsonl");
    let prompts = PromptLog::new();
    let gate = Gate::closed();
    let (state, _events) = watched(
        dir.path(),
        Some(gate.clone()),
        &prompts,
        vec![answering_prompt(&log, "verify it")],
    );
    let (session_id, token) = started(&state).await;
    prompt(&state, &session_id, "work").await;
    arm(&state, &token).await;

    gate.open();

    until_prompts(&prompts, 2).await;
    tokio::time::timeout(SOON, async {
        while !archived(&state, &session_id).await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the archive fires when the chain's last turn ends");
    let armed: Vec<_> = lines(&log)
        .iter()
        .map(|line| line["armed"].clone())
        .collect();
    assert_eq!(armed, [true, true]);
    assert_eq!(texts(&prompts), ["work", "verify it"]);
}

#[tokio::test]
async fn a_follow_up_that_fails_sends_no_prompt_and_an_armed_archive_fires() {
    let dir = tempfile::tempdir().unwrap();
    let prompts = PromptLog::new();
    let gate = Gate::closed();
    let (state, mut events) = watched(
        dir.path(),
        Some(gate.clone()),
        &prompts,
        vec![hook(r#"echo '{"decision":"continue"}'"#)],
    );
    let (session_id, token) = started(&state).await;
    prompt(&state, &session_id, "work").await;
    arm(&state, &token).await;

    gate.open();

    assert_eq!(notice(&mut events).await.title, "A hook failed");
    tokio::time::timeout(SOON, async {
        while !archived(&state, &session_id).await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the armed archive fires");
    assert_eq!(texts(&prompts), ["work"]);
}

#[tokio::test]
async fn a_hook_failing_under_deny_drops_no_prompt_when_nothing_is_armed() {
    let dir = tempfile::tempdir().unwrap();
    let prompts = PromptLog::new();
    let mut failing = hook("exit 1");
    failing.on_failure = Some(OnFailure::Deny);
    let (state, _events) = watched(
        dir.path(),
        None,
        &prompts,
        vec![failing, prompting("check it")],
    );
    let (session_id, _token) = started(&state).await;

    prompt(&state, &session_id, "work").await;

    until_prompts(&prompts, 2).await;
    assert_eq!(texts(&prompts), ["work", "check it"]);
}

#[tokio::test]
async fn the_arm_a_hook_prompt_carries_is_recorded_after_the_turn_end_it_outlives() {
    let dir = tempfile::tempdir().unwrap();
    let input = out(dir.path(), "input.json");
    let marker = out(dir.path(), "prompted");
    let mut once = hook(&format!(
        "cat > {input}; if [ -e {marker} ]; then exit 1; fi; touch {marker}; \
         echo '{{\"decision\":\"continue\",\"reason\":\"verify it\"}}'",
        input = shell_words::quote(input.to_str().unwrap()),
        marker = shell_words::quote(marker.to_str().unwrap()),
    ));
    once.on_failure = Some(OnFailure::Deny);
    let prompts = PromptLog::new();
    let gate = Gate::closed();
    let (state, mut events) = watched(dir.path(), Some(gate.clone()), &prompts, vec![once]);
    let (session_id, token) = started(&state).await;
    prompt(&state, &session_id, "work").await;
    arm(&state, &token).await;

    gate.open();

    notice(&mut events).await;
    let read: Value = serde_json::from_str(&until_exists(&input).await).expect("a JSON object");
    let path = Path::new(read["transcript_path"].as_str().expect("a path")).to_path_buf();
    let file = tokio::time::timeout(SOON, async {
        loop {
            match std::fs::read_to_string(&path) {
                Ok(text) if text.matches("_sh.uniji/turn_end").count() >= 2 => return text,
                _ => tokio::time::sleep(Duration::from_millis(10)).await,
            }
        }
    })
    .await
    .expect("the session file holds both turns");
    let after = &file[file.find("_sh.uniji/turn_end").expect("a turn end")..];
    let rearmed = after.find("archive_armed").expect("the arm recorded again");
    let hooks_prompt = after
        .find("sh.uniji/hook")
        .expect("the hook's prompt is marked");
    assert!(
        rearmed < hooks_prompt,
        "replay would drop the arm at the turn end"
    );
}

fn cut_reader() -> String {
    uniji_daemon::testing::cut_reader_packages().remove(0)
}

fn side_chat(prompt: &str, context: SideChatContext) -> Hook {
    side_chat_with(prompt, context, None)
}

fn side_chat_with(prompt: &str, context: SideChatContext, model: Option<&str>) -> Hook {
    Hook {
        event: HookEvent::Stop,
        tool: None,
        source: None,
        command: None,
        followup: None,
        skill: None,
        side_chat: Some(SideChat {
            agent: None,
            model: model.map(str::to_string),
            prompt: prompt.to_string(),
            context,
            mode: SideChatMode::AskFirst,
        }),
        mcp_tool: None,
        timeout: None,
        on_failure: None,
    }
}

fn a_notice(events: &mut broadcast::Receiver<SequencedEvent>) -> Option<String> {
    let mut found = None;
    loop {
        match events.try_recv() {
            Ok(sequenced) => {
                if let Event::SessionNotice(notice) = sequenced.event {
                    found = Some(notice.notice.description.unwrap_or_default());
                }
            }
            Err(TryRecvError::Empty | TryRecvError::Closed) => return found,
            Err(TryRecvError::Lagged(missed)) => panic!("{missed} events went unread"),
        }
    }
}

async fn side_chats_gone(state: &Arc<SharedState>, session_id: &str) {
    tokio::time::timeout(SOON, async {
        loop {
            let sessions = state.sessions.lock().await;
            let only_the_source = sessions.len() == 1 && sessions.contains_key(session_id);
            drop(sessions);
            if only_the_source {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the side chat's session is deleted");
}

#[tokio::test]
async fn a_side_chat_forks_where_the_backend_forks_and_raises_no_hook() {
    let dir = tempfile::tempdir().unwrap();
    let ran = out(dir.path(), "ran");
    let quoted = shell_words::quote(ran.to_str().unwrap()).into_owned();
    let log = ForkLog::replying("{\"decision\": \"allow\"}");
    let (state, mut events) = harness_hooked(
        dir.path().join("sessions"),
        vec![(
            "claude".to_string(),
            forking_stub_runner("acp", cut_reader(), log.clone()),
        )],
        vec![
            hook(&format!("echo ran >> {quoted}")),
            side_chat("Is this done?", SideChatContext::Fork),
        ],
    );
    let (session_id, _token) = started(&state).await;

    prompt(&state, &session_id, "work").await;

    tokio::time::timeout(SOON, async {
        while log.forks().is_empty() || log.closed().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the side chat forked and closed");
    side_chats_gone(&state, &session_id).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(log.forks().len(), 1, "a fork, not a fresh session");
    assert_eq!(log.created(), 1, "the source is the only fresh session");
    assert_eq!(std::fs::read_to_string(&ran).unwrap(), "ran\n");
    assert_eq!(a_notice(&mut events), None);
    assert_eq!(listed(&state).await.len(), 1);
}

#[tokio::test]
async fn a_side_chat_on_a_backend_without_fork_is_handed_the_tail() {
    let dir = tempfile::tempdir().unwrap();
    let prompts = PromptLog::new();
    let (state, mut events) = harness_hooked(
        dir.path().join("sessions"),
        vec![(
            "claude".to_string(),
            prompt_stub_runner("acp", None, prompts.clone()),
        )],
        vec![side_chat("Is this done?", SideChatContext::Fork)],
    );
    let (session_id, _token) = started(&state).await;

    prompt(&state, &session_id, "work").await;

    tokio::time::timeout(SOON, async {
        while prompts.prompts().len() < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the side chat was asked");
    side_chats_gone(&state, &session_id).await;
    let asked = format!("{:?}", prompts.prompts()[1]);
    assert!(asked.contains("User: work"), "{asked}");
    assert!(asked.contains("Agent: hello from the stub"), "{asked}");
    assert!(asked.contains("Is this done?"), "{asked}");
    let said = a_notice(&mut events).expect("an answer that is not an object fails");
    assert!(said.contains("not a JSON object"), "{said}");
}

#[tokio::test]
async fn a_side_chat_with_no_context_is_handed_its_prompt_alone() {
    let dir = tempfile::tempdir().unwrap();
    let prompts = PromptLog::new();
    let (state, _events) = harness_hooked(
        dir.path().join("sessions"),
        vec![(
            "claude".to_string(),
            prompt_stub_runner("acp", None, prompts.clone()),
        )],
        vec![side_chat("Is this done?", SideChatContext::None)],
    );
    let (session_id, _token) = started(&state).await;

    prompt(&state, &session_id, "work").await;

    tokio::time::timeout(SOON, async {
        while prompts.prompts().len() < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the side chat was asked");
    let asked = format!("{:?}", prompts.prompts()[1]);
    assert!(asked.contains("Is this done?"), "{asked}");
    assert!(!asked.contains("hello from the stub"), "{asked}");
}

#[tokio::test]
async fn a_side_chat_that_cannot_run_fails_under_the_policy_and_leaves_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let (state, mut events) = harness_hooked(
        dir.path().join("sessions"),
        vec![(
            "claude".to_string(),
            forking_stub_runner("acp", cut_reader(), ForkLog::new()),
        )],
        vec![side_chat_with(
            "Is this done?",
            SideChatContext::Tail,
            Some("no-such-model"),
        )],
    );
    let (session_id, _token) = started(&state).await;

    prompt(&state, &session_id, "work").await;

    let said = notice(&mut events).await.title;
    assert_eq!(said, "A hook failed");
    side_chats_gone(&state, &session_id).await;
    assert_eq!(listed(&state).await.len(), 1);
}

#[tokio::test]
async fn a_running_side_chat_is_not_listed_and_a_timeout_deletes_it() {
    let dir = tempfile::tempdir().unwrap();
    let log = ForkLog::new();
    let mut held = side_chat("hold", SideChatContext::Fork);
    held.timeout = Some(1);
    let (state, mut events) = harness_hooked(
        dir.path().join("sessions"),
        vec![(
            "claude".to_string(),
            forking_stub_runner("acp", cut_reader(), log.clone()),
        )],
        vec![held],
    );
    let (session_id, _token) = started(&state).await;

    prompt(&state, &session_id, "work").await;

    tokio::time::timeout(SOON, async {
        while state.sessions.lock().await.len() < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the side chat forked");
    assert_eq!(log.forks().len(), 1);
    assert_eq!(listed(&state).await.len(), 1);
    assert_eq!(notice(&mut events).await.title, "A hook failed");
    side_chats_gone(&state, &session_id).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    while let Ok(sequenced) = events.try_recv() {
        let named = match &sequenced.event {
            Event::SessionChanged(changed) => Some(changed.session.id.clone()),
            Event::SessionDeleted(deleted) => Some(deleted.session_id.clone()),
            other => other
                .topic()
                .and_then(|topic| topic.session_id().map(str::to_string)),
        };
        assert!(
            named.is_none_or(|named| named == session_id),
            "{:?}",
            sequenced.event
        );
    }
}

#[tokio::test]
async fn a_side_chat_with_a_timeout_the_clock_cannot_hold_still_runs() {
    let dir = tempfile::tempdir().unwrap();
    let prompts = PromptLog::new();
    let mut unbounded = side_chat("Is this done?", SideChatContext::None);
    unbounded.timeout = Some(i64::MAX.unsigned_abs());
    let (state, _events) = harness_hooked(
        dir.path().join("sessions"),
        vec![(
            "claude".to_string(),
            prompt_stub_runner("acp", None, prompts.clone()),
        )],
        vec![unbounded],
    );
    let (session_id, _token) = started(&state).await;

    prompt(&state, &session_id, "work").await;

    tokio::time::timeout(SOON, async {
        while prompts.prompts().len() < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the side chat was asked");
    side_chats_gone(&state, &session_id).await;
}

#[tokio::test]
async fn a_side_chat_turn_that_does_not_end_cleanly_fails_the_hook() {
    let dir = tempfile::tempdir().unwrap();
    let mut on_another = side_chat("Is this done?", SideChatContext::None);
    on_another.side_chat.as_mut().expect("a side chat").agent = Some("erring".to_string());
    let gate = Gate::closed();
    gate.open();
    let (state, mut events) = harness_hooked(
        dir.path().join("sessions"),
        vec![
            (
                "claude".to_string(),
                cancellable_stub_runner("acp", Some(gate), CancelLog::new()),
            ),
            ("erring".to_string(), erroring_stub_runner("err", "expired")),
        ],
        vec![on_another],
    );
    let (session_id, _token) = started(&state).await;

    prompt(&state, &session_id, "work").await;

    let said = notice(&mut events).await.description.unwrap_or_default();
    assert!(said.contains("ended its turn: error"), "{said}");
    side_chats_gone(&state, &session_id).await;
}

#[tokio::test]
async fn a_side_chat_whose_agent_keeps_its_mode_is_not_asked() {
    let dir = tempfile::tempdir().unwrap();
    let stub = ConfigOptionsStub::new()
        .declaring_a_mode()
        .ignoring_sets_to("read-only");
    let mut guarded = side_chat("Is this done?", SideChatContext::None);
    guarded.side_chat.as_mut().expect("a side chat").mode = SideChatMode::ReadOnly;
    let (state, mut events) = harness_hooked(
        dir.path().join("sessions"),
        vec![(
            "claude".to_string(),
            session_options_stub_runner("acp", stub.clone()),
        )],
        vec![guarded],
    );
    let (session_id, _token) = started(&state).await;

    prompt(&state, &session_id, "work").await;

    let said = notice(&mut events).await.description.unwrap_or_default();
    assert!(said.contains("did not take the mode read-only"), "{said}");
    side_chats_gone(&state, &session_id).await;
    assert_eq!(stub.turns().len(), 1, "only the session's own turn ran");
}

#[tokio::test]
async fn a_side_chat_whose_agent_keeps_its_model_is_not_asked() {
    let dir = tempfile::tempdir().unwrap();
    let stub = ConfigOptionsStub::new()
        .declaring_a_mode()
        .ignoring_sets_to("large");
    let (state, mut events) = harness_hooked(
        dir.path().join("sessions"),
        vec![(
            "claude".to_string(),
            session_options_stub_runner("acp", stub.clone()),
        )],
        vec![side_chat_with(
            "Is this done?",
            SideChatContext::None,
            Some("large"),
        )],
    );
    let (session_id, _token) = started(&state).await;

    prompt(&state, &session_id, "work").await;

    let said = notice(&mut events).await.description.unwrap_or_default();
    assert!(said.contains("did not take the model large"), "{said}");
    side_chats_gone(&state, &session_id).await;
    assert_eq!(stub.turns().len(), 1, "only the session's own turn ran");
}

#[tokio::test]
async fn a_fresh_side_chat_runs_on_the_sessions_model() {
    let dir = tempfile::tempdir().unwrap();
    let stub = ConfigOptionsStub::new();
    let (state, _events) = harness_hooked(
        dir.path().join("sessions"),
        vec![(
            "claude".to_string(),
            session_options_stub_runner("acp", stub.clone()),
        )],
        vec![side_chat("Is this done?", SideChatContext::None)],
    );
    let (session_id, _token) = started(&state).await;
    handle_request(
        ClientRequest::SetConfigOption(
            uniji_protocol::session_options::SetSessionConfigOptionRequest::new(
                session_id.clone(),
                "model",
                uniji_protocol::session_options::SessionConfigOptionValue::from("large"),
            ),
        ),
        &state,
    )
    .await
    .expect("the source takes the model");

    prompt(&state, &session_id, "work").await;

    tokio::time::timeout(SOON, async {
        while stub.turns().len() < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the side chat ran a turn");
    let (_, options) = &stub.turns()[1];
    let model = options
        .iter()
        .find(|option| option.id.to_string() == "model")
        .expect("a model option");
    let model = serde_json::to_value(model).expect("encodes");
    assert_eq!(model["currentValue"], "large", "{model}");
    side_chats_gone(&state, &session_id).await;
}

static AGENT_MODES: [(&str, &str); 3] = [
    ("default", "Default"),
    ("plan", "Plan"),
    ("bypassPermissions", "Bypass permissions"),
];

#[tokio::test]
async fn a_side_chat_runs_read_only_by_default() {
    assert_eq!(side_chat_mode(SideChatMode::default()).await, "plan");
}

#[tokio::test]
async fn a_side_chat_takes_the_preset_its_hook_names() {
    assert_eq!(
        side_chat_mode(SideChatMode::Preset("default".into())).await,
        "default"
    );
}

/// The mode a side chat ran in, from a source left in `bypassPermissions`.
async fn side_chat_mode(mode: SideChatMode) -> String {
    let dir = tempfile::tempdir().unwrap();
    let stub = ConfigOptionsStub::new().declaring_modes(&AGENT_MODES);
    let mut hook = side_chat("Is this done?", SideChatContext::None);
    hook.side_chat.as_mut().expect("a side chat").mode = mode;
    let (state, _events) = harness_hooked(
        dir.path().join("sessions"),
        vec![(
            "claude".to_string(),
            session_options_stub_runner("acp", stub.clone()),
        )],
        vec![hook],
    );
    let (session_id, _token) = started(&state).await;
    handle_request(
        ClientRequest::SetConfigOption(
            uniji_protocol::session_options::SetSessionConfigOptionRequest::new(
                session_id.clone(),
                "mode",
                uniji_protocol::session_options::SessionConfigOptionValue::from(
                    "bypassPermissions",
                ),
            ),
        ),
        &state,
    )
    .await
    .expect("the source takes the mode");

    prompt(&state, &session_id, "work").await;

    tokio::time::timeout(SOON, async {
        while stub.turns().len() < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the side chat ran a turn");
    let (_, options) = &stub.turns()[1];
    let mode = options
        .iter()
        .find(|option| option.id.to_string() == "mode")
        .expect("a mode option");
    let mode = serde_json::to_value(mode).expect("encodes");
    side_chats_gone(&state, &session_id).await;
    mode["currentValue"]
        .as_str()
        .unwrap_or_default()
        .to_string()
}

#[tokio::test]
async fn a_side_chat_on_an_agent_with_no_read_only_preset_fails_unless_named_a_mode() {
    let dir = tempfile::tempdir().unwrap();
    let mut unnamed = side_chat("Is this done?", SideChatContext::Tail);
    unnamed.side_chat.as_mut().expect("a side chat").mode = SideChatMode::default();
    let (state, mut events) = harness_hooked(
        dir.path().join("sessions"),
        vec![(
            "claude".to_string(),
            forking_stub_runner("acp", cut_reader(), ForkLog::new()),
        )],
        vec![unnamed],
    );
    let (session_id, _token) = started(&state).await;

    prompt(&state, &session_id, "work").await;

    let said = notice(&mut events).await.description.unwrap_or_default();
    assert!(said.contains("no read-only preset"), "{said}");
    side_chats_gone(&state, &session_id).await;
}

#[tokio::test]
async fn a_side_chats_permission_ask_is_cancelled_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let asked = PermissionLog::new();
    let mut asking = side_chat("Is this done?", SideChatContext::None);
    asking.timeout = Some(60);
    asking.side_chat.as_mut().expect("a side chat").agent = Some("asking".to_string());
    let gate = Gate::closed();
    gate.open();
    let (state, mut events) = harness_hooked(
        dir.path().join("sessions"),
        vec![
            (
                "claude".to_string(),
                cancellable_stub_runner("acp", Some(gate), CancelLog::new()),
            ),
            (
                "asking".to_string(),
                asking_stub_runner("ask", asked.clone(), StubProposal::default()),
            ),
        ],
        vec![asking],
    );
    let (session_id, _token) = started(&state).await;

    prompt(&state, &session_id, "work").await;

    let said = notice(&mut events).await.description.unwrap_or_default();
    assert!(!said.contains("did not finish"), "{said}");
    side_chats_gone(&state, &session_id).await;
    tokio::time::timeout(SOON, async {
        while asked.outcomes().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the agent heard back");
    assert_eq!(
        asked.outcomes(),
        [agent_client_protocol::v1::schema::RequestPermissionOutcome::Cancelled]
    );
}
