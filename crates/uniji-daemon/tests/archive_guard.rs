//! `PreArchive` as the daemon runs it, for a swipe and for the archive tool.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use crate::support::{archived, command_hook, started};
use agent_client_protocol::v1::schema::ContentBlock;
use serde_json::Value;
use uniji_config::{Hook, HookEvent, OnFailure};
use uniji_daemon::ipc::{handle_daemon_request, handle_request};
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{Gate, PromptLog, harness_hooked, prompt_stub_runner};
use uniji_protocol::RpcError;
use uniji_protocol::archive::{forced_archive, is_archive_checking};
use uniji_protocol::daemon::{
    ArchiveSelfOutcome, ArchiveSelfRequest, ArchiveSelfResponse, DaemonRequest, NeedsUserRequest,
};
use uniji_protocol::event::Event;
use uniji_protocol::prompt::{PromptRequest, PromptRequestExt};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{
    ArchiveSessionRequest, DisarmArchiveRequest, DismissAttentionRequest, PendingArchive,
};

const SOON: Duration = Duration::from_secs(5);

fn guard(script: &str) -> Hook {
    command_hook(HookEvent::PreArchive, script)
}

struct Daemon {
    state: Arc<SharedState>,
    prompts: PromptLog,
    _dir: tempfile::TempDir,
}

fn daemon(hooks: Vec<Hook>) -> Daemon {
    let dir = tempfile::tempdir().unwrap();
    let gate = Gate::closed();
    gate.open();
    let prompts = PromptLog::new();
    let (state, _events) = harness_hooked(
        dir.path().join("sessions"),
        vec![(
            "claude".to_string(),
            prompt_stub_runner("acp", Some(gate.clone()), prompts.clone()),
        )],
        hooks,
    );
    Daemon {
        state,
        prompts,
        _dir: dir,
    }
}

async fn swipe(
    state: &Arc<SharedState>,
    session_id: &str,
    forced: bool,
) -> Result<Value, RpcError> {
    let request = ArchiveSessionRequest::new(session_id.to_string());
    let request = if forced {
        forced_archive(request)
    } else {
        request
    };
    handle_request(ClientRequest::Archive(request), state).await
}

async fn tool(
    state: &Arc<SharedState>,
    token: &str,
    other: Option<&str>,
    note: Option<&str>,
    force: bool,
) -> Result<ArchiveSelfResponse, RpcError> {
    let answered = handle_daemon_request(
        DaemonRequest::ArchiveSelf(ArchiveSelfRequest {
            token: token.to_string(),
            session_id: other.map(str::to_string),
            note: note.map(str::to_string),
            force: force.then_some(true),
        }),
        state,
    )
    .await?;
    Ok(serde_json::from_value(answered).expect("decodes"))
}

async fn until_archived(state: &Arc<SharedState>, session_id: &str) {
    tokio::time::timeout(SOON, async {
        while !archived(state, session_id).await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the session archives");
}

async fn until_prompted(seen: &PromptLog) {
    tokio::time::timeout(SOON, async {
        while seen.prompts().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the turn started");
}

fn held(refused: &RpcError) -> (String, Option<String>) {
    assert_eq!(refused.reason(), Some("archiveHeld"), "{refused:?}");
    let data = refused.data.as_ref().expect("data");
    (
        data["detail"].as_str().expect("a detail").to_string(),
        data["hook"].as_str().map(str::to_string),
    )
}

fn text(block: &ContentBlock) -> &str {
    match block {
        ContentBlock::Text(text) => &text.text,
        other => panic!("not text: {other:?}"),
    }
}

#[tokio::test]
async fn no_guard_leaves_a_swipe_as_it_was() {
    let daemon = daemon(Vec::new());
    let (session_id, _token) = started(&daemon.state).await;

    swipe(&daemon.state, &session_id, false)
        .await
        .expect("archives");

    assert!(archived(&daemon.state, &session_id).await);
}

#[tokio::test]
async fn an_allowing_guard_lets_a_swipe_archive() {
    for script in ["true", r#"echo '{"decision":"allow"}'"#] {
        let daemon = daemon(vec![guard(script)]);
        let (session_id, _token) = started(&daemon.state).await;

        swipe(&daemon.state, &session_id, false)
            .await
            .expect("archives");

        assert!(archived(&daemon.state, &session_id).await, "{script}");
    }
}

#[tokio::test]
async fn a_denying_guard_holds_the_archive_with_its_reason() {
    for script in [
        r#"echo '{"decision":"deny","reason":"PR 214 waits"}'"#,
        "echo 'PR 214 waits' >&2; exit 2",
    ] {
        let daemon = daemon(vec![guard(script)]);
        let (session_id, _token) = started(&daemon.state).await;

        let refused = swipe(&daemon.state, &session_id, false)
            .await
            .expect_err("held");

        let (detail, hook) = held(&refused);
        assert_eq!(detail, "PR 214 waits", "{script}");
        assert!(hook.is_some_and(|hook| hook.contains("PR 214")), "{script}");
        assert!(!archived(&daemon.state, &session_id).await);
    }
}

#[tokio::test]
async fn a_crash_a_timeout_and_bad_output_each_deny_naming_the_hook() {
    for (script, timeout, said) in [
        ("exit 1", None, "exited with 1"),
        ("sleep 5", Some(1), "did not finish"),
        ("echo not json", None, "cannot read"),
        (r#"echo '{"decision":"continue"}'"#, None, "cannot read"),
        (r#"echo '{"updatedInput":{}}'"#, None, "cannot read"),
        (r#"echo '{"decision":true}'"#, None, "cannot read"),
    ] {
        let mut failing = guard(script);
        failing.timeout = timeout;
        let command = failing.command.clone().unwrap_or_default();
        let daemon = daemon(vec![failing]);
        let (session_id, _token) = started(&daemon.state).await;

        let refused = swipe(&daemon.state, &session_id, false)
            .await
            .expect_err("held");

        let (detail, hook) = held(&refused);
        assert!(
            detail.contains(&command) && detail.contains(said),
            "{detail}"
        );
        assert_eq!(hook.as_deref(), Some(command.as_str()));
        assert!(!archived(&daemon.state, &session_id).await, "{script}");
    }
}

#[tokio::test]
async fn on_failure_allow_lets_a_failing_guard_through() {
    let mut failing = guard("exit 1");
    failing.on_failure = Some(OnFailure::Allow);
    let daemon = daemon(vec![failing]);
    let (session_id, _token) = started(&daemon.state).await;

    swipe(&daemon.state, &session_id, false)
        .await
        .expect("archives");

    assert!(archived(&daemon.state, &session_id).await);
}

const ASKS_PR: &str = r#"echo '{"decision":"continue","reason":"Check the PR."}'"#;
const ASKS_SPARKS: &str = r#"echo '{"decision":"continue","reason":"Check the sparks."}'"#;
const HOLDS_PR: &str = "echo 'PR 214 waits' >&2; exit 2";
const HOLDS_SPARKS: &str = r#"echo '{"decision":"deny","reason":"two sparks wait"}'"#;

/// How a refusal names the hook that runs `script`.
fn named(script: &str) -> String {
    guard(script).command.unwrap()
}

async fn held_by(scripts: &[&str]) -> (String, Option<String>) {
    let daemon = daemon(scripts.iter().map(|script| guard(script)).collect());
    let (session_id, _token) = started(&daemon.state).await;
    let refused = swipe(&daemon.state, &session_id, false)
        .await
        .expect_err("held");
    assert!(!archived(&daemon.state, &session_id).await);
    assert!(daemon.prompts.prompts().is_empty(), "a turn was spent");
    held(&refused)
}

#[tokio::test]
async fn two_refusals_are_both_told_with_their_hooks() {
    let (detail, hook) = held_by(&[HOLDS_PR, "true", HOLDS_SPARKS]).await;

    assert_eq!(
        detail,
        format!(
            "`{}`: PR 214 waits\n\n`{}`: two sparks wait",
            named(HOLDS_PR),
            named(HOLDS_SPARKS)
        )
    );
    assert_eq!(hook, Some(named(HOLDS_PR)));
}

#[tokio::test]
async fn a_refusal_carries_what_the_other_guards_asked_to_check() {
    let pr = format!("`{}`: Check the PR.", named(ASKS_PR));
    let sparks = format!("`{}`: two sparks wait", named(HOLDS_SPARKS));

    let (asked_first, hook) = held_by(&[ASKS_PR, HOLDS_SPARKS]).await;
    assert_eq!(asked_first, format!("{pr}\n\n{sparks}"));
    assert_eq!(hook, Some(named(HOLDS_SPARKS)), "the one that refused");

    let (refused_first, hook) = held_by(&[HOLDS_SPARKS, ASKS_PR]).await;
    assert_eq!(refused_first, format!("{sparks}\n\n{pr}"));
    assert_eq!(hook, Some(named(HOLDS_SPARKS)));
}

#[tokio::test]
async fn a_failing_guard_beside_a_check_holds_the_archive_with_both() {
    let (detail, hook) = held_by(&["exit 1", ASKS_PR]).await;

    let (failure, check) = detail.split_once("\n\n").expect("two objections");
    assert!(
        failure.starts_with(&format!("`{}` ", named("exit 1")))
            && failure.contains("exited with 1"),
        "{failure}"
    );
    assert_eq!(check, format!("`{}`: Check the PR.", named(ASKS_PR)));
    assert_eq!(hook, Some(named("exit 1")));
}

#[tokio::test]
async fn a_failure_let_through_beside_a_check_leaves_the_check_alone() {
    let mut failing = guard("exit 1");
    failing.on_failure = Some(OnFailure::Allow);
    let daemon = daemon(vec![failing, guard(ASKS_PR)]);
    let (_session_id, token) = started(&daemon.state).await;

    let answered = tool(&daemon.state, &token, None, None, false)
        .await
        .expect("answered");

    assert_eq!(answered.prompt.as_deref(), Some("Check the PR."));
}

#[tokio::test]
async fn two_checks_reach_the_agent_as_one_message_in_the_hooks_order() {
    let slow = format!("sleep 0.3; {ASKS_PR}");
    let daemon = daemon(vec![guard(&slow), guard("true"), guard(ASKS_SPARKS)]);
    let (session_id, _token) = started(&daemon.state).await;
    let (_caller, token) = started(&daemon.state).await;
    let both = "Check the PR.\n\nCheck the sparks.";

    let called = tool(&daemon.state, &token, None, None, false)
        .await
        .expect("answered");
    swipe(&daemon.state, &session_id, false)
        .await
        .expect("answered");
    until_prompted(&daemon.prompts).await;

    assert_eq!(called.outcome, ArchiveSelfOutcome::Checking);
    assert_eq!(called.prompt.as_deref(), Some(both));
    let prompts = daemon.prompts.prompts();
    assert_eq!(prompts.len(), 1, "one turn for both");
    let sent = text(&prompts[0][0]);
    assert_eq!(sent.matches(both).count(), 1, "{sent}");
    assert_eq!(sent.matches("Check the").count(), 2, "{sent}");
}

#[tokio::test]
async fn slow_guards_hold_a_swipe_for_the_slowest_and_each_is_told() {
    let hung = |name: &str| {
        let mut hung = guard(&format!("sleep 60 # {name}"));
        hung.timeout = Some(2);
        hung
    };
    let daemon = daemon(vec![hung("one"), hung("two"), hung("three")]);
    let (session_id, _token) = started(&daemon.state).await;

    let sum = Duration::from_secs(6);
    let refused = tokio::time::timeout(sum, swipe(&daemon.state, &session_id, false))
        .await
        .expect("the guards were waited for one after another")
        .expect_err("held");

    let (detail, _hook) = held(&refused);
    let told: Vec<&str> = detail.split("\n\n").collect();
    assert_eq!(told.len(), 3, "{detail}");
    for (objection, name) in told.iter().zip(["one", "two", "three"]) {
        assert!(
            objection.contains(&format!("# {name}")) && objection.contains("did not finish"),
            "{objection}"
        );
    }
}

#[tokio::test]
async fn force_skips_every_guard() {
    let dir = tempfile::tempdir().unwrap();
    let ran = dir.path().join("ran");
    let marking = format!("touch {}", shell_words::quote(ran.to_str().unwrap()));
    let daemon = daemon(vec![guard("echo no >&2; exit 2"), guard(&marking)]);
    let (_caller, token) = started(&daemon.state).await;
    let (session_id, _) = started(&daemon.state).await;
    let (other, _) = started(&daemon.state).await;

    swipe(&daemon.state, &session_id, true)
        .await
        .expect("archives");
    let answered = tool(&daemon.state, &token, Some(&other), None, true)
        .await
        .expect("archives");

    assert!(archived(&daemon.state, &session_id).await);
    assert_eq!(answered.outcome, ArchiveSelfOutcome::Archived);
    assert!(archived(&daemon.state, &other).await);
    assert!(!ran.exists(), "a guard still ran");
}

#[tokio::test]
async fn a_prompt_answer_asks_the_sessions_agent_to_check_on_a_swipe() {
    let daemon = daemon(vec![guard(
        r#"echo '{"decision":"continue","reason":"Check nothing waits on the person."}'"#,
    )]);
    let (session_id, _token) = started(&daemon.state).await;

    let answered = swipe(&daemon.state, &session_id, false)
        .await
        .expect("answered");

    let response = serde_json::from_value(answered).expect("decodes");
    assert!(is_archive_checking(&response));
    assert!(!archived(&daemon.state, &session_id).await);
    tokio::time::timeout(SOON, async {
        while daemon.prompts.prompts().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the agent was prompted");
    let prompts = daemon.prompts.prompts();
    let sent = text(&prompts[0][0]);
    assert!(
        sent.contains("Check nothing waits on the person."),
        "{sent}"
    );
    assert!(sent.contains("archive_session"), "{sent}");
    assert_eq!(
        crate::support::sent_by_hooks(&daemon.state, &session_id).await,
        [(
            "Archive check".to_string(),
            "Check nothing waits on the person.".to_string()
        )]
    );
}

#[tokio::test]
async fn a_guards_check_is_no_person_writing_so_a_dismissal_holds() {
    let daemon = daemon(vec![guard(
        r#"echo '{"decision":"continue","reason":"Check nothing waits on the person."}'"#,
    )]);
    let (session_id, token) = started(&daemon.state).await;
    let ask = || {
        let request = DaemonRequest::NeedsUser(NeedsUserRequest {
            token: token.clone(),
            reason: "Merge it".to_string(),
            details: None,
        });
        handle_daemon_request(request, &daemon.state)
    };
    ask().await.expect("declares");
    handle_request(
        ClientRequest::DismissAttention(DismissAttentionRequest {
            session_id: session_id.clone(),
            reason: "Merge it".to_string(),
        }),
        &daemon.state,
    )
    .await
    .expect("dismisses");

    swipe(&daemon.state, &session_id, false)
        .await
        .expect("answered");
    until_prompted(&daemon.prompts).await;

    assert_eq!(
        ask().await.expect("answers"),
        serde_json::json!({"dismissed": true})
    );
}

#[tokio::test]
async fn a_prompt_answer_goes_back_to_the_agent_calling_the_tool() {
    let daemon = daemon(vec![guard(
        r#"echo '{"decision":"continue","reason":"Check the PR."}'"#,
    )]);
    let (session_id, token) = started(&daemon.state).await;
    let (other, _) = started(&daemon.state).await;

    let own = tool(&daemon.state, &token, None, None, false)
        .await
        .expect("answered");
    let another = tool(&daemon.state, &token, Some(&other), None, false)
        .await
        .expect("answered");

    for answered in [own, another] {
        assert_eq!(answered.outcome, ArchiveSelfOutcome::Checking);
        assert_eq!(answered.prompt.as_deref(), Some("Check the PR."));
    }
    assert!(!archived(&daemon.state, &session_id).await);
    assert!(!archived(&daemon.state, &other).await);
    assert!(daemon.prompts.prompts().is_empty(), "a turn was spent");
}

#[tokio::test]
async fn a_guard_reads_who_asked_and_what_the_agent_checked() {
    let dir = tempfile::tempdir().unwrap();
    let seen = dir.path().join("seen.jsonl");
    let daemon = daemon(vec![guard(&format!(
        "cat >> {}; echo >> {}",
        shell_words::quote(seen.to_str().unwrap()),
        shell_words::quote(seen.to_str().unwrap())
    ))]);
    let (caller, token) = started(&daemon.state).await;
    let (other, _) = started(&daemon.state).await;
    let (swiped, _) = started(&daemon.state).await;

    swipe(&daemon.state, &swiped, false)
        .await
        .expect("archives");
    tool(
        &daemon.state,
        &token,
        Some(&other),
        Some("PR merged"),
        false,
    )
    .await
    .expect("archives");
    tool(&daemon.state, &token, None, None, false)
        .await
        .expect("archives");

    let reads: Vec<Value> = std::fs::read_to_string(&seen)
        .unwrap()
        .lines()
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_str(line).expect("a JSON object"))
        .collect();
    assert_eq!(reads.len(), 3);
    assert_eq!(reads[0]["hook_event_name"], "PreArchive");
    assert_eq!(reads[0]["origin"], "client");
    assert_eq!(reads[0]["session_id"], swiped.as_str());
    assert_eq!(reads[0]["running"], false);
    assert_eq!(reads[0]["background_tasks"], 0);
    assert_eq!(reads[0]["agent"], "claude");
    assert!(reads[0].get("caller").is_none() && reads[0].get("note").is_none());
    assert_eq!(reads[1]["origin"], "agent");
    assert_eq!(reads[1]["session_id"], other.as_str());
    assert_eq!(reads[1]["caller"], caller.as_str());
    assert_eq!(reads[1]["note"], "PR merged");
    assert_eq!(reads[2]["origin"], "tool");
    assert_eq!(reads[2]["session_id"], caller.as_str());
    let path = Path::new(reads[2]["transcript_path"].as_str().expect("a path"));
    assert_eq!(path.extension().and_then(|ext| ext.to_str()), Some("jsonl"));
}

#[tokio::test]
async fn a_guarded_swipe_during_a_turn_arms_and_the_turns_end_archives() {
    let dir = tempfile::tempdir().unwrap();
    let gate = Gate::closed();
    let seen = PromptLog::new();
    let (state, _events) = harness_hooked(
        dir.path().join("sessions"),
        vec![(
            "claude".to_string(),
            prompt_stub_runner("acp", Some(gate.clone()), seen.clone()),
        )],
        vec![guard("true")],
    );
    let (session_id, _token) = started(&state).await;
    let running = {
        let (state, session_id) = (state.clone(), session_id.clone());
        tokio::spawn(async move {
            handle_request(
                ClientRequest::Prompt(PromptRequest::text(session_id, "work".to_string())),
                &state,
            )
            .await
        })
    };
    until_prompted(&seen).await;

    swipe(&state, &session_id, false).await.expect("accepted");

    assert!(
        !archived(&state, &session_id).await,
        "the turn was cancelled"
    );
    assert!(state.sessions.lock().await[&session_id].is_archive_armed());
    gate.open();
    until_archived(&state, &session_id).await;
    running
        .await
        .expect("joins")
        .expect("the turn ran to its end");
}

#[tokio::test]
async fn an_unguarded_swipe_during_a_turn_still_cancels_and_archives() {
    let dir = tempfile::tempdir().unwrap();
    let gate = Gate::closed();
    let seen = PromptLog::new();
    let (state, _events) = harness_hooked(
        dir.path().join("sessions"),
        vec![(
            "claude".to_string(),
            prompt_stub_runner("acp", Some(gate.clone()), seen.clone()),
        )],
        Vec::new(),
    );
    let (session_id, _token) = started(&state).await;
    let (prompting, id) = (state.clone(), session_id.clone());
    tokio::spawn(async move {
        let _ = handle_request(
            ClientRequest::Prompt(PromptRequest::text(id, "work".to_string())),
            &prompting,
        )
        .await;
    });
    until_prompted(&seen).await;

    swipe(&state, &session_id, false).await.expect("archives");

    assert!(archived(&state, &session_id).await);
    gate.open();
}

/// A guard that lets an archive through once it is told what was checked.
const UNTIL_NOTED: &str =
    r#"grep -q '"note"' || echo '{"decision":"continue","reason":"Check the PR."}'"#;

struct Guarded {
    state: Arc<SharedState>,
    events: tokio::sync::broadcast::Receiver<uniji_daemon::sequence::SequencedEvent>,
    prompts: PromptLog,
    gate: Gate,
    _dir: tempfile::TempDir,
}

/// A daemon whose agent holds each turn until the gate opens.
fn guarded(script: &str) -> Guarded {
    holding_turns(vec![guard(script)])
}

fn holding_turns(hooks: Vec<Hook>) -> Guarded {
    let dir = tempfile::tempdir().unwrap();
    let (gate, prompts) = (Gate::closed(), PromptLog::new());
    let runner = prompt_stub_runner("acp", Some(gate.clone()), prompts.clone());
    let (state, events) = harness_hooked(
        dir.path().join("sessions"),
        vec![("claude".to_string(), runner)],
        hooks,
    );
    Guarded {
        state,
        events,
        prompts,
        gate,
        _dir: dir,
    }
}

async fn pending(state: &Arc<SharedState>, session_id: &str) -> Option<PendingArchive> {
    state.sessions.lock().await[session_id]
        .pending_archive
        .clone()
}

async fn until_nothing_pends(state: &Arc<SharedState>, session_id: &str) {
    tokio::time::timeout(SOON, async {
        while pending(state, session_id).await.is_some() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the check ends");
}

#[tokio::test]
async fn a_check_shows_on_the_row_until_the_agent_arms_and_the_turn_archives() {
    let daemon = guarded(UNTIL_NOTED);
    let (session_id, token) = started(&daemon.state).await;

    swipe(&daemon.state, &session_id, false)
        .await
        .expect("answered");
    until_prompted(&daemon.prompts).await;
    assert_eq!(
        pending(&daemon.state, &session_id).await,
        Some(PendingArchive::Checking)
    );

    let answered = tool(&daemon.state, &token, None, Some("PR merged"), false)
        .await
        .expect("arms");
    assert_eq!(answered.outcome, ArchiveSelfOutcome::Armed);
    assert_eq!(
        pending(&daemon.state, &session_id).await,
        Some(PendingArchive::Armed)
    );

    daemon.gate.open();
    until_archived(&daemon.state, &session_id).await;
    assert_eq!(pending(&daemon.state, &session_id).await, None);
}

#[tokio::test]
async fn a_swipe_repeated_during_a_check_sends_no_second_one_and_the_session_archives() {
    let daemon = guarded(UNTIL_NOTED);
    let (session_id, token) = started(&daemon.state).await;
    swipe(&daemon.state, &session_id, false)
        .await
        .expect("answered");
    until_prompted(&daemon.prompts).await;

    let repeated = swipe(&daemon.state, &session_id, false)
        .await
        .expect("answered");

    let response = serde_json::from_value(repeated).expect("decodes");
    assert!(is_archive_checking(&response));
    tool(&daemon.state, &token, None, Some("PR merged"), false)
        .await
        .expect("arms");
    daemon.gate.open();
    until_archived(&daemon.state, &session_id).await;
    assert_eq!(daemon.prompts.prompts().len(), 1);
}

#[tokio::test]
async fn a_swipe_on_an_armed_session_leaves_it_armed() {
    let daemon = guarded(UNTIL_NOTED);
    let (session_id, token) = started(&daemon.state).await;
    swipe(&daemon.state, &session_id, false)
        .await
        .expect("answered");
    until_prompted(&daemon.prompts).await;
    tool(&daemon.state, &token, None, Some("PR merged"), false)
        .await
        .expect("arms");

    let repeated = swipe(&daemon.state, &session_id, false)
        .await
        .expect("answered");

    let response = serde_json::from_value(repeated).expect("decodes");
    assert!(is_archive_checking(&response));
    assert_eq!(
        pending(&daemon.state, &session_id).await,
        Some(PendingArchive::Armed)
    );
    daemon.gate.open();
    until_archived(&daemon.state, &session_id).await;
    assert_eq!(daemon.prompts.prompts().len(), 1);
}

#[tokio::test]
async fn a_check_that_archives_nothing_leaves_the_row_with_its_turn() {
    let daemon = guarded(UNTIL_NOTED);
    let (session_id, _token) = started(&daemon.state).await;
    swipe(&daemon.state, &session_id, false)
        .await
        .expect("answered");
    until_prompted(&daemon.prompts).await;

    let keep = DisarmArchiveRequest {
        session_id: session_id.clone(),
    };
    handle_request(ClientRequest::DisarmArchive(keep), &daemon.state)
        .await
        .expect("answers");
    assert_eq!(
        pending(&daemon.state, &session_id).await,
        Some(PendingArchive::Checking),
        "only an armed session is disarmed"
    );

    daemon.gate.open();
    until_nothing_pends(&daemon.state, &session_id).await;
    assert!(!archived(&daemon.state, &session_id).await);
}

/// A session whose check ended with it still open.
async fn left_open_by_its_check() -> (Guarded, String) {
    let daemon = guarded(UNTIL_NOTED);
    let (session_id, _token) = started(&daemon.state).await;
    swipe(&daemon.state, &session_id, false)
        .await
        .expect("answered");
    until_prompted(&daemon.prompts).await;
    daemon.gate.open();
    until_nothing_pends(&daemon.state, &session_id).await;
    (daemon, session_id)
}

#[tokio::test]
async fn a_swipe_after_a_check_left_the_session_open_is_held_and_can_be_forced() {
    let (daemon, session_id) = left_open_by_its_check().await;

    let refused = swipe(&daemon.state, &session_id, false)
        .await
        .expect_err("held");

    let (detail, hook) = held(&refused);
    assert!(detail.contains("already asked to check"), "{detail}");
    assert_eq!(hook, None);
    assert_eq!(daemon.prompts.prompts().len(), 1, "no second check");
    assert!(!archived(&daemon.state, &session_id).await);

    swipe(&daemon.state, &session_id, true)
        .await
        .expect("archives");
    assert!(archived(&daemon.state, &session_id).await);
}

#[tokio::test]
async fn a_message_after_a_check_has_the_next_swipe_check_again() {
    let (daemon, session_id) = left_open_by_its_check().await;
    let request = PromptRequest::text(session_id.clone(), "one more thing".to_string());
    handle_request(ClientRequest::Prompt(request), &daemon.state)
        .await
        .expect("accepted");

    let answered = swipe(&daemon.state, &session_id, false)
        .await
        .expect("answered");

    let response = serde_json::from_value(answered).expect("decodes");
    assert!(is_archive_checking(&response));
}

#[tokio::test]
async fn a_forced_swipe_during_a_check_archives_at_once() {
    let daemon = guarded(UNTIL_NOTED);
    let (session_id, _token) = started(&daemon.state).await;
    swipe(&daemon.state, &session_id, false)
        .await
        .expect("answered");
    until_prompted(&daemon.prompts).await;

    tokio::time::timeout(SOON, swipe(&daemon.state, &session_id, true))
        .await
        .expect("answers without the turn ending")
        .expect("archives");

    assert!(archived(&daemon.state, &session_id).await);
    assert_eq!(pending(&daemon.state, &session_id).await, None);
}

#[tokio::test]
async fn an_agent_told_to_check_first_shows_it_on_its_own_row_alone() {
    let daemon = guarded(UNTIL_NOTED);
    let (session_id, token) = started(&daemon.state).await;
    let (other, _) = started(&daemon.state).await;
    let (prompting, id) = (daemon.state.clone(), session_id.clone());
    tokio::spawn(async move {
        let request = PromptRequest::text(id, "work".to_string());
        let _ = handle_request(ClientRequest::Prompt(request), &prompting).await;
    });
    until_prompted(&daemon.prompts).await;

    tool(&daemon.state, &token, Some(&other), None, false)
        .await
        .expect("answered");
    assert_eq!(pending(&daemon.state, &session_id).await, None);
    assert_eq!(pending(&daemon.state, &other).await, None);

    tool(&daemon.state, &token, None, None, false)
        .await
        .expect("answered");
    assert_eq!(
        pending(&daemon.state, &session_id).await,
        Some(PendingArchive::Checking)
    );
    daemon.gate.open();
    until_nothing_pends(&daemon.state, &session_id).await;
}

#[tokio::test]
async fn a_check_queued_behind_a_turn_outlives_that_turns_end() {
    let mut daemon = guarded(UNTIL_NOTED);
    let (session_id, _token) = started(&daemon.state).await;
    let (prompting, id) = (daemon.state.clone(), session_id.clone());
    tokio::spawn(async move {
        let request = PromptRequest::text(id, "work".to_string());
        let _ = handle_request(ClientRequest::Prompt(request), &prompting).await;
    });
    until_prompted(&daemon.prompts).await;
    swipe(&daemon.state, &session_id, false)
        .await
        .expect("answered");
    while daemon.events.try_recv().is_ok() {}

    daemon.gate.open();

    let mut between = Vec::new();
    let mut ended = 0;
    tokio::time::timeout(SOON, async {
        while ended < 2 {
            let sent = daemon.events.recv().await.expect("publishing").event;
            if sent.turn_end().is_some() {
                ended += 1;
            } else if let Event::SessionChanged(changed) = sent
                && ended == 1
            {
                between.push(changed.session.uniji.pending_archive);
            }
        }
    })
    .await
    .expect("both turns end");
    assert!(!between.is_empty(), "the first turn's end published no row");
    assert!(
        between
            .iter()
            .all(|pending| *pending == Some(PendingArchive::Checking)),
        "{between:?}"
    );
    until_nothing_pends(&daemon.state, &session_id).await;
}

/// A `UserPromptSubmit` hook that holds a prompt saying `later` until `go` is written in `dir`,
/// then exits with `code`.
fn holding(dir: &Path, code: u8) -> Hook {
    held_when("grep -q later || exit 0; ", dir, code)
}

fn held_when(condition: &str, dir: &Path, code: u8) -> Hook {
    let (asked, go) = (dir.join("asked"), dir.join("go"));
    let quoted = |path: &Path| shell_words::quote(path.to_str().unwrap()).into_owned();
    let script = format!(
        "{condition}touch {}; while [ ! -e {} ]; do sleep 0.02; done; exit {code}",
        quoted(&asked),
        quoted(&go),
    );
    Hook {
        event: HookEvent::UserPromptSubmit,
        ..guard(&script)
    }
}

async fn until_asked(dir: &Path) {
    let asked = dir.join("asked");
    tokio::time::timeout(SOON, async {
        while !asked.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the hook runs");
}

struct Held {
    state: Arc<SharedState>,
    session_id: String,
    later: tokio::task::JoinHandle<Result<Value, RpcError>>,
    dir: tempfile::TempDir,
}

impl Held {
    fn release(&self) {
        std::fs::write(self.dir.path().join("go"), "").expect("writes");
    }
}

/// An armed session whose turn has ended while a second prompt waits on its hook, with the
/// archive waiting behind it.
async fn a_turn_ended_under_a_held_prompt(code: u8) -> Held {
    let dir = tempfile::tempdir().unwrap();
    let (gate, seen) = (Gate::closed(), PromptLog::new());
    let (state, _events) = harness_hooked(
        dir.path().join("sessions"),
        vec![(
            "claude".to_string(),
            prompt_stub_runner("acp", Some(gate.clone()), seen.clone()),
        )],
        vec![holding(dir.path(), code)],
    );
    let (session_id, token) = started(&state).await;
    let prompt = |text: &str| {
        let request = PromptRequest::text(session_id.clone(), text.to_string());
        let state = state.clone();
        tokio::spawn(async move { handle_request(ClientRequest::Prompt(request), &state).await })
    };
    prompt("work");
    until_prompted(&seen).await;
    let answered = tool(&state, &token, None, None, false).await.expect("arms");
    assert_eq!(answered.outcome, ArchiveSelfOutcome::Armed);
    let later = prompt("later");
    until_asked(dir.path()).await;

    gate.open();
    tokio::time::timeout(SOON, async {
        while state.hooks.lined_up(&session_id) < 2 {
            assert!(
                !archived(&state, &session_id).await,
                "archived under a prompt waiting on its hook"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the archive waits behind the prompt");
    Held {
        state,
        session_id,
        later,
        dir,
    }
}

#[tokio::test]
async fn a_prompt_held_by_its_hook_across_the_turns_end_keeps_the_session() {
    let held = a_turn_ended_under_a_held_prompt(0).await;

    held.release();
    held.later.await.expect("joins").expect("accepted");
    assert_eq!(pending(&held.state, &held.session_id).await, None);
    tokio::time::timeout(SOON, async {
        while held.state.hooks.lined_up(&held.session_id) > 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the archive settles");
    assert!(!archived(&held.state, &held.session_id).await);
}

#[tokio::test]
async fn a_prompt_its_hook_denies_after_the_turns_end_lets_the_archive_fire() {
    let held = a_turn_ended_under_a_held_prompt(2).await;
    assert_eq!(
        pending(&held.state, &held.session_id).await,
        Some(PendingArchive::Armed)
    );

    held.release();
    let refused = held.later.await.expect("joins").expect_err("denied");
    assert_eq!(refused.reason(), Some("promptDenied"));
    until_archived(&held.state, &held.session_id).await;
}

/// A daemon with one idle session, whose first prompt waits on a hook that exits with `code`.
struct HeldIdle {
    daemon: Guarded,
    session_id: String,
    token: String,
    later: tokio::task::JoinHandle<Result<Value, RpcError>>,
    dir: tempfile::TempDir,
}

impl HeldIdle {
    fn release(&self) {
        std::fs::write(self.dir.path().join("go"), "").expect("writes");
    }

    async fn until_an_archive_waits(&self) {
        let (state, session_id) = (&self.daemon.state, &self.session_id);
        tokio::time::timeout(SOON, async {
            while state.hooks.lined_up(session_id) < 2 {
                assert!(
                    !archived(state, session_id).await,
                    "archived under a prompt waiting on its hook"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the archive waits behind the prompt");
    }
}

async fn an_idle_session_under_a_held_prompt(
    code: u8,
    guards: Vec<Hook>,
    already_archived: bool,
) -> HeldIdle {
    let dir = tempfile::tempdir().unwrap();
    let hooks = std::iter::once(holding(dir.path(), code))
        .chain(guards)
        .collect();
    let daemon = holding_turns(hooks);
    let (session_id, token) = started(&daemon.state).await;
    if already_archived {
        swipe(&daemon.state, &session_id, true)
            .await
            .expect("archives");
    }
    let request = PromptRequest::text(session_id.clone(), "later".to_string());
    let state = daemon.state.clone();
    let later =
        tokio::spawn(async move { handle_request(ClientRequest::Prompt(request), &state).await });
    until_asked(dir.path()).await;
    HeldIdle {
        daemon,
        session_id,
        token,
        later,
        dir,
    }
}

async fn refused_and_still_archived(held: HeldIdle) {
    let state = &held.daemon.state;
    assert!(archived(state, &held.session_id).await);
    held.release();
    held.daemon.gate.open();
    let refused = held.later.await.expect("joins").expect_err("refused");
    assert!(refused.message.contains("is archived"), "{refused:?}");
    assert!(archived(state, &held.session_id).await, "reopened");
    let sent = held.daemon.prompts.prompts();
    assert!(sent.is_empty(), "{sent:?}");
}

#[tokio::test]
async fn an_unguarded_swipe_refuses_a_prompt_held_by_its_hook() {
    let held = an_idle_session_under_a_held_prompt(0, Vec::new(), false).await;
    swipe(&held.daemon.state, &held.session_id, false)
        .await
        .expect("archives");
    refused_and_still_archived(held).await;
}

#[tokio::test]
async fn an_agent_archiving_another_session_refuses_a_prompt_held_by_its_hook() {
    let held = an_idle_session_under_a_held_prompt(0, vec![guard("true")], false).await;
    let (_, caller) = started(&held.daemon.state).await;
    let other = Some(held.session_id.as_str());
    let answered = tool(&held.daemon.state, &caller, other, None, false)
        .await
        .expect("archives");
    assert_eq!(answered.outcome, ArchiveSelfOutcome::Archived);
    refused_and_still_archived(held).await;
}

#[tokio::test]
async fn a_guarded_swipe_waits_for_a_held_prompt_and_archives_at_its_turns_end() {
    let held = an_idle_session_under_a_held_prompt(0, vec![guard("true")], false).await;
    let swiping = {
        let (state, session_id) = (held.daemon.state.clone(), held.session_id.clone());
        tokio::spawn(async move { swipe(&state, &session_id, false).await })
    };
    held.until_an_archive_waits().await;

    held.release();
    let answered = swiping.await.expect("joins").expect("accepted");
    let answered = serde_json::from_value(answered).expect("decodes");
    assert!(is_archive_checking(&answered), "{answered:?}");
    assert_eq!(
        pending(&held.daemon.state, &held.session_id).await,
        Some(PendingArchive::Armed)
    );

    held.daemon.gate.open();
    held.later.await.expect("joins").expect("the turn ran");
    until_archived(&held.daemon.state, &held.session_id).await;
}

#[tokio::test]
async fn an_agent_archiving_its_own_session_waits_for_a_prompt_its_hook_denies() {
    let held = an_idle_session_under_a_held_prompt(2, Vec::new(), false).await;
    let calling = {
        let (state, token) = (held.daemon.state.clone(), held.token.clone());
        tokio::spawn(async move { tool(&state, &token, None, None, false).await })
    };
    held.until_an_archive_waits().await;

    held.release();
    let refused = held.later.await.expect("joins").expect_err("denied");
    assert_eq!(refused.reason(), Some("promptDenied"));
    let answered = calling.await.expect("joins").expect("archives");
    assert_eq!(answered.outcome, ArchiveSelfOutcome::Archived);
    assert!(archived(&held.daemon.state, &held.session_id).await);
}

#[tokio::test]
async fn a_prompt_sent_to_an_archived_session_reopens_it_once_its_hook_lets_it_through() {
    let held = an_idle_session_under_a_held_prompt(0, Vec::new(), true).await;
    held.release();
    held.daemon.gate.open();
    held.later.await.expect("joins").expect("accepted");
    assert!(!archived(&held.daemon.state, &held.session_id).await);
}

#[tokio::test]
async fn a_guarded_swipe_waits_for_no_start_hook_when_no_prompt_is_sent() {
    let dir = tempfile::tempdir().unwrap();
    let start = Hook {
        event: HookEvent::SessionStart,
        ..held_when("", dir.path(), 0)
    };
    let daemon = holding_turns(vec![start, guard("true")]);
    let (session_id, _token) = started(&daemon.state).await;
    until_asked(dir.path()).await;

    tokio::time::timeout(SOON, swipe(&daemon.state, &session_id, false))
        .await
        .expect("waited for the start hook")
        .expect("archives");

    assert!(archived(&daemon.state, &session_id).await);
    std::fs::write(dir.path().join("go"), "").expect("writes");
}
