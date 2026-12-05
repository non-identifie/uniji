//! The subprocess adapter path, driven end to end against a tape.
//!
//! Every other daemon test closes over an in-process stub, so `command_runner`
//! — shell-word splitting, the preflight, spawning over stdio — is exercised by
//! none of them. Here the adapter is a real child process: the tape player
//! `UNIJI_TAPE_PLAYER` names, playing a committed tape.
//!
//! The tests that spawn it are `#[ignore]`d so `just check` stays independent
//! of a tool outside this repo. With `UNIJI_TAPE_PLAYER` set, these run them,
//! and they fail rather than skip when the tool is absent:
//!
//! ```text
//! cargo test -p uniji-daemon --features testing --test command_runner_tape -- --ignored
//! cargo test -p uniji-cli --lib ephemeral_tape_tests -- --ignored
//! ```

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::Value;
use tokio::sync::broadcast::Receiver;
use uniji_daemon::acp::command_runner;
use uniji_daemon::adapter::AdapterRunner;
use uniji_daemon::ipc::handle_request;
use uniji_daemon::preflight::resolve_program;
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{TapePace, harness, tape_command, tape_runner};
use uniji_protocol::entry::{BodyPatch, EntryBody, TranscriptEntry};
use uniji_protocol::{
    event::Event,
    prompt::{PromptRequest, PromptRequestExt},
    request::ClientRequest,
    session::{NewSessionRequest, NewSessionResponse},
};

const SOON: Duration = Duration::from_secs(10);

fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/acp")
        .join(name)
}

fn require_player() -> String {
    let player =
        std::env::var("UNIJI_TAPE_PLAYER").expect("UNIJI_TAPE_PLAYER names the tape player");
    assert!(
        resolve_program(&player).is_some(),
        "the tape player {player} is not on PATH"
    );
    player
}

struct Turn {
    entries: Vec<TranscriptEntry>,
    notices: Vec<uniji_protocol::prompt::SessionNoticeNotification>,
    appends: usize,
    stop_reason: Option<String>,
}

async fn play_one_turn(runner: AdapterRunner) -> Turn {
    let (state, mut events) = harness(vec![("tape".to_string(), runner)]);
    let session_id = start_session(&state).await;
    handle_request(
        ClientRequest::Prompt(PromptRequest::text(session_id, "hello".to_string())),
        &state,
    )
    .await
    .expect("the prompt is accepted");
    tokio::time::timeout(SOON, collect_turn(&mut events))
        .await
        .expect("the turn ends")
}

async fn start_session(state: &Arc<SharedState>) -> uniji_protocol::session::SessionId {
    let created = handle_request(
        ClientRequest::NewSession(NewSessionRequest::default()),
        state,
    )
    .await
    .expect("the tape adapter starts");
    serde_json::from_value::<NewSessionResponse>(created)
        .expect("decodes")
        .session_id
        .to_string()
}

async fn collect_turn(events: &mut Receiver<SequencedEvent>) -> Turn {
    let mut turn = Turn {
        entries: Vec::new(),
        notices: Vec::new(),
        appends: 0,
        stop_reason: None,
    };
    loop {
        let event = events.recv().await.expect("the stream stays open").event;
        match event {
            Event::TranscriptEntry(params) => turn.entries.push(params.entry),
            Event::SessionNotice(params) => turn.notices.push(params),
            Event::TranscriptAppend(params) => {
                turn.appends += 1;
                let target = turn
                    .entries
                    .iter_mut()
                    .find(|entry| entry.id == params.entry_id)
                    .expect("an append names an entry already delivered");
                target
                    .body
                    .append(&params.target, &params.content)
                    .expect("the chunk grows its entry");
            }
            Event::SessionChanged(changed)
                if *changed.session.status() == uniji_protocol::session::SessionState::Lost =>
            {
                panic!("the adapter subprocess exited mid-turn")
            }
            Event::StateUpdate(params) if params.stop_reason.is_some() => {
                if let Some(error) = params.error {
                    panic!("the tape turn failed: {}", error.message);
                }
                turn.stop_reason = params.stop_reason;
                return turn;
            }
            _ => {}
        }
    }
}

fn agent_text(turn: &Turn) -> Vec<String> {
    turn.entries
        .iter()
        .filter(|entry| matches!(entry.body, EntryBody::AgentMessage(_)))
        .filter_map(|entry| entry.body.text())
        .collect()
}

#[tokio::test]
#[ignore = "needs the tape player UNIJI_TAPE_PLAYER names; run with --ignored"]
async fn a_tape_played_by_a_subprocess_adapter_arrives_as_entries() {
    let player = require_player();
    let tape = fixture("command-runner-turn.tape.jsonl");
    let command = format!(
        "{player} play {} --pace none --strict",
        shell_words::quote(tape.to_str().expect("the fixture path is UTF-8"))
    );

    let turn = play_one_turn(command_runner(
        command,
        std::path::PathBuf::from("/nonexistent/uniji.sock"),
        uniji_daemon::testing::tape_spawn(),
    ))
    .await;

    assert_eq!(turn.stop_reason.as_deref(), Some("end_turn"));
    assert_eq!(
        agent_text(&turn),
        ["from the tape"],
        "the recorded chunks fold into one agent message"
    );
}

#[tokio::test]
#[ignore = "needs the tape player UNIJI_TAPE_PLAYER names; run with --ignored"]
async fn a_recorded_turn_streams_at_its_scaled_cadence() {
    let player = require_player();
    let scale = 0.1;
    let pace = TapePace::Recorded {
        scale,
        cap_ms: None,
    };
    let started = Instant::now();

    let turn = play_one_turn(
        tape_runner(&fixture("streamed-turn.tape.jsonl"), pace, &player)
            .expect("the tape adapter builds"),
    )
    .await;

    assert_eq!(turn.stop_reason.as_deref(), Some("end_turn"));
    assert!(
        turn.appends >= 10,
        "the recorded chunks arrive one by one, not folded: {} appends",
        turn.appends
    );
    let text = agent_text(&turn).concat();
    assert!(text.contains("probe.txt"), "the recorded answer: {text:?}");
    // The tape's prompt-to-answer gaps sum to ~7.5s, and a sleep never ends early.
    assert!(
        started.elapsed() >= Duration::from_secs_f64(7.0 * scale),
        "played faster than the recording allows: {:?}",
        started.elapsed()
    );
}

fn recorded_prompt(tape: &Path) -> String {
    let raw = std::fs::read_to_string(tape).expect("the fixture is checked in");
    raw.lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).expect("a tape line is JSON"))
        .find(|line| line["method"] == "session/prompt")
        .and_then(|line| {
            line["payload"]["params"]["prompt"][0]["text"]
                .as_str()
                .map(str::to_owned)
        })
        .expect("the tape holds its prompt")
}

#[tokio::test]
#[ignore = "needs the tape player UNIJI_TAPE_PLAYER names; run with --ignored"]
async fn a_recorded_background_wake_closes_on_its_marker_not_the_quiet_window() {
    let player = require_player();
    let tape = fixture("background-wake.tape.jsonl");
    let pace = TapePace::Recorded {
        scale: 0.1,
        cap_ms: None,
    };
    let (state, mut events) = harness(vec![(
        "tape".to_string(),
        tape_runner(&tape, pace, &player).expect("the tape adapter builds"),
    )]);
    let session_id = start_session(&state).await;
    handle_request(
        ClientRequest::Prompt(PromptRequest::text(session_id, recorded_prompt(&tape))),
        &state,
    )
    .await
    .expect("the prompt is accepted");

    let prompted = tokio::time::timeout(SOON, collect_turn(&mut events))
        .await
        .expect("the prompted turn ends");
    assert_eq!(agent_text(&prompted), ["started"]);

    // SOON is a third of the daemon's 30s quiet window, so only the marker can end it in time.
    let woken = tokio::time::timeout(SOON, collect_turn(&mut events))
        .await
        .expect("the wake closes on its recorded usage_update");
    assert_eq!(woken.stop_reason.as_deref(), Some("end_turn"));
    assert_eq!(agent_text(&woken), ["finished"]);
}

/// `fast-mode-notice.tape.jsonl` is `streamed-turn`'s handshake with one `notice`
/// update spliced in, not a fresh recording; the notice's shape is
/// claude-agent-acp's (`noticeOrTranscriptUpdate`, `dist/session-notices.js`).
#[tokio::test]
#[ignore = "needs the tape player UNIJI_TAPE_PLAYER names; run with --ignored"]
async fn a_tapes_notice_is_relayed_and_adds_no_agent_message() {
    let player = require_player();
    let tape = fixture("fast-mode-notice.tape.jsonl");
    let turn = play_one_turn(
        tape_runner(&tape, TapePace::None, &player).expect("the tape adapter builds"),
    )
    .await;

    assert_eq!(turn.stop_reason.as_deref(), Some("end_turn"));
    let [notice] = turn.notices.as_slice() else {
        panic!("one notice is relayed: {:?}", turn.notices);
    };
    assert_eq!(
        notice.notice.severity,
        uniji_protocol::entry::v2::NoticeSeverity::Warning
    );
    assert_eq!(notice.notice.title, "Fast mode turned off");
    assert_eq!(
        agent_text(&turn),
        ["Done."],
        "the notice is not written into the transcript as an agent message"
    );
}

/// `exit-plan-mode.tape.jsonl` and `codex-plan.tape.jsonl` are `streamed-turn`'s
/// handshake with one `plan_update` spliced in, not fresh recordings; the first
/// is claude-agent-acp's `planModeUpdate` (`dist/exit-plan.js`), the second the
/// markdown plan codex-acp sends once a client declares `plan`.
async fn markdown_plans_of(tape: &str) -> Vec<Value> {
    let player = require_player();
    let tape = fixture(tape);
    let turn = play_one_turn(
        tape_runner(&tape, TapePace::None, &player).expect("the tape adapter builds"),
    )
    .await;
    assert_eq!(turn.stop_reason.as_deref(), Some("end_turn"));
    turn.entries
        .iter()
        .filter(|entry| matches!(entry.body, EntryBody::PlanUpdate(_)))
        .map(|entry| serde_json::to_value(&entry.body).expect("a body serializes")["plan"].clone())
        .collect()
}

#[tokio::test]
#[ignore = "needs the tape player UNIJI_TAPE_PLAYER names; run with --ignored"]
async fn a_taped_exit_plan_mode_approval_folds_into_one_markdown_plan_entry() {
    assert_eq!(
        markdown_plans_of("exit-plan-mode.tape.jsonl").await,
        [serde_json::json!({
            "type": "markdown",
            "planId": "plan-mode",
            "content": "# Plan\n\n1. Read the fold\n2. Widen the body\n",
        })]
    );
}

#[tokio::test]
#[ignore = "needs the tape player UNIJI_TAPE_PLAYER names; run with --ignored"]
async fn a_taped_codex_plan_folds_into_one_markdown_plan_entry() {
    assert_eq!(
        markdown_plans_of("codex-plan.tape.jsonl").await,
        [serde_json::json!({
            "type": "markdown",
            "planId": "plan-1",
            "content": "## Plan\n\n- Read the fold\n- Widen the body\n",
        })]
    );
}

#[test]
fn a_missing_tape_is_refused_before_anything_spawns() {
    let error = tape_command(
        Path::new("/nonexistent/turn.tape.jsonl"),
        TapePace::None,
        "true",
    )
    .expect_err("no tape, no adapter");
    assert!(
        error.to_string().contains("/nonexistent/turn.tape.jsonl"),
        "{error}"
    );
}

#[test]
fn a_directory_of_tapes_is_served_rather_than_played() {
    let dir = tempfile::tempdir().expect("a tape directory");
    let command = tape_command(
        dir.path(),
        TapePace::Recorded {
            scale: 0.5,
            cap_ms: Some(800),
        },
        "true",
    )
    .expect("a directory is a tape source");
    assert_eq!(
        command,
        format!(
            "true serve {} --pace recorded --scale 0.5 --cap-ms 800",
            dir.path().display()
        )
    );
}

#[test]
fn a_missing_player_is_refused_by_name() {
    let error = tape_command(
        &fixture("streamed-turn.tape.jsonl"),
        TapePace::RECORDED,
        "a-tape-player-not-installed",
    )
    .expect_err("no player, no adapter");
    assert!(
        error.to_string().contains("a-tape-player-not-installed"),
        "{error}"
    );
}

/// The output path `background-shell.tape.jsonl` names, rewritten from the
/// recording's so a test can point it at a file of its own.
const RECORDED_OUTPUT: &str = "/tmp/uniji-tape/tasks/bl12xnfis.output";
const RECORDED_CALL: &str = "toolu_0144DPzRF3381gbyDbZPrVLj";

fn body_of(entries: &[TranscriptEntry], kind: &str, key: &str, id: &str) -> Option<Value> {
    entries.iter().find_map(|entry| {
        let body = serde_json::to_value(&entry.body).ok()?;
        (body["sessionUpdate"] == kind && body[key] == id).then_some(body)
    })
}

fn patched(held: &EntryBody, patch: BodyPatch) -> EntryBody {
    let mut body = serde_json::to_value(held).expect("a body serializes");
    let members = body.as_object_mut().expect("a body is an object");
    for (key, value) in patch.0 {
        if value.is_null() {
            members.remove(&key);
        } else {
            members.insert(key, value);
        }
    }
    serde_json::from_value(body).expect("a patched body reads back")
}

fn terminal_output(terminal: &Value) -> String {
    let data = terminal["output"]["data"].as_str().unwrap_or("");
    let bytes = data_encoding::BASE64
        .decode(data.as_bytes())
        .expect("base64 output");
    String::from_utf8(bytes).expect("utf-8 output")
}

#[tokio::test]
#[ignore = "needs the tape player UNIJI_TAPE_PLAYER names; run with --ignored"]
async fn a_recorded_background_shell_streams_its_output_while_it_runs() {
    let player = require_player();
    let dir = tempfile::tempdir().expect("a temp dir");
    let output = dir.path().join("bl12xnfis.output");
    std::fs::write(&output, "tick 1\n").expect("the output file is written");
    let recorded = std::fs::read_to_string(fixture("background-shell.tape.jsonl"))
        .expect("the fixture is checked in");
    let tape = dir.path().join("background-shell.tape.jsonl");
    std::fs::write(
        &tape,
        recorded.replace(RECORDED_OUTPUT, output.to_str().expect("a UTF-8 temp path")),
    )
    .expect("the tape copy is written");

    let pace = TapePace::Recorded {
        scale: 0.5,
        cap_ms: None,
    };
    let (state, mut events) = harness(vec![(
        "tape".to_string(),
        tape_runner(&tape, pace, &player).expect("the tape adapter builds"),
    )]);
    let session_id = start_session(&state).await;
    handle_request(
        ClientRequest::Prompt(PromptRequest::text(session_id, recorded_prompt(&tape))),
        &state,
    )
    .await
    .expect("the prompt is accepted");

    let mut entries: Vec<TranscriptEntry> = Vec::new();
    let mut status_at_first_output = None;
    let terminal = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            match events.recv().await.expect("the stream stays open").event {
                Event::TranscriptEntry(params) => entries.push(params.entry),
                Event::TranscriptUpdate(params) => {
                    if let Some(entry) = entries.iter_mut().find(|e| e.id == params.entry_id) {
                        entry.body = patched(&entry.body, params.body);
                    }
                }
                Event::TranscriptAppend(params) => {
                    if let Some(entry) = entries.iter_mut().find(|e| e.id == params.entry_id) {
                        entry
                            .body
                            .append(&params.target, &params.content)
                            .expect("the chunk grows its entry");
                    }
                }
                Event::SessionChanged(changed)
                    if *changed.session.status() == uniji_protocol::session::SessionState::Lost =>
                {
                    panic!("the tape adapter exited")
                }
                _ => continue,
            }
            let Some(terminal) = body_of(&entries, "terminal_update", "terminalId", RECORDED_CALL)
            else {
                continue;
            };
            if status_at_first_output.is_none() && terminal_output(&terminal) == "tick 1\n" {
                let call = body_of(&entries, "tool_call_update", "toolCallId", RECORDED_CALL)
                    .expect("the terminal's call is recorded");
                status_at_first_output = Some(call["status"].clone());
                std::fs::write(&output, "tick 1\ntick 2\ntick 3\ntick 4\n")
                    .expect("the output file grows");
            }
            if terminal.get("exitStatus").is_some() {
                return terminal;
            }
        }
    })
    .await
    .expect("the terminal exits with its task");

    assert_eq!(status_at_first_output, Some(Value::from("in_progress")));
    assert_eq!(
        terminal_output(&terminal),
        "tick 1\ntick 2\ntick 3\ntick 4\n"
    );
    let call = body_of(&entries, "tool_call_update", "toolCallId", RECORDED_CALL)
        .expect("the call is recorded");
    assert_eq!(call["status"], "completed");
    assert!(
        call["content"].as_array().is_some_and(|content| content
            .contains(&serde_json::json!({"type": "terminal", "terminalId": RECORDED_CALL}))),
        "the call shows its terminal: {call}"
    );
}
