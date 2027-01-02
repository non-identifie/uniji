//! A held session's background jobs on its row, against the fake server's `/api/experimental/job`.

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::broadcast;
use uniji_opencode::Hub;
use uniji_opencode::testing::FakeOpenCode;
use uniji_protocol::event::Event;
use uniji_protocol::prompt::{CancelTerminalRequest, CancelToolCallRequest};
use uniji_protocol::session::ArchiveSessionRequest;
use uniji_server::backend::Emitted;

use crate::common::{
    TOKEN, connected, list_all, login, open, opened, pages, streaming, until as eventually,
};

const SESSION: &str = "ses_01JCAAAAAAAAAAAAAAAAAAAAAA";
const POLL: Duration = Duration::from_millis(20);

fn job(id: &str, kind: &str, status: &str) -> Value {
    let mut job = json!({
        "kind": kind,
        "id": id,
        "sessionID": SESSION,
        "status": status,
        "time": {"created": 1_762_600_000_000_u64},
    });
    if kind == "shell" {
        job["shellID"] = json!(format!("shl_{id}"));
        job["command"] = json!("cargo test");
    } else {
        job["childSessionID"] = json!(format!("ses_{id}"));
        job["agent"] = json!("general");
        job["description"] = json!("Read the parser");
    }
    job
}

async fn listed_background(hub: &Hub) -> Option<u32> {
    list_all(hub)
        .await
        .sessions
        .into_iter()
        .find(|session| session.id == SESSION)
        .expect("listed")
        .uniji
        .background
}

async fn changed_to(events: &mut broadcast::Receiver<Emitted>, wanted: Option<u32>) {
    loop {
        let (event, _) = tokio::time::timeout(Duration::from_secs(20), events.recv())
            .await
            .expect("the count within 20s")
            .expect("an open channel");
        if let Event::SessionChanged(changed) = event
            && changed.session.id == SESSION
            && changed.session.uniji.background == wanted
        {
            return;
        }
    }
}

fn job_reads(fake: &FakeOpenCode) -> usize {
    fake.targets()
        .iter()
        .filter(|target| target.starts_with("/api/experimental/job"))
        .count()
}

#[tokio::test]
async fn running_jobs_are_counted_on_the_row_until_they_end() {
    let (fake, hub) = connected().await;
    hub.set_job_poll(POLL);
    fake.set_jobs(
        SESSION,
        vec![
            job("1", "shell", "running"),
            job("2", "subagent", "running"),
            job("3", "shell", "completed"),
        ],
    );
    let mut events = hub.events();

    open(&hub, SESSION).await;

    changed_to(&mut events, Some(2)).await;
    assert_eq!(listed_background(&hub).await, Some(2));

    fake.set_jobs(
        SESSION,
        vec![
            job("1", "shell", "completed"),
            job("2", "subagent", "cancelled"),
        ],
    );

    changed_to(&mut events, None).await;
    assert_eq!(listed_background(&hub).await, None);
    assert!(
        fake.targets()
            .iter()
            .any(|target| target
                == &format!("/api/experimental/job?sessionID={SESSION}&status=running")),
        "the read filters by session and status: {:?}",
        fake.targets()
    );
}

#[tokio::test]
async fn a_count_whose_row_could_not_be_read_is_published_on_the_next_poll() {
    let (fake, hub) = connected().await;
    hub.set_job_poll(POLL);
    fake.set_jobs(SESSION, vec![job("1", "shell", "running")]);
    let mut events = hub.events();
    open(&hub, SESSION).await;
    changed_to(&mut events, Some(1)).await;

    fake.fail_session_reads(1);
    fake.set_jobs(SESSION, vec![job("1", "shell", "completed")]);

    changed_to(&mut events, None).await;
}

#[tokio::test]
async fn a_released_session_is_no_longer_polled() {
    let (fake, hub) = connected().await;
    hub.set_job_poll(POLL);
    fake.set_jobs(SESSION, vec![job("1", "shell", "running")]);
    let mut events = hub.events();
    open(&hub, SESSION).await;
    changed_to(&mut events, Some(1)).await;

    hub.archive(ArchiveSessionRequest::new(SESSION))
        .await
        .expect("closed");
    tokio::time::sleep(POLL * 3).await;
    let after_release = job_reads(&fake);
    tokio::time::sleep(POLL * 10).await;

    assert_eq!(
        job_reads(&fake),
        after_release,
        "a released session was polled"
    );
    assert_eq!(listed_background(&hub).await, None);
}

#[tokio::test]
async fn a_session_nobody_holds_is_never_polled() {
    let (fake, hub) = connected().await;
    hub.set_job_poll(POLL);
    fake.set_jobs(SESSION, vec![job("1", "shell", "running")]);

    assert_eq!(listed_background(&hub).await, None);
    tokio::time::sleep(POLL * 10).await;

    assert_eq!(job_reads(&fake), 0);
}

/// A poll no test lives to see, so what changes under it changed by event.
const NEVER: Duration = Duration::from_secs(60 * 60);

/// A hub on a server of `version`, its event stream connected.
async fn connected_to(version: &str) -> (FakeOpenCode, Arc<Hub>) {
    let fake = FakeOpenCode::start(TOKEN).await;
    fake.set_version(version);
    fake.set_pages(pages());
    let hub = Hub::connect(login(&fake, TOKEN)).await.expect("connects");
    streaming(&fake).await;
    (fake, hub)
}

/// Ten polls pass with no `reads`, which a timer would never leave.
async fn until_quiet(what: &str, reads: impl Fn() -> usize) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let before = reads();
        tokio::time::sleep(POLL * 10).await;
        if reads() == before {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{what} are still read after 20s"
        );
    }
}

#[tokio::test]
async fn a_job_event_updates_the_count_without_waiting_for_a_poll() {
    for version in ["2.4.0", uniji_opencode::KNOWN_VERSION] {
        let (fake, hub) = connected_to(version).await;
        hub.set_job_poll(NEVER);
        let mut events = hub.events();
        open(&hub, SESSION).await;
        eventually("the jobs read on open", || job_reads(&fake) > 0).await;

        fake.set_jobs(SESSION, vec![job("1", "subagent", "running")]);
        changed_to(&mut events, Some(1)).await;

        fake.set_jobs(SESSION, vec![job("1", "subagent", "completed")]);
        changed_to(&mut events, None).await;
    }
}

#[tokio::test]
async fn a_job_event_during_a_read_is_followed_by_another_read() {
    const JOBS: &str = "GET /api/experimental/job";
    let (fake, hub) = connected_to("2.4.0").await;
    hub.set_job_poll(NEVER);
    let mut events = hub.events();
    fake.hold(JOBS);
    open(&hub, SESSION).await;
    eventually("the read on open", || fake.parked(JOBS) == 1).await;

    fake.set_jobs(SESSION, vec![job("1", "subagent", "running")]);
    tokio::time::sleep(POLL).await;
    fake.release(JOBS);

    changed_to(&mut events, Some(1)).await;
}

#[tokio::test]
async fn a_session_with_no_job_is_read_on_open_and_after_a_reconnect_only() {
    let (fake, hub) = connected_to("2.4.0").await;
    hub.set_job_poll(POLL);
    let mut events = hub.events();
    open(&hub, SESSION).await;
    eventually("the jobs read on open", || job_reads(&fake) > 0).await;
    until_quiet("the jobs", || job_reads(&fake)).await;

    fake.drop_event_streams();
    fake.set_jobs(SESSION, vec![job("1", "subagent", "running")]);

    changed_to(&mut events, Some(1)).await;
}

#[tokio::test]
async fn a_job_that_goes_with_no_event_leaves_the_count() {
    let (fake, hub) = connected_to("2.4.0").await;
    hub.set_job_poll(POLL);
    fake.set_jobs(SESSION, vec![job("1", "subagent", "running")]);
    let mut events = hub.events();
    open(&hub, SESSION).await;
    changed_to(&mut events, Some(1)).await;
    tokio::time::sleep(POLL * 5).await;

    fake.forget_jobs(SESSION);

    changed_to(&mut events, None).await;
}

#[tokio::test]
async fn an_ended_shell_stops_being_read() {
    let (fake, hub) = connected_to("2.4.0").await;
    hub.set_job_poll(POLL);
    backgrounded(&fake);
    fake.set_shell_output(SHELL, "building\n");
    fake.set_jobs(SESSION, vec![job("1", "shell", "running")]);
    until(&hub, "the first output", |_, terminal| {
        shown(terminal) == "building\n"
    })
    .await;
    fake.set_shell_output(SHELL, "building\ndone\n");
    until(&hub, "the output gained on the timer", |_, terminal| {
        shown(terminal) == "building\ndone\n"
    })
    .await;

    fake.set_jobs(SESSION, vec![job("1", "shell", "completed")]);
    until(&hub, "the call's end", |call, _| {
        call["status"] == "completed"
    })
    .await;

    until_quiet("the jobs and the output", || {
        job_reads(&fake) + output_reads(&fake).len()
    })
    .await;
}

#[tokio::test]
async fn a_failed_jobs_read_is_tried_again_with_no_event() {
    let (fake, hub) = connected_to("2.4.0").await;
    hub.set_job_poll(POLL);
    fake.set_jobs(SESSION, vec![job("1", "subagent", "running")]);
    fake.fail_job_reads(3);
    let mut events = hub.events();

    open(&hub, SESSION).await;

    changed_to(&mut events, Some(1)).await;
}

#[tokio::test]
async fn a_shell_whose_call_is_reported_after_its_event_is_shown_at_once() {
    let (fake, hub) = connected_to("2.4.0").await;
    hub.set_job_poll(NEVER);
    fake.set_messages(SESSION, Vec::new());
    fake.set_shell_output(SHELL, "building\n");
    let mut events = hub.events();
    open(&hub, SESSION).await;
    fake.set_jobs(SESSION, vec![job("1", "shell", "running")]);
    changed_to(&mut events, Some(1)).await;

    fake.emit(
        "session.tool.success",
        json!({"sessionID": SESSION, "id": CALL, "content": [],
            "metadata": {"status": "running", "shellID": SHELL}}),
    );

    until(&hub, "the output", |_, terminal| {
        shown(terminal) == "building\n"
    })
    .await;
}

#[tokio::test]
async fn a_server_that_sends_no_job_event_is_polled() {
    let (fake, hub) = connected_to("2.2.6").await;
    hub.set_job_poll(POLL);
    let mut events = hub.events();
    open(&hub, SESSION).await;
    eventually("the jobs read on a timer", || job_reads(&fake) > 10).await;

    fake.set_jobs(SESSION, vec![job("1", "subagent", "running")]);

    changed_to(&mut events, Some(1)).await;
}

const CALL: &str = "call_sh";
const SHELL: &str = "shl_1";
const LOCATION: &str = "location%5Bdirectory%5D=%2FUsers%2Fdemo%2FCode%2Fapp";

/// The session's one turn: a shell call its tool moved to the background, as 2.2.6 stores it.
fn backgrounded(fake: &FakeOpenCode) {
    fake.set_messages(
        SESSION,
        vec![
            json!({"id": "msg_1", "type": "user", "text": "run the tests", "time": {"created": 1}}),
            json!({"id": "msg_2", "type": "assistant", "time": {"created": 2}, "content": [
                {"type": "tool", "id": CALL, "name": "shell", "state": {
                    "status": "completed",
                    "input": {"command": "cargo test", "background": true},
                    "content": [{"type": "text", "text": "Command moved to the background (shell ID: shl_1)."}],
                    "metadata": {"status": "running", "shellID": SHELL}}},
            ]}),
            json!({"id": "msg_3", "type": "idle", "outcome": "succeeded", "time": {"created": 3}}),
        ],
    );
}

/// The shell's call and its terminal, as JSON, read from the held transcript.
async fn call_and_terminal(hub: &Hub) -> (Value, Value) {
    let mut found = (Value::Null, Value::Null);
    for entry in opened(hub, SESSION).await.transcript {
        let body = serde_json::to_value(&entry.body).expect("an entry");
        if body["toolCallId"] == CALL {
            found.0 = body;
        } else if body["terminalId"] == CALL {
            found.1 = body;
        }
    }
    found
}

async fn until(hub: &Hub, what: &str, holds: impl Fn(&Value, &Value) -> bool) -> (Value, Value) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let (call, terminal) = call_and_terminal(hub).await;
        if holds(&call, &terminal) {
            return (call, terminal);
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{what} within 20s: call {call}, terminal {:.2000}",
            terminal.to_string()
        );
        tokio::time::sleep(POLL).await;
    }
}

fn shown(terminal: &Value) -> String {
    let data = terminal["output"]["data"].as_str().unwrap_or_default();
    String::from_utf8(
        data_encoding::BASE64
            .decode(data.as_bytes())
            .expect("base64"),
    )
    .expect("utf-8")
}

fn output_reads(fake: &FakeOpenCode) -> Vec<String> {
    fake.targets()
        .into_iter()
        .filter(|target| target.starts_with(&format!("/api/shell/{SHELL}/output")))
        .collect()
}

#[tokio::test]
async fn a_background_shell_streams_its_output_into_its_call_by_cursor() {
    let (fake, hub) = connected().await;
    hub.set_job_poll(POLL);
    backgrounded(&fake);
    fake.set_shell_page(8);
    fake.set_shell_output(SHELL, "compiling\nrunning 3 tests\n");
    fake.set_jobs(SESSION, vec![job("1", "shell", "running")]);

    let (call, terminal) = until(&hub, "the whole output", |_, terminal| {
        shown(terminal) == "compiling\nrunning 3 tests\n"
    })
    .await;

    assert_eq!(call["status"], "in_progress");
    assert_eq!(call["capabilities"], json!({"cancel": {}}));
    assert_eq!(terminal["capabilities"], json!({"cancel": {}}));
    assert!(
        call["content"]
            .as_array()
            .expect("content")
            .iter()
            .any(|item| item["type"] == "terminal" && item["terminalId"] == CALL),
        "the call shows its terminal: {call}"
    );
    let first: Vec<String> = output_reads(&fake).into_iter().take(4).collect();
    let cursors: Vec<&str> = first
        .iter()
        .filter_map(|target| target.split("cursor=").nth(1))
        .filter_map(|rest| rest.split('&').next())
        .collect();
    assert_eq!(cursors, ["0", "8", "16", "24"], "{first:?}");
    assert!(
        first.iter().all(|target| target.ends_with(LOCATION)),
        "read in the session's location: {first:?}"
    );

    let before = output_reads(&fake).len();
    fake.set_shell_output(SHELL, "compiling\nrunning 3 tests\ntest result: ok\n");
    until(&hub, "the appended output", |_, terminal| {
        shown(terminal) == "compiling\nrunning 3 tests\ntest result: ok\n"
    })
    .await;
    let after: Vec<String> = output_reads(&fake).into_iter().skip(before).collect();
    assert!(
        after.iter().all(|target| !target.contains("cursor=0&")),
        "only what the output gained is read again: {after:?}"
    );

    fake.set_jobs(SESSION, vec![job("1", "shell", "completed")]);
    let (call, terminal) = until(&hub, "the call's end", |call, _| {
        call["status"] == "completed"
    })
    .await;
    assert_eq!(call["capabilities"], Value::Null);
    assert_eq!(terminal["exitStatus"], json!({}));
    assert_eq!(terminal["capabilities"], Value::Null);
}

const CAP: usize = 1 << 20;
const CUT_MARK: &str = "[output cut at 1 MiB]\n";

#[tokio::test]
async fn a_background_shells_output_past_a_mebibyte_ends_with_one_line_saying_so() {
    let (fake, hub) = connected().await;
    hub.set_job_poll(POLL);
    backgrounded(&fake);
    let first = "x".repeat(700 * 1024);
    fake.set_shell_output(SHELL, &first);
    fake.set_jobs(SESSION, vec![job("1", "shell", "running")]);
    until(&hub, "the first output", |_, terminal| {
        shown(terminal) == first
    })
    .await;

    fake.set_shell_output(SHELL, &first.repeat(2));
    let cut = format!("{}\n{CUT_MARK}", "x".repeat(CAP));
    until(&hub, "the cut output", |_, terminal| shown(terminal) == cut).await;

    fake.set_shell_output(SHELL, &format!("{}\ndone\n", first.repeat(2)));
    fake.set_jobs(SESSION, vec![job("1", "shell", "completed")]);
    let (_, terminal) = until(&hub, "the call's end", |call, _| {
        call["status"] == "completed"
    })
    .await;
    assert!(
        shown(&terminal) == cut,
        "nothing follows the mark, and it is there once"
    );
}

#[tokio::test]
async fn a_background_shells_output_of_exactly_a_mebibyte_is_marked_once_more_follows() {
    let (fake, hub) = connected().await;
    hub.set_job_poll(POLL);
    backgrounded(&fake);
    let full = "x\n".repeat(CAP / 2);
    fake.set_shell_output(SHELL, &full);
    fake.set_jobs(SESSION, vec![job("1", "shell", "running")]);
    until(&hub, "the whole output, unmarked", |_, terminal| {
        shown(terminal) == full
    })
    .await;

    fake.set_shell_output(SHELL, &format!("{full}more\n"));
    let cut = format!("{full}{CUT_MARK}");
    until(&hub, "the mark", |_, terminal| shown(terminal) == cut).await;
}

#[tokio::test]
async fn a_redacted_output_is_marked_though_its_cursor_passed_the_cap_first() {
    let (fake, hub) = connected().await;
    hub.set_job_poll(POLL);
    backgrounded(&fake);
    fake.redact_shell_output("s");
    let first = format!("{}{}", "s".repeat(CAP / 2), "x".repeat(CAP * 3 / 4));
    fake.set_shell_output(SHELL, &first);
    fake.set_jobs(SESSION, vec![job("1", "shell", "running")]);
    until(&hub, "the whole output, unmarked", |_, terminal| {
        shown(terminal) == "x".repeat(CAP * 3 / 4)
    })
    .await;

    fake.set_shell_output(SHELL, &format!("{first}{}", "x".repeat(CAP)));
    let cut = format!("{}\n{CUT_MARK}", "x".repeat(CAP));
    until(&hub, "the cut output", |_, terminal| shown(terminal) == cut).await;
}

#[tokio::test]
async fn cancelling_a_background_shells_terminal_stops_it() {
    let (fake, hub) = connected().await;
    hub.set_job_poll(POLL);
    backgrounded(&fake);
    fake.set_shell_output(SHELL, "serving on :8080\n");
    fake.set_jobs(SESSION, vec![job("1", "shell", "running")]);
    open(&hub, SESSION).await;
    until(&hub, "the terminal stoppable", |_, terminal| {
        terminal["capabilities"] == json!({"cancel": {}})
    })
    .await;

    let reply = hub
        .cancel_terminal(CancelTerminalRequest::new(SESSION, CALL))
        .await
        .expect("the stop is accepted");

    assert_eq!(reply, json!({}));
    assert_eq!(fake.shell_removals(), [format!("{SHELL}?{LOCATION}")]);
    let (call, terminal) = until(&hub, "the terminal's exit", |_, terminal| {
        terminal["exitStatus"] == json!({})
    })
    .await;
    assert_eq!(terminal["capabilities"], Value::Null);
    assert_eq!(call["status"], "cancelled");
}

#[tokio::test]
async fn a_terminal_that_is_not_a_running_shell_cannot_be_cancelled() {
    let (fake, hub) = connected().await;
    backgrounded(&fake);
    open(&hub, SESSION).await;

    let refused = hub
        .cancel_terminal(CancelTerminalRequest::new(SESSION, CALL))
        .await
        .expect_err("refused");

    assert_eq!(refused.code, -32602);
    assert_eq!(fake.shell_removals(), Vec::<String>::new());
}

#[tokio::test]
async fn stopping_a_background_shell_removes_it_and_drops_the_count() {
    let (fake, hub) = connected().await;
    hub.set_job_poll(POLL);
    backgrounded(&fake);
    fake.set_shell_output(SHELL, "serving on :8080\n");
    fake.set_jobs(SESSION, vec![job("1", "shell", "running")]);
    let mut events = hub.events();
    open(&hub, SESSION).await;
    changed_to(&mut events, Some(1)).await;
    until(&hub, "the shell followed", |call, _| {
        call["capabilities"] == json!({"cancel": {}})
    })
    .await;

    hub.cancel_tool_call(CancelToolCallRequest::new(SESSION, CALL))
        .await
        .expect("the stop is accepted");

    assert_eq!(fake.shell_removals(), [format!("{SHELL}?{LOCATION}")]);
    assert_eq!(listed_background(&hub).await, None);
    changed_to(&mut events, None).await;
    let (call, _) = call_and_terminal(&hub).await;
    assert_eq!(call["status"], "cancelled");
    assert_eq!(call["capabilities"], Value::Null);
}

#[tokio::test]
async fn an_ended_shells_tail_is_read_again_after_a_failed_read() {
    let (fake, hub) = connected().await;
    hub.set_job_poll(POLL);
    backgrounded(&fake);
    fake.set_shell_output(SHELL, "building\n");
    fake.set_jobs(SESSION, vec![job("1", "shell", "running")]);
    until(&hub, "the first output", |_, terminal| {
        shown(terminal) == "building\n"
    })
    .await;

    fake.fail_shell_reads(1);
    fake.set_shell_output(SHELL, "building\ndone\n");
    fake.set_jobs(SESSION, vec![job("1", "shell", "completed")]);

    let (call, terminal) = until(&hub, "the call's end", |call, _| {
        call["status"] == "completed"
    })
    .await;
    assert_eq!(shown(&terminal), "building\ndone\n");
    assert_eq!(terminal["exitStatus"], json!({}));
    assert_eq!(call["capabilities"], Value::Null);
}

/// A followed shell the person stopped, its call read back as `cancelled`.
async fn stopped() -> (FakeOpenCode, Arc<Hub>) {
    let (fake, hub) = connected().await;
    hub.set_job_poll(POLL);
    hub.set_reconnect_delay(Duration::from_millis(10));
    backgrounded(&fake);
    fake.set_shell_output(SHELL, "serving on :8080\n");
    fake.set_jobs(SESSION, vec![job("1", "shell", "running")]);
    open(&hub, SESSION).await;
    streaming(&fake).await;
    until(&hub, "the shell followed", |call, _| {
        call["capabilities"] == json!({"cancel": {}})
    })
    .await;
    hub.cancel_tool_call(CancelToolCallRequest::new(SESSION, CALL))
        .await
        .expect("the stop is accepted");
    let (call, _) = call_and_terminal(&hub).await;
    assert_eq!(call["status"], "cancelled");
    (fake, hub)
}

/// Drops the event stream and waits for the history read the reconnect makes: the session's
/// waiting forms are read next, whether or not that read succeeds.
async fn reread(fake: &FakeOpenCode) {
    let form_reads = || {
        let path = format!("/api/session/{SESSION}/form");
        fake.targets()
            .iter()
            .filter(|target| **target == path)
            .count()
    };
    let (forms, pages) = (form_reads(), fake.message_reads());
    fake.drop_event_streams();
    crate::common::until("the history read again", || form_reads() > forms).await;
    assert!(fake.message_reads() > pages, "no message page was read");
}

fn assert_shows_its_terminal(call: &Value) {
    assert!(
        call["content"]
            .as_array()
            .expect("content")
            .iter()
            .any(|item| item["type"] == "terminal" && item["terminalId"] == CALL),
        "the call still shows its terminal: {call}"
    );
}

#[tokio::test]
async fn a_stopped_shell_keeps_its_end_and_terminal_across_a_history_read() {
    let (fake, hub) = stopped().await;

    reread(&fake).await;

    let (call, _) = call_and_terminal(&hub).await;
    assert_eq!(call["status"], "cancelled");
    assert_shows_its_terminal(&call);
}

#[tokio::test]
async fn a_stopped_shell_is_never_sent_as_completed_across_a_reconnect() {
    let (fake, hub) = stopped().await;
    let mut events = hub.events();

    reread(&fake).await;

    let mut sent = Vec::new();
    while let Ok((event, _)) = events.try_recv() {
        if let Event::TranscriptUpdate(update) = event {
            sent.extend(update.body.0.get("status").cloned());
        }
    }
    assert!(
        !sent.contains(&json!("completed")),
        "the stopped shell's call was sent as {sent:?}"
    );
}

#[tokio::test]
async fn a_stopped_shell_keeps_its_end_when_a_later_history_page_fails() {
    let (fake, hub) = stopped().await;
    fake.set_message_page_size(2);
    fake.fail_later_message_pages(1);

    reread(&fake).await;

    let (call, _) = call_and_terminal(&hub).await;
    assert_eq!(call["status"], "cancelled");
    assert_shows_its_terminal(&call);
}

#[tokio::test]
async fn a_stopped_shell_keeps_its_end_when_its_transcript_is_replaced() {
    let (fake, hub) = stopped().await;
    let mut events = hub.events();

    fake.emit(
        "session.revert.committed",
        json!({"sessionID": SESSION, "to": "msg_4"}),
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        while !matches!(events.recv().await, Ok((Event::TranscriptReplaced(_), _))) {}
    })
    .await
    .expect("a replaced notice");

    let (call, _) = call_and_terminal(&hub).await;
    assert_eq!(call["status"], "cancelled");
}

#[tokio::test]
async fn a_call_that_is_not_a_running_shell_cannot_be_cancelled() {
    let (fake, hub) = connected().await;
    backgrounded(&fake);
    open(&hub, SESSION).await;

    let refused = hub
        .cancel_tool_call(CancelToolCallRequest::new(SESSION, CALL))
        .await
        .expect_err("refused");

    assert_eq!(refused.code, -32602);
    assert_eq!(fake.shell_removals(), Vec::<String>::new());
}

/// The child session `job("1", "subagent", …)` runs in.
const CHILD: &str = "ses_1";

fn subagent_part(call_id: &str) -> Value {
    json!({"type": "tool", "id": call_id, "name": "subagent", "state": {
        "status": "completed",
        "input": {"agent": "general", "description": "Read the parser", "prompt": "Read it"},
        "content": [{"type": "text", "text": "The subagent is working in the background (sessionID: ses_1)."}],
        "metadata": {"sessionID": CHILD, "status": "running"}}})
}

/// The session's one turn: sub-agent calls on one child session, as 2.6.7 stores them.
fn delegated(fake: &FakeOpenCode, call_ids: &[&str]) {
    let parts: Vec<Value> = call_ids.iter().map(|id| subagent_part(id)).collect();
    fake.set_messages(
        SESSION,
        vec![
            json!({"id": "msg_1", "type": "user", "text": "read the parser", "time": {"created": 1}}),
            json!({"id": "msg_2", "type": "assistant", "time": {"created": 2}, "content": parts}),
            json!({"id": "msg_3", "type": "idle", "outcome": "succeeded", "time": {"created": 3}}),
        ],
    );
}

fn stoppable(call: &Value) -> bool {
    call["status"] == "in_progress" && call["capabilities"] == json!({"cancel": {}})
}

/// A running sub-agent on a server of `version`, its call read as one a person can stop.
async fn running_subagent(version: &str) -> (FakeOpenCode, Arc<Hub>) {
    let (fake, hub) = connected_to(version).await;
    hub.set_job_poll(POLL);
    hub.set_reconnect_delay(Duration::from_millis(10));
    delegated(&fake, &[CALL]);
    fake.set_jobs(SESSION, vec![job("1", "subagent", "running")]);
    open(&hub, SESSION).await;
    until(&hub, "the sub-agent followed", |call, _| stoppable(call)).await;
    (fake, hub)
}

#[tokio::test]
async fn stopping_a_background_subagent_cancels_its_job_and_drops_the_count() {
    for version in ["2.4.0", uniji_opencode::KNOWN_VERSION] {
        let (fake, hub) = running_subagent(version).await;
        assert_eq!(listed_background(&hub).await, Some(1));

        let reply = hub
            .cancel_tool_call(CancelToolCallRequest::new(SESSION, CALL))
            .await
            .expect("the stop is accepted");

        assert_eq!(reply, json!({}));
        assert_eq!(fake.job_cancels(), ["1"]);
        assert_eq!(fake.shell_removals(), Vec::<String>::new());
        assert_eq!(listed_background(&hub).await, None);
        let (call, terminal) = call_and_terminal(&hub).await;
        assert_eq!(call["status"], "cancelled");
        assert_eq!(call["capabilities"], Value::Null);
        assert_eq!(terminal, Value::Null, "a sub-agent has no terminal");
    }
}

#[tokio::test]
async fn a_subagent_whose_cancel_failed_stays_running_and_cancellable() {
    let (fake, hub) = running_subagent("2.4.0").await;
    fake.fail_job_cancels(1);

    hub.cancel_tool_call(CancelToolCallRequest::new(SESSION, CALL))
        .await
        .expect_err("the server refused");

    let (call, _) = call_and_terminal(&hub).await;
    assert!(stoppable(&call), "{call}");
    assert_eq!(listed_background(&hub).await, Some(1));

    fake.set_jobs(SESSION, vec![job("1", "subagent", "completed")]);
    let (call, _) = until(&hub, "the call's end", |call, _| !stoppable(call)).await;
    assert_eq!(call["status"], "completed", "it ended by itself");
    assert_eq!(call["capabilities"], Value::Null);
}

#[tokio::test]
async fn a_subagent_on_a_server_that_cannot_cancel_jobs_advertises_no_cancel() {
    let (fake, hub) = connected_to("2.2.6").await;
    hub.set_job_poll(POLL);
    delegated(&fake, &[CALL]);
    fake.set_jobs(SESSION, vec![job("1", "subagent", "running")]);
    let mut events = hub.events();
    open(&hub, SESSION).await;
    changed_to(&mut events, Some(1)).await;
    let counted = job_reads(&fake);
    eventually("two more reads", || job_reads(&fake) > counted + 1).await;

    let (call, _) = call_and_terminal(&hub).await;
    assert_eq!(call["status"], "completed");
    assert_eq!(call["capabilities"], Value::Null);
    let refused = hub
        .cancel_tool_call(CancelToolCallRequest::new(SESSION, CALL))
        .await
        .expect_err("refused");
    assert_eq!(refused.code, -32602);
}

#[tokio::test]
async fn a_subagent_whose_call_is_reported_after_its_event_is_cancellable_at_once() {
    let (fake, hub) = connected_to("2.4.0").await;
    hub.set_job_poll(NEVER);
    fake.set_messages(SESSION, Vec::new());
    let mut events = hub.events();
    open(&hub, SESSION).await;
    fake.set_jobs(SESSION, vec![job("1", "subagent", "running")]);
    changed_to(&mut events, Some(1)).await;

    fake.emit(
        "session.tool.success",
        json!({"sessionID": SESSION, "id": CALL, "content": [],
            "metadata": {"status": "running", "sessionID": CHILD}}),
    );

    until(&hub, "the call cancellable", |call, _| stoppable(call)).await;
}

#[tokio::test]
async fn a_stopped_subagent_keeps_its_end_across_a_reconnect() {
    let (fake, hub) = running_subagent("2.4.0").await;
    hub.cancel_tool_call(CancelToolCallRequest::new(SESSION, CALL))
        .await
        .expect("the stop is accepted");

    reread(&fake).await;

    let (call, _) = call_and_terminal(&hub).await;
    assert_eq!(call["status"], "cancelled");
}

#[tokio::test]
async fn a_follow_up_to_a_running_subagent_takes_its_cancel_from_the_earlier_call() {
    const FIRST: &str = "call_first";
    let (fake, hub) = connected_to("2.4.0").await;
    hub.set_job_poll(POLL);
    delegated(&fake, &[FIRST]);
    fake.set_jobs(SESSION, vec![job("1", "subagent", "running")]);
    open(&hub, SESSION).await;
    tokio::time::timeout(Duration::from_secs(20), async {
        while !stoppable(&held_call(&hub, FIRST).await) {
            tokio::time::sleep(POLL).await;
        }
    })
    .await
    .expect("the first call cancellable within 20s");

    fake.emit(
        "session.tool.success",
        json!({"sessionID": SESSION, "id": CALL, "content": [],
            "metadata": {"status": "running", "sessionID": CHILD}}),
    );

    until(&hub, "the follow-up cancellable", |call, _| stoppable(call)).await;
    let first = held_call(&hub, FIRST).await;
    assert_eq!(first["status"], "completed");
    assert_eq!(first["capabilities"], Value::Null);
}

#[tokio::test]
async fn a_subagents_call_names_no_terminal_to_cancel() {
    let (fake, hub) = running_subagent("2.4.0").await;

    let refused = hub
        .cancel_terminal(CancelTerminalRequest::new(SESSION, CALL))
        .await
        .expect_err("refused");

    assert_eq!(refused.code, -32602);
    assert_eq!(fake.job_cancels(), Vec::<String>::new());
}

async fn held_call(hub: &Hub, id: &str) -> Value {
    opened(hub, SESSION)
        .await
        .transcript
        .into_iter()
        .map(|entry| serde_json::to_value(&entry.body).expect("an entry"))
        .find(|body| body["toolCallId"] == id)
        .unwrap_or_default()
}

/// Two reads of the jobs begin and end after this is called.
async fn jobs_read_again(fake: &FakeOpenCode) {
    let reads = job_reads(fake);
    eventually("the jobs read again", || job_reads(fake) > reads + 2).await;
}

const FOLLOW_UP: &str = "call_follow_up";

#[tokio::test]
async fn a_follow_up_to_a_stopped_subagent_leaves_the_stopped_call_cancelled() {
    let (fake, hub) = running_subagent("2.4.0").await;
    hub.cancel_tool_call(CancelToolCallRequest::new(SESSION, CALL))
        .await
        .expect("the stop is accepted");

    fake.set_jobs(SESSION, vec![job("1", "subagent", "running")]);
    jobs_read_again(&fake).await;
    assert_eq!(held_call(&hub, CALL).await["status"], "cancelled");
    fake.emit(
        "session.tool.success",
        json!({"sessionID": SESSION, "id": FOLLOW_UP, "content": [],
            "metadata": {"status": "running", "sessionID": CHILD}}),
    );
    jobs_read_again(&fake).await;

    assert!(stoppable(&held_call(&hub, FOLLOW_UP).await));
    assert_eq!(held_call(&hub, CALL).await["status"], "cancelled");
}

#[tokio::test]
async fn a_failed_follow_up_leaves_the_running_subagents_call_cancellable() {
    let (fake, hub) = connected_to("2.4.0").await;
    hub.set_job_poll(POLL);
    let mut failed = subagent_part(FOLLOW_UP);
    failed["state"]["status"] = json!("error");
    failed["state"]["error"] = json!({"message": "Failed to prompt subagent"});
    fake.set_messages(
        SESSION,
        vec![
            json!({"id": "msg_1", "type": "user", "text": "read the parser", "time": {"created": 1}}),
            json!({"id": "msg_2", "type": "assistant", "time": {"created": 2},
                "content": [subagent_part(CALL), failed]}),
        ],
    );
    fake.set_jobs(SESSION, vec![job("1", "subagent", "running")]);
    open(&hub, SESSION).await;
    jobs_read_again(&fake).await;

    assert!(stoppable(&held_call(&hub, CALL).await));
    assert_eq!(held_call(&hub, FOLLOW_UP).await["status"], "failed");
}

#[tokio::test]
async fn a_history_read_that_fails_midway_leaves_the_follow_up_cancellable() {
    let (fake, hub) = connected_to("2.4.0").await;
    hub.set_job_poll(POLL);
    hub.set_reconnect_delay(Duration::from_millis(10));
    fake.set_messages(
        SESSION,
        vec![
            json!({"id": "msg_1", "type": "user", "text": "read the parser", "time": {"created": 1}}),
            json!({"id": "msg_2", "type": "assistant", "time": {"created": 2},
                "content": [subagent_part(CALL)]}),
            json!({"id": "msg_3", "type": "assistant", "time": {"created": 3},
                "content": [subagent_part(FOLLOW_UP)]}),
            json!({"id": "msg_4", "type": "idle", "outcome": "succeeded", "time": {"created": 4}}),
        ],
    );
    fake.set_jobs(SESSION, vec![job("1", "subagent", "running")]);
    open(&hub, SESSION).await;
    jobs_read_again(&fake).await;
    assert!(stoppable(&held_call(&hub, FOLLOW_UP).await));

    fake.set_message_page_size(2);
    fake.fail_later_message_pages(1);
    reread(&fake).await;
    jobs_read_again(&fake).await;

    assert!(stoppable(&held_call(&hub, FOLLOW_UP).await));
    assert_eq!(held_call(&hub, CALL).await["status"], "completed");
}
