//! A held session's background jobs on its row, against the fake server's `/api/experimental/job`.

use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::broadcast;
use uniji_opencode::Hub;
use uniji_opencode::testing::FakeOpenCode;
use uniji_protocol::event::Event;
use uniji_protocol::prompt::{CancelTerminalRequest, CancelToolCallRequest};
use uniji_protocol::session::{
    ArchiveSessionRequest, ListSessionsRequest, ListSessionsResponse, OpenSessionRequest,
    OpenSessionResponse,
};
use uniji_server::backend::Emitted;
use uniji_server::snapshot::SnapshotHold;

use crate::common::connected;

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
    let reply: Value = hub
        .list_sessions(
            ListSessionsRequest::default()
                .archived(uniji_protocol::session::SessionArchiveFilter::Include),
        )
        .await
        .expect("listed");
    serde_json::from_value::<ListSessionsResponse>(reply)
        .expect("a sessions result")
        .sessions
        .into_iter()
        .find(|session| session.id == SESSION)
        .expect("listed")
        .uniji
        .background
}

async fn open(hub: &Hub) {
    hub.open_session(
        OpenSessionRequest {
            session_id: SESSION.into(),
            limit: None,
        },
        &SnapshotHold::none(),
    )
    .await
    .expect("opened");
}

async fn changed_to(events: &mut broadcast::Receiver<Emitted>, wanted: Option<u32>) {
    loop {
        let (event, _) = tokio::time::timeout(Duration::from_secs(5), events.recv())
            .await
            .expect("the count within 5s")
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

    open(&hub).await;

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
    open(&hub).await;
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
    open(&hub).await;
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
    let reply = hub
        .open_session(
            OpenSessionRequest {
                session_id: SESSION.into(),
                limit: None,
            },
            &SnapshotHold::none(),
        )
        .await
        .expect("opened");
    let opened: OpenSessionResponse = serde_json::from_value(reply).expect("an opened session");
    let mut found = (Value::Null, Value::Null);
    for entry in opened.transcript {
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
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let (call, terminal) = call_and_terminal(hub).await;
        if holds(&call, &terminal) {
            return (call, terminal);
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{what} within 5s: call {call}, terminal {terminal}"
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

#[tokio::test]
async fn cancelling_a_background_shells_terminal_stops_it() {
    let (fake, hub) = connected().await;
    hub.set_job_poll(POLL);
    backgrounded(&fake);
    fake.set_shell_output(SHELL, "serving on :8080\n");
    fake.set_jobs(SESSION, vec![job("1", "shell", "running")]);
    open(&hub).await;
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
    open(&hub).await;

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
    open(&hub).await;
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

#[tokio::test]
async fn a_stopped_shell_keeps_its_end_and_terminal_across_a_history_read() {
    let (fake, hub) = connected().await;
    hub.set_job_poll(POLL);
    hub.set_reconnect_delay(Duration::from_millis(10));
    backgrounded(&fake);
    fake.set_shell_output(SHELL, "serving on :8080\n");
    fake.set_jobs(SESSION, vec![job("1", "shell", "running")]);
    open(&hub).await;
    until(&hub, "the shell followed", |call, _| {
        call["capabilities"] == json!({"cancel": {}})
    })
    .await;
    hub.cancel_tool_call(CancelToolCallRequest::new(SESSION, CALL))
        .await
        .expect("the stop is accepted");
    let streams = fake.event_streams();

    fake.drop_event_streams();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while fake.event_streams() <= streams {
        assert!(
            tokio::time::Instant::now() < deadline,
            "a reconnect within 5s"
        );
        tokio::time::sleep(POLL).await;
    }
    tokio::time::sleep(POLL * 5).await;

    let (call, _) = call_and_terminal(&hub).await;
    assert_eq!(call["status"], "cancelled");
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
async fn a_call_that_is_not_a_running_shell_cannot_be_cancelled() {
    let (fake, hub) = connected().await;
    backgrounded(&fake);
    open(&hub).await;

    let refused = hub
        .cancel_tool_call(CancelToolCallRequest::new(SESSION, CALL))
        .await
        .expect_err("refused");

    assert_eq!(refused.code, -32602);
    assert_eq!(fake.shell_removals(), Vec::<String>::new());
}
