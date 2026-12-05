//! Background work against a daemon: a call that outlives its turn is listed
//! as running, and says so once it has finished.

use ratatui::Terminal;
use ratatui::backend::TestBackend;
use serde_json::{Value, json};

use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{OpenSessionRequest, SessionId};
use uniji_tui::keymap::Action;
use uniji_tui::{Capabilities, Client, Shell};

use crate::support::settle;
use crate::transcript::{Daemon, draws, open_first, start_daemon};

const CALL: &str = "call_bg";
const TASK: &str = "task_bg";

/// The whole window, the view drawn over the panes.
fn text(shell: &Shell) -> String {
    let mut terminal = Terminal::new(TestBackend::new(120, 24)).expect("a terminal");
    terminal
        .draw(|frame| shell.draw(frame, Capabilities::FLOOR))
        .expect("draws");
    terminal.backend().to_string()
}

fn task_state(state: &str) -> Value {
    json!({"sessionUpdate": "async_task_state_update", "asyncTaskId": TASK, "state": state})
}

/// Whether the daemon's transcript of `id` has ended its turn with the call
/// still running.
async fn held(daemon: &Daemon, id: &str) -> bool {
    let opened = daemon
        .ask(ClientRequest::OpenSession(OpenSessionRequest {
            session_id: id.to_string(),
            limit: None,
        }))
        .await;
    let entries = opened["transcript"].as_array().cloned().unwrap_or_default();
    let ended = entries
        .iter()
        .any(|entry| entry["body"]["sessionUpdate"] == "_sh.uniji/turn_end");
    let running = entries.iter().any(|entry| {
        entry["body"]["toolCallId"] == CALL && entry["body"]["status"] == "in_progress"
    });
    opened["state"] == "idle" && ended && running
}

/// A session whose agent started a background shell and ended its turn, read
/// by a client with the session open.
async fn left_running(daemon: &Daemon) -> (SessionId, String, Client) {
    let id = daemon.session().await;
    let agent = daemon.agent_session(&id).await;
    daemon.raw(
        &agent,
        &json!({
            "sessionUpdate": "tool_call", "toolCallId": CALL, "title": "sleep 60",
            "kind": "execute", "status": "in_progress",
        }),
    );
    daemon.raw(
        &agent,
        &json!({
            "sessionUpdate": "async_task_spawned", "asyncTaskId": TASK, "name": "sleep 60",
            "taskType": "shell", "description": "", "showInTranscript": false,
            "canStop": true, "toolCallId": CALL,
        }),
    );
    daemon.raw(
        &agent,
        &json!({"sessionUpdate": "tool_call_update", "toolCallId": CALL, "status": "completed"}),
    );
    daemon.end(&agent);
    let mut ended = false;
    for _ in 0..500 {
        if held(daemon, &id).await {
            ended = true;
            break;
        }
        tokio::task::yield_now().await;
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(ended, "the turn did not end with its call held");

    let mut client = daemon.connect().await;
    open_first(&mut client).await;
    settle(&mut client, |shell| shell.offers(Action::Background)).await;
    (id, agent, client)
}

#[tokio::test(flavor = "multi_thread")]
async fn running_work_is_listed() {
    let daemon = start_daemon().await;
    let (_, _, mut client) = left_running(&daemon).await;
    assert!(
        draws(client.shell(), "1 running"),
        "the closed fold counts its held call: {:?}",
        crate::transcript::body(client.shell())
    );

    client.shell_mut().run(Action::Background);
    assert!(client.shell().showing_background());
    let drawn = text(client.shell());
    for said in [
        "Background work",
        "1 running",
        "sleep 60",
        "shell · running",
        "The agent wakes when they report.",
        "esc close",
    ] {
        assert!(drawn.contains(said), "{said}: {drawn}");
    }
    assert!(!drawn.contains("finished"), "{drawn}");

    client.shell_mut().run(Action::Background);
    assert!(!client.shell().showing_background());
}

#[tokio::test(flavor = "multi_thread")]
async fn finished_work_says_so() {
    let daemon = start_daemon().await;
    let (_, agent, mut client) = left_running(&daemon).await;
    client.shell_mut().run(Action::Background);

    daemon.raw(&agent, &task_state("completed"));
    settle(&mut client, |shell| text(shell).contains("shell · done")).await;
    let drawn = text(client.shell());
    assert!(drawn.contains("1 finished"), "{drawn}");
    assert!(drawn.contains("sleep 60"), "{drawn}");
    assert!(
        !drawn.contains("running"),
        "nothing is said to run once the server counts none: {drawn}"
    );
    assert!(client.shell().offers(Action::Background));
}
