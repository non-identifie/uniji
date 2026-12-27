//! Background work a session left running across the restart: kept tasks, their
//! calls and their shells' output.

use super::*;

const BACKGROUND_CALL: &str = "call_bg";
const BACKGROUND_TASK: &str = "task_bg";

pub(super) async fn background(state: &Arc<SharedState>, session_id: &str) -> Option<u32> {
    let listed = handle_request(
        ClientRequest::ListSessions(
            ListSessionsRequest::default()
                .archived(uniji_protocol::session::SessionArchiveFilter::Include),
        ),
        state,
    )
    .await
    .expect("a session list");
    serde_json::from_value::<ListSessionsResponse>(listed)
        .expect("decodes")
        .sessions
        .into_iter()
        .find(|session| session.id == session_id)
        .and_then(|session| session.uniji.background)
}

async fn shell_call_status(state: &Arc<SharedState>, session_id: &str) -> Option<String> {
    call_status(state, session_id, BACKGROUND_CALL).await
}

async fn call_status(state: &Arc<SharedState>, session_id: &str, call: &str) -> Option<String> {
    let transcript = state
        .sessions
        .lock()
        .await
        .get(session_id)
        .map(|entry| entry.transcript.clone())
        .expect("the session is listed");
    let entries = transcript.lock().await;
    entries.iter().find_map(|entry| {
        let body = serde_json::to_value(&entry.body).ok()?;
        (body["toolCallId"] == call)
            .then(|| body["status"].as_str().unwrap_or_default().to_string())
    })
}

pub(super) fn background_task_state(state: &str) -> serde_json::Value {
    serde_json::json!({
        "sessionUpdate": "async_task_state_update", "asyncTaskId": BACKGROUND_TASK, "state": state,
    })
}

/// A prompted turn that starts a background shell, as `run_in_background` does,
/// and ends cleanly while the shell runs on.
pub(super) async fn leave_background_shell(
    restart: &Restart,
    state: &Arc<SharedState>,
    id: &str,
) -> String {
    use agent_client_protocol::v1::schema::{
        ToolCall, ToolCallStatus, ToolCallUpdate, ToolCallUpdateFields,
    };
    let before = turn_ends(state, id).await;
    prompt_unanswered(state, id).await;
    until("the stub has the prompt", async || {
        !restart.kit.prompts.prompts().is_empty()
    })
    .await;
    let acp = acp_session_id(state, id).await;
    let wake = restart.wake();
    wake.say(
        &acp,
        SessionUpdate::ToolCall(ToolCall::new(BACKGROUND_CALL, "until …; do sleep 60; done")),
    )
    .expect("says");
    wake.raw(
        &acp,
        &serde_json::json!({
            "sessionUpdate": "async_task_spawned", "asyncTaskId": BACKGROUND_TASK,
            "name": "watch", "taskType": "shell", "description": "",
            "showInTranscript": false, "canStop": true, "toolCallId": BACKGROUND_CALL,
        }),
    )
    .expect("spawns");
    wake.say(
        &acp,
        SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
            BACKGROUND_CALL,
            ToolCallUpdateFields::new().status(ToolCallStatus::Completed),
        )),
    )
    .expect("detaches");
    restart.open_gate();
    until("the turn ends cleanly with the shell running", async || {
        turn_ends(state, id).await == before + 1
            && background(state, id).await == Some(1)
            && shell_call_status(state, id).await.as_deref() == Some("in_progress")
    })
    .await;
    acp
}

#[test]
fn background_work_outlives_the_restart_that_reads_it() {
    let restart = Restart::gated();
    let (id, acp, ended) = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        let acp = leave_background_shell(&restart, &state, &id).await;
        let ended = turn_ends(&state, &id).await;
        (id, acp, ended)
    });

    restart.second_daemon(async |state, report| {
        assert_eq!(report.bound, vec![id.clone()]);
        assert_eq!(background(&state, &id).await, Some(1));
        assert_eq!(status(&state, &id).await, SessionState::Idle);
        assert_eq!(
            shell_call_status(&state, &id).await.as_deref(),
            Some("in_progress")
        );
        assert_eq!(
            turn_ends(&state, &id).await,
            ended,
            "no turn closed as cancelled"
        );

        restart
            .wake()
            .raw(&acp, &background_task_state("completed"))
            .expect("completes");
        until("the work ends with its task", async || {
            background(&state, &id).await.is_none()
                && shell_call_status(&state, &id).await.as_deref() == Some("completed")
        })
        .await;

        restart.wake().start(&acp).expect("the agent wakes");
        until("the agent's own turn opens", async || {
            status(&state, &id).await == SessionState::Running
        })
        .await;
        restart.wake().end(&acp).expect("the agent's turn ends");
        until("the agent's own turn ends", async || {
            turn_ends(&state, &id).await == ended + 1
        })
        .await;
    });
}

#[test]
fn background_work_that_ended_while_no_daemon_listened_ends_from_the_replay() {
    let restart = Restart::gated();
    let (id, acp) = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        let acp = leave_background_shell(&restart, &state, &id).await;
        (id, acp)
    });
    restart
        .wake()
        .raw(&acp, &background_task_state("completed"))
        .expect("completes");

    restart.second_daemon(async |state, _| {
        until("the replayed end closes the work", async || {
            background(&state, &id).await.is_none()
                && shell_call_status(&state, &id).await.as_deref() == Some("completed")
        })
        .await;
    });
}

#[test]
fn background_work_a_lost_host_held_ends_with_it() {
    let restart = Restart::gated();
    let id = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        leave_background_shell(&restart, &state, &id).await;
        id
    });
    restart.lose_hosts();

    restart.second_daemon(async |state, _| {
        assert_eq!(background(&state, &id).await, None);
        assert_eq!(
            shell_call_status(&state, &id).await.as_deref(),
            Some("cancelled")
        );
    });
}

#[test]
fn a_running_call_no_kept_task_holds_ends_cancelled() {
    let restart = Restart::gated();
    let (id, ended) = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        leave_background_shell(&restart, &state, &id).await;
        let ended = turn_ends(&state, &id).await;
        (id, ended)
    });
    keep_task_on_disk(&restart, &id, "call_other");

    restart.second_daemon(async |state, _| {
        assert_eq!(turn_ends(&state, &id).await, ended, "no cut-off end");
        until("the call no task holds ends", async || {
            shell_call_status(&state, &id).await.as_deref() == Some("cancelled")
        })
        .await;
    });
}

#[test]
fn an_agents_own_turn_and_its_background_work_both_outlive_the_restart() {
    let restart = Restart::gated();
    let (id, ended) = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        let acp = leave_background_shell(&restart, &state, &id).await;
        restart.wake().start(&acp).expect("the agent starts a turn");
        until("the agent's own turn opens", async || {
            status(&state, &id).await == SessionState::Running
        })
        .await;
        let ended = turn_ends(&state, &id).await;
        (id, ended)
    });

    restart.second_daemon(async |state, _| {
        assert_eq!(
            turn_ends(&state, &id).await,
            ended,
            "the open turn stays open"
        );
        assert_eq!(status(&state, &id).await, SessionState::Running);
        assert_eq!(background(&state, &id).await, Some(1));
        assert_eq!(
            shell_call_status(&state, &id).await.as_deref(),
            Some("in_progress")
        );
    });
}

#[test]
fn a_call_the_agent_opens_while_no_daemon_listens_is_left_running() {
    let restart = Restart::gated();
    let (id, acp) = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        let acp = leave_background_shell(&restart, &state, &id).await;
        (id, acp)
    });
    restart
        .wake()
        .say(
            &acp,
            SessionUpdate::ToolCall(
                agent_client_protocol::v1::schema::ToolCall::new("call_new", "a fresh turn's call")
                    .status(agent_client_protocol::v1::schema::ToolCallStatus::InProgress),
            ),
        )
        .expect("says");

    restart.second_daemon(async |state, _| {
        until("the replayed call is in the transcript", async || {
            entries_json(&state, &id).await.contains("call_new")
        })
        .await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            call_status(&state, &id, "call_new").await.as_deref(),
            Some("in_progress"),
            "a fresh call is not swept"
        );
        assert_eq!(
            shell_call_status(&state, &id).await.as_deref(),
            Some("in_progress")
        );
    });
}

async fn terminal_text(state: &Arc<SharedState>, session_id: &str) -> String {
    let transcript = state
        .sessions
        .lock()
        .await
        .get(session_id)
        .map(|entry| entry.transcript.clone())
        .expect("the session is listed");
    let entries = transcript.lock().await;
    entries
        .iter()
        .find_map(|entry| match &entry.body {
            EntryBody::TerminalUpdate(terminal) => terminal.output.value().cloned(),
            _ => None,
        })
        .and_then(|output| data_encoding::BASE64.decode(output.data.as_bytes()).ok())
        .map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
        .unwrap_or_default()
}

#[test]
fn a_kept_shells_output_goes_on_from_where_the_restart_left_it() {
    let restart = Restart::gated();
    restart.open_gate();
    let output = restart.sessions_dir.with_file_name("task.output");
    std::fs::write(&output, "before|").expect("the shell's output");
    let (id, acp) = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        let acp = acp_session_id(&state, &id).await;
        let wake = restart.wake();
        wake.say(
            &acp,
            SessionUpdate::ToolCall(agent_client_protocol::v1::schema::ToolCall::new(
                BACKGROUND_CALL,
                "make watch &",
            )),
        )
        .expect("says");
        wake.raw(
            &acp,
            &serde_json::json!({
                "sessionUpdate": "async_task_spawned", "asyncTaskId": BACKGROUND_TASK,
                "name": "watch", "taskType": "shell", "description": "",
                "showInTranscript": false, "canStop": true, "toolCallId": BACKGROUND_CALL,
                "outputFilePath": output,
            }),
        )
        .expect("spawns");
        wake.end(&acp).expect("ends");
        until("the turn ends with the output read", async || {
            turn_ends(&state, &id).await == 1 && terminal_text(&state, &id).await == "before|"
        })
        .await;
        (id, acp)
    });
    std::fs::OpenOptions::new()
        .append(true)
        .open(&output)
        .and_then(|mut file| std::io::Write::write_all(&mut file, b"while down|"))
        .expect("output while no daemon listens");

    restart.second_daemon(async |state, report| {
        assert_eq!(report.bound, vec![id.clone()]);
        until("the output goes on, once", async || {
            terminal_text(&state, &id).await == "before|while down|"
        })
        .await;
        std::fs::OpenOptions::new()
            .append(true)
            .open(&output)
            .and_then(|mut file| std::io::Write::write_all(&mut file, b"after|"))
            .expect("output after the restart");
        restart
            .wake()
            .raw(&acp, &background_task_state("completed"))
            .expect("completes");
        until("the rest is read and the call ends", async || {
            terminal_text(&state, &id).await == "before|while down|after|"
                && shell_call_status(&state, &id).await.as_deref() == Some("completed")
        })
        .await;
    });
}

#[test]
fn a_kept_shells_cut_output_is_unchanged_by_a_restart() {
    let restart = Restart::gated();
    restart.open_gate();
    let output = restart.sessions_dir.with_file_name("task.output");
    let kept = "x".repeat(1 << 20);
    std::fs::write(&output, format!("{kept}{}", "left out|".repeat(1024)))
        .expect("the shell's output");
    let cut = format!("{kept}\n[output cut at 1 MiB]\n");
    let (id, acp) = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        let acp = acp_session_id(&state, &id).await;
        let wake = restart.wake();
        wake.say(
            &acp,
            SessionUpdate::ToolCall(agent_client_protocol::v1::schema::ToolCall::new(
                BACKGROUND_CALL,
                "make watch &",
            )),
        )
        .expect("says");
        wake.raw(
            &acp,
            &serde_json::json!({
                "sessionUpdate": "async_task_spawned", "asyncTaskId": BACKGROUND_TASK,
                "name": "watch", "taskType": "shell", "description": "",
                "showInTranscript": false, "canStop": true, "toolCallId": BACKGROUND_CALL,
                "outputFilePath": output,
            }),
        )
        .expect("spawns");
        wake.end(&acp).expect("ends");
        until("the turn ends with the output cut", async || {
            turn_ends(&state, &id).await == 1 && terminal_text(&state, &id).await == cut
        })
        .await;
        (id, acp)
    });
    std::fs::OpenOptions::new()
        .append(true)
        .open(&output)
        .and_then(|mut file| std::io::Write::write_all(&mut file, b"while down|"))
        .expect("output while no daemon listens");

    restart.second_daemon(async |state, report| {
        assert_eq!(report.bound, vec![id.clone()]);
        restart
            .wake()
            .raw(&acp, &background_task_state("completed"))
            .expect("completes");
        until("the call ends", async || {
            shell_call_status(&state, &id).await.as_deref() == Some("completed")
        })
        .await;
        until("the terminal exits", async || {
            entries_json(&state, &id)
                .await
                .contains(r#""exitStatus":{}"#)
        })
        .await;
        assert!(
            terminal_text(&state, &id).await == cut,
            "the resumed read appends nothing to a marked output"
        );
    });
}

async fn call_shows_its_terminal(state: &Arc<SharedState>, session_id: &str) -> bool {
    let transcript = state
        .sessions
        .lock()
        .await
        .get(session_id)
        .map(|entry| entry.transcript.clone())
        .expect("the session is listed");
    let entries = transcript.lock().await;
    entries.iter().any(|entry| {
        let body = serde_json::to_value(&entry.body).unwrap_or_default();
        body["toolCallId"] == BACKGROUND_CALL
            && body["content"].as_array().is_some_and(|content| {
                content
                    .iter()
                    .any(|item| item["terminalId"] == BACKGROUND_CALL)
            })
    })
}

#[test]
fn a_kept_shell_whose_terminal_never_opened_gets_one_on_resume() {
    let restart = Restart::gated();
    restart.open_gate();
    let output = restart.sessions_dir.with_file_name("task.output");
    std::fs::write(&output, "unseen|").expect("the shell's output");
    let id = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        let acp = acp_session_id(&state, &id).await;
        let wake = restart.wake();
        wake.say(
            &acp,
            SessionUpdate::ToolCall(agent_client_protocol::v1::schema::ToolCall::new(
                BACKGROUND_CALL,
                "make watch &",
            )),
        )
        .expect("says");
        wake.end(&acp).expect("ends");
        until("the turn ends", async || turn_ends(&state, &id).await == 1).await;
        id
    });
    let kept = serde_json::json!({"kind": "background", "tasks": [{
        "id": BACKGROUND_TASK, "state": "running", "toolCallId": BACKGROUND_CALL,
        "canStop": true, "shell": true, "outputFile": output,
    }]});
    let path = restart
        .sessions_dir
        .join(uniji_daemon::session_file::transcript_file_name(&id));
    std::fs::OpenOptions::new()
        .append(true)
        .open(path)
        .and_then(|mut file| std::io::Write::write_all(&mut file, format!("{kept}\n").as_bytes()))
        .expect("the task kept, its terminal not yet opened");

    restart.second_daemon(async |state, report| {
        assert_eq!(report.bound, vec![id.clone()]);
        until("the call shows the output", async || {
            terminal_text(&state, &id).await == "unseen|"
                && call_shows_its_terminal(&state, &id).await
        })
        .await;
    });
}

const CHILD: &str = "child-1";
const CHILD_CALL: &str = "subagent-child-1";

fn subagent_spawned() -> serde_json::Value {
    serde_json::json!({
        "sessionUpdate": "subagent_spawned", "subagentSessionId": CHILD,
        "name": "Explore", "task": "Map the parser", "capabilities": {},
    })
}

fn subagent_ended() -> serde_json::Value {
    serde_json::json!({
        "sessionUpdate": "subagent_state_update", "subagentSessionId": CHILD,
        "state": "completed",
    })
}

/// A prompted turn that launches a sub-agent and ends at its result while the
/// sub-agent runs on, as `backgroundSubagents` ends it.
async fn leave_sub_agent(restart: &Restart, state: &Arc<SharedState>, id: &str) -> String {
    let before = turn_ends(state, id).await;
    prompt_unanswered(state, id).await;
    until("the stub has the prompt", async || {
        !restart.kit.prompts.prompts().is_empty()
    })
    .await;
    let acp = acp_session_id(state, id).await;
    restart
        .wake()
        .raw(&acp, &subagent_spawned())
        .expect("spawns");
    restart.open_gate();
    until("the turn ends with the sub-agent running", async || {
        turn_ends(state, id).await == before + 1
            && background(state, id).await == Some(1)
            && call_status(state, id, CHILD_CALL).await.as_deref() == Some("in_progress")
    })
    .await;
    acp
}

fn steps(entries: &[uniji_protocol::entry::TranscriptEntry]) -> serde_json::Value {
    entries
        .iter()
        .find_map(|entry| {
            let body = serde_json::to_value(&entry.body).ok()?;
            (body["toolCallId"] == CHILD_CALL)
                .then(|| body["_meta"]["sh.uniji/toolCall"]["steps"].clone())
        })
        .unwrap_or_default()
}

async fn child_model(state: &Arc<SharedState>, root: &str) -> serde_json::Value {
    let (prefix, _) = root.rsplit_once(':').expect("an adapter's session id");
    let opened = uniji_daemon::ipc::handle_request(
        uniji_protocol::request::ClientRequest::OpenSession(
            uniji_protocol::session::OpenSessionRequest {
                session_id: format!("{prefix}:{CHILD}"),
                limit: None,
            },
        ),
        state,
    )
    .await
    .expect("the sub-agent opens");
    opened["configOptions"][0]["currentValue"].clone()
}

#[test]
fn a_sub_agent_outlives_the_restart_that_reads_it() {
    let restart = Restart::gated();
    let (id, acp) = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        let acp = leave_sub_agent(&restart, &state, &id).await;
        let model = serde_json::from_value(serde_json::json!({
            "sessionUpdate": "config_option_update",
            "configOptions": [{
                "id": "model", "name": "Model", "category": "model", "type": "select",
                "currentValue": "haiku", "options": [{"value": "haiku", "name": "Haiku 5.5"}],
            }],
        }))
        .expect("a config update");
        restart
            .wake()
            .say(CHILD, model)
            .expect("the child says its model");
        until("the child's model", async || {
            child_model(&state, &id).await == "haiku"
        })
        .await;
        (id, acp)
    });

    restart.second_daemon(async |state, _| {
        assert_eq!(background(&state, &id).await, Some(1));
        assert_eq!(status(&state, &id).await, SessionState::Idle);
        assert_eq!(child_model(&state, &id).await, "haiku");

        let transcript = state
            .sessions
            .lock()
            .await
            .get(&id)
            .map(|entry| entry.transcript.clone())
            .expect("the session is listed");
        restart
            .wake()
            .say(
                CHILD,
                SessionUpdate::ToolCall(agent_client_protocol::v1::schema::ToolCall::new(
                    "c1",
                    "git status",
                )),
            )
            .expect("the child works on");
        until("the child's call lands as a step", async || {
            steps(&transcript.lock().await).is_array()
        })
        .await;

        restart
            .wake()
            .raw(&acp, &subagent_ended())
            .expect("the child ends");
        until("the work ends with its child", async || {
            background(&state, &id).await.is_none()
                && call_status(&state, &id, CHILD_CALL).await.as_deref() == Some("completed")
        })
        .await;
    });
}

fn child_session(root: &str) -> String {
    let mut parts = root.splitn(3, ':');
    let (adapter, generation) = (
        parts.next().unwrap_or_default(),
        parts.next().unwrap_or_default(),
    );
    format!("{adapter}:{generation}:{CHILD}")
}

async fn open(state: &Arc<SharedState>, session_id: &str) -> Option<OpenSessionResponse> {
    let opened = handle_request(
        ClientRequest::OpenSession(OpenSessionRequest {
            session_id: session_id.to_string(),
            limit: None,
        }),
        state,
    )
    .await
    .ok()?;
    serde_json::from_value(opened).ok()
}

async fn listed(state: &Arc<SharedState>, session_id: &str) -> Option<SessionState> {
    let listed = handle_request(
        ClientRequest::ListSessions(ListSessionsRequest::default()),
        state,
    )
    .await
    .expect("a session list");
    serde_json::from_value::<ListSessionsResponse>(listed)
        .expect("decodes")
        .sessions
        .into_iter()
        .find(|session| session.id == session_id)
        .and_then(|session| session.uniji.state)
}

#[test]
fn a_sub_agents_session_outlives_the_restart() {
    let restart = Restart::gated();
    let (id, acp) = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        let acp = leave_sub_agent(&restart, &state, &id).await;
        let child = child_session(&id);
        assert_eq!(listed(&state, &child).await, Some(SessionState::Running));
        (id, acp)
    });
    let child = child_session(&id);

    restart.second_daemon(async |state, _| {
        assert_eq!(listed(&state, &child).await, Some(SessionState::Running));
        let opened = open(&state, &child).await.expect("the child reopens");
        assert_eq!(opened.state, SessionState::Running);
        let first = serde_json::to_value(&opened.transcript[0].body).unwrap_or_default();
        assert_eq!(first["sessionUpdate"], "session_message");
        assert_eq!(first["senderSessionId"], id.as_str());

        restart
            .wake()
            .say(
                CHILD,
                SessionUpdate::ToolCall(agent_client_protocol::v1::schema::ToolCall::new(
                    "c1",
                    "git status",
                )),
            )
            .expect("the child works on");
        until("the child's call lands in its own transcript", async || {
            open(&state, &child).await.is_some_and(|opened| {
                opened.transcript.iter().any(|entry| {
                    serde_json::to_value(&entry.body).is_ok_and(|body| body["toolCallId"] == "c1")
                })
            })
        })
        .await;

        let mut events = state.events_tx.subscribe();
        restart
            .wake()
            .raw(&acp, &subagent_ended())
            .expect("the child ends");
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                if let Ok(event) = events.recv().await
                    && let uniji_protocol::event::Event::SessionChanged(changed) = event.event
                    && changed.session.id == child
                    && changed.session.uniji.state == Some(SessionState::Idle)
                {
                    return;
                }
            }
        })
        .await
        .expect("the restored child's end is pushed");
        assert!(listed(&state, &child).await.is_none(), "it leaves the list");
        let ended = open(&state, &child)
            .await
            .expect("an ended child still opens");
        assert_eq!(ended.state, SessionState::Idle);
    });
}

#[test]
fn a_sub_agent_a_lost_host_held_ends_with_it() {
    let restart = Restart::gated();
    let id = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        leave_sub_agent(&restart, &state, &id).await;
        id
    });
    restart.lose_hosts();

    restart.second_daemon(async |state, _| {
        assert_eq!(background(&state, &id).await, None);
        assert_eq!(
            call_status(&state, &id, CHILD_CALL).await.as_deref(),
            Some("cancelled")
        );
    });
}

fn kept_in_file(restart: &Restart, id: &str, needle: &str) -> bool {
    let path = restart
        .sessions_dir
        .join(uniji_daemon::session_file::transcript_file_name(id));
    std::fs::read_to_string(path).is_ok_and(|file| file.contains(needle))
}

async fn call_text(state: &Arc<SharedState>, id: &str, call: &str) -> String {
    let Some(transcript) = state
        .sessions
        .lock()
        .await
        .get(id)
        .map(|entry| entry.transcript.clone())
    else {
        return String::new();
    };
    let held = transcript.lock().await;
    held.iter()
        .filter_map(|entry| serde_json::to_value(&entry.body).ok())
        .filter(|body| body["toolCallId"] == call)
        .filter_map(|body| body["content"].as_array().cloned())
        .flatten()
        .filter_map(|content| content["content"]["text"].as_str().map(str::to_string))
        .collect()
}

#[test]
fn a_sub_agents_report_outlives_the_restart_before_its_end() {
    let restart = Restart::gated();
    let (id, acp) = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        let acp = leave_sub_agent(&restart, &state, &id).await;
        restart
            .wake()
            .say(CHILD, said("The parser lives in src/parse.rs"))
            .expect("the child reports");
        until("the report is kept", async || {
            kept_in_file(&restart, &id, "src/parse.rs")
        })
        .await;
        (id, acp)
    });

    restart.second_daemon(async |state, _| {
        restart
            .wake()
            .raw(&acp, &subagent_ended())
            .expect("the child ends");
        until("the call ends with the report", async || {
            call_status(&state, &id, CHILD_CALL).await.as_deref() == Some("completed")
        })
        .await;
        assert!(
            call_text(&state, &id, CHILD_CALL)
                .await
                .contains("The parser lives in src/parse.rs")
        );
    });
}

#[test]
fn a_sub_agents_own_child_routes_to_its_call_after_the_restart() {
    const NESTED: &str = "child-2";
    let restart = Restart::gated();
    let id = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        leave_sub_agent(&restart, &state, &id).await;
        let nested = serde_json::json!({
            "sessionUpdate": "subagent_spawned", "subagentSessionId": NESTED,
            "name": "Explore", "task": "Read the lexer", "capabilities": {},
        });
        restart
            .wake()
            .raw(CHILD, &nested)
            .expect("the child spawns one");
        until("the nested child is kept", async || {
            kept_in_file(&restart, &id, NESTED)
        })
        .await;
        id
    });

    restart.second_daemon(async |state, _| {
        let transcript = state
            .sessions
            .lock()
            .await
            .get(&id)
            .map(|entry| entry.transcript.clone())
            .expect("the session is listed");
        restart
            .wake()
            .say(
                NESTED,
                SessionUpdate::ToolCall(agent_client_protocol::v1::schema::ToolCall::new(
                    "c2",
                    "cat src/lex.rs",
                )),
            )
            .expect("the nested child works on");
        until("its call lands as a step of the top call", async || {
            steps(&transcript.lock().await).is_array()
        })
        .await;
    });
}

#[test]
fn a_nested_sub_agent_that_ended_stays_ended_after_the_restart() {
    const NESTED: &str = "child-2";
    let restart = Restart::gated();
    let nested_id = |root: &str| child_session(root).replace(CHILD, NESTED);
    let id = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        leave_sub_agent(&restart, &state, &id).await;
        let wake = restart.wake();
        wake.raw(
            CHILD,
            &serde_json::json!({
                "sessionUpdate": "subagent_spawned", "subagentSessionId": NESTED,
                "name": "Explore", "task": "Read the lexer", "capabilities": {},
            }),
        )
        .expect("the child spawns one");
        until("the nested child is listed", async || {
            listed(&state, &nested_id(&id)).await == Some(SessionState::Running)
        })
        .await;
        wake.raw(
            CHILD,
            &serde_json::json!({
                "sessionUpdate": "subagent_state_update", "subagentSessionId": NESTED,
                "state": "completed",
            }),
        )
        .expect("the nested child ends");
        // A child leaves the list before its turn end is written.
        until("the nested child's end is kept", async || {
            listed(&state, &nested_id(&id)).await.is_none()
                && kept_in_file(&restart, &nested_id(&id), "_sh.uniji/turn_end")
        })
        .await;
        id
    });

    restart.second_daemon(async |state, _| {
        assert_eq!(
            listed(&state, &child_session(&id)).await,
            Some(SessionState::Running)
        );
        assert_eq!(listed(&state, &nested_id(&id)).await, None);
        let opened = open(&state, &nested_id(&id))
            .await
            .expect("the nested child reopens");
        assert_eq!(opened.state, SessionState::Idle);
    });
}
