//! What an editor declaring `subagents` is sent of a session's sub-agents and of another
//! session's messages, and what one declaring none is not.

use uniji_daemon::testing::{ELICITATION_CALL_ID, PromptLog, Wake, waking_stub_runner};
use uniji_protocol::prompt::{PromptRequest, PromptRequestExt as _};

use super::*;

/// A session whose stub agent reports sub-agents, in a turn held open.
struct Delegating {
    fixture: Fixture,
    wake: Wake,
    prompts: PromptLog,
    session: String,
    acp: String,
    _sessions: tempfile::TempDir,
}

impl Delegating {
    async fn new() -> Self {
        let wake = Wake::new();
        let gate = Gate::closed();
        let prompts = PromptLog::new();
        let runner = waking_stub_runner(
            "stub",
            Some(gate.clone()),
            CancelLog::new(),
            wake.clone(),
            prompts.clone(),
            None,
        );
        let sessions = tempfile::tempdir().expect("tempdir");
        let (state, _) = harness_at(
            sessions.path().to_path_buf(),
            vec![("default".to_string(), runner)],
        );
        let fixture = Fixture::serving(state, gate).await;
        let created = handle_request(
            ClientRequest::NewSession(NewSessionRequest::default()),
            &fixture.state,
        )
        .await
        .expect("a session");
        let session = serde_json::from_value::<NewSessionResponse>(created)
            .expect("decodes")
            .session_id
            .to_string();
        let acp = fixture
            .state
            .sessions
            .lock()
            .await
            .get(&session)
            .and_then(|entry| entry.acp_session_id.clone())
            .expect("bound");
        Self {
            fixture,
            wake,
            prompts,
            session,
            acp,
            _sessions: sessions,
        }
    }

    /// The id the daemon serves the agent's `child` under.
    fn child(&self, child: &str) -> String {
        let (prefix, _) = self.session.rsplit_once(':').expect("a scoped id");
        format!("{prefix}:{child}")
    }

    fn spawn(&self, parent: Option<&str>, child: &str, task: &str) {
        let spawned = json!({
            "sessionUpdate": "subagent_spawned", "subagentSessionId": child, "name": "Explore",
            "task": task, "prompt": format!("{task}, please"), "capabilities": {"cancel": {}},
        });
        self.wake
            .raw(parent.unwrap_or(&self.acp), &spawned)
            .expect("the stub is up");
    }

    fn end(&self, parent: Option<&str>, child: &str, state: &str) {
        let ended = json!({"sessionUpdate": "subagent_state_update", "subagentSessionId": child,
            "state": state});
        self.wake
            .raw(parent.unwrap_or(&self.acp), &ended)
            .expect("the stub is up");
    }

    fn say(&self, child: &str, text: &str) {
        let said = json!({"sessionUpdate": "agent_message_chunk", "messageId": format!("m-{text}"),
            "content": {"type": "text", "text": text}});
        self.wake.raw(child, &said).expect("the stub is up");
    }

    fn call(&self, child: &str, id: &str) {
        let call = json!({"sessionUpdate": "tool_call", "toolCallId": id, "title": "Which?"});
        self.wake.raw(child, &call).expect("the stub is up");
    }

    fn opening(&self) -> Value {
        json!({"sessionId": self.session, "cwd": self.fixture.cwd, "mcpServers": []})
    }

    /// A turn the gate holds open.
    async fn prompted(&self) {
        let params = PromptRequest::text(self.session.clone(), "research this".to_string());
        let state = Arc::clone(&self.fixture.state);
        tokio::spawn(async move {
            handle_request(ClientRequest::Prompt(params), &state)
                .await
                .expect("the prompt is taken");
        });
        self.until_handed().await;
    }

    /// Until the agent holds the prompt: the daemon records a sub-agent's call only inside a turn.
    async fn until_handed(&self) {
        for _ in 0..500 {
            if !self.prompts.prompts().is_empty() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("the agent never took the prompt");
    }

    /// Until the daemon serves `child` with `text` in its transcript.
    async fn until_kept(&self, child: &str, text: &str) {
        until_kept(&self.fixture.state, &self.child(child), text).await;
    }
}

/// The `session/update` params up to `id`'s answer.
async fn updates_before(editor: &mut Editor, id: &str) -> Vec<Value> {
    let (seen, answer) = editor.params_until(id).await;
    assert!(answer.get("error").is_none(), "{answer}");
    seen
}

fn position(seen: &[Value], found: impl Fn(&str, &Value) -> bool) -> usize {
    seen.iter()
        .position(|params| {
            found(
                params["sessionId"].as_str().expect("a session id"),
                &params["update"],
            )
        })
        .unwrap_or_else(|| panic!("not sent: {seen:#?}"))
}

fn announces(update: &Value, child: &str) -> bool {
    update["sessionUpdate"] == "subagent_update" && update["sessionId"] == child
}

fn names(update: &Value, child: &str) -> bool {
    update["content"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|item| item["type"] == "session" && item["sessionId"] == child)
}

/// A sub-agent is announced on its parent before anything else names it, its own updates carry
/// its id, one it starts is announced on it, and its end is a state on its parent.
#[tokio::test(flavor = "multi_thread")]
async fn a_sub_agent_reaches_an_editor_declaring_them_live() {
    let root = Delegating::new().await;
    let (first, nested) = (root.child("child-1"), root.child("child-2"));
    let mut process = root.fixture.bridge();
    let mut editor = Editor::showing(&mut process, json!({"subagents": {}})).await;
    editor.call("session/load", root.opening()).await;
    let prompt = editor
        .send(
            "session/prompt",
            json!({"sessionId": root.session, "prompt": [{"type": "text", "text": "research"}]}),
        )
        .await;
    root.until_handed().await;

    root.spawn(None, "child-1", "Map the parser");
    root.say("child-1", "mapping");
    root.spawn(Some("child-1"), "child-2", "Read the lexer");
    root.say("child-2", "reading");
    root.end(Some("child-1"), "child-2", "cancelled");
    root.end(None, "child-1", "completed");
    let seen = updates_until(&mut editor, |_, update| {
        announces(update, &first) && update["state"]["state"] == "idle"
    })
    .await;

    let announced = position(&seen, |on, update| {
        on == root.session && announces(update, &first)
    });
    let update = &seen[announced]["update"];
    assert_eq!(update["title"], "Map the parser", "{update}");
    let running = position(&seen, |on, update| {
        on == root.session
            && announces(update, &first)
            && update["state"] == json!({"state": "running"})
    });
    let update = &seen[running]["update"];
    assert_eq!(update["capabilities"], json!({"cancel": {}}), "{update}");
    let delegated = position(&seen, |on, update| {
        on == first && update["sessionUpdate"] == "session_message"
    });
    let message = &seen[delegated]["update"];
    assert_eq!(message["senderSessionId"], root.session, "{message}");
    assert_eq!(
        message["content"][0]["text"], "Map the parser, please",
        "{message}"
    );
    let call = position(&seen, |on, update| {
        on == root.session && update["sessionUpdate"] == "tool_call" && names(update, &first)
    });
    let said = position(&seen, |on, update| on == first && speaks(update, "mapping"));
    assert!(announced < delegated && delegated < said, "{seen:#?}");
    assert!(announced < call, "{seen:#?}");

    let under = position(&seen, |on, update| {
        on == first && announces(update, &nested)
    });
    let its_first = position(&seen, |on, _| on == nested);
    assert!(under < its_first, "{seen:#?}");
    position(&seen, |on, update| {
        on == nested && speaks(update, "reading")
    });
    position(&seen, |on, update| on == first && names(update, &nested));
    position(&seen, |on, update| {
        on == first
            && announces(update, &nested)
            && update["state"] == json!({"state": "idle", "stopReason": "cancelled"})
    });
    let last = &seen[seen.len() - 1];
    assert_eq!(last["sessionId"], root.session, "{last}");
    assert_eq!(
        last["update"]["state"],
        json!({"state": "idle", "stopReason": "end_turn"}),
        "{last}"
    );

    root.fixture.gate.open();
    let answered = loop {
        let message = editor.next().await;
        if message["id"] == prompt.as_str() {
            break message;
        }
    };
    assert_eq!(answered["result"]["stopReason"], "end_turn", "{answered}");
}

/// A load replays each sub-agent, ended or live, before its answer, and says what holds now
/// after it. A resume announces the live ones again and replays nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_load_replays_sub_agents_and_a_resume_announces_the_live_ones() {
    let root = Delegating::new().await;
    let (ended, live, nested) = (
        root.child("child-1"),
        root.child("child-2"),
        root.child("child-3"),
    );
    root.prompted().await;
    root.spawn(None, "child-1", "Map the parser");
    root.say("child-1", "mapped");
    root.end(None, "child-1", "completed");
    root.spawn(None, "child-2", "Read the lexer");
    root.spawn(Some("child-2"), "child-3", "Count the tokens");
    root.say("child-3", "counting");
    root.until_kept("child-3", "counting").await;
    root.until_kept("child-1", "turn_end").await;

    let mut process = root.fixture.bridge();
    let mut editor = Editor::showing(&mut process, json!({"subagents": {}})).await;
    let load = editor.send("session/load", root.opening()).await;
    let replayed = updates_before(&mut editor, &load).await;
    for (parent, child, title, said) in [
        (&root.session, &ended, "Map the parser", Some("mapped")),
        (&root.session, &live, "Read the lexer", None),
        (&live, &nested, "Count the tokens", Some("counting")),
    ] {
        let announced = position(&replayed, |on, update| {
            on == parent && announces(update, child)
        });
        let update = &replayed[announced]["update"];
        assert_eq!(update["title"], title, "{update}");
        let call = position(&replayed, |on, update| on == parent && names(update, child));
        let its_first = position(&replayed, |on, _| on == child);
        assert!(announced < call && announced < its_first, "{replayed:#?}");
        let said_first = position(&replayed, |on, update| {
            on == child && update["sessionUpdate"] != "subagent_update"
        });
        assert_eq!(
            replayed[said_first]["update"]["sessionUpdate"], "session_message",
            "{replayed:#?}"
        );
        if let Some(text) = said {
            position(&replayed, |on, update| on == child && speaks(update, text));
        }
    }
    assert!(
        replayed.iter().all(|params| {
            params["update"]["sessionUpdate"] != "subagent_update"
                || (params["update"].get("state").is_none()
                    && params["update"].get("capabilities").is_none())
        }),
        "a replayed state is not current: {replayed:#?}"
    );

    let mut current = std::collections::HashMap::new();
    while current.len() < 3 {
        let seen = updates_until(&mut editor, |_, update| {
            update["sessionUpdate"] == "subagent_update"
        })
        .await;
        let update = seen[seen.len() - 1]["update"].clone();
        let child = update["sessionId"].as_str().unwrap_or_default().to_owned();
        current.insert(child, update);
    }
    assert_eq!(
        current[&ended]["state"],
        json!({"state": "idle", "stopReason": "end_turn"})
    );
    for child in [&live, &nested] {
        assert_eq!(current[child]["state"], json!({"state": "running"}));
        assert_eq!(current[child]["capabilities"], json!({"cancel": {}}));
    }

    let mut process = root.fixture.bridge();
    let mut editor = Editor::showing(&mut process, json!({"subagents": {}})).await;
    let resume = editor.send("session/resume", root.opening()).await;
    let announced = updates_before(&mut editor, &resume).await;
    let parent = position(&announced, |on, update| {
        on == root.session && announces(update, &live) && update["state"]["state"] == "running"
    });
    let below = position(&announced, |on, update| {
        on == live && announces(update, &nested) && update["state"]["state"] == "running"
    });
    assert!(parent < below, "{announced:#?}");
    assert_eq!(announced.len(), 2, "{announced:#?}");
    root.say("child-3", "more");
    updates_until(&mut editor, |on, update| {
        on == nested && speaks(update, "more")
    })
    .await;
}

/// An editor declaring no `subagents` gets a session's own updates alone; one declaring them may
/// send nothing for a sub-agent but its cancel, and lists none.
#[tokio::test(flavor = "multi_thread")]
async fn a_sub_agent_is_not_an_editors_session() {
    let root = Delegating::new().await;
    let child = root.child("child-1");
    let mut process = root.fixture.bridge();
    let mut editor = Editor::showing(&mut process, json!({})).await;
    editor.call("session/load", root.opening()).await;
    root.prompted().await;
    root.spawn(None, "child-1", "Map the parser");
    root.say("child-1", "mapping");
    root.until_kept("child-1", "mapping").await;
    record(&root.fixture.state, &root.session, message("last")).await;
    let seen = updates_until(&mut editor, |_, update| speaks(update, "last")).await;
    assert!(
        seen.iter()
            .all(|params| params["sessionId"] == root.session.as_str()),
        "{seen:#?}"
    );
    assert!(
        seen.iter().all(|params| {
            params["update"]["sessionUpdate"] != "subagent_update"
                && !names(&params["update"], &child)
        }),
        "{seen:#?}"
    );

    let mut process = root.fixture.bridge();
    let mut editor = Editor::showing(&mut process, json!({"subagents": {}})).await;
    let load = json!({"sessionId": child, "cwd": root.fixture.cwd, "mcpServers": []});
    let id = editor.send("session/load", load).await;
    let (_, refused) = editor.until(&id).await;
    assert_eq!(refused["error"]["code"], -32602, "{refused}");
    let (_, listed) = editor.call("session/list", json!({})).await;
    assert!(
        !listed.to_string().contains(&child) && listed.to_string().contains(&root.session),
        "{listed}"
    );
    editor.call("session/load", root.opening()).await;
    for (method, params) in [
        (
            "session/prompt",
            json!({"sessionId": child, "prompt": [{"type": "text", "text": "go"}]}),
        ),
        (
            "session/load",
            json!({"sessionId": child, "cwd": root.fixture.cwd, "mcpServers": []}),
        ),
        ("session/close", json!({"sessionId": child})),
    ] {
        let id = editor.send(method, params).await;
        let (_, refused) = editor.until(&id).await;
        assert_eq!(refused["error"]["code"], -32602, "{method}: {refused}");
    }
}

/// A fork's history holds its source's calls: a sub-agent one names stays the source's.
#[tokio::test(flavor = "multi_thread")]
async fn a_copied_call_does_not_take_its_sources_sub_agent() {
    let root = Delegating::new().await;
    let child = root.child("child-1");
    root.prompted().await;
    root.spawn(None, "child-1", "Map the parser");
    root.end(None, "child-1", "completed");
    root.until_kept("child-1", "turn_end").await;

    let mut process = root.fixture.bridge();
    let mut editor = Editor::showing(&mut process, json!({"subagents": {}})).await;
    let copy = new_session(&root.fixture, &mut editor).await;
    record(
        &root.fixture.state,
        &copy,
        json!({"sessionUpdate": "tool_call_update", "toolCallId": "copied", "kind": "think",
            "title": "Map the parser", "content": [{"type": "session", "sessionId": child}]}),
    )
    .await;
    let load = json!({"sessionId": copy, "cwd": root.fixture.cwd, "mcpServers": []});
    let load = editor.send("session/load", load).await;
    let replayed = updates_before(&mut editor, &load).await;
    position(&replayed, |on, update| on == copy && names(update, &child));
    assert!(
        !replayed
            .iter()
            .any(|params| announces(&params["update"], &child)),
        "{replayed:#?}"
    );

    let load = editor.send("session/load", root.opening()).await;
    let replayed = updates_before(&mut editor, &load).await;
    position(&replayed, |on, update| {
        on == root.session && announces(update, &child)
    });
}

/// A live sub-agent whose own parent ended is announced under that parent, which no list holds.
#[tokio::test(flavor = "multi_thread")]
async fn a_resume_announces_the_ended_parent_of_a_live_sub_agent() {
    let root = Delegating::new().await;
    let (top, middle, worker) = (
        root.child("child-1"),
        root.child("child-2"),
        root.child("child-3"),
    );
    root.prompted().await;
    root.spawn(None, "child-1", "Coordinate");
    root.spawn(Some("child-1"), "child-2", "Delegate");
    root.spawn(Some("child-2"), "child-3", "Work");
    root.end(Some("child-1"), "child-2", "completed");
    root.until_kept("child-2", "turn_end").await;

    let mut process = root.fixture.bridge();
    let mut editor = Editor::showing(&mut process, json!({"subagents": {}})).await;
    let resume = editor.send("session/resume", root.opening()).await;
    let announced = updates_before(&mut editor, &resume).await;
    let order = [(&root.session, &top), (&top, &middle), (&middle, &worker)].map(|(on, child)| {
        position(&announced, |at, update| {
            at == on && announces(update, child)
        })
    });
    assert!(order.is_sorted(), "{announced:#?}");
    let ended = &announced[order[1]]["update"];
    assert!(ended.get("state").is_none(), "{ended}");
    root.say("child-3", "working");
    updates_until(&mut editor, |on, update| {
        on == worker && speaks(update, "working")
    })
    .await;
}

/// The daemon asks a sub-agent's question on its root; the editor is asked it on the sub-agent.
#[tokio::test(flavor = "multi_thread")]
async fn a_sub_agents_permission_is_asked_on_the_sub_agent() {
    let root = Delegating::new().await;
    let child = root.child("child-1");
    let mut process = root.fixture.bridge();
    let mut editor = Editor::showing(&mut process, json!({"subagents": {}})).await;
    editor.call("session/load", root.opening()).await;
    root.prompted().await;
    root.spawn(None, "child-1", "Map the parser");
    root.call("child-1", ELICITATION_CALL_ID);
    updates_until(&mut editor, |on, update| {
        on == child && update["toolCallId"] == ELICITATION_CALL_ID
    })
    .await;
    root.wake.ask_permission("child-1").expect("the stub is up");
    let asked = editor.asked("session/request_permission").await;
    assert_eq!(asked["params"]["sessionId"], child, "{asked}");
    editor
        .answer(
            &asked,
            json!({"outcome": {"outcome": "selected", "optionId": "allow"}}),
        )
        .await;
    for _ in 0..500 {
        if root.wake.permission_answers() == ["allow"] {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the sub-agent was never answered");
}

/// A prompt another session's agent sent, and what it grows by, live and on a load.
#[tokio::test(flavor = "multi_thread")]
async fn another_sessions_message_reaches_an_editor_declaring_subagents() {
    let fixture = Fixture::new().await;
    let mut declaring = fixture.bridge();
    let mut shows = Editor::on(&mut declaring);
    shows.initialize_showing(json!({"subagents": {}})).await;
    let session = new_session(&fixture, &mut shows).await;
    let opening = json!({"sessionId": session, "cwd": fixture.cwd, "mcpServers": []});
    let mut plain = fixture.bridge();
    let mut blind = Editor::on(&mut plain);
    blind.initialize().await;
    blind.call("session/load", opening.clone()).await;

    let sent = record(
        &fixture.state,
        &session,
        json!({"sessionUpdate": "session_message", "messageId": "m-7",
            "senderSessionId": "another", "content": [{"type": "text", "text": "Fix the login"}]}),
    )
    .await;
    append(
        &fixture.state,
        &session,
        sent,
        json!({"type": "text", "text": " redirect"}),
    )
    .await;
    record(&fixture.state, &session, message("done")).await;

    let live = updates_until(&mut shows, |_, update| speaks(update, "done")).await;
    let message = &live[position(&live, |_, update| {
        update["sessionUpdate"] == "session_message"
    })];
    assert_eq!(message["update"]["messageId"], "m-7", "{message}");
    assert_eq!(message["update"]["senderSessionId"], "another", "{message}");
    assert_eq!(
        message["update"]["content"][0]["text"], "Fix the login",
        "{message}"
    );
    let chunk = &live[position(&live, |_, update| {
        update["sessionUpdate"] == "session_message_chunk"
    })];
    assert_eq!(chunk["update"]["messageId"], "m-7", "{chunk}");
    assert_eq!(chunk["update"]["content"]["text"], " redirect", "{chunk}");

    let unseen = updates_until(&mut blind, |_, update| speaks(update, "done")).await;
    assert_eq!(unseen.len(), 1, "{unseen:#?}");

    let mut again = fixture.bridge();
    let mut loading = Editor::on(&mut again);
    loading.initialize_showing(json!({"subagents": {}})).await;
    let (replayed, _) = loading.call("session/load", opening).await;
    let replayed = of_kind(&replayed, "session_message");
    assert_eq!(replayed.len(), 1, "{replayed:?}");
    assert!(
        replayed[0]["content"].to_string().contains("redirect"),
        "{replayed:?}"
    );
}
