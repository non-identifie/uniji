//! Turns Hermes starts, queues and loses, scripted past what the tape holds.

use crate::common;

use std::sync::Arc;

use serde_json::{Value, json};
use uniji_protocol::entry::EntryBody;
use uniji_protocol::envelope::{RpcError, error_code};
use uniji_protocol::event::Event;
use uniji_protocol::prompt::{ContentBlock, ImageContent, PromptRequest, PromptRequestExt};
use uniji_protocol::session::ListSessionsRequest;
use uniji_server::backend::Withdrawal;
use uniji_server::snapshot::SnapshotHold;

use common::{
    connected, event_frame, opened, runtime, seen, session, taped_rows, until, user_messages,
};

async fn status_of(hub: &uniji_hermes::Hub) -> Option<Value> {
    let listed = hub
        .list_sessions(ListSessionsRequest::default())
        .await
        .expect("lists");
    listed["sessions"]
        .as_array()
        .expect("sessions")
        .iter()
        .find(|row| row["sessionId"] == json!(session()))
        .map(|row| row["_meta"]["sh.uniji/session"]["state"].clone())
}

#[tokio::test]
async fn a_turn_hermes_starts_reads_as_running_and_can_be_cancelled() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    status_of(&hub).await;
    let mut events = hub.events();

    fake.push(event_frame("message.start", &json!({}), 1));
    let pushed = until(&mut events, |event| match event {
        Event::SessionChanged(changed) => changed.session.uniji.state.clone(),
        _ => None,
    })
    .await;

    assert_eq!(
        pushed,
        uniji_protocol::session::SessionState::Running,
        "the pushed row"
    );
    assert_eq!(status_of(&hub).await, Some(json!("running")));
    hub.cancel(common::cancel_params())
        .await
        .expect("a turn to cancel");
}

#[tokio::test]
async fn a_queued_prompt_is_recorded_when_its_turn_starts() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    let mut events = hub.events();
    fake.answer_next("prompt.submit", Ok(json!({"status": "streaming"})));
    fake.answer_next("prompt.submit", Ok(json!({"status": "queued"})));
    common::prompt(&hub, "first").await;
    fake.push(event_frame("message.start", &json!({}), 1));
    fake.push(event_frame(
        "session.usage",
        &json!({"usage": {"context_used": 10, "context_max": 100}}),
        2,
    ));
    until(&mut events, |event| {
        matches!(event, Event::SessionUsageChanged(_)).then_some(())
    })
    .await;
    let before = user_messages(&opened(&hub).await.transcript).len();
    let queued = {
        let hub = Arc::clone(&hub);
        tokio::spawn(async move {
            hub.prompt(
                PromptRequest::text(session(), "second"),
                Withdrawal::never(),
            )
            .await
        })
    };
    seen(&fake, "prompt.submit", 2).await;
    assert_eq!(user_messages(&opened(&hub).await.transcript).len(), before);

    fake.push(event_frame(
        "message.complete",
        &json!({"status": "complete"}),
        3,
    ));
    fake.store(vec![
        json!({"id": 9001, "role": "user", "content": "second", "active": 1}),
    ]);
    fake.push(event_frame("message.start", &json!({}), 4));
    queued.await.expect("joined").expect("accepted");

    let entries = opened(&hub).await.transcript;
    let kinds: Vec<&str> = entries
        .iter()
        .map(|entry| match entry.body {
            EntryBody::UserMessage(_) => "user",
            EntryBody::TurnEnd(_) => "end",
            _ => "other",
        })
        .collect();
    assert_eq!(kinds[kinds.len() - 3..], ["user", "end", "user"]);
    assert_eq!(
        entries
            .last()
            .and_then(|entry| entry.body.text())
            .as_deref(),
        Some("second")
    );
}

const STAGED: &str = "/tmp/upload_1.png";

/// Queues an image prompt captioned "second" behind a running turn, answering when its turn starts.
async fn queued_image_prompt(
    fake: &uniji_hermes::testing::FakeHermes,
    hub: &Arc<uniji_hermes::Hub>,
) -> tokio::task::JoinHandle<Result<Value, RpcError>> {
    fake.answer_next("prompt.submit", Ok(json!({"status": "streaming"})));
    fake.answer_next("prompt.submit", Ok(json!({"status": "queued"})));
    fake.answer_next(
        "image.attach_bytes",
        Ok(json!({"attached": true, "path": STAGED, "count": 1})),
    );
    let mut events = hub.events();
    common::prompt(hub, "first").await;
    fake.push(event_frame("message.start", &json!({}), 1));
    fake.push(event_frame(
        "session.usage",
        &json!({"usage": {"context_used": 10, "context_max": 100}}),
        2,
    ));
    until(&mut events, |event| {
        matches!(event, Event::SessionUsageChanged(_)).then_some(())
    })
    .await;
    let queued = {
        let hub = Arc::clone(hub);
        tokio::spawn(async move {
            let prompt = vec![
                ContentBlock::from("second".to_string()),
                ContentBlock::Image(ImageContent::new("iVBORw0KGgo=", "image/png")),
            ];
            hub.prompt(PromptRequest::new(session(), prompt), Withdrawal::never())
                .await
        })
    };
    seen(fake, "prompt.submit", 2).await;
    fake.push(event_frame(
        "message.complete",
        &json!({"status": "complete"}),
        3,
    ));
    queued
}

fn content_of(entry: &uniji_protocol::entry::TranscriptEntry) -> Value {
    let EntryBody::UserMessage(sent) = &entry.body else {
        panic!("expected a user message, got {:?}", entry.body);
    };
    serde_json::to_value(&sent.content).expect("content as JSON")
}

#[tokio::test]
async fn a_queued_prompt_s_image_is_linked_when_its_turn_starts() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    let queued = queued_image_prompt(&fake, &hub).await;

    fake.store(vec![json!({
        "id": 9001, "role": "user",
        "content": format!("second\n@image:{STAGED}\n[screenshot]"), "active": 1
    })]);
    fake.push(event_frame("message.start", &json!({}), 4));
    queued.await.expect("joined").expect("accepted");

    let entries = opened(&hub).await.transcript;
    let content = content_of(entries.last().expect("the queued prompt"));
    assert_eq!(content[0]["text"], "second");
    assert_eq!(content[1]["type"], "resource_link");
    assert_eq!(content[1]["mimeType"], "image/png");
}

#[tokio::test]
async fn another_client_s_image_prompt_of_the_same_caption_leaves_the_queued_one_waiting() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    let queued = queued_image_prompt(&fake, &hub).await;

    fake.store(vec![json!({
        "id": 9001, "role": "user", "content": "second\n@image:/tmp/upload_9.png\n[screenshot]", "active": 1
    })]);
    fake.push(event_frame("message.start", &json!({}), 4));
    let foreign = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let entries = opened(&hub).await.transcript;
            let last = entries.last().filter(|entry| {
                entry
                    .body
                    .text()
                    .is_some_and(|text| text.contains("upload_9"))
            });
            if let Some(last) = last {
                break content_of(last);
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the foreign prompt recorded");
    assert_eq!(
        foreign.as_array().map(Vec::len),
        Some(1),
        "no link on the foreign prompt"
    );
    assert!(!queued.is_finished());

    fake.push(event_frame(
        "message.complete",
        &json!({"status": "complete"}),
        5,
    ));
    fake.store(vec![
        json!({"id": 9002, "role": "user", "content": "second", "active": 1}),
    ]);
    fake.push(event_frame("message.start", &json!({}), 6));
    queued.await.expect("joined").expect("accepted");
    let entries = opened(&hub).await.transcript;
    let content = content_of(entries.last().expect("the queued prompt"));
    assert_eq!(content[1]["type"], "resource_link");
}

#[tokio::test]
async fn an_idle_reclaimed_session_reads_asleep_and_is_resumed_on_its_next_prompt() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    status_of(&hub).await;
    let mut events = hub.events();

    fake.push(json!({"jsonrpc": "2.0", "method": "event", "params": {
        "type": "session.reclaimed", "session_id": "",
        "payload": {"session_id": runtime(), "stored_session_id": session(), "reason": "idle_timeout"}
    }}));
    until(&mut events, |event| match event {
        Event::SessionChanged(changed) => Some(changed.session.status().clone()),
        _ => None,
    })
    .await;
    assert_eq!(status_of(&hub).await, Some(json!("_sh.uniji/asleep")));
    common::prompt(&hub, "again").await;

    let resumes = fake
        .requests()
        .iter()
        .filter(|request| request["method"] == "session.resume")
        .count();
    assert_eq!(resumes, 2);
}

#[tokio::test]
async fn a_prompt_to_a_runtime_hermes_forgot_resumes_and_is_sent_again() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    fake.answer_next("prompt.submit", Err((4001, "session not found")));

    hub.prompt(PromptRequest::text(session(), "hello"), Withdrawal::never())
        .await
        .expect("accepted after a resume");

    let count = |method: &str| {
        fake.requests()
            .iter()
            .filter(|request| request["method"] == method)
            .count()
    };
    assert_eq!((count("session.resume"), count("prompt.submit")), (2, 2));
}

#[tokio::test]
async fn a_prompt_retried_after_a_reclaimed_runtime_records_one_user_entry() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    fake.answer_next("prompt.submit", Err((4001, "session not found")));
    let mut events = hub.events();

    common::prompt(&hub, "hello").await;

    let mut sent = Vec::new();
    while let Ok((event, _)) = events.try_recv() {
        if let Event::TranscriptEntry(entry) = event
            && matches!(entry.entry.body, EntryBody::UserMessage(_))
            && entry.entry.body.text().as_deref() == Some("hello")
        {
            sent.push(entry.entry.id);
        }
    }
    assert_eq!(sent.len(), 1, "{sent:?}");
    let entries = opened(&hub).await.transcript;
    let held: Vec<_> = user_messages(&entries)
        .into_iter()
        .filter(|entry| entry.body.text().as_deref() == Some("hello"))
        .map(|entry| entry.id)
        .collect();
    assert_eq!(held, sent);
}

#[tokio::test]
async fn a_slow_resume_holds_up_no_prompt_to_another_session() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    fake.delay("session.resume");
    let slow = tokio::spawn({
        let hub = Arc::clone(&hub);
        async move {
            hub.open_session(
                uniji_protocol::session::OpenSessionRequest {
                    session_id: "slow".into(),
                    limit: None,
                },
                &SnapshotHold::none(),
            )
            .await
        }
    });
    seen(&fake, "session.resume", 2).await;

    let prompted = tokio::spawn({
        let hub = Arc::clone(&hub);
        async move { common::prompt(&hub, "meanwhile").await }
    });
    seen(&fake, "prompt.submit", 1).await;

    assert!(!slow.is_finished(), "the slow resume was answered");
    fake.release("session.resume");
    prompted.await.expect("prompted");
    let _ = slow.await.expect("opened");
}

#[tokio::test]
async fn a_prompt_to_a_session_hermes_does_not_know_is_unknown() {
    let (fake, hub) = connected().await;
    fake.answer_next("session.resume", Err((4007, "session not found")));

    let error = hub
        .prompt(PromptRequest::text("nobody", "hello"), Withdrawal::never())
        .await
        .expect_err("refused");

    assert_eq!(error, RpcError::unknown_session("nobody"));
}

#[tokio::test]
async fn events_that_beat_the_resume_reply_are_not_lost() {
    let tape = early_events_before_resume(common::TAPE);
    let fake = uniji_hermes::testing::FakeHermes::start(common::USERNAME, common::PASSWORD).await;
    fake.play(&tape);
    let hub = uniji_hermes::Hub::connect(uniji_hermes::Login {
        url: fake.url(),
        username: common::USERNAME.into(),
        password: common::PASSWORD.into(),
    })
    .await
    .expect("connects");

    let early = |entries: &[uniji_protocol::entry::TranscriptEntry]| {
        entries
            .iter()
            .any(|entry| entry.body.text().as_deref() == Some("early words"))
    };
    tokio::time::timeout(common::HANG_GUARD, async {
        while !early(&opened(&hub).await.transcript) {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the early words reach the transcript");
}

/// The tape with two events pushed ahead of the first resume reply.
fn early_events_before_resume(tape: &str) -> String {
    let mut out = Vec::new();
    let mut inserted = false;
    for line in tape.lines() {
        let parsed: Value = serde_json::from_str(line).unwrap_or(Value::Null);
        let is_resume_answer = !inserted
            && parsed["dir"] == "in"
            && parsed["frame"]["result"].get("session_key").is_some();
        if is_resume_answer {
            for (kind, payload, seq) in [
                ("message.start", json!({}), 90),
                ("message.delta", json!({"text": "early words"}), 91),
            ] {
                out.push(
                    json!({"dir": "in", "frame": event_frame(kind, &payload, seq)}).to_string(),
                );
            }
            inserted = true;
        }
        out.push(line.to_string());
    }
    out.join("\n")
}

#[tokio::test]
async fn a_turn_end_settles_an_approval_nobody_answered() {
    let (fake, hub) = connected().await;
    let fake = Arc::new(fake);
    opened(&hub).await;
    let mut events = hub.events();
    fake.push(event_frame("message.start", &json!({}), 1));
    common::until_running(&hub).await;
    let asking = Arc::clone(&fake);
    let _unanswered = tokio::spawn(async move {
        asking
            .ask(
                "srq-1",
                "approval",
                json!({"session_id": runtime(), "request_id": "req-1", "command": "ls",
                       "description": "List", "choices": ["once", "deny"]}),
            )
            .await
    });
    until(&mut events, |event| {
        matches!(event, Event::PermissionRequested(_)).then_some(())
    })
    .await;

    fake.push(event_frame(
        "message.complete",
        &json!({"status": "complete"}),
        2,
    ));
    let outcome = until(&mut events, |event| match event {
        Event::PermissionResolved(resolved) => Some(resolved.outcome.clone()),
        _ => None,
    })
    .await;

    assert_eq!(
        serde_json::to_value(outcome).expect("json")["outcome"],
        "cancelled"
    );
}

/// `docs/protocol/cancellation.md` § Pending permissions and elicitations leave with the turn
#[tokio::test]
async fn an_approval_asked_before_a_turn_outlives_its_end() {
    let (fake, hub) = connected().await;
    let fake = Arc::new(fake);
    opened(&hub).await;
    let mut events = hub.events();
    let asking = Arc::clone(&fake);
    let _unanswered = tokio::spawn(async move {
        asking
            .ask(
                "srq-1",
                "approval",
                json!({"session_id": runtime(), "request_id": "req-1", "command": "ls",
                       "description": "List", "choices": ["once", "deny"]}),
            )
            .await
    });
    until(&mut events, |event| {
        matches!(event, Event::PermissionRequested(_)).then_some(())
    })
    .await;

    fake.push(event_frame("message.start", &json!({}), 1));
    common::until_running(&hub).await;
    fake.push(event_frame(
        "message.complete",
        &json!({"status": "complete"}),
        2,
    ));
    until(&mut events, |event| match event {
        Event::StateUpdate(update) if update.stop_reason.is_some() => Some(()),
        _ => None,
    })
    .await;

    assert_eq!(opened(&hub).await.pending_permissions.len(), 1);
}

#[tokio::test]
async fn a_queued_prompt_lets_the_requests_behind_it_be_served() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    fake.answer_next("prompt.submit", Ok(json!({"status": "streaming"})));
    fake.answer_next("prompt.submit", Ok(json!({"status": "queued"})));
    common::prompt(&hub, "first").await;
    let (_withdraw, queued, withdrawal) = Withdrawal::new();
    let _prompting = {
        let hub = Arc::clone(&hub);
        tokio::spawn(async move {
            hub.prompt(PromptRequest::text(session(), "second"), withdrawal)
                .await
        })
    };

    let told = tokio::time::timeout(std::time::Duration::from_secs(2), queued).await;

    assert!(told.is_ok(), "the queued signal never came");
}

#[tokio::test]
async fn a_second_prompt_queued_before_the_first_turn_starts_waits_for_its_own_turn() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    let mut events = hub.events();
    fake.answer_next("prompt.submit", Ok(json!({"status": "streaming"})));
    fake.answer_next("prompt.submit", Ok(json!({"status": "queued"})));
    common::prompt(&hub, "first").await;
    let second = {
        let hub = Arc::clone(&hub);
        tokio::spawn(async move {
            hub.prompt(
                PromptRequest::text(session(), "second"),
                Withdrawal::never(),
            )
            .await
        })
    };
    seen(&fake, "prompt.submit", 2).await;
    let before = user_messages(&opened(&hub).await.transcript).len();

    fake.push(event_frame("message.start", &json!({}), 1));
    fake.push(event_frame(
        "session.usage",
        &json!({"usage": {"context_used": 10, "context_max": 100}}),
        2,
    ));
    until(&mut events, |event| {
        matches!(event, Event::SessionUsageChanged(_)).then_some(())
    })
    .await;
    assert_eq!(user_messages(&opened(&hub).await.transcript).len(), before);

    fake.push(event_frame(
        "message.complete",
        &json!({"status": "complete"}),
        3,
    ));
    fake.store(vec![
        json!({"id": 9001, "role": "user", "content": "second", "active": 1}),
    ]);
    fake.push(event_frame("message.start", &json!({}), 4));
    second.await.expect("joined").expect("accepted");
    let entries = opened(&hub).await.transcript;
    assert_eq!(
        entries
            .last()
            .and_then(|entry| entry.body.text())
            .as_deref(),
        Some("second")
    );
}

#[tokio::test]
async fn a_refused_prompt_is_not_retained() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    let before = user_messages(&opened(&hub).await.transcript).len();
    fake.answer_next("prompt.submit", Err((4010, "the agent is still building")));

    let refused = hub
        .prompt(PromptRequest::text(session(), "hello"), Withdrawal::never())
        .await;

    assert!(refused.is_err());
    assert_eq!(user_messages(&opened(&hub).await.transcript).len(), before);
    assert_eq!(
        opened(&hub).await.state,
        uniji_protocol::session::SessionState::Idle
    );
}

#[tokio::test]
async fn a_prompt_with_audio_or_nothing_is_refused_and_not_sent() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    let audio: uniji_protocol::prompt::ContentBlock =
        serde_json::from_value(json!({"type": "audio", "data": "AAAA", "mimeType": "audio/wav"}))
            .expect("an audio block");

    for prompt in [vec![audio], Vec::new()] {
        let error = hub
            .prompt(PromptRequest::new(session(), prompt), Withdrawal::never())
            .await
            .expect_err("refused");
        assert_eq!(error.code, error_code::INVALID_PARAMS);
    }

    assert!(
        fake.requests()
            .iter()
            .all(|request| request["method"] != "prompt.submit")
    );
}

#[tokio::test]
async fn a_reconnect_releases_the_sessions_of_the_socket_it_replaces() {
    for _ in 0..10 {
        let (fake, hub) = common::interruptible(common::TAPE).await;
        let mut events = hub.events();
        common::prompt(&hub, "run a shell call").await;
        common::until_tool_call(&mut events).await;

        fake.drop_connections();
        until(&mut events, |event| match event {
            Event::StateUpdate(update)
                if update.state == uniji_protocol::prompt::TurnState::Idle =>
            {
                Some(())
            }
            _ => None,
        })
        .await;
        let reopened = opened(&hub).await;

        let resumes = fake
            .requests()
            .iter()
            .filter(|request| request["method"] == "session.resume")
            .count();
        assert_eq!(resumes, 2, "served the session from before the drop");
        assert_eq!(reopened.state, uniji_protocol::session::SessionState::Idle);
    }
}

#[tokio::test]
async fn a_session_hermes_announces_reaches_clients() {
    let (fake, hub) = connected().await;
    status_of(&hub).await;
    let mut listed = taped_rows();
    listed.push(
        json!({"id": "brand-new", "title": "Fresh", "preview": "", "started_at": 1_793_300_000.0,
                       "message_count": 1, "source": "tui"}),
    );
    fake.answer_next("session.list", Ok(json!({"sessions": listed})));
    let mut events = hub.events();

    fake.push(json!({"jsonrpc": "2.0", "method": "event", "params": {
        "type": "sessions.changed", "session_id": "", "payload": {}
    }}));
    let announced = until(&mut events, |event| match event {
        Event::SessionChanged(changed) if changed.session.id == "brand-new" => {
            Some(changed.session.title.clone())
        }
        _ => None,
    })
    .await;

    assert_eq!(announced, "Fresh");
}

#[tokio::test]
async fn a_title_hermes_sets_reaches_the_row() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    status_of(&hub).await;
    let mut events = hub.events();

    fake.push(event_frame(
        "session.title",
        &json!({"session_id": session(), "title": "Renamed"}),
        1,
    ));
    let title = until(&mut events, |event| match event {
        Event::SessionChanged(changed) if changed.session.id == session() => {
            Some(changed.session.title.clone())
        }
        _ => None,
    })
    .await;

    assert_eq!(title, "Renamed");
}

fn admitted_frame(kind: &str, payload: &Value, seq: u64, admission: &str) -> Value {
    let mut frame = event_frame(kind, payload, seq);
    frame["params"]["admission_id"] = json!(admission);
    frame
}

/// A prompt the gateway admitted, whose turn starts before Hermes stores its row.
async fn admitted_turn(fake: &uniji_hermes::testing::FakeHermes, hub: &Arc<uniji_hermes::Hub>) {
    fake.answer_next(
        "prompt.submit",
        Ok(json!({"status": "queued", "admission_id": "adm-1", "execution_generation": null})),
    );
    let prompted = {
        let hub = Arc::clone(hub);
        tokio::spawn(async move {
            hub.prompt(
                PromptRequest::text(session(), "just a test"),
                Withdrawal::never(),
            )
            .await
        })
    };
    seen(fake, "prompt.submit", 1).await;
    let before = user_messages(&opened(hub).await.transcript).len();
    fake.push(admitted_frame("message.start", &json!({}), 1, "adm-1"));
    tokio::time::timeout(common::HANG_GUARD, async {
        while user_messages(&opened(hub).await.transcript).len() == before {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the prompt is recorded as its turn starts");
    fake.push(admitted_frame(
        "message.delta",
        &json!({"text": "received"}),
        2,
        "adm-1",
    ));
    fake.store(vec![
        json!({"id": 9001, "role": "user", "content": "just a test", "active": 1}),
        json!({"id": 9002, "role": "assistant", "content": "received", "active": 1}),
    ]);
    fake.push(admitted_frame(
        "message.complete",
        &json!({"text": "received", "status": "complete"}),
        3,
        "adm-1",
    ));
    tokio::time::timeout(common::HANG_GUARD, prompted)
        .await
        .expect("the prompt is answered once its turn starts")
        .expect("joined")
        .expect("accepted");
    tokio::time::timeout(common::HANG_GUARD, async {
        while status_of(hub).await == Some(json!("running")) {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the turn ends");
}

fn bodies(entries: &[uniji_protocol::entry::TranscriptEntry]) -> Vec<(&'static str, String)> {
    entries
        .iter()
        .filter_map(|entry| match &entry.body {
            EntryBody::UserMessage(_) => Some(("user", entry.body.text().unwrap_or_default())),
            EntryBody::AgentMessage(_) => Some(("agent", entry.body.text().unwrap_or_default())),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn an_admitted_prompt_is_recorded_before_its_reply_while_hermes_has_not_stored_it() {
    let (fake, hub) = connected().await;
    let before = bodies(&opened(&hub).await.transcript).len();

    admitted_turn(&fake, &hub).await;

    let after = bodies(&opened(&hub).await.transcript);
    assert_eq!(
        after[before..],
        [("user", "just a test".into()), ("agent", "received".into())]
    );
}

#[tokio::test]
async fn an_admitted_prompt_stored_at_its_turns_end_is_not_read_again_by_the_next_turn() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    admitted_turn(&fake, &hub).await;
    let before = user_messages(&opened(&hub).await.transcript).len();
    let mut events = hub.events();

    fake.push(event_frame("message.start", &json!({}), 4));
    fake.push(event_frame(
        "session.usage",
        &json!({"usage": {"context_used": 10, "context_max": 100}}),
        5,
    ));
    until(&mut events, |event| {
        matches!(event, Event::SessionUsageChanged(_)).then_some(())
    })
    .await;

    assert_eq!(user_messages(&opened(&hub).await.transcript).len(), before);
}

/// A turn the gateway runs for admission `adm-9`, which another client sent, listed as `pending`.
async fn another_clients_turn(
    fake: &uniji_hermes::testing::FakeHermes,
    hub: &Arc<uniji_hermes::Hub>,
    pending: Value,
) {
    fake.push(event_frame(
        "session.info",
        &json!({"pending": [pending], "running": false, "execution_generation": 3}),
        1,
    ));
    fake.push(admitted_frame("message.start", &json!({}), 2, "adm-9"));
    fake.push(admitted_frame(
        "message.delta",
        &json!({"text": "got it again"}),
        3,
        "adm-9",
    ));
    fake.push(admitted_frame(
        "message.complete",
        &json!({"text": "got it again", "status": "complete"}),
        4,
        "adm-9",
    ));
    tokio::time::timeout(common::HANG_GUARD, async {
        while !bodies(&opened(hub).await.transcript)
            .iter()
            .any(|(_, text)| text == "got it again")
        {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the reply is folded");
}

#[tokio::test]
async fn another_clients_admitted_prompt_is_recorded_before_its_reply_from_the_pending_list() {
    let (fake, hub) = connected().await;
    let before = bodies(&opened(&hub).await.transcript).len();

    another_clients_turn(
        &fake,
        &hub,
        json!({"admission_id": "adm-9", "text": "and again", "status": "queued", "automation": false}),
    )
    .await;

    assert_eq!(
        bodies(&opened(&hub).await.transcript)[before..],
        [
            ("user", "and again".into()),
            ("agent", "got it again".into())
        ]
    );
}

#[tokio::test]
async fn an_automation_admission_is_not_recorded_as_a_prompt() {
    let (fake, hub) = connected().await;
    let before = bodies(&opened(&hub).await.transcript).len();

    another_clients_turn(
        &fake,
        &hub,
        json!({"admission_id": "adm-9", "text": "a process finished", "status": "queued", "automation": true}),
    )
    .await;

    assert_eq!(
        bodies(&opened(&hub).await.transcript)[before..],
        [("agent", "got it again".into())]
    );
}
