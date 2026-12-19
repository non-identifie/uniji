//! Hermes' approval requests as Uniji protocol permissions, against the recorded tape.
//!
//! The scenarios are scripted from the contract in
//! `tui_gateway/contracts/server_requests.py`; the tape holds one approval recorded
//! with `approvals.mode` set to `manual`, which a test pins the scripts against.

use crate::common;

use std::sync::Arc;
use std::time::Duration;

use insta::assert_json_snapshot;
use serde_json::{Value, json};
use uniji_hermes::testing::FakeHermes;
use uniji_protocol::event::Event;
use uniji_protocol::permission::{PermissionRequestedNotification, RespondPermissionRequest};
use uniji_server::backend::Backend;

use common::{connected, opened, runtime, session, until};

fn approval(choices: &[&str]) -> Value {
    json!({
        "session_id": runtime(),
        "request_id": "req-1",
        "command": "rm -rf /tmp/scratch",
        "description": "Delete a directory",
        "choices": choices,
    })
}

fn asked_by(
    fake: &Arc<FakeHermes>,
    id: &'static str,
    method: &'static str,
    params: Value,
) -> tokio::task::JoinHandle<Value> {
    let fake = Arc::clone(fake);
    tokio::spawn(async move { fake.ask(id, method, params).await })
}

async fn requested(
    events: &mut tokio::sync::broadcast::Receiver<uniji_server::backend::Emitted>,
) -> PermissionRequestedNotification {
    until(events, |event| match event {
        Event::PermissionRequested(asked) => Some(asked.clone()),
        _ => None,
    })
    .await
}

fn selected(option: &str) -> uniji_protocol::entry::v2::RequestPermissionOutcome {
    serde_json::from_value(json!({"outcome": "selected", "optionId": option})).expect("an outcome")
}

#[test]
fn a_recorded_approval_has_the_fields_the_scripts_use() {
    let frames: Vec<Value> = common::TAPE
        .lines()
        .skip(1)
        .map(|line| serde_json::from_str::<Value>(line).expect("tape line")["frame"].clone())
        .collect();
    let asked = frames
        .iter()
        .find(|frame| frame["method"] == "approval")
        .expect("a recorded approval");
    let scripted = approval(&["once"]);

    for key in [
        "session_id",
        "request_id",
        "command",
        "description",
        "choices",
    ] {
        assert!(asked["params"].get(key).is_some(), "{key} is recorded");
        assert!(scripted.get(key).is_some(), "{key} is scripted");
    }
    assert_eq!(
        asked["params"]["choices"],
        json!(["once", "session", "always", "deny"])
    );
    let withdrawn: Vec<&str> = frames
        .iter()
        .filter(|frame| frame["params"]["type"] == "request.cancel")
        .map(|frame| {
            frame["params"]["payload"]["reason"]
                .as_str()
                .expect("reason")
        })
        .collect();
    assert_eq!(withdrawn, ["interrupted", "session_closed"]);
    assert!(
        frames
            .iter()
            .all(|frame| frame["params"]["type"] != "approval.cancelled"),
        "approval.cancelled never arrives for a dashboard approval"
    );
}

#[tokio::test]
async fn an_approval_reaches_the_client_and_the_choice_goes_back() {
    let (fake, hub) = connected().await;
    let fake = Arc::new(fake);
    opened(&hub).await;
    let mut events = hub.events();
    let answer = asked_by(
        &fake,
        "srq-1",
        "approval",
        approval(&["once", "session", "always", "deny"]),
    );

    let asked = requested(&mut events).await;
    let options: Vec<String> = asked
        .options
        .iter()
        .map(|option| option.option_id.to_string())
        .collect();
    hub.respond_permission(RespondPermissionRequest {
        permission_id: asked.permission_id.clone(),
        outcome: selected("once"),
    })
    .await
    .expect("answered");

    assert_eq!(options, ["once", "session", "always", "deny"]);
    assert_eq!(asked.session_id, session());
    assert_eq!(
        uniji_server::question_id::minted(&session(), &asked.permission_id),
        Some("hermes-req-1"),
        "docs/protocol/permissions.md § A question's id"
    );
    assert_eq!(asked.title, "Delete a directory");
    let _snapshots = common::snapshots().bind_to_scope();
    assert_json_snapshot!(answer.await.expect("joined"));
}

/// `docs/protocol/permissions.md` § The subject's call
#[tokio::test]
async fn an_approvals_own_call_ends_with_its_answer() {
    for (choice, status) in [("once", "completed"), ("deny", "cancelled")] {
        let (fake, hub) = connected().await;
        let fake = Arc::new(fake);
        opened(&hub).await;
        let mut events = hub.events();
        let answer = asked_by(&fake, "srq-1", "approval", approval(&["once", "deny"]));
        let asked = requested(&mut events).await;

        hub.respond_permission(RespondPermissionRequest {
            permission_id: asked.permission_id.clone(),
            outcome: selected(choice),
        })
        .await
        .expect("answered");
        answer.await.expect("joined");

        assert_eq!(
            call_rows(&opened(&hub).await),
            [json!([asked.permission_id, status])],
            "{choice}"
        );
    }
}

fn call_rows(opened: &impl serde::Serialize) -> Vec<Value> {
    serde_json::to_value(opened).expect("encodes")["transcript"]
        .as_array()
        .expect("entries")
        .iter()
        .filter(|entry| entry["body"]["sessionUpdate"] == "tool_call_update")
        .map(|entry| json!([entry["body"]["toolCallId"], entry["body"]["status"]]))
        .collect()
}

/// The tape's order: Hermes starts the `terminal` call, then asks about its command.
#[tokio::test]
async fn an_approval_of_a_running_command_names_that_call_and_adds_none() {
    let (fake, hub) = connected().await;
    let fake = Arc::new(fake);
    opened(&hub).await;
    let mut events = hub.events();
    fake.push(common::event_frame("message.start", &json!({}), 1));
    fake.push(common::event_frame(
        "tool.start",
        &json!({"tool_id": "toolu_1", "name": "terminal",
            "context": "rm -rf /tmp/scratch", "args": {"command": "rm -rf /tmp/scratch"}}),
        2,
    ));
    tokio::time::timeout(Duration::from_secs(5), async {
        while call_rows(&opened(&hub).await).is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the call is folded");

    let answer = asked_by(&fake, "srq-1", "approval", approval(&["once", "deny"]));
    let asked = requested(&mut events).await;
    hub.respond_permission(RespondPermissionRequest {
        permission_id: asked.permission_id.clone(),
        outcome: selected("once"),
    })
    .await
    .expect("answered");
    answer.await.expect("joined");

    assert_eq!(
        serde_json::to_value(&asked.subject).expect("encodes")["toolCall"]["toolCallId"],
        "toolu_1"
    );
    assert_eq!(
        call_rows(&opened(&hub).await),
        [json!(["toolu_1", "in_progress"])]
    );
}

/// `docs/protocol/permissions.md` § The subject's call
#[tokio::test]
async fn an_approvals_own_call_ends_with_the_socket_that_asked() {
    let (fake, hub) = connected().await;
    let fake = Arc::new(fake);
    opened(&hub).await;
    let mut events = hub.events();
    let _unanswered = asked_by(&fake, "srq-1", "approval", approval(&["once", "deny"]));
    requested(&mut events).await;

    fake.drop_connections();

    until(&mut events, |event| match event {
        Event::TranscriptUpdate(update) => {
            (serde_json::to_value(&update.body).expect("encodes")["status"] == "cancelled")
                .then_some(())
        }
        _ => None,
    })
    .await;
}

#[tokio::test]
async fn a_withdrawn_approval_settles_as_cancelled() {
    let (fake, hub) = connected().await;
    let fake = Arc::new(fake);
    opened(&hub).await;
    let mut events = hub.events();
    let _unanswered = asked_by(&fake, "srq-1", "approval", approval(&["once", "deny"]));
    requested(&mut events).await;

    fake.push(json!({"jsonrpc": "2.0", "method": "event", "params": {
        "type": "request.cancel", "session_id": "",
        "payload": {"id": "srq-1", "method": "approval", "reason": "timeout"}
    }}));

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

/// No turn runs, so the approval is background work's: `docs/protocol/session-state.md` § State.
#[tokio::test]
async fn an_approval_waiting_with_no_turn_running_leaves_idle_and_reads_needs_user() {
    let (fake, hub) = connected().await;
    let fake = Arc::new(fake);
    opened(&hub).await;
    hub.list_sessions(uniji_protocol::session::ListSessionsRequest::default())
        .await
        .expect("lists");
    let mut events = hub.events();
    let _unanswered = asked_by(&fake, "srq-1", "approval", approval(&["once", "deny"]));
    requested(&mut events).await;

    let listed = hub
        .list_sessions(uniji_protocol::session::ListSessionsRequest::default())
        .await
        .expect("lists");

    let row = listed["sessions"]
        .as_array()
        .expect("sessions")
        .iter()
        .find(|row| row["sessionId"] == json!(session()))
        .map(|row| row["_meta"]["sh.uniji/session"].clone())
        .expect("listed");
    assert_eq!(row["state"], json!("idle"));
    assert_eq!(row["needsUser"], json!(uniji_server::state::BACKGROUND_ASK));
}

#[tokio::test]
async fn an_approval_that_offers_nothing_is_refused_unraised() {
    let (fake, hub) = connected().await;
    let fake = Arc::new(fake);
    opened(&hub).await;
    let mut events = hub.events();

    let answer = fake.ask("srq-1", "approval", approval(&[])).await;

    assert_eq!(answer["error"]["code"], -32602);
    let raised = tokio::time::timeout(Duration::from_millis(100), requested(&mut events)).await;
    assert!(raised.is_err(), "raised an approval with no options");
}

#[tokio::test]
async fn an_unknown_desktop_request_is_refused_at_once() {
    let (fake, hub) = connected().await;
    opened(&hub).await;

    let answer = tokio::time::timeout(Duration::from_secs(1), fake.ask("srq-1", "tour", json!({})))
        .await
        .expect("answered at once");

    assert_eq!(answer["error"]["code"], 4404);
}

#[tokio::test]
async fn the_backend_trait_answers_an_unknown_permission() {
    let (_fake, hub) = connected().await;

    let error = Backend::respond_permission(
        hub.as_ref(),
        RespondPermissionRequest {
            permission_id: "nobody-asked".into(),
            outcome: selected("once"),
        },
    )
    .await
    .expect_err("refused");

    assert_eq!(
        error.code,
        uniji_protocol::envelope::error_code::UNKNOWN_PERMISSION
    );
}

fn resumed_waiting_on(request: &str) -> Value {
    json!({
        "session_id": runtime(),
        "messages": [],
        "running": true,
        "open_requests": [{"id": request, "method": "approval", "params": approval(&["once", "deny"])}],
    })
}

#[tokio::test]
async fn an_approval_still_open_on_resume_is_raised() {
    let (fake, hub) = connected().await;
    fake.answer_next("session.resume", Ok(resumed_waiting_on("srq-7")));
    let mut events = hub.events();

    opened(&hub).await;
    let asked = requested(&mut events).await;
    hub.respond_permission(RespondPermissionRequest {
        permission_id: asked.permission_id.clone(),
        outcome: selected("deny"),
    })
    .await
    .expect("answered");

    assert_eq!(asked.session_id, session());
    common::until_reply(&fake, "srq-7").await;
    let _snapshots = common::snapshots().bind_to_scope();
    assert_json_snapshot!(fake.replies());
}

#[tokio::test]
async fn an_approval_asked_on_a_dropped_socket_is_answered_on_the_one_that_raised_it_again() {
    let (fake, hub) = connected().await;
    let fake = Arc::new(fake);
    opened(&hub).await;
    let mut events = hub.events();
    let _unanswered = asked_by(&fake, "srq-1", "approval", approval(&["once", "deny"]));
    let first = requested(&mut events).await;

    fake.drop_connections();
    until(&mut events, |event| {
        matches!(event, Event::PermissionResolved(_)).then_some(())
    })
    .await;
    let stale = hub
        .respond_permission(RespondPermissionRequest {
            permission_id: first.permission_id.clone(),
            outcome: selected("once"),
        })
        .await
        .expect_err("the socket that asked is gone");
    fake.answer_next("session.resume", Ok(resumed_waiting_on("srq-1")));
    opened(&hub).await;
    let again = requested(&mut events).await;
    hub.respond_permission(RespondPermissionRequest {
        permission_id: again.permission_id.clone(),
        outcome: selected("once"),
    })
    .await
    .expect("answered");

    assert_eq!(
        stale.code,
        uniji_protocol::envelope::error_code::UNKNOWN_PERMISSION
    );
    assert_eq!(
        stale.data,
        Some(json!({"outcome": {"outcome": "cancelled"}}))
    );
    assert_eq!(again.permission_id, first.permission_id);
    common::until_reply(&fake, "srq-1").await;
    let answered: Vec<u64> = fake
        .replies()
        .into_iter()
        .filter(|(_, reply)| reply["id"] == "srq-1")
        .map(|(socket, _)| socket)
        .collect();
    assert_eq!(answered, [2]);
}
