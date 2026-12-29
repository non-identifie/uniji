//! Approvals and questions: raised from the journal, answered by `respondToApproval` and
//! `respondToQuestion` on the item's revision, and resolved when another client answers first.

use serde_json::{Value, json};
use uniji_orca::Hub;
use uniji_orca::testing::FakeOrca;
use uniji_protocol::elicitation::RespondElicitationRequest;
use uniji_protocol::error_code;
use uniji_protocol::event::Event;
use uniji_protocol::permission::RespondPermissionRequest;
use uniji_protocol::prompt::TurnState;
use uniji_protocol::session::SessionState;
use uniji_server::backend::Backend as _;
use uniji_server::state::BACKGROUND_ASK;

use crate::common::{
    connected, heard, message, opened, pairs, read, rows, session_id, turn, until,
};

fn pending() -> Value {
    json!({"state": "pending", "selectedOptionId": null, "resolvedBy": null, "resolvedAt": null})
}

fn approval() -> Value {
    json!({"itemId": "ap1", "body": {"kind": "approval", "title": "Bash", "detail": "rm -rf build",
        "options": [
            {"id": "yes", "label": "Allow", "intent": "allow_once"},
            {"id": "always", "label": "Always allow", "intent": "allow_always"},
            {"id": "no", "label": "Deny", "intent": "reject_once"},
        ],
        "resolution": pending()}})
}

fn question() -> Value {
    json!({"itemId": "q1", "body": {"kind": "question", "question": "Before I start", "options": [],
    "resolution": pending(),
    "questions": [
        {"id": "colour", "question": "Which colour?", "multiSelect": false,
         "options": [{"id": "red", "label": "Red"}, {"id": "blue", "label": "Blue"}],
         "freeTextQuestionId": "colour"},
        {"id": "sizes", "question": "Which sizes?", "multiSelect": true,
         "options": [{"id": "s", "label": "S"}, {"id": "m", "label": "M"}]},
    ]}})
}

fn permission_id(item: &str) -> String {
    format!("{}/{item}", session_id())
}

fn answered(option: &str) -> RespondPermissionRequest {
    serde_json::from_value(json!({"permissionId": permission_id("ap1"),
        "outcome": {"outcome": "selected", "optionId": option}}))
    .expect("an answer")
}

fn permission_entry(opened: &uniji_protocol::session::OpenSessionResponse) -> Value {
    opened
        .transcript
        .iter()
        .map(|entry| serde_json::to_value(&entry.body).expect("serialises"))
        .find(|body| body["sessionUpdate"] == "_sh.uniji/permission")
        .expect("a permission entry")
}

#[tokio::test]
async fn an_approval_answered_here_names_its_revision_and_resolves() {
    let fake = FakeOrca::start().await;
    fake.journal(
        &session_id(),
        vec![message("u0", "user", "Clean up"), approval()],
    );
    let hub = connected(&fake).await;

    let open = opened(&hub).await;
    let [asked] = open.pending_permissions.as_slice() else {
        panic!("one pending approval, not {:?}", open.pending_permissions);
    };
    let asked = serde_json::to_value(asked).expect("serialises");
    assert_eq!(asked["permissionId"], permission_id("ap1"));
    assert_eq!(asked["description"], "rm -rf build");
    let kinds: Vec<&str> = asked["options"]
        .as_array()
        .expect("options")
        .iter()
        .map(|option| option["kind"].as_str().expect("a kind"))
        .collect();
    assert_eq!(kinds, ["allow_once", "allow_always", "reject_once"]);
    assert_eq!(
        hub.pending_questions(&session_id()).await.permissions.len(),
        1
    );

    hub.respond_permission(answered("always"))
        .await
        .expect("answered");

    let [sent] = fake
        .requests("agentSession.respondToApproval")
        .try_into()
        .unwrap();
    assert_eq!(sent["itemId"], "ap1");
    assert_eq!(sent["expectedRevision"], 1);
    assert_eq!(sent["optionId"], "always");
    assert_eq!(sent["envelope"]["sessionId"], session_id());
    let open = opened(&hub).await;
    assert_eq!(open.pending_permissions.len(), 0);
    assert_eq!(
        permission_entry(&open)["outcome"],
        json!({"outcome": "selected", "optionId": "always"})
    );
}

#[tokio::test]
async fn an_approval_answered_elsewhere_resolves_here_and_refuses_a_late_answer() {
    let fake = FakeOrca::start().await;
    fake.journal(&session_id(), vec![approval()]);
    let hub = connected(&fake).await;
    opened(&hub).await;
    let mut events = hub.greet().await;

    let mut answered_elsewhere = approval();
    answered_elsewhere["body"]["resolution"] = json!({"state": "resolved",
        "selectedOptionId": "no", "resolvedBy": "phone", "resolvedAt": 2});
    fake.write(&session_id(), vec![answered_elsewhere]);

    let Event::PermissionResolved(resolved) = heard(&mut events, |event| {
        matches!(event, Event::PermissionResolved(_))
    })
    .await
    else {
        unreachable!();
    };
    assert_eq!(resolved.permission_id, permission_id("ap1"));
    assert_eq!(
        serde_json::to_value(&resolved.outcome).unwrap(),
        json!({"outcome": "selected", "optionId": "no"})
    );
    assert_eq!(opened(&hub).await.pending_permissions.len(), 0);

    let late = hub
        .respond_permission(answered("yes"))
        .await
        .expect_err("already answered");
    assert!(late.message.contains("ap1"), "{late:?}");
    assert_eq!(fake.requests("agentSession.respondToApproval").len(), 0);
}

#[tokio::test]
async fn an_approval_answered_by_a_client_that_beat_this_one_reads_as_answered() {
    let fake = FakeOrca::start().await;
    fake.journal(&session_id(), vec![approval()]);
    let hub = connected(&fake).await;
    opened(&hub).await;
    let mut answered_unseen = approval();
    answered_unseen["body"]["resolution"] = json!({"state": "resolved",
        "selectedOptionId": "yes", "resolvedBy": "window", "resolvedAt": 2});
    fake.write_unseen(&session_id(), vec![answered_unseen.clone()]);

    let responding = hub.respond_permission(answered("no"));
    let catching_up = async {
        until(|| !fake.requests("agentSession.respondToApproval").is_empty()).await;
        fake.write(&session_id(), vec![answered_unseen]);
    };
    let (refused, ()) = tokio::join!(responding, catching_up);
    let refused = refused.expect_err("the host refused a stale revision");

    assert_eq!(refused.code, error_code::UNKNOWN_PERMISSION, "{refused:?}");
    let answered_with = refused.data.expect("the answer that won")["outcome"].take();
    assert_eq!(
        answered_with,
        json!({"outcome": "selected", "optionId": "yes"})
    );
    assert_eq!(fake.requests("agentSession.respondToApproval").len(), 1);
}

#[tokio::test]
async fn a_dismissed_approval_cancels_its_prompt() {
    let fake = FakeOrca::start().await;
    fake.journal(&session_id(), vec![approval()]);
    let hub = connected(&fake).await;
    opened(&hub).await;

    hub.respond_permission(
        serde_json::from_value(json!({"permissionId": permission_id("ap1"),
            "outcome": {"outcome": "cancelled"}}))
        .unwrap(),
    )
    .await
    .expect("dismissed");

    let [cancel] = fake.requests("agentSession.cancel").try_into().unwrap();
    assert_eq!(
        cancel["prompt"],
        json!({"itemId": "ap1", "expectedRevision": 1})
    );
    assert_eq!(opened(&hub).await.pending_permissions.len(), 0);
}

#[tokio::test]
async fn a_question_is_a_form_answered_by_respond_to_question() {
    let fake = FakeOrca::start().await;
    fake.journal(&session_id(), vec![question()]);
    let hub = connected(&fake).await;

    let open = opened(&hub).await;
    let [asked] = open.pending_elicitations.as_slice() else {
        panic!("one pending question, not {:?}", open.pending_elicitations);
    };
    let asked = serde_json::to_value(asked).expect("serialises");
    let id = asked["elicitationId"].as_str().expect("an id").to_string();
    assert_eq!(asked["message"], "Before I start");
    let properties = &asked["requestedSchema"]["properties"];
    assert_eq!(properties["colour"]["type"], "string");
    assert_eq!(properties["colour_other"]["title"], "Other");
    assert_eq!(properties["sizes"]["type"], "array");

    let answer: RespondElicitationRequest = serde_json::from_value(json!({
        "elicitationId": id,
        "response": {"action": "accept",
            "content": {"colour_other": "teal", "sizes": ["s", "m"]}},
    }))
    .unwrap();
    hub.respond_elicitation(answer).await.expect("answered");

    let [sent] = fake
        .requests("agentSession.respondToQuestion")
        .try_into()
        .unwrap();
    assert_eq!(sent["itemId"], "q1");
    assert_eq!(sent["expectedRevision"], 1);
    assert_eq!(
        sent["answers"],
        json!([
            {"questionId": "colour", "optionIds": [], "other": "teal"},
            {"questionId": "sizes", "optionIds": ["s", "m"]},
        ])
    );
    let open = opened(&hub).await;
    assert_eq!(open.pending_elicitations.len(), 0);
}

#[tokio::test]
async fn a_question_answered_elsewhere_resolves_with_its_answers() {
    let fake = FakeOrca::start().await;
    fake.journal(&session_id(), vec![question()]);
    let hub = connected(&fake).await;
    opened(&hub).await;
    let mut events = hub.greet().await;

    let mut answered = question();
    answered["body"]["resolution"] = json!({"state": "resolved",
        "selectedOptionId": "question-group:", "resolvedBy": "window", "resolvedAt": 2,
        "answers": [{"questionId": "colour", "optionIds": ["red"]},
            {"questionId": "sizes", "optionIds": ["m"]}]});
    fake.write(&session_id(), vec![answered]);

    let Event::ElicitationResolved(resolved) = heard(&mut events, |event| {
        matches!(event, Event::ElicitationResolved(_))
    })
    .await
    else {
        unreachable!();
    };
    assert_eq!(
        serde_json::to_value(&resolved.response).unwrap(),
        json!({"action": "accept", "content": {"colour": "red", "sizes": ["m"]}})
    );
    assert_eq!(opened(&hub).await.pending_elicitations.len(), 0);
}

#[tokio::test]
async fn an_ask_during_a_turn_makes_the_session_require_action_until_answered() {
    let fake = FakeOrca::start().await;
    fake.journal(&session_id(), vec![turn("t1", "running")]);
    let hub = connected(&fake).await;
    opened(&hub).await;
    let mut events = hub.greet().await;

    fake.write(&session_id(), vec![approval()]);
    heard(&mut events, |event| {
        matches!(event, Event::StateUpdate(update)
            if update.state == TurnState::RequiresAction)
    })
    .await;
    assert_eq!(opened(&hub).await.state, SessionState::RequiresAction);

    hub.respond_permission(answered("yes"))
        .await
        .expect("answered");
    heard(&mut events, |event| {
        matches!(event, Event::StateUpdate(update)
            if update.state == TurnState::Running)
    })
    .await;
    assert_eq!(opened(&hub).await.state, SessionState::Running);
}

fn of_agent(mut item: Value) -> Value {
    item["agentId"] = json!("agent-7");
    item
}

fn roster() -> Value {
    json!({"itemId": "ro1", "body": {"kind": "message", "role": "system", "blocks": [
        {"type": "subagent-group", "groupId": "g1",
         "agents": [{"id": "agent-7", "label": "Explore", "state": "working"}]},
    ]}})
}

fn reply() -> Value {
    of_agent(message("sub1", "assistant", "Looking"))
}

#[tokio::test]
async fn a_sub_agents_approval_is_raised_in_its_root_and_answered_on_its_revision() {
    let fake = FakeOrca::start().await;
    fake.journal(
        &session_id(),
        vec![
            message("u0", "user", "Clean up"),
            turn("turn1", "running"),
            roster(),
            reply(),
            of_agent(approval()),
        ],
    );
    let hub = connected(&fake).await;

    let open = opened(&hub).await;

    assert_eq!(open.state, SessionState::RequiresAction);
    let [asked] = open.pending_permissions.as_slice() else {
        panic!("one pending approval, not {:?}", open.pending_permissions);
    };
    assert_eq!(
        asked.description.as_deref(),
        Some("Asked by the sub-agent Explore\n\nrm -rf build")
    );
    let kinds: Vec<String> = read(&open).into_iter().map(|(kind, _)| kind).collect();
    assert_eq!(kinds, ["user_message", "_sh.uniji/permission"]);

    hub.respond_permission(answered("yes"))
        .await
        .expect("answered");
    let [sent] = fake
        .requests("agentSession.respondToApproval")
        .try_into()
        .unwrap();
    assert_eq!(sent["itemId"], "ap1");
    assert_eq!(sent["expectedRevision"], 1);
}

#[tokio::test]
async fn a_sub_agents_question_is_raised_in_its_root_and_answered_on_its_revision() {
    let fake = FakeOrca::start().await;
    fake.journal(
        &session_id(),
        vec![message("u0", "user", "Paint"), turn("turn1", "running")],
    );
    let hub = connected(&fake).await;
    opened(&hub).await;
    let mut events = hub.greet().await;

    fake.write(&session_id(), vec![of_agent(question())]);

    heard(&mut events, |event| {
        matches!(event, Event::StateUpdate(update) if update.state == TurnState::RequiresAction)
    })
    .await;
    assert_eq!(opened(&hub).await.pending_elicitations.len(), 1);
    let response: RespondElicitationRequest = serde_json::from_value(json!({
        "elicitationId": permission_id("q1"),
        "response": {"action": "accept", "content": {"colour": "red", "sizes": ["s"]}}}))
    .expect("a response");
    hub.respond_elicitation(response).await.expect("answered");
    let [sent] = fake
        .requests("agentSession.respondToQuestion")
        .try_into()
        .unwrap();
    assert_eq!(sent["itemId"], "q1");
    assert_eq!(sent["expectedRevision"], 1);
}

#[tokio::test]
async fn a_removed_pending_ask_is_cancelled_and_leaves_the_transcript() {
    let fake = FakeOrca::start().await;
    fake.journal(
        &session_id(),
        vec![
            message("u0", "user", "Clean up"),
            turn("turn1", "running"),
            approval(),
            question(),
        ],
    );
    let hub = connected(&fake).await;
    opened(&hub).await;
    let mut events = hub.greet().await;

    fake.remove(&session_id(), &["ap1", "q1"]);

    let Event::PermissionResolved(resolved) = heard(&mut events, |event| {
        matches!(event, Event::PermissionResolved(_))
    })
    .await
    else {
        unreachable!();
    };
    assert_eq!(
        serde_json::to_value(&resolved.outcome).unwrap(),
        json!({"outcome": "cancelled"})
    );
    let Event::ElicitationResolved(resolved) = heard(&mut events, |event| {
        matches!(event, Event::ElicitationResolved(_))
    })
    .await
    else {
        unreachable!();
    };
    assert_eq!(resolved.response, uniji_server::elicitation::cancelled());
    heard(&mut events, |event| {
        matches!(event, Event::TranscriptReplaced(_))
    })
    .await;
    let open = opened(&hub).await;
    assert_eq!(read(&open), pairs(&[("user_message", "Clean up")]));
    assert_eq!(open.pending_permissions.len(), 0);
    assert_eq!(open.pending_elicitations.len(), 0);
    assert_eq!(open.state, SessionState::Running);
}

#[tokio::test]
async fn an_ask_answered_after_its_turn_ended_leaves_the_session_idle() {
    let fake = FakeOrca::start().await;
    fake.journal(
        &session_id(),
        vec![turn("turn1", "running"), of_agent(approval())],
    );
    let hub = connected(&fake).await;
    opened(&hub).await;
    let mut events = hub.greet().await;
    fake.write(&session_id(), vec![turn("turn1", "completed")]);
    heard(
        &mut events,
        |event| matches!(event, Event::StateUpdate(update) if update.state == TurnState::Idle),
    )
    .await;

    hub.respond_permission(answered("yes"))
        .await
        .expect("answered");
    fake.write(&session_id(), vec![message("a1", "assistant", "Marker")]);

    let next = heard(&mut events, |event| {
        matches!(event, Event::StateUpdate(_) | Event::TranscriptEntry(_))
    })
    .await;
    assert!(matches!(next, Event::TranscriptEntry(_)), "{next:?}");
}

#[tokio::test]
async fn a_later_turn_does_not_wait_on_an_ask_an_earlier_one_left() {
    let fake = FakeOrca::start().await;
    fake.journal(
        &session_id(),
        vec![turn("turn1", "running"), of_agent(approval())],
    );
    let hub = connected(&fake).await;
    opened(&hub).await;
    let mut events = hub.greet().await;
    fake.write(&session_id(), vec![turn("turn1", "completed")]);
    fake.write(&session_id(), vec![turn("turn2", "running")]);
    heard(
        &mut events,
        |event| matches!(event, Event::StateUpdate(update) if update.state == TurnState::Running),
    )
    .await;

    let open = opened(&hub).await;

    assert_eq!(open.state, SessionState::Running);
    assert_eq!(open.pending_permissions.len(), 1);
}

async fn needs_user(hub: &Hub) -> Option<String> {
    let listed = rows(hub).await;
    let row = listed.iter().find(|row| row.id == session_id());
    row.expect("the chat's row").uniji.needs_user.clone()
}

#[tokio::test]
async fn an_ask_an_ended_turn_left_reads_needs_user_until_answered() {
    let fake = FakeOrca::start().await;
    fake.journal(
        &session_id(),
        vec![turn("turn1", "running"), of_agent(approval())],
    );
    let hub = connected(&fake).await;
    opened(&hub).await;
    assert_eq!(needs_user(&hub).await, None, "the running turn's ask");
    let mut events = hub.greet().await;

    fake.write(&session_id(), vec![turn("turn1", "completed")]);
    let changed = heard(&mut events, |event| {
        matches!(event, Event::SessionChanged(changed)
            if changed.session.uniji.needs_user.is_some())
    })
    .await;
    assert!(matches!(changed, Event::SessionChanged(_)));
    assert_eq!(needs_user(&hub).await.as_deref(), Some(BACKGROUND_ASK));

    hub.respond_permission(answered("yes"))
        .await
        .expect("answered");
    assert_eq!(needs_user(&hub).await, None);
}

#[tokio::test]
async fn a_question_found_with_no_turn_running_reads_needs_user() {
    let fake = FakeOrca::start().await;
    fake.journal(&session_id(), vec![question()]);
    let hub = connected(&fake).await;
    opened(&hub).await;

    assert_eq!(needs_user(&hub).await.as_deref(), Some(BACKGROUND_ASK));

    let mut dismissed = question();
    dismissed["body"]["resolution"] = json!({"state": "cancelled", "selectedOptionId": null,
        "resolvedBy": "phone", "resolvedAt": 2});
    let mut events = hub.greet().await;
    fake.write(&session_id(), vec![dismissed]);
    heard(&mut events, |event| {
        matches!(event, Event::SessionChanged(changed)
            if changed.session.uniji.needs_user.is_none())
    })
    .await;
    assert_eq!(needs_user(&hub).await, None);
}

fn error_entries(opened: &uniji_protocol::session::OpenSessionResponse) -> Vec<Value> {
    opened
        .transcript
        .iter()
        .map(|entry| serde_json::to_value(&entry.body).expect("serialises"))
        .filter(|body| body["sessionUpdate"] == "_sh.uniji/error")
        .collect()
}

fn unreadable(mut item: Value) -> Value {
    item["body"]["options"] = json!([{"label": "An option with no id"}]);
    item["body"]["questions"] = json!([{"question": "A question with no id"}]);
    item
}

fn settled(mut item: Value) -> Value {
    item["body"]["resolution"]["state"] = json!("resolved");
    item
}

#[tokio::test]
async fn an_ask_that_cannot_be_read_says_orca_is_waiting_until_it_is_not() {
    let fake = FakeOrca::start().await;
    fake.journal(
        &session_id(),
        vec![
            message("u0", "user", "Clean up"),
            turn("turn1", "running"),
            unreadable(approval()),
            unreadable(question()),
        ],
    );
    let hub = connected(&fake).await;

    let open = opened(&hub).await;
    assert_eq!(
        error_entries(&open),
        [
            json!({"sessionUpdate": "_sh.uniji/error", "code": "ask_unreadable",
                "message": "Orca is waiting for an approval Uniji can't show. Respond in Orca."}),
            json!({"sessionUpdate": "_sh.uniji/error", "code": "ask_unreadable",
                "message": "Orca is waiting for an answer Uniji can't show. Respond in Orca."}),
        ]
    );
    assert_eq!(open.pending_permissions.len(), 0);
    assert_eq!(open.pending_elicitations.len(), 0);
    assert_eq!(open.state, SessionState::Running);

    let mut events = hub.greet().await;
    fake.write(&session_id(), vec![settled(unreadable(approval()))]);
    heard(&mut events, |event| {
        matches!(event, Event::TranscriptUpdate(_))
    })
    .await;
    let errors = error_entries(&opened(&hub).await);
    assert_eq!(errors.len(), 2);
    assert_eq!(
        errors[0]["message"],
        "Orca asked for an approval Uniji couldn't show."
    );
}

#[tokio::test]
async fn an_ask_a_later_revision_makes_readable_is_raised() {
    let fake = FakeOrca::start().await;
    fake.journal(&session_id(), vec![unreadable(approval())]);
    let hub = connected(&fake).await;
    assert_eq!(opened(&hub).await.pending_permissions.len(), 0);
    let mut events = hub.greet().await;

    fake.write(&session_id(), vec![approval()]);

    heard(&mut events, |event| {
        matches!(event, Event::PermissionRequested(_))
    })
    .await;
    assert_eq!(opened(&hub).await.pending_permissions.len(), 1);
}
