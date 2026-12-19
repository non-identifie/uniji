//! Permission requests and the `question` tool's forms, answered here, answered elsewhere, and
//! read back from the server's lists.

use std::sync::Arc;
use std::time::Duration;
use uniji_server::snapshot::SnapshotHold;

use serde_json::{Value, json};
use uniji_opencode::Hub;
use uniji_opencode::testing::FakeOpenCode;
use uniji_protocol::elicitation::{
    CreateElicitationResponse, ElicitationId, RespondElicitationRequest,
};
use uniji_protocol::entry::{EntryBody, v2};
use uniji_protocol::envelope::error_code;
use uniji_protocol::permission::RespondPermissionRequest;
use uniji_protocol::session::{
    ListSessionsRequest, OpenSessionRequest, OpenSessionResponse, SessionState,
};

use crate::common::connected;

const SESSION: &str = "ses_1";
/// The backend's `per_1` and `frm_1` under their session: `docs/protocol/permissions.md` § A
/// question's id.
const PERMISSION: &str = "ses_1/per_1";
const FORM: &str = "ses_1/frm_1";

async fn opened(hub: &Hub) -> OpenSessionResponse {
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
    serde_json::from_value(reply).expect("an opened session")
}

async fn until_opened(
    hub: &Hub,
    what: &str,
    ready: impl Fn(&OpenSessionResponse) -> bool,
) -> OpenSessionResponse {
    for _ in 0..200 {
        let held = opened(hub).await;
        if ready(&held) {
            return held;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for {what}");
}

async fn streaming(fake: &FakeOpenCode) {
    for _ in 0..200 {
        if fake.event_streams() == 1 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for the event stream");
}

async fn followed() -> (FakeOpenCode, Arc<Hub>) {
    let (fake, hub) = connected().await;
    hub.set_reconnect_delay(Duration::from_millis(20));
    fake.set_messages(SESSION, Vec::new());
    opened(&hub).await;
    streaming(&fake).await;
    (fake, hub)
}

fn request(id: &str) -> Value {
    json!({"id": id, "sessionID": SESSION, "action": "bash", "resources": ["ls"],
           "source": {"type": "tool", "messageID": "msg_1", "id": "call_1"}})
}

fn question(id: &str) -> Value {
    json!({
        "id": id, "sessionID": SESSION, "title": "Questions",
        "metadata": {"kind": "question", "tool": {"messageID": "msg_1", "id": "call_1"}},
        "fields": [
            {"key": "q0", "type": "string", "title": "Colour", "description": "Which colour?",
             "custom": true, "options": [
                {"value": "red", "label": "red"}, {"value": "blue", "label": "blue"}]}
        ]
    })
}

fn selected(option: &str) -> v2::RequestPermissionOutcome {
    serde_json::from_value(json!({"outcome": "selected", "optionId": option})).expect("an outcome")
}

fn permissions(held: &OpenSessionResponse) -> Vec<&v2::RequestPermissionOutcome> {
    held.transcript
        .iter()
        .filter_map(|entry| match &entry.body {
            EntryBody::Permission(body) => body.outcome.as_ref(),
            _ => None,
        })
        .collect()
}

fn permission_entries(held: &OpenSessionResponse) -> usize {
    held.transcript
        .iter()
        .filter(|entry| matches!(entry.body, EntryBody::Permission(_)))
        .count()
}

fn responses(held: &OpenSessionResponse) -> Vec<&CreateElicitationResponse> {
    held.transcript
        .iter()
        .filter_map(|entry| match &entry.body {
            EntryBody::Elicitation(body) => body.response.as_ref(),
            _ => None,
        })
        .collect()
}

fn accepted(content: Value) -> CreateElicitationResponse {
    let mut body = json!({"action": "accept"});
    body["content"] = content;
    serde_json::from_value(body).expect("a response")
}

fn declined() -> CreateElicitationResponse {
    serde_json::from_value(json!({"action": "decline"})).expect("a response")
}

async fn asked_permission(fake: &FakeOpenCode, hub: &Hub) {
    fake.emit("session.execution.started", json!({"sessionID": SESSION}));
    fake.emit("permission.asked", request("per_1"));
    until_opened(hub, "the permission", |held| {
        held.pending_permissions.len() == 1
    })
    .await;
    let held = opened(hub).await;
    assert_eq!(held.state, SessionState::RequiresAction);
    assert_eq!(held.pending_permissions[0].permission_id, PERMISSION);
}

/// `docs/protocol/permissions.md` § The subject's call
#[tokio::test]
async fn a_permissions_source_call_is_created_ahead_of_the_ask() {
    let (fake, hub) = followed().await;
    fake.emit("permission.asked", request("per_1"));

    let held = until_opened(&hub, "the permission entry", |held| {
        permission_entries(held) == 1
    })
    .await;

    let recorded: Vec<Value> = held
        .transcript
        .iter()
        .map(|entry| {
            let body = serde_json::to_value(&entry.body).expect("a body");
            json!([body["sessionUpdate"], body["toolCallId"]])
        })
        .collect();
    assert_eq!(
        recorded,
        [
            json!(["tool_call_update", "call_1"]),
            json!(["_sh.uniji/permission", null]),
        ]
    );
}

/// `docs/protocol/session-state.md` § State
#[tokio::test]
async fn a_permission_asked_before_a_turn_does_not_block_it() {
    let (fake, hub) = followed().await;
    fake.emit("permission.asked", request("per_1"));
    until_opened(&hub, "the permission", |held| {
        held.pending_permissions.len() == 1
    })
    .await;
    assert_eq!(opened(&hub).await.state, SessionState::Idle);

    fake.emit("session.execution.started", json!({"sessionID": SESSION}));
    let held = until_opened(&hub, "the turn", |held| held.state.has_turn()).await;

    assert_eq!(held.state, SessionState::Running);
    assert_eq!(held.pending_permissions.len(), 1);
}

async fn answer_permission(reply: &str) {
    let (fake, hub) = followed().await;
    asked_permission(&fake, &hub).await;

    hub.respond_permission(RespondPermissionRequest {
        permission_id: PERMISSION.into(),
        outcome: selected(reply),
    })
    .await
    .expect("answered");

    assert_eq!(
        fake.permission_replies(),
        [(
            SESSION.to_string(),
            "per_1".to_string(),
            json!({"decision": reply})
        )]
    );
    let held = opened(&hub).await;
    assert_eq!(held.pending_permissions, []);
    assert_eq!(permissions(&held), [&selected(reply)]);
}

#[tokio::test]
async fn a_permission_allowed_once_is_replied_once() {
    answer_permission("once").await;
}

#[tokio::test]
async fn a_permission_always_allowed_is_replied_always() {
    answer_permission("always").await;
}

#[tokio::test]
async fn a_permission_rejected_is_replied_reject() {
    answer_permission("reject").await;
}

#[tokio::test]
async fn a_permission_names_its_tool_call_and_the_three_options() {
    let (fake, hub) = followed().await;
    asked_permission(&fake, &hub).await;

    let held = opened(&hub).await;

    let [asked] = held.pending_permissions.as_slice() else {
        panic!("expected one pending permission");
    };
    assert_eq!(asked.title, "bash: ls");
    let options: Vec<String> = asked
        .options
        .iter()
        .map(|option| option.option_id.to_string())
        .collect();
    assert_eq!(options, ["once", "always", "reject"]);
    assert!(asked.subject.is_some());
}

#[tokio::test]
async fn an_option_that_was_not_offered_is_refused_and_nothing_is_sent() {
    let (fake, hub) = followed().await;
    asked_permission(&fake, &hub).await;

    let error = hub
        .respond_permission(RespondPermissionRequest {
            permission_id: PERMISSION.into(),
            outcome: selected("sometimes"),
        })
        .await
        .expect_err("refused");

    assert_eq!(error.code, error_code::INVALID_PARAMS);
    assert_eq!(fake.permission_replies(), []);
}

#[tokio::test]
async fn a_permission_answered_from_another_client_clears_without_a_reply() {
    let (fake, hub) = followed().await;
    asked_permission(&fake, &hub).await;

    fake.emit(
        "permission.replied",
        json!({"sessionID": SESSION, "requestID": "per_1", "reply": "reject"}),
    );
    let held = until_opened(&hub, "the permission to clear", |held| {
        held.pending_permissions.is_empty()
    })
    .await;

    assert_eq!(permissions(&held), [&selected("reject")]);
    assert_eq!(fake.permission_replies(), []);
    let error = hub
        .respond_permission(RespondPermissionRequest {
            permission_id: PERMISSION.into(),
            outcome: selected("once"),
        })
        .await
        .expect_err("already settled");
    assert_eq!(error.code, error_code::UNKNOWN_PERMISSION);
}

fn answer_once(option: &str) -> RespondPermissionRequest {
    RespondPermissionRequest {
        permission_id: PERMISSION.into(),
        outcome: selected(option),
    }
}

/// `docs/protocol/permissions.md` § The life of a request
#[tokio::test]
async fn two_answers_at_once_reach_the_server_as_one() {
    let (fake, hub) = followed().await;
    asked_permission(&fake, &hub).await;
    let mut events = hub.events();

    let (first, second) = tokio::join!(
        hub.respond_permission(answer_once("once")),
        hub.respond_permission(answer_once("reject")),
    );

    first.expect("the first answer wins");
    let lost = second.expect_err("the second lost");
    assert_eq!(lost.code, error_code::UNKNOWN_PERMISSION);
    assert_eq!(
        lost.data,
        Some(json!({"outcome": {"outcome": "selected", "optionId": "once"}}))
    );
    assert_eq!(fake.permission_replies().len(), 1);
    let mut heard = Vec::new();
    while let Ok((event, _)) = events.try_recv() {
        match event {
            uniji_protocol::event::Event::PermissionResolved(_) => heard.push("resolved"),
            uniji_protocol::event::Event::TranscriptUpdate(_) => heard.push("patch"),
            _ => {}
        }
    }
    assert_eq!(heard, ["resolved", "patch"]);
}

/// The event naming the other client's answer can follow the refusal of this one.
#[tokio::test]
async fn an_answer_that_lost_to_another_client_is_told_what_won() {
    let (fake, hub) = followed().await;
    asked_permission(&fake, &hub).await;
    fake.answer_replies_with(404);

    let replied = async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        fake.emit(
            "permission.replied",
            json!({"sessionID": SESSION, "requestID": "per_1", "reply": "reject"}),
        );
    };
    let (lost, ()) = tokio::join!(hub.respond_permission(answer_once("once")), replied);

    let lost = lost.expect_err("another client answered");
    assert_eq!(lost.code, error_code::UNKNOWN_PERMISSION);
    assert_eq!(
        lost.data,
        Some(json!({"outcome": {"outcome": "selected", "optionId": "reject"}}))
    );
    assert_eq!(permissions(&opened(&hub).await), [&selected("reject")]);
}

#[tokio::test]
async fn an_answer_the_server_fails_leaves_the_request_pending() {
    let (fake, hub) = followed().await;
    asked_permission(&fake, &hub).await;
    fake.answer_replies_with(500);

    let refused = hub
        .respond_permission(answer_once("once"))
        .await
        .expect_err("the server failed");

    assert_eq!(refused.code, error_code::AGENT_UNAVAILABLE);
    assert_eq!(refused.reason(), Some("agentFailed"));
    assert_eq!(opened(&hub).await.pending_permissions.len(), 1);
}

#[tokio::test]
async fn a_question_answered_here_reaches_the_server() {
    let (fake, hub) = followed().await;
    fake.emit("form.created", json!({"form": question("frm_1")}));
    let held = until_opened(&hub, "the question", |held| {
        held.pending_elicitations.len() == 1
    })
    .await;
    assert_eq!(held.pending_elicitations[0].elicitation_id.0.as_ref(), FORM);
    assert_eq!(held.pending_elicitations[0].message, "");
    assert_eq!(
        held.pending_elicitations[0].tool_call_id.as_deref(),
        Some("call_1")
    );

    hub.respond_elicitation(RespondElicitationRequest {
        elicitation_id: ElicitationId::new(FORM),
        response: accepted(json!({"q0": "red"})),
    })
    .await
    .expect("answered");

    assert_eq!(
        fake.form_replies(),
        [(
            SESSION.to_string(),
            "frm_1".to_string(),
            json!({"answer": {"q0": "red"}})
        )]
    );
    assert_eq!(fake.form_cancels(), []);
    let held = opened(&hub).await;
    assert_eq!(held.pending_elicitations, []);
    assert_eq!(responses(&held), [&accepted(json!({"q0": "red"}))]);
}

#[tokio::test]
async fn a_question_answered_with_typed_text_sends_the_text() {
    let (fake, hub) = followed().await;
    fake.emit("form.created", json!({"form": question("frm_1")}));
    until_opened(&hub, "the question", |held| {
        held.pending_elicitations.len() == 1
    })
    .await;

    hub.respond_elicitation(RespondElicitationRequest {
        elicitation_id: ElicitationId::new(FORM),
        response: accepted(json!({"q0_other": "green"})),
    })
    .await
    .expect("answered");

    assert_eq!(fake.form_replies()[0].2, json!({"answer": {"q0": "green"}}));
}

#[tokio::test]
async fn a_declined_question_cancels_the_form() {
    let (fake, hub) = followed().await;
    fake.emit("form.created", json!({"form": question("frm_1")}));
    until_opened(&hub, "the question", |held| {
        held.pending_elicitations.len() == 1
    })
    .await;

    hub.respond_elicitation(RespondElicitationRequest {
        elicitation_id: ElicitationId::new(FORM),
        response: declined(),
    })
    .await
    .expect("answered");

    assert_eq!(
        fake.form_cancels(),
        [(SESSION.to_string(), "frm_1".to_string())]
    );
    assert_eq!(fake.form_replies(), []);
    assert_eq!(responses(&opened(&hub).await), [&declined()]);
}

#[tokio::test]
async fn an_answer_the_form_does_not_offer_is_refused_and_nothing_is_sent() {
    let (fake, hub) = followed().await;
    fake.emit("form.created", json!({"form": question("frm_1")}));
    until_opened(&hub, "the question", |held| {
        held.pending_elicitations.len() == 1
    })
    .await;

    let error = hub
        .respond_elicitation(RespondElicitationRequest {
            elicitation_id: ElicitationId::new(FORM),
            response: accepted(json!({"q0": "green"})),
        })
        .await
        .expect_err("refused");

    assert_eq!(error.code, error_code::INVALID_PARAMS);
    assert_eq!(fake.form_replies(), []);
}

#[tokio::test]
async fn a_question_answered_from_another_client_clears_without_a_reply() {
    let (fake, hub) = followed().await;
    fake.emit("form.created", json!({"form": question("frm_1")}));
    until_opened(&hub, "the question", |held| {
        held.pending_elicitations.len() == 1
    })
    .await;

    fake.emit(
        "form.replied",
        json!({"id": "frm_1", "sessionID": SESSION, "answer": {"q0": "blue"}}),
    );
    let held = until_opened(&hub, "the question to clear", |held| {
        held.pending_elicitations.is_empty()
    })
    .await;

    assert_eq!(responses(&held), [&accepted(json!({"q0": "blue"}))]);
    assert_eq!(fake.form_replies(), []);
    assert_eq!(fake.form_cancels(), []);
}

#[tokio::test]
async fn a_question_cancelled_from_another_client_clears_without_a_reply() {
    let (fake, hub) = followed().await;
    fake.emit("form.created", json!({"form": question("frm_1")}));
    until_opened(&hub, "the question", |held| {
        held.pending_elicitations.len() == 1
    })
    .await;

    fake.emit(
        "form.cancelled",
        json!({"id": "frm_1", "sessionID": SESSION}),
    );
    let held = until_opened(&hub, "the question to clear", |held| {
        held.pending_elicitations.is_empty()
    })
    .await;

    assert_eq!(responses(&held).len(), 1);
    assert_eq!(fake.form_cancels(), []);
}

#[tokio::test]
async fn what_the_server_lists_as_waiting_is_raised_once_on_open() {
    let (fake, hub) = connected().await;
    fake.set_messages(SESSION, Vec::new());
    fake.set_permissions(SESSION, vec![request("per_1")]);
    fake.set_forms(SESSION, vec![question("frm_1")]);

    let held = opened(&hub).await;
    streaming(&fake).await;
    fake.emit("permission.asked", request("per_1"));
    fake.emit("form.created", json!({"form": question("frm_1")}));
    fake.emit(
        "permission.asked",
        json!({"id": "per_2", "sessionID": SESSION, "action": "edit", "resources": []}),
    );
    let held_after = until_opened(&hub, "the second permission", |held| {
        held.pending_permissions.len() == 2
    })
    .await;

    assert_eq!(held.pending_permissions.len(), 1);
    assert_eq!(held.pending_elicitations.len(), 1);
    assert_eq!(held_after.pending_elicitations.len(), 1);
    assert_eq!(permission_entries(&held_after), 2);
}

/// A session already in `session/list` but never opened: the fixture's `ses_01JCAAAAAAAAAAAAAAAAAAAAAA`.
const ROOT: &str = "ses_01JCAAAAAAAAAAAAAAAAAAAAAA";

async fn until_requires_action(hub: &Hub) {
    for _ in 0..200 {
        let reply: Value = hub
            .list_sessions(ListSessionsRequest::default())
            .await
            .expect("listed");
        let result: uniji_protocol::session::ListSessionsResponse =
            serde_json::from_value(reply).expect("a sessions result");
        let status = result
            .sessions
            .iter()
            .find(|session| session.id == ROOT)
            .map(|session| session.status().clone());
        if status == Some(SessionState::RequiresAction) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for requires_action");
}

fn root_request(id: &str) -> Value {
    json!({"id": id, "sessionID": ROOT, "action": "bash", "resources": ["ls"],
           "source": {"type": "tool", "messageID": "msg_1", "id": "call_1"}})
}

/// A permission asked while nobody holds the session open is bookkept so `session/list` can
/// report `requires_action`, but must still reach the transcript once the session opens and
/// its own listing confirms the same request is still waiting.
#[tokio::test]
async fn a_permission_asked_before_the_session_opens_still_folds_once_it_does() {
    let (fake, hub) = connected().await;
    streaming(&fake).await;
    fake.set_permissions(ROOT, vec![root_request("per_1")]);

    fake.emit("session.execution.started", json!({"sessionID": ROOT}));
    fake.emit("permission.asked", root_request("per_1"));
    until_requires_action(&hub).await;

    let held = hub
        .open_session(
            OpenSessionRequest {
                session_id: ROOT.into(),
                limit: None,
            },
            &SnapshotHold::none(),
        )
        .await
        .expect("opened");
    let held: OpenSessionResponse = serde_json::from_value(held).expect("an opened session");

    assert_eq!(held.pending_permissions.len(), 1);
    assert_eq!(permission_entries(&held), 1);
}

#[tokio::test]
async fn a_request_answered_while_the_stream_was_down_is_settled_when_it_returns() {
    let (fake, hub) = followed().await;
    fake.set_permissions(SESSION, vec![request("per_1")]);
    fake.emit("permission.asked", request("per_1"));
    until_opened(&hub, "the permission", |held| {
        held.pending_permissions.len() == 1
    })
    .await;

    fake.set_permissions(SESSION, Vec::new());
    fake.drop_event_streams();
    let held = until_opened(&hub, "the permission to settle", |held| {
        held.pending_permissions.is_empty()
    })
    .await;

    assert_eq!(permission_entries(&held), 1);
    assert_eq!(permissions(&held).len(), 1);
    assert_eq!(fake.permission_replies(), []);
}

async fn first_listed_status(hub: &Hub) -> SessionState {
    let reply: Value = hub
        .list_sessions(ListSessionsRequest::default())
        .await
        .expect("listed");
    let result: uniji_protocol::session::ListSessionsResponse =
        serde_json::from_value(reply).expect("a sessions result");
    result
        .sessions
        .iter()
        .find(|session| session.id == ROOT)
        .expect("listed")
        .status()
        .clone()
}

async fn connected_with_waiting(
    permissions: Vec<Value>,
    forms: Vec<Value>,
) -> (FakeOpenCode, Arc<Hub>) {
    let fake = FakeOpenCode::start(crate::common::TOKEN).await;
    fake.set_pages(crate::common::pages());
    fake.set_permissions(ROOT, permissions);
    fake.set_forms(ROOT, forms);
    let hub = Hub::connect(crate::common::login(&fake, crate::common::TOKEN))
        .await
        .expect("connects");
    (fake, hub)
}

/// No turn is known to run, so the ask is background work's: `docs/protocol/session-state.md` § State.
#[tokio::test]
async fn a_permission_waiting_before_connect_lists_idle_on_the_first_listing() {
    let (_fake, hub) = connected_with_waiting(vec![root_request("per_1")], Vec::new()).await;

    assert_eq!(first_listed_status(&hub).await, SessionState::Idle);
}

#[tokio::test]
async fn a_form_waiting_before_connect_lists_idle_on_the_first_listing() {
    let form = json!({
        "id": "frm_1", "sessionID": ROOT, "title": "Questions",
        "metadata": {"kind": "question", "tool": {"messageID": "msg_1", "id": "call_1"}},
        "fields": [{"key": "q0", "type": "string", "title": "Colour",
                    "description": "Which colour?", "custom": true,
                    "options": [{"value": "red", "label": "red"}]}]
    });
    let (_fake, hub) = connected_with_waiting(Vec::new(), vec![form]).await;

    assert_eq!(first_listed_status(&hub).await, SessionState::Idle);
}
