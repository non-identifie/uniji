//! Hermes' clarify requests as Uniji protocol elicitations. The recorded clarify
//! and its answer are on the tape; the rest is scripted from the contract in
//! `tui_gateway/server_requests.py`.

use crate::common;

use std::sync::Arc;

use insta::assert_json_snapshot;
use serde_json::{Value, json};
use tokio::sync::broadcast;
use uniji_hermes::Hub;
use uniji_hermes::testing::FakeHermes;
use uniji_protocol::elicitation::{ElicitationRequestedNotification, RespondElicitationRequest};
use uniji_protocol::event::Event;
use uniji_protocol::method;
use uniji_server::backend::Emitted;
use uniji_server::testing::ServedClient;

use common::{TAPE, connected, event_frame, opened, push_turn_end, runtime, session, until};

/// The tape's clarify request and the answer it was given, in that order.
fn taped_clarify() -> (Value, Value) {
    let frames: Vec<Value> = TAPE
        .lines()
        .skip(1)
        .map(|line| serde_json::from_str::<Value>(line).expect("tape line")["frame"].clone())
        .collect();
    let request = frames
        .iter()
        .find(|frame| frame["method"] == "clarify")
        .cloned()
        .expect("a clarify on the tape");
    let answer = frames
        .iter()
        .find(|frame| frame["id"] == request["id"] && frame.get("method").is_none())
        .cloned()
        .expect("its answer on the tape");
    (request, answer)
}

fn clarify(questions: &Value) -> Value {
    json!({"session_id": runtime(), "questions": questions})
}

fn one_question() -> Value {
    clarify(
        &json!([{"qid": "q0", "question": "Which colour?", "choices": ["red", "blue"], "multi_select": false}]),
    )
}

fn asked_by(
    fake: &Arc<FakeHermes>,
    id: &'static str,
    params: Value,
) -> tokio::task::JoinHandle<Value> {
    let fake = Arc::clone(fake);
    tokio::spawn(async move { fake.ask(id, "clarify", params).await })
}

async fn requested(events: &mut broadcast::Receiver<Emitted>) -> ElicitationRequestedNotification {
    until(events, |event| match event {
        Event::ElicitationRequested(asked) => Some(asked.clone()),
        _ => None,
    })
    .await
}

async fn resolved_action(events: &mut broadcast::Receiver<Emitted>) -> Value {
    let response = until(events, |event| match event {
        Event::ElicitationResolved(resolved) => Some(resolved.response.clone()),
        _ => None,
    })
    .await;
    serde_json::to_value(response).expect("json")["action"].clone()
}

fn respond(asked: &ElicitationRequestedNotification, response: Value) -> RespondElicitationRequest {
    RespondElicitationRequest {
        elicitation_id: asked.elicitation_id.clone(),
        response: serde_json::from_value(response).expect("a response"),
    }
}

#[tokio::test]
async fn the_taped_clarify_is_raised_and_answered_as_it_was_on_the_tape() {
    let (fake, hub) = connected().await;
    let fake = Arc::new(fake);
    opened(&hub).await;
    let mut events = hub.events();
    let (request, taped_answer) = taped_clarify();
    let mut params = request["params"].clone();
    params["session_id"] = json!(runtime());
    let id = request["id"].as_str().expect("an id").to_string();
    let answer = {
        let fake = Arc::clone(&fake);
        let id = id.clone();
        tokio::spawn(async move { fake.ask(&id, "clarify", params).await })
    };

    let asked = requested(&mut events).await;
    hub.respond_elicitation(respond(
        &asked,
        json!({"action": "accept", "content": {"q0": "blue"}}),
    ))
    .await
    .expect("answered");

    assert_eq!(asked.session_id, session());
    assert_eq!(
        uniji_server::question_id::minted(&session(), &asked.elicitation_id.0),
        Some(format!("hermes-{id}").as_str()),
        "docs/protocol/permissions.md § A question's id"
    );
    let _snapshots = common::snapshots().bind_to_scope();
    assert_json_snapshot!(
        serde_json::to_value(&asked.requested_schema).expect("json")["properties"]["q0"]
    );
    assert_eq!(asked.deadline_at, None);
    assert_eq!(answer.await.expect("joined"), taped_answer);
    assert_eq!(resolved_action(&mut events).await, "accept");
}

#[tokio::test]
async fn a_decline_skips_every_question() {
    let (fake, hub) = connected().await;
    let fake = Arc::new(fake);
    opened(&hub).await;
    let mut events = hub.events();
    let answer = asked_by(&fake, "srq-1", one_question());

    let asked = requested(&mut events).await;
    hub.respond_elicitation(respond(&asked, json!({"action": "decline"})))
        .await
        .expect("answered");

    let _snapshots = common::snapshots().bind_to_scope();
    assert_json_snapshot!(answer.await.expect("joined")["result"]);
}

#[tokio::test]
async fn a_cancel_answers_cancelled() {
    let (fake, hub) = connected().await;
    let fake = Arc::new(fake);
    opened(&hub).await;
    let mut events = hub.events();
    let answer = asked_by(&fake, "srq-1", one_question());

    let asked = requested(&mut events).await;
    hub.respond_elicitation(respond(&asked, json!({"action": "cancel"})))
        .await
        .expect("answered");

    let _snapshots = common::snapshots().bind_to_scope();
    assert_json_snapshot!(answer.await.expect("joined")["result"]);
    assert_eq!(resolved_action(&mut events).await, "cancel");
}

#[tokio::test]
async fn an_answer_the_form_does_not_offer_is_refused_and_the_clarify_stays_open() {
    let (fake, hub) = connected().await;
    let fake = Arc::new(fake);
    opened(&hub).await;
    let mut events = hub.events();
    let _unanswered = asked_by(&fake, "srq-1", one_question());
    let asked = requested(&mut events).await;

    let error = hub
        .respond_elicitation(respond(
            &asked,
            json!({"action": "accept", "content": {"q0": "green"}}),
        ))
        .await
        .expect_err("refused");

    assert_eq!(
        error.code,
        uniji_protocol::envelope::error_code::INVALID_PARAMS
    );
    let reopened = opened(&hub).await;
    assert_eq!(reopened.pending_elicitations, [asked]);
    assert_eq!(reopened.state, uniji_protocol::session::SessionState::Idle);
}

#[tokio::test]
async fn the_deadline_withdraws_the_elicitation() {
    let (fake, hub) = connected().await;
    let fake = Arc::new(fake);
    opened(&hub).await;
    let mut events = hub.events();
    let _unanswered = asked_by(&fake, "srq-1", one_question());
    let asked = requested(&mut events).await;

    fake.push(json!({"jsonrpc": "2.0", "method": "event", "params": {
        "type": "request.cancel", "session_id": "",
        "payload": {"id": "srq-1", "method": "clarify", "reason": "timeout"}
    }}));

    assert_eq!(resolved_action(&mut events).await, "cancel");
    assert_eq!(opened(&hub).await.pending_elicitations, []);
    let late = hub
        .respond_elicitation(respond(&asked, json!({"action": "decline"})))
        .await
        .expect_err("already withdrawn");
    assert_eq!(
        late.code,
        uniji_protocol::envelope::error_code::UNKNOWN_ELICITATION
    );
    assert_eq!(late.data, Some(json!({"response": {"action": "cancel"}})));
}

#[tokio::test]
async fn a_turn_end_withdraws_a_clarify_nobody_answered() {
    let (fake, hub) = connected().await;
    let fake = Arc::new(fake);
    opened(&hub).await;
    let mut events = hub.events();
    fake.push(event_frame("message.start", &json!({}), 1));
    common::until_running(&hub).await;
    let _unanswered = asked_by(&fake, "srq-1", one_question());
    requested(&mut events).await;

    push_turn_end(&fake, 2);

    assert_eq!(resolved_action(&mut events).await, "cancel");
}

#[tokio::test]
async fn a_clarify_still_open_on_resume_is_raised() {
    let (fake, hub) = connected().await;
    fake.answer_next(
        "session.resume",
        Ok(json!({
            "session_id": runtime(),
            "messages": [],
            "running": true,
            "open_requests": [{"id": "srq-7", "method": "clarify", "params": one_question()}],
        })),
    );
    let mut events = hub.events();

    opened(&hub).await;
    let asked = requested(&mut events).await;
    hub.respond_elicitation(respond(
        &asked,
        json!({"action": "accept", "content": {"q0_other": "green"}}),
    ))
    .await
    .expect("answered");

    common::until_reply(&fake, "srq-7").await;
    let _snapshots = common::snapshots().bind_to_scope();
    assert_json_snapshot!(fake.replies());
}

fn resumed_waiting_on_a_question() -> Value {
    json!({
        "session_id": runtime(),
        "messages": [],
        "running": true,
        "open_requests": [{"id": "srq-1", "method": "clarify", "params": one_question()}],
    })
}

#[tokio::test]
async fn a_clarify_raised_again_after_a_drop_is_answered_under_the_id_it_had() {
    let (fake, hub) = connected().await;
    let fake = Arc::new(fake);
    opened(&hub).await;
    let mut events = hub.events();
    let _unanswered = asked_by(&fake, "srq-1", one_question());
    let first = requested(&mut events).await;

    fake.drop_connections();
    assert_eq!(resolved_action(&mut events).await, "cancel");
    let dropped = hub
        .respond_elicitation(respond(&first, json!({"action": "decline"})))
        .await
        .expect_err("the socket that asked is gone");
    fake.answer_next("session.resume", Ok(resumed_waiting_on_a_question()));
    opened(&hub).await;
    let again = requested(&mut events).await;
    hub.respond_elicitation(respond(&first, json!({"action": "decline"})))
        .await
        .expect("the same question");

    assert_eq!(first.elicitation_id, again.elicitation_id);
    assert_eq!(
        dropped.code,
        uniji_protocol::envelope::error_code::UNKNOWN_ELICITATION
    );
    common::until_reply(&fake, "srq-1").await;
    assert_eq!(opened(&hub).await.pending_elicitations, []);
}

/// A kept answer is sent to whatever its id names, so the next run may not give it to another.
#[tokio::test]
async fn a_question_keeps_its_id_across_a_translator_restart() {
    let mut ids = Vec::new();
    let fake = FakeHermes::start(common::USERNAME, common::PASSWORD).await;
    fake.play(TAPE);
    for _ in 0..2 {
        let hub = Hub::connect(common::login(fake.url(), common::PASSWORD))
            .await
            .expect("connects");
        fake.answer_next("session.resume", Ok(resumed_waiting_on_a_question()));
        let mut events = hub.events();
        opened(&hub).await;
        ids.push(requested(&mut events).await.elicitation_id);
    }

    assert_eq!(ids[0], ids[1]);
    assert_eq!(
        uniji_server::question_id::minted(&session(), &ids[0].0),
        Some("hermes-srq-1")
    );
}

#[tokio::test]
async fn a_clarify_with_no_question_is_refused_unraised() {
    let (fake, hub) = connected().await;
    opened(&hub).await;

    let answer = fake.ask("srq-1", "clarify", clarify(&json!([]))).await;

    assert_eq!(answer["error"]["code"], -32602);
}

#[tokio::test]
async fn a_question_named_like_a_free_text_field_keeps_its_answer() {
    let (fake, hub) = connected().await;
    let fake = Arc::new(fake);
    opened(&hub).await;
    let mut events = hub.events();
    let mut client = ServedClient::greeted(Arc::clone(&hub)).await;
    client.resume(&session()).await;
    let answer = asked_by(
        &fake,
        "srq-1",
        clarify(&json!([
            {"qid": "q0", "question": "Which colour?", "choices": ["red", "blue"]},
            {"qid": "q0_other", "question": "And the other one?", "choices": null}
        ])),
    );
    let asked = requested(&mut events).await;

    client
        .result(
            method::ELICITATION_RESPOND,
            json!({
                "elicitationId": asked.elicitation_id,
                "response": {"action": "accept", "content": {"q0": "red", "q0_other": "teal"}},
            }),
        )
        .await;

    assert_eq!(
        answer.await.expect("joined")["result"]["answers"],
        json!({"q0": "red", "q0_other": "teal"})
    );
}
