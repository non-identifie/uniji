//! A question no turn waits for, as codex-acp raises for `request_user_input_async`: it outlives
//! the turn it was asked in, and a message a person types closes it.
//!
//! docs/protocol/elicitation.md § A question the turn does not wait for

use std::sync::Arc;
use std::time::Duration;

use serde_json::json;
use tokio::sync::broadcast::Receiver;
use uniji_daemon::ipc::{cancel_session, handle_request};
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{
    Arrived, CancelLog, Gate, PromptLog, SteerAnswer, SteerLog, Wake, harness, waking_stub_runner,
};
use uniji_protocol::elicitation::{ElicitationId, RespondElicitationRequest};
use uniji_protocol::entry::v2::ContentBlock;
use uniji_protocol::error_code;
use uniji_protocol::event::Event;
use uniji_protocol::prompt::{
    CancelSessionNotification, PromptRequest, PromptRequestExt as _, name_sender,
};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{SessionId, SessionState};

use crate::calls::{
    acp_session_id, is_running, new_session, prompt, row, settled, turn_handed, turn_running, until,
};

const SOON: Duration = Duration::from_secs(5);
const CHILD: &str = "child-1";

struct Asking {
    state: Arc<SharedState>,
    events: Receiver<SequencedEvent>,
    wake: Wake,
    gate: Gate,
    session_id: SessionId,
    acp: String,
}

impl Asking {
    async fn new() -> Self {
        let wake = Wake::new();
        let gate = Gate::closed();
        let (state, events) = harness(vec![(
            "stub".to_string(),
            waking_stub_runner(
                "stub",
                Some(gate.clone()),
                CancelLog::new(),
                wake.clone(),
                PromptLog::imageless(),
                Some(SteerLog::answering(SteerAnswer::Injected)),
            ),
        )]);
        let session_id = new_session(&state).await;
        let acp = acp_session_id(&state, &session_id).await;
        Self {
            state,
            events,
            wake,
            gate,
            session_id,
            acp,
        }
    }

    /// A session whose running turn has asked its question.
    async fn mid_turn() -> Self {
        let asking = Self::new().await;
        prompt(&asking.state, &asking.session_id, "work").await;
        turn_handed(&asking.state, &asking.session_id).await;
        asking.wake.elicit_async(&asking.acp).expect("asks");
        asking.until_pending(1).await;
        asking
    }

    /// A session at rest, the question of its ended turn still open.
    async fn idle() -> Self {
        let asking = Self::mid_turn().await;
        asking.end_turn().await;
        assert_eq!(asking.pending().len(), 1, "still open once its turn ended");
        asking
    }

    async fn end_turn(&self) {
        self.gate.open();
        settled(&self.state, &self.session_id).await;
        self.gate.close();
    }

    fn pending(&self) -> Vec<ElicitationId> {
        self.state
            .asks
            .elicitations
            .pending_for(&self.session_id)
            .into_iter()
            .map(|asked| asked.elicitation_id)
            .collect()
    }

    async fn until_pending(&self, count: usize) {
        until("the questions to be held", async || {
            self.pending().len() == count
        })
        .await;
    }

    async fn until_arrived(&self, expected: &[Arrived]) {
        until("the agent to receive it", async || {
            self.wake.arrivals().len() >= expected.len()
        })
        .await;
        assert_eq!(self.wake.arrivals(), expected);
    }

    /// Waits for a pushed row that says whether the session needs the person as `wanted`.
    async fn until_pushed_needing_user(&mut self, wanted: bool) {
        tokio::time::timeout(SOON, async {
            loop {
                let pushed = self.events.recv().await.expect("still publishing");
                if let Event::SessionChanged(params) = pushed.event
                    && params.session.id == self.session_id
                    && params.session.uniji.needs_user.is_some() == wanted
                {
                    return;
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("no row pushed with needs_user set: {wanted}"));
    }

    async fn send(&self, request: PromptRequest) {
        handle_request(ClientRequest::Prompt(request), &self.state)
            .await
            .expect("the message is accepted");
    }

    fn message(&self) -> PromptRequest {
        PromptRequest::text(self.session_id.clone(), "Use SQLite".to_string())
    }
}

#[tokio::test]
async fn an_async_question_outlives_its_turn_and_its_answer_reaches_the_agent() {
    let asking = Asking::mid_turn().await;
    assert_eq!(
        row(&asking.state, &asking.session_id).await.uniji.state,
        Some(SessionState::Running),
        "the turn does not wait for it"
    );
    asking.end_turn().await;

    let pending = asking.pending();
    assert_eq!(pending.len(), 1, "still open once its turn ended");
    handle_request(
        ClientRequest::RespondElicitation(RespondElicitationRequest {
            elicitation_id: pending[0].clone(),
            response: serde_json::from_value(
                json!({"action": "accept", "content": {"store": "SQLite", "name": "uniji"}}),
            )
            .expect("an ACP response"),
        }),
        &asking.state,
    )
    .await
    .expect("the answer is taken");

    asking
        .until_arrived(&[Arrived::Prompt, Arrived::Accepted])
        .await;
    assert_eq!(asking.pending(), []);
}

#[tokio::test]
async fn an_async_question_survives_a_cancel_of_its_turn() {
    let asking = Asking::mid_turn().await;

    let cancel = CancelSessionNotification::new(asking.session_id.clone());
    cancel_session(cancel, &asking.state)
        .await
        .expect("the cancel is sent");
    settled(&asking.state, &asking.session_id).await;

    assert_eq!(asking.pending().len(), 1);
    assert_eq!(asking.wake.arrivals(), [Arrived::Prompt]);
}

#[tokio::test]
async fn an_async_question_outlives_a_turn_the_agent_starts_on_its_own() {
    let asking = Asking::idle().await;

    asking.wake.start(&asking.acp).expect("starts");
    turn_running(&asking.state, &asking.session_id).await;
    asking.wake.end(&asking.acp).expect("ends");
    settled(&asking.state, &asking.session_id).await;

    assert_eq!(asking.pending().len(), 1);
}

#[tokio::test]
async fn a_typed_message_closes_an_idle_sessions_async_question_first() {
    let asking = Asking::idle().await;

    asking.send(asking.message()).await;

    asking
        .until_arrived(&[Arrived::Prompt, Arrived::Dismissed, Arrived::Prompt])
        .await;
    assert_eq!(asking.pending(), []);
}

#[tokio::test]
async fn a_steer_closes_the_async_question_before_it_reaches_the_agent() {
    let asking = Asking::mid_turn().await;

    asking.send(asking.message().steering()).await;

    asking
        .until_arrived(&[Arrived::Prompt, Arrived::Dismissed, Arrived::Steer])
        .await;
    assert!(is_running(&asking.state, &asking.session_id).await);
}

#[tokio::test]
async fn closing_the_async_question_pushes_the_row_that_no_longer_needs_the_person() {
    let mut asking = Asking::mid_turn().await;
    asking.until_pushed_needing_user(true).await;

    asking.send(asking.message().steering()).await;

    asking.until_pushed_needing_user(false).await;
    assert!(is_running(&asking.state, &asking.session_id).await);
}

#[tokio::test]
async fn a_queued_message_closes_the_async_question_as_it_is_accepted() {
    let asking = Asking::mid_turn().await;

    let (state, message) = (asking.state.clone(), asking.message());
    let queued =
        tokio::spawn(async move { handle_request(ClientRequest::Prompt(message), &state).await });
    asking
        .until_arrived(&[Arrived::Prompt, Arrived::Dismissed])
        .await;
    asking.gate.open();
    queued.await.expect("joins").expect("accepted");

    asking
        .until_arrived(&[Arrived::Prompt, Arrived::Dismissed, Arrived::Prompt])
        .await;
}

#[tokio::test]
async fn another_agents_message_leaves_the_async_question_open() {
    let asking = Asking::idle().await;
    let coordinator = new_session(&asking.state).await;

    let mut message = asking.message();
    name_sender(&mut message.meta, coordinator);
    asking.send(message).await;
    asking
        .until_arrived(&[Arrived::Prompt, Arrived::Prompt])
        .await;
    asking.end_turn().await;

    assert_eq!(asking.pending().len(), 1);
}

#[tokio::test]
async fn a_refused_message_leaves_the_async_question_open() {
    let asking = Asking::idle().await;
    let picture: ContentBlock =
        serde_json::from_value(json!({"type": "image", "data": "aGk=", "mimeType": "image/png"}))
            .expect("an ACP image");

    let refused = handle_request(
        ClientRequest::Prompt(PromptRequest::new(asking.session_id.clone(), vec![picture])),
        &asking.state,
    )
    .await
    .expect_err("the agent reads no picture");

    assert_eq!(refused.code, error_code::INVALID_PARAMS);
    assert_eq!(asking.pending().len(), 1);
}

#[tokio::test]
async fn a_typed_message_leaves_a_sub_agents_question_open() {
    let asking = Asking::new().await;
    prompt(&asking.state, &asking.session_id, "work").await;
    turn_handed(&asking.state, &asking.session_id).await;
    asking
        .wake
        .raw(
            &asking.acp,
            &json!({
                "sessionUpdate": "subagent_spawned", "subagentSessionId": CHILD,
                "name": "Explore", "task": "Map the parser", "capabilities": {},
            }),
        )
        .expect("spawns");
    until("the sub-agent to be known", async || {
        asking.state.sessions.lock().await[&asking.session_id]
            .async_tasks
            .background()
            == Some(1)
    })
    .await;
    asking.wake.elicit(CHILD).expect("asks");
    asking.until_pending(1).await;
    asking.wake.elicit_async(CHILD).expect("asks");
    asking.until_pending(2).await;
    let subagents = asking.pending();
    asking.wake.elicit_async(&asking.acp).expect("asks");
    asking.until_pending(3).await;

    asking.send(asking.message().steering()).await;
    asking
        .until_arrived(&[Arrived::Prompt, Arrived::Dismissed, Arrived::Steer])
        .await;

    assert_eq!(asking.pending(), subagents);
}

#[tokio::test]
async fn a_question_without_the_mark_is_cancelled_as_its_turn_ends() {
    let asking = Asking::new().await;
    prompt(&asking.state, &asking.session_id, "work").await;
    turn_handed(&asking.state, &asking.session_id).await;
    asking.wake.elicit(&asking.acp).expect("asks");
    asking.until_pending(1).await;

    asking.end_turn().await;

    asking
        .until_arrived(&[Arrived::Prompt, Arrived::Dismissed])
        .await;
    assert_eq!(asking.pending(), []);
}

#[tokio::test]
async fn a_typed_message_leaves_a_background_question_without_the_mark_open() {
    let asking = Asking::new().await;
    asking.wake.elicit(&asking.acp).expect("asks");
    asking.until_pending(1).await;

    asking.send(asking.message()).await;
    turn_handed(&asking.state, &asking.session_id).await;

    assert_eq!(asking.pending().len(), 1);
    assert_eq!(asking.wake.arrivals(), [Arrived::Prompt]);
}
