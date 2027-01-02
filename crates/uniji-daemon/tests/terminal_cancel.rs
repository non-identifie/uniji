//! `terminal/cancel` reaches the adapter only for a held terminal that
//! advertises `capabilities.cancel` and has not exited: `docs/protocol/tool-calls.md`
//! § Background work.

use std::sync::Arc;

use crate::calls::{acp_session_id, new_session, until};
use serde_json::{Value, json};
use uniji_daemon::ipc::handle_request;
use uniji_daemon::state::SharedState;
use uniji_daemon::terminal_cancel::TerminalCancelRequest;
use uniji_daemon::testing::{CancelLog, PromptLog, Wake, waking_stub_runner};
use uniji_protocol::{
    RpcError, error_code,
    prompt::CancelTerminalRequest,
    request::ClientRequest,
    session::{OpenSessionRequest, OpenSessionResponse},
};

const TERMINAL: &str = "term_bg";

fn setup() -> (Arc<SharedState>, Wake) {
    let wake = Wake::new();
    let (state, _events) = uniji_daemon::testing::harness(vec![(
        "stub".to_string(),
        waking_stub_runner(
            "stub",
            None,
            CancelLog::new(),
            wake.clone(),
            PromptLog::new(),
            None,
        ),
    )]);
    (state, wake)
}

async fn terminal(state: &Arc<SharedState>, session_id: &str) -> Option<Value> {
    let result = handle_request(
        ClientRequest::OpenSession(OpenSessionRequest {
            session_id: session_id.to_string(),
            limit: None,
        }),
        state,
    )
    .await
    .expect("the session is in the session list");
    serde_json::from_value::<OpenSessionResponse>(result)
        .expect("decodes")
        .transcript
        .iter()
        .find_map(|entry| {
            let body = serde_json::to_value(&entry.body).ok()?;
            (body["sessionUpdate"] == "terminal_update" && body["terminalId"] == TERMINAL)
                .then_some(body)
        })
}

/// Opens a session holding `TERMINAL` as `update` announces it.
async fn holding(state: &Arc<SharedState>, wake: &Wake, update: Value) -> (String, String) {
    let session_id = new_session(state).await;
    let acp = acp_session_id(state, &session_id).await;
    let mut announced = json!({"sessionUpdate": "terminal_update", "terminalId": TERMINAL});
    if let (Some(announced), Some(fields)) = (announced.as_object_mut(), update.as_object()) {
        announced.extend(fields.clone());
    }
    wake.raw(&acp, &announced).expect("the stub is up");
    until("the terminal to be held", async || {
        terminal(state, &session_id).await.is_some()
    })
    .await;
    (session_id, acp)
}

async fn cancel(state: &Arc<SharedState>, session_id: &str) -> Result<Value, RpcError> {
    handle_request(
        ClientRequest::CancelTerminal(CancelTerminalRequest::new(
            session_id.to_string(),
            TERMINAL.to_string(),
        )),
        state,
    )
    .await
}

#[tokio::test]
async fn a_cancellable_terminal_is_relayed_and_refused_once_it_exited() {
    let (state, wake) = setup();
    let (session_id, acp) = holding(
        &state,
        &wake,
        json!({"command": "sleep 60", "capabilities": {"cancel": {}}}),
    )
    .await;

    let accepted = cancel(&state, &session_id)
        .await
        .expect("the adapter took it");
    assert_eq!(accepted, json!({}));
    assert_eq!(
        wake.terminal_cancels(),
        vec![TerminalCancelRequest {
            session_id: acp.clone(),
            terminal_id: TERMINAL.to_string(),
        }]
    );

    wake.raw(
        &acp,
        &json!({
            "sessionUpdate": "terminal_update", "terminalId": TERMINAL,
            "exitStatus": {"signal": "SIGTERM"}, "capabilities": null,
        }),
    )
    .expect("the stub is up");
    until("the terminal to read exited", async || {
        terminal(&state, &session_id)
            .await
            .is_some_and(|held| held.get("exitStatus").is_some())
    })
    .await;

    let again = cancel(&state, &session_id).await.expect_err("it exited");
    assert_eq!(again.code, error_code::INVALID_PARAMS);
    assert_eq!(wake.terminal_cancels().len(), 1);
}

#[tokio::test]
async fn a_terminal_that_cannot_be_cancelled_never_reaches_the_adapter() {
    for (case, announced) in [
        (
            "exited",
            Some(json!({"capabilities": {"cancel": {}}, "exitStatus": {"exitCode": 0}})),
        ),
        ("without cancel", Some(json!({"command": "ls"}))),
        ("unknown", None),
    ] {
        let (state, wake) = setup();
        let session_id = match announced {
            Some(update) => holding(&state, &wake, update).await.0,
            None => new_session(&state).await,
        };

        let refused = cancel(&state, &session_id).await.expect_err(case);
        assert_eq!(refused.code, error_code::INVALID_PARAMS, "{case}");
        assert_eq!(wake.terminal_cancels(), Vec::new(), "{case}");
    }
}

#[tokio::test]
async fn an_adapter_refusal_is_answered_invalid_params() {
    let (state, wake) = setup();
    let (session_id, _acp) = holding(&state, &wake, json!({"capabilities": {"cancel": {}}})).await;

    wake.decline_terminal_cancels(true);
    let refused = cancel(&state, &session_id).await.expect_err("declined");
    assert_eq!(refused.code, error_code::INVALID_PARAMS);
    assert_eq!(wake.terminal_cancels().len(), 1);
}

#[tokio::test]
async fn cancelling_a_terminal_on_an_unknown_session_is_refused() {
    let (state, _wake) = setup();
    let refused = cancel(&state, "ghost").await.expect_err("refused");
    assert_eq!(refused, RpcError::unknown_session("ghost"));
}
