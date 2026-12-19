//! How an agent's failures and an unreachable adapter are answered to the client.

use super::*;

/// The companion to the test above, and the reason the mapping cannot be
/// a blanket one: a bring-up failure is not the caller's mistake, so it
/// must not arrive wearing the code that says it was. A client sorting on
/// the code has to be able to tell "you named a bad adapter" from "the
/// adapter would not start".
#[tokio::test]
async fn an_adapter_that_cannot_start_is_unavailable_not_invalid_params() {
    let (state, _events) = harness(vec![(
        "broken".to_string(),
        named_failing_runner("npx is not on PATH"),
    )]);
    let mut promoted = None;
    initialize(&mut promoted, &state).await;

    let response = handle_line(
        &request(
            2,
            method::NEW_SESSION,
            json!({"_meta": {"sh.uniji/sessionNew": {"agent": "broken"}}}),
        ),
        &mut promoted,
        &state,
    )
    .await
    .expect("answered");

    assert_eq!(error_of(&response).code, error_code::AGENT_UNAVAILABLE);
}

/// SDK 5 marks its own termination errors with a private origin, so a
/// test reaches them only through a real connection.
async fn a_set_left_unanswered(peer_hangs_up: bool) -> agent_client_protocol::Error {
    use agent_client_protocol::v1::schema::SetSessionConfigOptionRequest;
    use agent_client_protocol::{
        Channel, ConnectionTo, RawJsonRpcMessage, TransportFrame, role::UntypedRole,
    };
    use futures::StreamExt as _;
    use futures::channel::oneshot;

    let (transport, mut peer) = Channel::duplex();
    let (escaped_tx, escaped_rx) = oneshot::channel::<ConnectionTo<UntypedRole>>();
    let driver = UntypedRole.builder().connect_with(transport, async |cx| {
        escaped_tx.send(cx).expect("requester is alive");
        assert!(matches!(
            peer.rx.next().await,
            Some(TransportFrame::Single(RawJsonRpcMessage::Request(_)))
        ));
        if peer_hangs_up {
            drop(peer);
            std::future::pending::<()>().await;
        }
        Ok(())
    });
    let requester = async {
        let cx = escaped_rx.await.expect("connection escaped");
        cx.send_request(SetSessionConfigOptionRequest::new("acp-1", "model", "fast"))
            .block_task()
            .await
            .expect_err("nobody answers the set")
    };
    if peer_hangs_up {
        tokio::select! {
            error = requester => error,
            ended = driver => panic!("the connection ended before the set failed: {ended:?}"),
        }
    } else {
        let (ended, error) = futures::future::join(driver, requester).await;
        ended.expect("the foreground succeeds");
        error
    }
}

#[tokio::test]
async fn a_connection_that_closed_under_a_set_is_unavailable() {
    let closed = a_set_left_unanswered(true).await;
    assert!(agent_client_protocol::is_incoming_transport_closed(&closed));
    assert_eq!(config_refusal(&closed).code, error_code::AGENT_UNAVAILABLE);
}

#[tokio::test]
async fn a_connection_that_terminated_under_a_set_is_unavailable() {
    let terminated = a_set_left_unanswered(false).await;
    assert!(
        agent_client_protocol::is_connection_terminated(&terminated),
        "{terminated:?}"
    );
    assert_eq!(
        config_refusal(&terminated).code,
        error_code::AGENT_UNAVAILABLE
    );
}

#[tokio::test]
async fn a_fork_cursor_is_invalid_params() {
    let state = test_state();
    let mut promoted = None;
    initialize(&mut promoted, &state).await;
    for cursor in [json!("c"), json!(1), json!(true), json!("")] {
        let params = json!({"sessionId": "s", "cursorId": cursor});
        let refused = dispatch(method::FORK, params, &mut promoted, &state)
            .await
            .expect_err("refused");
        assert_eq!(refused.code, error_code::INVALID_PARAMS, "{cursor}");
    }
    for params in [
        json!({"sessionId": "s"}),
        json!({"sessionId": "s", "cursorId": null}),
    ] {
        let refused = dispatch(method::FORK, params, &mut promoted, &state)
            .await
            .expect_err("no session s");
        assert_ne!(refused.code, error_code::INVALID_PARAMS, "decoded");
    }
}

#[tokio::test]
async fn a_list_whose_archived_filter_is_not_one_of_acps_three_answers_invalid_params() {
    let state = test_state();
    let mut promoted = None;
    initialize(&mut promoted, &state).await;
    for filter in [json!(3), json!("all"), json!("_recent")] {
        let params = json!({"archived": filter});
        let refused = dispatch(method::LIST_SESSIONS, params, &mut promoted, &state)
            .await
            .expect_err("refused");
        assert_eq!(refused.code, error_code::INVALID_PARAMS, "{filter}");
    }
}

#[test]
fn a_peer_error_shaped_like_a_termination_is_not_one() {
    let forged = agent_client_protocol::Error::internal_error().data(json!({
        "reason": agent_client_protocol::CONNECTION_TERMINATED_REASON,
        "method": "session/set_config_option",
    }));
    assert_eq!(config_refusal(&forged).code, error_code::INVALID_PARAMS);
}

#[test]
fn a_set_the_sdk_could_not_deliver_or_hear_back_is_unavailable() {
    for data in [
        "response to `session/set_config_option` never received: channel closed",
        "failed to send outgoing request `session/set_config_option`: connection is no longer running",
    ] {
        let failed = agent_client_protocol::Error::internal_error().data(data);
        assert_eq!(
            config_refusal(&failed).code,
            error_code::AGENT_UNAVAILABLE,
            "{data}"
        );
    }
}

#[test]
fn an_agents_internal_error_on_a_set_is_its_refusal() {
    let refusal = agent_client_protocol::Error::internal_error().data("no such option");
    let error = config_refusal(&refusal);
    assert_eq!(error.code, error_code::INVALID_PARAMS);
    assert!(
        error.message.contains("no such option"),
        "{}",
        error.message
    );
}

#[test]
fn an_agents_auth_required_on_a_set_is_relayed() {
    let refusal = agent_client_protocol::Error::auth_required();
    assert_eq!(config_refusal(&refusal).code, error_code::AUTH_REQUIRED);
}

#[test]
fn a_steer_failure_says_whether_the_message_may_have_arrived() {
    let failed = |data: &str| agent_client_protocol::Error::internal_error().data(data);
    let refused = agent_client_protocol::Error::invalid_request();
    let reason = |error: &agent_client_protocol::Error| {
        let refusal = steer_failure(error);
        assert_eq!(refusal.code, error_code::AGENT_UNAVAILABLE);
        refusal.reason().map(str::to_string)
    };

    assert_eq!(
        reason(&failed(
            "failed to send outgoing request `_session/steering`: connection is no longer running"
        ))
        .as_deref(),
        Some("unreachable")
    );
    assert_eq!(
        reason(&failed(
            "response to `_session/steering` never received: the channel closed"
        ))
        .as_deref(),
        Some("unanswered")
    );
    assert_eq!(reason(&refused).as_deref(), Some("agentFailed"));
}
