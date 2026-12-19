//! `shutdown`: the reply first, the signal after it.

use super::*;

/// The ordering the whole verb turns on: `shutdown` produces its answer
/// and asks the connection loop to stop the daemon *afterwards*, leaving
/// the flag untouched until the reply has been written. Signalling from
/// inside the verb — as this used to — let `serve` return, and the runtime
/// drop the connection, while the reply was still an unwritten `Value`.
#[tokio::test]
async fn shutdown_answers_first_and_defers_the_signal_to_the_written_reply() {
    let (state, _events) = crate::testing::harness(vec![(
        "claude".to_string(),
        crate::testing::failing_runner(),
    )]);
    let mut promoted = None;
    initialize(&mut promoted, &state).await;

    let response = handle_line(
        &request(2, uniji_protocol::daemon::method::SHUTDOWN, Value::Null),
        &mut promoted,
        &state,
    )
    .await
    .expect("shutdown is answered");

    assert!(is_result(&response), "shutdown answers, got {response:?}");
    tokio::time::timeout(std::time::Duration::from_secs(5), state.shutdown.wait())
        .await
        .expect("the written reply stops the daemon");
}

/// The companion refusal: a `shutdown` the daemon rejects stops nothing.
#[tokio::test]
async fn a_refused_shutdown_leaves_nothing_to_do_after_the_reply() {
    let (state, _events) = crate::testing::harness(vec![(
        "claude".to_string(),
        crate::testing::failing_runner(),
    )]);
    let mut promoted = None;

    let response = handle_line(
        &request(1, uniji_protocol::daemon::method::SHUTDOWN, Value::Null),
        &mut promoted,
        &state,
    )
    .await
    .expect("shutdown is answered");

    assert!(!is_result(&response), "got {response:?}");
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert!(!state.shutdown.is_triggered());
}

/// The connection an agent's own tools use must not stop the daemon running the agent.
#[tokio::test]
async fn the_trusted_profile_is_not_granted_shutdown() {
    let (state, _events) = crate::testing::harness(vec![(
        "claude".to_string(),
        crate::testing::failing_runner(),
    )]);
    let mut promoted = None;
    initialize_as(Profile::Trusted, &mut promoted, &state).await;

    let response = handle_line(
        &request(2, uniji_protocol::daemon::method::SHUTDOWN, Value::Null),
        &mut promoted,
        &state,
    )
    .await
    .expect("shutdown is answered");

    assert_eq!(error_of(&response).code, error_code::METHOD_NOT_GRANTED);
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert!(!state.shutdown.is_triggered());
}

#[tokio::test]
async fn shutdown_requires_the_handshake() {
    let (state, _events) = crate::testing::harness(vec![(
        "claude".to_string(),
        crate::testing::failing_runner(),
    )]);

    let mut promoted = None;
    let error = dispatch(
        uniji_protocol::daemon::method::SHUTDOWN,
        serde_json::Value::Null,
        &mut promoted,
        &state,
    )
    .await
    .expect_err("an un-handshaken caller must not stop the daemon");
    assert!(error.message.to_lowercase().contains("handshake"));
}
