//! `shutdown`: the reply first, the signal after it.

use super::*;

/// The ordering the whole verb turns on: `shutdown` produces its answer
/// and asks the connection loop to stop the daemon *afterwards*, leaving
/// the flag untouched until the reply has been written. Signalling from
/// inside the verb — as this used to — let `serve` return, and the runtime
/// drop the connection, while the reply was still an unwritten `Value`.
#[tokio::test]
async fn shutdown_answers_first_and_defers_the_signal_to_the_written_reply() {
    let state = test_state();
    let mut wire = Wire::open(&state).await;

    wire.call(uniji_protocol::daemon::method::SHUTDOWN, Value::Null)
        .await
        .expect("shutdown answers");

    tokio::time::timeout(std::time::Duration::from_secs(5), state.shutdown.wait())
        .await
        .expect("the written reply stops the daemon");
}

/// The companion refusal: a `shutdown` the daemon rejects stops nothing.
#[tokio::test]
async fn a_refused_shutdown_leaves_nothing_to_do_after_the_reply() {
    let state = test_state();
    let mut wire = Wire::raw(&state);

    wire.call(uniji_protocol::daemon::method::SHUTDOWN, Value::Null)
        .await
        .expect_err("shutdown is refused");

    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert!(!state.shutdown.is_triggered());
}

/// The connection an agent's own tools use must not stop the daemon running the agent.
#[tokio::test]
async fn the_trusted_profile_is_not_granted_shutdown() {
    let state = test_state();
    let mut wire = Wire::greeted(Profile::Trusted, &state).await;

    let error = wire
        .call(uniji_protocol::daemon::method::SHUTDOWN, Value::Null)
        .await
        .expect_err("shutdown is answered");

    assert_eq!(error.code, error_code::METHOD_NOT_GRANTED);
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert!(!state.shutdown.is_triggered());
}

#[tokio::test]
async fn shutdown_requires_the_handshake() {
    let state = test_state();

    let mut wire = Wire::raw(&state);
    let error = wire
        .call(
            uniji_protocol::daemon::method::SHUTDOWN,
            serde_json::Value::Null,
        )
        .await
        .expect_err("an un-handshaken caller must not stop the daemon");
    assert!(error.message.to_lowercase().contains("handshake"));
}
