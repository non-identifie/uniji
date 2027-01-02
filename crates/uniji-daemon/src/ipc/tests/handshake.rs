//! The handshake: `initialize`, what it promotes, and what a connection may do before it.

use super::*;

#[tokio::test]
async fn the_handshake_info_carries_the_daemons_release() {
    let state = test_state();
    let result = initialize_result_from(&state).await;
    assert_eq!(result.info.version, state.product_version.to_string());
}

#[tokio::test]
async fn a_method_nobody_defines_is_unknown_to_the_trusted_profile() {
    let state = test_state();
    let mut wire = Wire::greeted(Profile::Trusted, &state).await;

    let error = wire
        .call("_sh.uniji/not/a/method", json!({}))
        .await
        .expect_err("answered");

    assert_eq!(error.code, error_code::METHOD_NOT_FOUND);
}

#[tokio::test]
async fn a_verb_before_initialize_is_rejected_and_does_not_promote() {
    let state = test_state();
    let mut wire = Wire::raw(&state);

    let error = wire
        .call(method::LIST_SESSIONS, Value::Null)
        .await
        .expect_err("a request is answered");

    assert_eq!(error, RpcError::initialize_required(method::LIST_SESSIONS));
    let again = wire
        .call(method::LIST_SESSIONS, Value::Null)
        .await
        .expect_err("a rejected verb must not promote the connection");
    assert_eq!(again, RpcError::initialize_required(method::LIST_SESSIONS));
}

#[tokio::test]
async fn an_unknown_method_before_initialize_reports_the_handshake_not_the_method() {
    let state = test_state();
    let mut wire = Wire::raw(&state);

    let error = wire
        .call("subscribe", Value::Null)
        .await
        .expect_err("a request is answered");

    assert_eq!(error, RpcError::initialize_required("subscribe"));
}

#[tokio::test]
async fn an_acp_initialize_is_answered_as_acp_and_promotes_a_client() {
    let state = test_state();
    let mut wire = Wire::raw(&state);
    let params = json!({
        "protocolVersion": 2,
        "info": {"name": "zed", "version": "0.200.0"},
        "capabilities": {"elicitation": {"form": {}}},
    });

    let result = wire
        .call(method::INITIALIZE, params)
        .await
        .expect("initialize is answered");

    let result: uniji_protocol::entry::v2::InitializeResponse =
        serde_json::from_value(result).expect("an ACP client decodes the result");
    assert_eq!(
        result.protocol_version,
        uniji_protocol::initialize::ACP_PROTOCOL_VERSION
    );
    assert_eq!(result.info.name, "uniji-daemon");
    assert!(result.capabilities.session.is_some());
    wire.call(method::LIST_SESSIONS, Value::Null)
        .await
        .expect("a request is answered");
}

#[tokio::test]
async fn the_trusted_profile_completes_the_handshake_and_gains_the_granted_verbs() {
    let state = test_state();
    let mut wire = Wire::raw(&state);

    let response = wire
        .call(method::INITIALIZE, initialize_params(Profile::Trusted))
        .await
        .expect("initialize is answered");

    let result: InitializeResponse = serde_json::from_value(response.clone()).expect("decodes");
    let uniji = result.uniji().expect("Uniji's members");
    assert_eq!(
        response["_meta"]["sh.uniji/initialize"].get("profile"),
        None,
        "the profile is not echoed"
    );
    assert_eq!(
        uniji.version,
        uniji_protocol::initialize::protocol_version()
    );

    wire.call(method::LIST_SESSIONS, Value::Null)
        .await
        .expect("the trusted profile is granted session/list");
}

#[tokio::test]
async fn a_different_version_is_refused() {
    let state = test_state();
    let mut wire = Wire::raw(&state);

    let mut params = InitializeRequest::uniji_client(
        uniji_protocol::initialize::Implementation::new("uniji-test", "0.0.0"),
    );
    uniji_protocol::meta::put(
        &mut params.meta,
        uniji_protocol::meta::key::INITIALIZE,
        &uniji_protocol::initialize::InitializeRequestMeta {
            version: Some(uniji_protocol::initialize::protocol_version().next_break()),
        },
    );
    let error = wire
        .call(
            method::INITIALIZE,
            serde_json::to_value(params).expect("serializes"),
        )
        .await
        .expect_err("initialize is answered");

    assert_eq!(error.code, error_code::UNSUPPORTED_PROTOCOL_VERSION);
    wire.call(method::LIST_SESSIONS, Value::Null)
        .await
        .expect_err("a refused initialize must not promote");
}

#[tokio::test]
async fn a_repeated_initialize_replaces_the_previous_until_another_request() {
    let state = test_state();
    let mut wire = Wire::open(&state).await;

    wire.call(method::INITIALIZE, initialize_params(Profile::Trusted))
        .await
        .expect("initialize is answered");
    let refused = wire
        .call(method::INITIALIZE, json!({"protocolVersion": 1}))
        .await
        .expect_err("initialize is answered");

    assert_eq!(refused.code, error_code::UNSUPPORTED_ACP_VERSION);
    let closed = wire
        .call(method::CLOSE, json!({"sessionId": "abc"}))
        .await
        .expect_err("the trusted profile holds");
    assert_eq!(closed.code, error_code::METHOD_NOT_GRANTED);

    wire.call("hello", json!({}))
        .await
        .expect_err("no such method");
    let late = wire
        .call(method::INITIALIZE, initialize_params(Profile::Client))
        .await
        .expect_err("initialize is answered");

    assert_eq!(late, RpcError::already_initialized());
}

#[tokio::test]
async fn a_resume_refused_for_its_replay_still_counts_as_a_request() {
    let state = test_state();
    let mut wire = Wire::open(&state).await;
    let params = json!({"sessionId": "s1", "replayFrom": {"type": "entry"}});
    let refused = wire
        .call(method::RESUME, params)
        .await
        .expect_err("the resume is answered");
    assert_eq!(refused.code, error_code::INVALID_PARAMS);

    let late = wire
        .call(method::INITIALIZE, initialize_params(Profile::Client))
        .await
        .expect_err("initialize is answered");

    assert_eq!(late, RpcError::already_initialized());
}
