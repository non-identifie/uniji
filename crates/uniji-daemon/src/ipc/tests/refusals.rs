//! Requests refused whatever the profile: unknown methods, bad envelopes, uploads for no session.

use super::*;

#[tokio::test]
async fn hello_is_an_unknown_method() {
    let state = test_state();
    let mut promoted = None;
    initialize(&mut promoted, &state).await;

    let response = handle_line(&request(2, "hello", json!({})), &mut promoted, &state)
        .await
        .expect("a request is answered");

    assert_eq!(error_of(&response).code, error_code::METHOD_NOT_FOUND);
}

#[tokio::test]
async fn an_upload_for_a_session_the_daemon_lacks_is_refused() {
    let state = test_state();
    let mut promoted = None;
    initialize(&mut promoted, &state).await;

    let params = json!({"sessionId": "x", "name": "a", "mimeType": "text/plain", "data": ""});
    let response = handle_line(
        &request(2, method::FILE_UPLOAD, params),
        &mut promoted,
        &state,
    )
    .await
    .expect("a request is answered");

    assert_eq!(error_of(&response), &RpcError::unknown_session("x"));
}

#[tokio::test]
async fn an_unknown_method_after_initialize_is_method_not_found() {
    let state = test_state();
    let mut promoted = None;
    initialize(&mut promoted, &state).await;

    // A name nothing will plausibly claim later.
    let response = handle_line(
        &request(2, "no_such_verb", Value::Null),
        &mut promoted,
        &state,
    )
    .await
    .expect("a request is answered");

    assert_eq!(error_of(&response).code, error_code::METHOD_NOT_FOUND);
}

#[tokio::test]
async fn a_malformed_line_is_answered_not_dropped() {
    let state = test_state();
    let mut promoted = None;

    let response = handle_line("{not json", &mut promoted, &state)
        .await
        .expect("a malformed line is answered");

    assert_eq!(error_of(&response).code, error_code::PARSE_ERROR);
    assert!(matches!(response, Envelope::Response { id: None, .. }));
}

#[tokio::test]
async fn valid_json_that_is_not_an_envelope_is_an_invalid_request_not_a_parse_error() {
    let state = test_state();
    let mut promoted = None;

    // Parses as JSON, but is none of the three envelope shapes.
    let response = handle_line(r#"{"jsonrpc":"2.0","id":1}"#, &mut promoted, &state)
        .await
        .expect("answered");

    assert_eq!(error_of(&response).code, error_code::INVALID_REQUEST);
}

#[tokio::test]
async fn a_foreign_jsonrpc_version_is_an_invalid_request() {
    let state = test_state();
    let mut promoted = None;

    let response = handle_line(
        r#"{"jsonrpc":"1.0","id":1,"method":"hello"}"#,
        &mut promoted,
        &state,
    )
    .await
    .expect("answered");

    assert_eq!(error_of(&response).code, error_code::INVALID_REQUEST);
}
