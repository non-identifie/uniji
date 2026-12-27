//! Which verbs each connection profile is granted.

use super::*;

#[tokio::test]
async fn the_trusted_profile_is_granted_adapter_list() {
    let state = test_state();
    let mut promoted = None;
    initialize_as(Profile::Trusted, &mut promoted, &state).await;

    let response = handle_line(
        &request(2, method::LIST_AGENTS, json!(null)),
        &mut promoted,
        &state,
    )
    .await
    .expect("answered");

    assert!(result_of(&response).get("agents").is_some());
}

async fn presence_from(profile: Profile, state: &Arc<SharedState>) -> bool {
    let mut promoted = None;
    initialize_as(profile, &mut promoted, state).await;
    let presence = Envelope::notification(
        notification::CLIENT_PRESENCE,
        json!({"visible": true, "sinceActivity": 0}),
    );
    let line = serde_json::to_string(&presence).expect("serializes");
    handle_line(&line, &mut promoted, state).await;
    state.push.anyone_present()
}

#[tokio::test]
async fn a_trusted_profiles_client_presence_is_dropped() {
    let state = test_state();
    assert!(!presence_from(Profile::Trusted, &state).await);
    assert!(presence_from(Profile::Client, &state).await);
}

#[tokio::test]
async fn the_trusted_profile_is_not_granted_close() {
    let state = test_state();
    let mut promoted = None;
    initialize_as(Profile::Trusted, &mut promoted, &state).await;

    let response = handle_line(
        &request(2, method::CLOSE, json!({"sessionId": "abc"})),
        &mut promoted,
        &state,
    )
    .await
    .expect("answered");

    assert_eq!(error_of(&response).code, error_code::METHOD_NOT_GRANTED);
    assert_ne!(error_of(&response).code, error_code::METHOD_NOT_FOUND);
    // Refused on the profile, before the session list is consulted.
    assert_ne!(error_of(&response).code, error_code::RESOURCE_NOT_FOUND);
}

#[tokio::test]
async fn the_trusted_profile_is_not_granted_delete() {
    let state = test_state();
    let mut promoted = None;
    initialize_as(Profile::Trusted, &mut promoted, &state).await;

    let response = handle_line(
        &request(2, method::DELETE, json!({"sessionId": "abc"})),
        &mut promoted,
        &state,
    )
    .await
    .expect("answered");

    assert_eq!(error_of(&response).code, error_code::METHOD_NOT_GRANTED);
}

#[tokio::test]
async fn the_trusted_profile_is_not_granted_set_mark() {
    let state = test_state();
    let mut promoted = None;
    initialize_as(Profile::Trusted, &mut promoted, &state).await;

    let response = handle_line(
        &request(
            2,
            method::SET_MARK,
            json!({"sessionId": "abc", "mark": "pinned"}),
        ),
        &mut promoted,
        &state,
    )
    .await
    .expect("answered");

    assert_eq!(error_of(&response).code, error_code::METHOD_NOT_GRANTED);
}

#[tokio::test]
async fn the_trusted_profile_is_not_granted_set_parent() {
    let state = test_state();
    let mut promoted = None;
    initialize_as(Profile::Trusted, &mut promoted, &state).await;

    let response = handle_line(
        &request(
            2,
            method::SET_PARENT,
            json!({"sessionId": "abc", "parent": null}),
        ),
        &mut promoted,
        &state,
    )
    .await
    .expect("answered");

    assert_eq!(error_of(&response).code, error_code::METHOD_NOT_GRANTED);
}

#[tokio::test]
async fn the_trusted_profile_is_not_granted_mark_read() {
    let state = test_state();
    let mut promoted = None;
    initialize_as(Profile::Trusted, &mut promoted, &state).await;

    let response = handle_line(
        &request(2, method::MARK_READ, json!({"sessionId": "abc"})),
        &mut promoted,
        &state,
    )
    .await
    .expect("answered");

    assert_eq!(error_of(&response).code, error_code::METHOD_NOT_GRANTED);
}

/// And the other half: a `client` reaches the session list, so the refusal
/// above is about the profile rather than about the verb being unreachable.
#[tokio::test]
async fn a_client_profile_is_granted_close_and_an_unknown_session_is_answered() {
    let state = test_state();
    let mut promoted = None;
    initialize_as(Profile::Client, &mut promoted, &state).await;

    let response = handle_line(
        &request(2, method::CLOSE, json!({"sessionId": "abc"})),
        &mut promoted,
        &state,
    )
    .await
    .expect("answered");

    assert_eq!(result_of(&response), &json!({}));
}

#[tokio::test]
async fn the_trusted_profile_is_granted_rename() {
    let state = test_state();
    let mut promoted = None;
    initialize_as(Profile::Trusted, &mut promoted, &state).await;

    let response = handle_line(
        &request(
            2,
            method::SET_TITLE,
            json!({"sessionId": "abc", "title": "x"}),
        ),
        &mut promoted,
        &state,
    )
    .await
    .expect("answered");

    // It reached the session list, which is the claim: no session by that
    // name, rather than no permission to ask.
    assert_eq!(error_of(&response), &RpcError::unknown_session("abc"));
    assert_ne!(error_of(&response).code, error_code::METHOD_NOT_GRANTED);
}

#[tokio::test]
async fn the_trusted_profile_is_granted_elicitation_respond() {
    let state = test_state();
    let mut promoted = None;
    initialize_as(Profile::Trusted, &mut promoted, &state).await;

    let response = handle_line(
        &request(
            2,
            method::ELICITATION_RESPOND,
            json!({"elicitationId": "elicitation-9", "response": {"action": "decline"}}),
        ),
        &mut promoted,
        &state,
    )
    .await
    .expect("answered");

    assert_eq!(error_of(&response).code, error_code::UNKNOWN_ELICITATION);
}
