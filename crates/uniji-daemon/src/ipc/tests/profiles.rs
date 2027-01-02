//! Which verbs each connection profile is granted.

use super::*;

#[tokio::test]
async fn the_trusted_profile_is_granted_adapter_list() {
    let state = test_state();
    let mut wire = Wire::greeted(Profile::Trusted, &state).await;

    let result = wire
        .call(method::LIST_AGENTS, json!(null))
        .await
        .expect("answered");

    assert!(result.get("agents").is_some());
}

async fn presence_from(profile: Profile, state: &Arc<SharedState>) -> bool {
    let mut wire = Wire::greeted(profile, state).await;
    let presence = Envelope::notification(
        notification::CLIENT_PRESENCE,
        json!({"visible": true, "sinceActivity": 0}),
    );
    let line = serde_json::to_string(&presence).expect("serializes");
    wire.reply_to(&line).await;
    state.push.anyone_present()
}

#[tokio::test]
async fn a_trusted_profiles_client_presence_is_dropped() {
    let state = test_state();
    assert!(!presence_from(Profile::Trusted, &state).await);
    assert!(presence_from(Profile::Client, &state).await);
}

#[tokio::test]
async fn the_trusted_profile_is_refused_on_the_profile_before_the_session_list_is_read() {
    let state = test_state();
    let mut wire = Wire::greeted(Profile::Trusted, &state).await;

    for (name, params) in [
        (method::CLOSE, json!({"sessionId": "abc"})),
        (method::DELETE, json!({"sessionId": "abc"})),
        (
            method::SET_MARK,
            json!({"sessionId": "abc", "mark": "pinned"}),
        ),
        (method::MARK_READ, json!({"sessionId": "abc"})),
    ] {
        let error = wire.call(name, params).await.expect_err("refused");
        assert_eq!(error.code, error_code::METHOD_NOT_GRANTED, "{name}");
    }
}

#[tokio::test]
async fn the_trusted_profile_is_not_granted_set_parent() {
    let state = test_state();
    let mut wire = Wire::greeted(Profile::Trusted, &state).await;

    let error = wire
        .call(
            method::SET_PARENT,
            json!({"sessionId": "abc", "parent": null}),
        )
        .await
        .expect_err("refused");

    assert_eq!(error.code, error_code::METHOD_NOT_GRANTED);
}

#[tokio::test]
async fn the_trusted_profile_is_not_granted_detach() {
    let state = test_state();
    let mut wire = Wire::greeted(Profile::Trusted, &state).await;

    let error = wire
        .call(method::DETACH, json!({"sessionId": "abc"}))
        .await
        .expect_err("refused");

    assert_eq!(error.code, error_code::METHOD_NOT_GRANTED);
}

/// And the other half: a `client` reaches the session list, so the refusal
/// above is about the profile rather than about the verb being unreachable.
#[tokio::test]
async fn a_client_profile_is_granted_close_and_an_unknown_session_is_answered() {
    let state = test_state();
    let mut wire = Wire::open(&state).await;

    let result = wire
        .call(method::CLOSE, json!({"sessionId": "abc"}))
        .await
        .expect("answered");

    assert_eq!(result, json!({}));
}

#[tokio::test]
async fn the_trusted_profile_is_granted_rename() {
    let state = test_state();
    let mut wire = Wire::greeted(Profile::Trusted, &state).await;

    let error = wire
        .call(method::SET_TITLE, json!({"sessionId": "abc", "title": "x"}))
        .await
        .expect_err("no session by that name");

    // It reached the session list, which is the claim: no session by that
    // name, rather than no permission to ask.
    assert_eq!(error, RpcError::unknown_session("abc"));
    assert_ne!(error.code, error_code::METHOD_NOT_GRANTED);
}

#[tokio::test]
async fn the_trusted_profile_is_granted_elicitation_respond() {
    let state = test_state();
    let mut wire = Wire::greeted(Profile::Trusted, &state).await;

    let error = wire
        .call(
            method::ELICITATION_RESPOND,
            json!({"elicitationId": "elicitation-9", "response": {"action": "decline"}}),
        )
        .await
        .expect_err("answered");

    assert_eq!(error.code, error_code::UNKNOWN_ELICITATION);
}
