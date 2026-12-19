//! Starting a session and prompting it: routing to an adapter and what the transcript records.

use super::*;

/// The compatibility contract the adapter work established, carried onto
/// the envelope: a client predating named adapters calls `new_session`
/// with no params at all, and still gets the default adapter.
#[tokio::test]
async fn a_bare_new_session_still_routes_to_the_default_adapter() {
    let state = test_state();
    let mut promoted = None;
    initialize(&mut promoted, &state).await;

    let line = serde_json::to_string(&Envelope::Request {
        id: RequestId::Number(2),
        method: method::NEW_SESSION.to_string(),
        params: None,
    })
    .expect("serializes");

    let response = handle_line(&line, &mut promoted, &state)
        .await
        .expect("answered");
    assert!(
        is_result(&response),
        "a params-less new_session must succeed, got {response:?}"
    );
}

/// The prompt path is the one live call site `record_entry`'s signature
/// change touched outside the `transcript` module itself: a user's prompt has to
/// land in the transcript as a `message` body with `role: user`, not
/// silently vanish because the call site still built the old shape.
#[tokio::test]
async fn a_prompt_lands_in_the_transcript_as_a_user_message() {
    let state = test_state();
    let mut promoted = None;
    initialize(&mut promoted, &state).await;

    let created = dispatch(
        method::NEW_SESSION,
        json!({"_meta": {"sh.uniji/sessionNew": {"agent": "stub"}}}),
        &mut promoted,
        &state,
    )
    .await
    .expect("a new session is created");
    let created: NewSessionResponse =
        serde_json::from_value(created).expect("a session_created result");

    dispatch(
        method::PROMPT,
        json!({
            "sessionId": created.session_id,
            "prompt": [{"type": "text", "text": "hello there"}],
        }),
        &mut promoted,
        &state,
    )
    .await
    .expect("the prompt is accepted");

    let sessions = state.sessions.lock().await;
    let entry = sessions
        .get(&*created.session_id.0)
        .expect("the session is in the session list");
    let transcript = entry.transcript.lock().await;
    assert_eq!(
        transcript.iter().find_map(said),
        Some(("user_message", "hello there".to_string())),
        "the prompt must be recorded as a user message, not dropped"
    );
}

#[tokio::test]
async fn a_prompt_records_its_blocks_in_one_user_message() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let sessions_dir = dir.path().join("sessions");
    let (state, _events) = harness_at(sessions_dir.clone(), stub_adapter());
    let mut promoted = None;
    initialize(&mut promoted, &state).await;
    let created = dispatch(
        method::NEW_SESSION,
        json!({"_meta": {"sh.uniji/sessionNew": {"agent": "stub"}}}),
        &mut promoted,
        &state,
    )
    .await
    .expect("a new session is created");
    let created: NewSessionResponse =
        serde_json::from_value(created).expect("a session_created result");

    dispatch(
        method::PROMPT,
        json!({
            "sessionId": created.session_id,
            "prompt": [
                {"type": "text", "text": "what is in"},
                {"type": "image", "data": "AAAA", "mimeType": "image/png"},
                {"type": "resource_link", "name": "a.rs", "uri": "file:///tmp/a.rs"},
                {"type": "text", "text": "this file?"}
            ],
        }),
        &mut promoted,
        &state,
    )
    .await
    .expect("the prompt is accepted");

    let sessions = state.sessions.lock().await;
    let entry = sessions
        .get(&*created.session_id.0)
        .expect("the session is in the session list");
    let transcript = entry.transcript.lock().await;
    assert_eq!(
        transcript
            .iter()
            .filter(|entry| matches!(said(entry), Some(("user_message", _))))
            .count(),
        1,
        "{transcript:?}"
    );
    let id = transcript[0].id;
    let body = serde_json::to_value(&transcript[0].body).expect("serialises");
    let image_uri = body["content"][1]["uri"].as_str().unwrap_or_default();
    let media_id = uniji_protocol::prompt::media_id(image_uri)
        .unwrap_or_else(|| panic!("the image is linked into the media scheme: {body}"))
        .to_string();
    assert_eq!(
        body,
        json!({
            "sessionUpdate": "user_message",
            "messageId": format!("msg-{id}"),
            "content": [
                {"type": "text", "text": "what is in"},
                {
                    "type": "resource_link",
                    "name": "image.png",
                    "uri": image_uri,
                    "mimeType": "image/png",
                    "size": 3
                },
                {"type": "resource_link", "name": "a.rs", "uri": "file:///tmp/a.rs"},
                {"type": "text", "text": "this file?"}
            ]
        })
    );
    let kept = std::fs::read(dir.path().join("media").join(&media_id))
        .expect("the image is in the media store");
    assert_eq!(
        kept,
        [0, 0, 0],
        "the image's decoded bytes are what is kept"
    );
}

#[tokio::test]
async fn an_unknown_adapter_is_refused_rather_than_silently_defaulted() {
    let state = test_state();
    let mut promoted = None;
    initialize(&mut promoted, &state).await;

    let response = handle_line(
        &request(
            2,
            method::NEW_SESSION,
            json!({"_meta": {"sh.uniji/sessionNew": {"agent": "nonesuch"}}}),
        ),
        &mut promoted,
        &state,
    )
    .await
    .expect("answered");

    assert_eq!(error_of(&response).code, error_code::INVALID_PARAMS);
}
