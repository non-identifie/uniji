//! Sequence numbers: what a record carries and what a subscription or open reports.

use super::*;
use crate::testing::requests::opened;
use crate::testing::stored_header;

/// The claim the whole design rests on: a record's `seq` is its ordinal in
/// the file. Asserted against the file itself rather than against a second
/// counter, because two counters agreeing is exactly the thing this is not.
#[tokio::test]
async fn a_records_seq_is_its_ordinal_in_the_file() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let (state, _events) = harness_at(dir.path().to_path_buf(), stub_adapter());
    let session_id = "stub:1:s";
    let transcript = Arc::new(Transcript::held(Vec::new()));

    crate::session_file::persist_header(&state, &stored_header(session_id, 1)).await;
    for text in ["one", "two", "three"] {
        record_entry(&state, session_id, &transcript, user_text(text)).await;
    }

    let contents = tokio::fs::read_to_string(
        dir.path()
            .join(crate::session_file::transcript_file_name(session_id)),
    )
    .await
    .expect("the transcript exists");

    // Header + three entries: four lines, and the counter says four.
    assert_eq!(contents.lines().count(), 4);
    assert_eq!(state.sequences.session(session_id).await.current().await, 4);
}

#[tokio::test]
async fn an_unknown_topic_is_refused_rather_than_silently_accepted() {
    let state = test_state();
    let mut wire = Wire::open(&state).await;

    let error = wire
        .call(method::SUBSCRIBE, json!({"topic": "readouts:usage"}))
        .await
        .expect_err("an unknown topic is refused");

    assert_eq!(error.code, error_code::INVALID_PARAMS);
}

#[tokio::test]
async fn the_session_list_is_subscribed_as_sessions() {
    let state = test_state();
    let mut wire = Wire::open(&state).await;

    wire.call(method::SUBSCRIBE, json!({"topic": "sessions"}))
        .await
        .expect("the session list's topic is `sessions`");
}

/// The reply names the session list's count.
#[tokio::test]
async fn a_subscription_answers_its_topics_current_seq() {
    let state = test_state();
    state.publish(session_event_on_the_list(1));
    let mut wire = Wire::open(&state).await;
    let result = wire
        .call(method::SUBSCRIBE, json!({"topic": "sessions"}))
        .await
        .expect("subscribed");
    assert_eq!(
        result,
        json!({"topic": "sessions", "seq": state.session_list_seq()})
    );
}

/// `open_session` hands back the sequence number its snapshot reflects —
/// the field that closes the duplicate-entry defect.
#[tokio::test]
async fn open_session_carries_the_sequence_its_snapshot_reflects() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let (state, _events) = harness_at(dir.path().to_path_buf(), stub_adapter());
    let session_id = "stub:1:s";
    let transcript = Arc::new(Transcript::held(Vec::new()));
    for text in ["one", "two"] {
        record_entry(&state, session_id, &transcript, user_text(text)).await;
    }
    state.sessions.lock().await.insert(
        session_id.to_string(),
        entry_for(session_id, Arc::clone(&transcript)),
    );

    let opened = opened(&state, session_id).await;

    assert_eq!(opened.transcript.len(), 2);
    assert_eq!(
        opened.seq, 2,
        "the snapshot holds both records, so it reflects seq 2"
    );
}
