//! Sequence numbers: what a record carries and what a subscription or open reports.

use super::*;

/// The claim the whole design rests on: a record's `seq` is its ordinal in
/// the file. Asserted against the file itself rather than against a second
/// counter, because two counters agreeing is exactly the thing this is not.
#[tokio::test]
async fn a_records_seq_is_its_ordinal_in_the_file() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let (state, _events) = harness_at(dir.path().to_path_buf(), stub_adapter());
    let session_id = "stub:1:s";
    let transcript = Arc::new(Transcript::held(Vec::new()));

    crate::session_file::persist_header(
        &state,
        &crate::session_file::SessionHeader {
            version: crate::stored::FORMAT_VERSION,
            session_id: session_id.to_string(),
            label: "Session 1".to_string(),
            label_n: 1,
            adapter: "stub".to_string(),
            generation: 1,
            created_at: 1,
            acp_session_id: None,
            cwd: None,
            worktree: None,
            repo: None,
            notify: true,
            scripted: false,
            unattended: false,
            parent: None,
            origin: None,
            inherits_through: None,
            unfinished_turn: None,
            subagent: false,
        },
    )
    .await;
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
    let mut promoted = None;
    initialize(&mut promoted, &state).await;

    let error = dispatch(
        method::SUBSCRIBE,
        json!({"topic": "readouts:usage"}),
        &mut promoted,
        &state,
    )
    .await
    .expect_err("an unknown topic is refused");

    assert_eq!(error.code, error_code::INVALID_PARAMS);
}

#[tokio::test]
async fn the_session_list_is_subscribed_as_sessions() {
    let state = test_state();
    let mut promoted = None;
    initialize(&mut promoted, &state).await;

    dispatch(
        method::SUBSCRIBE,
        json!({"topic": "sessions"}),
        &mut promoted,
        &state,
    )
    .await
    .expect("the session list's topic is `sessions`");
}

/// The reply names the session list's count.
#[tokio::test]
async fn a_subscription_answers_its_topics_current_seq() {
    let state = test_state();
    state.publish(session_event_on_the_list(1));
    let mut promoted = None;
    initialize(&mut promoted, &state).await;
    let result = dispatch(
        method::SUBSCRIBE,
        json!({"topic": "sessions"}),
        &mut promoted,
        &state,
    )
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
        SessionEntry {
            last_prompt_at: None,
            label_origin: LabelOrigin::Ordinal,
            title_requests: crate::state::TitleRequests::default(),
            label: "Session 1".to_string(),
            label_n: 1,
            adapter: "stub".to_string(),
            generation: 1,
            created_at: 1,
            acp_session_id: None,
            cwd: None,
            repo: None,
            worktree: None,
            source_worktree: None,
            errored: false,
            prompt_tx: None,
            binding: Arc::new(Mutex::new(())),
            admission: Arc::default(),
            turn: None,
            transcript: Arc::clone(&transcript),
            last_activity_at: None,
            last_error: None,
            config: crate::config::SessionConfig::default(),
            config_handle: None,
            steer_handle: None,
            prompt_capabilities: None,
            forks: false,
            system_prompt: None,
            system_prompt_offer: None,
            client_setup: crate::client_setup::ClientSetup::default(),
            setup_offer: uniji_protocol::session::SetupOffer::default(),
            started_with_config: false,
            archived_at: None,
            usage: None,
            available_commands: Vec::new(),
            async_tasks: crate::air_tasks::AsyncTasks::default(),
            prompt_suggestions: crate::air_suggestions::Predicted::default(),
            agent_cursors: crate::agent_cursors::AgentCursors::default(),
            message_hops: 0,
            unread_since: None,
            pending_context_lost: None,
            pending_worktree_recut: None,
            pending_worktree_unrestored: None,
            mark: uniji_protocol::session::SessionMark::Unmarked,
            pending_archive: None,
            archive_arm: 0,
            attention: crate::attention::Attention::default(),
            finish_notice: None,
            notify: true,
            scripted: false,
            unattended: false,
            parent: None,
            origin: None,
            inherits_through: None,
            unfinished_turn: None,
        },
    );

    let opened = handle_request(
        ClientRequest::OpenSession(OpenSessionRequest {
            session_id: session_id.to_string(),
            limit: None,
        }),
        &state,
    )
    .await
    .expect("the session opens");
    let opened: OpenSessionResponse = serde_json::from_value(opened).expect("decodes");

    assert_eq!(opened.transcript.len(), 2);
    assert_eq!(
        opened.seq, 2,
        "the snapshot holds both records, so it reflects seq 2"
    );
}
