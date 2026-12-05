//! Paging a transcript: the protocol's session-setup page § Paging a transcript.

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use uniji_daemon::adapter::AdapterRunner;
use uniji_daemon::ipc::handle_request;
use uniji_daemon::proxy::TraceLog;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{harness, stub_runner};
use uniji_protocol::entry::{EntryBody, TranscriptEntry, v2};
use uniji_protocol::{
    RpcError,
    entry::EntryId,
    error_code,
    request::ClientRequest,
    session::{
        NewSessionRequest, NewSessionResponse, OpenSessionRequest, OpenSessionResponse,
        PageRequest, PageResponse, SessionId,
    },
};

fn daemon() -> Arc<SharedState> {
    let stub: Vec<(String, AdapterRunner)> = vec![(
        "claude".to_string(),
        stub_runner("acp", None, TraceLog::new(), Arc::new(AtomicUsize::new(0))),
    )];
    harness(stub).0
}

/// A session whose transcript holds `count` entries, numbered from 1.
async fn session_with(state: &Arc<SharedState>, count: EntryId) -> SessionId {
    let created = handle_request(
        ClientRequest::NewSession(NewSessionRequest::default()),
        state,
    )
    .await
    .expect("the adapter starts");
    let session_id = serde_json::from_value::<NewSessionResponse>(created)
        .expect("decodes")
        .session_id
        .to_string();
    let sessions = state.sessions.lock().await;
    let entry = sessions.get(&session_id).expect("listed");
    let mut transcript = entry.transcript.lock().await;
    transcript.clear();
    transcript.extend((1..=count).map(|id| {
        TranscriptEntry {
            id,
            turn: 0,
            recorded_at: 0,
            updated_at: 0,
            body: EntryBody::AgentMessage(
                v2::AgentMessage::new(format!("m{id}"))
                    .content(vec![v2::ContentBlock::from(format!("entry {id}"))]),
            ),
        }
    }));
    drop(transcript);
    drop(sessions);
    session_id
}

async fn open(
    state: &Arc<SharedState>,
    session_id: &str,
    limit: Option<u32>,
) -> Result<OpenSessionResponse, RpcError> {
    handle_request(
        ClientRequest::OpenSession(OpenSessionRequest {
            session_id: session_id.to_string(),
            limit,
        }),
        state,
    )
    .await
    .map(|result| serde_json::from_value(result).expect("decodes"))
}

async fn page(
    state: &Arc<SharedState>,
    session_id: &str,
    before: EntryId,
    limit: u32,
) -> Result<PageResponse, RpcError> {
    handle_request(
        ClientRequest::Page(PageRequest {
            session_id: session_id.to_string(),
            before,
            limit,
        }),
        state,
    )
    .await
    .map(|result| serde_json::from_value(result).expect("decodes"))
}

fn ids(entries: &[TranscriptEntry]) -> Vec<EntryId> {
    entries.iter().map(|entry| entry.id).collect()
}

#[tokio::test]
async fn an_open_with_a_limit_answers_the_newest_entries_and_their_marker() {
    let state = daemon();
    let session_id = session_with(&state, 10).await;

    let opened = open(&state, &session_id, Some(4)).await.expect("opens");

    assert_eq!(ids(&opened.transcript), vec![7, 8, 9, 10]);
    assert_eq!(opened.earlier, Some(7));
}

#[tokio::test]
async fn an_open_without_a_limit_answers_the_whole_transcript() {
    let state = daemon();
    let session_id = session_with(&state, 10).await;

    let opened = open(&state, &session_id, None).await.expect("opens");

    assert_eq!(ids(&opened.transcript), (1..=10).collect::<Vec<_>>());
    assert_eq!(opened.earlier, None);
}

#[tokio::test]
async fn an_open_whose_limit_covers_the_transcript_has_nothing_earlier() {
    let state = daemon();
    let session_id = session_with(&state, 3).await;

    let opened = open(&state, &session_id, Some(3)).await.expect("opens");

    assert_eq!(ids(&opened.transcript), vec![1, 2, 3]);
    assert_eq!(opened.earlier, None);
}

#[tokio::test]
async fn pages_walk_back_from_the_open_to_the_transcripts_head() {
    let state = daemon();
    let session_id = session_with(&state, 10).await;
    let opened = open(&state, &session_id, Some(4)).await.expect("opens");

    let mut read = ids(&opened.transcript);
    let mut earlier = opened.earlier;
    let mut pages = Vec::new();
    while let Some(before) = earlier {
        let older = page(&state, &session_id, before, 4).await.expect("pages");
        pages.push(ids(&older.transcript));
        read.splice(0..0, ids(&older.transcript));
        earlier = older.earlier;
    }

    assert_eq!(pages, vec![vec![3, 4, 5, 6], vec![1, 2]]);
    assert_eq!(read, (1..=10).collect::<Vec<_>>());
}

#[tokio::test]
async fn a_page_carries_the_sequence_it_reflects() {
    let state = daemon();
    let session_id = session_with(&state, 5).await;
    let opened = open(&state, &session_id, Some(2)).await.expect("opens");

    let older = page(&state, &session_id, 4, 2).await.expect("pages");

    assert_eq!(older.seq, opened.seq);
    assert_eq!(older.session_id, session_id);
}

#[tokio::test]
async fn a_zero_limit_is_refused() {
    let state = daemon();
    let session_id = session_with(&state, 3).await;

    let opened = open(&state, &session_id, Some(0))
        .await
        .expect_err("refused");
    let paged = page(&state, &session_id, 3, 0).await.expect_err("refused");

    assert_eq!(opened.code, error_code::INVALID_PARAMS);
    assert_eq!(paged.code, error_code::INVALID_PARAMS);
}

#[tokio::test]
async fn a_page_of_an_unknown_session_is_refused() {
    let state = daemon();

    let refused = page(&state, "nobody:1:x", 5, 2).await.expect_err("refused");

    assert_eq!(refused, RpcError::unknown_session("nobody:1:x"));
}
