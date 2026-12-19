//! `_sh.uniji/self/send`: a session messages another, under a bound token's authority.

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

use serde_json::json;
use uniji_daemon::ipc::{handle_daemon_request, handle_request};
use uniji_daemon::message_hops::MESSAGE_HOPS_MAX;
use uniji_daemon::proxy::TraceLog;
use uniji_daemon::state::{SharedState, TurnControl};
use uniji_daemon::testing::{Gate, harness, stub_runner};
use uniji_protocol::RpcError;
use uniji_protocol::daemon::{DaemonRequest, SendSelfRequest};
use uniji_protocol::entry::EntryBody;
use uniji_protocol::error_code;
use uniji_protocol::prompt::{PromptRequest, PromptRequestExt};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{
    ArchiveSessionRequest, NewSessionRequest, NewSessionResponse, OpenSessionRequest,
    OpenSessionResponse, SessionId, SetSessionTitleRequest,
};

const SOON: Duration = Duration::from_secs(5);

fn daemon(gate: Option<Gate>) -> Arc<SharedState> {
    let gated = stub_runner("g", gate, TraceLog::new(), Arc::new(AtomicUsize::new(0)));
    let plain = stub_runner("s", None, TraceLog::new(), Arc::new(AtomicUsize::new(0)));
    harness(vec![
        ("stub".to_string(), plain),
        ("gated".to_string(), gated),
    ])
    .0
}

async fn started_on(state: &Arc<SharedState>, adapter: &str) -> SessionId {
    let created = handle_request(
        ClientRequest::NewSession(NewSessionRequest::default().with_adapter(adapter.to_string())),
        state,
    )
    .await
    .expect("starts");
    serde_json::from_value::<NewSessionResponse>(created)
        .expect("decodes")
        .session_id
        .to_string()
}

fn bound(state: &Arc<SharedState>, session_id: &str) -> String {
    let tokens = state.extensions.session_tokens();
    let token = tokens.mint().expect("mints");
    tokens.bind(&token, session_id.to_string());
    token
}

async fn send(
    state: &Arc<SharedState>,
    token: &str,
    to: &str,
    message: &str,
) -> Result<serde_json::Value, RpcError> {
    handle_daemon_request(
        DaemonRequest::SendSelf(SendSelfRequest {
            token: token.to_string(),
            session_id: to.to_string(),
            message: message.to_string(),
        }),
        state,
    )
    .await
}

/// Each prompt's sending session, `None` for a person's, and its text.
async fn received(state: &Arc<SharedState>, session_id: &str) -> Vec<(Option<String>, String)> {
    let result = handle_request(
        ClientRequest::OpenSession(OpenSessionRequest {
            session_id: session_id.to_string(),
            limit: None,
        }),
        state,
    )
    .await
    .expect("opens");
    serde_json::from_value::<OpenSessionResponse>(result)
        .expect("decodes")
        .transcript
        .into_iter()
        .filter_map(|entry| {
            let sender = match &entry.body {
                EntryBody::UserMessage(_) => None,
                EntryBody::SessionMessage(message) => {
                    message.sender_session_id.value().map(ToString::to_string)
                }
                _ => return None,
            };
            Some((sender, entry.body.text().unwrap_or_default()))
        })
        .collect()
}

async fn eventually_received(
    state: &Arc<SharedState>,
    session_id: &str,
    count: usize,
) -> Vec<(Option<String>, String)> {
    tokio::time::timeout(SOON, async {
        loop {
            let found = received(state, session_id).await;
            if found.len() >= count {
                return found;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the message is recorded")
}

async fn wait_for_turn(state: &Arc<SharedState>, session_id: &str) {
    tokio::time::timeout(SOON, async {
        loop {
            let running = state.sessions.lock().await[session_id]
                .turn
                .as_ref()
                .is_some_and(TurnControl::is_running);
            if running {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("a turn starts");
}

#[tokio::test]
async fn a_message_lands_naming_its_sender_and_framed_for_the_agent() {
    let state = daemon(None);
    let caller = started_on(&state, "stub").await;
    handle_request(
        ClientRequest::SetTitle(SetSessionTitleRequest::new(
            caller.clone(),
            "Coordinator".to_string(),
        )),
        &state,
    )
    .await
    .expect("titled");
    let recipient = started_on(&state, "stub").await;
    let token = bound(&state, &caller);

    let answer = send(&state, &token, &recipient, "run the tests")
        .await
        .expect("sent");

    assert_eq!(answer, json!({"queued": false}));
    let landed = eventually_received(&state, &recipient, 1).await;
    let (sender, text) = &landed[0];
    assert_eq!(sender.as_ref(), Some(&caller));
    assert!(
        text.starts_with(&format!("From session {caller} (“Coordinator”)")),
        "{text}"
    );
    assert!(
        text.contains(&format!("reply with send_message to {caller}")),
        "{text}"
    );
    assert!(text.ends_with("run the tests"), "{text}");
}

#[tokio::test]
async fn a_message_sent_mid_turn_queues_and_is_answered_at_once() {
    let gate = Gate::closed();
    let state = daemon(Some(gate.clone()));
    let caller = started_on(&state, "stub").await;
    let recipient = started_on(&state, "gated").await;
    let token = bound(&state, &caller);
    let first = tokio::spawn({
        let state = Arc::clone(&state);
        let recipient = recipient.clone();
        async move {
            handle_request(
                ClientRequest::Prompt(PromptRequest::text(recipient, "work".to_string())),
                &state,
            )
            .await
        }
    });
    wait_for_turn(&state, &recipient).await;

    let answer = tokio::time::timeout(SOON, send(&state, &token, &recipient, "and the docs"))
        .await
        .expect("answered without waiting for the running turn")
        .expect("sent");

    assert_eq!(answer, json!({"queued": true}));
    assert_eq!(received(&state, &recipient).await.len(), 1);
    gate.open();
    first
        .await
        .expect("joins")
        .expect("the first prompt is accepted");
    let landed = eventually_received(&state, &recipient, 2).await;
    assert_eq!(landed[1].0, Some(caller));
}

#[tokio::test]
async fn a_message_to_itself_an_archived_or_unknown_session_is_refused() {
    let state = daemon(None);
    let caller = started_on(&state, "stub").await;
    let archived = started_on(&state, "stub").await;
    handle_request(
        ClientRequest::Archive(ArchiveSessionRequest::new(archived.clone())),
        &state,
    )
    .await
    .expect("archives");
    let token = bound(&state, &caller);

    let to_itself = send(&state, &token, &caller, "hi")
        .await
        .expect_err("refused");
    let to_archived = send(&state, &token, &archived, "hi")
        .await
        .expect_err("refused");
    let to_unknown = send(&state, &token, "stub:1:nobody", "hi")
        .await
        .expect_err("refused");
    let empty = send(&state, &token, &archived, "  ")
        .await
        .expect_err("refused");

    assert!(
        to_itself.message.contains("cannot message itself"),
        "{to_itself:?}"
    );
    assert!(
        to_archived.message.contains("is archived"),
        "{to_archived:?}"
    );
    assert_eq!(
        to_unknown.code,
        error_code::RESOURCE_NOT_FOUND,
        "{to_unknown:?}"
    );
    assert!(empty.message.contains("the message is empty"), "{empty:?}");
    assert_eq!(received(&state, &caller).await.len(), 0);
    assert_eq!(received(&state, &archived).await.len(), 0);
    assert!(
        state.sessions.lock().await[&archived].archived_at.is_some(),
        "a refused message does not revive it"
    );
}

#[tokio::test]
async fn an_unbound_token_sends_nothing() {
    let state = daemon(None);
    let recipient = started_on(&state, "stub").await;
    let unbound = state.extensions.session_tokens().mint().expect("mints");

    let refused = send(&state, &unbound, &recipient, "hi")
        .await
        .expect_err("refused");

    assert!(
        refused.message.contains("this session is gone"),
        "{refused:?}"
    );
    assert_eq!(received(&state, &recipient).await.len(), 0);
}

#[tokio::test]
async fn a_send_past_the_budget_is_refused_with_a_readable_error() {
    let state = daemon(None);
    let a = started_on(&state, "stub").await;
    let b = started_on(&state, "stub").await;
    let (token_a, token_b) = (bound(&state, &a), bound(&state, &b));
    for hop in 0..MESSAGE_HOPS_MAX {
        let (token, to) = if hop % 2 == 0 {
            (&token_a, &b)
        } else {
            (&token_b, &a)
        };
        send(&state, token, to, "next").await.expect("sent");
        let count = usize::try_from(hop / 2 + 1).expect("small");
        eventually_received(&state, to, count).await;
    }

    let refused = send(&state, &token_a, &b, "next")
        .await
        .expect_err("past the budget");

    assert_eq!(refused.code, error_code::INVALID_REQUEST, "{refused:?}");
    assert!(
        refused.message.contains("since a person last wrote"),
        "{refused:?}"
    );
}

#[tokio::test]
async fn a_message_titles_an_untitled_recipient_from_its_text_not_the_line_before_it() {
    let state = daemon(None);
    let caller = started_on(&state, "stub").await;
    let recipient = started_on(&state, "stub").await;
    let token = bound(&state, &caller);

    send(&state, &token, &recipient, "Run the parser tests")
        .await
        .expect("sent");
    eventually_received(&state, &recipient, 1).await;

    let label = tokio::time::timeout(SOON, async {
        loop {
            let label = state.sessions.lock().await[&recipient].label.clone();
            if !label.starts_with("Session ") {
                return label;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the recipient is titled");
    assert_eq!(label, "Run the parser tests");
}
