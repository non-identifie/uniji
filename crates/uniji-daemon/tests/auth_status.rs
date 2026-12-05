//! An agent's `auth/status_update`: the protocol's accounts page § An agent's sign-in.

use std::time::Duration;

use uniji_daemon::ipc::handle_request;
use uniji_daemon::testing::{harness, signing_out_stub_runner};
use uniji_protocol::entry::v2::{ContentBlock, NoticeSeverity};
use uniji_protocol::{
    event::Event,
    prompt::PromptRequest,
    request::ClientRequest,
    session::{NewSessionRequest, NewSessionResponse},
};

const SOON: Duration = Duration::from_secs(5);

#[tokio::test]
async fn a_signed_out_reading_reaches_clients_before_the_next_prompt_fails() {
    let (state, mut events) = harness(vec![("claude".to_string(), signing_out_stub_runner())]);
    let created = handle_request(
        ClientRequest::NewSession(NewSessionRequest::default()),
        &state,
    )
    .await
    .expect("the adapter starts");
    let session_id = serde_json::from_value::<NewSessionResponse>(created)
        .expect("decodes")
        .session_id
        .to_string();
    let prompt = || {
        ClientRequest::Prompt(PromptRequest::new(
            session_id.clone(),
            vec![ContentBlock::from("hi")],
        ))
    };

    handle_request(prompt(), &state).await.expect("accepted");
    let notice = tokio::time::timeout(SOON, async {
        loop {
            let event = events.recv().await.expect("the bus stays open").event;
            if let Event::SessionNotice(notice) = event {
                return notice;
            }
        }
    })
    .await
    .expect("the sign-out is relayed during the turn that saw it");
    assert_eq!(notice.session_id, session_id);
    assert_eq!(notice.notice.severity, NoticeSeverity::Error);
    assert_eq!(notice.notice.title, "Signed out");

    tokio::time::timeout(SOON, async {
        loop {
            if handle_request(prompt(), &state).await.is_ok() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the next prompt is accepted once the first turn ends");
    tokio::time::timeout(SOON, async {
        loop {
            let event = events.recv().await.expect("the bus stays open").event;
            if let Event::SessionChanged(changed) = event
                && changed.session.uniji.last_error.is_some()
            {
                return;
            }
        }
    })
    .await
    .expect("the next prompt fails on the lapsed login");
}
