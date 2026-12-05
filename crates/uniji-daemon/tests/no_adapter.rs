//! A daemon with no adapter declared still serves, and says how to fix it.

use uniji_daemon::ipc::handle_request;
use uniji_daemon::testing::harness;
use uniji_protocol::{request::ClientRequest, session::NewSessionRequest};

#[tokio::test]
async fn a_daemon_with_no_adapter_starts_and_new_session_names_the_command() {
    let (state, _events) = harness(Vec::new());

    let refusal = handle_request(
        ClientRequest::NewSession(NewSessionRequest::default()),
        &state,
    )
    .await
    .expect_err("no adapter can run the session");

    assert!(refusal.message.contains("uniji agent add"), "{refusal:?}");
    assert_eq!(refusal.reason(), Some("noProvider"));
}
