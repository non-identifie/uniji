//! Following a session the way the app does: `session/resume` makes it active on the connection,
//! and the host's later writes stream to it.

use serde_json::json;
use uniji_orca::testing::FakeOrca;
use uniji_protocol::envelope::error_code;
use uniji_server::testing::ServedClient;

use crate::common::{connected, message, session_id};

#[tokio::test]
async fn a_resumed_session_streams_what_the_host_writes_next() {
    let fake = FakeOrca::start().await;
    fake.journal(&session_id(), vec![message("u1", "user", "Hello")]);
    let mut client = ServedClient::greeted(connected(&fake).await).await;

    client.resume(&session_id()).await;

    fake.write(
        &session_id(),
        vec![message("a1", "assistant", "Written in Orca's window")],
    );

    let update = client
        .until(|frame| {
            frame["method"] == "session/update"
                && frame["params"]["update"]["content"][0]["text"] == "Written in Orca's window"
        })
        .await;
    assert_eq!(update["params"]["sessionId"], session_id());
}

#[tokio::test]
async fn resuming_an_unknown_session_is_refused_as_unknown() {
    let fake = FakeOrca::start().await;
    let mut client = ServedClient::greeted(connected(&fake).await).await;

    let refused = client
        .call("session/resume", json!({"sessionId": "no-such-session"}))
        .await;

    assert_eq!(
        refused["error"]["code"],
        error_code::RESOURCE_NOT_FOUND,
        "{refused}"
    );
}
