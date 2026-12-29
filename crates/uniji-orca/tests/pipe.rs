//! The embedded pipe a native client opens: a link that no longer pairs is a refusal, not a drop.

use serde_json::json;
use uniji_orca::open_pipe;
use uniji_orca::testing::FakeOrca;
use uniji_server::pipe::OpenError;
use uniji_server::testing::ServedClient;

#[tokio::test]
async fn the_pipe_opens_against_the_paired_host() {
    let fake = FakeOrca::start().await;

    open_pipe(&fake.pairing_link()).await.expect("opens");
}

#[tokio::test]
async fn a_revoked_token_opens_as_a_refusal() {
    let fake = FakeOrca::start().await;
    fake.revoke();

    let refused = open_pipe(&fake.pairing_link()).await.expect_err("refused");

    assert!(matches!(refused, OpenError::Refused(_)), "{refused:?}");
}

#[tokio::test]
async fn a_changed_host_key_opens_as_a_refusal() {
    let fake = FakeOrca::start().await;
    fake.rekey();

    let refused = open_pipe(&fake.pairing_link()).await.expect_err("refused");

    assert!(matches!(refused, OpenError::Refused(_)), "{refused:?}");
}

#[tokio::test]
async fn a_preview_waiting_for_models_holds_no_other_request() {
    let fake = FakeOrca::start().await;
    fake.listing_catalog(json!({"origin": "unknown"}), None);
    let pipe = open_pipe(&fake.pairing_link()).await.expect("opens");
    let mut client = ServedClient::over(pipe).await;

    let preview = client.send("session/options", json!({}));
    client.result("session/list", json!({})).await;

    let ahead = client.take_passed_over();
    assert!(
        ahead.iter().all(|frame| frame["id"] != preview),
        "the list waited for the preview: {ahead:?}"
    );
}
