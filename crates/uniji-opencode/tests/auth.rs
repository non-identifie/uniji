//! The token as basic-auth password, and a refused one as a named error.

use uniji_opencode::testing::FakeOpenCode;
use uniji_opencode::{Error, Hub};
use uniji_protocol::session::ListSessionsRequest;

use crate::common::{TOKEN, connected, login};

#[tokio::test]
async fn the_token_is_sent_as_the_basic_auth_password_of_the_opencode_user() {
    let (fake, _hub) = connected().await;

    assert_eq!(fake.targets(), ["/api/info", "/api/location"]);
}

#[tokio::test]
async fn a_refused_token_is_a_named_error_at_connect() {
    let fake = FakeOpenCode::start(TOKEN).await;

    let refused = Hub::connect(login(&fake, "1893456000.forged")).await;

    assert!(
        matches!(refused, Err(Error::TokenRefused)),
        "{:?}",
        refused.err()
    );
}

#[tokio::test]
async fn a_token_refused_while_listing_asks_to_pair_again() {
    let (fake, hub) = connected().await;
    fake.set_token("rotated");

    let error = hub
        .list_sessions(
            ListSessionsRequest::default()
                .archived(uniji_protocol::session::SessionArchiveFilter::Include),
        )
        .await
        .expect_err("refused");

    assert!(error.message.contains("pair again"), "{}", error.message);
}

#[tokio::test]
async fn a_server_on_the_ipv6_loopback_is_reached() {
    let Ok(fake) = FakeOpenCode::start_on("[::1]:0", TOKEN).await else {
        eprintln!("no IPv6 loopback on this host; nothing to read");
        return;
    };
    fake.set_pages(crate::common::pages());

    let hub = Hub::connect(login(&fake, TOKEN)).await.expect("connects");

    let listed = hub
        .list_sessions(
            ListSessionsRequest::default()
                .archived(uniji_protocol::session::SessionArchiveFilter::Include),
        )
        .await
        .expect("listed");
    assert_eq!(listed["sessions"].as_array().map(Vec::len), Some(4));
}
