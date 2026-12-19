//! What the translator's `initialize` declares.

use crate::common;
use uniji_protocol::initialize::AgentCapabilitiesExt;
use uniji_server::features::Advertises;

#[tokio::test]
async fn initialize_declares_session_fork() {
    let (_fake, hub) = common::connected().await;

    let capabilities = Advertises::capabilities(hub.as_ref())
        .await
        .expect("initialized");

    assert_eq!(
        capabilities.session_capabilities().fork,
        Some(uniji_protocol::initialize::SessionForkCapabilities::new())
    );
}
