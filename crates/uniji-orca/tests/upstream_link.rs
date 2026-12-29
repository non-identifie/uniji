//! What the translator reports of its host: gone, back, or refusing it.

use uniji_orca::PAIR_AGAIN;
use uniji_orca::testing::{FakeOrca, recording};
use uniji_protocol::backend::BackendLink;
use uniji_server::backend::Backend as _;
use uniji_server::upstream_link::UpstreamLink;

use crate::common::connected;

async fn becomes(
    reader: &mut tokio::sync::watch::Receiver<UpstreamLink>,
    link: BackendLink,
) -> UpstreamLink {
    let moved = reader.wait_for(|now| now.link == link);
    tokio::time::timeout(std::time::Duration::from_secs(30), moved)
        .await
        .unwrap_or_else(|_| panic!("never {link:?}"))
        .expect("the hub lives")
        .clone()
}

#[tokio::test]
async fn a_dropped_host_reads_reconnecting_until_it_answers() {
    let fake = FakeOrca::start().await;
    let hub = connected(&fake).await;
    let mut reader = hub.upstream_link().expect("a reader");
    assert_eq!(*reader.borrow(), UpstreamLink::live());
    fake.go_silent();

    fake.drop_connections();
    let gone = becomes(&mut reader, BackendLink::Reconnecting).await;
    assert_eq!(gone.reason.as_deref(), Some("the Orca connection closed"));

    fake.speak_again();
    becomes(&mut reader, BackendLink::Live).await;
}

#[tokio::test]
async fn a_host_that_refuses_the_pairing_reads_down_with_the_remedy() {
    let fake = FakeOrca::start().await;
    let hub = connected(&fake).await;
    let mut reader = hub.upstream_link().expect("a reader");

    fake.revoke();
    fake.drop_connections();

    let down = becomes(&mut reader, BackendLink::Down).await;
    let reason = down.reason.expect("a reason");
    assert!(reason.contains(PAIR_AGAIN), "{reason}");
}

#[tokio::test]
async fn a_host_updated_out_of_range_reads_down_naming_its_protocol() {
    let fake = FakeOrca::start().await;
    let hub = connected(&fake).await;
    let mut reader = hub.upstream_link().expect("a reader");
    let mut status = recording()["status"].clone();
    status["runtimeProtocolVersion"] = 4.into();

    fake.replace_status(status);
    fake.drop_connections();

    let down = becomes(&mut reader, BackendLink::Down).await;
    let reason = down.reason.expect("a reason");
    assert!(reason.contains("runtime protocol 4"), "{reason}");
}

#[tokio::test]
async fn a_host_that_falls_silent_with_its_socket_up_is_dialled_again() {
    let fake = FakeOrca::start().await;
    let hub = connected(&fake).await;
    let mut reader = hub.upstream_link().expect("a reader");
    fake.go_silent();
    fake.freeze_connections();
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    tokio::time::pause();
    becomes(&mut reader, BackendLink::Reconnecting).await;
    tokio::time::resume();

    fake.speak_again();
    becomes(&mut reader, BackendLink::Live).await;
}

#[tokio::test]
async fn a_hub_printed_for_a_log_holds_no_token() {
    let fake = FakeOrca::start().await;
    let hub = connected(&fake).await;

    assert!(!format!("{hub:?}").contains("5ca1ab1e"));
}
