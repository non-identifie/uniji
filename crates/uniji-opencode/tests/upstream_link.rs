//! The hub reports its link to the `OpenCode` server as the event stream loses and regains it.

use std::time::Duration;

use uniji_opencode::testing::FakeOpenCode;
use uniji_protocol::backend::BackendLink;
use uniji_server::backend::Backend;
use uniji_server::upstream_link::UpstreamLink;

use crate::common::{TOKEN, connected};

#[tokio::test]
async fn a_server_that_stops_is_reconnecting_and_live_again_when_it_returns() {
    let (fake, hub) = connected().await;
    hub.set_reconnect_delay(Duration::from_millis(20));
    let mut link = hub.upstream_link().expect("a reader");
    assert_eq!(*link.borrow_and_update(), UpstreamLink::live());
    let bind = fake.url().trim_start_matches("http://").to_string();

    fake.drop_event_streams();
    drop(fake);
    let lost = link
        .wait_for(|now| now.link != BackendLink::Live)
        .await
        .expect("the hub lives")
        .clone();
    assert_eq!(lost.link, BackendLink::Reconnecting);
    assert!(lost.reason.is_some());

    let returned = rebind(&bind).await;
    link.wait_for(|now| *now == UpstreamLink::live())
        .await
        .expect("the hub lives");
    assert_eq!(returned.event_streams(), 1);
}

async fn rebind(bind: &str) -> FakeOpenCode {
    for _ in 0..100 {
        if let Ok(fake) = FakeOpenCode::start_on(bind, TOKEN).await {
            return fake;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the address was not freed");
}
