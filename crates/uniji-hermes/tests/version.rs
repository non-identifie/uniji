//! The oldest Hermes the translator serves, read off `/api/status` before the socket opens.

use crate::common::{PASSWORD, TAPE, USERNAME, login};

use uniji_hermes::open_pipe;
use uniji_hermes::testing::FakeHermes;
use uniji_hermes::version::MINIMUM_VERSION;
use uniji_server::pipe::{OpenError, TooOld};

async fn dashboard_at(version: &str) -> FakeHermes {
    let fake = FakeHermes::start(USERNAME, PASSWORD).await;
    fake.play(TAPE);
    fake.set_version(Some(version));
    fake
}

#[tokio::test]
async fn a_hermes_below_the_floor_is_refused_before_capabilities_is_sent() {
    let fake = dashboard_at("0.21.0").await;

    let opened = open_pipe(login(fake.url(), PASSWORD)).await;

    let Err(OpenError::TooOld(too_old)) = opened else {
        panic!("expected a too-old refusal");
    };
    assert_eq!(
        too_old,
        TooOld {
            backend: "Hermes".into(),
            found: "0.21.0".into(),
            minimum: "0.21.4".into(),
        }
    );
    assert_eq!(fake.tickets(), 0, "no socket ticket was asked for");
    assert!(fake.requests().is_empty(), "{:?}", fake.requests());
}

#[tokio::test]
async fn a_hermes_at_the_floor_connects_and_announces_capabilities() {
    let fake = dashboard_at(MINIMUM_VERSION).await;

    let opened = open_pipe(login(fake.url(), PASSWORD)).await;

    assert!(opened.is_ok(), "{:?}", opened.err());
    assert!(
        fake.requests()
            .iter()
            .any(|request| request["method"] == "client.capabilities"),
        "{:?}",
        fake.requests()
    );
}
