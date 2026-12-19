//! The pinned major, a server outside it, and one below the floor.

use uniji_opencode::testing::FakeOpenCode;
use uniji_opencode::{Error, Hub, KNOWN_VERSION, MINIMUM_VERSION, open_pipe};
use uniji_server::pipe::{OpenError, TooOld};

use crate::common::{TOKEN, login};

#[tokio::test]
async fn a_server_of_another_major_is_a_named_error() {
    let fake = FakeOpenCode::start(TOKEN).await;
    fake.set_version("3.0.0");

    let refused = Hub::connect(login(&fake, TOKEN)).await;

    let Err(Error::UnknownVersion { found }) = &refused else {
        panic!("expected UnknownVersion, got {:?}", refused.err());
    };
    assert_eq!(found, "3.0.0");
}

#[tokio::test]
async fn the_error_names_the_version_it_was_read_against() {
    let fake = FakeOpenCode::start(TOKEN).await;
    fake.set_version("1.9.0");

    let message = Hub::connect(login(&fake, TOKEN))
        .await
        .expect_err("refused")
        .to_string();

    assert!(
        message.contains("1.9.0") && message.contains(KNOWN_VERSION),
        "{message}"
    );
}

#[tokio::test]
async fn any_release_of_the_known_major_connects() {
    for version in ["2.2.7", "2.3.99", "2.4.0"] {
        let fake = FakeOpenCode::start(TOKEN).await;
        fake.set_version(version);

        let hub = Hub::connect(login(&fake, TOKEN)).await.expect("connects");

        let upstream = uniji_server::backend::Backend::upstream(hub.as_ref()).expect("advertised");
        assert_eq!(upstream.version.as_deref(), Some(version));
    }
}

#[tokio::test]
async fn a_release_of_another_major_is_refused() {
    for version in ["3.0.0", "1.19.5"] {
        let fake = FakeOpenCode::start(TOKEN).await;
        fake.set_version(version);

        let refused = Hub::connect(login(&fake, TOKEN)).await.err();

        assert!(
            matches!(&refused, Some(Error::UnknownVersion { found }) if found == version),
            "{refused:?}"
        );
    }
}

#[tokio::test]
async fn the_pinned_version_connects() {
    let fake = FakeOpenCode::start(TOKEN).await;
    fake.set_version(KNOWN_VERSION);

    assert!(Hub::connect(login(&fake, TOKEN)).await.is_ok());
}

#[tokio::test]
async fn the_server_version_and_host_are_advertised_as_upstream() {
    let fake = FakeOpenCode::start(TOKEN).await;
    fake.set_hostname("workstation");

    let hub = Hub::connect(login(&fake, TOKEN)).await.expect("connects");

    let upstream = uniji_server::backend::Backend::upstream(hub.as_ref()).expect("advertised");
    assert_eq!(upstream.name, "opencode");
    assert_eq!(upstream.version.as_deref(), Some(KNOWN_VERSION));
    assert_eq!(upstream.hostname.as_deref(), Some("workstation"));
}

#[tokio::test]
async fn an_unpinned_hub_connects_to_any_version_and_advertises_it() {
    let fake = FakeOpenCode::start(TOKEN).await;
    fake.set_version("2.4.0");

    let hub = Hub::connect_unpinned(login(&fake, TOKEN))
        .await
        .expect("connects");

    let upstream = uniji_server::backend::Backend::upstream(hub.as_ref()).expect("advertised");
    assert_eq!(upstream.version.as_deref(), Some("2.4.0"));
}

#[tokio::test]
async fn an_open_outside_the_major_is_a_typed_refusal_naming_both_versions() {
    let fake = FakeOpenCode::start(TOKEN).await;
    fake.set_version("3.0.0");

    let refused = open_pipe(login(&fake, TOKEN), None).await.err();

    let Some(OpenError::UnknownVersion { found, known }) = refused else {
        panic!("expected UnknownVersion, got {refused:?}");
    };
    assert_eq!((found.as_str(), known.as_str()), ("3.0.0", KNOWN_VERSION));
}

#[tokio::test]
async fn an_open_naming_the_servers_version_connects() {
    let fake = FakeOpenCode::start(TOKEN).await;
    fake.set_version("3.0.0");

    let opened = open_pipe(login(&fake, TOKEN), Some("3.0.0".into())).await;

    assert!(opened.is_ok(), "{:?}", opened.err());
}

#[tokio::test]
async fn an_accepted_version_is_served_as_the_line_and_advertised_as_found() {
    let fake = FakeOpenCode::start(TOKEN).await;
    fake.set_version("3.0.0");

    let hub = Hub::connect_accepting(login(&fake, TOKEN), "3.0.0")
        .await
        .expect("connects");

    let upstream = uniji_server::backend::Backend::upstream(hub.as_ref()).expect("advertised");
    assert_eq!(upstream.version.as_deref(), Some("3.0.0"));
}

#[tokio::test]
async fn an_open_naming_another_version_still_refuses() {
    let fake = FakeOpenCode::start(TOKEN).await;
    fake.set_version("3.0.0");

    let refused = open_pipe(login(&fake, TOKEN), Some("3.1.0".into()))
        .await
        .err();

    assert!(
        matches!(&refused, Some(OpenError::UnknownVersion { found, .. }) if found == "3.0.0"),
        "{refused:?}"
    );
}

#[tokio::test]
async fn an_open_below_the_floor_is_refused_as_too_old() {
    let fake = FakeOpenCode::start(TOKEN).await;
    fake.set_version("2.0.0");

    let refused = open_pipe(login(&fake, TOKEN), None).await.err();

    let Some(OpenError::TooOld(too_old)) = refused else {
        panic!("expected TooOld, got {refused:?}");
    };
    assert_eq!(
        too_old,
        TooOld {
            backend: "OpenCode".into(),
            found: "2.0.0".into(),
            minimum: MINIMUM_VERSION.into(),
        }
    );
}

#[tokio::test]
async fn the_floor_connects() {
    let fake = FakeOpenCode::start(TOKEN).await;
    fake.set_version(MINIMUM_VERSION);

    assert!(Hub::connect(login(&fake, TOKEN)).await.is_ok());
}
