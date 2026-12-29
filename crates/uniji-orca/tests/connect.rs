//! The handshake against the fake host, and each refusal surfacing as a named error.

use serde_json::json;
use uniji_orca::testing::{FakeOrca, recording};
use uniji_orca::version::Incompatible;
use uniji_orca::{ConnectError, Hub, Pairing};

fn pairing(fake: &FakeOrca) -> Pairing {
    Pairing::parse(&fake.pairing_link()).expect("the fake host's link reads")
}

#[tokio::test]
async fn the_handshake_completes_against_the_pinned_host() {
    let fake = FakeOrca::start().await;

    Hub::connect(&pairing(&fake)).await.expect("connects");
}

#[tokio::test]
async fn a_host_key_other_than_the_pinned_one_is_refused() {
    let fake = FakeOrca::start().await;
    fake.rekey();

    let refused = Hub::connect(&pairing(&fake)).await.expect_err("refused");

    assert!(
        matches!(refused, ConnectError::HostKeyMismatch { .. }),
        "{refused:?}"
    );
}

#[tokio::test]
async fn a_revoked_token_is_refused_as_unauthorized() {
    let fake = FakeOrca::start().await;
    fake.revoke();

    let refused = Hub::connect(&pairing(&fake)).await.expect_err("refused");

    assert_eq!(
        refused,
        ConnectError::Unauthorized {
            code: "unauthorized".into()
        }
    );
}

#[tokio::test]
async fn an_auth_reply_that_is_neither_yes_nor_no_is_a_protocol_failure() {
    for reply in [
        json!({"type": "e2ee_authenticated", "v": 2, "transcriptHashB64": "another"}),
        json!({"type": "e2ee_later"}),
        json!({"type": "e2ee_error"}),
    ] {
        let fake = FakeOrca::start().await;
        fake.answer_auth(reply.clone());

        let failed = Hub::connect(&pairing(&fake)).await.expect_err("fails");

        assert!(
            matches!(failed, ConnectError::Protocol(_)),
            "{reply}: {failed:?}"
        );
    }
}

#[tokio::test]
async fn a_host_outside_the_protocol_range_is_refused() {
    let fake = FakeOrca::start().await;
    let mut status = recording()["status"].clone();
    status["runtimeProtocolVersion"] = 4.into();
    fake.replace_status(status);

    let refused = Hub::connect(&pairing(&fake)).await.expect_err("refused");

    assert_eq!(
        refused,
        ConnectError::Incompatible(Incompatible::Protocol(Some(4)))
    );
}

#[tokio::test]
async fn a_host_lacking_a_relied_on_capability_is_refused() {
    let fake = FakeOrca::start().await;
    let mut status = recording()["status"].clone();
    status["capabilities"]
        .as_array_mut()
        .unwrap()
        .retain(|capability| capability != "agent-session.structured.v1");
    fake.replace_status(status);

    let refused = Hub::connect(&pairing(&fake)).await.expect_err("refused");

    assert_eq!(
        refused,
        ConnectError::Incompatible(Incompatible::MissingCapability(
            "agent-session.structured.v1"
        ))
    );
}

#[tokio::test(start_paused = true)]
async fn a_host_that_stops_answering_times_out() {
    let fake = FakeOrca::start().await;
    fake.go_silent();

    let refused = Hub::connect(&pairing(&fake)).await.expect_err("refused");

    assert!(
        matches!(refused, ConnectError::TimedOut { .. }),
        "{refused:?}"
    );
}
