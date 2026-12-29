//! A daemon relaying Orca through the real translator serves its chats, and says how its host
//! stands: gone, back, or refusing the pairing.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use uniji_cli::tui::{Translator, connectors};
use uniji_client::hub::Relays;
use uniji_config::{Credential, SecretStore, UserConfig};
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{ConfigOptionsStub, harness, session_options_stub_runner};
use uniji_orca::testing::{FakeOrca, recording};
use uniji_protocol::{method, notification};

use crate::relayed::Client;

const HANG_GUARD: Duration = Duration::from_secs(60);
const REPLY: &str = "Three are open; one waits on review.";

fn session() -> String {
    recording()["sessionFrames"][2]["sessions"][0]["sessionId"]
        .as_str()
        .expect("a session")
        .to_string()
}

fn relaying(orca: &FakeOrca, home: &std::path::Path) -> Arc<SharedState> {
    let secrets = SecretStore::at(home.join("secrets.json"));
    let credential = Credential {
        fields: [(
            uniji_cli::translated::PAIRING_LINK.to_string(),
            orca.pairing_link().into(),
        )]
        .into(),
        ..Credential::default()
    };
    secrets.set_server("orca", credential).expect("keeps");
    let config = UserConfig::parse(
        "[servers.orca]\nkind = \"orca\"\naddress = \"orca+ws://127.0.0.1\"\nrelay = true\n",
        &home.join("config.toml"),
    )
    .expect("parses");
    let translator = Translator {
        program: env!("CARGO_BIN_EXE_uniji-translator").into(),
        data_dir: home.join("data"),
        open_within: None,
    };
    let (state, _) = harness(vec![(
        "claude".to_string(),
        session_options_stub_runner("acp", ConfigOptionsStub::new()),
    )]);
    assert!(state.relays.relay(Relays::read(
        Arc::new(connectors(&translator, &uniji_cli::translated::kinds())),
        &config.backends,
        &secrets,
    )));
    state
}

/// The entry Orca is next told to be in with `link`.
async fn moved_to(client: &mut Client, link: &str) -> Value {
    tokio::time::timeout(HANG_GUARD, async {
        loop {
            let frame = client.next_frame().await;
            let entry = &frame["params"]["backend"];
            if frame["method"] == notification::BACKEND_CHANGED
                && entry["id"] == "orca"
                && entry["link"] == link
            {
                return entry.clone();
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("Orca never read {link}"))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_relayed_orca_chat_lists_opens_and_takes_a_prompt() {
    let orca = FakeOrca::start().await;
    orca.journal(
        &session(),
        vec![
            json!({"itemId": "a1", "turnScope": {"kind": "thread"}, "body": {
            "kind": "message", "role": "assistant",
            "blocks": [{"type": "text", "text": REPLY}]}}),
        ],
    );
    orca.echo_sends();
    let home = tempfile::tempdir().expect("a home");
    let state = relaying(&orca, home.path());
    let mut client = Client::to(&state).await;

    let listed = client.listed().await;
    assert!(listed.contains(&session()), "{listed:?}");
    let opened = client
        .call(method::OPEN_SESSION, json!({"sessionId": session()}))
        .await;
    assert!(opened.to_string().contains(REPLY), "{opened}");
    let prompted = client.prompt(&session()).await;
    let answer = tokio::time::timeout(HANG_GUARD, client.answer_to(prompted))
        .await
        .expect("answered");
    assert!(answer.get("result").is_some(), "{answer}");
    assert_eq!(orca.requests("agentSession.send").len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_revoked_pairing_leaves_a_relayed_orca_down_saying_to_pair_again() {
    let orca = FakeOrca::start().await;
    orca.revoke();
    let home = tempfile::tempdir().expect("a home");
    let state = relaying(&orca, home.path());

    let client = Client::to(&state).await;

    let entry = client.backend("orca");
    assert_eq!(entry["link"], "down", "{entry}");
    let reason = entry["reason"].as_str().expect("a reason");
    assert!(reason.contains(uniji_orca::PAIR_AGAIN), "{reason}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_relayed_orca_reads_gone_and_back_and_down_once_its_pairing_is_revoked() {
    let orca = FakeOrca::start().await;
    let home = tempfile::tempdir().expect("a home");
    let state = relaying(&orca, home.path());
    let mut client = Client::to(&state).await;
    client.listed().await;

    orca.go_silent();
    orca.drop_connections();
    moved_to(&mut client, "reconnecting").await;
    orca.speak_again();
    moved_to(&mut client, "live").await;
    assert!(client.listed().await.contains(&session()));

    orca.revoke();
    orca.drop_connections();
    let entry = moved_to(&mut client, "down").await;
    let reason = entry["reason"].as_str().expect("a reason");
    assert!(reason.contains(uniji_orca::PAIR_AGAIN), "{reason}");
}
