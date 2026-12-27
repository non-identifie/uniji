//! A Hermes chat archived by another client, read by a daemon whose own translator is not the one
//! that archived it.

#![allow(clippy::expect_used)]

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use uniji_cli::tui::{Translator, connectors};
use uniji_client::hub::Relays;
use uniji_config::{Credential, SecretStore, UserConfig};
use uniji_daemon::session_home;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{
    ConfigOptionsStub, harness, relay_servers, session_options_stub_runner,
};
use uniji_hermes::testing::FakeHermes;

const HANG_GUARD: Duration = Duration::from_secs(30);
const TAPE: &str = include_str!("../../uniji-hermes/tests/fixtures/recorded.tape.jsonl");
const PASSWORD: &str = "hermes-password";
const CHAT: &str = "20260101_020000_69949b";
const REASON: &str = "Pull request ready to merge";

/// Every `session.list` from now on answers `sessions`.
fn lists(fake: &FakeHermes, sessions: &Value) {
    let asked = json!({"dir": "out", "frame": {"id": "l", "method": "session.list"}});
    let answered = json!({"dir": "in", "frame": {
        "jsonrpc": "2.0", "id": "l", "result": {"sessions": sessions},
    }});
    fake.play(&format!("{{}}\n{asked}\n{answered}\n"));
    fake.skip("session.list", usize::MAX);
}

fn chat() -> Value {
    json!({"id": CHAT, "title": "Chat", "message_count": 2})
}

fn other() -> Value {
    json!({"id": "other", "title": "Other", "message_count": 2})
}

/// Hermes' own archive flag moves, as another client sets it, and it says its list changed.
fn archived_elsewhere(fake: &FakeHermes, archived: bool) {
    let listed = if archived {
        json!([other()])
    } else {
        json!([other(), chat()])
    };
    lists(fake, &listed);
    fake.session_row(json!({"id": CHAT, "archived": i32::from(archived), "message_count": 2}));
    fake.push(json!({"jsonrpc": "2.0", "method": "event", "params": {
        "type": "sessions.changed", "session_id": "", "payload": {}
    }}));
}

/// A daemon relaying `fake` through the translator binary, over the request it kept of the chat.
fn relaying(fake: &FakeHermes, home: &Path) -> Arc<SharedState> {
    let asking = json!({CHAT: {"server": "hermes", "reason": REASON, "over": true}});
    std::fs::write(home.join("relayed-attention.json"), asking.to_string()).expect("writes");
    let secrets = SecretStore::at(home.join("secrets.json"));
    let credential = Credential {
        password: Some(PASSWORD.into()),
        ..Credential::default()
    };
    secrets.set_server("hermes", credential).expect("keeps");
    let config = format!(
        "[servers.hermes]\nkind = \"hermes\"\naddress = \"{}\"\nrelay = true\n\
         [servers.hermes.hermes]\nusername = \"operator\"\n",
        fake.url()
    );
    let config = UserConfig::parse(&config, &home.join("config.toml")).expect("parses");
    let translator = Translator {
        program: env!("CARGO_BIN_EXE_uniji-translator").into(),
        data_dir: home.join("data"),
        open_within: None,
    };
    let (state, _) = harness(vec![(
        "claude".to_string(),
        session_options_stub_runner("acp", ConfigOptionsStub::new()),
    )]);
    let relays = Relays::read(
        Arc::new(connectors(&translator, &uniji_cli::translated::kinds())),
        &config.backends,
        &secrets,
    );
    relay_servers(&state, relays, &[], &home.join("relay-tokens.json"));
    state
}

/// The chat's row once `holds`: unarchived, and what it asks of a person.
async fn row_once(
    state: &Arc<SharedState>,
    what: &str,
    holds: impl Fn(bool, Option<&str>) -> bool,
) {
    let chat = CHAT.to_string();
    let read = async {
        loop {
            if let Ok(Some(row)) = session_home::row(state, &chat).await
                && holds(
                    row.uniji.archived_at.is_none(),
                    row.uniji.needs_user.as_deref(),
                )
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(HANG_GUARD, read)
        .await
        .unwrap_or_else(|_| panic!("the row never reads {what}"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_hermes_chat_archived_by_another_client_no_longer_asks_for_a_person() {
    let fake = FakeHermes::start("operator", PASSWORD).await;
    fake.play(TAPE);
    lists(&fake, &json!([other(), chat()]));
    let home = tempfile::tempdir().expect("a home");
    let state = relaying(&fake, home.path());
    row_once(&state, "its request", |_, asks| asks == Some(REASON)).await;

    archived_elsewhere(&fake, true);

    row_once(&state, "archived", |unarchived, asks| {
        !unarchived && asks.is_none()
    })
    .await;
    let kept = std::fs::read_to_string(home.path().join("relayed-attention.json")).expect("kept");
    assert!(!kept.contains(REASON), "{kept}");

    archived_elsewhere(&fake, false);

    row_once(&state, "unarchived", |unarchived, asks| {
        unarchived && asks.is_none()
    })
    .await;
}
