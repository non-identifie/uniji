//! Sessions a messaging platform started, against the recorded tape with forged gateway rows.

use crate::common;

use std::sync::Arc;

use serde_json::{Value, json};
use uniji_hermes::testing::FakeHermes;
use uniji_hermes::{Hub, Login};
use uniji_protocol::prompt::{PromptRequest, PromptRequestExt};
use uniji_protocol::session::OpenSessionRequest;
use uniji_server::backend::Withdrawal;
use uniji_server::snapshot::SnapshotHold;

use common::{PASSWORD, TAPE, USERNAME, call, handshaken, until_turn_end};

const TELEGRAM: &str = "20261110_080000_tg0001";
const WHATSAPP: &str = "20261110_080100_wa0002";
const CLI: &str = "20261110_080200_cl0003";
const CRON: &str = "20261110_080300_cr0004";

fn forged(id: &str, title: &str, source: &str, message_count: u64) -> Value {
    json!({
        "id": id,
        "title": title,
        "preview": "",
        "started_at": 1_793_300_000.0,
        "message_count": message_count,
        "source": source,
    })
}

fn tape_with_rows(extra: &[Value]) -> String {
    TAPE.lines()
        .map(|line| {
            let mut parsed: Value = serde_json::from_str(line).expect("tape line");
            if let Some(rows) = parsed["frame"]["result"]["sessions"].as_array_mut() {
                rows.extend(extra.iter().cloned());
                return parsed.to_string();
            }
            line.to_string()
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn gateway_rows() -> Vec<Value> {
    vec![
        forged(TELEGRAM, "Telegram: Ada", "telegram", 6),
        forged(WHATSAPP, "WhatsApp: Grace", "whatsapp", 2),
        forged(CLI, "Terminal chat", "cli", 3),
        forged(CRON, "Nightly digest", "cron", 1),
    ]
}

async fn connected_with(extra: &[Value]) -> (FakeHermes, Arc<Hub>) {
    let fake = FakeHermes::start(USERNAME, PASSWORD).await;
    fake.play(&tape_with_rows(extra));
    let hub = Hub::connect(Login {
        url: fake.url(),
        username: USERNAME.into(),
        password: PASSWORD.into(),
    })
    .await
    .expect("connects");
    (fake, hub)
}

#[tokio::test]
async fn telegram_and_whatsapp_sessions_are_listed_beside_a_cli_one_and_a_cron_run_is_not() {
    let (_fake, hub) = connected_with(&gateway_rows()).await;
    let mut client = handshaken(hub).await;

    let reply = call(&mut client, 1, "session/list", json!({})).await;

    let titled: Vec<(&str, &str)> = reply["result"]["sessions"]
        .as_array()
        .expect("sessions")
        .iter()
        .map(|row| {
            (
                row["sessionId"].as_str().expect("id"),
                row["title"].as_str().expect("title"),
            )
        })
        .collect();
    for (id, title) in [
        (TELEGRAM, "Telegram: Ada"),
        (WHATSAPP, "WhatsApp: Grace"),
        (CLI, "Terminal chat"),
    ] {
        assert!(
            titled.contains(&(id, title)),
            "{id} missing from {titled:?}"
        );
    }
    assert!(titled.iter().all(|(id, _)| *id != CRON));
}

#[tokio::test]
async fn a_prompt_to_a_telegram_session_runs_on_the_dashboards_runtime_and_streams_back() {
    let (fake, hub) = connected_with(&gateway_rows()).await;
    hub.open_session(
        OpenSessionRequest {
            session_id: TELEGRAM.into(),
            limit: None,
        },
        &SnapshotHold::none(),
    )
    .await
    .expect("opens");
    let mut events = hub.events();

    hub.prompt(
        PromptRequest::text(TELEGRAM, "Reply with exactly the word: ready"),
        Withdrawal::never(),
    )
    .await
    .expect("accepted");
    let heard = until_turn_end(&mut events).await;

    let ended = heard
        .last()
        .and_then(|(event, _)| event.turn_end())
        .expect("the turn's end");
    assert_eq!(ended.stop_reason.as_deref(), Some("end_turn"));
    let requests = fake.requests();
    let resume = requests
        .iter()
        .find(|request| request["method"] == "session.resume")
        .expect("a resume");
    assert_eq!(resume["params"]["session_id"], json!(TELEGRAM));
    let submit = requests
        .iter()
        .find(|request| request["method"] == "prompt.submit")
        .expect("a submit");
    assert_eq!(submit["params"]["session_id"], json!(common::runtime()));
    assert_eq!(submit["params"]["queued"], json!(true));
    assert!(
        requests
            .iter()
            .all(|request| request["method"] != "session.create")
    );
}
