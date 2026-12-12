//! Opening hydra sessions through the translator, against a scripted hydra.

use crate::common;
use uniji_protocol::initialize::InitializeRequestExt;
use uniji_server::snapshot::SnapshotHold;

use std::time::Duration;

use common::{call, served};
use serde_json::{Value, json};
use uniji_hydra_acp::Hub;
use uniji_hydra_acp::testing::FakeHydra;
use uniji_protocol::envelope::RpcError;
use uniji_protocol::initialize::{Implementation, InitializeRequest, InitializeResponse};
use uniji_protocol::session::{OpenSessionRequest, OpenSessionResponse};

const TOKEN: &str = "secret";
const SESSION: &str = "hydra_session_1";

/// Four entries, one append and one tool-call update.
const SEQS_PER_TURN: u64 = 6;

fn text(text: &str) -> Value {
    json!({"type": "text", "text": text})
}

fn record_turn_ending_at(hydra: &FakeHydra, n: u32) -> u64 {
    hydra.record(
        SESSION,
        json!({"sessionUpdate": "prompt_received", "sentBy": {"clientId": "cli_other"}}),
    );
    hydra.record(
        SESSION,
        json!({"sessionUpdate": "user_message_chunk", "content": text(&format!("question {n}")), "messageId": format!("u-{n}")}),
    );
    for chunk in ["answer", " more"] {
        hydra.record(
            SESSION,
            json!({"sessionUpdate": "agent_message_chunk", "content": text(chunk), "messageId": format!("a-{n}")}),
        );
    }
    let call = format!("call-{n}");
    hydra.record(
        SESSION,
        json!({"sessionUpdate": "tool_call", "toolCallId": call, "title": "Read", "kind": "read", "status": "pending"}),
    );
    hydra.record(
        SESSION,
        json!({"sessionUpdate": "tool_call_update", "toolCallId": call, "status": "completed"}),
    );
    hydra.record(
        SESSION,
        json!({"sessionUpdate": "turn_complete", "stopReason": "end_turn"}),
    )
}

async fn open(hub: &Hub, session_id: &str) -> Result<OpenSessionResponse, RpcError> {
    let opened = hub
        .open_session(
            OpenSessionRequest {
                session_id: session_id.to_string(),
                limit: None,
            },
            &SnapshotHold::none(),
        )
        .await?;
    Ok(serde_json::from_value(opened).expect("a session/open result"))
}

fn kinds(opened: &OpenSessionResponse) -> Vec<&'static str> {
    opened
        .transcript
        .iter()
        .map(|entry| entry.body.session_update())
        .collect()
}

async fn connected() -> (FakeHydra, std::sync::Arc<Hub>) {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.add_session(SESSION);
    let hub = Hub::connect(&hydra.url, TOKEN).await.expect("connects");
    (hydra, hub)
}

async fn eventually<F: Future<Output = bool>>(mut check: impl FnMut() -> F) {
    let waited = tokio::time::timeout(Duration::from_secs(10), async {
        while !check().await {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(waited.is_ok(), "the condition never held");
}

#[tokio::test]
async fn the_token_rides_as_a_subprotocol_beside_acp_v1() {
    let (hydra, _hub) = connected().await;
    assert_eq!(
        hydra.subprotocols(),
        vec!["acp.v1".to_string(), format!("hydra-acp-token.{TOKEN}")]
    );

    let refused = Hub::connect(&hydra.url, "wrong")
        .await
        .expect_err("refused");
    assert!(
        refused.downcast_ref::<uniji_hydra_acp::Refused>().is_some(),
        "{refused:#}"
    );
}

#[tokio::test]
async fn uniji_server_serves_the_hub_to_a_uniji_client() {
    let (hydra, hub) = connected().await;
    record_turn_ending_at(&hydra, 1);
    let mut client = served(hub).await;
    let params = serde_json::to_value(InitializeRequest::uniji_client(Implementation::new(
        "uniji-test",
        "0.0.0",
    )))
    .expect("serialises");

    let initialized = call(&mut client, 1, "initialize", params).await;
    let result: InitializeResponse =
        serde_json::from_value(initialized["result"].clone()).expect("an initialize result");
    let opened = call(
        &mut client,
        2,
        "_sh.uniji/session/open",
        json!({"sessionId": SESSION}),
    )
    .await;
    let opened: OpenSessionResponse =
        serde_json::from_value(opened["result"].clone()).expect("a session/open result");

    assert_eq!(result.info.name, "uniji-hydra");
    assert_eq!(
        serde_json::to_value(&result.capabilities).unwrap_or_default()["_meta"]["sh.uniji/upstream"],
        json!({"name": "hydra", "version": "0.1.203"})
    );
    assert_eq!(opened.seq, SEQS_PER_TURN);
    assert_eq!(opened.transcript.len(), 4);
}

#[tokio::test]
async fn opening_attaches_and_folds_the_replayed_history_under_a_dense_seq() {
    let (hydra, hub) = connected().await;
    record_turn_ending_at(&hydra, 1);

    let opened = open(&hub, SESSION).await.expect("opens");

    assert_eq!(hydra.attaches()[0]["historyPolicy"], "full");
    assert_eq!(hydra.attaches()[0].get("afterSeq"), None);
    assert_eq!(
        kinds(&opened),
        [
            "user_message",
            "agent_message",
            "tool_call_update",
            "_sh.uniji/turn_end"
        ]
    );
    assert_eq!(
        opened.transcript[0].body.text().as_deref(),
        Some("question 1")
    );
    assert_eq!(
        opened.transcript[1].body.text().as_deref(),
        Some("answer more")
    );
    assert_eq!(opened.seq, SEQS_PER_TURN);
    assert_eq!(opened.state, uniji_protocol::session::SessionState::Idle);
}

#[tokio::test]
async fn a_live_update_continues_the_seq_the_open_returned() {
    let (hydra, hub) = connected().await;
    record_turn_ending_at(&hydra, 1);
    let opened = open(&hub, SESSION).await.expect("opens");
    let mut events = hub.events();

    record_turn_ending_at(&hydra, 2);

    let mut seqs = Vec::new();
    let mut turn_ended = false;
    while !turn_ended {
        let (event, seq) = tokio::time::timeout(Duration::from_secs(5), events.recv())
            .await
            .expect("an event")
            .expect("received");
        seqs.extend(seq);
        turn_ended = event.turn_end().is_some();
    }
    let expected: Vec<u64> = (opened.seq + 1..=opened.seq + SEQS_PER_TURN).collect();
    assert_eq!(seqs, expected);
}

#[tokio::test]
async fn a_reconnect_resumes_after_the_hydra_seq_the_last_uniji_seq_was_minted_from() {
    let (hydra, hub) = connected().await;
    let last = record_turn_ending_at(&hydra, 1);
    open(&hub, SESSION).await.expect("opens");

    hydra.drop_connections();
    record_turn_ending_at(&hydra, 2);

    eventually(|| async { hydra.attaches().len() == 2 }).await;
    let resumed = &hydra.attaches()[1];
    assert_eq!(resumed["historyPolicy"], "after_message");
    assert_eq!(resumed["afterSeq"], last);
    eventually(|| async { open(&hub, SESSION).await.expect("opens").seq == 2 * SEQS_PER_TURN })
        .await;
    assert_eq!(
        open(&hub, SESSION).await.expect("opens").transcript.len(),
        8
    );
}

#[tokio::test]
async fn an_unknown_resume_point_falls_back_to_a_full_replay_without_duplicates() {
    let (hydra, hub) = connected().await;
    let last = record_turn_ending_at(&hydra, 1);
    open(&hub, SESSION).await.expect("opens");

    hydra.forget(SESSION, last);
    hydra.drop_connections();
    record_turn_ending_at(&hydra, 2);

    eventually(|| async { hydra.attaches().len() == 2 }).await;
    assert_eq!(hydra.attaches()[1]["afterSeq"], last);
    eventually(|| async { open(&hub, SESSION).await.expect("opens").seq == 2 * SEQS_PER_TURN })
        .await;
    let opened = open(&hub, SESSION).await.expect("opens");
    assert_eq!(
        kinds(&opened),
        [
            "user_message",
            "agent_message",
            "tool_call_update",
            "_sh.uniji/turn_end",
            "user_message",
            "agent_message",
            "tool_call_update",
            "_sh.uniji/turn_end",
        ]
    );
}

#[tokio::test]
async fn a_session_hydra_does_not_hold_is_unknown() {
    let (_hydra, hub) = connected().await;

    let refused = open(&hub, "hydra_session_missing")
        .await
        .expect_err("refused");

    assert_eq!(refused, RpcError::unknown_session("hydra_session_missing"));
}
