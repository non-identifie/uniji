//! Rewinding a hydra session through the translator: hydra keeps through the
//! prompt before the target, and clients re-read on `transcript_replaced`.

use crate::common;

use std::sync::Arc;
use std::time::Duration;

use common::{call, handshaken};
use serde_json::{Value, json};
use tokio::sync::broadcast;
use uniji_hydra_acp::Hub;
use uniji_hydra_acp::testing::FakeHydra;
use uniji_protocol::entry::EntryBody;
use uniji_protocol::envelope::error_code;
use uniji_protocol::event::Event;
use uniji_protocol::prompt::{PromptRequest, PromptRequestExt};
use uniji_protocol::session::{
    ListSessionsRequest, ListSessionsResponse, OpenSessionRequest, OpenSessionResponse,
    RewindCapability, RewindMode,
};
use uniji_server::backend::Emitted;
use uniji_server::snapshot::SnapshotHold;

const TOKEN: &str = "secret";
const SESSION: &str = "hydra_session_1";

async fn connected() -> (FakeHydra, Arc<Hub>) {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.add_session(SESSION);
    hydra.put_row(json!({
        "sessionId": SESSION,
        "agentId": "claude-acp",
        "cwd": "/work",
        "title": "a session",
        "status": "warm",
        "busy": false,
        "awaitingInput": false,
        "attachedClients": 0,
        "updatedAt": "2026-10-16T18:01:23.000Z",
    }));
    let hub = Hub::connect(&hydra.url, TOKEN).await.expect("connects");
    (hydra, hub)
}

async fn next_event(events: &mut broadcast::Receiver<Emitted>) -> Event {
    tokio::time::timeout(Duration::from_secs(5), events.recv())
        .await
        .expect("an event")
        .expect("received")
        .0
}

/// Each prompt sent and run to its end, by the `messageId` hydra gave it.
async fn prompted(hub: &Hub, texts: &[&str]) -> Vec<String> {
    let mut events = hub.events();
    let mut ids = Vec::new();
    for text in texts {
        let accepted = hub
            .prompt(PromptRequest::text(SESSION, *text))
            .await
            .expect("accepted");
        ids.push(
            accepted["messageId"]
                .as_str()
                .expect("a messageId")
                .to_string(),
        );
        while next_event(&mut events).await.turn_end().is_none() {}
    }
    ids
}

async fn open(hub: &Hub) -> OpenSessionResponse {
    let opened = hub
        .open_session(
            OpenSessionRequest {
                session_id: SESSION.to_string(),
                limit: None,
            },
            &SnapshotHold::none(),
        )
        .await
        .expect("opens");
    serde_json::from_value(opened).expect("a session/open result")
}

async fn prompts_held(hub: &Hub) -> Vec<String> {
    open(hub)
        .await
        .transcript
        .iter()
        .filter_map(|entry| match &entry.body {
            EntryBody::UserMessage(message) => Some(message.message_id.to_string()),
            _ => None,
        })
        .collect()
}

async fn rewind(hub: &Arc<Hub>, message_id: &str, mode: &str) -> Value {
    let mut client = handshaken(Arc::clone(hub)).await;
    call(
        &mut client,
        1,
        "_sh.uniji/session/rewind",
        json!({"sessionId": SESSION, "messageId": message_id, "mode": mode}),
    )
    .await
}

fn replaced(events: &mut broadcast::Receiver<Emitted>) -> bool {
    std::iter::from_fn(|| events.try_recv().ok())
        .any(|(event, _)| matches!(event, Event::TranscriptReplaced(_)))
}

#[tokio::test]
async fn a_rewind_keeps_through_the_prompt_before_its_target() {
    let (hydra, hub) = connected().await;
    let ids = prompted(&hub, &["one", "two", "three"]).await;
    let mut events = hub.events();

    let reply = rewind(&hub, &ids[1], "conversation").await;

    assert_eq!(reply["result"], json!({}), "{reply}");
    assert!(replaced(&mut events), "published before the reply resolves");
    assert_eq!(
        hydra.rewinds(),
        vec![json!({"sessionId": SESSION, "keepThrough": ids[0]})]
    );
    assert_eq!(prompts_held(&hub).await, vec![ids[0].clone()]);
    let opened = open(&hub).await;
    assert!(matches!(
        opened.transcript.last().map(|entry| &entry.body),
        Some(EntryBody::TurnEnd(_))
    ));
}

#[tokio::test]
async fn a_rewind_to_the_first_prompt_keeps_nothing() {
    let (hydra, hub) = connected().await;
    let ids = prompted(&hub, &["one", "two"]).await;
    let mut events = hub.events();

    let reply = rewind(&hub, &ids[0], "conversation").await;

    assert_eq!(reply["result"], json!({}), "{reply}");
    assert!(replaced(&mut events));
    assert_eq!(
        hydra.rewinds(),
        vec![json!({"sessionId": SESSION, "keepThrough": null})]
    );
    assert_eq!(open(&hub).await.transcript, Vec::new());
}

#[tokio::test]
async fn a_rewind_that_touches_files_never_reaches_hydra() {
    let (hydra, hub) = connected().await;
    let ids = prompted(&hub, &["one", "two"]).await;

    for mode in ["files", "both"] {
        let reply = rewind(&hub, &ids[1], mode).await;
        assert_eq!(
            (&reply["error"]["code"], &reply["error"]["data"]["reason"]),
            (
                &json!(error_code::INVALID_PARAMS),
                &json!("rewindUnsupported")
            ),
            "{reply}"
        );
    }
    assert_eq!(hydra.rewinds(), Vec::<Value>::new());
    assert_eq!(prompts_held(&hub).await, ids);
}

async fn listed_rewind(hub: &Hub) -> Option<RewindCapability> {
    let listed = hub
        .list_sessions(ListSessionsRequest::default())
        .await
        .expect("lists");
    let listed: ListSessionsResponse = serde_json::from_value(listed).expect("a sessions result");
    listed
        .sessions
        .into_iter()
        .find(|session| session.id == SESSION)
        .expect("the session is listed")
        .uniji
        .capabilities
        .rewind
}

#[tokio::test]
async fn a_session_rewinds_its_conversation_when_hydra_advertises_rewind() {
    let (_hydra, hub) = connected().await;

    assert_eq!(
        listed_rewind(&hub).await,
        Some(RewindCapability {
            modes: vec![RewindMode::Conversation],
            during_turn: uniji_protocol::session::RewindDuringTurn::Refuse,
        }),
        "hydra refuses a rewind while a turn runs"
    );
}

#[tokio::test]
async fn a_hydra_without_rewind_offers_none_and_refuses_it() {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.lack_rewind();
    hydra.add_session(SESSION);
    hydra.put_row(json!({
        "sessionId": SESSION, "agentId": "claude-acp", "cwd": "/work", "title": "",
        "status": "warm", "busy": false, "awaitingInput": false,
        "updatedAt": "2026-10-16T18:01:23.000Z",
    }));
    let hub = Hub::connect(&hydra.url, TOKEN).await.expect("connects");
    let ids = prompted(&hub, &["one"]).await;

    assert_eq!(listed_rewind(&hub).await, None);
    let reply = rewind(&hub, &ids[0], "conversation").await;
    assert_eq!(
        (&reply["error"]["code"], &reply["error"]["data"]["reason"]),
        (
            &json!(error_code::INVALID_PARAMS),
            &json!("rewindUnsupported")
        ),
        "{reply}"
    );
    assert_eq!(hydra.rewinds(), Vec::<Value>::new());
}

#[tokio::test]
async fn hydras_refusal_comes_back_with_its_reason_and_changes_nothing() {
    let (hydra, hub) = connected().await;
    let ids = prompted(&hub, &["one", "two"]).await;
    let refusals = [
        (
            error_code::INVALID_REQUEST,
            "the session is being compacted or rolled back; try again when that finishes",
            (error_code::TURN_RUNNING, Value::Null),
        ),
        (
            error_code::INVALID_PARAMS,
            "keepThrough messageId not found in the session's recent history",
            (error_code::INVALID_PARAMS, json!("noForkPoint")),
        ),
    ];
    for (code, message, (answered, reason)) in refusals {
        hydra.refuse_next_rewind(SESSION, code, message);
        let mut events = hub.events();

        let reply = rewind(&hub, &ids[1], "conversation").await;

        assert_eq!(reply["error"]["code"], json!(answered), "{reply}");
        assert_eq!(reply["error"]["data"]["reason"], reason, "{reply}");
        let said = reply["error"]["message"].as_str().unwrap_or_default();
        assert!(said.contains(message), "{reply}");
        assert!(!replaced(&mut events));
    }
    assert_eq!(prompts_held(&hub).await, ids);
}

#[tokio::test]
async fn a_rewind_during_a_running_turn_is_refused_unsent() {
    let (hydra, hub) = connected().await;
    let ids = prompted(&hub, &["one", "two"]).await;
    hydra.stall_turns(SESSION);
    hub.prompt(PromptRequest::text(SESSION, "three"))
        .await
        .expect("started");
    let mut events = hub.events();

    let reply = rewind(&hub, &ids[1], "conversation").await;

    assert_eq!(
        reply["error"]["code"],
        json!(error_code::TURN_RUNNING),
        "{reply}"
    );
    assert_eq!(reply["error"]["data"]["reason"], Value::Null, "{reply}");
    assert_eq!(hydra.rewinds().len(), 0);
    assert!(!replaced(&mut events));
    assert_eq!(
        open(&hub).await.state,
        uniji_protocol::session::SessionState::Running
    );
}

#[tokio::test]
async fn another_clients_rewind_tells_clients_to_reread() {
    let (hydra, hub) = connected().await;
    let ids = prompted(&hub, &["one", "two", "three"]).await;
    let mut events = hub.events();

    hydra.rewind_elsewhere(SESSION, Some(&ids[1]));

    loop {
        if let Event::TranscriptReplaced(params) = next_event(&mut events).await {
            assert_eq!(params.session_id, SESSION);
            break;
        }
    }
    assert_eq!(prompts_held(&hub).await, ids[..2].to_vec());
}

#[tokio::test]
async fn a_prompt_the_transcript_does_not_hold_never_reaches_hydra() {
    let (hydra, hub) = connected().await;
    prompted(&hub, &["one"]).await;

    let reply = rewind(&hub, "msg_unknown", "conversation").await;

    assert_eq!(
        reply["error"]["code"],
        json!(error_code::INVALID_PARAMS),
        "{reply}"
    );
    assert_eq!(hydra.rewinds(), Vec::<Value>::new());
}

/// Our rewind sent and heard by hydra, its reply still to come.
async fn rewinding_unanswered(
    hydra: &FakeHydra,
    hub: &Arc<Hub>,
    target: &str,
) -> tokio::task::JoinHandle<Value> {
    let asking = tokio::spawn({
        let hub = Arc::clone(hub);
        let target = target.to_string();
        async move { rewind(&hub, &target, "conversation").await }
    });
    let heard = async {
        while hydra.rewinds().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(5), heard)
        .await
        .expect("hydra hears the rewind");
    asking
}

/// The prompts held once a reconnect has replayed hydra's history.
async fn prompts_held_settling_on(hub: &Hub, expected: &[String]) -> Vec<String> {
    let mut held = Vec::new();
    for _ in 0..100 {
        held = prompts_held(hub).await;
        if held == expected {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    held
}

#[tokio::test]
async fn a_rewind_whose_reply_is_lost_rereads_what_hydra_kept() {
    for cut in [false, true] {
        let (hydra, hub) = connected().await;
        let ids = prompted(&hub, &["one", "two"]).await;
        if cut {
            hydra.cut_rewinds_unanswered();
        } else {
            hydra.hold_rewinds();
        }
        let mut events = hub.events();
        let asking = rewinding_unanswered(&hydra, &hub, &ids[1]).await;

        hydra.drop_connections();
        let reply = asking.await.expect("answered");

        assert_eq!(
            reply["error"]["code"],
            json!(error_code::AGENT_UNAVAILABLE),
            "{reply}"
        );
        assert_eq!(reply["error"]["data"]["reason"], "unanswered", "{reply}");
        assert!(replaced(&mut events), "read as done, so clients re-read");
        let kept = if cut { ids[..1].to_vec() } else { ids.clone() };
        assert_eq!(
            prompts_held_settling_on(&hub, &kept).await,
            kept,
            "cut: {cut}"
        );
    }
}

#[tokio::test]
async fn another_clients_rewind_is_heard_while_ours_is_unanswered() {
    let (hydra, hub) = connected().await;
    let ids = prompted(&hub, &["one", "two", "three"]).await;
    hydra.hold_rewinds();
    let asking = rewinding_unanswered(&hydra, &hub, &ids[2]).await;
    let mut events = hub.events();

    hydra.rewind_elsewhere(SESSION, Some(&ids[0]));

    while !matches!(next_event(&mut events).await, Event::TranscriptReplaced(_)) {}
    assert_eq!(prompts_held(&hub).await, ids[..1].to_vec());
    asking.abort();
}

#[tokio::test]
async fn a_rewind_its_client_abandons_is_recovered_when_hydra_drops() {
    let (hydra, hub) = connected().await;
    let ids = prompted(&hub, &["one", "two"]).await;
    hydra.cut_rewinds_unanswered();
    let mut events = hub.events();
    let asking = rewinding_unanswered(&hydra, &hub, &ids[1]).await;
    asking.abort();
    tokio::time::sleep(Duration::from_millis(200)).await;

    hydra.drop_connections();

    while !matches!(next_event(&mut events).await, Event::TranscriptReplaced(_)) {}
    let kept = ids[..1].to_vec();
    assert_eq!(prompts_held_settling_on(&hub, &kept).await, kept);
}
