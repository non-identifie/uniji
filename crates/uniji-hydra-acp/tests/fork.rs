//! Forking a hydra session through the translator: a copy kept through the
//! prompt before the target, hydra's summary of the whole session, and the
//! fork's first prompt sent by the translator.

use crate::common;

use std::sync::Arc;
use std::time::Duration;

use insta::assert_json_snapshot;
use serde_json::{Value, json};
use tokio::sync::broadcast;
use uniji_hydra_acp::Hub;
use uniji_hydra_acp::testing::FakeHydra;
use uniji_protocol::entry::EntryBody;
use uniji_protocol::envelope::error_code;
use uniji_protocol::event::Event;
use uniji_protocol::file::UploadFileRequest;
use uniji_protocol::initialize::AgentCapabilitiesExt;
use uniji_protocol::prompt::{PromptRequest, PromptRequestExt};
use uniji_protocol::session::{
    ForkCapability, ForkHistory, ListSessionsRequest, ListSessionsResponse, OpenSessionRequest,
    OpenSessionResponse, SessionOrigin,
};
use uniji_server::backend::Emitted;
use uniji_server::features::Advertises;
use uniji_server::snapshot::SnapshotHold;
use uniji_server::testing::ServedClient;

const TOKEN: &str = "secret";
const SESSION: &str = "hydra_session_1";

fn row(id: &str) -> Value {
    json!({
        "sessionId": id,
        "agentId": "claude-acp",
        "cwd": "/work",
        "title": "a session",
        "status": "warm",
        "busy": false,
        "awaitingInput": false,
        "attachedClients": 0,
        "updatedAt": "2026-10-16T18:01:23.000Z",
    })
}

async fn started() -> FakeHydra {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.add_session(SESSION);
    hydra.put_row(row(SESSION));
    hydra
}

async fn connected_to(hydra: &FakeHydra) -> Arc<Hub> {
    Hub::connect(&hydra.url, TOKEN).await.expect("connects")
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

async fn open(hub: &Hub, id: &str) -> OpenSessionResponse {
    let opened = hub
        .open_session(
            OpenSessionRequest {
                session_id: id.to_string(),
                limit: None,
            },
            &SnapshotHold::none(),
        )
        .await
        .expect("opens");
    serde_json::from_value(opened).expect("a session/open result")
}

async fn prompts_held(hub: &Hub, id: &str) -> Vec<String> {
    open(hub, id)
        .await
        .transcript
        .iter()
        .filter_map(|entry| match &entry.body {
            EntryBody::UserMessage(message) => Some(message.message_id.to_string()),
            _ => None,
        })
        .collect()
}

async fn fork(hub: &Arc<Hub>, params: Value) -> Value {
    let mut client = ServedClient::greeted(Arc::clone(hub)).await;
    client.call("session/fork", params).await
}

fn forked(reply: &Value) -> String {
    reply["result"]["sessionId"]
        .as_str()
        .unwrap_or_else(|| panic!("a fork: {reply}"))
        .to_string()
}

async fn listed(hub: &Hub) -> ListSessionsResponse {
    let listed = hub
        .list_sessions(ListSessionsRequest::default())
        .await
        .expect("lists");
    serde_json::from_value(listed).expect("a sessions result")
}

async fn listed_fork(hub: &Hub) -> Option<ForkCapability> {
    listed(hub)
        .await
        .sessions
        .into_iter()
        .find(|session| session.id == SESSION)
        .expect("the session is listed")
        .uniji
        .capabilities
        .fork
}

#[tokio::test]
async fn a_session_grants_a_copy_and_a_summary_as_hydra_advertises_them() {
    let hydra = started().await;
    let hub = connected_to(&hydra).await;
    assert_eq!(
        listed_fork(&hub).await,
        Some(ForkCapability::carrying(vec![
            ForkHistory::Verbatim,
            ForkHistory::Summary
        ]))
    );

    let copying = started().await;
    copying.fork_without_synthesis();
    let hub = connected_to(&copying).await;
    assert_eq!(
        listed_fork(&hub).await,
        Some(ForkCapability::carrying(vec![ForkHistory::Verbatim]))
    );
}

#[tokio::test]
async fn a_hydra_without_fork_grants_none_and_is_sent_none() {
    let hydra = started().await;
    hydra.lack_fork();
    let hub = connected_to(&hydra).await;

    let capabilities = Advertises::capabilities(hub.as_ref())
        .await
        .expect("initialized");
    assert_eq!(
        capabilities.session_capabilities().fork,
        Some(uniji_protocol::initialize::SessionForkCapabilities::new())
    );
    assert_eq!(listed_fork(&hub).await, None);
    let reply = fork(&hub, json!({"sessionId": SESSION})).await;
    assert_eq!(
        (&reply["error"]["code"], &reply["error"]["data"]["reason"]),
        (
            &json!(error_code::INVALID_PARAMS),
            &json!("forkUnsupported")
        ),
        "{reply}"
    );
    assert_eq!(hydra.forks(), Vec::<Value>::new());
}

#[tokio::test]
async fn a_hydra_restarted_without_fork_grants_none_after_the_reconnect() {
    let hydra = started().await;
    let hub = connected_to(&hydra).await;
    assert!(listed_fork(&hub).await.is_some());

    hydra.lack_fork();
    hydra.set_version("0.2.0");
    hydra.drop_connections();
    tokio::time::timeout(Duration::from_secs(10), async {
        while listed_fork(&hub).await.is_some() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the reconnect read hydra's new initialize");

    assert_eq!(hub.upstream_capability().version.as_deref(), Some("0.2.0"));
    let reply = fork(&hub, json!({"sessionId": SESSION})).await;
    assert_eq!(
        reply["error"]["data"]["reason"], "forkUnsupported",
        "{reply}"
    );
}

#[tokio::test]
async fn a_fork_from_before_a_prompt_is_a_copy_through_the_one_before() {
    let hydra = started().await;
    let hub = connected_to(&hydra).await;
    let ids = prompted(&hub, &["one", "two", "three"]).await;

    let reply = fork(
        &hub,
        json!({"sessionId": SESSION, "_meta": {"sh.uniji/sessionFork": {"messageId": ids[2]}}}),
    )
    .await;

    let id = forked(&reply);
    assert_eq!(
        hydra.forks(),
        vec![json!({"sessionId": SESSION, "mode": "verbatim", "forkAt": ids[1]})]
    );
    assert_eq!(prompts_held(&hub, &id).await, ids[..2].to_vec());
    assert!(matches!(
        open(&hub, &id)
            .await
            .transcript
            .last()
            .map(|entry| &entry.body),
        Some(EntryBody::TurnEnd(_))
    ));
    assert_eq!(
        prompts_held(&hub, SESSION).await,
        ids,
        "the source is unchanged"
    );
}

#[tokio::test]
async fn a_fork_from_before_the_first_prompt_holds_nothing() {
    let hydra = started().await;
    let hub = connected_to(&hydra).await;
    let ids = prompted(&hub, &["one", "two"]).await;

    let reply = fork(
        &hub,
        json!({"sessionId": SESSION, "_meta": {"sh.uniji/sessionFork": {"messageId": ids[0]}}}),
    )
    .await;

    let id = forked(&reply);
    assert_eq!(
        hydra.forks(),
        vec![json!({"sessionId": SESSION, "mode": "verbatim"})]
    );
    assert_eq!(
        hydra.rewinds(),
        vec![json!({"sessionId": id, "keepThrough": null})]
    );
    assert_eq!(open(&hub, &id).await.transcript, Vec::new());
}

#[tokio::test]
async fn a_fork_from_before_the_first_prompt_needs_hydras_rewind() {
    let hydra = started().await;
    hydra.lack_rewind();
    let hub = connected_to(&hydra).await;
    let ids = prompted(&hub, &["one"]).await;

    let reply = fork(
        &hub,
        json!({"sessionId": SESSION, "_meta": {"sh.uniji/sessionFork": {"messageId": ids[0]}}}),
    )
    .await;

    assert_eq!(
        (&reply["error"]["code"], &reply["error"]["data"]["reason"]),
        (
            &json!(error_code::INVALID_PARAMS),
            &json!("forkUnsupported")
        ),
        "{reply}"
    );
    assert_eq!(hydra.forks(), Vec::<Value>::new());
}

#[tokio::test]
async fn a_fork_whose_rewind_is_refused_is_deleted() {
    let hydra = started().await;
    let hub = connected_to(&hydra).await;
    let ids = prompted(&hub, &["one"]).await;
    hydra.refuse_next_rewind("hydra_fork_1", -32602, "keepThrough must be null");

    let reply = fork(
        &hub,
        json!({"sessionId": SESSION, "_meta": {"sh.uniji/sessionFork": {"messageId": ids[0]}}}),
    )
    .await;

    assert_eq!(
        reply["error"]["code"],
        json!(error_code::INVALID_PARAMS),
        "{reply}"
    );
    assert_eq!(hydra.deletes(), vec![json!({"sessionId": "hydra_fork_1"})]);
}

#[tokio::test]
async fn a_refused_fork_whose_delete_fails_names_the_fork_it_leaves() {
    let hydra = started().await;
    let hub = connected_to(&hydra).await;
    let ids = prompted(&hub, &["one"]).await;
    hydra.refuse_next_rewind("hydra_fork_1", -32602, "keepThrough must be null");
    hydra.refuse_next_delete(-32603, "the store is locked");

    let reply = fork(
        &hub,
        json!({"sessionId": SESSION, "_meta": {"sh.uniji/sessionFork": {"messageId": ids[0]}}}),
    )
    .await;

    assert_eq!(
        reply["error"]["code"],
        json!(error_code::INVALID_PARAMS),
        "{reply}"
    );
    let message = reply["error"]["message"].as_str().unwrap_or_default();
    assert!(
        message.contains("the fork hydra_fork_1 it made is left behind"),
        "{reply}"
    );
}

#[tokio::test]
async fn a_fork_is_rewound_once_hydra_has_seeded_it() {
    let hydra = started().await;
    hydra.seed_forks();
    let hub = connected_to(&hydra).await;
    let ids = prompted(&hub, &["one"]).await;

    let reply = fork(
        &hub,
        json!({"sessionId": SESSION, "_meta": {"sh.uniji/sessionFork": {"messageId": ids[0]}}}),
    )
    .await;

    let id = forked(&reply);
    assert_eq!(hydra.rewinds().len(), 2, "{:?}", hydra.rewinds());
    assert_eq!(hydra.deletes(), Vec::<Value>::new());
    assert_eq!(open(&hub, &id).await.transcript, Vec::new());
}

#[tokio::test]
async fn a_forks_prompt_carries_what_was_uploaded_to_its_source() {
    let hydra = started().await;
    let hub = connected_to(&hydra).await;
    let ids = prompted(&hub, &["one"]).await;
    let link = hub
        .upload(UploadFileRequest {
            session_id: SESSION.to_string(),
            name: "a.png".to_string(),
            mime_type: "image/png".to_string(),
            data: "cG5n".to_string(),
        })
        .expect("uploaded");

    let reply = fork(
        &hub,
        json!({"sessionId": SESSION, "_meta": {"sh.uniji/sessionFork": {"messageId": ids[0], "prompt": [link]}}}),
    )
    .await;

    forked(&reply);
    let _snapshots = common::snapshot_settings().bind_to_scope();
    assert_json_snapshot!(hydra.prompts().last());
}

#[tokio::test]
async fn a_fork_from_now_carries_hydras_summary_when_it_writes_one() {
    let hydra = started().await;
    let hub = connected_to(&hydra).await;
    prompted(&hub, &["one"]).await;

    let reply = fork(&hub, json!({"sessionId": SESSION, "cwd": "/elsewhere"})).await;

    forked(&reply);
    let _snapshots = common::snapshot_settings().bind_to_scope();
    assert_json_snapshot!(hydra.forks());

    let copying = started().await;
    copying.fork_without_synthesis();
    let hub = connected_to(&copying).await;
    let ids = prompted(&hub, &["one"]).await;

    let id = forked(&fork(&hub, json!({"sessionId": SESSION})).await);

    assert_eq!(
        copying.forks(),
        vec![json!({"sessionId": SESSION, "mode": "verbatim"})]
    );
    assert_eq!(prompts_held(&hub, &id).await, ids);
}

#[tokio::test]
async fn a_forks_prompt_is_its_first_turn() {
    let hydra = started().await;
    let hub = connected_to(&hydra).await;
    let ids = prompted(&hub, &["one", "two"]).await;
    let mut events = hub.events();

    let reply = fork(
        &hub,
        json!({
            "sessionId": SESSION,
            "_meta": {"sh.uniji/sessionFork": {
                "messageId": ids[1],
                "prompt": [{"type": "text", "text": "try a queue"}],
            }},
        }),
    )
    .await;

    let id = forked(&reply);
    while next_event(&mut events)
        .await
        .turn_end()
        .is_none_or(|turn| turn.session_id != id)
    {}
    assert_eq!(
        hydra.prompts().last(),
        Some(&json!([{"type": "text", "text": "try a queue"}]))
    );
    let held = prompts_held(&hub, &id).await;
    assert_eq!(held.len(), 2, "{held:?}");
    assert_eq!(held[0], ids[0]);
    assert!(
        listed(&hub)
            .await
            .sessions
            .iter()
            .any(|session| session.id == id),
        "a prompted fork is listed"
    );
}

#[tokio::test]
async fn an_unprompted_fork_is_listed_under_its_source() {
    let hydra = started().await;
    let hub = connected_to(&hydra).await;
    prompted(&hub, &["one"]).await;

    let id = forked(&fork(&hub, json!({"sessionId": SESSION})).await);

    let rows = listed(&hub).await.sessions;
    let place = |id: &str| {
        let row = rows.iter().find(|row| row.id == id).expect("listed");
        (row.uniji.parent.clone(), row.uniji.origin.clone())
    };
    assert_eq!(
        place(&id),
        (
            Some(SESSION.to_string()),
            Some(Box::new(SessionOrigin::forked(SESSION)))
        )
    );
    assert_eq!(place(SESSION), (None, None));
}

#[tokio::test]
async fn a_non_interactive_session_uniji_did_not_make_is_not_listed() {
    let hydra = started().await;
    hydra.put_row(json!({
        "sessionId": "hydra_worker",
        "agentId": "claude-acp",
        "cwd": "/tmp",
        "status": "warm",
        "interactive": false,
        "updatedAt": "2026-10-17T09:00:00.000Z",
    }));
    let hub = connected_to(&hydra).await;

    hub.poll_sessions().await.expect("polls");

    assert!(
        listed(&hub)
            .await
            .sessions
            .iter()
            .all(|session| session.id != "hydra_worker")
    );
}

#[tokio::test]
async fn a_fork_from_an_unknown_prompt_is_refused_unsent() {
    let hydra = started().await;
    let hub = connected_to(&hydra).await;
    prompted(&hub, &["one"]).await;

    let reply = fork(
        &hub,
        json!({"sessionId": SESSION, "_meta": {"sh.uniji/sessionFork": {"messageId": "msg_nope"}}}),
    )
    .await;

    assert_eq!(
        reply["error"]["code"],
        json!(error_code::INVALID_PARAMS),
        "{reply}"
    );
    assert_eq!(hydra.forks(), Vec::<Value>::new());
}

#[tokio::test]
async fn a_fork_takes_its_starting_values_before_its_first_prompt() {
    let hydra = started().await;
    let hub = connected_to(&hydra).await;
    prompted(&hub, &["one"]).await;

    let reply = fork(
        &hub,
        json!({
            "sessionId": SESSION,
            "configOptions": [{"configId": "model", "type": "id", "value": "sonnet"}],
            "_meta": {"sh.uniji/sessionFork": {"history": "verbatim"}},
        }),
    )
    .await;

    let id = forked(&reply);
    let set = hydra.set_config_options();
    assert_eq!(set[0]["sessionId"], json!(id));
    assert_eq!(set[0]["value"], "sonnet");
    assert_eq!(
        reply["result"]["_meta"]["sh.uniji/sessionFork"],
        json!({"history": "verbatim"}),
        "{reply}"
    );
    assert_eq!(hydra.forks()[0]["mode"], "verbatim");
}

/// `docs/protocol/transcript.md` § Diffs: a fork's copied history resolves its
/// relative paths before hydra lists the fork.
#[tokio::test]
async fn a_forks_copied_history_carries_absolute_paths() {
    copied_locations(json!({"sessionId": SESSION})).await;
}

/// The history was made in the source's directory, wherever the fork runs.
#[tokio::test]
async fn a_fork_elsewhere_resolves_its_copied_history_in_the_source() {
    copied_locations(json!({"sessionId": SESSION, "cwd": "/elsewhere"})).await;
}

async fn copied_locations(params: Value) {
    let hydra = started().await;
    let hub = connected_to(&hydra).await;
    hydra.reply_with(
        SESSION,
        vec![json!({
            "sessionUpdate": "tool_call", "toolCallId": "edit-1", "title": "Edit",
            "kind": "edit", "status": "completed",
            "locations": [{"path": "src/lib.rs"}],
        })],
    );
    prompted(&hub, &["one"]).await;

    let id = forked(&fork(&hub, params).await);

    let locations: Vec<Value> = open(&hub, &id)
        .await
        .transcript
        .iter()
        .filter(|entry| entry.body.session_update() == "tool_call_update")
        .map(|entry| serde_json::to_value(&entry.body).expect("encodes")["locations"].clone())
        .collect();
    assert_eq!(locations, vec![json!([{"path": "/work/src/lib.rs"}])]);
}
