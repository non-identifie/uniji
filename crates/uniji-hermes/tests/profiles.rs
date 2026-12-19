//! One agent per Hermes profile.

use crate::common;
use uniji_server::snapshot::SnapshotHold;

use std::sync::Arc;

use insta::assert_json_snapshot;
use serde_json::{Value, json};
use uniji_hermes::Hub;
use uniji_hermes::testing::FakeHermes;
use uniji_protocol::envelope::RpcError;
use uniji_protocol::prompt::PromptRequestExt;
use uniji_protocol::session::{
    ListSessionsRequest, ListSessionsResponse, NewSessionRequest, OpenSessionRequest,
};
use uniji_protocol::session_options::SessionOptionsRequest;

const RUNTIME: &str = "0a5e7f00";
const CREATED: &str = "20260101_060000_ee52b0";
const LISTED: &str = "20261108_080000_ops001";

fn requested(fake: &FakeHermes, method: &str) -> Vec<Value> {
    fake.requests()
        .into_iter()
        .filter(|request| request["method"] == method)
        .map(|request| request["params"].clone())
        .collect()
}

fn roster() -> Value {
    json!({"profiles": [
        {"name": "default", "is_default": true, "display_name": ""},
        {"name": "ops", "is_default": false, "display_name": "Operations"},
    ]})
}

async fn two_profiles() -> (FakeHermes, Arc<Hub>) {
    let (fake, hub) = common::connected().await;
    fake.answer_next("profiles.list", Ok(roster()));
    hub.agents().await;
    (fake, hub)
}

fn created() -> Value {
    json!({
        "session_id": RUNTIME, "stored_session_id": CREATED, "message_count": 0,
        "messages": [], "info": {"cwd": "/Users/demo/project", "lazy": true}
    })
}

async fn listed(fake: &FakeHermes, hub: &Hub) -> ListSessionsResponse {
    fake.answer_next("profiles.list", Ok(roster()));
    fake.answer_next("session.list", Ok(json!({"sessions": []})));
    fake.answer_next(
        "session.list",
        Ok(json!({"sessions": [
            {"id": LISTED, "title": "Deploy", "message_count": 2, "started_at": 1_794_000_000.0},
        ]})),
    );
    let reply = hub
        .list_sessions(ListSessionsRequest::default())
        .await
        .expect("lists");
    serde_json::from_value(reply).expect("a list result")
}

fn agent_of<'a>(result: &'a ListSessionsResponse, id: &str) -> &'a str {
    result
        .sessions
        .iter()
        .find(|session| session.id == id)
        .map_or_else(
            || panic!("{id} is not listed"),
            |session| session.uniji.adapter.as_str(),
        )
}

#[tokio::test]
async fn each_profile_is_advertised_as_an_agent() {
    let (_fake, hub) = two_profiles().await;

    let agents: Vec<(String, Option<String>, String)> = hub
        .agents()
        .await
        .into_iter()
        .map(|agent| (agent.name, agent.label, agent.command))
        .collect();

    assert_eq!(
        agents,
        [
            ("hermes".into(), Some("Hermes".into()), "hermes".into()),
            (
                "hermes:ops".into(),
                Some("Operations".into()),
                "hermes".into()
            ),
        ]
    );
}

#[tokio::test]
async fn a_session_created_under_an_agent_runs_and_lists_in_its_profile() {
    let (fake, hub) = two_profiles().await;
    fake.answer_next("session.create", Ok(created()));

    hub.new_session(NewSessionRequest::default().with_adapter("hermes:ops".to_string()))
        .await
        .expect("created");
    let result = listed(&fake, &hub).await;

    assert_eq!(
        requested(&fake, "session.create"),
        [json!({"profile": "ops"})]
    );
    let lists = requested(&fake, "session.list");
    assert_eq!(lists[0].get("profile"), None);
    assert_eq!(lists[1]["profile"], "ops");
    assert_eq!(agent_of(&result, CREATED), "hermes:ops");
    assert_eq!(agent_of(&result, LISTED), "hermes:ops");
}

#[tokio::test]
async fn a_listed_session_resumes_in_its_profile() {
    let (fake, hub) = two_profiles().await;
    listed(&fake, &hub).await;
    fake.answer_next(
        "session.resume",
        Ok(json!({"session_id": RUNTIME, "messages": [], "running": false, "info": {}})),
    );

    hub.open_session(
        OpenSessionRequest {
            session_id: LISTED.into(),
            limit: None,
        },
        &SnapshotHold::none(),
    )
    .await
    .expect("opens");

    let _snapshots = common::snapshots().bind_to_scope();
    assert_json_snapshot!(requested(&fake, "session.resume"));
}

#[tokio::test]
async fn a_turn_another_client_starts_reads_its_prompt_from_the_profiles_store() {
    let (fake, hub) = two_profiles().await;
    listed(&fake, &hub).await;
    fake.answer_next(
        "session.resume",
        Ok(json!({"session_id": common::runtime(), "messages": [], "running": false, "info": {}})),
    );
    hub.open_session(
        OpenSessionRequest {
            session_id: LISTED.into(),
            limit: None,
        },
        &SnapshotHold::none(),
    )
    .await
    .expect("opens");
    fake.store(vec![
        json!({"id": 9001, "role": "user", "content": "from hermex", "active": 1}),
    ]);

    fake.push(common::event_frame("message.start", &json!({}), 1));

    let read = tokio::time::timeout(common::HANG_GUARD, async {
        loop {
            if let Some(read) = fake
                .reads()
                .into_iter()
                .find(|read| read.contains("/messages"))
            {
                return read;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the stored prompt was read");
    assert!(read.ends_with("&profile=ops"), "{read}");
}

#[tokio::test]
async fn a_session_a_profile_that_cannot_be_listed_may_hold_is_not_unknown() {
    let (fake, hub) = two_profiles().await;
    fake.answer_next("session.list", Ok(json!({"sessions": []})));
    fake.answer_next("session.list", Err((5000, "locked")));
    fake.answer_next("profiles.list", Ok(roster()));

    let refused = hub.known_session(LISTED).await.expect_err("refused");

    assert_eq!(refused, RpcError::agent_failed("locked", Some("locked")));
}

#[tokio::test]
async fn the_bare_adapter_id_runs_in_the_default_profile() {
    let (fake, hub) = two_profiles().await;
    fake.answer_next("session.create", Ok(created()));

    hub.new_session(NewSessionRequest::default().with_adapter("hermes".to_string()))
        .await
        .expect("created");
    let result = listed(&fake, &hub).await;

    assert_eq!(requested(&fake, "session.create"), [json!({})]);
    assert_eq!(agent_of(&result, CREATED), "hermes");
}

#[tokio::test]
async fn an_agent_naming_no_profile_is_refused_with_the_known_ones() {
    let (_fake, hub) = two_profiles().await;

    let error = hub
        .new_session(NewSessionRequest::default().with_adapter("hermes:nope".to_string()))
        .await
        .expect_err("refused");

    let error = serde_json::to_value(&error).expect("an error");
    assert_eq!(error["data"]["reason"], "unknownAgent", "{error}");
    assert_eq!(
        error["data"]["available"],
        json!(["hermes", "hermes:ops"]),
        "{error}"
    );
}

#[tokio::test]
async fn a_new_sessions_catalogue_is_its_profiles() {
    let (fake, hub) = two_profiles().await;

    hub.session_options(
        SessionOptionsRequest {
            ..SessionOptionsRequest::default()
        }
        .with_adapter("hermes:ops".to_string()),
    )
    .await
    .expect("previewed");

    let _snapshots = common::snapshots().bind_to_scope();
    assert_json_snapshot!(requested(&fake, "model.options").last());
}

async fn opened_in_ops(fake: &FakeHermes, hub: &Hub, resumed: Value) {
    listed(fake, hub).await;
    fake.answer_next("session.resume", Ok(resumed));
    hub.open_session(
        OpenSessionRequest {
            session_id: LISTED.into(),
            limit: None,
        },
        &SnapshotHold::none(),
    )
    .await
    .expect("opens");
}

fn profiles_named(fake: &FakeHermes) -> Vec<(String, Value)> {
    fake.requests()
        .into_iter()
        .filter(|request| request["params"]["session_id"] == RUNTIME)
        .map(|request| {
            (
                request["method"].as_str().unwrap_or_default().to_string(),
                request["params"]
                    .get("profile")
                    .cloned()
                    .unwrap_or(Value::Null),
            )
        })
        .collect()
}

/// A multiplexed gateway answers a call naming no profile from the default one:
#[tokio::test]
async fn every_call_naming_a_relayed_runtime_names_its_profile() {
    let (fake, hub) = two_profiles().await;
    opened_in_ops(
        &fake,
        &hub,
        json!({"session_id": RUNTIME, "messages": [], "running": false, "info": {},
               "execution_generation": 0}),
    )
    .await;
    fake.answer_next("prompt.submit", Ok(json!({"status": "streaming"})));

    let prompting = tokio::spawn({
        let hub = Arc::clone(&hub);
        async move {
            hub.prompt(
                uniji_protocol::prompt::PromptRequest::text(LISTED, "hello"),
                uniji_server::backend::Withdrawal::never(),
            )
            .await
        }
    });
    common::seen(&fake, "prompt.submit", 1).await;
    prompting.abort();

    let named = profiles_named(&fake);
    assert!(
        named.iter().any(|(method, _)| method == "prompt.submit"),
        "{named:?}"
    );
    for (method, profile) in named {
        assert_eq!(profile, json!("ops"), "{method}");
    }
}

#[tokio::test]
async fn an_in_process_runtime_is_named_without_a_profile() {
    let (fake, hub) = two_profiles().await;
    opened_in_ops(
        &fake,
        &hub,
        json!({"session_id": RUNTIME, "messages": [], "running": false, "info": {}}),
    )
    .await;

    let named = profiles_named(&fake);
    assert_ne!(named, [] as [(String, Value); 0]);
    for (method, profile) in named {
        assert_eq!(profile, Value::Null, "{method}");
    }
}

#[tokio::test]
async fn a_relayed_runtime_keeps_its_profile_until_it_is_closed() {
    let (fake, hub) = two_profiles().await;
    opened_in_ops(
        &fake,
        &hub,
        json!({"session_id": RUNTIME, "messages": [], "running": false, "info": {},
               "execution_generation": 0, "subscription_id": "sub-1"}),
    )
    .await;

    fake.answer_next(
        "session.mutate",
        Ok(json!({"session_id": RUNTIME, "operation": "archive", "archived": true})),
    );
    fake.answer_next("session.detach", Ok(json!({"detached": true})));
    hub.archive(uniji_protocol::session::ArchiveSessionRequest::new(LISTED))
        .await
        .expect("closes");
    let mutations: Vec<Value> = requested(&fake, "session.mutate");
    assert_eq!(mutations[0]["profile"], json!("ops"), "{mutations:?}");
    let detaches: Vec<Value> = requested(&fake, "session.detach");
    assert_eq!(detaches[0]["profile"], json!("ops"), "{detaches:?}");
}

#[tokio::test]
async fn a_relayed_session_refused_for_its_directory_is_detached_in_its_profile() {
    let (fake, hub) = two_profiles().await;
    let mut created = created();
    created["execution_generation"] = json!(0);
    created["subscription_id"] = json!("sub-1");
    fake.answer_next("session.create", Ok(created));

    hub.new_session(NewSessionRequest {
        cwd: Some("/tmp/missing".into()),
        ..NewSessionRequest::default().with_adapter("hermes:ops".to_string())
    })
    .await
    .expect_err("refused");

    let detaches: Vec<Value> = requested(&fake, "session.detach");
    assert_eq!(detaches[0]["profile"], json!("ops"), "{detaches:?}");
}
