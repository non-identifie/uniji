//! hydra's agents, advertised as Uniji adapters, against a scripted hydra.

use crate::common;
use uniji_protocol::initialize::AgentCapabilitiesExt;
use uniji_protocol::initialize::InitializeRequestExt;

use serde_json::{Value, json};
use uniji_hydra_acp::Hub;
use uniji_hydra_acp::testing::FakeHydra;
use uniji_protocol::initialize::{
    AdvertisedAgent, Implementation, InitializeRequest, InitializeResponse,
};
use uniji_protocol::session::AgentList;

use common::{call, served};

const TOKEN: &str = "secret";

fn agent(id: &str, installed: &str) -> Value {
    json!({
        "id": id,
        "name": format!("name of {id}"),
        "version": "1.0.0",
        "distributions": ["npx"],
        "installed": installed,
        "source": "registry",
    })
}

fn adapter(id: &str) -> AdvertisedAgent {
    AdvertisedAgent {
        label: Some(format!("name of {id}")),
        ..AdvertisedAgent::new(id, format!("hydra:{id}"))
    }
}

/// [`adapter`] as a client reads it, on the backend the translator is.
fn served_adapter(id: &str) -> AdvertisedAgent {
    AdvertisedAgent {
        backend: Some("uniji-hydra".to_string()),
        ..adapter(id)
    }
}

async fn advertised(hydra: &FakeHydra) -> Vec<AdvertisedAgent> {
    let hub = Hub::connect(&hydra.url, TOKEN).await.expect("connects");
    let mut client = served(hub).await;
    let params = serde_json::to_value(InitializeRequest::uniji_client(Implementation::new(
        "uniji-test",
        "0.0.0",
    )))
    .expect("serialises");
    let initialized = call(&mut client, 1, "initialize", params).await;
    let result: InitializeResponse =
        serde_json::from_value(initialized["result"].clone()).expect("an initialize result");
    result.capabilities.adapters()
}

#[tokio::test]
async fn only_an_installed_or_locally_declared_lazy_agent_is_an_adapter() {
    let hydra = FakeHydra::start(TOKEN).await;
    let mut declared = agent("my-uvx-agent", "lazy");
    declared["source"] = json!("local");
    hydra.put_agents(vec![
        agent("claude-acp", "yes"),
        agent("codex-acp", "no"),
        agent("fast-agent", "lazy"),
        declared,
    ]);

    assert_eq!(
        advertised(&hydra).await,
        vec![served_adapter("claude-acp"), served_adapter("my-uvx-agent")]
    );
}

#[tokio::test]
async fn hydra_default_agent_comes_first() {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.put_agents(vec![
        agent("amp-acp", "yes"),
        agent("claude-acp", "yes"),
        agent("gemini", "yes"),
    ]);
    hydra.set_default_agent("gemini");

    let names: Vec<String> = advertised(&hydra)
        .await
        .into_iter()
        .map(|adapter| adapter.name)
        .collect();

    assert_eq!(names, ["gemini", "amp-acp", "claude-acp"]);
}

#[tokio::test]
async fn an_unreadable_agent_list_advertises_none_and_still_initializes() {
    let hydra = FakeHydra::start(TOKEN).await;

    assert_eq!(advertised(&hydra).await, Vec::new());
}

#[tokio::test]
async fn an_agent_installed_since_connecting_is_advertised_at_the_next_handshake() {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.put_agents(vec![agent("codex-acp", "no")]);
    let hub = Hub::connect(&hydra.url, TOKEN).await.expect("connects");
    assert_eq!(hub.adapters().await, Vec::new());

    hydra.put_agents(vec![agent("codex-acp", "yes")]);

    assert_eq!(hub.adapters().await, vec![adapter("codex-acp")]);
}

#[tokio::test]
async fn an_uninstalled_default_agent_is_advertised_since_hydra_installs_it_on_first_spawn() {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.put_agents(vec![agent("amp-acp", "no"), agent("claude-acp", "no")]);
    hydra.set_default_agent("claude-acp");

    assert_eq!(advertised(&hydra).await, vec![served_adapter("claude-acp")]);
}

#[tokio::test]
async fn an_uninstalled_agent_a_session_runs_on_is_advertised() {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.put_agents(vec![agent("amp-acp", "no"), agent("codex-acp", "no")]);
    hydra.put_row(json!({
        "sessionId": "hydra_session_1",
        "agentId": "codex-acp",
        "status": "cold",
        "updatedAt": "2026-10-16T18:01:23.000Z",
    }));

    assert_eq!(advertised(&hydra).await, vec![served_adapter("codex-acp")]);
}

#[tokio::test]
async fn the_default_agent_stays_advertised_when_a_registry_bump_outdates_its_install() {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.put_agents(vec![agent("claude-acp", "yes")]);
    hydra.set_default_agent("claude-acp");
    let hub = Hub::connect(&hydra.url, TOKEN).await.expect("connects");

    hydra.put_agents(vec![agent("claude-acp", "no")]);

    assert_eq!(hub.adapters().await, vec![adapter("claude-acp")]);
}

#[tokio::test]
async fn an_agent_registry_name_is_its_label_and_a_nameless_one_carries_none() {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.put_agents(vec![
        json!({"id": "claude-acp", "name": "Claude Agent", "installed": "yes"}),
        json!({"id": "local-agent", "installed": "yes"}),
    ]);

    let labels: Vec<(String, Option<String>)> = advertised(&hydra)
        .await
        .into_iter()
        .map(|adapter| (adapter.name, adapter.label))
        .collect();

    assert_eq!(
        labels,
        [
            ("claude-acp".to_string(), Some("Claude Agent".to_string())),
            ("local-agent".to_string(), None),
        ]
    );
}

#[tokio::test]
async fn adapter_list_reads_the_agents_again_on_an_open_connection() {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.put_agents(vec![agent("claude-acp", "yes")]);
    let hub = Hub::connect(&hydra.url, TOKEN).await.expect("connects");
    let mut client = served(hub).await;
    let params = serde_json::to_value(InitializeRequest::uniji_client(Implementation::new(
        "uniji-test",
        "0.0.0",
    )))
    .expect("serialises");
    let initialized = call(&mut client, 1, "initialize", params).await;
    let result: InitializeResponse =
        serde_json::from_value(initialized["result"].clone()).expect("an initialize result");
    assert!(result.capabilities.adapter_list());

    hydra.put_agents(vec![agent("claude-acp", "yes"), agent("codex-acp", "yes")]);
    let listed = call(&mut client, 2, "_sh.uniji/agent/list", Value::Null).await;
    let listed: AgentList =
        serde_json::from_value(listed["result"].clone()).expect("an adapter list");

    assert_eq!(
        listed.agents,
        vec![served_adapter("claude-acp"), served_adapter("codex-acp")]
    );
}
