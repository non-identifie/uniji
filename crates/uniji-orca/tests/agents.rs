//! The agents `initialize` advertises, from what the host registers and what is installed on it.

use serde_json::{Value, json};
use uniji_orca::Hub;
use uniji_orca::testing::FakeOrca;
use uniji_protocol::session::NewSessionRequest;
use uniji_server::backend::Backend as _;

use crate::common::connected;

async fn advertised(hub: &Hub) -> Vec<String> {
    hub.adapters()
        .await
        .into_iter()
        .map(|agent| agent.name)
        .collect()
}

async fn created_on(fake: &FakeOrca, hub: &Hub, named: Option<&str>) -> Value {
    hub.new_session(
        NewSessionRequest {
            cwd: Some("/repo".into()),
            ..NewSessionRequest::default()
        }
        .with_adapter(named.map(String::from)),
    )
    .await
    .expect("creates");
    fake.requests("agentSession.create")[0]["agent"].clone()
}

#[tokio::test]
async fn an_installed_agent_is_offered_without_a_chat() {
    let fake = FakeOrca::start().await;
    fake.agents(
        &["claude", "codex", "grok"],
        json!({"agents": ["codex", "claude", "aider"], "settings": {}}),
    );
    let hub = connected(&fake).await;

    assert_eq!(
        advertised(&hub).await,
        ["claude", "codex"],
        "the recorded host has a chat with Claude alone; grok is not installed, aider has no chat"
    );
}

#[tokio::test]
async fn an_agent_turned_off_in_orca_is_not_offered_and_its_default_comes_first() {
    let fake = FakeOrca::start().await;
    fake.agents(
        &["claude", "codex", "grok"],
        json!({"agents": ["claude", "codex", "grok"],
            "settings": {"disabledTuiAgents": ["claude"], "defaultTuiAgent": "grok"}}),
    );
    let hub = connected(&fake).await;

    assert_eq!(advertised(&hub).await, ["grok", "codex"]);
    assert_eq!(created_on(&fake, &hub, None).await, "grok");
}

#[tokio::test]
async fn a_chat_naming_no_agent_starts_on_the_first_offered() {
    let fake = FakeOrca::start().await;
    fake.agents(&["codex"], json!({"agents": ["codex"], "settings": {}}));
    let hub = connected(&fake).await;

    assert_eq!(created_on(&fake, &hub, None).await, "codex");
}

#[tokio::test]
async fn a_chat_naming_no_agent_leaves_one_turned_off_since() {
    let fake = FakeOrca::start().await;
    let hub = connected(&fake).await;
    assert_eq!(advertised(&hub).await, ["claude", "codex"]);
    fake.agents(&["codex"], json!({"agents": ["codex"], "settings": {}}));

    assert_eq!(created_on(&fake, &hub, None).await, "codex");
}

#[tokio::test]
async fn a_host_listing_no_agent_is_asked_for_the_one_named() {
    let fake = FakeOrca::start().await;
    fake.agents(&[], json!({"agents": [], "settings": {}}));
    let hub = connected(&fake).await;

    assert_eq!(created_on(&fake, &hub, Some("codex")).await, "codex");
}

#[tokio::test]
async fn a_start_reads_the_agents_once_when_the_host_lists_none() {
    let fake = FakeOrca::start().await;
    fake.agents(&[], json!({"agents": [], "settings": {}}));
    let hub = connected(&fake).await;
    let before = fake.requests("agentSession.agents").len();

    assert_eq!(created_on(&fake, &hub, None).await, "claude");

    assert_eq!(fake.requests("agentSession.agents").len(), before + 1);
}

#[tokio::test]
async fn a_host_whose_agents_cannot_be_read_is_asked_for_the_one_named() {
    let fake = FakeOrca::start().await;
    fake.fail_agents();
    let hub = connected(&fake).await;
    assert_eq!(advertised(&hub).await, ["claude"], "the agents with a chat");

    assert_eq!(created_on(&fake, &hub, Some("codex")).await, "codex");
}

/// The app reads an agent's mark off the command: `AgentMark.resolve`.
#[tokio::test]
async fn an_agent_s_command_says_it_is_orca_s() {
    let fake = FakeOrca::start().await;
    fake.agents(
        &["claude", "copilot"],
        json!({"agents": ["claude", "copilot"], "settings": {}}),
    );
    let hub = connected(&fake).await;

    let commands: Vec<String> = hub
        .adapters()
        .await
        .into_iter()
        .map(|agent| agent.command)
        .collect();
    assert_eq!(commands, ["orca:claude", "orca:copilot"]);
}
