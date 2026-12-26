//! Where a hydra session runs: the default directory advertised, and a
//! directory hydra cannot start in refused in words the picker shows.

use crate::common;
use uniji_protocol::initialize::InitializeRequestExt;

use std::sync::Arc;

use common::{call, handshaken, served};
use serde_json::{Value, json};
use uniji_hydra_acp::Hub;
use uniji_hydra_acp::testing::FakeHydra;
use uniji_protocol::initialize::{Implementation, InitializeRequest};

const TOKEN: &str = "secret";

async fn connected(default_cwd: &str) -> (FakeHydra, Arc<Hub>) {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.set_default_agent("claude-acp");
    hydra.set_default_cwd(default_cwd);
    hydra.put_agents(vec![
        json!({"id": "claude-acp", "name": "claude-acp", "installed": "yes"}),
    ]);
    let hub = Hub::connect(&hydra.url, TOKEN).await.expect("connects");
    (hydra, hub)
}

async fn capabilities(hub: &Arc<Hub>) -> Value {
    let mut client = served(Arc::clone(hub)).await;
    let params = serde_json::to_value(InitializeRequest::uniji_client(Implementation::new(
        "uniji-test",
        "0.0.0",
    )))
    .expect("serialises");
    call(&mut client, 1, "initialize", params).await["result"]["capabilities"].clone()
}

async fn ask(hub: &Arc<Hub>, method: &str, params: Value) -> Value {
    let mut client = handshaken(Arc::clone(hub)).await;
    call(&mut client, 1, method, params).await
}

#[tokio::test]
async fn initialize_advertises_hydras_default_directory() {
    let (_hydra, hub) = connected("/srv/home").await;

    let capabilities = capabilities(&hub).await;

    assert_eq!(
        capabilities["_meta"][uniji_protocol::meta::key::DEFAULT_CWD],
        "/srv/home",
        "{capabilities}"
    );
}

/// hydra 0.1.207 serves its config's `defaultCwd` unexpanded, `~` by default,
/// and names no home to expand it against.
#[tokio::test]
async fn a_default_directory_under_tilde_is_not_advertised() {
    let (_hydra, hub) = connected("~/src").await;

    let capabilities = capabilities(&hub).await;

    assert!(
        capabilities["_meta"]
            .get(uniji_protocol::meta::key::DEFAULT_CWD)
            .is_none(),
        "{capabilities}"
    );
}

#[tokio::test]
async fn a_session_with_no_cwd_on_a_tilde_default_is_refused_before_hydra_is_asked() {
    let (hydra, hub) = connected("~").await;

    let reply = ask(&hub, "session/new", json!({})).await;

    let message = reply["error"]["message"].as_str().unwrap_or_default();
    assert!(message.contains("full path"), "{reply}");
    assert!(hydra.news().is_empty(), "{:?}", hydra.news());
}

#[tokio::test]
async fn a_relative_cwd_is_refused_before_hydra_is_asked() {
    let (hydra, hub) = connected("/Users/demo").await;

    let reply = ask(&hub, "session/new", json!({"cwd": "relative"})).await;

    assert_eq!(reply["error"]["code"], -32602, "{reply}");
    assert!(hydra.news().is_empty(), "{:?}", hydra.news());
}

#[tokio::test]
async fn a_preview_in_a_directory_hydra_cannot_start_in_says_so() {
    let (hydra, hub) = connected("/srv/home").await;
    hydra.lack_directory("/srv/gone");

    let reply = ask(&hub, "session/options", json!({"cwd": "/srv/gone"})).await;

    let message = reply["error"]["message"].as_str().unwrap_or_default();
    assert!(message.contains("/srv/gone"), "{reply}");
    assert!(message.contains("does not exist"), "{reply}");
}

#[tokio::test]
async fn a_session_in_a_directory_hydra_cannot_start_in_says_so() {
    let (hydra, hub) = connected("/srv/home").await;
    hydra.lack_directory("/srv/gone");

    let reply = ask(&hub, "session/new", json!({"cwd": "/srv/gone"})).await;

    let message = reply["error"]["message"].as_str().unwrap_or_default();
    assert!(message.contains("does not exist"), "{reply}");
}

#[tokio::test]
async fn a_session_with_no_agent_on_an_unreachable_hydra_says_unreachable() {
    let (hydra, hub) = connected("/srv/home").await;
    let mut client = handshaken(Arc::clone(&hub)).await;
    hydra.go_down();

    let reply = call(&mut client, 1, "session/new", json!({})).await;

    assert_eq!(reply["error"]["data"]["reason"], "unreachable", "{reply}");
}

#[tokio::test]
async fn a_session_with_no_agent_on_a_failing_config_is_not_answered_no_default() {
    let (hydra, hub) = connected("/srv/home").await;
    hydra.fail_config();

    let reply = ask(&hub, "session/new", json!({})).await;

    assert_eq!(reply["error"]["data"]["reason"], "agentFailed", "{reply}");
}
