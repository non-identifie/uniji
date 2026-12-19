//! Push through the plugin's dashboard routes.

use std::sync::Arc;
use std::time::Duration;

use futures::SinkExt;
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::Message;
use uniji_hermes::Hub;
use uniji_hermes::testing::FakeHermes;

use crate::common::{self, Client, call, handshaken};

const SETTLE: Duration = Duration::from_secs(5);

async fn with_companion(version: Option<&str>) -> (FakeHermes, Arc<Hub>) {
    let fake = FakeHermes::start(common::USERNAME, common::PASSWORD).await;
    fake.play(common::TAPE);
    fake.set_companion(version);
    let hub = Hub::connect(uniji_hermes::Login {
        url: fake.url(),
        username: common::USERNAME.into(),
        password: common::PASSWORD.into(),
    })
    .await
    .expect("connects");
    (fake, hub)
}

async fn declared_push(hub: Arc<Hub>) -> (Client, Option<Value>) {
    let mut client = common::served(hub).await;
    let initialize = serde_json::to_value(
        <uniji_protocol::initialize::InitializeRequest as uniji_protocol::initialize::InitializeRequestExt>::uniji_client(
            uniji_protocol::initialize::Implementation::new("uniji-test", "0.0.0"),
        ),
    )
    .expect("serialises");
    let greeting = call(&mut client, 0, "initialize", initialize).await;
    let declared = &greeting["result"]["capabilities"]["_meta"];
    assert!(declared.is_object(), "{greeting}");
    (client, declared.get("sh.uniji/push").cloned())
}

fn bound() -> Value {
    json!({"events": register()["events"]})
}

fn register() -> Value {
    json!({
        "pushUrl": "https://push.example/send",
        "sendToken": "token-1",
        "events": ["needsUser", "finished"],
        "key": {"p256dh": "BPk", "auth": "c2Vj"},
    })
}

async fn presence(client: &mut Client, visible: bool, since_activity: u64) {
    let notification = json!({
        "jsonrpc": "2.0",
        "method": "_sh.uniji/client/presence",
        "params": {"visible": visible, "sinceActivity": since_activity},
    });
    client
        .send(Message::text(notification.to_string()))
        .await
        .expect("sent");
}

async fn calls_to(fake: &FakeHermes, route: &str, count: usize) -> Vec<Value> {
    tokio::time::timeout(SETTLE, async {
        loop {
            let bodies: Vec<Value> = fake
                .companion_calls()
                .into_iter()
                .filter(|(called, _)| called == route)
                .map(|(_, body)| body)
                .collect();
            if bodies.len() >= count {
                return bodies;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{count} call(s) to {route}: {:?}", fake.companion_calls()))
}

#[tokio::test]
async fn push_is_advertised_with_the_plugin_version_only_when_the_plugin_answers() {
    let (_fake, hub) = with_companion(Some("0.3.1")).await;
    let (_client, declared) = declared_push(hub).await;
    assert_eq!(declared, Some(json!({"version": "0.3.1"})));

    let (_fake, hub) = with_companion(None).await;
    let (_client, declared) = declared_push(hub).await;
    assert_eq!(declared, None);
}

#[tokio::test]
async fn register_reaches_the_plugin_with_its_params_unchanged() {
    let (fake, hub) = with_companion(Some("0.3.1")).await;
    let mut client = handshaken(hub).await;

    let registered = call(&mut client, 1, "_sh.uniji/push/register", register()).await;
    assert_eq!(registered["result"], bound(), "{registered}");

    assert_eq!(calls_to(&fake, "push/register", 1).await, vec![register()]);
}

#[tokio::test]
async fn a_push_url_that_would_expose_the_token_is_refused_before_the_plugin() {
    let (fake, hub) = with_companion(Some("0.3.1")).await;
    let mut client = handshaken(hub).await;

    let mut params = register();
    params["pushUrl"] = json!("http://push.example/send");
    let refused = call(&mut client, 1, "_sh.uniji/push/register", params).await;
    assert_eq!(
        refused["error"]["code"],
        uniji_protocol::envelope::error_code::INVALID_PARAMS,
        "{refused}"
    );
    call(&mut client, 2, "session/list", json!({})).await;
    assert!(
        fake.companion_calls()
            .iter()
            .all(|(route, _)| route != "push/register"),
        "{:?}",
        fake.companion_calls()
    );
}

#[tokio::test]
async fn without_the_plugin_the_verbs_answer_method_not_found_and_nothing_is_sent() {
    let (fake, hub) = with_companion(None).await;
    let mut client = handshaken(hub).await;

    let refused = call(&mut client, 1, "_sh.uniji/push/register", register()).await;
    assert_eq!(
        refused["error"]["code"],
        uniji_protocol::envelope::error_code::METHOD_NOT_FOUND,
        "{refused}"
    );
    presence(&mut client, true, 1).await;
    call(&mut client, 3, "session/list", json!({})).await;
    assert!(
        fake.companion_calls()
            .iter()
            .all(|(route, _)| route == "version"),
        "{:?}",
        fake.companion_calls()
    );
}

#[tokio::test]
async fn a_plugin_disabled_since_connect_answers_method_not_found() {
    let (fake, hub) = with_companion(Some("0.3.1")).await;
    fake.set_companion(None);

    let refused = hub
        .push_register(serde_json::from_value(register()).expect("a request"))
        .await
        .expect_err("refused");

    assert_eq!(
        refused.code,
        uniji_protocol::envelope::error_code::METHOD_NOT_FOUND
    );
    assert_eq!(hub.companion(), None);
}

#[tokio::test]
async fn the_plugins_refusal_reaches_the_app_with_its_reason() {
    let (fake, hub) = with_companion(Some("0.3.1")).await;
    fake.refuse_companion("pushUrl must be https");

    let refused = hub
        .push_register(serde_json::from_value(register()).expect("a request"))
        .await
        .expect_err("refused");

    assert_eq!(
        refused.code,
        uniji_protocol::envelope::error_code::INVALID_PARAMS
    );
    assert!(
        refused.message.contains("pushUrl must be https"),
        "{refused:?}"
    );
}

#[tokio::test]
async fn presence_reaches_the_plugin_on_each_change_and_each_report_while_active() {
    let (fake, hub) = with_companion(Some("0.3.1")).await;
    let mut client = handshaken(hub).await;

    presence(&mut client, true, 0).await;
    presence(&mut client, true, 30_000).await;
    presence(&mut client, false, 30_000).await;

    assert_eq!(
        calls_to(&fake, "presence", 3).await,
        vec![
            json!({"visible": true, "sinceActivity": 0}),
            json!({"visible": true, "sinceActivity": 30_000}),
            json!({"visible": false, "sinceActivity": 30_000}),
        ]
    );
}

#[tokio::test]
async fn the_plugin_is_read_again_after_a_reconnect() {
    let (fake, hub) = with_companion(None).await;
    assert_eq!(hub.companion(), None);

    fake.set_companion(Some("0.4.0"));
    fake.drop_connections();

    tokio::time::timeout(common::HANG_GUARD, async {
        while hub.companion().is_none() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the reconnect reads the plugin's version");
    assert_eq!(hub.companion().as_deref(), Some("0.4.0"));
}

#[tokio::test]
async fn an_install_whose_params_are_not_an_object_changes_nothing_on_the_host() {
    let (fake, hub) = with_companion(None).await;
    let mut client = handshaken(hub).await;

    let refused = call(&mut client, 1, "_sh.uniji/push/install", json!(["x"])).await;
    assert_eq!(
        refused["error"]["code"],
        uniji_protocol::envelope::error_code::INVALID_PARAMS,
        "{refused}"
    );
    assert_eq!(manage_calls(&fake), Vec::<Value>::new());
}

const SOURCE: &str = "non-identifie/uniji-hermes/plugin";

fn manage_calls(fake: &FakeHermes) -> Vec<Value> {
    fake.requests()
        .into_iter()
        .filter(|request| request["method"] == "plugins.manage")
        .map(|request| request["params"].clone())
        .collect()
}

#[tokio::test]
async fn the_install_is_advertised_with_its_source_whether_or_not_the_plugin_answers() {
    for version in [None, Some("0.3.1")] {
        let (_fake, hub) = with_companion(version).await;
        let mut client = common::served(hub).await;
        let initialize = serde_json::to_value(
            <uniji_protocol::initialize::InitializeRequest as uniji_protocol::initialize::InitializeRequestExt>::uniji_client(
                uniji_protocol::initialize::Implementation::new("uniji-test", "0.0.0"),
            ),
        )
        .expect("serialises");
        let greeting = call(&mut client, 0, "initialize", initialize).await;
        assert_eq!(
            greeting["result"]["capabilities"]["_meta"]["sh.uniji/pushInstall"],
            json!({"source": SOURCE}),
            "{greeting}"
        );
    }
}

#[tokio::test]
async fn an_install_asks_hermes_for_the_plugin_and_answers_its_version() {
    let (fake, hub) = with_companion(None).await;
    let mut client = handshaken(hub).await;
    fake.answer_next(
        "plugins.manage",
        Ok(json!({"ok": true, "enabled": true, "restart_required": false})),
    );
    fake.set_companion(Some("0.3.1"));

    let installed = call(&mut client, 1, "_sh.uniji/push/install", json!({})).await;
    assert_eq!(
        installed["result"],
        json!({"version": "0.3.1"}),
        "{installed}"
    );
    assert_eq!(
        manage_calls(&fake),
        vec![json!({"action": "install", "repo": SOURCE, "enable": true})]
    );

    let registered = call(&mut client, 2, "_sh.uniji/push/register", register()).await;
    assert_eq!(registered["result"], bound(), "{registered}");
}

#[tokio::test]
async fn a_plugin_already_on_the_host_is_enabled_instead() {
    let (fake, hub) = with_companion(None).await;
    let mut client = handshaken(hub).await;
    fake.answer_next_error(
        "plugins.manage",
        json!({"code": 5026, "message": "Plugin 'uniji' already exists.", "data": {"reason": "exists"}}),
    );
    fake.answer_next(
        "plugins.manage",
        Ok(json!({"ok": true, "restart_required": false})),
    );
    fake.set_companion(Some("0.3.1"));

    let installed = call(&mut client, 1, "_sh.uniji/push/install", json!({})).await;
    assert_eq!(
        installed["result"],
        json!({"version": "0.3.1"}),
        "{installed}"
    );
    assert_eq!(
        manage_calls(&fake)[1],
        json!({"action": "toggle", "name": "uniji", "enable": true})
    );
}

#[tokio::test]
async fn a_refused_install_reaches_the_client_with_hermes_reason() {
    let (fake, hub) = with_companion(None).await;
    let mut client = handshaken(hub).await;
    fake.answer_next(
        "plugins.manage",
        Err((5026, "git clone failed: Authentication failed for 'https://github.com/non-identifie/uniji-hermes'")),
    );

    let refused = call(&mut client, 1, "_sh.uniji/push/install", json!({})).await;
    assert_eq!(
        refused["error"]["data"]["reason"], "agentFailed",
        "{refused}"
    );
    let detail = refused["error"]["data"]["detail"]
        .as_str()
        .unwrap_or_default();
    assert!(detail.contains("Authentication failed"), "{refused}");
}

#[tokio::test]
async fn an_install_hermes_cannot_load_yet_is_not_a_success() {
    let (fake, hub) = with_companion(None).await;
    let mut client = handshaken(hub).await;
    fake.answer_next(
        "plugins.manage",
        Ok(json!({"ok": true, "enabled": true, "restart_required": true})),
    );
    let restart = call(&mut client, 1, "_sh.uniji/push/install", json!({})).await;
    let detail = restart["error"]["data"]["detail"]
        .as_str()
        .unwrap_or_default();
    assert!(detail.contains("restart"), "{restart}");

    fake.answer_next(
        "plugins.manage",
        Ok(json!({"ok": true, "enabled": true, "restart_required": false})),
    );
    let silent = call(&mut client, 2, "_sh.uniji/push/install", json!({})).await;
    assert_eq!(silent["error"]["data"]["reason"], "agentFailed", "{silent}");
}

fn roster() -> Value {
    json!({"profiles": [
        {"name": "default", "is_default": true},
        {"name": "marcel", "is_default": false, "display_name": "Marcel"},
    ]})
}

#[tokio::test]
async fn an_install_registration_and_presence_reach_every_profile() {
    let (fake, hub) = with_companion(None).await;
    fake.answer_next("profiles.list", Ok(roster()));
    fake.answer_next("profiles.list", Ok(roster()));
    let mut client = handshaken(hub).await;
    for _ in 0..2 {
        fake.answer_next(
            "plugins.manage",
            Ok(json!({"ok": true, "restart_required": false})),
        );
    }
    fake.set_companion(Some("0.3.1"));
    fake.set_companion_in("marcel", "0.3.1");

    let installed = call(&mut client, 1, "_sh.uniji/push/install", json!({})).await;
    assert_eq!(
        installed["result"],
        json!({"version": "0.3.1"}),
        "{installed}"
    );
    assert_eq!(
        manage_calls(&fake),
        vec![
            json!({"action": "install", "repo": SOURCE, "enable": true}),
            json!({"action": "install", "repo": SOURCE, "enable": true, "profile": "marcel"}),
        ]
    );

    let registered = call(&mut client, 2, "_sh.uniji/push/register", register()).await;
    assert_eq!(registered["result"], bound(), "{registered}");
    assert_eq!(calls_to(&fake, "push/register", 1).await, vec![register()]);
    assert_eq!(
        calls_to(&fake, "push/register?profile=marcel", 1).await,
        vec![register()]
    );

    presence(&mut client, false, 7).await;
    calls_to(&fake, "presence", 1).await;
    calls_to(&fake, "presence?profile=marcel", 1).await;
}

#[tokio::test]
async fn a_profile_without_the_plugin_is_passed_over() {
    let (fake, hub) = with_companion(Some("0.3.1")).await;
    fake.answer_next("profiles.list", Ok(roster()));
    let mut client = handshaken(hub).await;

    let registered = call(&mut client, 1, "_sh.uniji/push/register", register()).await;
    assert_eq!(registered["result"], bound(), "{registered}");
    assert_eq!(calls_to(&fake, "push/register", 1).await, vec![register()]);
}
