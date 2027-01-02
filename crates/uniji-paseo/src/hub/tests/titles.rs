//! The title a session starts with.

use uniji_protocol::session::SetSessionTitleRequest;

use super::*;

/// Paseo with no agent yet, which titles an untitled one from its first message, as
/// `session.ts` `setProvisionalTitle` does, and refuses a title past its 200 UTF-16 units.
async fn hub_titling_from_the_first_message() -> (Arc<Hub>, Sent, Arc<std::sync::Mutex<Value>>) {
    let answer = paseo_idle(Vec::new());
    let sent = Sent::default();
    let log = Arc::clone(&sent);
    let agent = Arc::new(std::sync::Mutex::new(Value::Null));
    let titling = Arc::clone(&agent);
    let (upstream, _) = crate::upstream::fake(move |request| {
        log.lock().expect("unpoisoned").push(request.clone());
        let mut held = titling.lock().expect("unpoisoned");
        match request["type"].as_str().unwrap_or_default() {
            "get_providers_snapshot_request" => vec![json!({"type": "reply", "payload": {
                "entries": [{"provider": "claude", "status": "ready"}],
            }})],
            "create_agent_request" => {
                let title = &request["config"]["title"];
                let units = title
                    .as_str()
                    .map_or(0, |title| title.encode_utf16().count());
                assert!(units <= 200, "Paseo refuses a title of {units} units");
                *held = paseo_agent("n1", "claude");
                held["title"] = title.clone();
                vec![json!({"type": "reply", "payload": {"agent": *held}})]
            }
            "send_agent_message_request" => {
                if held["title"].is_null() {
                    held["title"] = request["text"].clone();
                }
                held["updatedAt"] = json!("2026-10-07T08:00:01Z");
                answer(request)
            }
            _ => answer(request),
        }
    });
    (started(upstream).await, sent, agent)
}

async fn title_after_the_first_prompt(title: Option<&str>) -> String {
    let (hub, sent, agent) = hub_titling_from_the_first_message().await;
    let request = NewSessionRequest {
        cwd: Some("/tmp".into()),
        ..NewSessionRequest::default()
    }
    .with_adapter("claude".to_string());
    let request = uniji_protocol::daemon::titled(request, title.map(String::from));
    hub.new_session(request).await.expect("created");
    accepted(hub.prompt(PromptRequest::text("n1", "Reply OK")).await);
    assert!(!sent_kinds(&sent).contains(&"update_agent_request".to_string()));
    let agent = agent.lock().expect("unpoisoned").clone();
    let agent = serde_json::from_value(agent).expect("an agent");
    Hub::upsert(&mut *hub.inner.lock().await, agent, &mut Vec::new());
    let held = hub.held("n1").await.expect("listed");
    held.title.unwrap_or_default()
}

#[tokio::test]
async fn a_title_given_at_the_start_is_not_replaced_by_the_first_prompt() {
    assert_eq!(title_after_the_first_prompt(None).await, "Reply OK");
    assert_eq!(
        title_after_the_first_prompt(Some(" Hub check ")).await,
        "Hub check"
    );
}

#[tokio::test]
async fn a_title_past_paseos_limit_is_cut_and_starts_the_session() {
    let title = title_after_the_first_prompt(Some(&"é".repeat(201))).await;
    assert_eq!(title, "é".repeat(200));
    let title = title_after_the_first_prompt(Some(&"🐛".repeat(150))).await;
    assert_eq!(title, "🐛".repeat(100));
}

#[tokio::test]
async fn a_generated_title_leaves_the_title_given_at_the_start() {
    let (hub, sent, _) = hub_titling_from_the_first_message().await;
    let request = NewSessionRequest {
        cwd: Some("/tmp".into()),
        ..NewSessionRequest::default()
    };
    hub.new_session(uniji_protocol::daemon::titled(
        request,
        Some("Mine".to_string()),
    ))
    .await
    .expect("created");

    let generated = SetSessionTitleRequest::new("n1".to_string(), "Generated".to_string());
    let answered = hub
        .rename(uniji_protocol::session::generated_title(generated))
        .await
        .expect("answered");

    assert_eq!(answered, json!({"title": "Mine"}));
    assert!(!sent_kinds(&sent).contains(&"update_agent_request".to_string()));
}
