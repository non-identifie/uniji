//! Which prompts the hub reads as a person's, to a session on a relayed server.

use super::*;

fn prompt(session: &str, meta: &Value) -> Value {
    json!({"sessionId": session, "prompt": [{"type": "text", "text": "go"}], "_meta": meta})
}

#[tokio::test]
async fn only_a_person_s_prompt_a_relayed_server_takes_is_told() {
    let servers = [("beta", &["b", "b2"][..]), (NO_PROMPT, &["refused"])];
    let mut hub = Hubbed::serving(&["own"], &servers).greeted().await;
    listed(&mut hub).await;
    let from_a_session = json!({"sh.uniji/prompt": {"sender": {"sessionId": "own"}}});

    call(&mut hub, 2, method::PROMPT, prompt("own", &json!({}))).await;
    call(&mut hub, 3, method::PROMPT, prompt("refused", &json!({}))).await;
    call(&mut hub, 4, method::PROMPT, prompt("b", &from_a_session)).await;
    assert!(hub.prompted.lock().unwrap().is_empty());
    assert_eq!(*hub.sent.lock().unwrap(), ["refused"]);

    call(&mut hub, 5, method::PROMPT, prompt("b2", &json!({}))).await;
    assert_eq!(*hub.prompted.lock().unwrap(), ["b2"]);
    assert_eq!(*hub.sent.lock().unwrap(), ["refused", "b2"]);
}

/// The sessions told of once a client prompts `b` on `server` and goes without reading.
async fn told_after_leaving(server: &'static str) -> Vec<String> {
    let mut hub = Hubbed::serving(&[], &[(server, &["b"])]).greeted().await;
    listed(&mut hub).await;
    let request = json!({"jsonrpc": "2.0", "id": 9, "method": method::PROMPT,
        "params": prompt("b", &json!({}))});
    hub.send(&request).await;
    let Hubbed {
        sink,
        mut source,
        prompted,
        ..
    } = hub;

    drop(sink);
    while let Incoming::Line(_) = source.next_incoming().await {}

    tokio::time::sleep(Duration::from_secs(1)).await;
    prompted.lock().unwrap().clone()
}

#[tokio::test(start_paused = true)]
async fn a_person_s_prompt_left_unanswered_when_the_client_goes_is_told() {
    assert_eq!(told_after_leaving(SILENT_PROMPT).await, ["b"]);
}

#[tokio::test(start_paused = true)]
async fn a_person_s_prompt_refused_after_the_client_goes_is_not_told() {
    assert_eq!(told_after_leaving(NO_PROMPT).await, Vec::<String>::new());
}
