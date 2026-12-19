use super::*;

fn set_config_frame(id: u64, session_id: &str, value: &str) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "method": "session/set_config_option", "params": {
        "sessionId": session_id, "configId": "model", "type": "id", "value": value,
    }})
}

fn prompt_frame(id: u64, session_id: &str) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "method": "session/prompt",
        "params": {"sessionId": session_id, "prompt": [{"type": "text", "text": "go"}]}})
}

#[tokio::test]
async fn a_request_on_another_session_is_answered_before_a_slow_one_before_it() {
    let stub = Arc::new(Stub::default());
    let (outbound, mut lines) = Outbox::new();
    let (received, inbound) = mpsc::channel(INBOUND_DEPTH);
    tokio::spawn(answer_in_order(
        Arc::clone(&stub),
        inbound,
        outbound,
        Opening::default(),
    ));
    stub.config_held.notify_one();
    greeted(&received, &mut lines, &["a1", "a2"]).await;
    for frame in [prompt_frame(1, "a1"), set_config_frame(2, "a2", "opus")] {
        received
            .send(frame.to_string().into_bytes())
            .await
            .expect("answering");
    }

    let fast = tokio::time::timeout(Duration::from_secs(5), next_frame(&mut lines))
        .await
        .expect("answered while the prompt's turn runs");
    assert_eq!(fast["id"], 2);
    stub.gate.notify_one();
    assert_eq!(next_frame(&mut lines).await["id"], 1);
}

#[tokio::test]
async fn a_config_set_takes_effect_before_the_prompt_sent_behind_it() {
    let stub = Arc::new(Stub::default());
    let (outbound, mut lines) = Outbox::new();
    let (received, inbound) = mpsc::channel(INBOUND_DEPTH);
    tokio::spawn(answer_in_order(
        Arc::clone(&stub),
        inbound,
        outbound,
        Opening::default(),
    ));
    greeted(&received, &mut lines, &["a1"]).await;
    for frame in [set_config_frame(1, "a1", "opus"), prompt_frame(2, "a1")] {
        received
            .send(frame.to_string().into_bytes())
            .await
            .expect("answering");
    }
    for _ in 0..50 {
        tokio::task::yield_now().await;
    }
    assert!(
        stub.turned_under.lock().expect("unpoisoned").is_empty(),
        "the prompt waits on the set before it"
    );

    stub.config_held.notify_one();
    assert_eq!(next_frame(&mut lines).await["id"], 1);
    stub.gate.notify_one();
    assert_eq!(next_frame(&mut lines).await["id"], 2);
    assert_eq!(
        *stub.turned_under.lock().expect("unpoisoned"),
        [Some(json!("opus"))]
    );
}

#[tokio::test]
async fn a_prompt_withdrawn_while_it_waits_still_holds_back_the_requests_behind_it() {
    let stub = Arc::new(Stub::default());
    let (outbound, mut lines) = Outbox::new();
    let (received, inbound) = mpsc::channel(INBOUND_DEPTH);
    tokio::spawn(answer_in_order(
        Arc::clone(&stub),
        inbound,
        outbound,
        Opening::default(),
    ));
    greeted(&received, &mut lines, &["a1"]).await;
    for frame in [
        set_config_frame(1, "a1", "opus"),
        prompt_frame(2, "a1"),
        prompt_frame(3, "a1"),
        json!({"jsonrpc": "2.0", "method": "$/cancel_request", "params": {"requestId": 2}}),
    ] {
        received
            .send(frame.to_string().into_bytes())
            .await
            .expect("answering");
    }
    let withdrawn = next_frame(&mut lines).await;
    assert_eq!(withdrawn["id"], 2, "{withdrawn}");
    assert_eq!(withdrawn["error"]["code"], -32800, "{withdrawn}");
    for _ in 0..50 {
        tokio::task::yield_now().await;
    }
    assert!(
        stub.turned_under.lock().expect("unpoisoned").is_empty(),
        "the prompt behind still waits on the set"
    );

    stub.config_held.notify_one();
    assert_eq!(next_frame(&mut lines).await["id"], 1);
    stub.gate.notify_one();
    assert_eq!(next_frame(&mut lines).await["id"], 3);
    assert_eq!(
        *stub.turned_under.lock().expect("unpoisoned"),
        [Some(json!("opus"))]
    );
}

/// A backend may deliver a steer at the turn's next step boundary, after a tool call that
/// may run for minutes: a stop sent meanwhile must not wait for it.
#[tokio::test]
async fn requests_behind_an_accepted_steer_are_served_before_it_is_delivered() {
    let stub = Arc::new(Stub::default());
    let (outbound, mut lines) = Outbox::new();
    let (received, inbound) = mpsc::channel(INBOUND_DEPTH);
    tokio::spawn(answer_in_order(
        Arc::clone(&stub),
        inbound,
        outbound,
        Opening::default(),
    ));
    let frame = |value: Value| value.to_string().into_bytes();
    stub.config_held.notify_one();
    greeted(&received, &mut lines, &["a1"]).await;
    for line in [
        frame(
            json!({"jsonrpc": "2.0", "id": 1, "method": "session/prompt", "params": {
                "sessionId": "a1",
                "prompt": [{"type": "text", "text": "and"}],
                "_meta": {"sh.uniji/prompt": {"delivery": "steer"}},
            }}),
        ),
        frame(
            json!({"jsonrpc": "2.0", "id": 2, "method": "session/set_config_option",
            "params": {"sessionId": "a1", "configId": "mode", "type": "id", "value": "plan"}}),
        ),
    ] {
        received.send(line).await.expect("answering");
    }
    let mut answered = Vec::new();
    let mut next = async || loop {
        let Some(Outbound::Line(line)) = lines.recv().await else {
            panic!("the connection closed");
        };
        let frame: Value = serde_json::from_str(&line).expect("json");
        if frame["id"] == 1 || frame["id"] == 2 {
            return frame;
        }
    };

    let first = tokio::time::timeout(Duration::from_secs(5), next())
        .await
        .expect("the option is answered while the steer waits");
    answered.push(first["id"].clone());
    assert_eq!(first["result"], json!({"configOptions": []}), "{first}");
    stub.delivered.notify_one();
    let second = tokio::time::timeout(Duration::from_secs(5), next())
        .await
        .expect("the steer is answered once delivered");
    answered.push(second["id"].clone());

    assert_eq!(answered, [json!(2), json!(1)]);
    assert_eq!(second["result"], json!({"messageId": "m2"}));
}

#[tokio::test]
async fn a_delivery_the_protocol_does_not_define_is_refused_before_the_backend() {
    let refused = dispatch(
        &Stub::default(),
        &(),
        method::PROMPT,
        json!({
            "sessionId": "a1",
            "prompt": [],
            "_meta": {"sh.uniji/prompt": {"delivery": "queue"}},
        }),
    )
    .await
    .expect_err("refused");

    assert_eq!(
        refused.code,
        uniji_protocol::envelope::error_code::INVALID_PARAMS
    );
}
