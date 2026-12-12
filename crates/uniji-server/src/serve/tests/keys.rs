use super::*;

#[tokio::test]
async fn a_retry_of_an_inserted_prompt_answers_its_first_message_id() {
    let mut server = Scripted::new();
    let mut peer = server.connect().await;
    peer.prompt(1, "a1", json!("k")).await;
    server.asked().await;
    server.answer("m1");
    assert_eq!(peer.next().await["result"], json!({"messageId": "m1"}));

    let mut other = server.connect().await;
    other.prompt(1, "a1", json!("k")).await;

    assert_eq!(other.next().await["result"], json!({"messageId": "m1"}));
    server.asked_no_more().await;
}

#[tokio::test]
async fn a_retry_of_a_queued_prompt_is_answered_with_it_and_holds_no_request_up() {
    let mut server = Scripted::new();
    let mut first = server.connect().await;
    let mut second = server.connect().await;
    first.prompt(1, "a1", json!("k")).await;
    server.asked().await;
    second.prompt(1, "a1", json!("k")).await;
    second
        .send(
            json!({"jsonrpc": "2.0", "id": 2, "method": "session/resume",
            "params": {"sessionId": "a1"}}),
        )
        .await;
    assert_hears_the_current_state(&mut second.lines).await;
    assert_eq!(second.next().await["id"], 2);

    server.answer("m1");

    assert_eq!(first.next().await["result"], json!({"messageId": "m1"}));
    assert_eq!(second.next().await["result"], json!({"messageId": "m1"}));
    server.asked_no_more().await;
}

#[tokio::test]
async fn a_key_whose_prompt_failed_is_used_again() {
    let mut server = Scripted::new();
    let mut peer = server.connect().await;
    peer.prompt(1, "a1", json!("k")).await;
    server.asked().await;
    server
        .answers
        .send(Err(RpcError::unreachable("gone")))
        .expect("the stub is there");
    assert_eq!(peer.next().await["error"]["message"], "gone");

    peer.prompt(2, "a1", json!("k")).await;
    server.asked().await;
    server.answer("m2");

    assert_eq!(peer.next().await["result"], json!({"messageId": "m2"}));
}

#[tokio::test]
async fn a_key_names_a_prompt_in_its_own_session_only() {
    let mut server = Scripted::new();
    let mut peer = server.connect().await;
    for (id, session_id, message_id) in [(1, "a1", "m1"), (2, "a2", "m2")] {
        peer.prompt(id, session_id, json!("k")).await;
        assert_eq!(&*server.asked().await.session_id.0, session_id);
        server.answer(message_id);
        assert_eq!(
            peer.next().await["result"],
            json!({"messageId": message_id})
        );
    }
}

#[tokio::test]
async fn a_steers_key_counts() {
    let mut server = Scripted::new();
    let mut peer = server.connect().await;
    for id in [1, 2] {
        peer.send(
            json!({"jsonrpc": "2.0", "id": id, "method": "session/prompt", "params": {
                "sessionId": "a1",
                "prompt": [{"type": "text", "text": "go"}],
                "idempotencyKey": "k",
                "_meta": {"sh.uniji/prompt": {"delivery": "steer"}},
            }}),
        )
        .await;
        if id == 1 {
            server.asked().await;
            server.answer("m1");
        }
        assert_eq!(peer.next().await["result"], json!({"messageId": "m1"}));
    }
    server.asked_no_more().await;
}

#[tokio::test]
async fn a_retry_is_answered_before_its_delivery_is_checked() {
    let mut server = Scripted::new();
    let mut peer = server.connect().await;
    let sent = |id: u64, delivery: &str| {
        json!({"jsonrpc": "2.0", "id": id, "method": "session/prompt", "params": {
            "sessionId": "a1",
            "prompt": [{"type": "text", "text": "go"}],
            "idempotencyKey": "k",
            "_meta": {"sh.uniji/prompt": {"delivery": delivery}},
        }})
    };
    peer.send(sent(1, "teleport")).await;
    let refused = peer.next().await;
    assert_eq!(refused["error"]["code"], -32602, "{refused}");
    peer.send(sent(2, "steer")).await;
    server.asked().await;
    server.answer("m1");
    assert_eq!(peer.next().await["result"], json!({"messageId": "m1"}));

    peer.send(sent(3, "teleport")).await;

    assert_eq!(peer.next().await["result"], json!({"messageId": "m1"}));
    server.asked_no_more().await;
}

#[tokio::test]
async fn a_malformed_key_is_refused_before_the_backend_and_a_null_one_is_none() {
    let mut server = Scripted::new();
    let mut peer = server.connect().await;
    for malformed in [json!(""), json!("k".repeat(256)), json!(7), json!({})] {
        peer.prompt(1, "a1", malformed).await;
        let refused = peer.next().await;
        assert_eq!(refused["error"]["code"], -32602, "{refused}");
    }
    server.asked_no_more().await;
    for id in [2, 3] {
        peer.prompt(id, "a1", Value::Null).await;
        server.asked().await;
        server.answer(&format!("m{id}"));
        assert_eq!(
            peer.next().await["result"],
            json!({"messageId": format!("m{id}")})
        );
    }
}

#[tokio::test]
async fn withdrawing_a_keyed_prompt_answers_every_request_for_it() {
    let mut server = Scripted::new();
    let mut first = server.connect().await;
    let mut second = server.connect().await;
    first.prompt(1, "a1", json!("k")).await;
    server.asked().await;
    second.prompt(7, "a1", json!("k")).await;

    second
        .send(json!({"jsonrpc": "2.0", "method": "$/cancel_request",
            "params": {"requestId": 7}}))
        .await;

    for (peer, id) in [(&mut first, 1), (&mut second, 7)] {
        let withdrawn = peer.next().await;
        assert_eq!(withdrawn["id"], id, "{withdrawn}");
        assert_eq!(withdrawn["error"]["code"], -32800, "{withdrawn}");
    }
    first.prompt(2, "a1", json!("k")).await;
    server.asked().await;
}

#[tokio::test]
async fn a_prompt_whose_client_hung_up_answers_its_retry() {
    let mut server = Scripted::new();
    let lost = server.connect().await;
    lost.prompt(1, "a1", json!("k")).await;
    server.asked().await;
    drop(lost);
    tokio::time::sleep(QUIET).await;
    let mut peer = server.connect().await;
    peer.prompt(1, "a1", json!("k")).await;

    server.answer("m1");

    assert_eq!(peer.next().await["result"], json!({"messageId": "m1"}));
    server.asked_no_more().await;
}

#[tokio::test]
async fn a_retry_after_its_session_was_deleted_is_a_new_prompt() {
    let mut server = Scripted::new();
    let mut peer = server.connect().await;
    let mut other = server.connect().await;
    peer.prompt(1, "a1", json!("k")).await;
    server.asked().await;
    server.answer("m1");
    assert_eq!(peer.next().await["result"], json!({"messageId": "m1"}));
    peer.send(
        json!({"jsonrpc": "2.0", "id": 2, "method": "session/delete",
                     "params": {"sessionId": "a1"}}),
    )
    .await;
    assert_eq!(peer.next().await["result"], json!({}));

    other.prompt(3, "a1", json!("k")).await;

    server.asked().await;
    server.answer("m2");
    assert_eq!(other.next().await["result"], json!({"messageId": "m2"}));
}
