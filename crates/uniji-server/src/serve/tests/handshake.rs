use super::*;

fn initialize_with(params: &Value) -> Value {
    json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": params})
}

#[tokio::test]
async fn an_acp_version_below_the_one_served_is_refused_and_the_connection_stays_open() {
    let (received, mut lines) = answering();
    feed(&received, &initialize_with(&json!({"protocolVersion": 1}))).await;
    let refused = next_frame(&mut lines).await;
    assert_eq!(
        refused["error"]["code"],
        uniji_protocol::envelope::error_code::UNSUPPORTED_ACP_VERSION,
        "{refused}"
    );
    assert_eq!(
        refused["error"]["data"],
        json!({"requested": 1, "supported": [2]})
    );

    let resume = json!({"jsonrpc": "2.0", "id": 2, "method": "session/resume",
        "params": {"sessionId": "a1"}});
    feed(&received, &resume).await;
    assert_eq!(
        next_frame(&mut lines).await["error"],
        json!(RpcError::initialize_required(method::RESUME)),
        "a refused initialize promotes nothing"
    );

    feed(&received, &initialize_frame(3)).await;
    let greeted = next_frame(&mut lines).await;
    assert_eq!(greeted["result"]["protocolVersion"], 2, "{greeted}");
}

#[tokio::test]
async fn a_server_lists_itself_alone_and_names_itself_on_each_agent() {
    let mut connection = answering();
    let greeted = answer_to(&mut connection, initialize_frame(1)).await;
    let declared = &greeted["result"]["capabilities"]["_meta"];
    assert_eq!(
        declared["sh.uniji/backends"],
        json!([{"id": "stub", "name": "Stub", "kind": "stub", "link": "live"}])
    );
    assert_eq!(declared["sh.uniji/agents"][0]["backend"], "stub");

    let listed = answer_to(
        &mut connection,
        json!({"jsonrpc": "2.0", "id": 2, "method": method::LIST_AGENTS}),
    )
    .await;
    assert_eq!(
        listed["result"]["agents"], declared["sh.uniji/agents"],
        "a list read again names them the same way"
    );
}

fn acp_initialize_frame(id: u64) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "method": "initialize",
        "params": {"protocolVersion": 2, "info": {"name": "acp", "version": "0"}}})
}

async fn answer_to(
    (received, lines): &mut (mpsc::Sender<Vec<u8>>, mpsc::Receiver<Outbound>),
    frame: Value,
) -> Value {
    feed(received, &frame).await;
    let answered = next_frame(lines).await;
    assert_eq!(answered["id"], frame["id"], "{answered}");
    answered
}

#[tokio::test]
async fn a_repeated_initialize_sets_what_the_stream_carries() {
    let (live, _) = broadcast::channel(8);
    let say = |number| publish(&live, number, (on_no_topic(), None));
    let mut peer = answering_with(Arc::new(Stub {
        live: Some(live.clone()),
        ..Stub::default()
    }));
    answer_to(&mut peer, initialize_frame(0)).await;
    say(1);
    assert_eq!(
        next_frame(&mut peer.1).await["method"],
        "server/on_no_topic"
    );

    let repeated = answer_to(&mut peer, acp_initialize_frame(1)).await;
    assert_eq!(repeated["result"]["protocolVersion"], 2, "{repeated}");
    say(2);
    tokio::time::sleep(QUIET).await;
    assert!(
        peer.1.try_recv().is_err(),
        "an ACP client hears no event on no topic"
    );

    let refused = json!({"jsonrpc": "2.0", "id": 2, "method": "initialize",
        "params": {"protocolVersion": 1}});
    let refused = answer_to(&mut peer, refused).await;
    assert!(refused.get("error").is_some(), "{refused}");
    say(3);
    tokio::time::sleep(QUIET).await;
    assert!(
        peer.1.try_recv().is_err(),
        "a refused repeat changes nothing"
    );

    answer_to(&mut peer, initialize_frame(3)).await;
    say(4);
    assert_eq!(
        next_frame(&mut peer.1).await["method"],
        "server/on_no_topic"
    );
}

#[tokio::test]
async fn a_repeated_initialize_reconnects_the_client() {
    let stub = Arc::new(Stub::default());
    let mut peer = answering_with(Arc::clone(&stub));
    answer_to(&mut peer, initialize_frame(0)).await;
    let repeated = answer_to(&mut peer, acp_initialize_frame(1)).await;
    assert!(repeated.get("result").is_some(), "{repeated}");
    assert_eq!(*stub.reconnected_as.lock().expect("unpoisoned"), ["acp"]);
}

#[tokio::test]
async fn a_refused_reconnect_is_the_repeats_reply() {
    let mut peer = answering_with(Arc::new(Stub {
        refuse_reconnect: Some(RpcError::invalid_request("no")),
        ..Stub::default()
    }));
    answer_to(&mut peer, initialize_frame(0)).await;
    let repeated = answer_to(&mut peer, acp_initialize_frame(1)).await;
    assert_eq!(repeated["error"]["code"], -32600, "{repeated}");
}

#[tokio::test]
async fn initialize_is_refused_after_the_first_other_request() {
    let mut peer = answering();
    let early = json!({"jsonrpc": "2.0", "id": 0, "method": "hello"});
    answer_to(&mut peer, early).await;
    answer_to(&mut peer, initialize_frame(1)).await;
    let notification = json!({"jsonrpc": "2.0", "method": "session/cancel",
        "params": {"sessionId": "a1"}});
    feed(&peer.0, &notification).await;
    let repeated = answer_to(&mut peer, initialize_frame(2)).await;
    assert!(repeated.get("result").is_some(), "{repeated}");

    let other = json!({"jsonrpc": "2.0", "id": 3, "method": "hello"});
    answer_to(&mut peer, other).await;

    let late = answer_to(&mut peer, initialize_frame(4)).await;
    assert_eq!(late["error"], json!(RpcError::already_initialized()));
}

#[tokio::test]
async fn a_prompt_closes_the_window_a_repeat_has() {
    let mut server = Scripted::new();
    let mut peer = server.connect().await;
    peer.prompt(1, "a1", Value::Null).await;
    server.asked().await;
    peer.send(initialize_frame(2)).await;

    let refused = next_frame(&mut peer.lines).await;
    assert_eq!(refused["error"], json!(RpcError::already_initialized()));
}

#[tokio::test]
async fn an_acp_version_above_the_one_served_is_answered_with_it() {
    for params in [
        json!({"protocolVersion": 3, "info": {"name": "next", "version": "0"}}),
        json!({"protocolVersion": 65535, "info": 4, "capabilities": [], "_meta": 5}),
    ] {
        let (received, mut lines) = answering();
        feed(&received, &initialize_with(&params)).await;
        let greeted = next_frame(&mut lines).await;
        assert_eq!(greeted["result"]["protocolVersion"], 2, "{greeted}");
    }
}

#[tokio::test]
async fn a_malformed_acp_version_is_invalid_params() {
    let (received, mut lines) = answering();
    let info = json!({"name": "acp", "version": "0"});
    for params in [
        json!({"info": info}),
        json!({"protocolVersion": "2", "info": info}),
        json!({"protocolVersion": 65536, "info": info}),
    ] {
        feed(&received, &initialize_with(&params)).await;
        let refused = next_frame(&mut lines).await;
        assert_eq!(
            refused["error"]["code"],
            uniji_protocol::envelope::error_code::INVALID_PARAMS,
            "{refused}"
        );
    }
}

fn assert_refuses_a_batch(answer: &Value) {
    assert_eq!(answer["id"], Value::Null, "{answer}");
    assert!(answer.get("id").is_some(), "{answer}");
    assert_eq!(
        answer["error"]["code"],
        uniji_protocol::envelope::error_code::INVALID_REQUEST,
        "{answer}"
    );
    assert!(answer["error"].get("data").is_none(), "{answer}");
}

#[tokio::test]
async fn a_batch_is_refused_once_and_the_connection_stays() {
    let (received, mut lines) = answering();
    let resume = json!({"jsonrpc": "2.0", "id": 7, "method": "session/resume",
        "params": {"sessionId": "a1"}});

    for batch in [json!([]), json!([initialize_frame(0)])] {
        feed(&received, &batch).await;
        assert_refuses_a_batch(&next_frame(&mut lines).await);
    }
    feed(&received, &resume).await;
    let unpromoted = next_frame(&mut lines).await;
    assert_eq!(
        unpromoted["error"],
        json!(RpcError::initialize_required(method::RESUME)),
        "an initialize in a batch promotes nothing: {unpromoted}"
    );

    feed(&received, &initialize_frame(1)).await;
    assert_eq!(next_frame(&mut lines).await["id"], 1);
    for batch in [
        json!([resume, resume]),
        json!([resume]),
        json!([{"jsonrpc": "2.0", "method": "x/ignored"}]),
        json!([1]),
        json!([]),
    ] {
        feed(&received, &batch).await;
        assert_refuses_a_batch(&next_frame(&mut lines).await);
    }
    feed(&received, &resume).await;
    assert_hears_the_current_state(&mut lines).await;
    let served = next_frame(&mut lines).await;
    assert_eq!(served["id"], 7, "{served}");
    assert!(served.get("result").is_some(), "{served}");
}

#[tokio::test]
async fn a_null_id_is_refused_and_the_next_request_is_served() {
    let (received, mut lines) = answering();
    for frame in [
        initialize_frame(0),
        json!({"jsonrpc": "2.0", "id": null, "method": "session/resume",
            "params": {"sessionId": "a1"}}),
        json!({"jsonrpc": "2.0", "id": 1, "method": "session/resume",
            "params": {"sessionId": "a1"}}),
    ] {
        feed(&received, &frame).await;
    }
    assert_eq!(next_frame(&mut lines).await["id"], 0);
    let refused = next_frame(&mut lines).await;
    assert_eq!(refused.get("id"), Some(&Value::Null), "{refused}");
    assert_eq!(refused["error"]["code"], -32600, "{refused}");
    assert_hears_the_current_state(&mut lines).await;
    let served = next_frame(&mut lines).await;
    assert_eq!(served["id"], 1, "{served}");
    assert!(served.get("result").is_some(), "{served}");
}

#[tokio::test]
async fn a_batch_behind_an_unanswered_request_is_refused_without_waiting_on_it() {
    let stub = Arc::new(Stub::default());
    let (received, mut lines) = answering_with(Arc::clone(&stub));
    greeted(&received, &mut lines, &["a1"]).await;
    for frame in [
        json!({"jsonrpc": "2.0", "id": 1, "method": "session/prompt",
            "params": {"sessionId": "a1", "prompt": []}}),
        json!([{"jsonrpc": "2.0", "id": 2, "method": "session/resume",
            "params": {"sessionId": "a1"}}]),
    ] {
        feed(&received, &frame).await;
    }
    assert_refuses_a_batch(&next_frame(&mut lines).await);
    while stub.lock.try_lock().is_ok() {
        tokio::task::yield_now().await;
    }
    stub.gate.notify_one();
    assert_eq!(next_frame(&mut lines).await["id"], 1);
    assert_eq!(stub.resumed.load(Ordering::SeqCst), 1, "the set-up's alone");
}
