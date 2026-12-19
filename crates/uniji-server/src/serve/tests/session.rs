use super::*;

fn served(
    stub: Arc<Stub>,
    origin: Origin,
    ended: impl Future<Output = ()> + Send + 'static,
    initialize_within: Option<Duration>,
) -> (
    tokio::task::JoinHandle<()>,
    tokio::io::Lines<tokio::io::BufReader<tokio::io::ReadHalf<tokio::io::DuplexStream>>>,
    tokio::io::WriteHalf<tokio::io::DuplexStream>,
) {
    use tokio::io::AsyncBufReadExt as _;

    let (client, server) = tokio::io::duplex(64 * 1024);
    let (server_read, server_write) = tokio::io::split(server);
    let lifetime = Lifetime {
        ended,
        initialize_within,
    };
    let task = tokio::spawn(session_until(
        crate::transport::ByteLines::new(server_read),
        crate::transport::ByteSink(server_write),
        stub,
        origin,
        lifetime,
    ));
    let (client_read, client_write) = tokio::io::split(client);
    (
        task,
        tokio::io::BufReader::new(client_read).lines(),
        client_write,
    )
}

#[tokio::test]
async fn a_notification_sent_before_the_peer_hangs_up_is_still_served() {
    let stub = Arc::new(Stub::default());
    let (task, mut lines, mut write) = served(
        Arc::clone(&stub),
        Origin::default(),
        std::future::pending(),
        None,
    );
    let replied = async |lines: &mut tokio::io::Lines<_>, id: u64| loop {
        let line = lines.next_line().await.expect("reads").expect("answered");
        let frame: Value = serde_json::from_str(&line).expect("json");
        if frame["id"] == id {
            break;
        }
    };
    write_frame(&mut write, initialize_frame(0)).await;
    replied(&mut lines, 0).await;
    write_frame(
        &mut write,
        json!({"jsonrpc": "2.0", "id": 1, "method": method::RESUME,
            "params": {"sessionId": "a1"}}),
    )
    .await;
    replied(&mut lines, 1).await;

    let held = stub.lock.lock().await;
    write_frame(
        &mut write,
        json!({"jsonrpc": "2.0", "method": "session/cancel", "params": {"sessionId": "a1"}}),
    )
    .await;
    write.shutdown().await.expect("hangs up");
    tokio::time::sleep(QUIET).await;
    drop(held);
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("the session ends")
        .expect("joined");
    assert_eq!(stub.cancelled.load(Ordering::SeqCst), 1);
}

async fn write_frame(write: &mut tokio::io::WriteHalf<tokio::io::DuplexStream>, frame: Value) {
    let mut line = frame.to_string();
    line.push('\n');
    write.write_all(line.as_bytes()).await.expect("writes");
}

async fn closes_within(
    lines: &mut tokio::io::Lines<
        tokio::io::BufReader<tokio::io::ReadHalf<tokio::io::DuplexStream>>,
    >,
    within: Duration,
) -> bool {
    tokio::time::timeout(within, async {
        while let Ok(Some(_)) = lines.next_line().await {}
    })
    .await
    .is_ok()
}

#[tokio::test]
async fn ended_closes_the_connection() {
    let (end, ended) = oneshot::channel::<()>();
    let ended = async move {
        let _ = ended.await;
    };
    let (_task, mut lines, mut write) =
        served(Arc::new(Stub::default()), Origin::default(), ended, None);
    write_frame(&mut write, initialize_frame(0)).await;
    let answered = lines.next_line().await.expect("reads").expect("answered");
    assert!(answered.contains("\"id\":0"), "{answered}");

    end.send(()).expect("the session is up");

    assert!(closes_within(&mut lines, Duration::from_secs(1)).await);
}

#[tokio::test]
async fn an_unanswered_connection_closes_at_its_initialize_deadline() {
    let (_task, mut lines, _write) = served(
        Arc::new(Stub::default()),
        Origin::default(),
        std::future::pending(),
        Some(Duration::from_millis(50)),
    );

    assert!(closes_within(&mut lines, Duration::from_secs(1)).await);
}

#[tokio::test]
async fn an_initialized_connection_outlives_its_initialize_deadline() {
    let (_task, mut lines, mut write) = served(
        Arc::new(Stub::default()),
        Origin::default(),
        std::future::pending(),
        Some(Duration::from_millis(50)),
    );
    tokio::time::sleep(Duration::from_millis(10)).await;
    write_frame(&mut write, initialize_frame(0)).await;
    lines.next_line().await.expect("reads").expect("answered");

    assert!(!closes_within(&mut lines, Duration::from_millis(200)).await);
}

#[tokio::test]
async fn connected_refusal_is_the_initialize_reply() {
    let stub = Arc::new(Stub {
        refuse_connect: Some(RpcError::invalid_request("no")),
        ..Stub::default()
    });
    let (_task, mut lines, mut write) =
        served(stub, Origin::default(), std::future::pending(), None);
    write_frame(&mut write, initialize_frame(0)).await;

    let line = lines.next_line().await.expect("reads").expect("answered");
    let frame: Value = serde_json::from_str(&line).expect("json");
    assert_eq!(frame["id"], 0);
    assert_eq!(frame["error"]["code"], -32600);
    assert_eq!(frame["error"]["message"], "no");
}

#[tokio::test]
async fn connected_sees_the_origin_and_initialize() {
    let stub = Arc::new(Stub::default());
    let phone: DeviceId = serde_json::from_value(json!("phone")).expect("an id");
    let origin = Origin {
        device: Some(phone.clone()),
    };
    let (_task, mut lines, mut write) =
        served(Arc::clone(&stub), origin, std::future::pending(), None);
    write_frame(&mut write, initialize_frame(0)).await;
    lines.next_line().await.expect("reads").expect("answered");

    let seen = stub.connected_with.lock().expect("unpoisoned").clone();
    assert_eq!(seen, Some((Some(phone), "test".to_owned())));
}

fn talking(
    write_within: Option<Duration>,
    depth: usize,
) -> (Arc<Stub>, broadcast::Sender<Numbered>) {
    let (live, _) = broadcast::channel(depth);
    let stub = Arc::new(Stub {
        live: Some(live.clone()),
        write_within,
        ..Stub::default()
    });
    (stub, live)
}

fn say(live: &broadcast::Sender<Numbered>, number: u64) {
    let _ = live.send(Numbered {
        number,
        emitted: (on_no_topic(), None),
        via: None,
    });
}

/// Over a pipe small enough that a peer which stops reading fills it after a few lines.
fn served_narrow(
    stub: Arc<Stub>,
) -> (
    tokio::task::JoinHandle<()>,
    tokio::io::Lines<tokio::io::BufReader<tokio::io::ReadHalf<tokio::io::DuplexStream>>>,
    tokio::io::WriteHalf<tokio::io::DuplexStream>,
) {
    use tokio::io::AsyncBufReadExt as _;

    let (client, server) = tokio::io::duplex(1024);
    let (server_read, server_write) = tokio::io::split(server);
    let task = tokio::spawn(session(
        crate::transport::ByteLines::new(server_read),
        crate::transport::ByteSink(server_write),
        stub,
    ));
    let (client_read, client_write) = tokio::io::split(client);
    (
        task,
        tokio::io::BufReader::new(client_read).lines(),
        client_write,
    )
}

#[tokio::test]
async fn a_bounded_client_that_stops_reading_is_dropped() {
    let (stub, live) = talking(Some(Duration::from_millis(150)), 64);
    let (task, mut lines, mut write) = served_narrow(stub);
    write_frame(&mut write, initialize_frame(0)).await;
    lines.next_line().await.expect("reads").expect("answered");

    for number in 1..=32 {
        say(&live, number);
    }

    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("the connection ends")
        .expect("the session did not panic");
}

#[tokio::test]
async fn an_unbounded_client_that_stops_reading_is_kept() {
    let (stub, live) = talking(None, 64);
    let (task, mut lines, mut write) = served_narrow(stub);
    write_frame(&mut write, initialize_frame(0)).await;
    lines.next_line().await.expect("reads").expect("answered");

    for number in 1..=32 {
        say(&live, number);
    }

    tokio::time::sleep(Duration::from_millis(600)).await;
    assert!(
        !task.is_finished(),
        "a client is written to without a bound"
    );
}

#[tokio::test]
async fn a_client_past_the_backlog_is_dropped() {
    let (stub, live) = talking(None, 16);
    let (task, mut lines, mut write) = served_narrow(stub);
    write_frame(&mut write, initialize_frame(0)).await;
    lines.next_line().await.expect("reads").expect("answered");

    let sent = 2_000;
    for number in 1..=sent {
        say(&live, number);
    }

    let mut received = 0;
    while tokio::time::timeout(Duration::from_secs(5), lines.next_line())
        .await
        .expect("the connection ends rather than idling past what it lost")
        .expect("reads")
        .is_some()
    {
        received += 1;
    }
    assert!(received < sent, "{received} of {sent} arrived");
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("the connection ends")
        .expect("the session did not panic");
}

fn refusing(refuses: Vec<&'static str>) -> Arc<Stub> {
    Arc::new(Stub {
        refuses,
        ..Stub::default()
    })
}

#[tokio::test]
async fn an_admission_refusal_is_the_reply_and_the_backend_is_not_asked() {
    let stub = refusing(vec![method::ARCHIVE]);
    let (received, mut lines) = answering_with(Arc::clone(&stub));
    greeted(&received, &mut lines, &[]).await;
    let archive = json!({"jsonrpc": "2.0", "id": 1, "method": method::ARCHIVE,
        "params": {"sessionId": "a1"}});
    received
        .send(archive.to_string().into_bytes())
        .await
        .expect("answering");

    let frame = next_frame(&mut lines).await;
    assert_eq!(frame["id"], 1);
    assert_eq!(
        frame["error"]["code"],
        RpcError::method_not_found(method::ARCHIVE).code
    );
    assert_eq!(stub.archived.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn admission_gates_subscribe() {
    let stub = Arc::new(Stub {
        refuses: vec![method::SUBSCRIBE],
        usage: Some(std::sync::Mutex::default()),
        ..Stub::default()
    });
    let (received, mut lines) = answering_with(stub);
    greeted(&received, &mut lines, &[]).await;
    let subscribe = json!({"jsonrpc": "2.0", "id": 1, "method": method::SUBSCRIBE,
        "params": {"topic": "accounts"}});
    received
        .send(subscribe.to_string().into_bytes())
        .await
        .expect("answering");

    let frame = next_frame(&mut lines).await;
    assert_eq!(
        frame["error"]["message"],
        RpcError::method_not_found(method::SUBSCRIBE).message
    );
}

#[tokio::test]
async fn a_presence_the_backend_does_not_admit_is_not_reported() {
    let stub = refusing(vec![uniji_protocol::notification::CLIENT_PRESENCE]);
    let (received, mut lines) = answering_with(Arc::clone(&stub));
    greeted(&received, &mut lines, &[]).await;
    let presence = json!({"jsonrpc": "2.0",
        "method": uniji_protocol::notification::CLIENT_PRESENCE,
        "params": {"visible": true, "sinceActivity": 0}});
    received
        .send(presence.to_string().into_bytes())
        .await
        .expect("answering");
    resume_a1(&received, &mut lines).await;

    assert_eq!(stub.presences.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn an_admitted_presence_is_reported() {
    let stub = Arc::new(Stub::default());
    let (received, mut lines) = answering_with(Arc::clone(&stub));
    greeted(&received, &mut lines, &[]).await;
    let presence = json!({"jsonrpc": "2.0",
        "method": uniji_protocol::notification::CLIENT_PRESENCE,
        "params": {"visible": true, "sinceActivity": 0}});
    received
        .send(presence.to_string().into_bytes())
        .await
        .expect("answering");
    resume_a1(&received, &mut lines).await;

    assert_eq!(stub.presences.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_connection_that_may_not_answer_a_permission_is_asked_none() {
    let (live, _) = broadcast::channel(8);
    let stub = Arc::new(Stub {
        live: Some(live.clone()),
        refuses: vec![method::PERMISSION_RESPOND],
        ..Stub::default()
    });
    let (received, mut lines) = answering_with(stub);
    greeted(&received, &mut lines, &["a1"]).await;
    let raised = Event::from_notification(
        uniji_protocol::notification::PERMISSION_REQUESTED,
        json!({"sessionId": "a1", "permissionId": "p1", "title": "Write",
            "options": [{"optionId": "a", "name": "Allow", "kind": "allow_once"}]}),
    )
    .expect("known")
    .expect("a permission");
    let _ = live.send(Numbered {
        number: 1,
        emitted: (raised, None),
        via: None,
    });

    let frames = quiet_frames(&mut lines).await;
    assert!(
        frames
            .iter()
            .all(|frame| frame["method"] != "session/request_permission"),
        "{frames:?}"
    );
}

#[tokio::test]
async fn a_notice_reaches_its_connection_and_is_acknowledged() {
    let (notify, notices) = mpsc::unbounded_channel();
    let stub = Arc::new(Stub {
        notices: std::sync::Mutex::new(Some(notices)),
        ..Stub::default()
    });
    let (received, mut lines) = answering_with(stub);
    greeted(&received, &mut lines, &[]).await;
    let (taken, queued) = oneshot::channel();
    notify
        .send(Notice {
            envelope: Envelope::notification("test/notice", json!({"n": 1})),
            taken: Some(taken),
        })
        .expect("the connection holds it");

    let frame = next_frame(&mut lines).await;
    assert_eq!(frame["method"], "test/notice");
    tokio::time::timeout(Duration::from_secs(1), queued)
        .await
        .expect("acknowledged in time")
        .expect("acknowledged");
}

#[tokio::test]
async fn after_reply_waits_for_the_reply_to_be_written() {
    let stub = Arc::new(Stub::default());
    let (received, mut lines) = answering_with(Arc::clone(&stub));
    greeted(&received, &mut lines, &[]).await;
    let ask = json!({"jsonrpc": "2.0", "id": 1, "method": "test/after"});
    received
        .send(ask.to_string().into_bytes())
        .await
        .expect("answering");

    assert_eq!(next_frame(&mut lines).await["id"], 1);
    let Some(Outbound::Flushed(written)) = lines.recv().await else {
        panic!("the reply is not followed by a flush");
    };
    tokio::time::sleep(QUIET).await;
    assert_eq!(stub.after_replies.load(Ordering::SeqCst), 0);
    written.send(()).expect("waiting on the write");
    tokio::time::timeout(Duration::from_secs(1), async {
        while stub.after_replies.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("run once the reply is written");
}

#[tokio::test]
async fn after_reply_runs_when_the_reply_could_not_be_written() {
    let stub = Arc::new(Stub::default());
    let (received, mut lines) = answering_with(Arc::clone(&stub));
    greeted(&received, &mut lines, &[]).await;
    let ask = json!({"jsonrpc": "2.0", "id": 1, "method": "test/after"});
    received
        .send(ask.to_string().into_bytes())
        .await
        .expect("answering");

    assert_eq!(next_frame(&mut lines).await["id"], 1);
    let Some(Outbound::Flushed(written)) = lines.recv().await else {
        panic!("the reply is not followed by a flush");
    };
    drop(written);
    tokio::time::timeout(Duration::from_secs(1), async {
        while stub.after_replies.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the after-reply work ran");
}

async fn rest(
    lines: &mut tokio::io::Lines<
        tokio::io::BufReader<tokio::io::ReadHalf<tokio::io::DuplexStream>>,
    >,
) -> Vec<Value> {
    tokio::time::timeout(Duration::from_secs(1), async {
        let mut rest = Vec::new();
        while let Some(line) = lines.next_line().await.expect("reads") {
            rest.push(serde_json::from_str(&line).expect("json"));
        }
        rest
    })
    .await
    .expect("closed in time")
}

#[tokio::test]
async fn a_stopping_backend_says_so_last_then_closes() {
    let (stub, live) = talking(None, 64);
    let (_task, mut lines, mut write) = served(
        Arc::clone(&stub),
        Origin::default(),
        std::future::pending(),
        None,
    );
    write_frame(&mut write, initialize_frame(0)).await;
    lines.next_line().await.expect("reads").expect("answered");
    say(&live, 1);

    stub.stop.notify_one();
    tokio::time::sleep(Duration::from_millis(20)).await;
    say(&live, 2);

    let rest = rest(&mut lines).await;
    let last = rest.last().expect("told");
    assert_eq!(
        last["method"],
        uniji_protocol::notification::SERVER_STOPPING,
        "{rest:?}"
    );
    assert_eq!(
        rest.iter()
            .filter(|frame| frame["method"] == uniji_protocol::notification::SERVER_STOPPING)
            .count(),
        1
    );
}

#[tokio::test]
async fn a_stopping_backend_takes_no_request_sent_after_it_stops() {
    let (stub, _live) = talking(None, 64);
    let (_task, mut lines, mut write) = served(
        Arc::clone(&stub),
        Origin::default(),
        std::future::pending(),
        None,
    );
    write_frame(&mut write, initialize_frame(0)).await;
    lines.next_line().await.expect("reads").expect("answered");

    stub.stop.notify_one();
    tokio::time::sleep(Duration::from_millis(20)).await;
    write_frame(
        &mut write,
        json!({"jsonrpc": "2.0", "id": 1, "method": method::NEW_SESSION, "params": {"cwd": "/", "mcpServers": []}}),
    )
    .await;

    let rest = rest(&mut lines).await;
    assert!(rest.iter().all(|frame| frame["id"] != 1), "{rest:?}");
    assert_eq!(stub.created.load(Ordering::SeqCst), 0);
}
#[tokio::test]
async fn a_stopping_backend_tells_an_acp_client_nothing() {
    let stub = Arc::new(Stub::default());
    let (_task, mut lines, mut write) = served(
        Arc::clone(&stub),
        Origin::default(),
        std::future::pending(),
        None,
    );
    let bare = json!({"protocolVersion": 2, "info": {"name": "zed", "version": "0.0.0"}});
    write_frame(
        &mut write,
        json!({"jsonrpc": "2.0", "id": 0, "method": "initialize", "params": bare}),
    )
    .await;
    lines.next_line().await.expect("reads").expect("answered");

    stub.stop.notify_one();

    assert_eq!(rest(&mut lines).await, Vec::<Value>::new());
}

#[tokio::test]
async fn a_stopping_backend_tells_an_ungreeted_connection_nothing() {
    let stub = Arc::new(Stub::default());
    let (_task, mut lines, mut write) = served(
        Arc::clone(&stub),
        Origin::default(),
        std::future::pending(),
        None,
    );
    let early = json!({"jsonrpc": "2.0", "id": 1, "method": method::LIST_SESSIONS});
    write_frame(&mut write, early).await;
    lines.next_line().await.expect("reads").expect("refused");

    stub.stop.notify_one();

    assert_eq!(rest(&mut lines).await, Vec::<Value>::new());
}

#[tokio::test]
async fn a_client_declaring_suggestions_in_its_initialize_hears_them() {
    let (stub, live) = talking(None, 8);
    let (received, mut lines) = answering_with(stub);
    greeted(&received, &mut lines, &["a1"]).await;
    let suggested = Event::SessionPromptSuggestionsUpdate(
        uniji_protocol::prompt::SessionPromptSuggestionsUpdateNotification {
            session_id: "a1".into(),
            suggestions: Vec::new(),
        },
    );
    let _ = live.send(Numbered {
        number: 1,
        emitted: (suggested, None),
        via: None,
    });

    let frames = quiet_frames(&mut lines).await;
    assert!(
        frames
            .iter()
            .any(|frame| frame["params"]["update"]["sessionUpdate"] == "prompt_suggestions_update"),
        "{frames:?}"
    );
}

#[tokio::test]
async fn a_topic_the_backend_serves_is_subscribed_from_its_seq() {
    let (live, _) = broadcast::channel(8);
    let stub = Arc::new(Stub {
        live: Some(live.clone()),
        topics: vec![Topic::Sessions],
        ..Stub::default()
    });
    let (received, mut lines) = answering_with(stub);
    greeted(&received, &mut lines, &[]).await;
    let subscribe = json!({"jsonrpc": "2.0", "id": 1, "method": method::SUBSCRIBE,
        "params": {"topic": "sessions"}});
    received
        .send(subscribe.to_string().into_bytes())
        .await
        .expect("answering");
    assert_eq!(
        next_frame(&mut lines).await["result"],
        json!({"topic": "sessions", "seq": 5})
    );

    for (number, seq) in [(1, 5), (2, 6)] {
        let _ = live.send(Numbered {
            number,
            emitted: (row("idle"), Some(seq)),
            via: None,
        });
    }

    let frames = quiet_frames(&mut lines).await;
    let seqs: Vec<&Value> = frames
        .iter()
        .map(|frame| &frame["params"]["_meta"]["sh.uniji/seq"]["seq"])
        .collect();
    assert_eq!(seqs, [&json!(6)], "{frames:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_event_published_as_a_topics_seq_is_read_reaches_the_subscriber() {
    let (live, _) = broadcast::channel(8);
    let stub = Arc::new(Stub {
        live: Some(live.clone()),
        topics: vec![Topic::Sessions],
        published_as_its_seq_is_read: Some(Numbered {
            number: 1,
            emitted: (row("idle"), Some(6)),
            via: None,
        }),
        ..Stub::default()
    });
    let (received, mut lines) = answering_with(stub);
    let bare = json!({"protocolVersion": 2, "info": {"name": "zed", "version": "0.0.0"}});
    let initialize = json!({"jsonrpc": "2.0", "id": 0, "method": "initialize", "params": bare});
    received
        .send(initialize.to_string().into_bytes())
        .await
        .expect("answering");
    assert_eq!(next_frame(&mut lines).await["id"], 0);
    let subscribe = json!({"jsonrpc": "2.0", "id": 1, "method": method::SUBSCRIBE,
        "params": {"topic": "sessions"}});
    received
        .send(subscribe.to_string().into_bytes())
        .await
        .expect("answering");

    let frames = quiet_frames(&mut lines).await;
    let seqs: Vec<&Value> = frames
        .iter()
        .map(|frame| &frame["params"]["_meta"]["sh.uniji/seq"]["seq"])
        .collect();
    assert_eq!(seqs, [&Value::Null, &json!(6)], "{frames:?}");
}

#[tokio::test]
async fn a_session_topic_is_refused_with_the_reason() {
    let stub = Arc::new(Stub {
        topics: vec![Topic::Sessions],
        ..Stub::default()
    });
    let (received, mut lines) = answering_with(stub);
    greeted(&received, &mut lines, &[]).await;
    let subscribe = json!({"jsonrpc": "2.0", "id": 1, "method": method::SUBSCRIBE,
        "params": {"topic": "session:a1"}});
    received
        .send(subscribe.to_string().into_bytes())
        .await
        .expect("answering");

    let frame = next_frame(&mut lines).await;
    let message = frame["error"]["message"].as_str().expect("refused");
    assert!(
        message.contains("a session's events follow its activity on the connection"),
        "{message}"
    );
}

#[tokio::test]
async fn initialize_declares_the_backends_topics_and_accounts_role() {
    let stub = Stub {
        topics: vec![Topic::Sessions],
        usage: Some(std::sync::Mutex::default()),
        accounts_role: Some(AccountsCapability::usage()),
        ..Stub::default()
    };
    let initialize = serde_json::to_value(InitializeRequest::uniji_client(Implementation::new(
        "test", "0.0.0",
    )))
    .expect("serialises");

    let greeting = handshake(&stub, initialize).await.expect("greeted");

    let meta = &greeting["capabilities"]["_meta"];
    assert_eq!(
        meta[key::SUBSCRIPTIONS],
        json!({"topics": ["sessions", "accounts"]})
    );
    assert_eq!(meta[key::ACCOUNTS], json!(AccountsCapability::usage()));
}

#[tokio::test]
async fn admission_is_asked_before_a_session_is_found_inactive() {
    let stub = refusing(vec![method::TOOL_CALL_CANCEL]);
    let (received, mut lines) = answering_with(stub);
    greeted(&received, &mut lines, &[]).await;
    let cancel = json!({"jsonrpc": "2.0", "id": 1, "method": method::TOOL_CALL_CANCEL,
        "params": {"sessionId": "a9", "toolCallId": "c"}});
    received
        .send(cancel.to_string().into_bytes())
        .await
        .expect("answering");

    let frame = next_frame(&mut lines).await;
    assert_eq!(
        frame["error"]["code"],
        RpcError::method_not_found(method::TOOL_CALL_CANCEL).code
    );
}

#[tokio::test]
async fn the_default_close_is_answered_whatever_the_cancel_says() {
    let stub = Stub::default();
    for session_id in ["a1", "idle", "nope", "down"] {
        let closed = dispatch(&stub, &(), method::CLOSE, json!({"sessionId": session_id})).await;
        assert_eq!(closed.ok(), Some(json!({})), "{session_id}");
    }
    assert_eq!(stub.cancelled.load(Ordering::SeqCst), 4);
}

struct BrokenSink;

impl crate::transport::LineSink for BrokenSink {
    async fn write_line(&mut self, _: String) -> anyhow::Result<()> {
        panic!("the sink broke");
    }

    fn close(&mut self) -> impl Future<Output = anyhow::Result<()>> + Send {
        std::future::ready(Ok(()))
    }
}

#[tokio::test]
async fn a_connection_whose_writer_stopped_is_closed_while_its_peer_still_sends() {
    let (client, server) = tokio::io::duplex(64 * 1024);
    let (server_read, _) = tokio::io::split(server);
    let task = tokio::spawn(session(
        crate::transport::ByteLines::new(server_read),
        BrokenSink,
        Arc::new(Stub::default()),
    ));
    let (_client_read, mut client_write) = tokio::io::split(client);

    write_frame(&mut client_write, initialize_frame(0)).await;

    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("the connection ends")
        .expect("the session did not panic");
}
