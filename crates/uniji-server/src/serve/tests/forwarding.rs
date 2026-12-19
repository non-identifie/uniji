use super::*;

#[tokio::test]
async fn an_event_published_after_a_snapshot_is_read_follows_its_reply() {
    for (name, params) in [
        (method::OPEN_SESSION, json!({"sessionId": "a1"})),
        (
            method::PAGE,
            json!({"sessionId": "a1", "before": 9, "limit": 1}),
        ),
    ] {
        let (live, _) = broadcast::channel(8);
        let publish = |id: u64| {
            let numbered = Numbered {
                number: id,
                emitted: (entry(id), Some(id)),
                via: None,
            };
            live.send(numbered).expect("the connection listens");
        };
        let stub = Arc::new(Stub {
            live: Some(live.clone()),
            ..Stub::default()
        });
        let (outbound, mut lines) = Outbox::new();
        let (received, inbound) = mpsc::channel(INBOUND_DEPTH);
        tokio::spawn(answer_in_order(
            Arc::clone(&stub),
            inbound,
            outbound,
            Opening::default(),
        ));
        let initialize = initialize_frame(1).to_string().into_bytes();
        received.send(initialize).await.expect("answering");
        assert_eq!(next_frame(&mut lines).await["id"], 1);
        resume_a1(&received, &mut lines).await;

        let request = json!({"jsonrpc": "2.0", "id": 2, "method": name, "params": params});
        let request = request.to_string().into_bytes();
        received.send(request).await.expect("answering");
        stub.snapshot.asked.notified().await;
        publish(1);
        assert_eq!(
            next_frame(&mut lines).await["params"]["_meta"]["sh.uniji/seq"]["seq"],
            1,
            "a snapshot not read yet holds nothing back"
        );

        stub.snapshot.fetched.notify_one();
        stub.snapshot.held.notified().await;
        publish(2);
        tokio::time::sleep(QUIET).await;
        stub.snapshot.answered.notify_one();

        let reply = next_frame(&mut lines).await;
        assert_eq!(reply["id"], 2, "{name}: {reply}");
        assert_eq!(
            next_frame(&mut lines).await["params"]["_meta"]["sh.uniji/seq"]["seq"],
            2
        );
        publish(3);
        assert_eq!(
            next_frame(&mut lines).await["params"]["_meta"]["sh.uniji/seq"]["seq"],
            3,
            "the hold ends with the reply"
        );
    }
}

fn named(frame: &Value) -> &str {
    match (&frame["method"], frame.get("result"), frame.get("error")) {
        (Value::String(method), ..) => method,
        (_, Some(_), _) => "result",
        _ => "error",
    }
}

/// The protocol specification's *Permissions* page, § The life of a request.
#[tokio::test]
async fn a_resolution_precedes_the_reply_to_the_answer_that_won_and_to_the_one_that_lost() {
    let (live, _) = broadcast::channel(8);
    let stub = Arc::new(Stub {
        live: Some(live),
        ..Stub::default()
    });
    let mut connections = Vec::new();
    for _ in 0..2 {
        let (outbound, mut lines) = Outbox::new();
        let (received, inbound) = mpsc::channel(INBOUND_DEPTH);
        tokio::spawn(answer_in_order(
            Arc::clone(&stub),
            inbound,
            outbound,
            Opening::default(),
        ));
        let initialize = initialize_frame(1).to_string().into_bytes();
        received.send(initialize).await.expect("answering");
        assert_eq!(next_frame(&mut lines).await["id"], 1);
        resume_a1(&received, &mut lines).await;
        connections.push((received, lines));
    }
    let respond = json!({"jsonrpc": "2.0", "id": 2, "method": method::PERMISSION_RESPOND,
        "params": {"permissionId": "p1", "outcome": {"outcome": "selected", "optionId": "a"}}});
    let mut heard = Vec::new();
    for (received, lines) in &mut connections {
        let request = respond.to_string().into_bytes();
        received.send(request).await.expect("answering");
        let mut frames = Vec::new();
        for _ in 0..3 {
            frames.push(named(&next_frame(lines).await).to_string());
        }
        heard.push(frames);
    }
    let resolved = uniji_protocol::notification::PERMISSION_RESOLVED;
    assert_eq!(heard[0], [resolved, "result", "session/update"]);
    assert_eq!(heard[1], [resolved, "session/update", "error"]);
}

/// The protocol specification's *Permissions* page, § Asking every connection.
#[tokio::test]
async fn a_question_is_asked_where_its_session_is_active_and_withdrawn_once_answered() {
    let (live, _) = broadcast::channel(8);
    let stub = Arc::new(Stub {
        live: Some(live.clone()),
        ..Stub::default()
    });
    let mut connections = Vec::new();
    for sessions in [&["a1"][..], &["a1"], &[]] {
        let (outbound, mut lines) = Outbox::new();
        let (received, inbound) = mpsc::channel(INBOUND_DEPTH);
        tokio::spawn(answer_in_order(
            Arc::clone(&stub),
            inbound,
            outbound,
            Opening::default(),
        ));
        greeted(&received, &mut lines, sessions).await;
        connections.push((received, lines));
    }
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
    let mut asked = Vec::new();
    for (_, lines) in &mut connections {
        let frames = quiet_frames(lines).await;
        asked.push(
            frames
                .into_iter()
                .find(|frame| frame["method"] == "session/request_permission"),
        );
    }
    let [Some(first), Some(second), None] = asked.as_slice() else {
        panic!("asked where a1 is active only: {asked:?}")
    };
    assert_eq!(
        first["params"]["_meta"]["sh.uniji/permission"]["permissionId"],
        "p1"
    );

    let answer = json!({"jsonrpc": "2.0", "id": first["id"],
        "result": {"outcome": {"outcome": "selected", "optionId": "a"}}});
    connections[0]
        .0
        .send(answer.to_string().into_bytes())
        .await
        .expect("answering");
    let withdrawn = |frames: &[Value]| {
        frames
            .iter()
            .filter(|frame| frame["method"] == "$/cancel_request")
            .map(|frame| frame["params"]["requestId"].clone())
            .collect::<Vec<_>>()
    };
    let heard: Vec<Vec<Value>> =
        futures::future::join_all(connections.iter_mut().map(|(_, lines)| quiet_frames(lines)))
            .await;
    assert!(stub.permission_answered.load(Ordering::SeqCst));
    assert_eq!(withdrawn(&heard[0]), Vec::<Value>::new());
    assert_eq!(withdrawn(&heard[1]), [second["id"].clone()]);
    assert_eq!(withdrawn(&heard[2]), Vec::<Value>::new());
}

#[tokio::test]
async fn a_state_read_off_a_row_the_replay_covers_is_not_sent_after_it() {
    let (live, events) = broadcast::channel(8);
    let turn_end = Event::StateUpdate(uniji_protocol::prompt::StateUpdateNotification::turn_ended(
        "a1".into(),
        "end_turn".into(),
        None,
    ));
    for event in [row("running"), turn_end, row("idle")] {
        live.send(Numbered {
            number: 1,
            emitted: (event, None),
            via: None,
        })
        .expect("subscribed");
    }
    let (outbound, mut lines) = Outbox::new();
    let (replays, requests) = mpsc::unbounded_channel();
    let (done, written) = tokio::sync::oneshot::channel();
    let (held, _holding) = tokio::sync::oneshot::channel();
    let (go, going) = tokio::sync::oneshot::channel();
    go.send(true).expect("unread");
    replays
        .send(ReplayRequest {
            session_id: "a1".into(),
            replaying: Replaying::History,
            held,
            go: going,
            done,
        })
        .expect("queued");
    tokio::spawn(forward(
        Arc::new(Stub::default()),
        events.into(),
        requests,
        (
            SnapshotHold::new().1,
            ReplyOrder::new().1,
            AccountsFeed::default(),
            watch::channel(following_a1()).1,
        ),
        Questioning::default(),
        Closing::default(),
        outbound,
    ));
    written.await.expect("answered").expect("replayed");

    let mut states = Vec::new();
    while let Ok(Some(Outbound::Line(line))) = tokio::time::timeout(QUIET, lines.recv()).await {
        let frame: Value = serde_json::from_str(&line).expect("json");
        if frame["params"]["update"]["sessionUpdate"] == "state_update" {
            states.push(frame["params"]["update"]["state"].clone());
        }
    }
    assert_eq!(
        states,
        Vec::<Value>::new(),
        "the replay already holds the state"
    );
    drop(replays);
}

#[tokio::test]
async fn a_relay_that_lags_closes_the_connection_rather_than_going_quiet() {
    let (live, events) = broadcast::channel::<Emitted>(1);
    for id in 1..=4 {
        live.send((entry(id), None)).expect("subscribed");
    }
    let (outbound, _lines) = Outbox::new();
    let (_replays, requests) = mpsc::unbounded_channel();
    let forwarded = tokio::spawn(forward(
        Arc::new(Stub::default()),
        events.into(),
        requests,
        (
            SnapshotHold::new().1,
            ReplyOrder::new().1,
            AccountsFeed::default(),
            watch::channel(following_a1()).1,
        ),
        Questioning::default(),
        Closing::default(),
        outbound.clone(),
    ));

    tokio::time::timeout(Duration::from_secs(5), outbound.overflowed())
        .await
        .expect("the lag closes the connection");
    drop(live);
    forwarded.await.expect("the forwarder ends");
}

#[tokio::test]
async fn a_replay_drops_live_transcript_events_it_already_reflects() {
    let (live, events) = broadcast::channel(8);
    live.send(Numbered {
        number: 1,
        emitted: (entry(1), Some(1)),
        via: None,
    })
    .expect("subscribed");
    let (outbound, mut lines) = Outbox::new();
    let (replays, requests) = mpsc::unbounded_channel();
    let (done, written) = tokio::sync::oneshot::channel();
    let (held, _holding) = tokio::sync::oneshot::channel();
    let (go, going) = tokio::sync::oneshot::channel();
    go.send(true).expect("unread");
    replays
        .send(ReplayRequest {
            session_id: "a1".into(),
            replaying: Replaying::History,
            held,
            go: going,
            done,
        })
        .expect("queued");
    tokio::spawn(forward(
        Arc::new(Stub::default()),
        events.into(),
        requests,
        (
            SnapshotHold::new().1,
            ReplyOrder::new().1,
            AccountsFeed::default(),
            watch::channel(following_a1()).1,
        ),
        Questioning::default(),
        Closing::default(),
        outbound,
    ));
    written.await.expect("answered").expect("replayed");
    live.send(Numbered {
        number: 2,
        emitted: (entry(2), Some(2)),
        via: None,
    })
    .expect("subscribed");

    let mut heard = Vec::new();
    while let Ok(Some(Outbound::Line(line))) = tokio::time::timeout(QUIET, lines.recv()).await {
        let frame: Value = serde_json::from_str(&line).expect("json");
        assert_eq!(frame["method"], "session/update");
        heard.push(frame["params"]["_meta"]["sh.uniji/entry"]["id"].clone());
    }
    assert_eq!(
        heard,
        [json!(1), json!(2)],
        "the replay, then only what follows it"
    );
    drop(replays);
}

#[tokio::test]
async fn a_replay_drops_only_the_live_state_its_row_reflects() {
    let (live, events) = broadcast::channel(8);
    live.send(Numbered {
        number: 1,
        emitted: (reading(uniji_protocol::prompt::TurnState::Running), None),
        via: None,
    })
    .expect("subscribed");
    let (outbound, mut lines) = Outbox::new();
    let (replays, requests) = mpsc::unbounded_channel();
    let (done, written) = tokio::sync::oneshot::channel();
    let (held, _holding) = tokio::sync::oneshot::channel();
    let (go, going) = tokio::sync::oneshot::channel();
    go.send(true).expect("unread");
    replays
        .send(ReplayRequest {
            session_id: "a1".into(),
            replaying: Replaying::History,
            held,
            go: going,
            done,
        })
        .expect("queued");
    let stub = Stub {
        history_state_through: Some(0),
        ..Stub::default()
    };
    tokio::spawn(forward(
        Arc::new(stub),
        events.into(),
        requests,
        (
            SnapshotHold::new().1,
            ReplyOrder::new().1,
            AccountsFeed::default(),
            watch::channel(following_a1()).1,
        ),
        Questioning::default(),
        Closing::default(),
        outbound,
    ));
    written.await.expect("answered").expect("replayed");

    let mut heard = Vec::new();
    while let Ok(Some(Outbound::Line(line))) = tokio::time::timeout(QUIET, lines.recv()).await {
        let frame: Value = serde_json::from_str(&line).expect("json");
        heard.push(frame["params"]["update"]["sessionUpdate"].clone());
    }
    assert_eq!(heard, [json!("agent_message"), json!("state_update")]);
    drop(replays);
}

fn reading(state: uniji_protocol::prompt::TurnState) -> Event {
    Event::StateUpdate(uniji_protocol::prompt::StateUpdateNotification {
        session_id: "a1".into(),
        state,
        stop_reason: None,
        error: None,
    })
}

fn completion() -> Event {
    Event::StateUpdate(uniji_protocol::prompt::StateUpdateNotification::turn_ended(
        "a1".into(),
        "end_turn".into(),
        None,
    ))
}

fn covered_completion_entry_and_later_reading() -> [Event; 4] {
    use uniji_protocol::prompt::TurnState;
    [
        reading(TurnState::Idle),
        completion(),
        entry(2),
        reading(TurnState::RequiresAction),
    ]
}

async fn heard_around_a_state_only_resume(
    events: LiveEvents,
    state_through: u64,
    before_go: impl FnOnce(),
    once_sent: impl FnOnce(),
) -> Vec<String> {
    let (outbound, mut lines) = Outbox::new();
    let (replays, requests) = mpsc::unbounded_channel();
    let (done, written) = tokio::sync::oneshot::channel();
    let (held, holding) = tokio::sync::oneshot::channel();
    let (go, going) = tokio::sync::oneshot::channel();
    replays
        .send(ReplayRequest {
            session_id: "a1".into(),
            replaying: Replaying::State,
            held,
            go: going,
            done,
        })
        .expect("queued");
    tokio::spawn(forward(
        Arc::new(Stub {
            state_through,
            ..Stub::default()
        }),
        events,
        requests,
        (
            SnapshotHold::new().1,
            ReplyOrder::new().1,
            AccountsFeed::default(),
            watch::channel(following_a1()).1,
        ),
        Questioning::default(),
        Closing::default(),
        outbound,
    ));
    holding.await.expect("held");
    before_go();
    go.send(true).expect("unread");
    written.await.expect("answered").expect("sent");
    once_sent();

    let mut heard = Vec::new();
    while let Ok(Some(Outbound::Line(line))) = tokio::time::timeout(QUIET, lines.recv()).await {
        let frame: Value = serde_json::from_str(&line).expect("json");
        let update = &frame["params"]["update"];
        heard.push(match update["sessionUpdate"].as_str() {
            Some("state_update") => format!("{} {}", update["state"], update["stopReason"]),
            Some("usage_update") => "usage".to_string(),
            _ => format!("entry {}", frame["params"]["_meta"]["sh.uniji/entry"]["id"]),
        });
    }
    drop(replays);
    heard
}

const HEARD_AROUND_A_SNAPSHOT: [&str; 5] = [
    "\"running\" null",
    "usage",
    "\"idle\" \"end_turn\"",
    "entry 2",
    "\"requires_action\" null",
];

#[tokio::test]
async fn a_state_only_resume_drops_the_readings_its_backend_says_it_covers() {
    let (live, events) = broadcast::channel(8);
    for (number, event) in (1..).zip(covered_completion_entry_and_later_reading()) {
        live.send(Numbered {
            number,
            emitted: (event, None),
            via: None,
        })
        .expect("subscribed");
    }
    assert_eq!(
        heard_around_a_state_only_resume(events.into(), 3, || {}, || {}).await,
        HEARD_AROUND_A_SNAPSHOT,
        "the snapshot, the completion and transcript it does not hold, then what follows it"
    );
}

#[tokio::test]
async fn a_state_only_resume_drops_the_readings_its_connection_queued_before_it() {
    let (live, events) = broadcast::channel::<Emitted>(8);
    let [covered, completed, transcript, after] = covered_completion_entry_and_later_reading();
    for event in [covered, completed, transcript] {
        live.send((event, None)).expect("subscribed");
    }
    let once_sent = || {
        live.send((after, None)).expect("subscribed");
    };
    assert_eq!(
        heard_around_a_state_only_resume(events.into(), 0, || {}, once_sent).await,
        HEARD_AROUND_A_SNAPSHOT,
        "only what was queued before the snapshot is covered"
    );
}

#[tokio::test]
async fn a_state_only_resume_covers_the_readings_queued_while_its_resume_ran() {
    let (live, events) = broadcast::channel::<Emitted>(8);
    let [covered, completed, transcript, after] = covered_completion_entry_and_later_reading();
    let while_resuming = || {
        for event in [covered, completed, transcript] {
            live.send((event, None)).expect("subscribed");
        }
    };
    let once_sent = || {
        live.send((after, None)).expect("subscribed");
    };
    assert_eq!(
        heard_around_a_state_only_resume(events.into(), 0, while_resuming, once_sent).await,
        HEARD_AROUND_A_SNAPSHOT,
        "what was queued before the snapshot is read is covered"
    );
}

#[tokio::test]
async fn the_forwarder_holds_live_events_from_a_replays_request_until_it_is_written() {
    let (live, events) = broadcast::channel(8);
    let (outbound, mut lines) = Outbox::new();
    let (replays, requests) = mpsc::unbounded_channel();
    tokio::spawn(forward(
        Arc::new(Stub::default()),
        events.into(),
        requests,
        (
            SnapshotHold::new().1,
            ReplyOrder::new().1,
            AccountsFeed::default(),
            watch::channel(following_a1()).1,
        ),
        Questioning::default(),
        Closing::default(),
        outbound,
    ));
    let held = hold_for_replay(&replays, "a1".into(), Replaying::History)
        .await
        .expect("held");
    live.send(Numbered {
        number: 2,
        emitted: (entry(2), Some(2)),
        via: None,
    })
    .expect("subscribed");
    assert_eq!(
        silent(&mut lines).await,
        None,
        "a live event overtook the replay"
    );
    held.replay(&Stub::default()).await.expect("replayed");

    let mut heard = Vec::new();
    while let Ok(Some(Outbound::Line(line))) = tokio::time::timeout(QUIET, lines.recv()).await {
        let frame: Value = serde_json::from_str(&line).expect("json");
        heard.push(frame["params"]["_meta"]["sh.uniji/entry"]["id"].clone());
    }
    assert_eq!(
        heard,
        [json!(1), json!(2)],
        "the replay, then the held event"
    );
}

/// `uniji-service`'s health check connects and closes without a byte.
#[tokio::test]
async fn a_connection_closed_before_any_request_is_dropped_quietly() {
    let (server, client) = tokio::io::duplex(64);
    drop(client);
    assert!(upgrade(server, None).await.unwrap().is_none());
}

#[tokio::test]
async fn a_peer_that_sends_no_request_is_dropped_at_the_deadline() {
    use tokio::io::AsyncReadExt as _;

    let (server, mut client) = tokio::io::duplex(64);
    let refused = upgrade_within(server, None, Duration::from_millis(50)).await;
    assert!(refused.is_err(), "an idle peer was kept waiting");

    let mut rest = Vec::new();
    let closed = tokio::time::timeout(QUIET, client.read_to_end(&mut rest)).await;
    assert!(matches!(closed, Ok(Ok(0))), "the connection was left open");
}

impl Stub {
    fn read_usage(&self, observed_at: u64) {
        let account = serde_json::from_value(json!({
            "accountId": "a", "provider": "p", "providerName": "P", "agents": [],
            "observedAt": observed_at, "report": {"status": "error", "message": "x"}
        }))
        .expect("an account");
        let mut out = Vec::new();
        let usage = self.usage.as_ref().expect("advertised");
        let mut held = usage.lock().expect("unpoisoned");
        held.replace(vec![account], &mut out);
        let live = self.live.as_ref().expect("live");
        for emitted in out {
            let _ = live.send(Numbered {
                number: 1,
                emitted,
                via: None,
            });
        }
        let _ = live.send(Numbered {
            number: 1,
            emitted: (entry(observed_at), None),
            via: None,
        });
    }
}

fn entry_on(session_id: &str, id: u64) -> Event {
    let Event::TranscriptEntry(mut params) = entry(id) else {
        unreachable!("an entry")
    };
    params.session_id = session_id.into();
    Event::TranscriptEntry(params)
}

async fn silent(lines: &mut mpsc::Receiver<Outbound>) -> Option<Value> {
    let line = tokio::time::timeout(Duration::from_millis(200), lines.recv())
        .await
        .ok()?;
    let Some(Outbound::Line(line)) = line else {
        panic!("the connection closed");
    };
    Some(serde_json::from_str(&line).expect("json"))
}

#[tokio::test]
async fn an_acp_client_hears_the_sessions_it_set_up_until_it_closes_them() {
    let (live, _) = broadcast::channel(16);
    let stub = Arc::new(Stub {
        live: Some(live.clone()),
        ..granting(&[ForkHistory::Verbatim])
    });
    let (outbound, mut lines) = Outbox::new();
    let (received, inbound) = mpsc::channel(INBOUND_DEPTH);
    tokio::spawn(answer_in_order(
        Arc::clone(&stub),
        inbound,
        outbound,
        Opening::default(),
    ));
    let ask = |id: u64, name: &str, params: Value| {
        json!({"jsonrpc": "2.0", "id": id, "method": name, "params": params})
            .to_string()
            .into_bytes()
    };
    let bare = json!({"protocolVersion": 2, "info": {"name": "zed", "version": "0.0.0"}});
    received
        .send(ask(1, method::INITIALIZE, bare))
        .await
        .expect("answering");
    assert!(next_frame(&mut lines).await["result"].is_object());
    let mut number = 0;
    let mut publish = |event: Event| {
        number += 1;
        let _ = live.send(Numbered {
            number,
            emitted: (event, None),
            via: None,
        });
    };

    publish(entry_on("a1", 1));
    publish(Event::SessionDeleted(
        uniji_protocol::session::SessionDeletedNotification {
            session_id: "a0".into(),
        },
    ));
    assert_eq!(silent(&mut lines).await, None, "nothing it did not set up");

    let resume = json!({"sessionId": "a1", "cwd": "/"});
    received
        .send(ask(2, method::RESUME, resume))
        .await
        .expect("answering");
    assert_hears_the_current_state(&mut lines).await;
    assert_eq!(next_frame(&mut lines).await["id"], 2);
    publish(entry_on("a1", 2));
    let heard = next_frame(&mut lines).await;
    assert_eq!(
        heard["method"],
        uniji_protocol::notification::SESSION_UPDATE
    );
    assert_eq!(heard["params"]["sessionId"], "a1");

    let forking = json!({"sessionId": "a1", "cwd": "/"});
    received
        .send(ask(3, method::FORK, forking))
        .await
        .expect("answering");
    assert_eq!(next_frame(&mut lines).await["result"]["sessionId"], "a2");
    publish(entry_on("a2", 1));
    assert_eq!(next_frame(&mut lines).await["params"]["sessionId"], "a2");

    let close = json!({"sessionId": "a1"});
    received
        .send(ask(4, method::CLOSE, close))
        .await
        .expect("answering");
    assert_eq!(next_frame(&mut lines).await["id"], 4);
    publish(entry_on("a1", 3));
    assert_eq!(silent(&mut lines).await, None, "nothing after its close");
    publish(entry_on("a2", 2));
    assert_eq!(next_frame(&mut lines).await["params"]["sessionId"], "a2");
}

#[tokio::test]
async fn an_event_landing_while_an_acp_client_resumes_is_held_until_the_reply() {
    let (live, _) = broadcast::channel(16);
    let (delivery, delivering) = watch::channel(Delivery::promoted(false));
    let verb = SetUpVerb::Resumed("a1".into());
    delivery.send_modify(|delivery| delivery.setting_up(&verb));
    let (outbound, mut lines) = Outbox::new();
    let (_replays, requests) = mpsc::unbounded_channel();
    let forwarded = tokio::spawn(forward(
        Arc::new(Stub::default()),
        live.subscribe().into(),
        requests,
        (
            SnapshotHold::new().1,
            ReplyOrder::new().1,
            AccountsFeed::default(),
            delivering,
        ),
        Questioning::default(),
        Closing::default(),
        outbound,
    ));
    let send = |number, event| {
        let _ = live.send(Numbered {
            number,
            emitted: (event, None),
            via: None,
        });
    };
    send(1, entry_on("a1", 1));
    send(2, entry_on("a9", 1));
    assert_eq!(silent(&mut lines).await, None, "held while it sets up");

    delivery.send_modify(|delivery| delivery.answered(&verb, Some(&json!({}))));
    send(3, entry_on("a1", 2));
    let first = next_frame(&mut lines).await;
    let second = next_frame(&mut lines).await;
    let ids = [first, second].map(|frame| frame["params"]["_meta"]["sh.uniji/entry"]["id"].clone());
    assert_eq!(
        ids,
        [json!(1), json!(2)],
        "the held event first, then the live one"
    );
    assert_eq!(silent(&mut lines).await, None);
    forwarded.abort();
}

#[tokio::test]
async fn only_a_subscriber_hears_of_accounts_and_hears_of_everything_else_too() {
    let (live, _) = broadcast::channel(8);
    let stub = Arc::new(Stub {
        live: Some(live),
        usage: Some(std::sync::Mutex::default()),
        ..Stub::default()
    });
    let (outbound, mut lines) = Outbox::new();
    let (received, inbound) = mpsc::channel(INBOUND_DEPTH);
    tokio::spawn(answer_in_order(
        Arc::clone(&stub),
        inbound,
        outbound,
        Opening::default(),
    ));
    let ask = |id: u64, name: &str, params: Value| {
        json!({"jsonrpc": "2.0", "id": id, "method": name, "params": params})
            .to_string()
            .into_bytes()
    };
    let initialize = initialize_frame(1).to_string().into_bytes();
    received.send(initialize).await.expect("answering");
    let initialized = next_frame(&mut lines).await;
    assert_eq!(
        initialized["result"]["capabilities"]["_meta"]["sh.uniji/subscriptions"],
        json!({"topics": ["accounts"]})
    );
    resume_a1(&received, &mut lines).await;
    let recorded = uniji_protocol::notification::SESSION_UPDATE;

    stub.read_usage(1);
    assert_eq!(next_frame(&mut lines).await["method"], recorded);

    let request = ask(2, method::SUBSCRIBE, json!({"topic": "accounts"}));
    received.send(request).await.expect("answering");
    assert_eq!(next_frame(&mut lines).await["result"]["seq"], 1);
    let request = ask(3, method::LIST_ACCOUNTS, Value::Null);
    received.send(request).await.expect("answering");
    let listed = next_frame(&mut lines).await;
    assert_eq!(listed["result"]["seq"], 1);
    assert_eq!(listed["result"]["accounts"][0]["observedAt"], 1);

    stub.read_usage(2);
    let account = next_frame(&mut lines).await;
    assert_eq!(
        account["method"],
        uniji_protocol::notification::ACCOUNT_CHANGED
    );
    assert_eq!(
        account["params"]["_meta"]["sh.uniji/seq"],
        json!({"seq": 2, "topic": "accounts"})
    );
    assert_eq!(next_frame(&mut lines).await["method"], recorded);
}

#[tokio::test]
async fn a_loop_serving_accounts_serves_no_other_topic() {
    let stub = Arc::new(Stub {
        usage: Some(std::sync::Mutex::default()),
        ..Stub::default()
    });
    let (outbound, mut lines) = Outbox::new();
    let (received, inbound) = mpsc::channel(INBOUND_DEPTH);
    tokio::spawn(answer_in_order(stub, inbound, outbound, Opening::default()));
    let initialize = initialize_frame(1).to_string().into_bytes();
    received.send(initialize).await.expect("answering");
    next_frame(&mut lines).await;

    let subscribe = json!({"jsonrpc": "2.0", "id": 2, "method": method::SUBSCRIBE,
        "params": {"topic": "sessions"}});
    let request = subscribe.to_string().into_bytes();
    received.send(request).await.expect("answering");
    assert_eq!(
        next_frame(&mut lines).await["error"]["code"],
        uniji_protocol::envelope::error_code::INVALID_PARAMS
    );
}

#[tokio::test]
async fn a_loop_that_declares_no_subscriptions_serves_neither_of_their_methods() {
    let stub = granting(&[]);
    for name in [method::SUBSCRIBE, method::LIST_ACCOUNTS] {
        let reply = dispatch(&stub, &(), name, json!({"topic": "sessions"})).await;
        assert_eq!(reply, Err(RpcError::method_not_found(name)), "{name}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_replay_longer_than_the_queue_leaves_room_for_its_reply() {
    let (outbound, mut lines) = Outbox::new();
    let history = (1..=OUTBOUND_DEPTH as u64 + 1).map(entry).collect();
    let reading = tokio::spawn(async move {
        let _ = lines.recv().await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        while lines.recv().await.is_some() {}
    });

    super::super::forward::write_replay(&outbound, history).await;
    outbound.push(Outbound::Line("the reply".into()));

    assert!(
        !*outbound.overflow.0.borrow(),
        "the reply after a long replay overflowed the queue"
    );
    drop(outbound);
    reading.await.expect("the reader ends");
}

#[tokio::test]
async fn a_notice_the_full_queue_refused_is_not_acknowledged() {
    let (_live, events) = broadcast::channel::<Emitted>(8);
    let (outbound, _lines) = Outbox::new();
    for _ in 0..OUTBOUND_DEPTH {
        outbound.push(Outbound::Line("filler".into()));
    }
    let (notify, notices) = mpsc::unbounded_channel();
    let (taken, acknowledged) = oneshot::channel();
    notify
        .send(Notice {
            envelope: Envelope::notification("test/notice", json!({})),
            taken: Some(taken),
        })
        .expect("the connection holds it");
    let (_replays, requests) = mpsc::unbounded_channel();
    tokio::spawn(forward(
        Arc::new(Stub::default()),
        events.into(),
        requests,
        (
            SnapshotHold::new().1,
            ReplyOrder::new().1,
            AccountsFeed::default(),
            watch::channel(following_a1()).1,
        ),
        Questioning::default(),
        Closing {
            notices: Some(notices),
            ..Closing::default()
        },
        outbound,
    ));

    let answered = tokio::time::timeout(QUIET, acknowledged).await;
    assert!(
        !matches!(answered, Ok(Ok(()))),
        "a notice the queue refused was acknowledged"
    );
}

#[tokio::test]
async fn an_answer_reaches_the_backend_while_a_request_outside_any_lane_waits_on_it() {
    let (live, _) = broadcast::channel(8);
    let stub = Arc::new(Stub {
        live: Some(live.clone()),
        delete_awaits_answer: true,
        ..Stub::default()
    });
    let (outbound, mut lines) = Outbox::new();
    let (received, inbound) = mpsc::channel(INBOUND_DEPTH);
    tokio::spawn(answer_in_order(
        Arc::clone(&stub),
        inbound,
        outbound,
        Opening::default(),
    ));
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
    let asked = quiet_frames(&mut lines)
        .await
        .into_iter()
        .find(|frame| frame["method"] == "session/request_permission")
        .expect("asked");

    let delete = json!({"jsonrpc": "2.0", "id": 7, "method": "session/delete",
        "params": {"sessionId": "a1"}});
    let answer = json!({"jsonrpc": "2.0", "id": asked["id"],
        "result": {"outcome": {"outcome": "selected", "optionId": "a"}}});
    for frame in [delete, answer] {
        received
            .send(frame.to_string().into_bytes())
            .await
            .expect("answering");
    }

    let deleted = loop {
        let frame = next_frame(&mut lines).await;
        if frame["id"] == 7 {
            break frame;
        }
    };
    assert_eq!(deleted["result"], json!({}), "{deleted}");
}

#[tokio::test]
async fn a_replay_cut_short_is_reported_and_covers_nothing() {
    let (_live, events) = broadcast::channel::<Numbered>(8);
    let events = events.into();
    let (outbound, lines) = Outbox::new();
    drop(lines);
    let (held, _holding) = oneshot::channel();
    let (go, going) = oneshot::channel();
    let (done, written) = oneshot::channel();
    go.send(true).expect("unread");
    let mut covered = HashMap::new();

    super::super::forward::replay(
        &Stub::default(),
        ReplayRequest {
            session_id: "a1".into(),
            replaying: Replaying::History,
            held,
            go: going,
            done,
        },
        &Delivery::promoted(true),
        &events,
        &mut covered,
        &outbound,
    )
    .await;

    assert!(written.await.expect("answered").is_err());
    assert!(covered.is_empty());
}

#[tokio::test]
async fn a_replayed_cursor_offers_a_rewind_only_to_a_client_that_declared_one() {
    for declared in [json!({}), json!({"rewind": {}})] {
        let stub = Arc::new(Stub {
            replays_cursor: Some(uniji_protocol::session::prompt_cursor(
                "m1",
                true,
                &[RewindMode::Conversation],
            )),
            ..Stub::default()
        });
        let (received, mut lines) = answering_with(stub);
        let mut initialize = initialize_frame(0);
        initialize["params"]["capabilities"]["session"] = declared.clone();
        let resume = json!({"jsonrpc": "2.0", "id": 1, "method": method::RESUME,
            "params": {"sessionId": "a1", "replayFrom": {"type": "start"}}});
        for frame in [initialize, resume] {
            received
                .send(frame.to_string().into_bytes())
                .await
                .expect("answering");
        }

        let cursor = loop {
            let frame = next_frame(&mut lines).await;
            if frame["params"]["update"]["sessionUpdate"] == "cursor_update" {
                break frame;
            }
        };
        let offered = &cursor["params"]["update"]["capabilities"];
        assert!(offered["fork"].is_object(), "{cursor}");
        assert_eq!(
            offered["rewind"].is_object(),
            declared["rewind"].is_object(),
            "{cursor}"
        );
    }
}
