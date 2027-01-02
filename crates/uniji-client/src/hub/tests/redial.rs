//! A relayed link that closes, dialled again by the hub.

use super::*;

/// A hub relaying `relayed` in memory, dialling a lost link again after `first`.
fn redialled(relayed: &'static str, sessions: &'static [&'static str], first: Duration) -> Hubbed {
    let core_log = Received::default();
    let log = Received::default();
    let received = HashMap::from([(CORE, core_log.clone()), (relayed, log.clone())]);
    let connectors = Connectors::new().with(MEMORY, move |_: Declared| {
        let link: Box<dyn Link> = Box::new(server(relayed, sessions, log.clone()));
        async move { Ok(link) }
    });
    let declared = Declared {
        id: BackendId::from(relayed),
        backend: serde_json::from_value(json!({"kind": "memory", "address": relayed})).unwrap(),
        credential: Credential::default(),
    };
    let relays = Relays::new(Arc::new(connectors), vec![declared]).redialling_after(first);
    let core = Box::new(server(CORE, &[], core_log));
    Hubbed::redialling(core, relays, received)
}

#[tokio::test(start_paused = true)]
async fn a_lost_relayed_link_is_dialled_again_greeted_resubscribed_and_pushed_live() {
    let mut hub = redialled("beta", &["beta-1"], Duration::from_secs(1));
    greet(&mut hub).await;
    call(&mut hub, 1, method::SUBSCRIBE, json!({"topic": "sessions"})).await;
    listed(&mut hub).await;

    hub.send(
        &json!({"jsonrpc": "2.0", "id": 2, "method": method::SET_TITLE,
        "params": {"sessionId": "beta-1", "title": STOP}}),
    )
    .await;
    let lost = backend_changed(&mut hub).await;
    let back = backend_changed(&mut hub).await;

    assert_eq!(lost["link"], "reconnecting", "{lost}");
    assert_eq!(
        (&back["id"], &back["link"], back.get("reason")),
        (&json!("beta"), &json!("live"), None),
        "{back}"
    );
    assert_eq!(sent(&hub, "beta", method::INITIALIZE).len(), 2);
    assert_eq!(sent(&hub, "beta", method::SUBSCRIBE).len(), 2);
    assert_eq!(
        sent(&hub, "beta", method::INITIALIZE)[1]["params"],
        sent(&hub, "beta", method::INITIALIZE)[0]["params"],
        "greeted as the client was"
    );
}

#[tokio::test(start_paused = true)]
async fn a_lost_relayed_link_is_redialled_on_a_doubling_wait_up_to_its_ceiling() {
    let mut hub = redialled(GONE, &[], Duration::from_secs(1));
    greet(&mut hub).await;

    tokio::time::sleep(Duration::from_secs(100)).await;

    assert_eq!(
        sent(&hub, GONE, method::INITIALIZE).len(),
        8,
        "greeted, then redialled at 1, 3, 7, 15, 31, 61 and 91s"
    );
}

#[tokio::test(start_paused = true)]
async fn a_relayed_link_whose_task_panics_is_lost_with_a_reason_and_dialled_again() {
    let dialled = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&dialled);
    let connectors = Connectors::new().with(MEMORY, move |_: Declared| {
        let first = counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0;
        async move {
            assert!(!first, "no crypto provider");
            let link: Box<dyn Link> = Box::new(server("beta", &["beta-1"], Received::default()));
            Ok(link)
        }
    });
    let declared = Declared {
        id: BackendId::from("beta"),
        backend: serde_json::from_value(json!({"kind": "memory", "address": "beta"})).unwrap(),
        credential: Credential::default(),
    };
    let relays =
        Relays::new(Arc::new(connectors), vec![declared]).redialling_after(Duration::from_secs(1));
    let core = Box::new(server(CORE, &[], Received::default()));
    let mut hub = Hubbed::redialling(core, relays, HashMap::new());

    let asked = tokio::time::Instant::now();
    let accepted = greet(&mut hub).await;
    let waited = asked.elapsed();
    let back = backend_changed(&mut hub).await;

    let lost = &accepted.pointer(BACKENDS).unwrap()[1];
    assert_eq!(lost["link"], "reconnecting", "{lost}");
    let reason = lost["reason"].as_str().unwrap_or_default();
    assert!(reason.contains("no crypto provider"), "{lost}");
    assert!(waited < Duration::from_secs(1), "waited {waited:?}");
    assert_eq!(back["link"], "live", "{back}");
}

#[tokio::test(start_paused = true)]
async fn a_relayed_server_that_refuses_the_link_is_down_and_not_redialled() {
    let dialled = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&dialled);
    let connectors = Connectors::new().with(MEMORY, move |_: Declared| {
        counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        async move { Err::<Box<dyn Link>, _>(Refused("sign in again".into()).into()) }
    });
    let declared = Declared {
        id: BackendId::from("beta"),
        backend: serde_json::from_value(json!({"kind": "memory", "address": "beta"})).unwrap(),
        credential: Credential::default(),
    };
    let relays =
        Relays::new(Arc::new(connectors), vec![declared]).redialling_after(Duration::from_secs(1));
    let core = Box::new(server(CORE, &[], Received::default()));
    let mut hub = Hubbed::redialling(core, relays, HashMap::new());

    let accepted = greet(&mut hub).await;
    tokio::time::sleep(Duration::from_secs(60)).await;

    let refused = &accepted.pointer(BACKENDS).unwrap()[1];
    assert_eq!(
        (&refused["link"], &refused["reason"]),
        (&json!("down"), &json!("sign in again"))
    );
    assert_eq!(dialled.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn a_relayed_server_that_is_away_is_down_with_its_reason_until_a_redial_finds_it() {
    away_until_found(true, json!(true)).await;
}

#[tokio::test(start_paused = true)]
async fn a_relayed_server_that_is_open_and_unusable_is_not_told_as_away() {
    away_until_found(false, Value::Null).await;
}

async fn away_until_found(closed: bool, told: Value) {
    let present = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let found = Arc::clone(&present);
    let connectors = Connectors::new().with(MEMORY, move |_: Declared| {
        let link: Result<Box<dyn Link>, _> = if found.load(std::sync::atomic::Ordering::SeqCst) {
            Ok(Box::new(server("beta", &["beta-1"], Received::default())))
        } else {
            Err(crate::Away {
                reason: "the editor is not running".into(),
                closed,
            }
            .into())
        };
        async move { link }
    });
    let declared = Declared {
        id: BackendId::from("beta"),
        backend: serde_json::from_value(json!({"kind": "memory", "address": "beta"})).unwrap(),
        credential: Credential::default(),
    };
    let relays =
        Relays::new(Arc::new(connectors), vec![declared]).redialling_after(Duration::from_secs(1));
    let core = Box::new(server(CORE, &[], Received::default()));
    let mut hub = Hubbed::redialling(core, relays, HashMap::new());

    let accepted = greet(&mut hub).await;
    let away = &accepted.pointer(BACKENDS).unwrap()[1];
    assert_eq!(
        (&away["link"], &away["reason"], &away["away"]),
        (&json!("down"), &json!("the editor is not running"), &told)
    );
    tokio::time::sleep(Duration::from_secs(100)).await;

    present.store(true, std::sync::atomic::Ordering::SeqCst);
    tokio::time::sleep(REDIAL_CEILING).await;
    let back = backend_changed(&mut hub).await;
    assert_eq!(
        (&back["link"], back.get("reason"), back.get("away")),
        (&json!("live"), None, None),
        "nothing else was told while it was away: {back}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_relayed_server_refused_for_cleartext_is_down_and_not_redialled() {
    let dialled = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&dialled);
    let connectors = Connectors::new().with(BackendKind::UNIJI, move |declared: Declared| {
        counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        crate::backends::uniji(declared)
    });
    let declared = Declared {
        id: BackendId::from("work"),
        backend: serde_json::from_value(json!({"kind": "uniji", "address": "ws://work:9"}))
            .unwrap(),
        credential: Credential {
            token: Some("device-token".into()),
            ..Credential::default()
        },
    };
    let relays =
        Relays::new(Arc::new(connectors), vec![declared]).redialling_after(Duration::from_secs(1));
    let core = Box::new(server(CORE, &[], Received::default()));
    let mut hub = Hubbed::redialling(core, relays, HashMap::new());

    let accepted = greet(&mut hub).await;
    tokio::time::sleep(Duration::from_secs(60)).await;

    let refused = &accepted.pointer(BACKENDS).unwrap()[1];
    assert_eq!(refused["link"], "down", "{refused}");
    let reason = refused["reason"].as_str().unwrap();
    assert!(reason.contains("to work in cleartext"), "{reason}");
    assert_eq!(dialled.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_reconnecting_backends_agents_are_listed_as_unavailable() {
    let mut hub = Hubbed::serving(&[], &[("beta", &["beta-1"])]);
    greet(&mut hub).await;
    listed(&mut hub).await;
    hub.send(
        &json!({"jsonrpc": "2.0", "id": 1, "method": method::SET_TITLE,
        "params": {"sessionId": "beta-1", "title": STOP}}),
    )
    .await;
    assert_eq!(backend_changed(&mut hub).await["link"], "reconnecting");

    let (agents, _) = call(&mut hub, 2, method::LIST_AGENTS, Value::Null).await;

    assert_eq!(
        agents["result"]["agents"][1]["available"], false,
        "{agents}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_redialled_server_is_handed_its_active_sessions_and_the_clients_presence() {
    let mut hub = redialled("beta", &["beta-1", "beta-2"], Duration::from_secs(1));
    greet(&mut hub).await;
    listed(&mut hub).await;
    let replaying = json!({"sessionId": "beta-1", "replayFrom": {"start": {}}, "mcpServers": []});
    call(&mut hub, 1, method::RESUME, replaying).await;
    call(&mut hub, 2, method::RESUME, json!({"sessionId": "beta-2"})).await;
    call(&mut hub, 3, method::CLOSE, json!({"sessionId": "beta-2"})).await;
    hub.send(
        &json!({"jsonrpc": "2.0", "method": notification::CLIENT_PRESENCE,
        "params": {"visible": true}}),
    )
    .await;

    hub.send(
        &json!({"jsonrpc": "2.0", "id": 4, "method": method::SET_TITLE,
        "params": {"sessionId": "beta-1", "title": STOP}}),
    )
    .await;
    backend_changed(&mut hub).await;
    assert_eq!(backend_changed(&mut hub).await["link"], "live");
    tokio::time::sleep(Duration::from_millis(10)).await;

    let resumes = sent(&hub, "beta", method::RESUME);
    assert_eq!(resumes.len(), 3, "{resumes:?}");
    assert_eq!(
        resumes[2]["params"],
        json!({"sessionId": "beta-1", "mcpServers": []}),
        "resumed again, replaying nothing"
    );
    let presence = sent(&hub, "beta", notification::CLIENT_PRESENCE);
    assert_eq!(presence.len(), 2, "{presence:?}");
    assert_eq!(presence[1]["params"], json!({"visible": true}));
}

#[tokio::test(start_paused = true)]
async fn a_redialled_server_is_sent_nothing_until_it_greets_again() {
    let mut hub = redialled(LATE_AGAIN, &["late-again-1"], Duration::from_secs(1));
    greet(&mut hub).await;
    listed(&mut hub).await;
    hub.send(
        &json!({"jsonrpc": "2.0", "id": 1, "method": method::SET_TITLE,
        "params": {"sessionId": "late-again-1", "title": STOP}}),
    )
    .await;
    assert_eq!(backend_changed(&mut hub).await["link"], "reconnecting");
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(sent(&hub, LATE_AGAIN, method::INITIALIZE).len(), 2);

    let (agents, _) = call(&mut hub, 2, method::LIST_AGENTS, Value::Null).await;
    let (titled, _) = call(
        &mut hub,
        3,
        method::SET_TITLE,
        json!({"sessionId": "late-again-1", "title": "renamed"}),
    )
    .await;

    assert_eq!(
        agents["result"]["agents"][1]["available"], false,
        "{agents}"
    );
    assert!(titled.get("error").is_some(), "{titled}");
    assert_eq!(sent(&hub, LATE_AGAIN, method::SET_TITLE).len(), 1);
    tokio::time::sleep(LATE_BY).await;
    assert_eq!(backend_changed(&mut hub).await["link"], "live");
}

/// Stops the relayed server through `session` and waits until it is dialled and live again.
async fn drop_and_redial(hub: &mut Hubbed, session: &str) {
    hub.send(
        &json!({"jsonrpc": "2.0", "id": 9, "method": method::SET_TITLE,
        "params": {"sessionId": session, "title": STOP}}),
    )
    .await;
    backend_changed(hub).await;
    assert_eq!(backend_changed(hub).await["link"], "live");
    tokio::time::sleep(Duration::from_millis(10)).await;
}

#[tokio::test(start_paused = true)]
async fn a_session_its_server_refused_to_end_is_resumed_on_a_redialled_link() {
    for verb in [method::CLOSE, method::ARCHIVE, method::DELETE] {
        let mut hub = redialled(HOLDS_ON, &["holds-on-1"], Duration::from_secs(1));
        greet(&mut hub).await;
        listed(&mut hub).await;
        let session = json!({"sessionId": "holds-on-1"});
        call(&mut hub, 1, method::RESUME, session.clone()).await;
        let (refused, _) = call(&mut hub, 2, verb, session.clone()).await;
        assert!(refused.get("error").is_some(), "{verb}: {refused}");

        drop_and_redial(&mut hub, "holds-on-1").await;

        let resumes = sent(&hub, HOLDS_ON, method::RESUME);
        assert_eq!(resumes.len(), 2, "{verb}: {resumes:?}");
        assert_eq!(resumes[1]["params"], session, "{verb}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_refused_resume_is_not_made_again_on_a_redialled_link() {
    let mut hub = redialled(NO_RESUME, &["no-resume-1"], Duration::from_secs(1));
    greet(&mut hub).await;
    listed(&mut hub).await;
    let session = json!({"sessionId": "no-resume-1"});
    let (refused, _) = call(&mut hub, 1, method::RESUME, session).await;
    assert!(refused.get("error").is_some(), "{refused}");

    drop_and_redial(&mut hub, "no-resume-1").await;

    let resumes = sent(&hub, NO_RESUME, method::RESUME);
    assert_eq!(resumes.len(), 1, "{resumes:?}");
}

#[tokio::test(start_paused = true)]
async fn a_session_made_on_a_relayed_server_is_resumed_on_a_redialled_link() {
    let mut hub = redialled("beta", &["beta-1"], Duration::from_secs(1));
    greet(&mut hub).await;
    listed(&mut hub).await;
    let mut made = new_session("beta/claude");
    made["mcpServers"] = json!([]);
    call(&mut hub, 1, method::NEW_SESSION, made).await;

    drop_and_redial(&mut hub, "beta-1").await;

    let resumes = sent(&hub, "beta", method::RESUME);
    assert_eq!(resumes.len(), 1, "{resumes:?}");
    assert_eq!(
        resumes[0]["params"],
        json!({"sessionId": "beta-new", "mcpServers": []})
    );
}

/// A session active on a server dialled again that refused its resume as archived.
async fn archived_while_down() -> Hubbed {
    let mut hub = redialled(FILED, &["filed-1"], Duration::from_secs(1));
    greet(&mut hub).await;
    listed(&mut hub).await;
    call(&mut hub, 1, method::RESUME, json!({"sessionId": "filed-1"})).await;
    drop_and_redial(&mut hub, "filed-1").await;
    assert_eq!(sent(&hub, FILED, method::RESUME).len(), 2);
    hub
}

fn methods(hub: &Hubbed, server: &str) -> Vec<Value> {
    let frames = hub.received[server].lock().unwrap();
    frames.iter().map(|frame| frame["method"].clone()).collect()
}

#[tokio::test(start_paused = true)]
async fn a_session_archived_while_its_link_was_down_is_resumed_once_unarchived() {
    let mut hub = archived_while_down().await;

    let named = json!({"sessionId": "filed-1"});
    call(&mut hub, 2, method::UNARCHIVE, named).await;
    tokio::time::sleep(Duration::from_millis(10)).await;

    let resumes = sent(&hub, FILED, method::RESUME);
    assert_eq!(resumes.len(), 3, "{resumes:?}");
    assert_eq!(resumes[2]["params"], json!({"sessionId": "filed-1"}));
}

#[tokio::test(start_paused = true)]
async fn a_person_s_prompt_brings_back_a_session_archived_while_its_link_was_down() {
    let mut hub = archived_while_down().await;

    let prompt = json!({"sessionId": "filed-1", "prompt": [{"type": "text", "text": "go"}]});
    call(&mut hub, 2, method::PROMPT, prompt).await;
    tokio::time::sleep(Duration::from_millis(10)).await;

    let sent = methods(&hub, FILED);
    assert_eq!(
        sent[sent.len() - 3..],
        [method::UNARCHIVE, method::RESUME, method::PROMPT],
        "{sent:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn another_session_s_prompt_leaves_a_session_archived_while_its_link_was_down() {
    let mut hub = archived_while_down().await;

    let prompt = json!({"sessionId": "filed-1", "prompt": [{"type": "text", "text": "go"}],
        "_meta": {"sh.uniji/prompt": {"sender": {"sessionId": "own"}}}});
    call(&mut hub, 2, method::PROMPT, prompt).await;

    assert_eq!(sent(&hub, FILED, method::UNARCHIVE), [] as [Value; 0]);
}
