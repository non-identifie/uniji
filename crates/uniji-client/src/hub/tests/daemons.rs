//! A relayed Uniji daemon: the servers it lists behind itself nest under its id, and one that
//! already reaches this daemon is refused.

use super::*;

/// Renaming a session to it has the daemon report its `bld` server down.
const BEHIND_DOWN: &str = "behind-down";

/// Renaming a session to it has the daemon push its own agent list as changed.
const AGENTS_MOVED: &str = "agents-moved";

/// A daemon listing itself as `far` with `behind` after it, running `claude` itself and
/// `bld/build` on its `bld` server.
fn daemon(behind: Value, received: Received) -> ChannelLink {
    let (hub_side, server_side) = ChannelLink::pair();
    tokio::spawn(async move {
        let (mut sink, mut source) = Box::new(server_side).split();
        while let Incoming::Line(line) = source.next_incoming().await {
            let frame: Value = serde_json::from_str(&line).unwrap();
            received.lock().unwrap().push(frame.clone());
            let Some(id) = frame.get("id").cloned() else {
                continue;
            };
            let mut told = Vec::new();
            let result = match frame["method"].as_str().unwrap_or_default() {
                method::INITIALIZE => {
                    let mut listed = vec![own_backend("far")];
                    listed.extend(behind.as_array().cloned().unwrap_or_default());
                    let mut capabilities = rich();
                    capabilities["_meta"]["sh.uniji/backends"] = Value::Array(listed);
                    capabilities["_meta"]["sh.uniji/agents"] = json!([
                        {"name": "claude", "command": "c", "backend": "far"},
                        {"name": "bld/build", "command": "b", "backend": "bld"},
                    ]);
                    json!({"protocolVersion": 1, "capabilities": capabilities})
                }
                method::LIST_SESSIONS => json!({"sessions": [row("far-1")]}),
                method::SET_TITLE if frame["params"]["title"] == BEHIND_DOWN => {
                    told.push(
                        json!({"jsonrpc": "2.0", "method": notification::BACKEND_CHANGED,
                        "params": {"backend": {"id": "bld", "name": "Builder",
                            "kind": "builder", "link": "down", "reason": "stopped"}}}),
                    );
                    json!({})
                }
                method::SET_TITLE if frame["params"]["title"] == AGENTS_MOVED => {
                    told.push(
                        json!({"jsonrpc": "2.0", "method": notification::AGENTS_CHANGED,
                        "params": {"agents": [{"name": "claude", "command": "c"}]}}),
                    );
                    json!({})
                }
                _ => json!({}),
            };
            let answer = json!({"jsonrpc": "2.0", "id": id, "result": result});
            for line in std::iter::once(answer).chain(told) {
                if sink.send_line(&line.to_string()).await.is_err() {
                    return;
                }
            }
        }
    });
    hub_side
}

fn relaying_desk(behind: Value) -> Hubbed {
    relaying_desk_from(CORE, CORE, behind)
}

/// [`relaying_desk`] from a core listing itself as `core_id`, which a peer nests as `nested`.
fn relaying_desk_from(core_id: &'static str, nested: &str, behind: Value) -> Hubbed {
    let mut received = HashMap::new();
    let core_log = Received::default();
    received.insert(CORE, core_log.clone());
    let desk_log = Received::default();
    received.insert("desk", desk_log.clone());
    let core = Box::new(server(core_id, &[], core_log));
    let connectors = Connectors::new().with(MEMORY, move |_: Declared| {
        let link: Box<dyn Link> = Box::new(daemon(behind.clone(), desk_log.clone()));
        async move { Ok(link) }
    });
    let declared = vec![Declared {
        id: BackendId::from("desk"),
        backend: serde_json::from_value(json!({"kind": "memory", "address": "desk"})).unwrap(),
        credential: Credential::default(),
    }];
    let relays = Relays::new(Arc::new(connectors), declared).nested_as(nested);
    Hubbed::relaying(core, relays, received)
}

fn builder() -> Value {
    json!([{"id": "bld", "name": "Builder", "kind": "builder", "link": "live"}])
}

#[tokio::test]
async fn a_relayed_daemons_servers_and_agents_nest_under_its_id() {
    let mut hub = relaying_desk(builder());

    let accepted = greet(&mut hub).await;
    let (listing, _) = call(&mut hub, 1, method::LIST_SESSIONS, json!({})).await;

    let listed: Vec<_> = accepted
        .pointer(BACKENDS)
        .unwrap()
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| (entry["id"].clone(), entry["via"].clone()))
        .collect();
    assert_eq!(
        listed,
        [
            (json!(CORE), Value::Null),
            (json!("desk"), Value::Null),
            (json!("desk/bld"), json!("desk")),
        ]
    );
    let agents: Vec<_> = accepted
        .pointer(ADVERTISED)
        .unwrap()
        .as_array()
        .unwrap()
        .iter()
        .filter(|agent| agent["name"].as_str().unwrap().starts_with("desk/"))
        .map(|agent| (agent["name"].clone(), agent["backend"].clone()))
        .collect();
    assert_eq!(
        agents,
        [
            (json!("desk/claude"), json!("desk")),
            (json!("desk/bld/build"), json!("desk/bld")),
        ]
    );
    let row = &listing["result"]["sessions"][0];
    assert_eq!(meta_of(row).0, json!("desk/claude"), "{listing}");
}

#[tokio::test]
async fn a_move_behind_a_relayed_daemon_is_passed_on_nested_and_leaves_its_link_live() {
    let mut hub = relaying_desk(builder());
    greet(&mut hub).await;
    call(&mut hub, 1, method::LIST_SESSIONS, json!({})).await;

    hub.send(
        &json!({"jsonrpc": "2.0", "id": 2, "method": method::SET_TITLE,
        "params": {"sessionId": "far-1", "title": BEHIND_DOWN}}),
    )
    .await;
    let moved = backend_changed(&mut hub).await;

    assert_eq!(
        (&moved["id"], &moved["via"], &moved["link"]),
        (&json!("desk/bld"), &json!("desk"), &json!("down"))
    );
    let (accepted, _) = call(&mut hub, 3, method::LIST_AGENTS, Value::Null).await;
    assert!(
        accepted["result"]["agents"]
            .as_array()
            .unwrap()
            .iter()
            .any(|agent| agent["name"] == "desk/claude" && agent["available"] != false),
        "the daemon's own agents still run: {accepted}"
    );
}

#[tokio::test]
async fn a_daemon_that_already_reaches_this_one_is_refused_and_not_dialled_again() {
    for reaching in [CORE.to_string(), format!("attic/{CORE}")] {
        refused_reaching(&reaching).await;
    }
}

async fn refused_reaching(reaching: &str) {
    refused(relaying_desk(
        json!([{"id": reaching, "name": "Uniji", "kind": "uniji",
        "link": "live"}]),
    ))
    .await;
}

#[tokio::test]
async fn a_suffixed_daemon_is_recognised_under_the_plain_id_a_peer_gives_it() {
    for (own, plain, reaching) in [
        ("laptop-daemon", "laptop", "laptop"),
        ("laptop-daemon", "laptop", "attic/laptop"),
        ("build-daemon-daemon", "build-daemon", "build-daemon"),
    ] {
        refused(relaying_desk_from(
            own,
            plain,
            json!([{"id": reaching, "name": "Laptop", "kind": "uniji", "link": "live"}]),
        ))
        .await;
    }
}

#[tokio::test]
async fn another_server_under_either_of_a_daemons_ids_is_not_a_loop() {
    for (own, plain, id, kind) in [
        ("laptop-daemon", "laptop", "laptop", "ahp"),
        ("laptop-daemon", "laptop", "laptop-daemon", "ahp"),
        ("build-daemon", "build-daemon", "build", "uniji"),
    ] {
        let mut hub = relaying_desk_from(
            own,
            plain,
            json!([{"id": id, "name": "Laptop", "kind": kind, "link": "live"}]),
        );

        let accepted = greet(&mut hub).await;

        let listed: Vec<_> = accepted
            .pointer(BACKENDS)
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| (entry["id"].clone(), entry["link"].clone()))
            .collect();
        assert_eq!(
            listed,
            [
                (json!(own), json!("live")),
                (json!("desk"), json!("live")),
                (json!(format!("desk/{id}")), json!("live")),
            ]
        );
    }
}

async fn refused(mut hub: Hubbed) {
    let accepted = greet(&mut hub).await;
    let (listing, _) = call(&mut hub, 1, method::LIST_SESSIONS, json!({})).await;

    let desk = accepted
        .pointer(BACKENDS)
        .unwrap()
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["id"] == "desk")
        .cloned()
        .unwrap();
    assert_eq!(desk["link"], "down", "{desk}");
    assert!(
        desk["reason"].as_str().unwrap().contains("would loop"),
        "{desk}"
    );
    assert_eq!(
        accepted
            .pointer(BACKENDS)
            .unwrap()
            .as_array()
            .unwrap()
            .len(),
        2,
        "nothing behind a refused daemon is listed: {accepted}"
    );
    let asked: Vec<_> = hub.received["desk"]
        .lock()
        .unwrap()
        .iter()
        .map(|frame| frame["method"].clone())
        .collect();
    assert_eq!(asked, [json!(method::INITIALIZE)], "{listing}");
}

#[tokio::test]
async fn a_relayed_daemons_agent_list_is_not_passed_on_as_the_whole_list() {
    let mut hub = relaying_desk(builder());
    greet(&mut hub).await;
    call(&mut hub, 1, method::LIST_SESSIONS, json!({})).await;

    let (_, before) = call(
        &mut hub,
        2,
        method::SET_TITLE,
        json!({"sessionId": "far-1", "title": AGENTS_MOVED}),
    )
    .await;
    let (_, after) = call(&mut hub, 3, method::LIST_SESSIONS, json!({})).await;

    assert!(
        before
            .iter()
            .chain(&after)
            .all(|frame| frame["method"] != notification::AGENTS_CHANGED),
        "{before:?} {after:?}"
    );
}
