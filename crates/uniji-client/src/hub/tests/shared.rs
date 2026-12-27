//! One relayed server shared by two client connections.

use super::*;

/// Where one connection's lines go, and the sessions active on it.
type Connection = (mpsc::UnboundedSender<String>, HashSet<String>);

/// One relayed server, shared by every connection the hub opens to it, that holds which
/// sessions are active on each and sends a prompted session's update to those alone.
#[derive(Clone, Default)]
struct Shared {
    connections: Arc<Mutex<Vec<Connection>>>,
}

impl Shared {
    fn connect(&self) -> ChannelLink {
        let (hub_side, server_side) = ChannelLink::pair();
        let (mut sink, mut source) = Box::new(server_side).split();
        let (lines, mut outgoing) = mpsc::unbounded_channel::<String>();
        let at = {
            let mut connections = self.connections.lock().unwrap();
            connections.push((lines, HashSet::new()));
            connections.len() - 1
        };
        tokio::spawn(async move {
            while let Some(line) = outgoing.recv().await {
                if sink.send_line(&line).await.is_err() {
                    return;
                }
            }
        });
        let connections = self.connections.clone();
        tokio::spawn(async move {
            while let Incoming::Line(line) = source.next_incoming().await {
                let frame: Value = serde_json::from_str(&line).unwrap();
                let session = frame["params"]["sessionId"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string();
                let mut connections = connections.lock().unwrap();
                match frame["method"].as_str().unwrap_or_default() {
                    method::RESUME => {
                        connections[at].1.insert(session.clone());
                    }
                    method::CLOSE => {
                        connections[at].1.remove(&session);
                    }
                    method::PROMPT => {
                        let update = json!({"jsonrpc": "2.0", "method": "session/update",
                            "params": {"sessionId": session, "update": {"sessionUpdate": "notice"}}});
                        for (lines, active) in connections.iter() {
                            if active.contains(&session) {
                                let _ = lines.send(update.to_string());
                            }
                        }
                    }
                    _ => {}
                }
                let rows = json!([row("shared-1")]);
                let result = match frame["method"].as_str().unwrap_or_default() {
                    method::LIST_SESSIONS => json!({"sessions": rows}),
                    method::INITIALIZE => json!({"protocolVersion": 1, "capabilities": rich()}),
                    _ => json!({}),
                };
                let answer = json!({"jsonrpc": "2.0", "id": frame["id"], "result": result});
                let _ = connections[at].0.send(answer.to_string());
            }
        });
        hub_side
    }
}

async fn sharing(relay: &Shared) -> Hubbed {
    let relay = relay.clone();
    let connectors = Connectors::new().with(MEMORY, move |_: Declared| {
        let link: Box<dyn Link> = Box::new(relay.connect());
        async move { Ok(link) }
    });
    let mut received = HashMap::new();
    let log = Received::default();
    received.insert(CORE, log.clone());
    let core = Box::new(server(CORE, &[], log));
    let mut hub = Hubbed::through(core, connectors, &["beta"], received)
        .greeted()
        .await;
    listed(&mut hub).await;
    hub
}

/// Whether a `session/update` reaches `hub` within a moment.
async fn hears(hub: &mut Hubbed) -> bool {
    loop {
        match tokio::time::timeout(Duration::from_millis(200), hub.source.next_incoming()).await {
            Ok(Incoming::Line(line)) => {
                let frame: Value = serde_json::from_str(&line).unwrap();
                if frame["method"] == "session/update" {
                    return true;
                }
            }
            _ => return false,
        }
    }
}

#[tokio::test]
async fn two_clients_each_close_a_relayed_sessions_activity_on_their_own() {
    let relay = Shared::default();
    let mut first = sharing(&relay).await;
    let mut second = sharing(&relay).await;
    let session = json!({"sessionId": "shared-1"});
    call(&mut first, 1, method::RESUME, session.clone()).await;
    call(&mut second, 1, method::RESUME, session.clone()).await;

    let (closed, _) = call(&mut first, 2, method::CLOSE, session.clone()).await;
    assert!(closed.get("result").is_some(), "{closed}");
    let (_, before) = call(
        &mut second,
        2,
        method::PROMPT,
        json!({"sessionId": "shared-1", "prompt": []}),
    )
    .await;

    let second_hears = before
        .iter()
        .any(|frame| frame["method"] == "session/update")
        || hears(&mut second).await;
    assert!(second_hears, "the second client keeps the session active");
    assert!(!hears(&mut first).await, "the first client closed it");
    let still = listed(&mut first).await;
    assert!(
        still.get("result").is_some(),
        "the first client is still connected: {still}"
    );
}
