//! A backend that relays other servers: each session and agent reads the server that runs it.
//! `docs/protocol/servers.md`.

use serde_json::json;
use tokio::sync::mpsc;
use uniji_protocol::initialize::SessionCapabilitiesExt as _;

use super::tests::*;
use super::*;
use crate::link::{LineSink, Sending};

/// The server's end of an in-memory link, which lists one session per agent when asked.
#[derive(Debug)]
struct Listing {
    link: mpsc::UnboundedSender<Incoming>,
}

impl LineSink for Listing {
    fn send_line<'a>(&'a mut self, line: &'a str) -> Sending<'a> {
        if let Ok(Envelope::Request { id, method, .. }) = serde_json::from_str(line)
            && method == uniji_protocol::method::LIST_SESSIONS
        {
            let rows = AGENTS
                .iter()
                .map(|agent| {
                    let mut row = row("_sh.uniji/asleep");
                    row.id = (*agent).to_string();
                    row.uniji.adapter = (*agent).to_string();
                    row
                })
                .collect();
            let answer = ListSessionsResponse::new(rows, 1);
            let listed = Envelope::result(id, serde_json::to_value(answer).expect("encodes"));
            let _ = self.link.send(Incoming::Line(
                serde_json::to_string(&listed).expect("encodes"),
            ));
        }
        Box::pin(async { Ok(()) })
    }
}

/// The hub's own agent, one on a relayed server that serves archive and its own home, one on a
/// relayed server that serves nothing optional, and one on a server reached through that one.
const AGENTS: [&str; 4] = ["claude", "full/claude", "lean/claude", "deep/claude"];

fn hub() -> InitializeResponse {
    serde_json::from_value(json!({
        "protocolVersion": 2,
        "info": {"name": "uniji-daemon", "version": "0.0.0"},
        "capabilities": {
            "session": {"delete": {}, "archive": {}, "_meta": {"sh.uniji/worktree": {}}},
            "_meta": {
                "sh.uniji/agents": [
                    {"name": "claude", "command": "c", "backend": "hub"},
                    {"name": "full/claude", "command": "c", "backend": "full"},
                    {"name": "lean/claude", "command": "c", "backend": "lean"},
                    {"name": "deep/claude", "command": "c", "backend": "deep"},
                ],
                "sh.uniji/home": "/hub",
                "sh.uniji/defaultCwd": "/hub/work",
                "sh.uniji/backends": [
                    {"id": "hub", "name": "Hub", "kind": "uniji", "link": "live"},
                    {"id": "full", "name": "Full", "kind": "example", "link": "live",
                     "capabilities": {
                         "session": {"archive": {}},
                         "_meta": {"sh.uniji/home": "/full"},
                     }},
                    {"id": "lean", "name": "Lean", "kind": "example", "link": "live"},
                    {"id": "deep", "name": "Deep", "kind": "example", "link": "live",
                     "via": "lean"},
                ],
            },
        },
        "_meta": {"sh.uniji/initialize": {"profile": "client", "version": "0.1.0"}},
    }))
    .expect("an initialize answer decodes")
}

async fn relaying() -> (Merge, mpsc::UnboundedSender<Incoming>) {
    let (sent, received) = mpsc::unbounded_channel();
    let connection = Connection {
        writer: DaemonWriter::new(Box::new(Listing { link: sent.clone() })),
        lines: LineReader::new(Box::new(Scripted(received))),
        initialized: hub(),
    };
    let mut merge = Merge::new(vec![("local".into(), connection)]);
    settle(
        &mut merge,
        |merge| matches!(merge.list(), ListState::Loaded(rows) if rows.len() == AGENTS.len()),
    )
    .await;
    (merge, sent)
}

fn changed(link: &mpsc::UnboundedSender<Incoming>, backend: &Value) {
    let envelope = Envelope::notification(
        uniji_protocol::notification::BACKEND_CHANGED,
        json!({"backend": backend}),
    );
    let _ = link.send(Incoming::Line(
        serde_json::to_string(&envelope).expect("encodes"),
    ));
}

fn last_known(merge: &Merge) -> Vec<(String, bool)> {
    match merge.list() {
        ListState::Loaded(rows) => rows
            .into_iter()
            .map(|row| (row.key.id, row.last_known))
            .collect(),
        other => panic!("the list is loaded; it reads {other:?}"),
    }
}

#[tokio::test]
async fn a_session_is_offered_what_the_server_running_its_agent_serves() {
    let (merge, _link) = relaying().await;

    let offered = |agent: &str, capability| merge.offers(&key("local", agent), capability);
    assert!(offered("claude", Capability::Archive));
    assert!(offered("claude", Capability::Delete));
    assert!(offered("full/claude", Capability::Archive));
    assert!(
        !offered("full/claude", Capability::Delete),
        "the hub's own delete is not offered on a relayed server's session"
    );
    assert!(!offered("lean/claude", Capability::Archive));
    assert!(!offered("lean/claude", Capability::Delete));
}

#[tokio::test]
async fn a_new_session_reads_the_server_running_its_agent() {
    let (merge, _link) = relaying().await;

    let served = |agent: &str| {
        let served = merge
            .served(&"local".into(), agent)
            .expect("the backend answered");
        (
            served.session_capabilities().worktree(),
            served.home(),
            served.default_cwd(),
        )
    };
    assert_eq!(
        served("claude"),
        (true, Some("/hub".into()), Some("/hub/work".into()))
    );
    assert_eq!(served("full/claude"), (false, Some("/full".into()), None));
    assert_eq!(served("lean/claude"), (false, None, None));
    assert!(merge.served(&"nowhere".into(), "claude").is_none());
}

#[tokio::test]
async fn a_relayed_server_not_live_is_named_and_its_rows_kept() {
    let (mut merge, link) = relaying().await;
    assert_eq!(merge.down(), Vec::new());

    changed(
        &link,
        &json!({"id": "lean", "name": "Lean", "kind": "example", "link": "reconnecting",
                "since": 1, "reason": "the connection closed"}),
    );
    settle(&mut merge, |merge| !merge.down().is_empty()).await;

    let reconnecting = |name: &str, agent: &str| Missing {
        backend: "local".into(),
        relayed: Some(name.to_string()),
        link: LinkState::Reconnecting {
            reason: Some("the connection closed".to_string()),
        },
        agents: vec![agent.to_string()],
    };
    let missing = merge.down();
    assert_eq!(
        missing,
        vec![
            reconnecting("Lean", "lean/claude"),
            reconnecting("Deep", "deep/claude"),
        ],
        "a server reached through one not live takes that one's state"
    );
    assert_eq!(missing[0].name(), "Lean");
    assert_eq!(merge.link(&"local".into()), Some(LinkState::Live));
    assert_eq!(
        last_known(&merge),
        vec![
            ("claude".to_string(), false),
            ("full/claude".to_string(), false),
            ("lean/claude".to_string(), true),
            ("deep/claude".to_string(), true),
        ]
    );

    changed(
        &link,
        &json!({"id": "elsewhere", "name": "Elsewhere", "kind": "example", "link": "down"}),
    );
    changed(
        &link,
        &json!({"id": "lean", "name": "Lean", "kind": "example", "link": "live"}),
    );
    settle(&mut merge, |merge| merge.down().is_empty()).await;
    assert!(
        last_known(&merge).iter().all(|(_, kept)| !kept),
        "an entry the handshake did not list is ignored, and a server back live is current"
    );
}

fn reaching_capabilities() -> AgentCapabilities {
    serde_json::from_value(json!({"_meta": {
        "sh.uniji/backends": [
            {"id": "daemon", "name": "Daemon", "kind": "uniji", "link": "live"},
            {"id": "lean", "name": "Lean", "kind": "example", "link": "down"},
            {"id": "nested", "name": "Nested", "kind": "example", "link": "live", "via": "lean"},
        ],
        "sh.uniji/agents": [
            {"name": "claude", "command": "c", "available": true},
            {"name": "lean/claude", "command": "c", "available": false, "backend": "lean"},
            {"name": "nested/claude", "command": "c", "available": true, "backend": "nested"},
        ],
    }}))
    .expect("capabilities")
}

fn on(id: &str, agent: &str) -> SessionInfo {
    let mut row = row("idle");
    row.id = id.to_string();
    row.uniji.adapter = agent.to_string();
    row
}

#[test]
fn a_session_is_reached_through_its_agents_server_and_each_it_is_reached_via() {
    let reaching = Reaching::of(&reaching_capabilities());

    assert_eq!(reaching.servers("claude"), ["daemon"]);
    assert_eq!(reaching.servers("lean/claude"), ["lean"]);
    assert_eq!(reaching.servers("lean/unadvertised"), ["lean"]);
    assert_eq!(reaching.servers("nested/claude"), ["nested", "lean"]);
    assert_eq!(Reaching::default().servers("claude"), Vec::<String>::new());
}

#[test]
fn a_partial_list_drops_only_what_its_whole_parts_left_out() {
    let mut backend = opened_backend();
    backend.initialized = Some(
        serde_json::from_value(json!({"protocolVersion": 2,
            "info": {"name": "uniji-daemon", "version": "0.0.0"},
            "capabilities": reaching_capabilities()}))
        .expect("an initialize answer decodes"),
    );
    backend.rows = vec![
        on("kept", "claude"),
        on("archived-while-away", "claude"),
        on("on-lean", "lean/claude"),
        on("via-lean", "nested/claude"),
    ];

    backend.listed_in_part(&[on("kept", "claude")], Some(&["lean".to_string()]));

    let ids: Vec<_> = backend.rows.iter().map(|row| row.id.as_str()).collect();
    assert_eq!(ids, ["kept", "on-lean", "via-lean"]);

    backend.rows.push(on("unnamed-list", "claude"));
    backend.listed_in_part(&[], None);
    assert_eq!(
        backend.rows.len(),
        4,
        "a list naming no part keeps every row"
    );
}
