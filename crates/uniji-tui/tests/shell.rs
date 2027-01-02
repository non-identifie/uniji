//! The shell against a daemon on a real Unix socket, and its keymap against its palette.

use std::sync::Arc;
use std::time::Duration;

use crossterm::event::{KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use serde_json::{Value, json};
use tokio::net::UnixStream;
use tokio::runtime::Runtime;

use uniji_client::backends::{Connectors, Declared};
use uniji_client::daemon::Wanted;
use uniji_client::hub::Relays;
use uniji_client::merge::ListState;
use uniji_client::{ChannelLink, Incoming, Link};
use uniji_config::{BackendKind, Credential};
use uniji_daemon::ipc;
use uniji_daemon::testing::{harness_with_specs, named_failing_runner};
use uniji_protocol::initialize::{AdvertisedAgent, Implementation};
use uniji_tui::keymap::{Action, KEYMAP};
use uniji_tui::{Client, LOCAL, Shell};

use crate::daemon::PLAIN;
use crate::support::settle;

struct TestDaemon {
    instance: uniji_config::Instance,
    /// What it advertises.
    wanted: Wanted,
    /// A runtime of its own, so stopping it closes every connection, as a
    /// daemon that dies does.
    runtime: Option<Runtime>,
    _dir: tempfile::TempDir,
}

impl TestDaemon {
    fn stop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

impl Drop for TestDaemon {
    fn drop(&mut self) {
        self.stop();
    }
}

async fn start_daemon() -> TestDaemon {
    start_daemon_on(vec![AdvertisedAgent::new("default", "stub-command")]).await
}

async fn start_daemon_on(specs: Vec<AdvertisedAgent>) -> TestDaemon {
    let dir = tempfile::tempdir().expect("temp dir");
    let instance = uniji_config::Instance::at(dir.path());
    let runtime = serve(&instance, &specs).await;
    TestDaemon {
        instance,
        wanted: Wanted {
            client: Implementation::new("test-client", "0"),
            adapters: crate::support::declared(&specs),
            settings: Vec::new(),
        },
        runtime: Some(runtime),
        _dir: dir,
    }
}

async fn serve(instance: &uniji_config::Instance, specs: &[AdvertisedAgent]) -> Runtime {
    let socket = instance.socket();
    let _ = std::fs::remove_file(&socket);

    let runtime = Runtime::new().expect("a runtime");
    let advertised = specs.to_vec();
    let path = socket.clone();
    runtime.spawn(async move {
        let adapters = vec![("default".to_string(), named_failing_runner("never started"))];
        let (state, _events) = harness_with_specs(adapters, advertised);
        let _ = ipc::serve(path, state).await;
    });
    for _ in 0..100 {
        if UnixStream::connect(&socket).await.is_ok() {
            return runtime;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    runtime.shutdown_background();
    panic!("the daemon did not bind {}", socket.display());
}

#[tokio::test(flavor = "multi_thread")]
async fn connects_to_the_local_daemon() {
    let mut daemon = start_daemon().await;

    let mut client = Client::connect(&daemon.instance, &daemon.wanted)
        .await
        .expect("connects");
    settle(&mut client, |shell| {
        matches!(shell.reading().list, ListState::Loaded(_))
    })
    .await;
    assert_eq!(client.shell().reading().down, []);

    let still_live = tokio::time::timeout(Duration::from_millis(200), client.changed()).await;
    assert!(
        still_live.is_err(),
        "the merge changed under a running daemon with no session"
    );

    daemon.stop();
    settle(&mut client, |shell| !shell.reading().down.is_empty()).await;
    let down = &client.shell().reading().down;
    assert_eq!(down.len(), 1, "{down:?}");
    assert_eq!(down[0].backend, LOCAL.into());
    assert!(
        down[0].link.is_redialled(),
        "the daemon is dialled again, and never started in its place"
    );
    assert!(
        matches!(client.shell().reading().list, ListState::Loaded(_)),
        "a down link keeps the list it read"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_daemon_running_other_agents_is_opened_with_a_notice() {
    let daemon = crate::daemon::start_daemon().await;
    let made = daemon.session(PLAIN, "notes").await;
    let wanted = Wanted {
        adapters: vec![uniji_config::DeclaredAdapter::new(
            "default",
            "another-command",
        )],
        ..daemon.wanted.clone()
    };

    let mut client = Client::connect(&daemon.instance, &wanted)
        .await
        .expect("its agents are its own to declare");
    settle(&mut client, |shell| !shell.reading().rows().is_empty()).await;

    let reading = client.shell().reading();
    assert_eq!(reading.rows()[0].key.id, made);
    let [offered] = reading.backends.as_slice() else {
        panic!("the local daemon alone is offered: {:?}", reading.backends);
    };
    assert_eq!(
        crate::support::declared(&offered.adapters),
        daemon.wanted.adapters,
        "a new session picks one of the daemon's agents"
    );
    assert!(reading.unapplied);

    let mut applied = Client::connect(&daemon.instance, &daemon.wanted)
        .await
        .expect("connects");
    settle(&mut applied, |shell| !shell.reading().rows().is_empty()).await;
    assert!(!applied.shell().reading().unapplied);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_daemon_that_relays_is_not_said_to_differ() {
    let daemon = crate::daemon::start_daemon().await;
    daemon.session(PLAIN, "notes").await;
    relay_one_agent(&daemon.state);

    let mut client = Client::connect(&daemon.instance, &daemon.wanted)
        .await
        .expect("connects");
    settle(&mut client, |shell| {
        shell.reading().backends.iter().any(|backend| {
            backend
                .adapters
                .iter()
                .any(|agent| agent.name == "other/example")
        })
    })
    .await;

    assert!(!client.shell().reading().unapplied);
}

/// Relays an in-memory server, `other`, advertising one agent.
fn relay_one_agent(state: &uniji_daemon::state::SharedState) {
    const MEMORY: BackendKind = BackendKind::named("memory");
    let connectors = Connectors::new().with(MEMORY, |_: Declared| async {
        let (hub_side, server_side) = ChannelLink::pair();
        tokio::spawn(async move {
            let (mut sink, mut source) = Box::new(server_side).split();
            while let Incoming::Line(line) = source.next_incoming().await {
                let frame: Value = serde_json::from_str(&line).expect("json");
                let Some(id) = frame.get("id") else { continue };
                let result = match frame["method"].as_str() {
                    Some("initialize") => json!({"protocolVersion": 2, "capabilities": {
                        "_meta": {"sh.uniji/agents": [
                            {"name": "example", "command": "example acp", "backend": "core"}
                        ]}
                    }}),
                    _ => json!({"sessions": []}),
                };
                let answer = json!({"jsonrpc": "2.0", "id": id, "result": result});
                if sink.send_line(&answer.to_string()).await.is_err() {
                    return;
                }
            }
        });
        let link: Box<dyn Link> = Box::new(hub_side);
        Ok(link)
    });
    let declared = Declared {
        id: "other".into(),
        backend: serde_json::from_value(json!({"kind": "memory", "address": "other"}))
            .expect("a server table"),
        credential: Credential::default(),
    };
    assert!(
        state
            .relays
            .relay(Relays::new(Arc::new(connectors), vec![declared]))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_daemon_back_with_other_agents_is_reached_again() {
    let mut daemon = start_daemon().await;
    let mut client = Client::connect(&daemon.instance, &daemon.wanted)
        .await
        .expect("connects");
    settle(&mut client, |shell| {
        matches!(shell.reading().list, ListState::Loaded(_))
    })
    .await;
    assert!(!client.shell().reading().unapplied);

    daemon.stop();
    settle(&mut client, |shell| !shell.reading().down.is_empty()).await;
    let upgraded = [AdvertisedAgent::new("default", "stub-command@2")];
    daemon.runtime = Some(serve(&daemon.instance, &upgraded).await);
    settle(&mut client, |shell| shell.reading().down.is_empty()).await;

    let reading = client.shell().reading();
    assert_eq!(reading.backends[0].adapters[0].command, "stub-command@2");
    assert!(reading.unapplied);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_daemon_advertising_no_agents_is_refused_before_any_shell() {
    let daemon = start_daemon_on(Vec::new()).await;
    let wanted = Wanted {
        adapters: vec![uniji_config::DeclaredAdapter::new("default", "a-command")],
        ..daemon.wanted.clone()
    };

    let refused = Client::connect(&daemon.instance, &wanted)
        .await
        .expect_err("it may predate this client");
    assert!(
        refused.to_string().contains("advertises no agents"),
        "{refused}"
    );
}

#[test]
fn every_keymap_entry_has_a_palette_action() {
    for (index, action) in Action::ALL.iter().enumerate() {
        assert!(!action.name().is_empty(), "{action:?}");
        assert!(
            Action::ALL[..index]
                .iter()
                .all(|earlier| earlier.name() != action.name()),
            "{action:?} shares its name"
        );
    }

    let press = |shell: &mut Shell, code| shell.press(KeyEvent::new(code, KeyModifiers::NONE));
    for binding in KEYMAP {
        let mut by_chord = Shell::new();
        by_chord.press(KeyEvent::new(binding.chord.code, binding.chord.modifiers));

        let mut by_name = Shell::new();
        by_name.run(Action::Palette);
        for typed in binding.action.name().chars() {
            press(&mut by_name, KeyCode::Char(typed));
        }
        assert_eq!(
            by_name
                .palette()
                .and_then(|palette| palette.selected(Action::ALL)),
            Some(binding.action),
            "the palette does not name {binding:?}"
        );
        if !Shell::new().offers(binding.action) {
            assert_eq!(by_chord, Shell::new(), "{binding:?} is not offered");
            continue;
        }
        press(&mut by_name, KeyCode::Enter);

        assert_eq!(by_name, by_chord, "{binding:?}");
    }
}

#[test]
fn a_key_release_is_not_a_press() {
    let mut shell = Shell::new();
    shell.press(KeyEvent::new_with_kind(
        KeyCode::Char('c'),
        KeyModifiers::CONTROL,
        KeyEventKind::Release,
    ));
    assert!(!shell.quitting());
}
