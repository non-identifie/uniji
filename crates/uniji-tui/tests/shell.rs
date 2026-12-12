//! The shell against a daemon on a real Unix socket, and its keymap against its palette.

use std::time::Duration;

use crossterm::event::{KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use tokio::net::UnixStream;
use tokio::runtime::Runtime;

use uniji_client::daemon::Wanted;
use uniji_client::merge::ListState;
use uniji_daemon::ipc;
use uniji_daemon::testing::{harness_with_specs, named_failing_runner};
use uniji_protocol::initialize::{AdvertisedAgent, Implementation};
use uniji_tui::keymap::{Action, KEYMAP};
use uniji_tui::{Client, LOCAL, Shell};

use crate::support::settle;

struct TestDaemon {
    instance: uniji_config::Instance,
    /// What it advertises, or the staleness check refuses the client.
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
    let dir = tempfile::tempdir().expect("temp dir");
    let instance = uniji_config::Instance::at(dir.path());
    let specs = vec![AdvertisedAgent::new("default", "stub-command")];
    let socket = instance.socket();

    let runtime = Runtime::new().expect("a runtime");
    let advertised = specs.clone();
    let path = socket.clone();
    runtime.spawn(async move {
        let adapters = vec![("default".to_string(), named_failing_runner("never started"))];
        let (state, _events) = harness_with_specs(adapters, advertised);
        let _ = ipc::serve(path, state).await;
    });
    for _ in 0..100 {
        if UnixStream::connect(&socket).await.is_ok() {
            return TestDaemon {
                instance,
                wanted: Wanted {
                    client: Implementation::new("test-client", "0"),
                    adapters: crate::support::declared(&specs),
                    settings: Vec::new(),
                },
                runtime: Some(runtime),
                _dir: dir,
            };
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
        down[0].reconnecting,
        "the daemon is dialled again, and never started in its place"
    );
    assert!(
        matches!(client.shell().reading().list, ListState::Loaded(_)),
        "a down link keeps the list it read"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_daemon_running_other_adapters_is_refused_before_any_shell() {
    let daemon = start_daemon().await;
    let wanted = Wanted {
        adapters: vec![uniji_config::DeclaredAdapter::new(
            "default",
            "another-command",
        )],
        ..daemon.wanted.clone()
    };

    let refused = Client::connect(&daemon.instance, &wanted)
        .await
        .expect_err("the daemon runs other adapters");
    assert!(refused.to_string().contains("other agents"), "{refused}");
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
