//! Mode, model and thinking level against a daemon: each set from a chooser
//! the palette opens and named in the footer, and an option the session lacks
//! not offered.

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::layout::Size;

use uniji_client::merge::Opened;
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session_options::SetSessionConfigOptionRequest;
use uniji_tui::keymap::Action;
use uniji_tui::{Client, Shell};

use crate::daemon::{CONFIGURED, Daemon, MODES, PLAIN, start_daemon};
use crate::support::{frame, settle};

const WINDOW: Size = Size {
    width: 120,
    height: 32,
};

const CONTROLS: [Action; 3] = [Action::Mode, Action::Model, Action::ThinkingLevel];

/// A client with a session of `adapter` open, once its first turn has ended.
async fn open_after_a_turn(daemon: &Daemon, adapter: &str) -> Client {
    let id = daemon.titled(adapter, adapter, adapter).await;
    daemon.prompt(&id).await;
    let mut client = daemon.connect().await;
    client.shell_mut().resize(WINDOW);
    settle(&mut client, |shell| {
        shell.selected().is_some_and(|row| {
            row.key.id == id && *row.info.status() == uniji_protocol::session::SessionState::Idle
        })
    })
    .await;
    client.press(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));
    settle(&mut client, |shell| {
        matches!(shell.transcript(), Some(Opened::Loaded(_)))
    })
    .await;
    client
}

fn write(client: &mut Client, text: &str) {
    for letter in text.chars() {
        client.press(KeyEvent::new(KeyCode::Char(letter), KeyModifiers::NONE));
    }
}

/// Runs `action` from the palette by its name, then picks `choice` by typing it.
fn set(client: &mut Client, action: Action, choice: &str) {
    client.press(KeyEvent::new(KeyCode::Char('p'), KeyModifiers::CONTROL));
    write(client, action.name());
    client.press(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));
    assert!(client.shell().choosing(), "{action:?} opens a chooser");
    write(client, choice);
    client.press(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));
    assert!(!client.shell().choosing(), "Enter sets and closes it");
}

fn offered(shell: &Shell) -> Vec<Action> {
    CONTROLS
        .into_iter()
        .filter(|action| shell.offered().contains(action))
        .collect()
}

fn footer(shell: &Shell) -> String {
    frame(shell, WINDOW).pop().expect("a footer")
}

#[tokio::test(flavor = "multi_thread")]
async fn mode_model_and_level_are_set() {
    let daemon = start_daemon().await;

    let mut client = open_after_a_turn(&daemon, CONFIGURED).await;
    settle(&mut client, |shell| {
        shell.controls() == ["Standard", "High"]
    })
    .await;
    let drawn = footer(client.shell());
    assert!(drawn.ends_with(" Standard · High "), "{drawn:?}");

    set(&mut client, Action::Model, "Lite");
    settle(&mut client, |shell| shell.controls() == ["Lite", "Medium"]).await;
    assert!(
        footer(client.shell()).ends_with(" Lite · Medium "),
        "the level the model moved is named, as the reply set it"
    );
    set(&mut client, Action::ThinkingLevel, "Low");
    settle(&mut client, |shell| shell.controls() == ["Lite", "Low"]).await;
    assert_eq!(client.shell().said(), None, "nothing was refused");

    let mut client = open_after_a_turn(&daemon, MODES).await;
    settle(&mut client, |shell| shell.controls() == ["Plan"]).await;
    set(&mut client, Action::Mode, "Normal");
    settle(&mut client, |shell| shell.controls() == ["Normal"]).await;
    assert_eq!(daemon.modes.selected(), ["normal"]);
    assert!(footer(client.shell()).ends_with(" Normal "));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_option_the_session_lacks_is_not_offered() {
    let daemon = start_daemon().await;
    for (adapter, named, settable) in [
        (PLAIN, &[][..], &[][..]),
        (
            CONFIGURED,
            &["Standard", "High"][..],
            &[Action::Model, Action::ThinkingLevel][..],
        ),
        (MODES, &["Plan"][..], &[Action::Mode][..]),
    ] {
        let mut client = open_after_a_turn(&daemon, adapter).await;
        settle(&mut client, |shell| shell.controls() == named).await;
        assert_eq!(offered(client.shell()), settable, "{adapter}");
        for action in CONTROLS
            .into_iter()
            .filter(|action| !settable.contains(action))
        {
            client.shell_mut().run(action);
            assert!(!client.shell().choosing(), "{adapter}: {action:?}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_change_made_elsewhere_is_named() {
    let daemon = start_daemon().await;
    let mut client = open_after_a_turn(&daemon, CONFIGURED).await;
    settle(&mut client, |shell| {
        shell.controls() == ["Standard", "High"]
    })
    .await;
    client.shell_mut().run(Action::Model);
    assert!(client.shell().choosing());

    let session = client
        .shell()
        .open()
        .expect("a session is open")
        .key
        .id
        .clone();
    let set = serde_json::from_value::<SetSessionConfigOptionRequest>(serde_json::json!({
        "sessionId": session, "configId": "model", "type": "id", "value": "large",
    }))
    .expect("a set decodes");
    daemon.ask(ClientRequest::SetConfigOption(set)).await;

    settle(&mut client, |shell| shell.controls() == ["Large", "High"]).await;
    assert!(
        client.shell().choosing(),
        "the chooser stays open, over the new set"
    );
}
