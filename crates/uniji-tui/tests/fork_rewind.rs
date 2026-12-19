//! Fork and rewind against a daemon: each is staged on the prompt the
//! transcript's cursor is on, and neither is offered unadvertised.

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::layout::Size;

use uniji_client::merge::Opened;
use uniji_daemon::testing::FixtureRewind;
use uniji_protocol::entry::EntryBody;
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{ForkHistory, OpenSessionRequest};
use uniji_tui::keymap::Action;
use uniji_tui::{Client, Pane, Shell};

use crate::support::{frame, settle};
use crate::transcript::{Daemon, open_first, start_daemon};

const TURNS: [&str; 2] = ["turn one", "turn two"];
/// Wide enough for the footer to hint both actions.
const WIDE: Size = Size {
    width: 120,
    height: 16,
};

fn press(client: &mut Client, code: KeyCode) {
    client.press(KeyEvent::new(code, KeyModifiers::NONE));
}

fn chord(client: &mut Client, letter: char) {
    client.press(KeyEvent::new(KeyCode::Char(letter), KeyModifiers::CONTROL));
}

fn write(client: &mut Client, text: &str) {
    for typed in text.chars() {
        press(client, KeyCode::Char(typed));
    }
}

fn drafted(shell: &Shell) -> String {
    shell
        .draft()
        .map(|draft| draft.text().to_string())
        .unwrap_or_default()
}

fn loaded(shell: &Shell) -> bool {
    matches!(shell.transcript(), Some(Opened::Loaded(_)))
}

fn prompts_read(shell: &Shell) -> Vec<String> {
    let Some(Opened::Loaded(read)) = shell.transcript() else {
        return Vec::new();
    };
    read.entries()
        .iter()
        .filter(|entry| matches!(entry.body, EntryBody::UserMessage(_)))
        .filter_map(|entry| entry.body.text())
        .collect()
}

async fn prompts_held_by_the_daemon(daemon: &Daemon, id: &str) -> Vec<String> {
    let opened = daemon
        .ask(ClientRequest::OpenSession(OpenSessionRequest {
            session_id: id.to_string(),
            limit: None,
        }))
        .await;
    opened["transcript"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|entry| entry["body"]["sessionUpdate"] == "user_message")
        .filter_map(|entry| entry["body"]["content"][0]["text"].as_str())
        .map(str::to_string)
        .collect()
}

fn footer(shell: &Shell) -> String {
    frame(shell, WIDE).pop().expect("a footer")
}

async fn two_turns_with_the_cursor_on_the_second_prompt(daemon: &Daemon) -> (Client, String) {
    let id = daemon.session().await;
    for prompt in TURNS {
        daemon.prompt(&id, prompt).await;
    }
    let mut client = daemon.connect().await;
    open_first(&mut client).await;
    let shell = client.shell_mut();
    shell.run(Action::Level);
    shell.run(Action::BlockAbove);
    shell.run(Action::BlockAbove);
    assert_eq!(shell.under_cursor().as_deref(), Some(TURNS[1]));
    (client, id)
}

async fn open_the_fork(client: &mut Client, source: &str) {
    settle(client, |shell| {
        shell.open().is_some_and(|row| row.key.id != source) && loaded(shell)
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn fork_starts_a_session_from_the_prompt() {
    let daemon = start_daemon().await;
    daemon.state.fixtures.fork.serve();
    let (mut client, source) = two_turns_with_the_cursor_on_the_second_prompt(&daemon).await;
    write(&mut client, "kept");
    assert!(client.shell().offers(Action::Fork));

    chord(&mut client, 'k');
    assert_eq!(drafted(client.shell()), TURNS[1]);
    assert_eq!(
        client.shell().said().as_deref(),
        Some("Forking with a copy of the chat up to this prompt…")
    );
    assert!(
        !client.shell().offers(Action::Fork),
        "one fork is asked for at a time"
    );

    open_the_fork(&mut client, &source).await;
    let shell = client.shell();
    assert_eq!(
        prompts_read(shell),
        [TURNS[0]],
        "what came before the prompt"
    );
    assert_eq!(drafted(shell), TURNS[1], "the prompt waits to be sent");
    assert_eq!(
        shell.said().as_deref(),
        Some("Forked with a copy of the chat up to this prompt")
    );
    assert_eq!(shell.front(), Pane::Transcript);
    assert_eq!(
        prompts_held_by_the_daemon(&daemon, &source).await,
        TURNS,
        "the source is unchanged"
    );

    client.shell_mut().run(Action::Sessions);
    for step in [KeyCode::Down, KeyCode::Up, KeyCode::Up] {
        if client.shell().selected().map(|row| row.key.id.as_str()) == Some(source.as_str()) {
            break;
        }
        press(&mut client, step);
    }
    press(&mut client, KeyCode::Enter);
    settle(&mut client, |shell| {
        shell.open().is_some_and(|row| row.key.id == source) && loaded(shell)
    })
    .await;
    assert_eq!(
        drafted(client.shell()),
        "kept",
        "the source has its own draft again"
    );
    assert_eq!(client.shell().said(), None);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_fork_keeps_the_text() {
    let daemon = start_daemon().await;
    daemon.state.fixtures.fork.serve();
    daemon.state.fixtures.fork.refuse_next();
    let (mut client, source) = two_turns_with_the_cursor_on_the_second_prompt(&daemon).await;

    chord(&mut client, 'k');
    settle(&mut client, |shell| {
        shell
            .said()
            .is_some_and(|said| said.starts_with("Not forked: "))
    })
    .await;
    let shell = client.shell();
    assert_eq!(drafted(shell), TURNS[1]);
    assert_eq!(
        shell.open().map(|row| row.key.id.clone()),
        Some(source.clone()),
        "no session opens"
    );

    press(&mut client, KeyCode::Enter);
    open_the_fork(&mut client, &source).await;
    assert_eq!(drafted(client.shell()), TURNS[1]);
    assert_eq!(daemon.state.fixtures.fork.received(), 2, "Enter asks again");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_context_fork_is_made_on_send() {
    let daemon = start_daemon().await;
    daemon.state.fixtures.fork.grant(vec![ForkHistory::Context]);
    let (mut client, source) = two_turns_with_the_cursor_on_the_second_prompt(&daemon).await;
    write(&mut client, "kept");

    chord(&mut client, 'k');
    assert_eq!(drafted(client.shell()), TURNS[1]);
    assert_eq!(
        client.shell().said().as_deref(),
        Some("Enter forks with the chat up to this prompt as text · Esc cancels")
    );
    assert_eq!(
        daemon.state.fixtures.fork.received(),
        0,
        "nothing is asked before Enter"
    );

    press(&mut client, KeyCode::Esc);
    assert_eq!(
        drafted(client.shell()),
        "kept",
        "Escape puts the draft back"
    );
    assert_eq!(client.shell().said(), None);

    chord(&mut client, 'k');
    write(&mut client, " again");
    press(&mut client, KeyCode::Enter);
    settle(&mut client, |shell| {
        shell.open().is_some_and(|row| row.key.id != source)
    })
    .await;
    assert_eq!(daemon.state.fixtures.fork.received(), 1);
    let fork = client.shell().open().expect("the fork").key.id.clone();
    assert_eq!(
        prompts_held_by_the_daemon(&daemon, &fork).await,
        [TURNS[0], "turn two again"],
        "the text is the fork's first prompt"
    );
    assert_eq!(drafted(client.shell()), "", "and waits in no composer");
}

#[tokio::test(flavor = "multi_thread")]
async fn rewind_returns_to_the_prompt() {
    let daemon = start_daemon().await;
    daemon.state.fixtures.rewind.serve();
    let (mut client, source) = two_turns_with_the_cursor_on_the_second_prompt(&daemon).await;
    write(&mut client, "kept");
    assert!(client.shell().offers(Action::Rewind));

    chord(&mut client, 'r');
    assert_eq!(drafted(client.shell()), TURNS[1]);
    assert_eq!(
        client.shell().said().as_deref(),
        Some("Enter rewinds, files too · ^R keeps them · Esc cancels")
    );
    chord(&mut client, 'r');
    assert_eq!(
        client.shell().said().as_deref(),
        Some("Enter rewinds, files kept · ^R rewinds them · Esc cancels")
    );
    press(&mut client, KeyCode::Esc);
    assert_eq!(
        drafted(client.shell()),
        "kept",
        "Escape puts the draft back"
    );
    assert_eq!(client.shell().said(), None);
    assert_eq!(
        prompts_held_by_the_daemon(&daemon, &source).await,
        TURNS,
        "nothing is asked before Enter"
    );

    chord(&mut client, 'r');
    for _ in 0.."two".len() {
        press(&mut client, KeyCode::Backspace);
    }
    write(&mut client, "2");
    press(&mut client, KeyCode::Enter);
    assert_eq!(
        client.shell().said().as_deref(),
        Some("Rewinding to before this prompt…")
    );

    settle(&mut client, |shell| {
        prompts_read(shell) == [TURNS[0], "turn 2"] && !shell.sending()
    })
    .await;
    let shell = client.shell();
    assert_eq!(drafted(shell), "kept", "the draft held before is back");
    assert_eq!(shell.said(), None);
    assert_eq!(shell.under_cursor(), None, "the cursor's prompt is gone");
    assert_eq!(
        prompts_held_by_the_daemon(&daemon, &source).await,
        [TURNS[0], "turn 2"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_rewind_keeps_the_text() {
    let daemon = start_daemon().await;
    daemon.state.fixtures.rewind.serve();
    daemon
        .state
        .fixtures
        .rewind
        .next_once(FixtureRewind::Refuse);
    let (mut client, source) = two_turns_with_the_cursor_on_the_second_prompt(&daemon).await;

    chord(&mut client, 'r');
    write(&mut client, " again");
    press(&mut client, KeyCode::Enter);
    settle(&mut client, |shell| {
        shell
            .said()
            .is_some_and(|said| said.starts_with("Not rewound: "))
    })
    .await;
    assert_eq!(drafted(client.shell()), "turn two again");
    assert_eq!(prompts_held_by_the_daemon(&daemon, &source).await, TURNS);

    press(&mut client, KeyCode::Enter);
    settle(&mut client, |shell| {
        prompts_read(shell) == [TURNS[0], "turn two again"] && !shell.sending()
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn neither_is_offered_unadvertised() {
    let daemon = start_daemon().await;
    let (mut client, source) = two_turns_with_the_cursor_on_the_second_prompt(&daemon).await;
    for action in [Action::Rewind, Action::Fork] {
        assert!(!client.shell().offers(action), "{action:?}");
        assert!(!client.shell().offered().contains(&action), "{action:?}");
    }
    let hints = footer(client.shell());
    assert!(
        !hints.contains("rewind") && !hints.contains("fork"),
        "{hints}"
    );

    chord(&mut client, 'r');
    chord(&mut client, 'k');
    press(&mut client, KeyCode::Enter);
    assert_eq!(drafted(client.shell()), "");
    assert_eq!(client.shell().said(), None);
    assert_eq!(daemon.state.fixtures.fork.received(), 0);
    assert_eq!(prompts_held_by_the_daemon(&daemon, &source).await, TURNS);

    let advertising = start_daemon().await;
    advertising.state.fixtures.fork.serve();
    advertising.state.fixtures.rewind.serve();
    let (mut client, _) = two_turns_with_the_cursor_on_the_second_prompt(&advertising).await;
    for action in [Action::Rewind, Action::Fork] {
        assert!(client.shell().offers(action), "{action:?}");
    }
    let hints = footer(client.shell());
    assert!(hints.contains("^R rewind  ^K fork"), "{hints}");

    client.shell_mut().run(Action::BlockBelow);
    assert_ne!(client.shell().under_cursor().as_deref(), Some(TURNS[1]));
    for action in [Action::Rewind, Action::Fork] {
        assert!(
            !client.shell().offers(action),
            "{action:?} acts on a prompt, not on what the agent said"
        );
    }
    press(&mut client, KeyCode::Esc);
    for action in [Action::Rewind, Action::Fork] {
        assert!(
            !client.shell().offers(action),
            "{action:?} with the cursor nowhere"
        );
    }
}
