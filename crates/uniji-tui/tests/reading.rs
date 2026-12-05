//! Reading a transcript against a daemon: its search, the cursor on its
//! blocks, a block copied, the whole handed to a pager, and the mouse.

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

use uniji_tui::keymap::Action;
use uniji_tui::transcript::Level;
use uniji_tui::{Client, Shell};

use crate::transcript::{Daemon, draws, open_first, start_daemon};

const TURNS: [&str; 4] = ["turn one", "turn two", "turn three", "turn four"];
const SAID: &str = "hello from the stub";

fn press(shell: &mut Shell, code: KeyCode) {
    shell.press(KeyEvent::new(code, KeyModifiers::NONE));
}

fn chord(shell: &mut Shell, letter: char) {
    shell.press(KeyEvent::new(KeyCode::Char(letter), KeyModifiers::CONTROL));
}

/// A client with a session open whose `prompts` turns have all ended, at the
/// level that draws what the stub says before it reads a file.
async fn opened(daemon: &Daemon, prompts: &[&str]) -> Client {
    let id = daemon.session().await;
    for prompt in prompts {
        daemon.prompt(&id, prompt).await;
    }
    let mut client = daemon.connect().await;
    open_first(&mut client).await;
    client.shell_mut().run(Action::Level);
    client
}

#[tokio::test(flavor = "multi_thread")]
async fn search_moves_to_each_hit() {
    let daemon = start_daemon().await;
    let mut client = opened(&daemon, &TURNS).await;
    let shell = client.shell_mut();

    chord(shell, 's');
    assert_eq!(shell.finding(), Some(""));
    assert_eq!(shell.found(), Some((0, 0)), "nothing typed matches nothing");
    for typed in "HELLO".chars() {
        shell.press(KeyEvent::new(KeyCode::Char(typed), KeyModifiers::SHIFT));
    }
    assert_eq!(shell.found(), Some((4, 4)), "the newest hit first");
    assert!(draws(shell, "turn four"));
    assert_eq!(
        shell.draft().map(|draft| draft.text().to_string()),
        Some(String::new())
    );

    for (hit, turn) in [(3, "turn three"), (2, "turn two"), (1, "turn one")] {
        press(shell, KeyCode::Enter);
        assert_eq!(shell.found(), Some((hit, 4)));
        assert!(draws(shell, turn), "hit {hit} draws {turn}");
    }
    assert!(
        !draws(shell, "turn four"),
        "the window left the newest lines"
    );
    assert!(!shell.follows());

    press(shell, KeyCode::Up);
    assert_eq!(
        shell.found(),
        Some((4, 4)),
        "round from the first to the last"
    );
    press(shell, KeyCode::Down);
    assert_eq!(
        shell.found(),
        Some((1, 4)),
        "and from the last to the first"
    );

    press(shell, KeyCode::Char('z'));
    assert_eq!(shell.found(), Some((0, 0)));
    press(shell, KeyCode::Backspace);
    assert_eq!(shell.found(), Some((4, 4)));

    press(shell, KeyCode::Esc);
    assert_eq!(shell.finding(), None);
    press(shell, KeyCode::Char('x'));
    assert_eq!(
        shell.draft().map(|draft| draft.text().to_string()),
        Some("x".to_string()),
        "the composer has the keyboard back"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_transcript_reaches_the_pager() {
    let daemon = start_daemon().await;
    let mut client = opened(&daemon, &TURNS[..2]).await;
    let shell = client.shell_mut();
    let drawn = shell.transcript_text(80).join("\n");

    chord(shell, 'e');
    let paged = shell
        .take_page()
        .expect("the pager is handed the transcript");
    assert_eq!(shell.take_page(), None, "handed over once");
    for words in ["turn one", "turn two", SAID] {
        assert!(paged.contains(words), "{words}: {paged}");
    }
    assert!(
        paged.lines().count() > drawn.lines().count(),
        "the whole transcript, not the level drawn: {paged}"
    );
    assert!(paged.lines().all(|line| line == line.trim_end()));

    shell.paged(Err("less ended with exit status: 1".to_string()));
    assert_eq!(
        shell.said().as_deref(),
        Some("The pager did not run: less ended with exit status: 1")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_cursor_rests_on_blocks_and_prompts() {
    let daemon = start_daemon().await;
    let mut client = opened(&daemon, &TURNS[..2]).await;
    let shell = client.shell_mut();
    assert_eq!(shell.under_cursor(), None, "it rests nowhere until moved");

    chord(shell, 'u');
    assert_eq!(
        shell.under_cursor().as_deref(),
        Some(SAID),
        "the newest block"
    );
    chord(shell, 'u');
    assert_eq!(shell.under_cursor().as_deref(), Some("turn two"));
    chord(shell, 'u');
    assert_eq!(shell.under_cursor().as_deref(), Some(SAID));
    chord(shell, 'u');
    assert_eq!(shell.under_cursor().as_deref(), Some("turn one"));
    chord(shell, 'u');
    assert_eq!(
        shell.under_cursor().as_deref(),
        Some("turn one"),
        "it stops at the first"
    );
    chord(shell, 'd');
    assert_eq!(shell.under_cursor().as_deref(), Some(SAID));

    shell.run(Action::Level);
    assert_eq!(
        shell.under_cursor().as_deref(),
        Some(SAID),
        "it keeps its block across levels"
    );

    press(shell, KeyCode::Esc);
    assert_eq!(shell.under_cursor(), None);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_cursor_falls_to_the_next_block_drawn() {
    let daemon = start_daemon().await;
    let mut client = opened(&daemon, &TURNS[..2]).await;
    let shell = client.shell_mut();
    while shell.level() != Level::Full {
        shell.run(Action::Level);
    }
    chord(shell, 'u');
    let call = shell.under_cursor().expect("the newest block");
    assert_ne!(call, SAID, "the call the stub made after it spoke");
    assert!(draws_the_cursor_on(shell, &call));

    shell.run(Action::Level);
    assert_eq!(shell.level(), Level::Minimal);
    assert_eq!(shell.under_cursor().as_deref(), Some("turn two"));
    assert!(draws_the_cursor_on(shell, "turn two"));
    chord(shell, 'y');
    assert_eq!(shell.take_copy().as_deref(), Some("turn two"));
}

/// Whether the window marks the first line holding `words` as the cursor's.
fn draws_the_cursor_on(shell: &Shell, words: &str) -> bool {
    let first = words.lines().next().unwrap_or(words);
    crate::transcript::body(shell)
        .iter()
        .find(|row| row.contains(first))
        .is_some_and(|row| row.starts_with('│'))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_block_is_copied_from_the_cursor() {
    let daemon = start_daemon().await;
    let mut client = opened(&daemon, &TURNS[..1]).await;
    let shell = client.shell_mut();

    chord(shell, 'y');
    assert_eq!(
        shell.take_copy().as_deref(),
        Some(SAID),
        "with the cursor nowhere, the newest block"
    );
    chord(shell, 'u');
    chord(shell, 'y');
    let copied = shell.take_copy().expect("a block to copy");
    assert_eq!(copied, "turn one");
    assert_eq!(shell.take_copy(), None, "handed over once");

    shell.copied(copied.clone(), true);
    assert_eq!(shell.said().as_deref(), Some("Copied the block"));
    chord(shell, 'e');
    assert_ne!(
        shell.take_page().as_deref(),
        Some(copied.as_str()),
        "the pager takes the transcript once the copy went through"
    );

    shell.copied(copied.clone(), false);
    assert_eq!(
        shell.said().as_deref(),
        Some("Could not reach the clipboard: ^E opens the block in the pager")
    );
    chord(shell, 'e');
    assert_eq!(
        shell.take_page().as_ref(),
        Some(&copied),
        "the pager takes the block"
    );
    shell.paged(Ok(()));
    chord(shell, 'e');
    assert_eq!(
        shell.take_page(),
        Some(copied),
        "for as long as the composer offers it"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn mouse_capture_is_turned_on_from_the_palette() {
    let daemon = start_daemon().await;
    let mut client = opened(&daemon, &TURNS).await;
    let shell = client.shell_mut();
    assert!(!shell.mouse_captured(), "the terminal selects until asked");

    shell.run(Action::Palette);
    for typed in "mouse".chars() {
        press(shell, KeyCode::Char(typed));
    }
    press(shell, KeyCode::Enter);
    assert!(shell.mouse_captured());

    assert!(shell.follows());
    shell.wheel(true);
    assert!(!shell.follows(), "the wheel scrolls the transcript");
    shell.wheel(false);
    assert!(shell.follows(), "and back to the newest lines");

    shell.run(Action::MouseCapture);
    assert!(!shell.mouse_captured());
}
