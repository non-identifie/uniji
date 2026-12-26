//! *Next session that waits* against a daemon: who needs the reader first,
//! then what is unread, wrapping.

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

use uniji_protocol::session::SessionId;
use uniji_tui::keymap::Action;
use uniji_tui::sessions::Section;
use uniji_tui::{Pane, Shell};

use crate::daemon::{ASKING, PLAIN, start_daemon};
use crate::support::settle;

fn press(shell: &mut Shell, code: KeyEvent) {
    shell.press(code);
}

fn open(shell: &Shell) -> Option<SessionId> {
    shell.open().map(|row| row.key.id.clone())
}

#[tokio::test(flavor = "multi_thread")]
async fn the_next_session_that_waits_takes_who_needs_you_then_what_is_unread() {
    let daemon = start_daemon().await;
    let blocked = daemon.session(ASKING, "blocked").await;
    daemon.prompt_and_leave(&blocked);
    let unread = daemon.session(PLAIN, "unread").await;
    daemon.prompt(&unread).await;
    let idle = daemon.session(PLAIN, "idle").await;

    let mut client = daemon.served.connect().await;
    settle(&mut client, |shell| {
        let sections: Vec<Section> = shell.sections().iter().map(|filed| filed.section).collect();
        sections == [Section::NeedsYou, Section::Unread, Section::Idle]
    })
    .await;
    let shell = client.shell_mut();
    let key = |code| KeyEvent::new(code, KeyModifiers::NONE);
    press(shell, key(KeyCode::Down));
    press(shell, key(KeyCode::Down));
    press(shell, key(KeyCode::Enter));
    assert_eq!(open(shell), Some(idle.clone()));

    let chord = KeyEvent::new(KeyCode::Char('t'), KeyModifiers::CONTROL);
    let mut reached = Vec::new();
    for _ in 0..3 {
        press(shell, chord);
        reached.push(open(shell).expect("a session is open"));
    }
    assert_eq!(reached, [blocked.clone(), unread.clone(), blocked.clone()]);
    assert_eq!(shell.front(), Pane::Transcript);

    press(shell, key(KeyCode::Left));
    assert_eq!(shell.front(), Pane::List, "the list forgets the loop");
    press(shell, key(KeyCode::Right));
    shell.run(Action::NextWaiting);
    assert_eq!(open(shell), Some(unread));
}
