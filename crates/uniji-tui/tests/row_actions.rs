//! A row's actions against a daemon: archive, delete and rename reach the
//! session's backend, and the row moves on the backend's push.

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

use uniji_protocol::session::SessionId;
use uniji_tui::keymap::Action;
use uniji_tui::sessions::Section;
use uniji_tui::{Client, Shell};

use crate::daemon::{PLAIN, start_daemon};
use crate::support::{loaded, session, settle};

fn section_of(shell: &Shell, id: &SessionId) -> Option<Section> {
    shell
        .sections()
        .into_iter()
        .find(|filed| filed.rows.iter().any(|row| row.key.id == *id))
        .map(|filed| filed.section)
}

fn press(client: &mut Client, code: KeyCode) {
    client.press(KeyEvent::new(code, KeyModifiers::NONE));
}

fn type_in(client: &mut Client, text: &str) {
    for typed in text.chars() {
        press(client, KeyCode::Char(typed));
    }
}

fn run_from_the_palette(client: &mut Client, action: Action) {
    client.press(KeyEvent::new(KeyCode::Char('p'), KeyModifiers::CONTROL));
    type_in(client, action.name());
    press(client, KeyCode::Enter);
    assert!(client.shell().palette().is_none(), "{action:?} ran");
}

#[tokio::test(flavor = "multi_thread")]
async fn archive_moves_the_row() {
    let daemon = start_daemon().await;
    let id = daemon.session(PLAIN, "filed").await;
    let mut client = daemon.connect().await;
    settle(&mut client, |shell| {
        section_of(shell, &id) == Some(Section::Idle)
    })
    .await;
    assert!(!client.shell().offers(Action::RestoreSession));

    run_from_the_palette(&mut client, Action::ArchiveSession);
    settle(&mut client, |shell| shell.sections().is_empty()).await;

    client.shell_mut().run(Action::Archive);
    assert_eq!(section_of(client.shell(), &id), Some(Section::Archived));
    assert!(!client.shell().offers(Action::ArchiveSession));

    run_from_the_palette(&mut client, Action::RestoreSession);
    settle(&mut client, |shell| {
        section_of(shell, &id) == Some(Section::Idle)
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn delete_removes_it() {
    let daemon = start_daemon().await;
    let kept = daemon.session(PLAIN, "kept").await;
    let gone = daemon.session(PLAIN, "gone").await;
    daemon.archive(&gone).await;
    let mut client = daemon.connect().await;
    settle(&mut client, |shell| shell.reading().rows().len() == 2).await;
    assert!(
        !client.shell().offers(Action::DeleteSession),
        "an active session is archived before it is deleted"
    );

    client.shell_mut().run(Action::Archive);
    press(&mut client, KeyCode::Down);
    assert_eq!(
        client.shell().selected().map(|row| &row.key.id),
        Some(&gone)
    );
    run_from_the_palette(&mut client, Action::DeleteSession);
    settle(&mut client, |shell| {
        shell
            .reading()
            .rows()
            .iter()
            .map(|row| &row.key.id)
            .eq([&kept])
    })
    .await;

    let mut fresh = daemon.connect().await;
    settle(&mut fresh, |shell| shell.reading().rows().len() == 1).await;
    assert_eq!(
        section_of(fresh.shell(), &kept),
        Some(Section::Idle),
        "the daemon holds it no more"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn rename_changes_its_title() {
    let daemon = start_daemon().await;
    let id = daemon.titled(PLAIN, "draft", "Draft").await;
    let mut client = daemon.connect().await;
    settle(&mut client, |shell| shell.reading().rows().len() == 1).await;

    run_from_the_palette(&mut client, Action::RenameSession);
    assert_eq!(client.shell().renaming(), Some("Draft"));
    for _ in 0.."Draft".len() {
        press(&mut client, KeyCode::Backspace);
    }
    type_in(&mut client, "Release plan");
    press(&mut client, KeyCode::Enter);
    assert_eq!(client.shell().renaming(), None);

    settle(&mut client, |shell| {
        shell
            .reading()
            .rows()
            .iter()
            .any(|row| row.key.id == id && row.info.title == "Release plan")
    })
    .await;
}

#[test]
fn an_archived_session_is_sent_no_cancel_whatever_its_state_reads() {
    let archived = session(
        "Filed",
        &serde_json::json!({"state": "running", "capabilities": {"cancel": {}}, "archivedAt": 1}),
    );
    let mut shell = Shell::new();
    shell.run(Action::Archive);
    shell.read(loaded(vec![archived]));
    shell.press(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));
    assert!(shell.open().is_some(), "the archived session is open");

    assert!(!shell.offers(Action::CancelTurn));
    shell.run(Action::CancelTurn);
    assert!(shell.take_requests().is_empty(), "a cancel would resume it");
}
