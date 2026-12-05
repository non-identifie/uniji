//! The session list against a daemon: what the merge reads is filed in
//! sections, narrowed by the search, and the archive is reached.

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

use uniji_protocol::session::{SessionId, SessionMark};
use uniji_tui::keymap::Action;
use uniji_tui::sessions::Section;
use uniji_tui::{Pane, Shell};

use crate::daemon::{ASKING, HELD, PLAIN, start_daemon};
use crate::support::settle;

fn filed(shell: &Shell) -> Vec<(Section, Vec<SessionId>)> {
    shell
        .sections()
        .into_iter()
        .map(|filed| {
            let ids = filed.rows.iter().map(|row| row.key.id.clone()).collect();
            (filed.section, ids)
        })
        .collect()
}

fn under(section: Section, ids: &[&SessionId]) -> (Section, Vec<SessionId>) {
    (section, ids.iter().map(|id| (*id).clone()).collect())
}

fn press(shell: &mut Shell, code: KeyCode) {
    shell.press(KeyEvent::new(code, KeyModifiers::NONE));
}

fn type_in(shell: &mut Shell, text: &str) {
    for typed in text.chars() {
        press(shell, KeyCode::Char(typed));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn sections_order_the_rows() {
    let daemon = start_daemon().await;
    let pinned = daemon.session(PLAIN, "pinned").await;
    daemon.mark(&pinned, SessionMark::Pinned).await;
    let blocked = daemon.session(ASKING, "blocked").await;
    daemon.prompt_and_leave(&blocked);
    let working = daemon.session(HELD, "working").await;
    daemon.prompt_and_leave(&working);
    let unread = daemon.session(PLAIN, "unread").await;
    daemon.prompt(&unread).await;
    let idle = daemon.session(PLAIN, "idle").await;
    let parked = daemon.session(PLAIN, "parked").await;
    daemon.mark(&parked, SessionMark::Parked).await;

    let mut client = daemon.connect().await;
    let drawn = vec![
        under(Section::Pinned, &[&pinned]),
        under(Section::NeedsYou, &[&blocked]),
        under(Section::Working, &[&working]),
        under(Section::Unread, &[&unread]),
        under(Section::Idle, &[&idle]),
        under(Section::Parked, &[&parked]),
    ];
    settle(&mut client, |shell| filed(shell) == drawn).await;
    assert_eq!(client.shell().reading().waiting(), 1);
    assert!(
        client
            .shell()
            .reading()
            .rows()
            .iter()
            .all(|row| !row.last_known),
        "a live link's rows are current"
    );

    daemon.held.open();
    settle(&mut client, |shell| {
        filed(shell)[2..4]
            == [
                under(Section::Unread, &[&working, &unread]),
                drawn[4].clone(),
            ]
    })
    .await;

    daemon.mark(&idle, SessionMark::Parked).await;
    daemon.mark(&parked, SessionMark::Unmarked).await;
    settle(&mut client, |shell| {
        filed(shell)[3..]
            == [
                under(Section::Idle, &[&parked]),
                under(Section::Parked, &[&idle]),
            ]
    })
    .await;

    let shell = client.shell_mut();
    assert_eq!(shell.selected().map(|row| &row.key.id), Some(&pinned));
    press(shell, KeyCode::Up);
    assert_eq!(shell.selected().map(|row| &row.key.id), Some(&pinned));
    press(shell, KeyCode::Down);
    assert_eq!(shell.selected().map(|row| &row.key.id), Some(&blocked));
    assert_eq!(shell.open(), None);
    press(shell, KeyCode::Enter);
    assert_eq!(shell.open().map(|row| &row.key.id), Some(&blocked));
    assert_eq!(shell.front(), Pane::Transcript);
    press(shell, KeyCode::Down);
    assert_eq!(
        shell.selected().map(|row| &row.key.id),
        Some(&blocked),
        "the list does not have the keyboard"
    );
    shell.run(Action::Sessions);
    for _ in 0..10 {
        press(shell, KeyCode::Down);
    }
    assert_eq!(shell.selected().map(|row| &row.key.id), Some(&idle));
}

#[tokio::test(flavor = "multi_thread")]
async fn search_narrows_the_list() {
    let daemon = start_daemon().await;
    let in_parser = daemon.titled(ASKING, "parser", "Fix the tokens").await;
    daemon.prompt_and_leave(&in_parser);
    let about_parser = daemon.titled(PLAIN, "site", "Parser spike").await;
    let neither = daemon.titled(PLAIN, "notes", "Release notes").await;
    let archived = daemon.titled(PLAIN, "attic", "Old PARSER plan").await;
    daemon.archive(&archived).await;

    let mut client = daemon.connect().await;
    settle(&mut client, |shell| {
        filed(shell).first() == Some(&under(Section::NeedsYou, &[&in_parser]))
            && shell.reading().rows().len() == 4
    })
    .await;
    let idle: Vec<SessionId> = filed(client.shell())[1].1.clone();
    assert_eq!(idle.len(), 2, "{idle:?}");
    assert!(idle.contains(&about_parser) && idle.contains(&neither));

    let shell = client.shell_mut();
    shell.run(Action::Search);
    assert_eq!(shell.query(), Some(""));
    assert_eq!(filed(shell).len(), 2, "a blank query keeps everything");
    type_in(shell, " pArSeR ");
    let narrowed = vec![
        under(Section::NeedsYou, &[&in_parser]),
        under(Section::Idle, &[&about_parser]),
    ];
    assert_eq!(filed(shell), narrowed, "matches keep their sections");

    shell.run(Action::Archive);
    let with_archive = [
        narrowed.clone(),
        vec![under(Section::Archived, &[&archived])],
    ]
    .concat();
    assert_eq!(filed(shell), with_archive);
    shell.run(Action::Archive);

    let arriving = daemon.titled(PLAIN, "parser-tests", "Golden files").await;
    let other = daemon.titled(PLAIN, "elsewhere", "Unrelated").await;
    settle(&mut client, |shell| shell.reading().rows().len() == 6).await;
    let shell = client.shell_mut();
    let idle: Vec<SessionId> = filed(shell)[1].1.clone();
    assert_eq!(idle.len(), 2, "{idle:?}");
    assert!(idle.contains(&arriving) && !idle.contains(&other));

    press(shell, KeyCode::Down);
    press(shell, KeyCode::Enter);
    assert!(
        shell.open().is_some_and(|row| idle.contains(&row.key.id)),
        "the arrows and Enter reach the list while the search has the keyboard"
    );
    shell.run(Action::Search);
    assert_eq!(
        shell.query(),
        Some(" pArSeR "),
        "the search comes back to the front"
    );
    assert_eq!(shell.front(), Pane::List);

    for _ in 0..3 {
        press(shell, KeyCode::Backspace);
    }
    type_in(shell, "x");
    assert_eq!(shell.query(), Some(" pArSx"));
    assert_eq!(filed(shell), [], "a query no session holds lists none");

    press(shell, KeyCode::Esc);
    assert_eq!(shell.query(), None);
    assert_eq!(
        filed(shell).iter().map(|(_, ids)| ids.len()).sum::<usize>(),
        5
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_archive_is_reached() {
    let daemon = start_daemon().await;
    let kept = daemon.session(PLAIN, "kept").await;
    let filed_away = daemon.session(PLAIN, "filed-away").await;
    daemon.archive(&filed_away).await;

    let mut client = daemon.connect().await;
    settle(&mut client, |shell| shell.reading().rows().len() == 2).await;
    assert_eq!(filed(client.shell()), [under(Section::Idle, &[&kept])]);
    assert!(!client.shell().archive_listed());

    client.shell_mut().run(Action::Archive);
    assert!(client.shell().archive_listed());
    assert_eq!(
        filed(client.shell()),
        [
            under(Section::Idle, &[&kept]),
            under(Section::Archived, &[&filed_away]),
        ]
    );

    daemon.archive(&kept).await;
    settle(&mut client, |shell| {
        filed(shell) == [under(Section::Archived, &[&kept, &filed_away])]
    })
    .await;

    let shell = client.shell_mut();
    press(shell, KeyCode::Down);
    press(shell, KeyCode::Enter);
    assert_eq!(shell.open().map(|row| &row.key.id), Some(&filed_away));
    assert_eq!(
        shell.open().and_then(|row| row.info.archived),
        Some(true),
        "opening it leaves it archived"
    );

    daemon.unarchive(&filed_away).await;
    settle(&mut client, |shell| {
        filed(shell)
            == [
                under(Section::Idle, &[&filed_away]),
                under(Section::Archived, &[&kept]),
            ]
    })
    .await;
    assert_eq!(
        client.shell().open().map(|row| &row.key.id),
        Some(&filed_away),
        "a session that moves stays open"
    );

    daemon.unarchive(&kept).await;
    settle(&mut client, |shell| {
        filed(shell).last() == Some(&under(Section::Archived, &[]))
    })
    .await;

    client.shell_mut().run(Action::Archive);
    assert_eq!(filed(client.shell()).len(), 1);
    assert_eq!(filed(client.shell())[0].0, Section::Idle);
}

#[test]
fn a_session_that_leaves_the_list_is_no_longer_open() {
    let staying = crate::support::session("Staying", &serde_json::json!({}));
    let leaving = crate::support::session("Leaving", &serde_json::json!({}));
    let mut shell = Shell::new();
    shell.read(crate::support::loaded(vec![
        leaving.clone(),
        staying.clone(),
    ]));
    press(&mut shell, KeyCode::Enter);
    assert_eq!(shell.open(), Some(&leaving));
    assert_eq!(shell.front(), Pane::Transcript);

    shell.read(crate::support::loaded(vec![
        leaving.clone(),
        staying.clone(),
    ]));
    assert_eq!(shell.open(), Some(&leaving), "a reading that keeps it");

    shell.read(crate::support::loaded(vec![staying.clone()]));
    assert_eq!(shell.open(), None);
    assert_eq!(shell.front(), Pane::List);
    assert_eq!(shell.selected(), Some(&staying));
}
