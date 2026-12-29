//! The request card: what the open session's agent waits on a person for,
//! docked over the composer, and dismissing it.

use std::sync::Arc;

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::layout::Size;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::UnixStream;

use uniji_client::asks::Asks;
use uniji_client::merge::{Opened, SessionKey};
use uniji_protocol::initialize::{Implementation, InitializeRequest, ProtocolVersion};
use uniji_tui::keymap::{Action, KEYMAP};
use uniji_tui::sessions::Reading;
use uniji_tui::{Capabilities, Request, Shell};

use crate::daemon::{Daemon, PLAIN, start_daemon};
use crate::frames::{HEIGHT, TURN, drawn, message, permission, press, transcript, turn_end, write};
use crate::support::{loaded, open_first, press as send, session, settle};

const WIDTHS: [u16; 4] = [40, 80, 120, 160];
const REASON: &str = "Pull request 1412 is ready to merge";
const DETAILS: &str = "Checks are green.\n\nDecide: merge now.";

fn long_details() -> String {
    (1..=20)
        .map(|step| format!("- step {step}"))
        .collect::<Vec<_>>()
        .join("\n")
}

fn waiting_reading(state: &str, reason: &str, details: Option<&str>) -> Reading {
    let attention = details.map_or_else(|| json!({}), |details| json!({"details": details}));
    let row = session(
        "Terminal client brief",
        &json!({"state": state, "needsUser": reason, "attention": attention}),
    );
    let key = row.key.clone();
    let mut reading = loaded(vec![row]);
    reading.dismissable.insert(key);
    reading
}

fn opened(reading: Reading, pending: Option<&Value>) -> Shell {
    let mut shell = Shell::new();
    shell.resize(Size {
        width: 80,
        height: HEIGHT,
    });
    shell.read(reading);
    press(&mut shell, KeyCode::Enter);
    let open = shell.open().expect("a session is open").key.clone();
    let read = transcript(&[
        message(1, 0, TURN[0].0, TURN[0].1),
        message(2, 0, TURN[1].0, TURN[1].1),
        turn_end(3, 0, "end_turn"),
    ]);
    let asks = pending.map(|pending| Asks::opened(&open.id, pending, &read));
    shell.read_open(Some((open.clone(), Opened::Loaded(Arc::new(read)))));
    if let Some(asks) = asks {
        shell.read_asks(Some((open, asks)));
    }
    shell
}

fn waiting(details: &str) -> Shell {
    opened(waiting_reading("idle", REASON, Some(details)), None)
}

/// The frame's rows over the composer's rule, from the last rule above it.
fn docked(shell: &Shell, width: u16, height: u16) -> Vec<String> {
    let rows: Vec<String> = drawn(shell, width, height, Capabilities::FLOOR)
        .rows()
        .iter()
        .map(|row| row.trim_end().to_string())
        .collect();
    let above = &rows[..rows.len() - 3];
    let rule = above
        .iter()
        .rposition(|row| row.starts_with(" ──") && row.ends_with('─'))
        .unwrap_or(above.len());
    above[rule..].to_vec()
}

fn text(shell: &Shell, width: u16, height: u16) -> String {
    drawn(shell, width, height, Capabilities::FLOOR).text()
}

fn session_key(shell: &Shell) -> SessionKey {
    shell.open().expect("a session is open").key.clone()
}

fn dismissal(shell: &Shell) -> Request {
    Request::DismissRequest {
        session: session_key(shell),
        reason: REASON.to_string(),
    }
}

#[test]
fn the_card_docks_with_its_reason_details_and_dismiss() {
    let shell = waiting(DETAILS);
    for width in WIDTHS {
        let card = docked(&shell, width, HEIGHT);
        assert!(card[1].starts_with(" ! Needs you"), "{width}: {card:?}");
        assert!(card[1].ends_with("tab to choose"), "{width}: {card:?}");
        let reason = if width == 40 {
            assert_eq!(card[2], format!("   {REASON}"), "{card:?}");
            3
        } else {
            assert!(card[1].contains(REASON), "{width}: {card:?}");
            2
        };
        assert_eq!(
            card[reason..],
            [
                "   Checks are green.",
                "",
                "   Decide: merge now.",
                "   Dismiss"
            ],
            "{width}"
        );
    }
}

#[test]
fn long_details_are_cut_to_six_lines_with_show_more() {
    let shell = waiting(&long_details());
    for width in WIDTHS {
        let card = docked(&shell, width, HEIGHT);
        let steps = card.iter().filter(|row| row.contains("step ")).count();
        assert_eq!(steps, 6, "{width}: {card:?}");
        assert_eq!(
            card.last().expect("items"),
            "   Show more · Dismiss",
            "{width}"
        );
    }
}

#[test]
fn show_more_opens_to_half_the_height_and_says_what_it_leaves() {
    let mut shell = waiting(&long_details());
    press(&mut shell, KeyCode::Tab);
    press(&mut shell, KeyCode::Tab);
    press(&mut shell, KeyCode::Enter);
    let card = docked(&shell, 80, HEIGHT);
    let steps = card.iter().filter(|row| row.contains("step ")).count();
    assert_eq!(steps, 8, "{card:?}");
    assert_eq!(
        card[card.len() - 2],
        "   … 12 more lines: ^E reads it whole"
    );
    assert_eq!(card.last().expect("items"), "   Show less · Dismiss");

    shell.press(KeyEvent::new(KeyCode::Char('e'), KeyModifiers::CONTROL));
    let paged = shell.take_page().expect("the pager is asked for");
    assert!(paged.starts_with(REASON), "{paged}");
    assert!(paged.contains("- step 20"), "{paged}");

    press(&mut shell, KeyCode::Enter);
    assert!(
        docked(&shell, 80, HEIGHT)
            .last()
            .expect("items")
            .starts_with("   Show more")
    );
}

#[test]
fn tab_then_enter_dismisses_whatever_the_draft_holds() {
    for details in [DETAILS.to_string(), long_details()] {
        let mut shell = waiting(&details);
        write(&mut shell, "half a reply");
        press(&mut shell, KeyCode::Tab);
        assert!(text(&shell, 80, HEIGHT).contains("enter to pick"));
        press(&mut shell, KeyCode::Enter);
        assert_eq!(shell.take_requests(), [dismissal(&shell)]);
        assert!(!text(&shell, 80, HEIGHT).contains("Needs you  Pull"));
        assert_eq!(
            shell.draft().expect("a composer").text(),
            "half a reply",
            "the draft is kept"
        );
    }
}

#[test]
fn escape_puts_the_choice_down() {
    let mut shell = waiting(DETAILS);
    write(&mut shell, "hello");
    press(&mut shell, KeyCode::Tab);
    press(&mut shell, KeyCode::Esc);
    assert!(text(&shell, 80, HEIGHT).contains("tab to choose"));
    press(&mut shell, KeyCode::Enter);
    assert!(
        matches!(shell.take_requests().as_slice(), [Request::Prompt { .. }]),
        "Enter sends again"
    );
}

#[test]
fn dismiss_request_is_in_the_palette_with_no_chord() {
    let mut shell = waiting(DETAILS);
    assert!(shell.offered().contains(&Action::DismissRequest));
    assert_eq!(Action::DismissRequest.name(), "Dismiss request");
    assert!(
        KEYMAP
            .iter()
            .all(|binding| binding.action != Action::DismissRequest)
    );
    shell.run(Action::DismissRequest);
    assert_eq!(shell.take_requests(), [dismissal(&shell)]);
    assert!(!shell.offered().contains(&Action::DismissRequest));
}

#[test]
fn a_refused_dismissal_brings_the_card_back_and_says_why() {
    let mut shell = waiting(DETAILS);
    shell.run(Action::DismissRequest);
    let session = session_key(&shell);
    shell.dismissed_request(&session, REASON, Err("the disk is full".to_string()));
    let card = docked(&shell, 80, HEIGHT);
    assert_eq!(card[card.len() - 2], "   Not dismissed: the disk is full");
    assert!(shell.offered().contains(&Action::DismissRequest));
}

#[test]
fn a_new_reason_is_not_dismissed_by_the_choice_made_on_the_old_one() {
    let mut shell = waiting(DETAILS);
    press(&mut shell, KeyCode::Tab);
    shell.read(waiting_reading("idle", "Another thing", Some(DETAILS)));
    assert!(text(&shell, 80, HEIGHT).contains("tab to choose"));
    press(&mut shell, KeyCode::Enter);
    assert_eq!(shell.take_requests(), []);
}

#[test]
fn a_dismissed_reason_shows_again_once_the_row_has_dropped_it() {
    let mut shell = waiting(DETAILS);
    shell.run(Action::DismissRequest);
    let row = session("Terminal client brief", &json!({}));
    shell.read(loaded(vec![row]));
    shell.read(waiting_reading("idle", REASON, Some(DETAILS)));
    assert!(text(&shell, 80, HEIGHT).contains("! Needs you"));
}

#[test]
fn no_card_while_a_turn_runs_nor_for_the_sentence_of_a_held_ask() {
    let running = opened(waiting_reading("running", REASON, Some(DETAILS)), None);
    assert!(!text(&running, 80, HEIGHT).contains("! Needs you"));
    let held = session(
        "Terminal client brief",
        &json!({"needsUser": "A permission waits"}),
    );
    let held = opened(loaded(vec![held]), None);
    assert!(!text(&held, 80, HEIGHT).contains("! Needs you"));
}

#[test]
fn a_session_set_aside_and_asleep_shows_it() {
    let mut reading = waiting_reading("_sh.uniji/asleep", REASON, None);
    if let uniji_client::merge::ListState::Loaded(rows) = &mut reading.list {
        rows[0].info.uniji.mark = uniji_protocol::session::SessionMark::SetAside;
    }
    let shell = opened(reading, None);
    let card = docked(&shell, 80, HEIGHT);
    assert_eq!(card.len(), 3, "the rule, the head and Dismiss: {card:?}");
}

#[test]
fn a_server_that_takes_no_dismissal_gets_no_dismiss() {
    let mut reading = waiting_reading("idle", REASON, Some(DETAILS));
    reading.dismissable.clear();
    let mut shell = opened(reading, None);
    let card = docked(&shell, 80, HEIGHT);
    assert!(!card.join("\n").contains("Dismiss"), "{card:?}");
    assert!(!card[1].contains("tab to choose"), "{card:?}");
    assert!(!shell.offered().contains(&Action::DismissRequest));
    press(&mut shell, KeyCode::Tab);
    press(&mut shell, KeyCode::Enter);
    assert_eq!(shell.take_requests(), []);
}

#[test]
fn above_a_docked_ask_the_request_is_one_line_and_tab_is_the_asks() {
    let pending = permission("p", "Run the tests");
    let pending = json!({"pendingPermissions": [pending]});
    let mut shell = opened(
        waiting_reading("idle", REASON, Some(DETAILS)),
        Some(&pending),
    );
    for width in WIDTHS {
        let rows: Vec<String> = drawn(&shell, width, HEIGHT, Capabilities::FLOOR).rows();
        let at = rows
            .iter()
            .position(|row| row.starts_with(" ! Needs you"))
            .expect("the request's line");
        assert!(rows[at + 1].starts_with(" ──"), "{width}: {rows:?}");
        assert!(rows[at + 2].starts_with(" ? Run the tests"), "{width}");
        assert!(!rows.join("\n").contains("Checks are green"), "{width}");
    }
    press(&mut shell, KeyCode::Tab);
    press(&mut shell, KeyCode::Enter);
    assert!(matches!(
        shell.take_requests().as_slice(),
        [Request::AnswerPermission { .. }]
    ));
}

#[test]
fn a_floor_window_keeps_dismiss_and_three_lines_of_the_transcript() {
    let reason = "word ".repeat(40);
    let shell = opened(
        waiting_reading("idle", reason.trim(), Some(&long_details())),
        None,
    );
    let rows = drawn(&shell, 40, 12, Capabilities::FLOOR).rows();
    let screen = rows.join("\n");
    assert!(screen.contains("Dismiss"), "{screen}");
    assert!(screen.contains("The kitchen is cold."), "{screen}");
}

#[test]
fn a_floor_window_says_a_refusal_and_keeps_dismiss() {
    let mut shell = waiting(&long_details());
    shell.resize(Size {
        width: 40,
        height: 12,
    });
    shell.run(Action::DismissRequest);
    let session = session_key(&shell);
    shell.dismissed_request(&session, REASON, Err("no".to_string()));
    write(&mut shell, "one");
    shell.press(KeyEvent::new(KeyCode::Enter, KeyModifiers::ALT));
    write(&mut shell, "two");
    let screen = text(&shell, 40, 12);
    assert!(screen.contains("Not dismissed: no"), "{screen}");
    assert!(screen.contains("   Dismiss"), "{screen}");
}

#[test]
fn a_long_reason_is_whole_at_forty_columns() {
    let reason = "Decide between merging the branch now and waiting for tonight's full gate";
    let shell = opened(waiting_reading("idle", reason, None), None);
    let card = docked(&shell, 40, HEIGHT);
    let said: Vec<&str> = card[2..card.len() - 1]
        .iter()
        .map(|row| row.trim())
        .collect();
    assert_eq!(said.join(" "), reason);
}

#[test]
fn details_draw_a_link_with_its_address_and_an_image_as_its_link() {
    let shell = waiting("[PR #1412](https://x.test/1412)\n\n![chart](https://x.test/c.png)");
    let screen = text(&shell, 80, HEIGHT);
    assert!(
        screen.contains("PR #1412 (https://x.test/1412)"),
        "{screen}"
    );
    assert!(screen.contains("chart (https://x.test/c.png)"), "{screen}");
}

/// Raises a request as the session's agent does: over the daemon's socket, with its token.
async fn raise(daemon: &Daemon, id: &str) {
    let token = daemon
        .state
        .extensions
        .session_tokens()
        .mint_unkept(id.to_string())
        .expect("a token");
    let calls = [
        json!({
            "jsonrpc": "2.0", "id": 0, "method": "initialize",
            "params": InitializeRequest::new(
                ProtocolVersion::V2,
                Implementation::new("test-agent", "0"),
            ),
        }),
        json!({
            "jsonrpc": "2.0", "id": 1, "method": "_sh.uniji/self/needs_user",
            "params": {"token": token, "reason": REASON, "details": DETAILS},
        }),
    ];
    let socket = UnixStream::connect(daemon.instance.socket())
        .await
        .expect("connects");
    let mut socket = BufReader::new(socket);
    let mut answer = String::new();
    for call in calls {
        socket
            .write_all(format!("{call}\n").as_bytes())
            .await
            .expect("sends");
        answer.clear();
        socket.read_line(&mut answer).await.expect("answers");
    }
    assert!(answer.contains(r#""result":{}"#), "{answer}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dismissal_reaches_the_daemon_and_clears_the_row() {
    let daemon = start_daemon().await;
    let id = daemon.titled(PLAIN, "raises", "Raises").await;
    raise(&daemon, &id).await;
    let mut client = daemon.served.connect().await;
    open_first(
        &mut client,
        Size {
            width: 80,
            height: HEIGHT,
        },
    )
    .await;
    settle(&mut client, |shell| {
        shell.offered().contains(&Action::DismissRequest)
    })
    .await;
    send(&mut client, KeyCode::Tab);
    send(&mut client, KeyCode::Enter);
    settle(&mut client, |shell| {
        shell
            .open()
            .is_some_and(|row| row.info.uniji.needs_user.is_none())
    })
    .await;
}

#[test]
fn nothing_is_dismissed_where_no_item_is_drawn() {
    let mut shell = waiting(DETAILS);
    shell.resize(Size {
        width: 40,
        height: 12,
    });
    shell.run(Action::TerminalReport);
    assert!(!text(&shell, 40, 12).contains("Dismiss"));
    assert!(!shell.offered().contains(&Action::DismissRequest));
    press(&mut shell, KeyCode::Tab);
    press(&mut shell, KeyCode::Enter);
    assert_eq!(shell.take_requests(), []);
}

#[test]
fn a_dismissed_reason_shows_again_after_a_turn() {
    let mut shell = waiting(DETAILS);
    shell.run(Action::DismissRequest);
    shell.read(waiting_reading("running", REASON, Some(DETAILS)));
    shell.read(waiting_reading("idle", REASON, Some(DETAILS)));
    assert!(text(&shell, 80, HEIGHT).contains("! Needs you"));
}

#[test]
fn details_left_no_line_are_still_said_to_be_readable() {
    let reason = "word ".repeat(40);
    let mut shell = opened(
        waiting_reading("idle", reason.trim(), Some(&long_details())),
        None,
    );
    shell.resize(Size {
        width: 40,
        height: 12,
    });
    let screen = text(&shell, 40, 12);
    assert!(screen.contains("Dismiss · ^E reads it whole"), "{screen}");
}

#[test]
fn a_line_too_wide_for_the_card_is_read_in_the_pager() {
    let wide = "cargo nextest run -p uniji-daemon reattach::keeps_the_turn";
    let mut shell = waiting(&format!("```\n{wide}\n```"));
    shell.resize(Size {
        width: 40,
        height: HEIGHT,
    });
    let card = docked(&shell, 40, HEIGHT);
    assert_eq!(
        card.last().expect("items"),
        "   Dismiss · ^E reads it whole"
    );
    shell.press(KeyEvent::new(KeyCode::Char('e'), KeyModifiers::CONTROL));
    assert!(shell.take_page().expect("the pager").contains(wide));
}

#[test]
fn details_draw_an_address_that_is_not_a_web_one() {
    let shell = waiting("[Decision](obsidian://open?file=Decision)");
    let screen = text(&shell, 80, HEIGHT);
    assert!(
        screen.contains("Decision (obsidian://open?file=Decision)"),
        "{screen}"
    );
}

#[test]
fn above_a_docked_ask_a_refusal_takes_the_requests_line() {
    let pending = json!({"pendingPermissions": [permission("p", "Run the tests")]});
    let mut shell = opened(
        waiting_reading("idle", REASON, Some(DETAILS)),
        Some(&pending),
    );
    shell.run(Action::DismissRequest);
    let session = session_key(&shell);
    shell.dismissed_request(&session, REASON, Err("the disk is full".to_string()));
    let screen = text(&shell, 80, HEIGHT);
    assert!(
        screen.contains("! Needs you  Not dismissed: the disk is full"),
        "{screen}"
    );
}
