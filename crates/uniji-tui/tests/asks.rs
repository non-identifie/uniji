//! The ask card against a daemon: a permission answered with the option
//! picked, a question answered on the card, and a send under a question
//! answering it.

use std::time::Duration;

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::layout::Size;
use serde_json::{Value, json};

use uniji_client::asks::Ask;
use uniji_client::merge::Opened;
use uniji_protocol::session::SessionState;
use uniji_tui::{Client, Shell};

use crate::daemon::{ASKING, Daemon, ELICITING, start_daemon};
use crate::support::settle;

const WINDOW: Size = Size {
    width: 120,
    height: 32,
};

/// A client with a session of `adapter` open on the ask its turn raised.
async fn open_on_an_ask(daemon: &Daemon, adapter: &str) -> Client {
    let id = daemon.titled(adapter, "asks", "Asks").await;
    daemon.prompt_and_leave(&id);
    let mut client = daemon.connect().await;
    client.shell_mut().resize(WINDOW);
    settle(&mut client, |shell| {
        shell
            .selected()
            .is_some_and(|row| *row.info.status() == SessionState::RequiresAction)
    })
    .await;
    press(&mut client, KeyCode::Enter);
    settle(&mut client, |shell| shell.docked().is_some()).await;
    client
}

fn press(client: &mut Client, code: KeyCode) {
    client.press(KeyEvent::new(code, KeyModifiers::NONE));
}

fn write(client: &mut Client, text: &str) {
    for letter in text.chars() {
        press(client, KeyCode::Char(letter));
    }
}

fn draft(shell: &Shell) -> String {
    shell
        .draft()
        .map(|draft| draft.text().to_string())
        .unwrap_or_default()
}

/// The text of each prompt the open transcript holds.
fn prompts(shell: &Shell) -> Vec<String> {
    let Some(Opened::Loaded(read)) = shell.transcript() else {
        return Vec::new();
    };
    read.entries()
        .iter()
        .filter(|entry| {
            serde_json::to_value(&entry.body).expect("encodes")["sessionUpdate"] == "user_message"
        })
        .filter_map(|entry| entry.body.text())
        .collect()
}

async fn once_recorded<T>(read: impl Fn() -> Vec<T>) -> Vec<T> {
    for _ in 0..500 {
        let held = read();
        if !held.is_empty() {
            return held;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    read()
}

async fn questions_answered(daemon: &Daemon) -> Vec<Value> {
    once_recorded(|| daemon.questions.responses())
        .await
        .iter()
        .map(|response| serde_json::to_value(response).expect("encodes"))
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_permission_is_answered_with_the_picked_option() {
    let daemon = start_daemon().await;
    let mut client = open_on_an_ask(&daemon, ASKING).await;
    let Some(Ask::Permission(asked)) = client.shell().docked() else {
        panic!("a permission is docked: {:?}", client.shell().asks());
    };
    let names: Vec<&str> = asked
        .options
        .iter()
        .map(|option| option.name.as_str())
        .collect();
    assert_eq!(names, ["Allow", "Always allow", "Reject"]);

    write(&mut client, "keep this");
    press(&mut client, KeyCode::Tab);
    press(&mut client, KeyCode::Tab);
    press(&mut client, KeyCode::Enter);
    assert_eq!(
        client.shell().docked(),
        None,
        "an ask answered here leaves at once"
    );
    assert_eq!(draft(client.shell()), "keep this", "the draft is kept");

    let selected = once_recorded(|| daemon.permissions.selected()).await;
    assert_eq!(selected, ["always"]);
    settle(&mut client, |shell| shell.asks().is_empty()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_question_is_answered() {
    let daemon = start_daemon().await;
    let mut client = open_on_an_ask(&daemon, ELICITING).await;
    assert!(matches!(client.shell().docked(), Some(Ask::Question(_))));

    press(&mut client, KeyCode::Tab);
    press(&mut client, KeyCode::Enter);
    press(&mut client, KeyCode::Tab);
    press(&mut client, KeyCode::Enter);
    for _ in 0..4 {
        press(&mut client, KeyCode::Tab);
    }
    press(&mut client, KeyCode::Enter);
    write(&mut client, "eu-west");
    for _ in 0..4 {
        press(&mut client, KeyCode::BackTab);
    }
    press(&mut client, KeyCode::Enter);
    assert_eq!(draft(client.shell()), "", "the draft became the answer");
    assert!(
        client.shell().docked().is_some(),
        "the last page does not submit itself"
    );
    press(&mut client, KeyCode::BackTab);
    press(&mut client, KeyCode::BackTab);
    press(&mut client, KeyCode::Enter);
    assert_eq!(client.shell().docked(), None);

    assert_eq!(
        questions_answered(&daemon).await,
        [json!({"action": "accept", "content": {
            "question_0": "Postgres",
            "question_1": ["Redis, not Memcached"],
            "question_2_custom": "eu-west",
        }})]
    );
    settle(&mut client, |shell| shell.asks().is_empty()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_send_under_a_question_answers_it() {
    let daemon = start_daemon().await;
    let mut client = open_on_an_ask(&daemon, ELICITING).await;

    write(&mut client, "Use SQLite");
    press(&mut client, KeyCode::Enter);
    assert_eq!(client.shell().docked(), None);
    assert_eq!(draft(client.shell()), "");
    assert_eq!(
        client.shell().said().as_deref(),
        Some("The question is declined: the prompt goes once the turn ends")
    );

    assert_eq!(
        questions_answered(&daemon).await,
        [json!({"action": "decline"})]
    );
    settle(&mut client, |shell| prompts(shell).len() == 2).await;
    assert_eq!(prompts(client.shell()), ["go", "Use SQLite"]);
}
