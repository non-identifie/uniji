//! Being told against a daemon: a session that starts to need its reader rings
//! once per request, only while the terminal lacks focus, and never under
//! `notifications = "off"`.

use uniji_client::merge::SessionKey;
use uniji_config::Notifications;
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{SessionState, SetSessionTitleRequest};
use uniji_tui::{Client, Focus, LOCAL, Ring, Shell};

use crate::daemon::{ASKING, Daemon, start_daemon};
use crate::support::settle;

fn status(shell: &Shell, id: &str) -> Option<SessionState> {
    shell
        .reading()
        .rows()
        .iter()
        .find(|row| row.key.id == id)
        .map(|row| row.info.status().clone())
}

/// A client reading an idle session of the asking adapter, focused as `focus`.
async fn reading_an_idle_session(daemon: &Daemon, focus: Focus) -> (Client, String) {
    let id = daemon.titled(ASKING, "told", "Told").await;
    let mut client = daemon.served.connect().await;
    client.focus(focus);
    settle(&mut client, |shell| {
        status(shell, &id) == Some(SessionState::Idle)
    })
    .await;
    assert_eq!(client.take_rings(), [], "what is read first rings nothing");
    (client, id)
}

async fn asked(daemon: &Daemon, client: &mut Client, id: &str) {
    daemon.prompt_and_leave(id);
    settle(client, |shell| {
        status(shell, id) == Some(SessionState::RequiresAction)
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_request_rings_once_while_unfocused() {
    let daemon = start_daemon().await;
    let (mut client, id) = reading_an_idle_session(&daemon, Focus::Unfocused).await;
    let told = Ring {
        session: SessionKey {
            backend: LOCAL.into(),
            id: id.clone(),
        },
        notification: Some("Uniji: Told needs you".to_string()),
    };

    asked(&daemon, &mut client, &id).await;
    assert_eq!(client.take_rings(), std::slice::from_ref(&told));
    assert_eq!(client.shell().window_title(), "1 needs you · Uniji");

    daemon
        .served
        .ask(ClientRequest::SetTitle(SetSessionTitleRequest::new(
            id.clone(),
            "Told again".to_string(),
        )))
        .await;
    settle(&mut client, |shell| {
        shell
            .reading()
            .rows()
            .iter()
            .any(|row| row.info.title == "Told again")
    })
    .await;
    client.refresh();
    assert_eq!(client.take_rings(), [], "the same request rings once");

    daemon.cancel(&id).await;
    settle(&mut client, |shell| {
        status(shell, &id) == Some(SessionState::Idle)
    })
    .await;
    assert_eq!(client.take_rings(), []);
    assert_eq!(client.shell().window_title(), "Uniji");

    asked(&daemon, &mut client, &id).await;
    let retold = Ring {
        notification: Some("Uniji: Told again needs you".to_string()),
        ..told
    };
    assert_eq!(client.take_rings(), [retold], "a new request rings again");

    client.focus(Focus::Unreported);
    client.notifying(Notifications::Bell);
    let other = daemon.titled(ASKING, "other", "Other").await;
    settle(&mut client, |shell| {
        status(shell, &other) == Some(SessionState::Idle)
    })
    .await;
    asked(&daemon, &mut client, &other).await;
    assert_eq!(
        client.take_rings(),
        [Ring {
            session: SessionKey {
                backend: LOCAL.into(),
                id: other,
            },
            notification: None,
        }],
        "a terminal that reports no focus is told, and `bell` raises no notification"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn nothing_rings_while_focused() {
    let daemon = start_daemon().await;
    let (mut client, id) = reading_an_idle_session(&daemon, Focus::Focused).await;
    asked(&daemon, &mut client, &id).await;
    assert_eq!(client.take_rings(), []);

    client.focus(Focus::Unfocused);
    client.refresh();
    assert_eq!(
        client.take_rings(),
        [],
        "a request that started while focused is not told later"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn notifications_off_is_silent() {
    let daemon = start_daemon().await;
    let (mut client, id) = reading_an_idle_session(&daemon, Focus::Unfocused).await;
    client.notifying(Notifications::Off);
    asked(&daemon, &mut client, &id).await;
    assert_eq!(client.take_rings(), []);
}
