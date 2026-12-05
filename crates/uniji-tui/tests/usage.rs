//! The accounts a daemon reports, read by the client and drawn in the usage view.

use std::time::{SystemTime, UNIX_EPOCH};

use ratatui::Terminal;
use ratatui::backend::TestBackend;
use serde_json::json;

use uniji_client::merge::ListState;
use uniji_protocol::account::{Account, AccountReport, UnavailableReason};
use uniji_tui::keymap::Action;
use uniji_tui::{Capabilities, Shell};
use uniji_usage::source::fake::FakeSource;

use crate::daemon::{start_daemon, start_daemon_reading};
use crate::support::settle;

const DAY: u64 = 24 * 60 * 60 * 1000;

fn now() -> u64 {
    let since = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("after the epoch");
    u64::try_from(since.as_millis()).expect("fits")
}

fn weekly(now: u64) -> Account {
    serde_json::from_value(json!({
        "accountId": "acct_1",
        "provider": "example",
        "providerName": "Example",
        "agents": ["example-agent"],
        "login": "someone@example.com",
        "plan": "Pro",
        "observedAt": now,
        "report": {"status": "available", "windows": [{
            "id": "weekly", "label": "Weekly", "shortLabel": "wk", "primary": true,
            "usedPct": 78, "duration": 7 * DAY, "resetsAt": now + 2 * DAY,
            "level": "warning",
        }], "balances": []},
    }))
    .expect("an account decodes")
}

fn text(shell: &Shell) -> String {
    let mut terminal = Terminal::new(TestBackend::new(120, 24)).expect("a terminal");
    terminal
        .draw(|frame| shell.draw(frame, Capabilities::FLOOR))
        .expect("draws");
    terminal.backend().to_string()
}

fn first_report(shell: &Shell) -> Option<&AccountReport> {
    let accounts = shell.reading().accounts.as_deref()?;
    accounts.first().map(|account| &account.report)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reading_is_drawn() {
    let account = weekly(now());
    let daemon = start_daemon_reading(FakeSource::answering(vec![account.clone()])).await;
    let mut client = daemon.connect().await;
    settle(&mut client, |shell| shell.offers(Action::Usage)).await;

    client.shell_mut().run(Action::Usage);
    assert!(client.shell().showing_usage());
    let drawn = text(client.shell());
    for said in [
        "Example · Pro",
        "Weekly  near limit",
        "78% · ",
        "resets in 2d",
        "esc close",
    ] {
        assert!(drawn.contains(said), "{said}: {drawn}");
    }
    assert!(
        !drawn.contains("someone@example.com"),
        "the login is not drawn"
    );

    let expired = Account {
        report: AccountReport::Unavailable {
            reason: UnavailableReason::Expired,
        },
        ..account
    };
    uniji_daemon::usage::serving(&daemon.state, vec![expired]);
    settle(&mut client, |shell| {
        matches!(first_report(shell), Some(AccountReport::Unavailable { .. }))
    })
    .await;
    let drawn = text(client.shell());
    assert!(drawn.contains("Login expired"), "{drawn}");
    assert!(
        drawn.contains("Sign in to Example again on the server's machine to read this plan."),
        "{drawn}"
    );
    assert!(!drawn.contains("Weekly"), "replaced whole: {drawn}");

    uniji_daemon::usage::serving(&daemon.state, Vec::new());
    settle(&mut client, |shell| !shell.offers(Action::Usage)).await;
    assert!(!client.shell().showing_usage(), "the view closes with it");
    assert!(!text(client.shell()).contains("Usage"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_backend_without_usage_shows_none() {
    let unadvertised = start_daemon().await;
    let advertised_and_empty = start_daemon_reading(FakeSource::answering(Vec::new())).await;
    for (daemon, read) in [
        (unadvertised, None),
        (advertised_and_empty, Some(Vec::new())),
    ] {
        let mut client = daemon.connect().await;
        settle(&mut client, |shell| {
            matches!(shell.reading().list, ListState::Loaded(_))
        })
        .await;
        assert_eq!(
            client.shell().reading().accounts,
            read,
            "no capability reads as none, never as an empty reading"
        );
        assert!(!client.shell().offers(Action::Usage));

        client.shell_mut().run(Action::Usage);
        assert!(!client.shell().showing_usage());
        client.shell_mut().run(Action::Palette);
        let drawn = text(client.shell());
        assert!(drawn.contains("Quit"), "{drawn}");
        assert!(!drawn.contains("Usage"), "{drawn}");
    }
}
