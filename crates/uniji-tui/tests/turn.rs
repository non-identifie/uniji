//! A running turn against a daemon: cancelled with the draft kept, steered
//! where its session takes a message mid-turn, and a prompt queued behind it
//! otherwise, which goes once the turn ends or comes back to the composer.

use crossterm::event::KeyCode;
use ratatui::layout::Size;

use uniji_client::merge::Opened;
use uniji_daemon::testing::{
    CancelLog, Gate, PromptLog, SteerAnswer, SteerLog, Wake, harness_with_specs, waking_stub_runner,
};
use uniji_protocol::initialize::AdvertisedAgent;
use uniji_tui::{Client, Shell};

use crate::support::{Served, chord, declared, draft, press, prompts, serving, settle, write};

/// Holds every turn until its gate opens, and takes no message mid-turn.
const HELD: &str = "held";
/// Holds every turn until its gate opens, and takes a message mid-turn.
const STEERING: &str = "steering";
const WINDOW: Size = Size {
    width: 120,
    height: 32,
};

struct Daemon {
    served: Served,
    gate: Gate,
    cancels: CancelLog,
    steers: SteerLog,
}

async fn start_daemon() -> Daemon {
    let dir = tempfile::tempdir().expect("temp dir");
    let gate = Gate::closed();
    let cancels = CancelLog::new();
    let steers = SteerLog::answering(SteerAnswer::Injected);
    let runner = |name, steers| {
        waking_stub_runner(
            name,
            Some(gate.clone()),
            cancels.clone(),
            Wake::new(),
            PromptLog::new(),
            steers,
        )
    };
    let adapters = vec![
        (HELD.to_string(), runner(HELD, None)),
        (STEERING.to_string(), runner(STEERING, Some(steers.clone()))),
    ];
    let specs: Vec<AdvertisedAgent> = adapters
        .iter()
        .map(|(name, _)| AdvertisedAgent::new(name, "stub-command"))
        .collect();
    let (state, _events) = harness_with_specs(adapters, specs.clone());

    Daemon {
        served: serving(dir, state, declared(&specs)).await,
        gate,
        cancels,
        steers,
    }
}

impl Daemon {
    /// A client with one idle session of `adapter` open, its first prompt
    /// `first` sent from the composer and its turn left running.
    async fn running(&self, adapter: &str) -> Client {
        self.served.session(adapter, std::env::temp_dir()).await;
        let mut client = self.served.open(WINDOW).await;
        write(&mut client, "first");
        press(&mut client, KeyCode::Enter);
        settle(&mut client, |shell| {
            prompts(shell) == ["first"] && shell.ticking() && !shell.sending()
        })
        .await;
        client
    }
}

/// Whether the open transcript's last turn ended with `reason`.
fn ended(shell: &Shell, reason: &str) -> bool {
    let Some(Opened::Loaded(read)) = shell.transcript() else {
        return false;
    };
    read.entries()
        .iter()
        .any(|entry| serde_json::to_value(&entry.body).expect("encodes")["stopReason"] == reason)
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_leaves_the_draft() {
    let daemon = start_daemon().await;
    let mut client = daemon.running(HELD).await;
    daemon.cancels.holding().await;

    write(&mut client, "half a thought");
    chord(&mut client, 'x');
    assert_eq!(draft(client.shell()), "half a thought");
    assert_eq!(daemon.cancels.cancelled(1).await.len(), 1);
    settle(&mut client, |shell| {
        !shell.ticking() && ended(shell, "cancelled")
    })
    .await;

    assert_eq!(draft(client.shell()), "half a thought", "the draft is left");
    assert_eq!(client.shell().said(), None);
    assert_eq!(prompts(client.shell()), ["first"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn steer_reaches_the_running_turn() {
    let daemon = start_daemon().await;
    let mut client = daemon.running(STEERING).await;

    write(&mut client, "and the tests");
    press(&mut client, KeyCode::Enter);
    assert_eq!(draft(client.shell()), "", "the draft is sent");
    assert_eq!(client.shell().queued(), None, "and not queued");
    settle(&mut client, |shell| {
        prompts(shell) == ["first", "and the tests"] && !shell.sending()
    })
    .await;
    assert!(client.shell().ticking(), "the turn it joined still runs");
    let steered: Vec<String> = daemon
        .steers
        .received()
        .iter()
        .map(|steer| {
            let blocks = serde_json::to_value(&steer.prompt).expect("encodes");
            blocks[0]["text"].as_str().unwrap_or_default().to_string()
        })
        .collect();
    assert_eq!(steered, ["and the tests"]);

    daemon.gate.open();
    settle(&mut client, |shell| !shell.ticking()).await;
    assert_eq!(prompts(client.shell()), ["first", "and the tests"]);
    assert_eq!(client.shell().said(), None);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_queued_prompt_goes_once_the_turn_ends() {
    let daemon = start_daemon().await;
    let mut client = daemon.running(HELD).await;

    write(&mut client, "second");
    press(&mut client, KeyCode::Enter);
    assert_eq!(draft(client.shell()), "");
    write(&mut client, "and third");
    press(&mut client, KeyCode::Enter);
    assert_eq!(
        client.shell().queued(),
        Some("second\n\nand third"),
        "one queued prompt, the later send after the first"
    );
    assert_eq!(prompts(client.shell()), ["first"]);

    daemon.gate.open();
    settle(&mut client, |shell| {
        prompts(shell) == ["first", "second\n\nand third"] && !shell.sending()
    })
    .await;
    assert_eq!(client.shell().queued(), None);
    assert_eq!(draft(client.shell()), "");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unsent_queue_returns_to_the_composer() {
    let daemon = start_daemon().await;
    let mut client = daemon.running(HELD).await;
    daemon.cancels.holding().await;

    write(&mut client, "second");
    press(&mut client, KeyCode::Enter);
    assert_eq!(client.shell().queued(), Some("second"));
    write(&mut client, "typed since");
    chord(&mut client, 'b');
    assert_eq!(client.shell().queued(), None);
    assert_eq!(
        draft(client.shell()),
        "second\n\ntyped since",
        "taken back ahead of what was typed since"
    );

    press(&mut client, KeyCode::Enter);
    assert_eq!(client.shell().queued(), Some("second\n\ntyped since"));
    chord(&mut client, 'x');
    assert_eq!(
        client.shell().queued(),
        None,
        "a cancel takes the queue back"
    );
    assert_eq!(draft(client.shell()), "second\n\ntyped since");
    daemon.cancels.cancelled(1).await;
    settle(&mut client, |shell| {
        !shell.ticking() && ended(shell, "cancelled")
    })
    .await;

    assert_eq!(
        prompts(client.shell()),
        ["first"],
        "nothing queued was sent"
    );
    assert_eq!(draft(client.shell()), "second\n\ntyped since");
    assert_eq!(client.shell().queued(), None);
}
