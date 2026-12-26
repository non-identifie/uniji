//! The agent's commands and skills against a daemon: what the open session
//! advertises, offered under `/` and `$`, and sent as prompt text.

use crossterm::event::KeyCode;
use ratatui::layout::Size;
use tokio::sync::broadcast::Receiver;
use tokio::sync::broadcast::error::RecvError;

use uniji_config::DeclaredAdapter;
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::testing::{CancelLog, PromptLog, Wake, harness, waking_stub_runner};
use uniji_protocol::event::Event;
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{NewSessionRequest, NewSessionResponse, SessionState};
use uniji_tui::{Client, Shell};

use crate::support::{Served, draft, press, prompted, serving, settle, write};

const AGENT: &str = "agent";
const WINDOW: Size = Size {
    width: 80,
    height: 24,
};

struct Daemon {
    served: Served,
    events: Receiver<SequencedEvent>,
    wake: Wake,
    prompts: PromptLog,
}

async fn start_daemon() -> Daemon {
    let dir = tempfile::tempdir().expect("temp dir");
    let wake = Wake::new();
    let prompts = PromptLog::new();
    let runner = waking_stub_runner(
        AGENT,
        None,
        CancelLog::new(),
        wake.clone(),
        prompts.clone(),
        None,
    );
    let (state, events) = harness(vec![(AGENT.to_string(), runner)]);

    let adapters = vec![DeclaredAdapter::new(AGENT, "")];
    Daemon {
        served: serving(dir, state, adapters).await,
        events,
        wake,
        prompts,
    }
}

impl Daemon {
    /// A session whose agent has announced `names`, as the daemon's record of
    /// it holds them; the agent's own id for it beside it.
    async fn session_listing(&mut self, names: &[&str]) -> String {
        let request = NewSessionRequest::default().with_adapter(AGENT.to_string());
        let made = self.served.ask(ClientRequest::NewSession(request)).await;
        let session = serde_json::from_value::<NewSessionResponse>(made)
            .expect("decodes")
            .session_id
            .to_string();
        let acp = self
            .served
            .state
            .sessions
            .lock()
            .await
            .get(&session)
            .and_then(|entry| entry.acp_session_id.clone())
            .expect("a made session is bound");
        self.announce(&session, &acp, names).await;
        acp
    }

    async fn announce(&mut self, session: &str, acp: &str, names: &[&str]) {
        self.wake.commands(acp, names).expect("the agent is up");
        loop {
            match self.events.recv().await {
                Ok(event) if matches!(&event.event, Event::SessionCommandsChanged(params) if params.session_id == session) =>
                {
                    return;
                }
                Ok(_) | Err(RecvError::Lagged(_)) => {}
                Err(RecvError::Closed) => panic!("the daemon stopped publishing"),
            }
        }
    }
}

/// Waits until the open session's turn has ended, so a send starts another.
async fn idle(client: &mut Client) {
    settle(client, |shell| {
        !shell.sending()
            && shell
                .open()
                .is_some_and(|row| *row.info.status() == SessionState::Idle)
    })
    .await;
}

fn offered(shell: &Shell) -> Vec<String> {
    shell
        .menu()
        .map(|menu| menu.rows().iter().map(|row| row.name.clone()).collect())
        .unwrap_or_default()
}

fn selected(shell: &Shell) -> Option<String> {
    shell
        .menu()
        .and_then(uniji_tui::Menu::selected)
        .map(|row| row.name.clone())
}

#[tokio::test(flavor = "multi_thread")]
async fn slash_lists_the_advertised_commands() {
    let mut daemon = start_daemon().await;
    let acp = daemon
        .session_listing(&["compact", "review", "$review-pr", "rewind"])
        .await;
    let mut client = daemon.served.open(WINDOW).await;

    write(&mut client, "/");
    assert_eq!(
        offered(client.shell()),
        ["compact", "review", "rewind"],
        "the open snapshot's commands, in the agent's order, and no skill"
    );
    write(&mut client, "re");
    assert_eq!(offered(client.shell()), ["review", "rewind"]);
    press(&mut client, KeyCode::Down);
    press(&mut client, KeyCode::Tab);
    assert_eq!(draft(client.shell()), "/rewind ");
    assert!(client.shell().menu().is_none());
    write(&mut client, "to the start");
    press(&mut client, KeyCode::Enter);
    prompted(&daemon.prompts, &["/rewind to the start"]).await;
    idle(&mut client).await;

    let session = client.shell().open().expect("open").key.id.clone();
    daemon.announce(&session, &acp, &["init", "compact"]).await;
    write(&mut client, "/");
    settle(&mut client, |shell| offered(shell) == ["init", "compact"]).await;
    press(&mut client, KeyCode::Down);
    daemon
        .announce(&session, &acp, &["review", "compact"])
        .await;
    settle(&mut client, |shell| offered(shell) == ["review", "compact"]).await;
    assert_eq!(
        selected(client.shell()).as_deref(),
        Some("compact"),
        "the selection follows its name"
    );

    write(&mut client, "cx");
    assert!(client.shell().menu().is_none(), "nothing matches");
    press(&mut client, KeyCode::Backspace);
    assert_eq!(offered(client.shell()), ["compact"]);
    press(&mut client, KeyCode::Esc);
    assert!(client.shell().menu().is_none());
    write(&mut client, "ompact");
    assert!(client.shell().menu().is_none(), "spelt in full");
    press(&mut client, KeyCode::Enter);
    prompted(&daemon.prompts, &["/rewind to the start", "/compact"]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn dollar_lists_the_skills() {
    let mut daemon = start_daemon().await;
    daemon
        .session_listing(&["review", "$receiving-code-review", "$review-pr"])
        .await;
    let mut client = daemon.served.open(WINDOW).await;

    write(&mut client, "fix $");
    assert_eq!(
        offered(client.shell()),
        ["receiving-code-review", "review-pr"],
        "the skills, without their `$`, and no command"
    );
    write(&mut client, "rev");
    assert_eq!(
        offered(client.shell()),
        ["review-pr", "receiving-code-review"]
    );
    press(&mut client, KeyCode::Enter);
    assert_eq!(draft(client.shell()), "fix $review-pr ");
    write(&mut client, "first");
    press(&mut client, KeyCode::Enter);
    prompted(&daemon.prompts, &["fix $review-pr first"]).await;
}
