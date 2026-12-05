//! The agent's commands and skills against a daemon: what the open session
//! advertises, offered under `/` and `$`, and sent as prompt text.

use std::sync::Arc;
use std::time::Duration;

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::layout::Size;
use tokio::net::UnixStream;
use tokio::sync::broadcast::Receiver;
use tokio::sync::broadcast::error::RecvError;

use uniji_client::daemon::Wanted;
use uniji_client::merge::Opened;
use uniji_daemon::ipc::{self, handle_request};
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{CancelLog, PromptLog, Wake, harness, waking_stub_runner};
use uniji_protocol::event::Event;
use uniji_protocol::initialize::{AdvertisedAgent, Implementation};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{NewSessionRequest, NewSessionResponse, SessionState};
use uniji_tui::{Client, Shell};

use crate::support::settle;

const AGENT: &str = "agent";
const WINDOW: Size = Size {
    width: 80,
    height: 24,
};

struct Daemon {
    instance: uniji_config::Instance,
    wanted: Wanted,
    state: Arc<SharedState>,
    events: Receiver<SequencedEvent>,
    wake: Wake,
    prompts: PromptLog,
    _dir: tempfile::TempDir,
}

async fn start_daemon() -> Daemon {
    let dir = tempfile::tempdir().expect("temp dir");
    let instance = uniji_config::Instance::at(dir.path().join("data"));
    std::fs::create_dir_all(instance.data_dir()).expect("a data dir");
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

    let socket = instance.socket();
    tokio::spawn({
        let path = socket.clone();
        let state = Arc::clone(&state);
        async move {
            let _ = ipc::serve(path, state).await;
        }
    });
    for _ in 0..100 {
        if UnixStream::connect(&socket).await.is_ok() {
            return Daemon {
                instance,
                wanted: Wanted {
                    client: Implementation::new("test-client", "0"),
                    adapters: vec![AdvertisedAgent::new(AGENT, "")],
                    settings: Vec::new(),
                },
                state,
                events,
                wake,
                prompts,
                _dir: dir,
            };
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the daemon did not bind {}", socket.display());
}

impl Daemon {
    /// A session whose agent has announced `names`, as the daemon's record of
    /// it holds them; the agent's own id for it beside it.
    async fn session_listing(&mut self, names: &[&str]) -> String {
        let made = handle_request(
            ClientRequest::NewSession(NewSessionRequest::default().with_adapter(AGENT.to_string())),
            &self.state,
        )
        .await
        .expect("the daemon makes the session");
        let session = serde_json::from_value::<NewSessionResponse>(made)
            .expect("decodes")
            .session_id
            .to_string();
        let acp = self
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

    /// A client with the daemon's one session open, its transcript read.
    async fn open(&self) -> Client {
        let mut client = Client::connect(&self.instance, &self.wanted)
            .await
            .expect("connects");
        settle(&mut client, |shell| shell.selected().is_some()).await;
        client.shell_mut().resize(WINDOW);
        press(&mut client, KeyCode::Enter);
        settle(&mut client, |shell| {
            matches!(shell.transcript(), Some(Opened::Loaded(_)))
        })
        .await;
        client
    }

    /// Waits until the agent was handed `prompts`, in that order.
    async fn prompted(&self, prompts: &[&str]) {
        for _ in 0..500 {
            if self.handed() == prompts {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(self.handed(), prompts);
    }

    fn handed(&self) -> Vec<String> {
        self.prompts
            .prompts()
            .iter()
            .map(|prompt| {
                let blocks = serde_json::to_value(prompt).expect("encodes");
                blocks
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|block| block["text"].as_str())
                    .collect()
            })
            .collect()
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
    let mut client = daemon.open().await;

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
    daemon.prompted(&["/rewind to the start"]).await;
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
    daemon.prompted(&["/rewind to the start", "/compact"]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn dollar_lists_the_skills() {
    let mut daemon = start_daemon().await;
    daemon
        .session_listing(&["review", "$receiving-code-review", "$review-pr"])
        .await;
    let mut client = daemon.open().await;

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
    daemon.prompted(&["fix $review-pr first"]).await;
}
