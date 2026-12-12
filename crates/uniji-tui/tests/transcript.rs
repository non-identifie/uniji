//! The transcript against a daemon: an opened session is read one entry at a
//! time, scrolled, folded by level, and marked read.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::layout::Size;
use serde_json::{Value, json};
use tokio::net::UnixStream;
use tokio::sync::mpsc;

use uniji_client::daemon::Wanted;
use uniji_client::merge::Opened;
use uniji_client::{Incoming, LineSink, LineSource, Link, handshake};
use uniji_daemon::ipc::{self, handle_request};
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{CancelLog, PromptLog, Wake, harness_with_specs, waking_stub_runner};
use uniji_protocol::envelope::Envelope;
use uniji_protocol::initialize::{AdvertisedAgent, Implementation, protocol_version};
use uniji_protocol::prompt::{PromptRequest, PromptRequestExt as _};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{
    NewSessionRequest, NewSessionResponse, OpenSessionRequest, SessionId,
};
use uniji_tui::keymap::Action;
use uniji_tui::sessions::Section;
use uniji_tui::transcript::Level;
use uniji_tui::{Client, FLOOR, Pane, Shell};

use crate::support::{frame, settle};

const ADAPTER: &str = "waking";
const WINDOW: Size = Size {
    width: 80,
    height: FLOOR.height,
};

/// A daemon whose one adapter answers a prompt at once, and says what a case
/// hands its wake outside any prompt.
pub(crate) struct Daemon {
    instance: uniji_config::Instance,
    wanted: Wanted,
    pub(crate) state: Arc<SharedState>,
    wake: Wake,
    _dir: tempfile::TempDir,
}

pub(crate) async fn start_daemon() -> Daemon {
    let dir = tempfile::tempdir().expect("temp dir");
    let instance = uniji_config::Instance::at(dir.path().join("data"));
    std::fs::create_dir_all(instance.data_dir()).expect("a data dir");
    let wake = Wake::new();
    let runner = waking_stub_runner(
        ADAPTER,
        None,
        CancelLog::new(),
        wake.clone(),
        PromptLog::new(),
        None,
    );
    let specs = vec![AdvertisedAgent::new(ADAPTER, "stub-command")];
    let (state, _events) = harness_with_specs(vec![(ADAPTER.to_string(), runner)], specs.clone());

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
                    adapters: crate::support::declared(&specs),
                    settings: Vec::new(),
                },
                state,
                wake,
                _dir: dir,
            };
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the daemon did not bind {}", socket.display());
}

impl Daemon {
    pub(crate) async fn connect(&self) -> Client {
        Client::connect(&self.instance, &self.wanted)
            .await
            .expect("connects")
    }

    pub(crate) async fn ask(&self, request: ClientRequest) -> Value {
        handle_request(request, &self.state)
            .await
            .expect("the daemon serves the request")
    }

    pub(crate) async fn session(&self) -> SessionId {
        let request = NewSessionRequest {
            cwd: Some(std::env::temp_dir()),
            ..NewSessionRequest::default()
        }
        .with_adapter(ADAPTER.to_string());
        let made = self.ask(ClientRequest::NewSession(request)).await;
        serde_json::from_value::<NewSessionResponse>(made)
            .expect("decodes")
            .session_id
            .to_string()
    }

    /// A turn that has ended before this returns: the stub says `hello from
    /// the stub`, then reads a file. The prompt's answer does not wait for the
    /// turn's last record, so the transcript is read until it holds as many
    /// turn ends as prompts.
    pub(crate) async fn prompt(&self, id: &str, text: &str) {
        self.ask(ClientRequest::Prompt(PromptRequest::text(
            id.to_string(),
            text.to_string(),
        )))
        .await;
        let open = || {
            ClientRequest::OpenSession(OpenSessionRequest {
                session_id: id.to_string(),
                limit: None,
            })
        };
        for _ in 0..500 {
            let opened = self.ask(open()).await;
            let kinds: Vec<&str> = opened["transcript"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|entry| entry["body"]["sessionUpdate"].as_str())
                .collect();
            let count = |kind: &str| kinds.iter().filter(|held| **held == kind).count();
            if opened["state"] == "idle" && count("_sh.uniji/turn_end") == count("user_message") {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("the turn `{text}` did not end");
    }

    /// The id the agent knows the session by, which the wake speaks on.
    pub(crate) async fn agent_session(&self, id: &str) -> String {
        self.state
            .sessions
            .lock()
            .await
            .get(id)
            .and_then(|entry| entry.acp_session_id.clone())
            .expect("a minted session is bound")
    }

    /// Sends `update` as the agent, outside any prompt.
    pub(crate) fn raw(&self, agent_session: &str, update: &Value) {
        self.wake
            .raw(agent_session, update)
            .expect("the stub is connected");
    }

    /// Ends the turn the agent opened on its own.
    pub(crate) fn end(&self, agent_session: &str) {
        self.wake.end(agent_session).expect("the stub is connected");
    }

    fn say(&self, agent_session: &str, text: &str) {
        let chunk = json!({
            "sessionUpdate": "agent_message_chunk",
            "content": {"type": "text", "text": text},
        });
        self.wake
            .raw(agent_session, &chunk)
            .expect("the stub is connected");
    }
}

fn press(shell: &mut Shell, code: KeyCode) {
    shell.press(KeyEvent::new(code, KeyModifiers::NONE));
}

fn loaded(shell: &Shell) -> bool {
    matches!(shell.transcript(), Some(Opened::Loaded(_)))
}

/// The transcript's lines as drawn in [`WINDOW`], under its title.
pub(crate) fn body(shell: &Shell) -> Vec<String> {
    let rows = frame(shell, WINDOW);
    rows[2..rows.len() - 1]
        .iter()
        .map(|row| row.trim_end().to_string())
        .collect()
}

pub(crate) fn draws(shell: &Shell, words: &str) -> bool {
    body(shell).iter().any(|row| row.contains(words))
}

/// Whether the transcript the shell read says `words`, drawn or not.
fn holds(shell: &Shell, words: &str) -> bool {
    let Some(Opened::Loaded(read)) = shell.transcript() else {
        return false;
    };
    read.entries()
        .iter()
        .filter_map(|entry| entry.body.text())
        .any(|said| said.contains(words))
}

/// How many lines the title says are under the window.
fn below(shell: &Shell) -> usize {
    let title = &frame(shell, WINDOW)[0];
    title
        .split_whitespace()
        .zip(title.split_whitespace().skip(1))
        .find(|(_, word)| *word == "below")
        .and_then(|(count, _)| count.parse().ok())
        .unwrap_or(0)
}

pub(crate) async fn open_first(client: &mut Client) {
    settle(client, |shell| shell.selected().is_some()).await;
    client.shell_mut().resize(WINDOW);
    press(client.shell_mut(), KeyCode::Enter);
    settle(client, loaded).await;
}

type Sending<'a> = Pin<Box<dyn Future<Output = io::Result<()>> + Send + 'a>>;
type Receiving<'a> = Pin<Box<dyn Future<Output = Incoming> + Send + 'a>>;

/// A link to a backend a case plays itself.
#[derive(Debug)]
struct Played {
    to_backend: mpsc::UnboundedSender<String>,
    from_backend: mpsc::UnboundedReceiver<String>,
}

#[derive(Debug)]
struct PlayedSink(mpsc::UnboundedSender<String>);

#[derive(Debug)]
struct PlayedSource(mpsc::UnboundedReceiver<String>);

impl Link for Played {
    fn split(self: Box<Self>) -> (Box<dyn LineSink>, Box<dyn LineSource>) {
        (
            Box::new(PlayedSink(self.to_backend)),
            Box::new(PlayedSource(self.from_backend)),
        )
    }
}

impl LineSink for PlayedSink {
    fn send_line<'a>(&'a mut self, line: &'a str) -> Sending<'a> {
        let sent = self
            .0
            .send(line.to_string())
            .map_err(|_| io::Error::other("the backend hung up"));
        Box::pin(async move { sent })
    }
}

impl LineSource for PlayedSource {
    fn next_incoming(&mut self) -> Receiving<'_> {
        Box::pin(async move {
            match self.0.recv().await {
                Some(line) => Incoming::Line(line),
                None => Incoming::Closed { reason: None },
            }
        })
    }
}

/// A backend holding one session, which answers each request by its method.
fn played_backend(transcript: Value) -> Played {
    let (to_backend, mut requests) = mpsc::unbounded_channel::<String>();
    let (answers, from_backend) = mpsc::unbounded_channel::<String>();
    tokio::spawn(async move {
        while let Some(line) = requests.recv().await {
            let Ok(Envelope::Request { id, method, .. }) = serde_json::from_str(&line) else {
                continue;
            };
            let result = match method.as_str() {
                "initialize" => json!({
                    "protocolVersion": 2,
                    "info": {"name": "played", "version": "0"},
                    "capabilities": {},
                    "_meta": {"sh.uniji/initialize": {
                        "profile": "client",
                        "version": protocol_version(),
                    }},
                }),
                "session/list" => json!({
                    "sessions": [{
                        "sessionId": "s1",
                        "title": "Played",
                        "_meta": {"sh.uniji/session": {
                            "capabilities": {}, "promptCapabilities": {},
                            "agent": "stub", "createdAt": 0, "state": "idle",
                            "lastError": null,
                        }},
                    }],
                    "_meta": {"sh.uniji/sessionList": {"seq": 1}},
                }),
                "_sh.uniji/session/open" => json!({
                    "sessionId": "s1", "transcript": transcript, "seq": 4,
                    "state": "idle", "pendingPermissions": [], "pendingElicitations": [],
                }),
                _ => json!({}),
            };
            let answer = serde_json::to_string(&Envelope::result(id, result)).expect("encodes");
            if answers.send(answer).is_err() {
                return;
            }
        }
    });
    Played {
        to_backend,
        from_backend,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unreadable_entry_opens_as_a_row() {
    let message = |id: u64, kind: &str, text: &str| {
        json!({
            "id": id, "turn": 0, "recordedAt": 0, "updatedAt": 0,
            "body": {
                "sessionUpdate": kind, "messageId": format!("m{id}"),
                "content": [{"type": "text", "text": text}],
            },
        })
    };
    let transcript = json!([
        message(1, "user_message", "Read what you can"),
        {"id": 2, "turn": 0, "body": {"sessionUpdate": "agent_message", "content": "no id, no list"}},
        {"id": 3, "turn": 0, "body": 7},
        {"id": 4, "turn": 0, "body": {"sessionUpdate": "hologram", "depth": 3}},
        message(5, "agent_message", "The rest is read."),
        {"id": 6, "turn": 0, "body": {"sessionUpdate": "_sh.uniji/turn_end", "stopReason": "end_turn"}},
    ]);
    let connection = handshake(
        played_backend(transcript),
        &Implementation::new("test-client", "0"),
    )
    .await
    .expect("the handshake completes");
    let mut client = Client::over(vec![("played".into(), connection)]);

    open_first(&mut client).await;

    assert_eq!(
        body(client.shell())[..9],
        [
            "  Read what you can",
            " › 3 notes",
            "   □ an entry this client cannot read  agent_message",
            "   □ an entry this client cannot read",
            "   □ an entry this client cannot read  hologram",
            "",
            " The rest is read.",
            "",
            &format!(" {}", "─".repeat(78)),
        ],
        "the open succeeds, and each entry that could not be read says so in its place"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_update_the_daemon_could_not_type_is_a_row() {
    let daemon = start_daemon().await;
    let id = daemon.session().await;
    daemon.prompt(&id, "go").await;
    let agent_session = daemon.agent_session(&id).await;
    daemon
        .wake
        .raw(
            &agent_session,
            &json!({"sessionUpdate": "hologram", "depth": 3}),
        )
        .expect("the stub is connected");

    let mut client = daemon.connect().await;
    open_first(&mut client).await;
    settle(&mut client, |shell| draws(shell, "cannot read")).await;

    assert!(
        draws(
            client.shell(),
            "□ an entry this client cannot read  hologram"
        ),
        "{:#?}",
        body(client.shell())
    );
    assert!(draws(client.shell(), "  go"), "the turn before it is drawn");
}

#[tokio::test(flavor = "multi_thread")]
async fn scroll_holds_its_place_while_a_turn_streams() {
    let daemon = start_daemon().await;
    let id = daemon.session().await;
    for turn in 1..=4 {
        daemon.prompt(&id, &format!("prompt {turn}")).await;
    }
    let agent_session = daemon.agent_session(&id).await;

    let mut client = daemon.connect().await;
    open_first(&mut client).await;
    assert!(
        client.shell().follows(),
        "an opened transcript follows its end"
    );
    assert!(
        draws(client.shell(), "prompt 4"),
        "{:#?}",
        body(client.shell())
    );
    assert!(!draws(client.shell(), "prompt 1"));

    press(client.shell_mut(), KeyCode::PageUp);
    press(client.shell_mut(), KeyCode::Up);
    assert!(!client.shell().follows());
    let held = body(client.shell());
    assert!(
        !held.iter().any(|row| row.contains("prompt 4")),
        "{held:#?}"
    );
    let below_before = below(client.shell());
    assert!(below_before > 0);

    daemon
        .wake
        .start(&agent_session)
        .expect("the stub is connected");
    for line in 1..=6 {
        daemon.say(&agent_session, &format!("\n\nstreamed line {line}"));
    }
    settle(&mut client, |shell| holds(shell, "streamed line 6")).await;
    assert_eq!(
        body(client.shell()),
        held,
        "the lines the reader holds stay where they are as the turn streams under them"
    );
    assert!(
        below(client.shell()) > below_before,
        "the title counts the lines that arrived under the window"
    );

    press(client.shell_mut(), KeyCode::End);
    assert!(
        client.shell().follows(),
        "reaching the end follows it again"
    );
    daemon.say(&agent_session, "\n\nthe newest line");
    settle(&mut client, |shell| draws(shell, "the newest line")).await;
    assert!(draws(client.shell(), "streamed line 6"));

    press(client.shell_mut(), KeyCode::Home);
    assert!(
        draws(client.shell(), "prompt 1"),
        "{:#?}",
        body(client.shell())
    );
    for _ in 0..40 {
        press(client.shell_mut(), KeyCode::PageDown);
    }
    assert!(client.shell().follows(), "so does paging down to it");

    daemon
        .wake
        .end(&agent_session)
        .expect("the stub is connected");
}

#[tokio::test(flavor = "multi_thread")]
async fn fold_levels_change_what_is_drawn() {
    let daemon = start_daemon().await;
    let id = daemon.session().await;
    daemon.prompt(&id, "go").await;

    let mut client = daemon.connect().await;
    open_first(&mut client).await;
    let shell = client.shell_mut();
    assert_eq!(shell.level(), Level::Minimal);

    let drawn = |shell: &Shell, words: &str| draws(shell, words);
    assert!(drawn(shell, " › 1 step"), "{:#?}", body(shell));
    assert!(
        !drawn(shell, "hello from the stub"),
        "a mid-turn message is folded"
    );

    shell.run(Action::Level);
    assert_eq!(shell.level(), Level::Extended);
    assert!(drawn(shell, " › 1 step"));
    assert!(drawn(shell, " hello from the stub"), "{:#?}", body(shell));
    assert!(!drawn(shell, "≡"), "a call stays folded");

    shell.run(Action::Level);
    assert_eq!(shell.level(), Level::Detailed);
    assert!(drawn(shell, " ⌄ 1 step"), "{:#?}", body(shell));
    assert!(drawn(shell, "   ≡ Read src/lib.rs"));
    assert!(!drawn(shell, "fn main() {}"), "a call stays closed");

    shell.press(KeyEvent::new(KeyCode::Char('o'), KeyModifiers::CONTROL));
    assert_eq!(shell.level(), Level::Full);
    assert!(drawn(shell, "1 fn main() {}"), "{:#?}", body(shell));
    assert!(
        frame(shell, WINDOW)[0].contains("full"),
        "the title names the level"
    );

    shell.run(Action::Level);
    assert_eq!(shell.level(), Level::Minimal, "the least follows the most");
    assert!(!drawn(shell, "hello from the stub"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_transcript_read_at_the_front_is_marked_read() {
    let daemon = start_daemon().await;
    let id = daemon.session().await;
    daemon.prompt(&id, "go").await;
    let filed = |shell: &Shell| shell.sections().first().map(|filed| filed.section);

    let mut client = daemon.connect().await;
    settle(&mut client, |shell| filed(shell) == Some(Section::Unread)).await;

    press(client.shell_mut(), KeyCode::Enter);
    settle(&mut client, |shell| filed(shell) == Some(Section::Idle)).await;
    assert!(loaded(client.shell()));

    client.shell_mut().run(Action::Sessions);
    assert_eq!(client.shell().front(), Pane::List);
    daemon.prompt(&id, "again").await;
    settle(&mut client, |shell| filed(shell) == Some(Section::Unread)).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    client.refresh();
    assert_eq!(
        filed(client.shell()),
        Some(Section::Unread),
        "a turn end behind the list is not marked read"
    );

    client.shell_mut().run(Action::Sessions);
    settle(&mut client, |shell| filed(shell) == Some(Section::Idle)).await;
}
