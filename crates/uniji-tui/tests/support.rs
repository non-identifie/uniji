//! What the integration cases share: rows a frame can draw without a daemon, a
//! daemon served on a temporary socket, the keys a client is sent, and waiting
//! on it until its shell reads what a case expects.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use ratatui::buffer::Cell;
use ratatui::layout::Size;
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::net::UnixStream;

use uniji_client::daemon::Wanted;
use uniji_client::merge::{ListState, MergedSession, Opened, SessionKey};
use uniji_config::DeclaredAdapter;
use uniji_daemon::ipc::{self, handle_request};
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::PromptLog;
use uniji_protocol::initialize::{AdvertisedAgent, Implementation};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{NewSessionRequest, NewSessionResponse, SessionId};
use uniji_tui::sessions::Reading;
use uniji_tui::{Capabilities, Client, LOCAL, Shell};

/// What a client asks for when the daemon was started on `specs`.
pub(crate) fn declared(specs: &[AdvertisedAgent]) -> Vec<DeclaredAdapter> {
    specs
        .iter()
        .map(|spec| DeclaredAdapter::new(spec.name.clone(), spec.command.clone()))
        .collect()
}

pub(crate) const NOW: u64 = 1_800_000_000_000;
pub(crate) const MINUTE: u64 = 60_000;

/// `ms` as the row's `updatedAt` spells it.
pub(crate) fn rfc3339(ms: u64) -> String {
    let at = jiff::Timestamp::from_millisecond(i64::try_from(ms).expect("fits")).expect("in range");
    format!("{at:.3}")
}

/// A row of the local daemon titled `title`, idle and created long ago unless
/// `meta` says otherwise; an `updatedAt` in `meta`, in milliseconds, goes to the row.
pub(crate) fn session(title: &str, meta: &Value) -> MergedSession {
    let mut held = json!({
        "agent": "claude",
        "createdAt": NOW - 90 * 24 * 60 * MINUTE,
        "state": "idle",
        "capabilities": {},
        "promptCapabilities": {},
        "lastError": null,
        "checkout": {"isGit": true, "repo": "uniji"},
    });
    let mut updated_at = None;
    for (key, value) in meta.as_object().expect("an object") {
        if key == "updatedAt" {
            updated_at = value.as_u64().map(rfc3339);
        } else {
            held[key] = value.clone();
        }
    }
    let id = title.to_lowercase().replace(' ', "-");
    let info = serde_json::from_value(json!({
        "sessionId": id,
        "title": title,
        "cwd": "/work/uniji",
        "updatedAt": updated_at,
        "_meta": {"sh.uniji/session": held},
    }))
    .expect("a row decodes");
    MergedSession {
        key: SessionKey {
            backend: LOCAL.into(),
            id,
        },
        info,
        last_known: false,
    }
}

pub(crate) fn loaded(rows: Vec<MergedSession>) -> Reading {
    Reading {
        list: ListState::Loaded(rows),
        now: NOW,
        ..Reading::default()
    }
}

/// The rows `shell` draws in a window of `size`, with no colour.
pub(crate) fn frame(shell: &Shell, size: Size) -> Vec<String> {
    let backend = TestBackend::new(size.width, size.height);
    let mut terminal = Terminal::new(backend).expect("a terminal");
    terminal
        .draw(|frame| shell.draw(frame, Capabilities::FLOOR))
        .expect("draws");
    let buffer = terminal.backend().buffer();
    buffer
        .content()
        .chunks(usize::from(buffer.area.width))
        .map(|cells| cells.iter().map(Cell::symbol).collect())
        .collect()
}

pub(crate) async fn settle(client: &mut Client, reached: impl Fn(&Shell) -> bool) {
    let settled = tokio::time::timeout(Duration::from_secs(10), async {
        while !reached(client.shell()) {
            client.changed().await;
        }
    })
    .await;
    assert!(
        settled.is_ok(),
        "the shell did not settle; it reads {:?}",
        client.shell().reading()
    );
}

/// A daemon serving a socket under `dir`, and what a client asks it for.
pub(crate) struct Served {
    pub(crate) instance: uniji_config::Instance,
    pub(crate) wanted: Wanted,
    pub(crate) state: Arc<SharedState>,
    pub(crate) dir: TempDir,
}

pub(crate) async fn serving(
    dir: TempDir,
    state: Arc<SharedState>,
    adapters: Vec<DeclaredAdapter>,
) -> Served {
    let instance = uniji_config::Instance::at(dir.path().join("data"));
    std::fs::create_dir_all(instance.data_dir()).expect("a data dir");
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
            return Served {
                instance,
                wanted: Wanted {
                    client: Implementation::new("test-client", "0"),
                    adapters,
                    settings: Vec::new(),
                },
                state,
                dir,
            };
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the daemon did not bind {}", socket.display());
}

impl Served {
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

    pub(crate) async fn session(&self, adapter: &str, cwd: PathBuf) -> SessionId {
        let request = NewSessionRequest {
            cwd: Some(cwd),
            ..NewSessionRequest::default()
        }
        .with_adapter(adapter.to_string());
        let made = self.ask(ClientRequest::NewSession(request)).await;
        serde_json::from_value::<NewSessionResponse>(made)
            .expect("decodes")
            .session_id
            .to_string()
    }

    /// A client with the daemon's first session open, its transcript read.
    pub(crate) async fn open(&self, window: Size) -> Client {
        let mut client = self.connect().await;
        open_first(&mut client, window).await;
        client
    }
}

pub(crate) async fn open_first(client: &mut Client, window: Size) {
    settle(client, |shell| shell.selected().is_some()).await;
    client.shell_mut().resize(window);
    press(client, KeyCode::Enter);
    settle(client, transcript_read).await;
}

pub(crate) fn press(client: &mut Client, code: KeyCode) {
    client.press(KeyEvent::new(code, KeyModifiers::NONE));
}

pub(crate) fn chord(client: &mut Client, letter: char) {
    client.press(KeyEvent::new(KeyCode::Char(letter), KeyModifiers::CONTROL));
}

pub(crate) fn write(client: &mut Client, text: &str) {
    for letter in text.chars() {
        press(client, KeyCode::Char(letter));
    }
}

pub(crate) fn draft(shell: &Shell) -> String {
    shell
        .draft()
        .map(|draft| draft.text().to_string())
        .unwrap_or_default()
}

pub(crate) fn transcript_read(shell: &Shell) -> bool {
    matches!(shell.transcript(), Some(Opened::Loaded(_)))
}

/// What the open transcript holds of `kind`, each entry's text.
pub(crate) fn said(shell: &Shell, kind: &str) -> Vec<String> {
    let Some(Opened::Loaded(read)) = shell.transcript() else {
        return Vec::new();
    };
    read.entries()
        .iter()
        .filter(|entry| {
            serde_json::to_value(&entry.body).expect("encodes")["sessionUpdate"] == kind
        })
        .filter_map(|entry| entry.body.text())
        .collect()
}

/// The text of each prompt the open transcript holds.
pub(crate) fn prompts(shell: &Shell) -> Vec<String> {
    said(shell, "user_message")
}

/// The text of every prompt an adapter was handed, in arrival order.
pub(crate) fn handed(log: &PromptLog) -> Vec<String> {
    log.prompts()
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

/// Waits until the adapters were handed `prompts`, in that order. The
/// daemon records a prompt as it hands it over, so a transcript can hold
/// one an adapter has not logged yet.
pub(crate) async fn prompted(log: &PromptLog, prompts: &[&str]) {
    for _ in 0..500 {
        if handed(log) == prompts {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(handed(log), prompts);
}
