//! The composer against a daemon: a prompt sent into the open session, `@`
//! paths completed from the session's directory, and a new session's first
//! prompt as a start.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::layout::Size;
use tokio::net::UnixStream;

use uniji_client::daemon::Wanted;
use uniji_client::merge::Opened;
use uniji_daemon::ipc::{self, handle_request};
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{
    CancelLog, Gate, PromptLog, Wake, harness_rooted_at, waking_stub_runner,
};
use uniji_protocol::initialize::Implementation;
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{NewSessionRequest, NewSessionResponse, SessionId};
use uniji_tui::{Client, Pane, Shell};

use crate::support::{frame, settle};

/// Answers a prompt at once.
const PLAIN: &str = "plain";
/// Holds every turn until its gate opens.
const HELD: &str = "held";
const WINDOW: Size = Size {
    width: 80,
    height: 24,
};

/// A daemon that lets a client browse `project`, and logs what each adapter
/// was prompted with.
struct Daemon {
    instance: uniji_config::Instance,
    wanted: Wanted,
    state: Arc<SharedState>,
    prompts: PromptLog,
    project: PathBuf,
    _dir: tempfile::TempDir,
}

async fn start_daemon() -> Daemon {
    let dir = tempfile::tempdir().expect("temp dir");
    let root = dir.path().canonicalize().expect("it exists");
    let instance = uniji_config::Instance::at(root.join("data"));
    std::fs::create_dir_all(instance.data_dir()).expect("a data dir");
    let project = root.join("work/project");
    for file in [
        "src/lib.rs",
        "src/main.rs",
        "my notes/to do.md",
        "Shell.md",
        "notes.md",
    ] {
        let path = project.join(file);
        std::fs::create_dir_all(path.parent().expect("a parent")).expect("a directory");
        std::fs::write(path, "").expect("a file");
    }

    let prompts = PromptLog::new();
    let runner = |name, gate| {
        waking_stub_runner(
            name,
            gate,
            CancelLog::new(),
            Wake::new(),
            prompts.clone(),
            None,
        )
    };
    let adapters = vec![
        (PLAIN.to_string(), runner(PLAIN, None)),
        (HELD.to_string(), runner(HELD, Some(Gate::closed()))),
    ];
    let (state, _events) =
        harness_rooted_at(root.join("data/sessions"), adapters, &[root.join("work")]);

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
                    adapters: [PLAIN, HELD]
                        .map(|name| uniji_config::DeclaredAdapter::new(name, ""))
                        .to_vec(),
                    settings: Vec::new(),
                },
                state,
                prompts,
                project,
                _dir: dir,
            };
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the daemon did not bind {}", socket.display());
}

impl Daemon {
    async fn session(&self, adapter: &str) -> SessionId {
        let request = NewSessionRequest {
            cwd: Some(self.project.clone()),
            ..NewSessionRequest::default()
        }
        .with_adapter(adapter.to_string());
        let made = handle_request(ClientRequest::NewSession(request), &self.state)
            .await
            .expect("the daemon makes the session");
        serde_json::from_value::<NewSessionResponse>(made)
            .expect("decodes")
            .session_id
            .to_string()
    }

    /// A client with the daemon's one session open, its transcript read.
    async fn open(&self) -> Client {
        let mut client = Client::connect(&self.instance, &self.wanted)
            .await
            .expect("connects");
        settle(&mut client, |shell| shell.selected().is_some()).await;
        client.shell_mut().resize(WINDOW);
        press(&mut client, KeyCode::Enter);
        settle(&mut client, loaded).await;
        client
    }

    /// Waits until the adapters were handed `prompts`, in that order. The
    /// daemon records a prompt as it hands it over, so a transcript can hold
    /// one an adapter has not logged yet.
    async fn prompted(&self, prompts: &[&str]) {
        for _ in 0..500 {
            if self.handed() == prompts {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(self.handed(), prompts);
    }

    /// The text of every prompt an adapter was handed, in arrival order.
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

fn press(client: &mut Client, code: KeyCode) {
    client.press(KeyEvent::new(code, KeyModifiers::NONE));
}

fn write(client: &mut Client, text: &str) {
    for letter in text.chars() {
        press(client, KeyCode::Char(letter));
    }
}

fn loaded(shell: &Shell) -> bool {
    matches!(shell.transcript(), Some(Opened::Loaded(_)))
}

fn draft(shell: &Shell) -> String {
    shell
        .draft()
        .map(|draft| draft.text().to_string())
        .unwrap_or_default()
}

/// What the open transcript holds of `kind`, each entry's text.
fn said(shell: &Shell, kind: &str) -> Vec<String> {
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

fn offered(shell: &Shell) -> Vec<String> {
    shell
        .completion()
        .map(|completion| {
            completion
                .matches()
                .iter()
                .map(|entry| entry.name.clone())
                .collect()
        })
        .unwrap_or_default()
}

/// Waits until the directory the `@` word reads is answered.
async fn listed(client: &mut Client) {
    settle(client, |shell| {
        shell
            .completion()
            .is_some_and(uniji_tui::Completion::answered)
    })
    .await;
}

/// How many rows under the pane's title draw `words`.
fn drawn(shell: &Shell, words: &str) -> usize {
    frame(shell, WINDOW)[1..]
        .iter()
        .filter(|row| row.contains(words))
        .count()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_prompt_is_sent_with_its_paths() {
    let daemon = start_daemon().await;
    daemon.session(PLAIN).await;
    let mut client = daemon.open().await;
    assert_eq!(drawn(client.shell(), "› Write a prompt"), 1);

    write(&mut client, "read @sr");
    listed(&mut client).await;
    press(&mut client, KeyCode::Tab);
    assert_eq!(draft(client.shell()), "read @src/");
    listed(&mut client).await;
    write(&mut client, "ma");
    press(&mut client, KeyCode::Tab);
    write(&mut client, "and @sh");
    listed(&mut client).await;
    press(&mut client, KeyCode::Enter);
    assert_eq!(
        draft(client.shell()),
        "read @src/main.rs and @Shell.md ",
        "Enter takes the path while one is offered"
    );
    assert_eq!(daemon.handed(), [] as [&str; 0]);

    let prompt = "read @src/main.rs and @Shell.md";
    press(&mut client, KeyCode::Enter);
    assert_eq!(draft(client.shell()), "", "the draft is sent");
    assert_eq!(
        drawn(client.shell(), prompt),
        1,
        "the prompt is echoed before its backend answers"
    );

    settle(&mut client, |shell| {
        said(shell, "user_message") == [prompt] && !said(shell, "agent_message").is_empty()
    })
    .await;
    daemon.prompted(&[prompt]).await;
    settle(&mut client, |shell| !shell.sending()).await;
    assert_eq!(
        drawn(client.shell(), prompt),
        1,
        "the transcript's entry took the echo's place"
    );
    assert_eq!(client.shell().said(), None);
    assert_eq!(client.shell().front(), Pane::Transcript);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_at_path_completes_from_the_session_directory() {
    let daemon = start_daemon().await;
    daemon.session(PLAIN).await;
    let mut client = daemon.open().await;

    write(&mut client, "@");
    assert_eq!(offered(client.shell()), [] as [&str; 0], "not answered yet");
    listed(&mut client).await;
    let completion = client.shell().completion().expect("an @ word");
    assert_eq!(completion.directory(), daemon.project);
    assert_eq!(
        offered(client.shell()),
        ["my notes", "src", "Shell.md", "notes.md"],
        "the session's directory, in its backend's order"
    );

    write(&mut client, "s");
    assert_eq!(offered(client.shell()), ["src", "Shell.md"]);
    press(&mut client, KeyCode::Down);
    let selected = |shell: &Shell| {
        shell
            .completion()
            .and_then(|completion| completion.selected())
            .map(|entry| entry.name.clone())
    };
    assert_eq!(selected(client.shell()).as_deref(), Some("Shell.md"));
    press(&mut client, KeyCode::Up);
    press(&mut client, KeyCode::Tab);
    assert_eq!(draft(client.shell()), "@src/");
    listed(&mut client).await;
    assert_eq!(offered(client.shell()), ["lib.rs", "main.rs"]);

    press(&mut client, KeyCode::Esc);
    assert!(client.shell().completion().is_none());
    write(&mut client, "l");
    assert!(
        client.shell().completion().is_none(),
        "a word Escape closed offers nothing"
    );
    assert_eq!(draft(client.shell()), "@src/l");

    write(&mut client, " see @my");
    listed(&mut client).await;
    press(&mut client, KeyCode::Tab);
    assert_eq!(draft(client.shell()), "@src/l see @\"my notes/");
    listed(&mut client).await;
    press(&mut client, KeyCode::Tab);
    assert_eq!(draft(client.shell()), "@src/l see @\"my notes/to do.md\" ");
    assert!(client.shell().completion().is_none());

    write(&mut client, "@/");
    listed(&mut client).await;
    let outside = client.shell().completion().expect("an @ word");
    assert_eq!(outside.directory(), Path::new("/"));
    let reason = outside
        .refused()
        .expect("a directory the backend does not let a client browse");
    assert!(reason.contains("not a browsable directory"), "{reason}");
    assert_eq!(drawn(client.shell(), "no path can be read here: "), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_path_left_open_by_the_editor_is_completed() {
    let daemon = start_daemon().await;
    daemon.session(PLAIN).await;
    let mut client = daemon.open().await;

    write(&mut client, "see");
    client.press(KeyEvent::new(KeyCode::Char('g'), KeyModifiers::CONTROL));
    assert_eq!(client.shell_mut().take_edit().as_deref(), Some("see"));
    client.edited(Ok("see @s".to_string()));
    listed(&mut client).await;
    assert_eq!(offered(client.shell()), ["src", "Shell.md"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_first_prompt_starts_the_session() {
    let daemon = start_daemon().await;
    let mut client = Client::connect(&daemon.instance, &daemon.wanted)
        .await
        .expect("connects");
    settle(&mut client, |shell| !shell.reading().backends.is_empty()).await;
    client.shell_mut().resize(WINDOW);

    client.press(KeyEvent::new(KeyCode::Char('n'), KeyModifiers::CONTROL));
    press(&mut client, KeyCode::Down);
    let seeded = client
        .shell()
        .new_session()
        .map_or(0, |picker| picker.directory().chars().count());
    for _ in 0..seeded {
        press(&mut client, KeyCode::Backspace);
    }
    write(&mut client, &daemon.project.display().to_string());
    press(&mut client, KeyCode::Enter);
    assert!(client.shell().drafting_a_session());
    assert_eq!(client.shell().reading().rows().len(), 0, "no session yet");

    write(&mut client, "fix @sr");
    listed(&mut client).await;
    assert_eq!(
        offered(client.shell()),
        ["src"],
        "the directory the session will run in"
    );
    press(&mut client, KeyCode::Tab);
    // Enter takes a path while one is listed, so the list Tab asks for is closed first.
    listed(&mut client).await;
    press(&mut client, KeyCode::Esc);
    press(&mut client, KeyCode::Enter);
    let [start] = client.shell().starts() else {
        panic!("one start: {:?}", client.shell().starts());
    };
    assert_eq!(start.words(), "starting · fix @src/");
    assert_eq!(
        drawn(client.shell(), "starting · fix @src/"),
        0,
        "alone at 80"
    );
    assert_eq!(drawn(client.shell(), "Starting…"), 1);

    settle(&mut client, |shell| {
        shell.starts().is_empty() && said(shell, "user_message") == ["fix @src/"]
    })
    .await;
    let made = client.shell().open().expect("the session opened");
    assert_eq!(made.info.cwd.as_deref(), Some(daemon.project.as_path()));
    assert_eq!(made.info.uniji.adapter, PLAIN);
    daemon.prompted(&["fix @src/"]).await;
    assert_eq!(client.shell().front(), Pane::Transcript);
}
