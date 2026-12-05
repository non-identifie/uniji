//! A new session against a daemon: what the picker offers, and the `session/new`
//! its first prompt sends.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use tokio::net::UnixStream;

use uniji_client::daemon::Wanted;
use uniji_daemon::ipc;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{NewSessionLog, fixture_git, harness_at, logging_stub_runner};
use uniji_protocol::initialize::{AdvertisedAgent, Implementation};
use uniji_protocol::session::WorktreeKind;
use uniji_tui::keymap::Action;
use uniji_tui::new_session::Field;
use uniji_tui::{Client, LOCAL, Pane};

use crate::support::settle;

struct Daemon {
    instance: uniji_config::Instance,
    wanted: Wanted,
    state: Arc<SharedState>,
    dir: tempfile::TempDir,
}

async fn start_daemon(agents: &[(&str, &NewSessionLog)]) -> Daemon {
    let dir = tempfile::tempdir().expect("temp dir");
    let instance = uniji_config::Instance::at(dir.path().join("data"));
    std::fs::create_dir_all(instance.data_dir()).expect("a data dir");
    let adapters = agents
        .iter()
        .map(|(name, news)| {
            (
                (*name).to_string(),
                logging_stub_runner("acp", None, (*news).clone()),
            )
        })
        .collect();
    let (state, _events) = harness_at(dir.path().join("data/sessions"), adapters);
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
                    adapters: agents
                        .iter()
                        .map(|(name, _)| AdvertisedAgent::new(*name, ""))
                        .collect(),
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

impl Daemon {
    async fn connect(&self) -> Client {
        let mut client = Client::connect(&self.instance, &self.wanted)
            .await
            .expect("connects");
        settle(&mut client, |shell| !shell.reading().backends.is_empty()).await;
        client
    }
}

fn press(client: &mut Client, code: KeyCode) {
    client.press(KeyEvent::new(code, KeyModifiers::NONE));
}

fn open_the_picker(client: &mut Client) {
    client.press(KeyEvent::new(KeyCode::Char('n'), KeyModifiers::CONTROL));
    assert!(client.shell().new_session().is_some(), "the picker is open");
}

fn type_directory(client: &mut Client, directory: &Path) {
    let typed = client
        .shell()
        .new_session()
        .expect("the picker is open")
        .directory()
        .chars()
        .count();
    for _ in 0..typed {
        press(client, KeyCode::Backspace);
    }
    for letter in directory.display().to_string().chars() {
        press(client, KeyCode::Char(letter));
    }
}

fn picker_field(client: &Client) -> Field {
    client
        .shell()
        .new_session()
        .expect("the picker is open")
        .field()
}

fn repository(root: &Path) -> PathBuf {
    let repository = root.join("project");
    std::fs::create_dir(&repository).expect("the repository's directory");
    for args in [
        &["init", "-q", "-b", "main"][..],
        &["commit", "-q", "--allow-empty", "-m", "first"],
    ] {
        let ran = fixture_git(&repository)
            .args(args)
            .output()
            .expect("git runs");
        assert!(ran.status.success(), "git {args:?}: {ran:?}");
    }
    repository
}

/// Takes the picker's choices to a draft, and sends its first prompt.
fn start_with(client: &mut Client, prompt: &str) {
    press(client, KeyCode::Enter);
    assert!(client.shell().new_session().is_none(), "the picker closed");
    assert!(client.shell().drafting_a_session());
    for letter in prompt.chars() {
        press(client, KeyCode::Char(letter));
    }
    press(client, KeyCode::Enter);
}

async fn opened(client: &mut Client) {
    settle(client, |shell| {
        shell.new_session().is_none() && shell.open().is_some()
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn sends_the_picked_agent_directory_and_worktree() {
    let (first, second) = (NewSessionLog::new(), NewSessionLog::new());
    let daemon = start_daemon(&[("first", &first), ("second", &second)]).await;
    let repository = repository(daemon.dir.path());
    let mut client = daemon.connect().await;
    client.press(KeyEvent::new(KeyCode::Char('f'), KeyModifiers::CONTROL));
    press(&mut client, KeyCode::Char('z'));
    assert_eq!(client.shell().query(), Some("z"));

    open_the_picker(&mut client);
    let picker = client.shell().new_session().expect("the picker is open");
    assert_eq!(picker.backend(), Some(&LOCAL.into()));
    let home = std::env::var("HOME").expect("a home directory");
    assert_eq!(
        picker.directory().replacen('~', &home, 1),
        std::env::current_dir()
            .expect("a working directory")
            .display()
            .to_string(),
        "a new session opens where the client was started"
    );
    assert_eq!(
        picker.fields(),
        [Field::Agent, Field::Directory, Field::Worktree]
    );
    assert_eq!(
        picker.agent().map(|agent| agent.name.as_str()),
        Some("first")
    );
    assert!(!picker.worktree());

    press(&mut client, KeyCode::Right);
    press(&mut client, KeyCode::Down);
    assert_eq!(picker_field(&client), Field::Directory);
    type_directory(&mut client, &repository);
    press(&mut client, KeyCode::Down);
    press(&mut client, KeyCode::Char(' '));
    let picker = client.shell().new_session().expect("the picker is open");
    assert_eq!(
        picker.agent().map(|agent| agent.name.as_str()),
        Some("second")
    );
    assert!(picker.worktree());

    start_with(&mut client, "go");
    let [start] = client.shell().starts() else {
        panic!("one start: {:?}", client.shell().starts());
    };
    assert_eq!(start.words(), "starting · go");
    opened(&mut client).await;
    assert_eq!(client.shell().starts(), [], "the start became its session");

    let shell = client.shell();
    let made = shell.open().expect("the new session is open");
    assert_eq!(shell.front(), Pane::Transcript);
    assert_eq!(
        shell.query(),
        None,
        "the search no longer hides the new session"
    );
    assert_eq!(shell.selected().map(|row| &row.key), Some(&made.key));
    assert_eq!(made.key.backend, LOCAL.into());
    assert_eq!(made.info.uniji.adapter, "second");
    assert_eq!(
        made.info
            .uniji
            .checkout
            .as_ref()
            .and_then(|checkout| checkout.worktree.clone()),
        Some(WorktreeKind::Managed)
    );
    assert_eq!(first.cwds(), [] as [PathBuf; 0]);
    let [ran_in] = second.cwds().try_into().expect("one session started");
    assert!(
        ran_in.starts_with(daemon.dir.path().join("data/worktrees")),
        "the session runs in a worktree the daemon made: {}",
        ran_in.display()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unadvertised_worktree_is_not_offered() {
    let news = NewSessionLog::new();
    let daemon = start_daemon(&[("only", &news)]).await;
    daemon.state.fixture_withheld.withhold_worktree();
    let repository = repository(daemon.dir.path());
    let mut client = daemon.connect().await;

    open_the_picker(&mut client);
    let picker = client.shell().new_session().expect("the picker is open");
    assert!(!picker.offers_worktree());
    assert_eq!(
        picker.fields(),
        [Field::Directory],
        "a lone agent and an unadvertised worktree are no choice"
    );
    for code in [KeyCode::Down, KeyCode::Char(' '), KeyCode::Right] {
        press(&mut client, code);
    }
    let picker = client.shell().new_session().expect("the picker is open");
    assert!(!picker.worktree());
    assert_eq!(picker.field(), Field::Directory);

    let missing = daemon.dir.path().join("nowhere");
    type_directory(&mut client, &missing);
    start_with(&mut client, "go");
    let refused = |shell: &uniji_tui::Shell| {
        shell
            .starts()
            .first()
            .and_then(|start| start.refusal())
            .map(str::to_string)
    };
    settle(&mut client, |shell| refused(shell).is_some()).await;
    let refusal = refused(client.shell()).expect("the start was refused");
    assert!(refusal.contains("nowhere"), "{refusal}");
    assert_eq!(news.cwds(), [] as [PathBuf; 0]);
    assert!(client.shell().open().is_none());

    client.shell_mut().run(Action::RecoverStart);
    assert_eq!(client.shell().starts(), []);
    assert_eq!(
        client.shell().draft().map(|draft| draft.text().to_string()),
        Some("go".to_string()),
        "the prompt is back in the new session's draft"
    );
    open_the_picker(&mut client);
    type_directory(&mut client, &repository);
    press(&mut client, KeyCode::Enter);
    press(&mut client, KeyCode::Enter);
    opened(&mut client).await;

    let made = client.shell().open().expect("the new session is open");
    assert_eq!(made.info.uniji.adapter, "only");
    let [ran_in] = news.cwds().try_into().expect("one session started");
    assert_eq!(
        ran_in.canonicalize().expect("it exists"),
        repository.canonicalize().expect("it exists"),
        "the session runs in the directory typed, with no worktree"
    );
}
