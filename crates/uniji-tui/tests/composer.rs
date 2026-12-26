//! The composer against a daemon: a prompt sent into the open session, `@`
//! paths completed from the session's directory, and a new session's first
//! prompt as a start.

use std::path::{Path, PathBuf};

use crossterm::event::KeyCode;
use ratatui::layout::Size;

use uniji_config::DeclaredAdapter;
use uniji_daemon::testing::{
    CancelLog, Gate, PromptLog, Wake, harness_rooted_at, waking_stub_runner,
};
use uniji_protocol::session::SessionId;
use uniji_tui::{Client, Pane, Shell};

use crate::support::{
    Served, chord, draft, frame, handed, press, prompted, said, serving, settle, write,
};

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
    served: Served,
    prompts: PromptLog,
    project: PathBuf,
}

async fn start_daemon() -> Daemon {
    let dir = tempfile::tempdir().expect("temp dir");
    let root = dir.path().canonicalize().expect("it exists");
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

    let adapters = [PLAIN, HELD]
        .map(|name| DeclaredAdapter::new(name, ""))
        .to_vec();
    Daemon {
        served: serving(dir, state, adapters).await,
        prompts,
        project,
    }
}

impl Daemon {
    async fn session(&self, adapter: &str) -> SessionId {
        self.served.session(adapter, self.project.clone()).await
    }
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
    let mut client = daemon.served.open(WINDOW).await;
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
    assert_eq!(handed(&daemon.prompts), [] as [&str; 0]);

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
    prompted(&daemon.prompts, &[prompt]).await;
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
    let mut client = daemon.served.open(WINDOW).await;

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
    let mut client = daemon.served.open(WINDOW).await;

    write(&mut client, "see");
    chord(&mut client, 'g');
    assert_eq!(client.shell_mut().take_edit().as_deref(), Some("see"));
    client.edited(Ok("see @s".to_string()));
    listed(&mut client).await;
    assert_eq!(offered(client.shell()), ["src", "Shell.md"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_first_prompt_starts_the_session() {
    let daemon = start_daemon().await;
    let mut client = daemon.served.connect().await;
    settle(&mut client, |shell| !shell.reading().backends.is_empty()).await;
    client.shell_mut().resize(WINDOW);

    chord(&mut client, 'n');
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
    prompted(&daemon.prompts, &["fix @src/"]).await;
    assert_eq!(client.shell().front(), Pane::Transcript);
}
