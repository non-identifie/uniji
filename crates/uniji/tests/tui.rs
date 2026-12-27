//! Bare `uniji` takes the terminal and gives it back, on a real pseudo-terminal.
//!
//! The daemon runs in this process with a stub adapter; the client is the
//! built binary, and this test is its terminal: it answers the probe every
//! terminal answers and types the keys.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::fs::File;
use std::io::{Read as _, Write as _};
use std::os::fd::OwnedFd;
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rustix::process::{Pid, Signal, kill_process};
use rustix::pty::{OpenptFlags, grantpt, openpt, ptsname, unlockpt};
use rustix::termios::{LocalModes, Winsize, tcgetattr, tcsetwinsize};
use tokio::net::UnixStream;

use uniji_daemon::adapter::AdapterRunner;
use uniji_daemon::ipc::{self, handle_request};
use uniji_daemon::proxy::TraceLog;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{harness_with_specs, named_failing_runner, stub_runner};
use uniji_protocol::initialize::AdvertisedAgent;
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{NewSessionRequest, NewSessionResponse, SetSessionTitleRequest};

const ADAPTER_COMMAND: &str = "stub-command";
const ENTER_ALTERNATE_SCREEN: &str = "\x1b[?1049h";
const LEAVE_ALTERNATE_SCREEN: &str = "\x1b[?1049l";
const DEVICE_ATTRIBUTES_QUERY: &str = "\x1b[c";
const DEVICE_ATTRIBUTES: &[u8] = b"\x1b[?62c";
const MOUSE_CAPTURE: [&str; 4] = ["\x1b[?1000h", "\x1b[?1002h", "\x1b[?1003h", "\x1b[?1006h"];
/// What the client runs as the person's editor: it appends to the file it is handed.
const EDITOR: &str = "printf ' and the tests' >>";

/// An 80 by 24 terminal that records what is drawn on it.
struct Terminal {
    main: File,
    side: File,
    drawn: Arc<Mutex<String>>,
}

impl Terminal {
    fn open() -> Self {
        Self::answering(DEVICE_ATTRIBUTES)
    }

    /// A terminal that writes `answer` when the client asks what it is.
    fn answering(answer: &'static [u8]) -> Self {
        let main: OwnedFd = openpt(OpenptFlags::RDWR | OpenptFlags::NOCTTY).expect("opens a pty");
        grantpt(&main).expect("grants");
        unlockpt(&main).expect("unlocks");
        let name = ptsname(&main, Vec::new()).expect("names");
        let side = File::options()
            .read(true)
            .write(true)
            .open(name.to_str().expect("utf-8"))
            .expect("opens the terminal side");
        let window = Winsize {
            ws_row: 24,
            ws_col: 80,
            ws_xpixel: 0,
            ws_ypixel: 0,
        };
        tcsetwinsize(&side, window).expect("sizes");

        let drawn = Arc::new(Mutex::new(String::new()));
        let record = drawn.clone();
        let mut reader = File::from(main.try_clone().expect("dup"));
        let mut answers = File::from(main.try_clone().expect("dup"));
        std::thread::spawn(move || {
            let mut chunk = [0_u8; 4096];
            let mut answered = false;
            while let Ok(read) = reader.read(&mut chunk) {
                if read == 0 {
                    break;
                }
                let mut drawn = record.lock().expect("the screen");
                drawn.push_str(&String::from_utf8_lossy(&chunk[..read]));
                if !answered && drawn.contains(DEVICE_ATTRIBUTES_QUERY) {
                    answered = true;
                    answers.write_all(answer).expect("answers the probe");
                }
            }
        });
        Self {
            main: File::from(main),
            side,
            drawn,
        }
    }

    fn cooked(&self) -> bool {
        tcgetattr(&self.side)
            .expect("reads the terminal")
            .local_modes
            .contains(LocalModes::ECHO | LocalModes::ICANON)
    }

    fn drawn(&self) -> String {
        self.drawn.lock().expect("the screen").clone()
    }

    fn await_drawn(&self, text: &str, client: &mut Client) {
        self.await_drawn_times(text, 1, client);
    }

    fn await_drawn_times(&self, text: &str, times: usize, client: &mut Client) {
        let deadline = Instant::now() + Duration::from_secs(30);
        while self.drawn().matches(text).count() < times {
            assert!(
                client.0.try_wait().expect("polls").is_none(),
                "uniji exited before drawing {text:?}: {:?}",
                self.drawn()
            );
            assert!(
                Instant::now() < deadline,
                "{text:?} was never drawn: {:?}",
                self.drawn()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn press(&mut self, keys: &[u8]) {
        self.main.write_all(keys).expect("types");
    }

    fn uniji_tui(&self, home: &Path) -> Client {
        let config = format!("[agents.default]\ncommand = \"{ADAPTER_COMMAND}\"\n");
        self.uniji_tui_with(home, &config, &[])
    }

    fn uniji_tui_with(&self, home: &Path, config: &str, args: &[&str]) -> Client {
        let dir = home.join("config").join("uniji");
        std::fs::create_dir_all(&dir).expect("a config dir");
        std::fs::write(dir.join("config.toml"), config).expect("writes the config");
        // With no server declared, the first launch asks about the ones this machine runs.
        let data = home.join("data");
        uniji_config::create_private_dir(&data).expect("a data directory");
        std::fs::write(uniji_cli::discover::offered_marker(&data), "").expect("marks it offered");
        let path = format!(
            "{}:{}",
            home.join("bin").display(),
            std::env::var("PATH").unwrap_or_default()
        );
        Command::new(env!("CARGO_BIN_EXE_uniji"))
            .arg("--data-dir")
            .arg(home.join("data"))
            .args(args)
            .current_dir(home)
            .env("PATH", path)
            .env("HOME", home)
            .env("XDG_CONFIG_HOME", home.join("config"))
            .env_remove("UNIJI_INSTANCE")
            .env_remove("NO_COLOR")
            .env_remove("VISUAL")
            .env("EDITOR", EDITOR)
            .stdin(Stdio::from(self.side.try_clone().expect("dup")))
            .stdout(Stdio::from(self.side.try_clone().expect("dup")))
            .stderr(Stdio::from(self.side.try_clone().expect("dup")))
            .spawn()
            .map(Client)
            .expect("spawns uniji")
    }
}

/// The running `uniji`, killed when a test ends without it having exited:
/// a failed case then reads as one, and leaves no client behind.
struct Client(Child);

impl Drop for Client {
    fn drop(&mut self) {
        crate::support::stop(&mut self.0);
    }
}

/// A daemon in this process on the instance's socket under `home`, whose
/// adapter never starts.
async fn start_daemon(home: &Path) {
    serve(home, named_failing_runner("never started")).await;
}

async fn serve(home: &Path, runner: AdapterRunner) -> Arc<SharedState> {
    let instance = uniji_config::Instance::at(home.join("data"));
    let specs = vec![AdvertisedAgent::new("default", ADAPTER_COMMAND)];
    let adapters = vec![("default".to_string(), runner)];
    let (state, _events) = harness_with_specs(adapters, specs);
    std::fs::create_dir_all(instance.data_dir()).expect("a data dir");
    let socket = instance.socket();
    let path = socket.clone();
    let served = Arc::clone(&state);
    tokio::spawn(async move {
        let _ = ipc::serve(path, served).await;
    });
    for _ in 0..100 {
        if UnixStream::connect(&socket).await.is_ok() {
            return state;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the daemon did not bind {}", socket.display());
}

/// A daemon whose adapter answers, holding one session titled `title`.
async fn start_daemon_holding(home: &Path, title: &str) {
    let runner = stub_runner("stub", None, TraceLog::new(), Arc::new(AtomicUsize::new(0)));
    let state = serve(home, runner).await;
    let request = NewSessionRequest {
        cwd: Some(home.to_path_buf()),
        ..NewSessionRequest::default()
    };
    let made = handle_request(ClientRequest::NewSession(request), &state)
        .await
        .expect("the adapter starts a session");
    let id = serde_json::from_value::<NewSessionResponse>(made)
        .expect("decodes")
        .session_id
        .to_string();
    handle_request(
        ClientRequest::SetTitle(SetSessionTitleRequest::new(id, title.to_string())),
        &state,
    )
    .await
    .expect("the daemon titles it");
}

async fn exited(client: &mut Client) -> ExitStatus {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Some(status) = client.0.try_wait().expect("polls") {
            return status;
        }
        assert!(Instant::now() < deadline, "uniji did not exit");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn assert_restored(terminal: &Terminal) {
    let drawn = terminal.drawn();
    let entered = drawn
        .find(ENTER_ALTERNATE_SCREEN)
        .unwrap_or_else(|| panic!("never entered the alternate screen: {drawn:?}"));
    let left = drawn
        .rfind(LEAVE_ALTERNATE_SCREEN)
        .unwrap_or_else(|| panic!("never left the alternate screen: {drawn:?}"));
    assert!(entered < left, "{drawn:?}");
    assert!(terminal.cooked(), "the terminal is still raw");
}

#[tokio::test(flavor = "multi_thread")]
async fn bare_uniji_opens_and_restores_the_screen() {
    let home = tempfile::tempdir().expect("tempdir");
    start_daemon(home.path()).await;
    let mut terminal = Terminal::open();
    assert!(terminal.cooked());

    let mut client = terminal.uniji_tui(home.path());
    terminal.await_drawn("quit", &mut client);
    assert!(!terminal.cooked(), "the client reads keys one at a time");

    terminal.press(b"\x03");
    let status = exited(&mut client).await;

    assert_eq!(status.code(), Some(0), "{:?}", terminal.drawn());
    assert_restored(&terminal);
    for capture in MOUSE_CAPTURE {
        assert!(!terminal.drawn().contains(capture), "{capture:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn bare_uniji_lists_the_daemons_sessions() {
    let home = tempfile::tempdir().expect("tempdir");
    start_daemon_holding(home.path(), "Golden files").await;
    let mut terminal = Terminal::open();

    let mut client = terminal.uniji_tui(home.path());
    terminal.await_drawn("Idle", &mut client);
    terminal.await_drawn("Golden files", &mut client);

    terminal.press(b"\r");
    terminal.await_drawn_times("Golden files", 2, &mut client);
    terminal.press(b"\x03");
    let status = exited(&mut client).await;

    assert_eq!(status.code(), Some(0), "{:?}", terminal.drawn());
    assert_restored(&terminal);
}

/// The daemon a client started, stopped when the test ends.
struct Started(Pid);

impl Started {
    async fn on(home: &Path) -> Self {
        let socket = uniji_config::Instance::at(home.join("data")).socket();
        let daemon = UnixStream::connect(&socket).await.expect("a daemon runs");
        let pid = daemon.peer_cred().expect("its peer").pid().expect("a pid");
        Self(Pid::from_raw(pid).expect("a process"))
    }
}

impl Drop for Started {
    fn drop(&mut self) {
        let _ = kill_process(self.0, Signal::TERM);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn bare_uniji_starts_a_daemon_when_nothing_listens() {
    let home = tempfile::tempdir().expect("tempdir");
    let mut terminal = Terminal::open();

    let mut client = terminal.uniji_tui(home.path());
    terminal.await_drawn("quit", &mut client);
    let _started = Started::on(home.path()).await;
    terminal.await_drawn("1 agent", &mut client);

    terminal.press(b"\x03");
    let status = exited(&mut client).await;
    assert_eq!(status.code(), Some(0), "{:?}", terminal.drawn());
}

/// An executable `name` in `home`'s `bin`, which leads the client's `PATH`.
fn program(home: &Path, name: &str, script: &str) {
    let bin = home.join("bin");
    std::fs::create_dir_all(&bin).expect("a bin dir");
    let path = bin.join(name);
    std::fs::write(&path, format!("#!/bin/sh\n{script}\n")).expect("writes the program");
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).expect("executable");
}

/// Two other servers, dialling either of which would run `ssh` a second time.
const DECLARED: &str = "[sessions]\nserver = \"attic\"\n\
    [servers.attic]\nkind = \"ssh\"\naddress = \"attic\"\n\
    [servers.cellar]\nkind = \"ssh\"\naddress = \"cellar\"\n";

#[tokio::test(flavor = "multi_thread")]
async fn a_host_is_reached_over_ssh_alone_and_with_no_configuration() {
    let remote = tempfile::tempdir().expect("tempdir");
    start_daemon_holding(remote.path(), "Over SSH").await;

    for host in ["ssh://user@host:2222", "user@host", "server"] {
        let home = tempfile::tempdir().expect("tempdir");
        let seen = home.path().join("ssh-argv");
        program(
            home.path(),
            "ssh",
            &format!(
                "printf '%s\\n' \"$*\" >> '{}'\nshift 4\nexec sh -c \"$*\"",
                seen.display()
            ),
        );
        program(
            home.path(),
            "uniji",
            &format!(
                "exec '{}' --data-dir '{}' \"$@\"",
                env!("CARGO_BIN_EXE_uniji"),
                remote.path().join("data").display()
            ),
        );
        let mut terminal = Terminal::open();

        let mut client = terminal.uniji_tui_with(home.path(), DECLARED, &["--server", host]);
        terminal.await_drawn("Over SSH", &mut client);
        terminal.press(b"\x03");
        let status = exited(&mut client).await;

        assert_eq!(status.code(), Some(0), "{:?}", terminal.drawn());
        assert_eq!(
            std::fs::read_to_string(&seen).expect("the fake ssh ran"),
            format!("-T -o BatchMode=yes {host} uniji connect\n"),
            "no other server is dialled"
        );
        assert!(
            !home.path().join("data").join("uniji.sock").exists(),
            "no local daemon is started"
        );
        let config = home.path().join("config").join("uniji");
        assert_eq!(
            std::fs::read_to_string(config.join("config.toml")).expect("reads"),
            DECLARED
        );
        let kept: Vec<_> = std::fs::read_dir(&config)
            .expect("lists")
            .map(|entry| entry.expect("an entry").file_name())
            .collect();
        assert_eq!(kept, ["config.toml"], "no credential is kept");
        assert!(!home.path().join("data").join("credentials.json").exists());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_host_that_cannot_be_reached_says_why_and_leaves_the_terminal_alone() {
    for why in [
        "ssh: Could not resolve hostname nowhere: nodename nor servname provided",
        "Host key verification failed.",
        "zsh:1: command not found: uniji",
        "uniji: no daemon is running here",
    ] {
        let home = tempfile::tempdir().expect("tempdir");
        program(
            home.path(),
            "ssh",
            &format!("echo 'a banner' >&2\necho '{why}' >&2\nexit 255"),
        );
        let terminal = Terminal::open();

        let mut client = terminal.uniji_tui_with(home.path(), "", &["--server", "nowhere"]);
        let status = exited(&mut client).await;
        tokio::time::sleep(Duration::from_millis(100)).await;

        let drawn = terminal.drawn();
        assert_eq!(status.code(), Some(3), "{drawn:?}");
        assert!(drawn.contains(why), "{drawn:?}");
        assert!(
            drawn.contains("uniji server list"),
            "it may be a mistyped id: {drawn:?}"
        );
        assert!(!drawn.contains(ENTER_ALTERNATE_SCREEN), "{drawn:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pasted_draft_goes_through_the_editor_and_is_sent() {
    let home = tempfile::tempdir().expect("tempdir");
    start_daemon_holding(home.path(), "Golden files").await;
    let mut terminal = Terminal::open();

    let mut client = terminal.uniji_tui(home.path());
    terminal.await_drawn("Golden files", &mut client);
    terminal.press(b"\r");
    terminal.await_drawn("Write a prompt", &mut client);

    terminal.press(b"\x1b[200~fix the parser\nand the docs\x1b[201~");
    terminal.await_drawn("and the docs", &mut client);
    terminal.press(b"\x07");
    terminal.await_drawn("tests", &mut client);
    assert_eq!(
        terminal.drawn().matches(ENTER_ALTERNATE_SCREEN).count(),
        2,
        "the editor had the terminal, and the client took it back"
    );
    assert!(!terminal.cooked());
    assert!(
        terminal.drawn().contains("fix the parser"),
        "a pasted line end is text, and sent nothing: {:?}",
        terminal.drawn()
    );

    terminal.press(b"\r");
    terminal.await_drawn("and the docs and the tests", &mut client);
    terminal.press(b"\x03");
    let status = exited(&mut client).await;

    assert_eq!(status.code(), Some(0), "{:?}", terminal.drawn());
    assert_restored(&terminal);
}

#[tokio::test(flavor = "multi_thread")]
async fn bare_uniji_quits_from_the_palette() {
    let home = tempfile::tempdir().expect("tempdir");
    start_daemon(home.path()).await;
    let mut terminal = Terminal::open();

    let mut client = terminal.uniji_tui(home.path());
    terminal.await_drawn("quit", &mut client);
    terminal.press(b"\x10");
    terminal.await_drawn("up/down", &mut client);
    terminal.press(b"quit\r");
    let status = exited(&mut client).await;

    assert_eq!(status.code(), Some(0), "{:?}", terminal.drawn());
    assert_restored(&terminal);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_key_typed_before_the_terminal_answers_is_kept() {
    let home = tempfile::tempdir().expect("tempdir");
    start_daemon(home.path()).await;
    let terminal = Terminal::answering(b"\x03\x1b[?62c");

    let mut client = terminal.uniji_tui(home.path());
    let status = exited(&mut client).await;

    assert_eq!(status.code(), Some(0), "{:?}", terminal.drawn());
    assert_restored(&terminal);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_terminated_client_restores_the_screen() {
    let home = tempfile::tempdir().expect("tempdir");
    start_daemon(home.path()).await;
    let terminal = Terminal::open();

    let mut client = terminal.uniji_tui(home.path());
    terminal.await_drawn("quit", &mut client);
    kill_process(Pid::from_child(&client.0), Signal::TERM).expect("signals");
    exited(&mut client).await;

    assert_restored(&terminal);
}

#[tokio::test(flavor = "multi_thread")]
async fn bare_uniji_without_a_terminal_says_so_and_starts_no_daemon() {
    let home = tempfile::tempdir().expect("tempdir");
    let output = Command::new(env!("CARGO_BIN_EXE_uniji"))
        .arg("--data-dir")
        .arg(home.path().join("data"))
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", home.path().join("config"))
        .env_remove("UNIJI_INSTANCE")
        .stdin(Stdio::null())
        .output()
        .expect("runs uniji");

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{stderr}");
    assert!(stderr.contains("needs a terminal"), "{stderr}");
    assert!(!home.path().join("data").exists(), "a daemon was started");
}

#[tokio::test(flavor = "multi_thread")]
async fn bare_uniji_titles_the_window_and_puts_its_title_back() {
    let home = tempfile::tempdir().expect("tempdir");
    start_daemon_holding(home.path(), "Golden files").await;
    let mut terminal = Terminal::open();

    let mut client = terminal.uniji_tui(home.path());
    terminal.await_drawn("\x1b]0;Uniji\x07", &mut client);
    terminal.await_drawn("Golden files", &mut client);
    terminal.press(b"\r");
    terminal.await_drawn("\x1b]0;Golden files · Uniji\x07", &mut client);
    terminal.press(b"\x03");
    let status = exited(&mut client).await;

    assert_eq!(status.code(), Some(0), "{:?}", terminal.drawn());
    assert_restored(&terminal);
    let drawn = terminal.drawn();
    let saved = drawn.find("\x1b[22;0t").expect("saves the title");
    let titled = drawn.find("\x1b]0;").expect("titles the window");
    let left = drawn.rfind(LEAVE_ALTERNATE_SCREEN).expect("leaves");
    let restored = drawn.rfind("\x1b[23;0t").expect("puts the title back");
    assert!(saved < titled && left < restored, "{drawn:?}");
    assert!(drawn.contains("\x1b[?1004h"), "asks for focus reports");
    assert!(
        drawn.rfind("\x1b[?1004l") > drawn.rfind("\x1b[?1004h"),
        "{drawn:?}"
    );
}
