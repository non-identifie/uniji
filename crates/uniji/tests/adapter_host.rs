//! The adapter host, read from the built binary: what it detaches from, what it outlives and what it cleans up.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::{Duration, Instant};

const READY_TIMEOUT: Duration = Duration::from_secs(10);
/// The host's own interval between checks that its socket is still its own.
const SOCKET_CHECK: Duration = Duration::from_secs(5);

struct Host {
    dir: tempfile::TempDir,
}

impl Host {
    fn new() -> Self {
        Self {
            dir: tempfile::tempdir().expect("tempdir"),
        }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    fn socket(&self) -> PathBuf {
        self.path("h.sock")
    }

    fn launch_at(&self, socket: &Path, command: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_uniji"))
            .args(["agent-host", "launch", "--socket"])
            .arg(socket)
            .arg("--log")
            .arg(self.path("h.log"))
            .args(["--idle-timeout", "1"])
            .arg("--")
            .args(command)
            .output()
            .expect("the binary runs")
    }

    fn launch(&self, command: &[&str]) -> Output {
        let output = self.launch_at(&self.socket(), command);
        assert!(
            output.status.success(),
            "launch failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        output
    }

    fn pid(&self) -> u32 {
        read_pid(&self.path("h.sock.pid"))
    }

    fn connect(&self) -> UnixStream {
        let stream = UnixStream::connect(self.socket()).expect("the host listens");
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .expect("read timeout");
        stream
    }
}

/// Stops each host still serving a socket under the fixture's directory,
/// signalling a pid only while `ps` shows it serving that socket.
impl Drop for Host {
    fn drop(&mut self) {
        let hosted = std::fs::read_dir(self.path("hosts"))
            .into_iter()
            .flatten()
            .flatten()
            .map(|entry| entry.path());
        for socket in std::iter::once(self.socket()).chain(hosted) {
            if socket.extension().is_none_or(|ext| ext != "sock") {
                continue;
            }
            let mut pid_file = socket.clone().into_os_string();
            pid_file.push(".pid");
            let Some(pid) = std::fs::read_to_string(&pid_file)
                .ok()
                .and_then(|text| text.trim().parse::<u32>().ok())
            else {
                continue;
            };
            let command = ps_field(pid, "command");
            if command.contains("agent-host serve") && command.contains(&*socket.to_string_lossy())
            {
                let _ = Command::new("kill")
                    .args(["-TERM", &pid.to_string()])
                    .status();
            }
        }
    }
}

fn read_pid(path: &Path) -> u32 {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(text) = std::fs::read_to_string(path)
            && let Ok(pid) = text.trim().parse()
        {
            return pid;
        }
        assert!(Instant::now() < deadline, "no pid at {}", path.display());
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn ps_field(pid: u32, field: &str) -> String {
    let output = Command::new("ps")
        .args(["-o", &format!("{field}="), "-p", &pid.to_string()])
        .output()
        .expect("ps runs");
    String::from_utf8_lossy(&output.stdout).trim().to_string()
}

fn alive(pid: u32) -> bool {
    Command::new("kill")
        .args(["-0", &pid.to_string()])
        .stderr(std::process::Stdio::null())
        .status()
        .is_ok_and(|status| status.success())
}

fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(8);
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn descends_from(pid: u32, ancestor: u32) -> bool {
    let mut current = ps_field(pid, "ppid");
    while let Ok(parent) = current.parse::<u32>() {
        if parent == ancestor {
            return true;
        }
        if parent <= 1 {
            return false;
        }
        current = ps_field(parent, "ppid");
    }
    false
}

fn round_trip(stream: &mut UnixStream, line: &str) -> String {
    stream.write_all(line.as_bytes()).expect("write");
    let mut reply = String::new();
    BufReader::new(stream.try_clone().expect("clone"))
        .read_line(&mut reply)
        .expect("read");
    reply
}

#[test]
fn launch_detaches_serve_from_its_caller() {
    let host = Host::new();
    host.launch(&["cat"]);

    let mut stream = host.connect();
    assert_eq!(round_trip(&mut stream, "ping\n"), "ping\n");

    let pid = host.pid();
    assert!(
        !descends_from(pid, std::process::id()),
        "the host outlives its launcher's tree"
    );
    assert_eq!(
        ps_field(pid, "pgid"),
        pid.to_string(),
        "setsid made the host lead its own group"
    );
}

#[test]
fn launch_fails_when_serve_cannot_bind() {
    let host = Host::new();
    let socket = Path::new("/dev/null/h.sock");
    let started = Instant::now();
    let output = host.launch_at(socket, &["cat"]);

    assert!(!output.status.success());
    assert!(started.elapsed() < READY_TIMEOUT + Duration::from_secs(2));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("/dev/null/h.sock"), "{stderr}");
}

#[test]
fn an_orphan_ends_its_adapter_group_after_the_idle_timeout() {
    let host = Host::new();
    let bg = host.path("bg.pid");
    let script = format!("sleep 600 & echo $! > {}; exec cat", bg.display());
    host.launch(&["sh", "-c", &script]);
    let mut stream = host.connect();
    assert_eq!(round_trip(&mut stream, "x\n"), "x\n");
    let pid = host.pid();
    let sleeper = read_pid(&bg);

    drop(stream);

    wait_until("the host to exit", || !alive(pid));
    wait_until("the backgrounded child to die", || !alive(sleeper));
    assert!(!host.socket().exists());
    assert!(!host.path("h.sock.pid").exists());
}

#[test]
fn a_host_survives_its_daemon_and_takes_the_next_one() {
    let host = Host::new();
    host.launch(&["cat"]);
    let mut first = host.connect();
    assert_eq!(round_trip(&mut first, "x\n"), "x\n");
    let pid = host.pid();
    drop(first);

    let mut second = host.connect();
    second
        .write_all(
            b"{\"jsonrpc\":\"2.0\",\"method\":\"_sh.uniji/resume\",\"params\":{\"acked\":0}}\n",
        )
        .expect("resume");
    assert_eq!(round_trip(&mut second, "y\n"), "y\n");
    assert_eq!(host.pid(), pid);
    assert!(alive(pid));
}

#[test]
fn sigterm_ends_the_host_and_its_adapter_group() {
    let host = Host::new();
    let bg = host.path("bg.pid");
    let script = format!("sleep 600 & echo $! > {}; exec cat", bg.display());
    host.launch(&["sh", "-c", &script]);
    let mut stream = host.connect();
    assert_eq!(round_trip(&mut stream, "x\n"), "x\n");
    let pid = host.pid();
    let sleeper = read_pid(&bg);

    let killed = Command::new("kill")
        .args(["-TERM", &pid.to_string()])
        .status()
        .expect("kill runs");
    assert!(killed.success());

    wait_until("the host to exit", || !alive(pid));
    wait_until("the backgrounded child to die", || !alive(sleeper));
    assert!(!host.socket().exists());
    assert!(!host.path("h.sock.pid").exists());
}

#[test]
fn attach_reports_the_generation_the_host_was_launched_with() {
    let host = Host::new();
    let output = Command::new(env!("CARGO_BIN_EXE_uniji"))
        .args(["agent-host", "launch", "--socket"])
        .arg(host.socket())
        .arg("--log")
        .arg(host.path("h.log"))
        .args(["--idle-timeout", "1", "--", "cat"])
        .env("UNIJI_ADAPTER", "claude")
        .env("UNIJI_GENERATION", "4")
        .output()
        .expect("the binary runs");
    assert!(output.status.success());
    let mut stream = host.connect();
    let reply = round_trip(
        &mut stream,
        &String::from_utf8(uniji_adapter_host::attach::attach_request()).expect("utf-8"),
    );
    let reply: serde_json::Value = serde_json::from_str(&reply).expect("a JSON reply");
    let attached: uniji_adapter_host::attach::Attached =
        serde_json::from_value(reply["result"].clone()).expect("an attach reply");
    assert_eq!(attached.adapter, "claude");
    assert_eq!(attached.generation, 4);
    assert_eq!(attached.command, vec!["cat".to_string()]);
}

#[test]
fn an_exited_adapter_closes_the_connection() {
    let host = Host::new();
    host.launch(&["sh", "-c", "read line; echo got-$line; exit 3"]);
    let mut stream = host.connect();
    stream
        .set_read_timeout(Some(Duration::from_secs(20)))
        .expect("read timeout");
    let pid = host.pid();

    stream.write_all(b"x\n").expect("write");
    let mut read = String::new();
    std::io::Read::read_to_string(&mut stream, &mut read).expect("read to EOF");
    let told = read
        .strip_prefix("got-x\n")
        .expect("the adapter's line first");
    let told: serde_json::Value = serde_json::from_str(told).expect("one frame");
    assert_eq!(told["method"], "_sh.uniji/adapter_exited");
    assert_eq!(told["params"], serde_json::json!({"seq": 0, "code": 3}));

    wait_until("the host to exit", || !alive(pid));
    assert!(!host.socket().exists());
}

#[test]
fn a_host_told_goodbye_ends_without_lingering() {
    let host = Host::new();
    host.launch(&["sh", "-c", "read line; echo got-$line; kill -TERM $$"]);
    let mut stream = host.connect();
    let pid = host.pid();

    stream.write_all(b"x\n").expect("write");
    let mut lines = BufReader::new(stream).lines();
    let mut line = || lines.next().expect("a line").expect("read");
    assert_eq!(line(), "got-x");
    let told: serde_json::Value = serde_json::from_str(&line()).expect("one frame");
    assert_eq!(told["params"], serde_json::json!({"seq": 0, "signal": 15}));

    drop(lines);
    let closed = Instant::now();
    wait_until("the host to exit", || !alive(pid));
    assert!(closed.elapsed() < Duration::from_secs(5));
}

#[test]
fn a_stale_socket_file_is_replaced() {
    let host = Host::new();
    std::fs::write(host.socket(), "stale").expect("stale file");
    host.launch(&["cat"]);
    let mut stream = host.connect();
    assert_eq!(round_trip(&mut stream, "x\n"), "x\n");
}

#[test]
fn adapter_stderr_reaches_the_log() {
    let host = Host::new();
    host.launch(&["sh", "-c", "echo boom >&2; exec cat"]);
    let mut stream = host.connect();
    assert_eq!(round_trip(&mut stream, "x\n"), "x\n");
    let pid = host.pid();
    drop(stream);
    wait_until("the host to exit", || !alive(pid));

    let log = std::fs::read_to_string(host.path("h.log")).expect("the log");
    assert!(log.contains("boom"), "{log}");
}

fn hosted(dir: &Path) -> uniji_adapter_host::hosted::AdapterSpawn {
    uniji_adapter_host::hosted::AdapterSpawn::Hosted {
        program: PathBuf::from(env!("CARGO_BIN_EXE_uniji")),
        hosts_dir: dir.join("hosts"),
        idle_timeout: Duration::from_secs(1),
    }
}

async fn open_session(runner: uniji_daemon::adapter::AdapterRunner, name: &str) -> String {
    let (state, _events) = uniji_daemon::testing::harness(vec![(name.to_string(), runner)]);
    let request = uniji_protocol::request::ClientRequest::NewSession(
        uniji_protocol::session::NewSessionRequest::default(),
    );
    let refusal = uniji_daemon::ipc::handle_request(request, &state)
        .await
        .expect_err("an adapter that exits before initialize fails its session");
    format!("{refusal:?}")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_hosted_adapter_is_told_its_socket_name_and_generation() {
    let host = Host::new();
    let seen = host.path("seen");
    let command = format!(
        "sh -c 'printf \"%s %s %s\\n\" \"$UNIJI_SOCKET\" \"$UNIJI_ADAPTER\" \"$UNIJI_GENERATION\" >> {}'",
        seen.display()
    );
    let runner = uniji_daemon::acp::command_runner(
        command,
        PathBuf::from("/tmp/uniji-declared.sock"),
        hosted(host.dir.path()),
    );
    let (state, _events) = uniji_daemon::testing::harness(vec![("echoer".to_string(), runner)]);

    for _ in 0..2 {
        let request = uniji_protocol::request::ClientRequest::NewSession(
            uniji_protocol::session::NewSessionRequest::default(),
        );
        assert!(
            uniji_daemon::ipc::handle_request(request, &state)
                .await
                .is_err(),
            "an adapter that exits before initialize fails its session"
        );
    }

    assert_eq!(
        std::fs::read_to_string(&seen).expect("the adapter ran"),
        "/tmp/uniji-declared.sock echoer 1\n/tmp/uniji-declared.sock echoer 2\n",
        "the respawn carries the next generation"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_hosted_adapter_that_dies_has_its_stderr_in_the_refusal() {
    let host = Host::new();
    let command = "sh -c 'echo no space left on device >&2; exit 1'".to_string();
    let runner = uniji_daemon::acp::command_runner(
        command,
        PathBuf::from("/tmp/uniji-declared.sock"),
        hosted(host.dir.path()),
    );
    let refusal = open_session(runner, "dying").await;
    assert!(refusal.contains("no space left on device"), "got {refusal}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_hosted_adapter_is_not_the_daemons_descendant() {
    let host = Host::new();
    let marker = host.path("a.pid");
    let command = format!("sh -c 'echo $$ > {}; exec cat'", marker.display());
    let runner = uniji_daemon::acp::command_runner(
        command,
        PathBuf::from("/tmp/uniji-declared.sock"),
        hosted(host.dir.path()),
    );
    let (state, _events) = uniji_daemon::testing::harness(vec![("cat".to_string(), runner)]);
    let request = uniji_protocol::request::ClientRequest::NewSession(
        uniji_protocol::session::NewSessionRequest::default(),
    );
    let session = tokio::spawn(async move {
        let _ = uniji_daemon::ipc::handle_request(request, &state).await;
    });

    let adapter = read_pid(&marker);
    let me = std::process::id().to_string();
    let mut pid = adapter.to_string();
    while pid != "1" && !pid.is_empty() {
        assert_ne!(pid, me, "the adapter descends from the daemon");
        pid = ps_field(pid.parse().expect("a pid"), "ppid");
    }
    session.abort();
}

#[test]
fn a_host_nobody_connects_to_ends_its_adapter() {
    let host = Host::new();
    let marker = host.path("a.pid");
    let script = format!("echo $$ > {}; exec cat", marker.display());
    host.launch(&["sh", "-c", &script]);
    let pid = host.pid();
    let adapter = read_pid(&marker);

    let deadline = Instant::now() + READY_TIMEOUT + Duration::from_secs(5);
    while alive(pid) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(!alive(pid), "the host gave up on its daemon");
    assert!(!alive(adapter), "and took its adapter with it");
    assert!(!host.socket().exists());
}

#[test]
fn output_written_as_the_adapter_exits_still_arrives() {
    let host = Host::new();
    host.launch(&["sh", "-c", "(sleep 0.3; echo last) & exit 0"]);
    let stream = host.connect();
    let mut line = String::new();
    BufReader::new(stream).read_line(&mut line).expect("read");
    assert_eq!(line, "last\n");
}

#[test]
fn an_adapter_that_cannot_spawn_fails_launch() {
    let host = Host::new();
    let script = host.path("not-executable");
    std::fs::write(&script, "#!/bin/sh\n").expect("script");
    let output = host.launch_at(&host.socket(), &[script.to_str().expect("utf-8")]);

    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("spawning agent"), "{stderr}");
    assert!(!host.socket().exists());
    assert!(!host.path("h.sock.pid").exists());
}

#[test]
fn the_host_log_stays_bounded_and_keeps_the_latest_lines() {
    let host = Host::new();
    let script = "yes 'a line of a chatty adapter padded to about a hundred bytes ...........................' | head -n 6000 >&2; echo last-words >&2; exec cat";
    host.launch(&["sh", "-c", script]);
    let mut stream = host.connect();
    assert_eq!(round_trip(&mut stream, "x\n"), "x\n");
    let pid = host.pid();
    drop(stream);
    wait_until("the host to exit", || !alive(pid));

    let log = host.path("h.log");
    let size = std::fs::metadata(&log).expect("the log").len();
    assert!(size <= 256 * 1024, "the log grew to {size} bytes");
    let text = std::fs::read_to_string(&log).expect("the log");
    assert!(
        text.trim_end().ends_with("last-words"),
        "the latest line is kept"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn attach_reads_a_launched_hosts_identity() {
    let host = Host::new();
    let output = Command::new(env!("CARGO_BIN_EXE_uniji"))
        .args(["agent-host", "launch", "--socket"])
        .arg(host.socket())
        .arg("--log")
        .arg(host.path("h.log"))
        .args(["--idle-timeout", "1", "--", "cat"])
        .env("UNIJI_ADAPTER", "echoer")
        .env("UNIJI_GENERATION", "2")
        .output()
        .expect("the binary runs");
    assert!(output.status.success());

    let (_stream, attached) = uniji_adapter_host::hosted::attach(&host.socket())
        .await
        .expect("the host answers");
    assert_eq!(attached.adapter, "echoer");
    assert_eq!(attached.generation, 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn attach_to_a_socket_nobody_listens_on_is_no_listener() {
    let host = Host::new();
    std::fs::write(host.socket(), "stale").expect("stale file");
    let attached = uniji_adapter_host::hosted::attach(&host.socket()).await;
    assert!(
        matches!(
            attached,
            Err(uniji_adapter_host::hosted::Unreachable::NoListener)
        ),
        "{:?}",
        attached.map(|(_, attached)| attached)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn attach_to_a_listener_that_never_answers_is_no_answer() {
    let host = Host::new();
    let _listener = std::os::unix::net::UnixListener::bind(host.socket()).expect("bind");
    let started = Instant::now();
    let attached = uniji_adapter_host::hosted::attach(&host.socket()).await;
    assert!(
        matches!(
            attached,
            Err(uniji_adapter_host::hosted::Unreachable::NoAnswer(_))
        ),
        "{:?}",
        attached.map(|(_, attached)| attached)
    );
    assert!(
        started.elapsed() < uniji_adapter_host::hosted::ATTACH_TIMEOUT + Duration::from_secs(1)
    );
}

#[test]
fn stop_host_ends_a_launched_host() {
    let host = Host::new();
    host.launch(&["cat"]);
    let pid = host.pid();
    uniji_adapter_host::hosted::stop_host(&host.socket());
    wait_until("the host to exit", || !alive(pid));
    assert!(!host.socket().exists());
    assert!(!host.path("h.sock.pid").exists());
}

#[test]
fn a_stopped_host_leaves_a_replacements_files_alone() {
    let host = Host::new();
    host.launch(&["cat"]);
    let pid = host.pid();
    let mut daemon = host.connect();
    daemon.write_all(b"attached\n").expect("write");
    let mut echoed = String::new();
    BufReader::new(&daemon)
        .read_line(&mut echoed)
        .expect("read");
    assert_eq!(
        echoed, "attached\n",
        "an attached host outlives its replaced socket"
    );
    std::fs::remove_file(host.socket()).expect("the old socket");
    let _replacement =
        std::os::unix::net::UnixListener::bind(host.socket()).expect("a replacement binds");
    std::thread::sleep(SOCKET_CHECK + Duration::from_secs(1));
    daemon.write_all(b"still\n").expect("write");
    echoed.clear();
    BufReader::new(&daemon)
        .read_line(&mut echoed)
        .expect("read");
    assert_eq!(echoed, "still\n", "the host answers past a socket check");
    std::fs::write(host.path("h.sock.pid"), "999999").expect("the replacement's pid");

    let killed = Command::new("kill")
        .args(["-TERM", &pid.to_string()])
        .status()
        .expect("kill runs");
    assert!(killed.success());
    wait_until("the old host to exit", || !alive(pid));

    assert!(host.socket().exists(), "the replacement's socket is kept");
    assert_eq!(
        std::fs::read_to_string(host.path("h.sock.pid")).expect("the pid file"),
        "999999"
    );
}

#[test]
fn a_replaced_orphan_leaves_its_successors_sockets() {
    let host = Host::new();
    host.launch(&["cat"]);
    let pid = host.pid();
    let status = host.path("h.sock.status");
    std::fs::remove_file(host.socket()).expect("the old socket");
    std::fs::remove_file(&status).expect("the old status socket");
    let _successor =
        std::os::unix::net::UnixListener::bind(host.socket()).expect("a successor binds");
    let _successor_status =
        std::os::unix::net::UnixListener::bind(&status).expect("its status binds");

    wait_until("the replaced host to exit", || !alive(pid));

    assert!(host.socket().exists(), "the successor's socket is kept");
    assert!(status.exists(), "and its status socket");
}

#[test]
fn an_orphan_whose_socket_is_removed_removes_its_other_files() {
    let host = Host::new();
    host.launch(&["cat"]);
    let pid = host.pid();
    std::fs::remove_file(host.socket()).expect("the socket");

    wait_until("the unreachable host to exit", || !alive(pid));

    assert!(
        !host.path("h.sock.status").exists(),
        "its status socket goes"
    );
    assert!(!host.path("h.sock.pid").exists(), "and its pid file");
}

/// Hosts launched under `home`'s data dir, where `uniji agent-host stop` looks.
fn launch_named(home: &Path, name: &str) -> u32 {
    launch_named_running(home, name, &["cat"])
}

fn launch_named_running(home: &Path, name: &str, command: &[&str]) -> u32 {
    let hosts = uniji_config::Instance::resolve(None, Some(&home.join(".uniji")))
        .expect("resolves")
        .hosts_dir();
    std::fs::create_dir_all(&hosts).expect("the hosts dir");
    let socket = hosts.join(format!("{name}.sock"));
    let launched = Command::new(env!("CARGO_BIN_EXE_uniji"))
        .args(["agent-host", "launch", "--socket"])
        .arg(&socket)
        .arg("--log")
        .arg(hosts.join(format!("{name}.log")))
        .arg("--")
        .args(command)
        .output()
        .expect("the binary runs");
    assert!(launched.status.success(), "{launched:?}");
    read_pid(&hosts.join(format!("{name}.sock.pid")))
}

fn stop(home: &Path, name: Option<&str>) -> Output {
    Command::new(env!("CARGO_BIN_EXE_uniji"))
        .env("HOME", home)
        .args(["agent-host", "stop", "--data-dir"])
        .arg(home.join(".uniji"))
        .args(name)
        .output()
        .expect("the binary runs")
}

fn sockets_left(home: &Path) -> Vec<PathBuf> {
    uniji_adapter_host::hosted::host_sockets(&home.join(".uniji").join("hosts"))
        .expect("the hosts directory reads")
}

struct Daemon(std::process::Child);

impl Drop for Daemon {
    fn drop(&mut self) {
        crate::support::stop(&mut self.0);
    }
}

fn start_daemon(home: &Path, agent: &str) -> Daemon {
    let mut command = Command::new(env!("CARGO_BIN_EXE_uniji"));
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("UNIJI_") {
            command.env_remove(&name);
        }
    }
    let daemon = command
        .args(["daemon", "--agent", agent, "--data-dir"])
        .arg(home.join(".uniji"))
        .current_dir(home)
        .env("HOME", home)
        .env("XDG_CONFIG_HOME", home.join(".config"))
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .expect("the daemon starts");
    Daemon(daemon)
}

#[test]
fn a_daemon_listens_past_an_agent_that_never_answered_initialize() {
    let home = tempfile::tempdir().expect("tempdir");
    let hosts = home.path().join(".uniji/hosts");
    std::fs::create_dir_all(&hosts).expect("the hosts dir");
    let socket = hosts.join("stub.1.sock");
    let launched = Command::new(env!("CARGO_BIN_EXE_uniji"))
        .args(["agent-host", "launch", "--socket"])
        .arg(&socket)
        .arg("--log")
        .arg(hosts.join("stub.1.log"))
        .args(["--idle-timeout", "60", "--", "tail", "-f", "/dev/null"])
        .env("UNIJI_ADAPTER", "stub")
        .env("UNIJI_GENERATION", "1")
        .output()
        .expect("the binary runs");
    assert!(launched.status.success(), "{launched:?}");
    let host = read_pid(&hosts.join("stub.1.sock.pid"));

    let started = Instant::now();
    let _daemon = start_daemon(home.path(), "stub=tail -f /dev/null");
    let listening = home.path().join(".uniji/uniji.sock");
    while UnixStream::connect(&listening).is_err() {
        if started.elapsed() > Duration::from_secs(20) {
            stop(home.path(), None);
            panic!("the daemon never listened");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    wait_until("the stuck agent's host to exit", || !alive(host));
    assert!(!socket.exists());
}

#[test]
fn stop_leaves_no_host_running() {
    let home = tempfile::tempdir().expect("tempdir");
    let first = launch_named(home.path(), "stub.1");
    let second = launch_named(home.path(), "stub.2");

    let stopped = stop(home.path(), None);
    assert!(stopped.status.success(), "{stopped:?}");
    let said = String::from_utf8_lossy(&stopped.stdout);
    assert!(
        said.contains("stopped stub.1") && said.contains("stopped stub.2"),
        "{said}"
    );
    assert!(!alive(first) && !alive(second));
    assert_eq!(sockets_left(home.path()), Vec::<PathBuf>::new());
}

#[test]
fn stop_by_name_leaves_the_others_running() {
    let home = tempfile::tempdir().expect("tempdir");
    let first = launch_named(home.path(), "stub.1");
    let second = launch_named(home.path(), "stub.2");

    let stopped = stop(home.path(), Some("stub.1"));
    assert!(stopped.status.success(), "{stopped:?}");
    assert!(!alive(first));
    assert!(alive(second));
    assert!(stop(home.path(), None).status.success());
}

#[test]
fn stop_refuses_a_name_no_host_has_with_exit_ten() {
    let home = tempfile::tempdir().expect("tempdir");
    let stopped = stop(home.path(), Some("ghost.9"));
    assert_eq!(stopped.status.code(), Some(10));
    let said = String::from_utf8_lossy(&stopped.stderr);
    assert!(said.contains("no agent host named ghost.9"), "{said}");
}

#[tokio::test]
async fn stopping_a_silent_socket_removes_it() {
    let dir = tempfile::tempdir().expect("tempdir");
    let socket = dir.path().join("wedged.1.sock");
    let _listener = std::os::unix::net::UnixListener::bind(&socket).expect("bind");
    let stopped =
        uniji_adapter_host::hosted::stop_and_wait(&socket, uniji_adapter_host::hosted::STOP_GRACE)
            .await;
    assert!(stopped);
    assert!(!socket.exists());
}

#[test]
fn stop_ends_a_host_that_accepts_but_never_answers() {
    let home = tempfile::tempdir().expect("tempdir");
    let pid = launch_named(home.path(), "stub.1");
    let frozen = Command::new("kill")
        .args(["-STOP", &pid.to_string()])
        .status()
        .expect("kill runs");
    assert!(frozen.success());

    let stopped = stop(home.path(), None);
    assert!(stopped.status.success(), "{stopped:?}");
    wait_until("the frozen host to die", || !alive(pid));
}

#[test]
fn a_host_on_another_wire_version_is_stopped_too() {
    let dir = tempfile::tempdir().expect("tempdir");
    let host = uniji_daemon::testing::ForeignHost::start(dir.path(), "stub", 1, 2, vec![], vec![]);
    let mut process = Command::new("sleep").arg("60").spawn().expect("sleep runs");
    let pid = process.id();
    let reaper = std::thread::spawn(move || process.wait());
    std::fs::write(uniji_adapter_host::pid_path(host.socket()), pid.to_string())
        .expect("the pid file");

    let stopped = tokio::runtime::Runtime::new().expect("a runtime").block_on(
        uniji_adapter_host::hosted::stop_and_wait(
            host.socket(),
            uniji_adapter_host::hosted::STOP_GRACE,
        ),
    );
    assert!(stopped);
    let _ = reaper.join();
    assert!(!host.socket().exists());
}

#[test]
fn killing_a_frozen_host_reaches_its_adapters_group() {
    let home = tempfile::tempdir().expect("tempdir");
    let bg = home.path().join("bg.pid");
    let script = format!("sleep 600 & echo $! > {}; exec cat", bg.display());
    let pid = launch_named_running(home.path(), "stub.1", &["sh", "-c", &script]);
    let sleeper = read_pid(&bg);
    let frozen = Command::new("kill")
        .args(["-STOP", &pid.to_string()])
        .status()
        .expect("kill runs");
    assert!(frozen.success());

    assert!(stop(home.path(), None).status.success());
    wait_until("the frozen host to die", || !alive(pid));
    wait_until("the adapter's backgrounded child to die", || {
        !alive(sleeper)
    });
}

/// How long a host waits for its path's previous host before refusing to start.
const PATH_LOCK_WAIT: Duration = Duration::from_secs(8);

#[test]
fn a_launch_at_a_live_hosts_path_is_refused_and_the_host_keeps_its_files() {
    let host = Host::new();
    host.launch(&["cat"]);
    let mut daemon = host.connect();
    let pid = host.pid();

    let started = Instant::now();
    let refused = host.launch_at(&host.socket(), &["cat"]);

    assert!(!refused.status.success());
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(stderr.contains("another agent host holds"), "{stderr}");
    assert!(
        started.elapsed() >= PATH_LOCK_WAIT,
        "it waited for the path"
    );
    assert!(started.elapsed() < READY_TIMEOUT + Duration::from_secs(2));
    assert_eq!(host.pid(), pid, "the pid file is still the live host's");
    assert!(host.path("h.sock.status").exists());
    assert_eq!(
        round_trip(&mut daemon, "x\n"),
        "x\n",
        "the live host still serves"
    );
}

fn serving_pids(socket: &Path) -> Vec<u32> {
    let output = Command::new("pgrep")
        .args([
            "-f",
            &format!("agent-host serve --socket {}", socket.display()),
        ])
        .output()
        .expect("pgrep runs");
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .filter_map(|line| line.trim().parse().ok())
        .collect()
}

/// Launches a successor while the predecessor still runs, ends the
/// predecessor with `end`, and checks every file the successor wrote is kept.
fn a_successor_outlives_its_predecessors_exit(command: &[&str], end: impl FnOnce(UnixStream, u32)) {
    let host = Host::new();
    host.launch(command);
    let daemon = host.connect();
    let predecessor = host.pid();

    let successor = Command::new(env!("CARGO_BIN_EXE_uniji"))
        .args(["agent-host", "launch", "--socket"])
        .arg(host.socket())
        .arg("--log")
        .arg(host.path("successor.log"))
        .args(["--idle-timeout", "30", "--", "cat"])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("the binary runs");
    wait_until("the successor to contend for the path", || {
        serving_pids(&host.socket())
            .iter()
            .any(|&pid| pid != predecessor)
    });
    // Its first lock attempt is its first step once serving; this outlasts it.
    std::thread::sleep(Duration::from_millis(200));
    end(daemon, predecessor);
    let launched = successor.wait_with_output().expect("the launch ends");
    assert!(
        launched.status.success(),
        "the successor starts once the path is free: {}",
        String::from_utf8_lossy(&launched.stderr)
    );
    wait_until("the predecessor to exit", || !alive(predecessor));

    let pid = host.pid();
    assert_ne!(pid, predecessor);
    assert!(alive(pid));
    assert!(host.socket().exists(), "the successor's socket is kept");
    assert!(host.path("h.sock.status").exists(), "and its status socket");
    let mut stream = host.connect();
    assert_eq!(round_trip(&mut stream, "x\n"), "x\n");
}

#[test]
fn a_successor_outlives_a_predecessor_ending_on_its_idle_timeout() {
    a_successor_outlives_its_predecessors_exit(&["cat"], |daemon, _| drop(daemon));
}

#[test]
fn a_successor_outlives_a_predecessor_ending_on_sigterm() {
    a_successor_outlives_its_predecessors_exit(&["cat"], |_daemon, pid| {
        let killed = Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .status()
            .expect("kill runs");
        assert!(killed.success());
    });
}

#[test]
fn a_successor_outlives_a_predecessor_ending_on_its_adapters_exit() {
    a_successor_outlives_its_predecessors_exit(
        &["sh", "-c", "read line; exit 3"],
        |mut daemon, _| {
            daemon
                .set_read_timeout(Some(Duration::from_secs(20)))
                .expect("read timeout");
            daemon.write_all(b"x\n").expect("write");
            let told = BufReader::new(daemon)
                .lines()
                .map_while(Result::ok)
                .any(|line| line.contains("_sh.uniji/adapter_exited"));
            assert!(told, "the host tells its daemon the adapter exited");
        },
    );
}

#[test]
fn a_lock_file_left_by_a_killed_host_does_not_block_the_next() {
    let host = Host::new();
    host.launch(&["cat"]);
    let pid = host.pid();
    let killed = Command::new("kill")
        .args(["-KILL", &pid.to_string()])
        .status()
        .expect("kill runs");
    assert!(killed.success());
    wait_until("the killed host to exit", || !alive(pid));
    assert!(
        host.path("h.sock.lock").exists(),
        "the killed host left its lock file"
    );

    let started = Instant::now();
    host.launch(&["cat"]);

    assert!(
        started.elapsed() < PATH_LOCK_WAIT,
        "nothing waited on the stale lock"
    );
    let mut stream = host.connect();
    assert_eq!(round_trip(&mut stream, "x\n"), "x\n");
}
