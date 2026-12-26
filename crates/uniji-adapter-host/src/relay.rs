//! The adapter host's relay: one adapter's stdio on one side, whichever
//! daemon is attached on the other, and the adapter kept running between
//! daemons until an idle timeout.

use std::future::Future;
use std::os::unix::fs::MetadataExt as _;
use std::os::unix::fs::PermissionsExt as _;
use std::os::unix::process::ExitStatusExt as _;
use std::path::{Path, PathBuf};
use std::process::ExitStatus;
use std::time::Duration;

use anyhow::Result;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::UnixListener;
use tokio::net::unix::OwnedWriteHalf;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::attach::{
    ADAPTER_EXITED_METHOD, Attached, HostExit, HostIdentity, HostStatus, OVERFLOWED_METHOD,
};
use crate::ledger::{FromAdapter, FromDaemon, Ledger};

/// How long output the adapter's children still write after it exits is relayed.
pub(crate) const DRAIN_TIMEOUT: Duration = Duration::from_secs(2);
/// How long a daemon told of the adapter's exit has to close its connection.
const LINGER_TIMEOUT: Duration = Duration::from_secs(8);
const LINES_BUFFERED: usize = 256;
/// How often a host with no daemon attached checks that one could still reach it.
pub(crate) const SOCKET_CHECK: Duration = Duration::from_secs(5);

pub(crate) struct RelayTiming {
    pub(crate) first_attach: Duration,
    pub(crate) idle: Duration,
    pub(crate) socket_check: Duration,
    pub(crate) replay_cap: usize,
}

/// The daemon's socket, and the one `uniji agent-host list` reads a host's status on.
pub(crate) struct HostListeners {
    pub(crate) daemon: UnixListener,
    pub(crate) status: UnixListener,
    pub(crate) socket: SocketFile,
}

/// The file the daemon's socket was bound at. Once it is removed or replaced,
/// no daemon can attach to this host again.
#[derive(Debug)]
pub(crate) struct SocketFile {
    path: PathBuf,
    bound: Option<(u64, u64)>,
}

impl SocketFile {
    pub(crate) fn of(path: &Path) -> Self {
        Self {
            path: path.to_path_buf(),
            bound: file_id(path),
        }
    }

    fn is_current(&self) -> bool {
        self.bound.is_some() && file_id(&self.path) == self.bound
    }
}

fn file_id(path: &Path) -> Option<(u64, u64)> {
    std::fs::symlink_metadata(path)
        .ok()
        .map(|meta| (meta.dev(), meta.ino()))
}

impl HostListeners {
    /// Binds both at `socket`, replacing whatever files a dead host left there, and
    /// leaves them to this user alone.
    pub(crate) fn bind(socket: &Path) -> std::io::Result<Self> {
        let status = crate::status_path(socket);
        let _ = std::fs::remove_file(socket);
        let _ = std::fs::remove_file(&status);
        let listeners = Self {
            daemon: UnixListener::bind(socket)?,
            status: UnixListener::bind(&status)?,
            socket: SocketFile::of(socket),
        };
        for path in [socket, status.as_path()] {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(crate::SOCKET_MODE))?;
        }
        Ok(listeners)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum HostEnd {
    AdapterExited,
    Orphaned,
    NeverAttached,
    Unreachable,
    Stopped,
}

struct Attachment {
    write: OwnedWriteHalf,
    lines: mpsc::Receiver<Vec<u8>>,
    reader: JoinHandle<()>,
    /// A re-attaching daemon is sent only replies to its own requests until it
    /// asks for the rest with `_sh.uniji/resume`, once its sessions are bound.
    resumed: bool,
}

impl Drop for Attachment {
    fn drop(&mut self) {
        self.reader.abort();
    }
}

impl Attachment {
    fn new(stream: tokio::net::UnixStream, resumed: bool) -> Self {
        let (read, write) = stream.into_split();
        let (tx, lines) = mpsc::channel(LINES_BUFFERED);
        Self {
            write,
            lines,
            reader: tokio::spawn(read_lines(read, tx)),
            resumed,
        }
    }
}

async fn read_lines<R: AsyncRead + Unpin>(read: R, tx: mpsc::Sender<Vec<u8>>) {
    let mut reader = BufReader::new(read);
    loop {
        let mut line = Vec::new();
        match reader.read_until(b'\n', &mut line).await {
            Ok(read) if read > 0 => {
                if tx.send(line).await.is_err() {
                    return;
                }
            }
            _ => return,
        }
    }
}

/// Off the relay's loop, so a write the adapter is slow to read never stops
/// the loop draining the adapter's output.
async fn write_lines<W: AsyncWrite + Unpin>(
    mut write: W,
    mut lines: mpsc::UnboundedReceiver<Vec<u8>>,
) {
    while let Some(line) = lines.recv().await {
        if write.write_all(&line).await.is_err() {
            return;
        }
    }
}

async fn next_daemon_line(daemon: &mut Option<Attachment>) -> Option<Vec<u8>> {
    match daemon {
        Some(attachment) => attachment.lines.recv().await,
        None => std::future::pending().await,
    }
}

/// Relays between the adapter and the attached daemon until `adapter_exit`
/// resolves, nobody attaches in time, the host has been an orphan for
/// `timing.idle` with nothing left unanswered, or its socket file is gone
/// while no daemon is attached, unanswered or not.
pub(crate) async fn relay<R, W, E>(
    listeners: &HostListeners,
    from_adapter: R,
    to_adapter: W,
    adapter_exit: E,
    identity: HostIdentity,
    timing: RelayTiming,
) -> Result<HostEnd>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
    E: Future<Output = Option<ExitStatus>>,
{
    let (adapter_tx, mut adapter_rx) = mpsc::channel(LINES_BUFFERED);
    let _adapter_reader = AbortOnDrop(tokio::spawn(read_lines(from_adapter, adapter_tx)));
    let (stdin_tx, stdin_rx) = mpsc::unbounded_channel();
    let _adapter_writer = AbortOnDrop(tokio::spawn(write_lines(to_adapter, stdin_rx)));
    let mut ledger = Ledger::with_replay_cap(timing.replay_cap);
    let mut daemon: Option<Attachment> = None;
    let mut deadline = Some(Instant::now() + timing.first_attach);
    let mut ever_attached = false;
    let mut adapter_exit = std::pin::pin!(adapter_exit);
    let listener = &listeners.daemon;
    let mut socket_check = tokio::time::interval(timing.socket_check);
    socket_check.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    let status = loop {
        let orphan_deadline = deadline;
        tokio::select! {
            probed = listeners.status.accept() => {
                let Ok((stream, _)) = probed else { continue };
                let status = host_status(&ledger, &identity, daemon.is_some(), deadline);
                tokio::spawn(answer_status(stream, status));
            }
            accepted = listener.accept() => {
                let Ok((stream, _)) = accepted else { continue };
                if daemon.take().is_some() {
                    ledger.detach();
                }
                daemon = Some(Attachment::new(stream, !ever_attached));
                ever_attached = true;
                deadline = None;
            }
            line = next_daemon_line(&mut daemon) => {
                let Some(line) = line else {
                    daemon = None;
                    ledger.detach();
                    deadline = idle_deadline(&ledger, &timing);
                    continue;
                };
                let answer = match ledger.take_daemon_line(&line) {
                    FromDaemon::Forward(line) => {
                        if stdin_tx.send(line).is_err() {
                            break settle(adapter_exit).await;
                        }
                        continue;
                    }
                    FromDaemon::AnswerAttach(id) => {
                        let attached = serde_json::to_value(ledger.attached(&identity))?;
                        Ledger::reply(&id, &attached)
                    }
                    FromDaemon::AnswerInitialize(id) => match ledger.initialize_result() {
                        Some(result) => Ledger::reply(&id, result),
                        None => continue,
                    },
                    FromDaemon::Consumed => continue,
                    FromDaemon::Resume { acked } => {
                        if !resume(&mut daemon, &ledger, acked).await {
                            ledger.detach();
                            deadline = idle_deadline(&ledger, &timing);
                        }
                        continue;
                    }
                };
                if !send_to_daemon(&mut daemon, &answer).await {
                    ledger.detach();
                    deadline = idle_deadline(&ledger, &timing);
                }
            }
            line = adapter_rx.recv(), if ever_attached => {
                let Some(line) = line else {
                    break settle(adapter_exit).await;
                };
                if !deliver(&mut daemon, ledger.take_adapter_line(&line)).await {
                    ledger.detach();
                }
                if daemon.is_none() {
                    deadline = orphan_deadline_after(deadline, &ledger, &timing);
                }
            }
            status = &mut adapter_exit => {
                if !ever_attached
                    && let Some(first_attach) = deadline
                    && let Ok(Ok((stream, _))) =
                        tokio::time::timeout_at(first_attach, listener.accept()).await
                {
                    daemon = Some(Attachment::new(stream, true));
                }
                break status;
            }
            _ = socket_check.tick(), if daemon.is_none() => {
                if !listeners.socket.is_current() {
                    return Ok(HostEnd::Unreachable);
                }
            }
            () = sleep_until(orphan_deadline) => {
                return Ok(if ever_attached { HostEnd::Orphaned } else { HostEnd::NeverAttached });
            }
        }
    };
    drain_and_tell_exit(&mut adapter_rx, &mut daemon, &mut ledger, status).await;
    Ok(HostEnd::AdapterExited)
}

async fn drain_and_tell_exit(
    adapter_rx: &mut mpsc::Receiver<Vec<u8>>,
    daemon: &mut Option<Attachment>,
    ledger: &mut Ledger,
    status: Option<ExitStatus>,
) {
    let _ = tokio::time::timeout(DRAIN_TIMEOUT, async {
        while let Some(line) = adapter_rx.recv().await {
            deliver(daemon, ledger.take_adapter_line(&line)).await;
        }
    })
    .await;
    tell_exit(daemon, ledger, status).await;
}

/// An exit that shows first as a closed pipe is waited for.
async fn settle(adapter_exit: impl Future<Output = Option<ExitStatus>>) -> Option<ExitStatus> {
    tokio::time::timeout(2 * DRAIN_TIMEOUT, adapter_exit)
        .await
        .ok()
        .flatten()
}

/// The daemon closes the connection once it has persisted what came before the exit: closing
/// first would fail its acknowledgements, and the connection with them.
async fn tell_exit(daemon: &mut Option<Attachment>, ledger: &Ledger, status: Option<ExitStatus>) {
    if !daemon.as_ref().is_some_and(|attachment| attachment.resumed) {
        return;
    }
    let exit = HostExit {
        seq: ledger.last_seq(),
        code: status.and_then(|status| status.code()),
        signal: status.and_then(|status| status.signal()),
    };
    let notice = serde_json::json!({
        "jsonrpc": "2.0", "method": ADAPTER_EXITED_METHOD, "params": exit,
    });
    send_to_daemon(daemon, format!("{notice}\n").as_bytes()).await;
    let closed = async { while next_daemon_line(daemon).await.is_some() {} };
    let _ = tokio::time::timeout(LINGER_TIMEOUT, closed).await;
}

struct AbortOnDrop(JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

fn host_status(
    ledger: &Ledger,
    identity: &HostIdentity,
    attached: bool,
    deadline: Option<Instant>,
) -> HostStatus {
    let Attached {
        wire_version,
        adapter,
        generation,
        command,
        sessions,
        turns,
        asking,
        ..
    } = ledger.attached(identity);
    HostStatus {
        wire_version,
        adapter,
        generation,
        command,
        pid: std::process::id(),
        attached,
        idle_exit_in_secs: deadline
            .filter(|_| !attached)
            .map(|deadline| deadline.saturating_duration_since(Instant::now()).as_secs()),
        sessions,
        turns,
        asking,
    }
}

/// Off the relay's loop, so a probe that never reads cannot stall the adapter.
async fn answer_status(mut stream: tokio::net::UnixStream, status: HostStatus) {
    let Ok(mut line) = serde_json::to_vec(&status) else {
        return;
    };
    line.push(b'\n');
    let _ = tokio::time::timeout(DRAIN_TIMEOUT, stream.write_all(&line)).await;
}

fn idle_deadline(ledger: &Ledger, timing: &RelayTiming) -> Option<Instant> {
    (ledger.unanswered() == 0 && !ledger.is_asking()).then(|| Instant::now() + timing.idle)
}

/// An armed deadline is kept rather than pushed back by each line, and cleared
/// once something is left unanswered.
fn orphan_deadline_after(
    armed: Option<Instant>,
    ledger: &Ledger,
    timing: &RelayTiming,
) -> Option<Instant> {
    idle_deadline(ledger, timing).map(|fresh| armed.unwrap_or(fresh))
}

/// False when the daemon could not be written to.
async fn resume(daemon: &mut Option<Attachment>, ledger: &Ledger, acked: u64) -> bool {
    if let Some(attachment) = daemon.as_mut() {
        attachment.resumed = true;
    }
    for line in ledger.resumed_from(acked) {
        if !send_to_daemon(daemon, &line).await {
            return false;
        }
    }
    !ledger.overflowed() || send_to_daemon(daemon, &overflowed_notice()).await
}

fn overflowed_notice() -> Vec<u8> {
    format!("{{\"jsonrpc\":\"2.0\",\"method\":\"{OVERFLOWED_METHOD}\",\"params\":{{}}}}\n")
        .into_bytes()
}

/// Sends what the adapter wrote to the attached daemon, as far as it may see
/// it yet. False when the daemon could not be written to.
async fn deliver(daemon: &mut Option<Attachment>, outcome: FromAdapter) -> bool {
    let resumed = daemon.as_ref().is_some_and(|attachment| attachment.resumed);
    match outcome {
        FromAdapter::Reply(line) if daemon.is_some() => send_to_daemon(daemon, &line).await,
        FromAdapter::Forward(line) if resumed => send_to_daemon(daemon, &line).await,
        FromAdapter::Overflowed(line) if resumed => {
            send_to_daemon(daemon, &line).await
                && send_to_daemon(daemon, &overflowed_notice()).await
        }
        _ => true,
    }
}

async fn sleep_until(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

/// False, and the attachment dropped, when the daemon can no longer be written to.
async fn send_to_daemon(daemon: &mut Option<Attachment>, line: &[u8]) -> bool {
    let Some(attachment) = daemon else {
        return false;
    };
    if attachment.write.write_all(line).await.is_ok() {
        return true;
    }
    *daemon = None;
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::attach::{Attached, attach_request};
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, Mutex};
    use tokio::net::UnixStream;

    const SOON: Duration = Duration::from_secs(5);

    #[tokio::test]
    async fn a_hosts_sockets_are_left_to_its_user_alone() {
        use std::os::unix::fs::PermissionsExt as _;

        let dir = tempfile::tempdir().expect("tempdir");
        let socket = dir.path().join("stub.1.sock");
        let _listeners = HostListeners::bind(&socket).expect("binds");
        for path in [socket.clone(), crate::status_path(&socket)] {
            let mode = std::fs::metadata(&path)
                .expect("bound")
                .permissions()
                .mode();
            assert_eq!(mode & 0o777, 0o600, "{}", path.display());
        }
    }

    struct Fixture {
        _dir: tempfile::TempDir,
        socket: PathBuf,
        relay: JoinHandle<Result<HostEnd>>,
        adapter_saw: Arc<Mutex<Vec<String>>>,
        adapter_out: Arc<tokio::sync::Mutex<tokio::io::DuplexStream>>,
        exit: Option<tokio::sync::oneshot::Sender<()>>,
    }

    fn identity() -> HostIdentity {
        HostIdentity {
            adapter: "echo".to_string(),
            generation: 3,
            command: vec!["cat".to_string()],
        }
    }

    /// An adapter that echoes every line it reads, except an `initialize`,
    /// which it answers once with `{"protocolVersion":1}` under the request's id.
    fn start(timing: RelayTiming) -> Fixture {
        let dir = tempfile::tempdir().unwrap_or_else(|err| panic!("tempdir: {err}"));
        let socket = dir.path().join("h.sock");
        let listeners = HostListeners::bind(&socket).unwrap_or_else(|err| panic!("bind: {err}"));
        let (to_adapter, adapter_in) = tokio::io::duplex(1 << 16);
        let (adapter_out, from_adapter) = tokio::io::duplex(1 << 16);
        let adapter_out = Arc::new(tokio::sync::Mutex::new(adapter_out));
        let adapter_saw = Arc::new(Mutex::new(Vec::new()));
        {
            let adapter_out = adapter_out.clone();
            let adapter_saw = adapter_saw.clone();
            tokio::spawn(async move {
                let mut lines = BufReader::new(adapter_in).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    adapter_saw
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .push(line.clone());
                    let reply = match serde_json::from_str::<serde_json::Value>(&line) {
                        Ok(frame) if frame["method"] == "initialize" => format!(
                            "{{\"jsonrpc\":\"2.0\",\"id\":{},\"result\":{{\"protocolVersion\":1}}}}",
                            frame["id"]
                        ),
                        Ok(frame) if frame["method"] == "session/prompt" => continue,
                        _ => line,
                    };
                    let mut out = adapter_out.lock().await;
                    let _ = out.write_all(format!("{reply}\n").as_bytes()).await;
                }
            });
        }
        let (exit_tx, exit_rx) = tokio::sync::oneshot::channel::<()>();
        let relay = tokio::spawn(async move {
            relay(
                &listeners,
                from_adapter,
                to_adapter,
                async move {
                    let _ = exit_rx.await;
                    Some(ExitStatus::from_raw(3 << 8))
                },
                identity(),
                timing,
            )
            .await
        });
        Fixture {
            _dir: dir,
            socket,
            relay,
            adapter_saw,
            adapter_out,
            exit: Some(exit_tx),
        }
    }

    fn timing(idle: Duration) -> RelayTiming {
        RelayTiming {
            replay_cap: crate::replay::REPLAY_CAP_BYTES,
            first_attach: SOON,
            idle,
            socket_check: Duration::from_millis(50),
        }
    }

    struct Daemon {
        lines: tokio::io::Lines<BufReader<tokio::net::unix::OwnedReadHalf>>,
        write: tokio::net::unix::OwnedWriteHalf,
    }

    impl Daemon {
        async fn connect(socket: &Path) -> Self {
            let stream = UnixStream::connect(socket)
                .await
                .unwrap_or_else(|err| panic!("connect: {err}"));
            let (read, write) = stream.into_split();
            Self {
                lines: BufReader::new(read).lines(),
                write,
            }
        }

        async fn send(&mut self, line: &[u8]) {
            self.write
                .write_all(line)
                .await
                .unwrap_or_else(|err| panic!("write: {err}"));
        }

        async fn read(&mut self) -> String {
            tokio::time::timeout(SOON, self.lines.next_line())
                .await
                .unwrap_or_else(|_| panic!("no line within {SOON:?}"))
                .unwrap_or_else(|err| panic!("read: {err}"))
                .unwrap_or_else(|| panic!("the relay closed the connection"))
        }

        async fn round_trip(&mut self, line: &str) -> String {
            self.send(format!("{line}\n").as_bytes()).await;
            self.read().await
        }

        async fn read_frame(&mut self) -> serde_json::Value {
            serde_json::from_str(&self.read().await).unwrap_or_else(|err| panic!("decode: {err}"))
        }

        async fn attach(&mut self) -> Attached {
            self.send(&attach_request()).await;
            serde_json::from_value(self.read_frame().await["result"].clone())
                .unwrap_or_else(|err| panic!("decode: {err}"))
        }

        async fn reads_nothing(&mut self) {
            let quiet = tokio::time::timeout(Duration::from_millis(150), self.lines.next_line());
            if let Ok(line) = quiet.await {
                panic!("read {line:?} before resuming");
            }
        }

        async fn resume(&mut self, acked: u64) {
            self.send(
                format!(
                    "{{\"jsonrpc\":\"2.0\",\"method\":\"_sh.uniji/resume\",\"params\":{{\"acked\":{acked}}}}}\n"
                )
                .as_bytes(),
            )
            .await;
        }
    }

    async fn adapter_writes(fixture: &Fixture, line: &str) {
        fixture
            .adapter_out
            .lock()
            .await
            .write_all(format!("{line}\n").as_bytes())
            .await
            .unwrap_or_else(|err| panic!("write: {err}"));
    }

    async fn status(fixture: &Fixture) -> HostStatus {
        crate::hosted::status(&fixture.socket)
            .await
            .unwrap_or_else(|why| panic!("no status: {why:?}"))
    }

    fn seq(frame: &serde_json::Value) -> u64 {
        frame["params"]["_meta"]["sh.uniji/hostSeq"]
            .as_u64()
            .unwrap_or_default()
    }

    const UPDATE: &str =
        r#"{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"a","update":{}}}"#;

    const ASK: &str = r#"{"jsonrpc":"2.0","id":"p1","method":"session/request_permission","params":{"sessionId":"a"}}"#;

    async fn detached(fixture: &Fixture) {
        drop(Daemon::connect(&fixture.socket).await);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    #[tokio::test]
    async fn the_first_daemon_is_live_without_resuming() {
        let fixture = start(timing(SOON));
        let mut daemon = Daemon::connect(&fixture.socket).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        adapter_writes(&fixture, UPDATE).await;
        assert_eq!(seq(&daemon.read_frame().await), 1);
    }

    #[tokio::test]
    async fn resume_replays_after_the_ack_then_goes_live() {
        let fixture = start(timing(SOON));
        detached(&fixture).await;
        for _ in 0..3 {
            adapter_writes(&fixture, UPDATE).await;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        let mut daemon = Daemon::connect(&fixture.socket).await;
        daemon.reads_nothing().await;
        daemon.resume(1).await;
        assert_eq!(seq(&daemon.read_frame().await), 2);
        assert_eq!(seq(&daemon.read_frame().await), 3);
        adapter_writes(&fixture, UPDATE).await;
        assert_eq!(seq(&daemon.read_frame().await), 4);
    }

    #[tokio::test]
    async fn a_permission_asked_while_detached_is_resent_on_resume_under_its_id() {
        let fixture = start(timing(SOON));
        detached(&fixture).await;
        adapter_writes(&fixture, ASK).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        let mut daemon = Daemon::connect(&fixture.socket).await;
        let attached = daemon.attach().await;
        assert_eq!(attached.asking, vec!["a".to_string()]);
        daemon.reads_nothing().await;
        daemon.resume(0).await;
        let asked = daemon.read_frame().await;
        assert_eq!(asked["id"], "p1");
        assert_eq!(asked["method"], "session/request_permission");
        daemon
            .send(b"{\"jsonrpc\":\"2.0\",\"id\":\"p1\",\"result\":{}}\n")
            .await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        let answered = fixture.adapter_saw.lock().is_ok_and(|saw| {
            saw.iter()
                .any(|line| line.contains("\"p1\"") && line.contains("result"))
        });
        assert!(answered, "the answer reached the adapter");
    }

    #[tokio::test]
    async fn a_turn_ended_while_detached_reaches_the_next_daemon() {
        let fixture = start(timing(SOON));
        let mut first = Daemon::connect(&fixture.socket).await;
        first
            .send(b"{\"jsonrpc\":\"2.0\",\"id\":9,\"method\":\"session/prompt\",\"params\":{\"sessionId\":\"a\"}}\n")
            .await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        drop(first);
        tokio::time::sleep(Duration::from_millis(50)).await;
        adapter_writes(
            &fixture,
            r#"{"jsonrpc":"2.0","id":1,"result":{"stopReason":"end_turn"}}"#,
        )
        .await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        let mut second = Daemon::connect(&fixture.socket).await;
        let attached = second.attach().await;
        assert_eq!(attached.turns, vec!["a".to_string()]);
        second.resume(0).await;
        let ended = second.read_frame().await;
        assert_eq!(ended["method"], "_sh.uniji/turn_ended");
        assert_eq!(ended["params"]["stopReason"], "end_turn");
    }

    async fn ended(fixture: Fixture) -> HostEnd {
        tokio::time::timeout(SOON, fixture.relay)
            .await
            .unwrap_or_else(|_| panic!("the relay did not end"))
            .unwrap_or_else(|err| panic!("join: {err}"))
            .unwrap_or_else(|err| panic!("relay: {err}"))
    }

    #[tokio::test]
    async fn a_closed_connection_leaves_the_relay_for_the_next_daemon() {
        let fixture = start(timing(SOON));
        let mut first = Daemon::connect(&fixture.socket).await;
        assert_eq!(first.round_trip("x").await, "x");
        drop(first);
        let mut second = Daemon::connect(&fixture.socket).await;
        second.resume(0).await;
        assert_eq!(second.round_trip("y").await, "y");
    }

    #[tokio::test]
    async fn attach_is_answered_with_the_hosts_identity() {
        let fixture = start(timing(SOON));
        let mut daemon = Daemon::connect(&fixture.socket).await;
        let attached = daemon.attach().await;
        assert_eq!(attached.adapter, "echo");
        assert_eq!(attached.generation, 3);
        assert_eq!(attached.command, vec!["cat".to_string()]);
        assert_eq!(attached.wire_version, 3);
        assert_eq!(attached.turns, Vec::<String>::new());
        assert_eq!(fixture.adapter_saw.lock().map_or(1, |saw| saw.len()), 0);
    }

    #[tokio::test]
    async fn a_reattaching_daemons_initialize_never_reaches_the_adapter() {
        let fixture = start(timing(SOON));
        let mut first = Daemon::connect(&fixture.socket).await;
        let reply = first
            .round_trip(r#"{"jsonrpc":"2.0","id":0,"method":"initialize","params":{}}"#)
            .await;
        assert_eq!(
            reply,
            r#"{"jsonrpc":"2.0","id":0,"result":{"protocolVersion":1}}"#
        );
        drop(first);
        let mut second = Daemon::connect(&fixture.socket).await;
        let reply = second
            .round_trip(r#"{"jsonrpc":"2.0","id":9,"method":"initialize","params":{}}"#)
            .await;
        assert_eq!(
            reply,
            r#"{"jsonrpc":"2.0","id":9,"result":{"protocolVersion":1}}"#
        );
        let initializes = fixture.adapter_saw.lock().map_or(0, |saw| {
            saw.iter()
                .filter(|line| line.contains("initialize"))
                .count()
        });
        assert_eq!(initializes, 1);
    }

    #[tokio::test]
    async fn a_status_probe_leaves_the_attached_daemon_attached() {
        let fixture = start(timing(SOON));
        let mut daemon = Daemon::connect(&fixture.socket).await;
        assert_eq!(daemon.round_trip("x").await, "x");

        let status = status(&fixture).await;
        assert!(status.attached);
        assert_eq!(status.idle_exit_in_secs, None);
        assert_eq!(status.wire_version, 3);
        assert_eq!(status.pid, std::process::id());
        assert_eq!(status.adapter, "echo");
        assert_eq!(status.generation, 3);

        assert_eq!(daemon.round_trip("y").await, "y");
    }

    #[tokio::test]
    async fn status_on_an_orphan_reports_the_idle_exit() {
        let fixture = start(timing(Duration::from_secs(600)));
        detached(&fixture).await;
        let status = status(&fixture).await;
        assert!(!status.attached);
        let left = status.idle_exit_in_secs.unwrap_or_default();
        assert!((590..=600).contains(&left), "{left}");
    }

    #[tokio::test]
    async fn an_orphan_ends_after_the_idle_timeout() {
        let fixture = start(timing(Duration::from_millis(100)));
        let daemon = Daemon::connect(&fixture.socket).await;
        drop(daemon);
        assert_eq!(ended(fixture).await, HostEnd::Orphaned);
    }

    #[tokio::test]
    async fn a_question_to_an_orphan_clears_its_armed_idle_exit() {
        let idle = Duration::from_millis(400);
        let fixture = start(timing(idle));
        detached(&fixture).await;
        adapter_writes(&fixture, ASK).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        let status = status(&fixture).await;
        assert_eq!(status.asking, vec!["a".to_string()]);
        assert_eq!(status.idle_exit_in_secs, None);
        tokio::time::sleep(idle).await;
        assert!(
            !fixture.relay.is_finished(),
            "the host outlived the deadline armed before the question"
        );
    }

    #[tokio::test]
    async fn the_idle_timeout_waits_for_an_unanswered_prompt() {
        let fixture = start(timing(Duration::from_millis(100)));
        let mut daemon = Daemon::connect(&fixture.socket).await;
        daemon
            .send(b"{\"id\":1,\"method\":\"session/prompt\",\"params\":{\"sessionId\":\"a\"}}\n")
            .await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        drop(daemon);
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!fixture.relay.is_finished(), "the turn is still in flight");
        adapter_writes(&fixture, r#"{"id":1,"result":{"stopReason":"end_turn"}}"#).await;
        assert_eq!(ended(fixture).await, HostEnd::Orphaned);
    }

    /// Leaves the relay an orphan holding an unanswered prompt, past an idle
    /// timeout that would have ended it with nothing unanswered.
    async fn orphaned_mid_turn() -> Fixture {
        let fixture = start(timing(Duration::from_millis(100)));
        let mut daemon = Daemon::connect(&fixture.socket).await;
        daemon
            .send(b"{\"id\":1,\"method\":\"session/prompt\",\"params\":{\"sessionId\":\"a\"}}\n")
            .await;
        tokio::time::timeout(SOON, async {
            while !fixture
                .adapter_saw
                .lock()
                .is_ok_and(|saw| saw.iter().any(|line| line.contains("session/prompt")))
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("the prompt never reached the adapter"));
        drop(daemon);
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!fixture.relay.is_finished(), "the turn is still in flight");
        fixture
    }

    #[tokio::test]
    async fn an_orphan_whose_socket_is_removed_ends_mid_turn() {
        let fixture = orphaned_mid_turn().await;
        std::fs::remove_file(&fixture.socket).unwrap_or_else(|err| panic!("remove: {err}"));
        assert_eq!(ended(fixture).await, HostEnd::Unreachable);
    }

    #[tokio::test]
    async fn an_orphan_whose_socket_is_replaced_ends_mid_turn() {
        let fixture = orphaned_mid_turn().await;
        std::fs::remove_file(&fixture.socket).unwrap_or_else(|err| panic!("remove: {err}"));
        let _replacement = std::os::unix::net::UnixListener::bind(&fixture.socket)
            .unwrap_or_else(|err| panic!("bind: {err}"));
        assert_eq!(ended(fixture).await, HostEnd::Unreachable);
    }

    #[tokio::test]
    async fn an_attached_host_outlives_its_removed_socket() {
        let fixture = start(timing(Duration::from_millis(100)));
        let mut daemon = Daemon::connect(&fixture.socket).await;
        assert_eq!(daemon.round_trip("attached").await, "attached");
        std::fs::remove_file(&fixture.socket).unwrap_or_else(|err| panic!("remove: {err}"));
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(daemon.round_trip("x").await, "x");
        drop(daemon);
        assert_eq!(ended(fixture).await, HostEnd::Unreachable);
    }

    #[tokio::test]
    async fn adapter_output_while_detached_does_not_stall_the_host() {
        let fixture = start(timing(SOON));
        let daemon = Daemon::connect(&fixture.socket).await;
        drop(daemon);
        tokio::time::sleep(Duration::from_millis(50)).await;
        {
            let mut out = fixture.adapter_out.lock().await;
            let chatter = "a line of adapter output nobody is attached to read ......\n";
            for _ in 0..(4 * 1024 * 1024 / chatter.len()) {
                out.write_all(chatter.as_bytes())
                    .await
                    .unwrap_or_else(|err| panic!("write: {err}"));
            }
        }
        let mut daemon = Daemon::connect(&fixture.socket).await;
        daemon.resume(0).await;
        daemon.send(b"ping\n").await;
        loop {
            let line = daemon.read().await;
            if line == "ping" {
                break;
            }
            assert!(line.starts_with("a line of adapter output"), "{line}");
        }
    }

    /// An adapter that writes its stdout synchronously stops reading stdin
    /// while a write blocks, as Node does on a Linux pipe.
    #[tokio::test]
    async fn a_large_frame_to_a_busy_adapter_does_not_wedge_the_relay() {
        const STREAMED: usize = 2000;
        let dir = tempfile::tempdir().unwrap_or_else(|err| panic!("tempdir: {err}"));
        let socket = dir.path().join("h.sock");
        let listeners = HostListeners::bind(&socket).unwrap_or_else(|err| panic!("bind: {err}"));
        let (to_adapter, adapter_in) = tokio::io::duplex(1024);
        let (mut adapter_out, from_adapter) = tokio::io::duplex(1024);
        let relay = tokio::spawn(async move {
            relay(
                &listeners,
                from_adapter,
                to_adapter,
                std::future::pending(),
                identity(),
                timing(SOON),
            )
            .await
        });
        let mut daemon = Daemon::connect(&socket).await;
        let adapter = tokio::spawn(async move {
            for n in 0..STREAMED {
                adapter_out
                    .write_all(format!("update {n} of a streaming turn ..........\n").as_bytes())
                    .await
                    .unwrap_or_else(|err| panic!("write: {err}"));
            }
            let mut big = String::new();
            BufReader::new(adapter_in)
                .read_line(&mut big)
                .await
                .unwrap_or_else(|err| panic!("read: {err}"));
            big.len()
        });
        let frame = format!("{}\n", "x".repeat(256 * 1024));
        daemon.send(frame.as_bytes()).await;
        for n in 0..STREAMED {
            let line = daemon.read().await;
            assert!(line.starts_with(&format!("update {n} ")), "{line}");
        }
        let received = tokio::time::timeout(SOON, adapter)
            .await
            .unwrap_or_else(|_| panic!("the adapter never got the frame"))
            .unwrap_or_else(|err| panic!("join: {err}"));
        assert_eq!(received, frame.len());
        relay.abort();
    }

    #[tokio::test]
    async fn output_of_an_adapter_that_exits_before_the_first_daemon_still_reaches_it() {
        let mut fixture = start(timing(SOON));
        adapter_writes(&fixture, "last").await;
        fixture.exit.take();
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut daemon = Daemon::connect(&fixture.socket).await;
        assert_eq!(daemon.read().await, "last");
    }

    #[tokio::test]
    async fn the_exit_is_told_after_everything_the_adapter_wrote() {
        let mut fixture = start(timing(SOON));
        let mut daemon = Daemon::connect(&fixture.socket).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        adapter_writes(&fixture, UPDATE).await;
        adapter_writes(&fixture, UPDATE).await;
        fixture.exit.take();
        assert_eq!(seq(&daemon.read_frame().await), 1);
        assert_eq!(seq(&daemon.read_frame().await), 2);
        let told = daemon.read_frame().await;
        assert_eq!(told["method"], "_sh.uniji/adapter_exited");
        assert_eq!(told["params"], serde_json::json!({"seq": 2, "code": 3}));
    }

    #[tokio::test]
    async fn a_daemon_that_has_not_resumed_is_not_told_of_the_exit() {
        let mut fixture = start(timing(SOON));
        detached(&fixture).await;
        let mut daemon = Daemon::connect(&fixture.socket).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        fixture.exit.take();
        let next = tokio::time::timeout(SOON, daemon.lines.next_line()).await;
        assert!(matches!(next, Ok(Ok(None))), "{next:?}");
    }

    #[tokio::test]
    async fn nobody_attaching_ends_the_relay() {
        let fixture = start(RelayTiming {
            replay_cap: crate::replay::REPLAY_CAP_BYTES,
            first_attach: Duration::from_millis(100),
            idle: SOON,
            socket_check: SOON,
        });
        assert_eq!(ended(fixture).await, HostEnd::NeverAttached);
    }
}
