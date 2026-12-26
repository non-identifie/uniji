//! Finding, starting and connecting to a daemon.

use std::os::unix::process::CommandExt as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use tokio::net::UnixStream;

use uniji_config::{DeclaredAdapter, Instance};
use uniji_protocol::initialize::{
    AdvertisedAgent, AgentCapabilities, AgentCapabilitiesExt as _, Implementation,
    InitializeResponse,
};

use crate::merge::Dial;
use crate::{DaemonWriter, LineReader, Refused, UnixLink, handshake};

/// A daemon connection that has already completed the handshake.
///
/// The handshaken parts are carried out whole rather than left for the caller
/// to rebuild: `lines` is *the* reader over this link, and a second one over a
/// buffered socket would drop whatever the first had already read ahead.
/// That is also why the handshake happens here — the health check has to speak
/// `initialize` to know what the daemon is running, and a second reader for it
/// would lose bytes.
#[derive(Debug)]
pub struct Connection {
    /// Writes requests onto the connection.
    pub writer: DaemonWriter,
    /// What the daemon sends after its `initialize` answer, one message per line.
    pub lines: LineReader,
    /// What the daemon answered to `initialize`.
    pub initialized: InitializeResponse,
}

/// The agents the daemon runs itself. A server lists itself first under `sh.uniji/backends`, so an
/// agent on a later entry is relayed.
fn own_agents(capabilities: &AgentCapabilities) -> Vec<AdvertisedAgent> {
    let backends = capabilities.backends();
    let relayed = backends.get(1..).unwrap_or_default();
    let mut agents = capabilities.adapters();
    agents.retain(|agent| {
        !relayed
            .iter()
            .any(|server| agent.backend.as_ref() == Some(&server.id))
    });
    agents
}

/// Whether a running daemon is serving something other than what this
/// invocation asked for.
///
/// Only name and command, in order, are this run's to ask for; availability,
/// remedy, label and icons are the daemon's own reading and never in `wanted`.
#[must_use]
pub(crate) fn daemon_is_stale(running: &[AdvertisedAgent], wanted: &[DeclaredAdapter]) -> bool {
    running.len() != wanted.len()
        || running
            .iter()
            .zip(wanted)
            .any(|(r, w)| r.name != w.name || r.command != w.command)
}

/// What a client asks of its daemon: the adapters it resolved, and the
/// `--config` values it hands a daemon it starts so the two resolve one set.
#[derive(Debug, Clone)]
pub struct Wanted {
    /// What the handshake announces this client as.
    pub client: Implementation,
    /// The adapters this client resolved, in declaration order.
    pub adapters: Vec<DeclaredAdapter>,
    /// The `--config` values handed to a daemon this client starts.
    pub settings: Vec<uniji_config::layers::Setting>,
}

/// Whose agents a client goes by when a daemon already runs.
#[derive(Debug, Clone, Copy)]
enum Agents {
    /// The client's: a daemon running others is refused.
    Wanted,
    /// The daemon's, whatever the configuration declares by now.
    Running,
}

impl Wanted {
    /// This process's configuration: the file under the environment and `--config`,
    /// announced to the daemon as `client`.
    ///
    /// Resolved and **fully validated** before anything is probed: a set the
    /// daemon would refuse still compares as *different* from a healthy
    /// daemon's, and reading that daemon as stale leaves the user with nothing.
    ///
    /// # Errors
    ///
    /// When the configuration does not parse or validate.
    pub fn configured(client: Implementation) -> Result<Self> {
        Ok(Self {
            client,
            adapters: uniji_config::resolve_adapters()?,
            settings: uniji_config::layers::command_line().to_vec(),
        })
    }

    /// Whether a daemon running `running` was started with other agents than
    /// these, which restarting it applies.
    pub fn differs_from(&self, capabilities: &AgentCapabilities) -> bool {
        daemon_is_stale(&own_agents(capabilities), &self.adapters)
    }

    fn refuses(&self, capabilities: &AgentCapabilities, agents: Agents) -> bool {
        match agents {
            Agents::Wanted => self.differs_from(capabilities),
            Agents::Running => capabilities.adapters().is_empty() && !self.adapters.is_empty(),
        }
    }
}

/// Connects to a running daemon, or — since Uniji is meant to be a one-command
/// entry point — spawns one if nothing is listening yet. When a launchd or
/// systemd job runs this instance's daemon, it waits for that one instead.
///
/// A running daemon whose adapters differ from `wanted` is refused, never
/// stopped: it may hold live sessions that a client cannot see.
///
/// # Errors
///
/// When a listening daemon runs other adapters than `wanted` or does not answer
/// the handshake, when a daemon this call starts does not come up and
/// complete it within ten seconds, or when a supervised daemon does not come
/// up within thirty.
pub async fn connect_or_spawn(instance: &Instance, wanted: &Wanted) -> Result<Connection> {
    Ok(reach_or_start(instance, wanted, Agents::Wanted).await?.0)
}

/// An instance's own daemon, and whether this client started the one it last
/// reached, which decides what a redial may do once its link is lost. A clone
/// shares that reading.
#[derive(Debug, Clone)]
pub struct LocalDaemon {
    instance: Instance,
    wanted: Wanted,
    started: Arc<AtomicBool>,
}

impl LocalDaemon {
    /// Reaches `instance`'s daemon as [`connect_or_spawn`] does, noting
    /// whether it had to start one. A daemon already running is reached
    /// whatever agents it runs: they are its own to declare.
    ///
    /// # Errors
    ///
    /// As [`connect_or_spawn`] does, save that of the running daemons only one
    /// that advertises no agents while `wanted` declares some is refused: it
    /// may predate this client.
    pub async fn reach(instance: &Instance, wanted: &Wanted) -> Result<(Self, Connection)> {
        let (connection, started) = reach_or_start(instance, wanted, Agents::Running).await?;
        let local = Self {
            instance: instance.clone(),
            wanted: wanted.clone(),
            started: Arc::new(AtomicBool::new(started)),
        };
        Ok((local, connection))
    }

    /// Whether this client started the daemon it last reached.
    pub fn started(&self) -> bool {
        self.started.load(Ordering::Relaxed)
    }

    /// Connects to the daemon again. One this client started is started
    /// again when nothing listens, unless a supervisor job now runs it; any
    /// other is waited for, never started.
    /// Whichever daemon it reaches, [`Self::started`] then reads for that one.
    ///
    /// # Errors
    ///
    /// The future fails when nothing listens and this client did not start
    /// the daemon, and otherwise as [`Self::reach`] does. A daemon that
    /// advertises no agents is [`Refused`].
    pub fn redial(&self) -> Dial {
        let local = self.clone();
        Box::pin(async move {
            if local.started() {
                let (connection, started) =
                    reach_or_start(&local.instance, &local.wanted, Agents::Running).await?;
                local.started.store(started, Ordering::Relaxed);
                return Ok(connection);
            }
            let socket_path = local.instance.socket();
            let stream = UnixStream::connect(&socket_path)
                .await
                .with_context(|| format!("connecting to {}", socket_path.display()))?;
            checked(&socket_path, stream, &local.wanted, Agents::Running).await
        })
    }
}

/// The raw socket of `instance`'s daemon, with no handshake and never starting
/// one: a supervisor job's daemon is waited for as [`connect_or_spawn`] waits for
/// it. `None` when nothing listens and no job runs one.
///
/// # Errors
///
/// When the socket refuses for a reason other than nothing listening, or a
/// supervised daemon does not come up within thirty seconds.
pub async fn reach_socket(instance: &Instance) -> Result<Option<UnixStream>> {
    let socket_path = &instance.socket();
    if let Some(stream) = listening(socket_path).await? {
        return Ok(Some(stream));
    }
    let Some(job) = instance.supervisor_job() else {
        return Ok(None);
    };
    ensure_job_runs_daemon(&job)?;
    let stream = wait_for_socket(socket_path, SUPERVISED_WAIT)
        .await
        .with_context(|| {
            format!(
                "{} runs this instance's daemon; check that job",
                job.display()
            )
        })?;
    Ok(Some(stream))
}

/// The connection, and whether the daemon it reaches is one this call started.
async fn reach_or_start(
    instance: &Instance,
    wanted: &Wanted,
    agents: Agents,
) -> Result<(Connection, bool)> {
    let socket_path = &instance.socket();

    if let Some(stream) = listening(socket_path).await? {
        return Ok((checked(socket_path, stream, wanted, agents).await?, false));
    }

    if let Some(job) = instance.supervisor_job() {
        ensure_job_runs_daemon(&job)?;
        let stream = wait_for_socket(socket_path, SUPERVISED_WAIT)
            .await
            .with_context(|| {
                format!(
                    "{} runs this instance's daemon, so Uniji waits for it rather than \
                     starting one beside it. Check that job, or run this client in another \
                     instance with `--instance <name>`.",
                    job.display()
                )
            })?;
        return Ok((checked(socket_path, stream, wanted, agents).await?, false));
    }

    let (log, child) = spawn_daemon(instance, &wanted.settings)?;
    let stream = wait_for_socket(socket_path, SPAWNED_WAIT)
        .await
        .with_context(|| spawned_failed(&log))?;
    adopt_spawned(socket_path, stream, wanted, agents, child, &log).await
}

/// Refuses at once a job that runs a Uniji subcommand other than `daemon`: it never binds the
/// socket, so waiting on it only ends in blaming a healthy job. A job whose command cannot be
/// read, or is not a plain Uniji invocation such as a shell wrapper, is waited for as before.
fn ensure_job_runs_daemon(job: &Path) -> Result<()> {
    let Some(command) = uniji_config::job_command(job) else {
        return Ok(());
    };
    let [program, subcommand, ..] = command.as_slice() else {
        return Ok(());
    };
    let program = Path::new(program)
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or_default();
    if program.starts_with("uniji") && !subcommand.starts_with('-') && subcommand != "daemon" {
        bail!(
            "{} serves no daemon: it runs `{program} {subcommand}`",
            job.display()
        );
    }
    Ok(())
}

fn spawned_failed(log: &Path) -> String {
    format!(
        "the daemon Uniji just started did not come up — see {}",
        log.display()
    )
}

/// Whoever bound the socket after this client spawned `child`, checked as any
/// running daemon is, and read as started here only when it is that child.
async fn adopt_spawned(
    socket_path: &Path,
    stream: UnixStream,
    wanted: &Wanted,
    agents: Agents,
    child: u32,
    log: &Path,
) -> Result<(Connection, bool)> {
    let ours = bound_by_child(&stream.peer_cred().map(|peer| peer.pid()), child);
    match probe(stream, wanted, agents).await {
        Probe::Healthy(connection) => Ok((*connection, ours)),
        Probe::Mismatched(running) => Err(mismatched(socket_path, &running, &wanted.adapters)),
        Probe::Unidentified(reason) if ours => Err(anyhow!(reason)).context(spawned_failed(log)),
        Probe::Unidentified(reason) => Err(unidentified(socket_path, &reason)),
    }
}

/// Whether the socket's peer is `child`. One that cannot be read counts as `child`, since
/// disowning it would leave a redial refusing to restart the daemon this call started.
fn bound_by_child(peer: &std::io::Result<Option<i32>>, child: u32) -> bool {
    match peer {
        Ok(Some(pid)) => u32::try_from(*pid).is_ok_and(|pid| pid == child),
        Ok(None) | Err(_) => true,
    }
}

/// The socket when a daemon listens on it, `None` when nothing does.
async fn listening(socket_path: &Path) -> Result<Option<UnixStream>> {
    match UnixStream::connect(socket_path).await {
        Ok(stream) => Ok(Some(stream)),
        Err(err) if nothing_listens(&err) => Ok(None),
        Err(err) => Err(err).with_context(|| format!("connecting to {}", socket_path.display())),
    }
}

fn nothing_listens(err: &std::io::Error) -> bool {
    matches!(
        err.kind(),
        std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
    )
}

async fn checked(
    socket_path: &Path,
    stream: UnixStream,
    wanted: &Wanted,
    agents: Agents,
) -> Result<Connection> {
    match probe(stream, wanted, agents).await {
        Probe::Healthy(connection) => Ok(*connection),
        Probe::Mismatched(running) => Err(mismatched(socket_path, &running, &wanted.adapters)),
        Probe::Unidentified(reason) => Err(unidentified(socket_path, &reason)),
    }
}

/// Connects to a daemon already listening, and never starts one: `None` when
/// nothing is there. A socket that refuses for any other reason is an error,
/// not an absence.
///
/// # Errors
///
/// When the socket refuses for a reason other than nothing listening, or the
/// daemon behind it refuses the handshake.
pub async fn connect_existing(
    socket_path: &Path,
    client: &Implementation,
) -> Result<Option<Connection>> {
    match listening(socket_path).await? {
        Some(stream) => handshake_on(stream, client).await.map(Some),
        None => Ok(None),
    }
}

enum Probe {
    /// Boxed so the enum is not sized by the whole connection.
    Healthy(Box<Connection>),
    Mismatched(Vec<AdvertisedAgent>),
    Unidentified(String),
}

async fn probe(stream: UnixStream, wanted: &Wanted, agents: Agents) -> Probe {
    let connection = match handshake(UnixLink::new(stream), &wanted.client).await {
        Ok(connection) => connection,
        Err(err) => return Probe::Unidentified(err.to_string()),
    };

    let capabilities = &connection.initialized.capabilities;
    if wanted.refuses(capabilities, agents) {
        return Probe::Mismatched(own_agents(capabilities));
    }
    Probe::Healthy(Box::new(connection))
}

fn mismatched(
    socket_path: &Path,
    running: &[AdvertisedAgent],
    wanted: &[DeclaredAdapter],
) -> anyhow::Error {
    if running.is_empty() {
        return Refused(format!(
            "the daemon at {} advertises no agents, and Uniji does not stop a running \
             daemon. Either it predates this client, which cannot read its sessions, or \
             it declares none.\n  \
             this run: {}\n\
             Restart that daemon, or the service that keeps it, re-run with `--config` \
             values matching it, or run this one in another instance with \
             `--instance <name>`.",
            socket_path.display(),
            adapter_list(wanted.iter().map(|a| (&a.name, &a.command))),
        ))
        .into();
    }
    Refused(format!(
        "the daemon at {} runs other agents than this run would declare, \
         and Uniji does not stop a running daemon.\n  \
         running:  {}\n  \
         this run: {}\n\
         Re-run with `--config agents.<id>.command=` values matching the running \
         daemon, stop that daemon yourself, or run this one in another instance with \
         `--instance <name>`.",
        socket_path.display(),
        adapter_list(running.iter().map(|a| (&a.name, &a.command))),
        adapter_list(wanted.iter().map(|a| (&a.name, &a.command))),
    ))
    .into()
}

fn adapter_list<'a>(adapters: impl Iterator<Item = (&'a String, &'a String)>) -> String {
    adapters
        .map(|(name, command)| format!("{name}={command}"))
        .collect::<Vec<_>>()
        .join(", ")
}

fn unidentified(socket_path: &Path, reason: &str) -> anyhow::Error {
    anyhow!(
        "something is already listening at {} but it does not answer Uniji's \
         handshake ({reason}), so Uniji cannot tell what it is. Stop that \
         process yourself and re-run, or run this one in another instance with \
         `--instance <name>`.",
        socket_path.display(),
    )
}

/// Completes `initialize` over a connected socket, as [`crate::handshake`] does.
///
/// # Errors
///
/// As [`crate::handshake`].
pub async fn handshake_on(stream: UnixStream, client: &Implementation) -> Result<Connection> {
    handshake(UnixLink::new(stream), client).await
}

/// Starts a daemon logging to `daemon.log` in the data directory, the only log location a
/// client can know for certain, and returns that path and the daemon's process id.
fn spawn_daemon(
    instance: &Instance,
    settings: &[uniji_config::layers::Setting],
) -> Result<(PathBuf, u32)> {
    uniji_config::create_private_dir(instance.data_dir()).context("creating Uniji data dir")?;
    let log = instance.daemon_log();
    let log_file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log)
        .context("opening daemon log file")?;
    let err_file = log_file.try_clone().context("cloning daemon log handle")?;

    // A process group of its own, so the client's Ctrl-C never reaches a daemon that must outlive it.
    let mut command = daemon_command();
    command.args(daemon_settings_args(settings));
    let child = command
        .arg("--data-dir")
        .arg(instance.data_dir())
        .stdin(std::process::Stdio::null())
        .stdout(log_file)
        .stderr(err_file)
        .process_group(0)
        .spawn()
        .context("spawning the Uniji daemon")?;

    Ok((log, child.id()))
}

/// The arguments after `uniji daemon` that hand it this client's `--config`,
/// or it would advertise adapters other than the ones this client resolved,
/// and read as stale.
#[must_use]
pub fn daemon_settings_args(settings: &[uniji_config::layers::Setting]) -> Vec<String> {
    settings
        .iter()
        .flat_map(|setting| ["--config".to_string(), setting.to_string()])
        .collect()
}

/// The command that brings up a daemon: this same executable, with the
/// `daemon` subcommand.
///
/// One binary means there is no sibling executable to find — the fallback to a
/// bare `uniji` only matters where `current_exe` is unavailable, and leaves
/// `PATH` to resolve it.
fn daemon_command() -> std::process::Command {
    let program = std::env::current_exe().unwrap_or_else(|_| PathBuf::from("uniji"));
    let mut command = std::process::Command::new(program);
    command.arg("daemon");
    command
}

const SPAWNED_WAIT: Duration = Duration::from_secs(10);

/// Longer than launchd's ten-second throttle between two starts of a job that exited.
const SUPERVISED_WAIT: Duration = Duration::from_secs(30);

async fn wait_for_socket(socket_path: &Path, within: Duration) -> Result<UnixStream> {
    let deadline = tokio::time::Instant::now() + within;
    loop {
        match UnixStream::connect(socket_path).await {
            Ok(stream) => return Ok(stream),
            Err(_) if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(150)).await;
            }
            Err(err) => {
                bail!(
                    "the daemon did not come up at {} in time: {err}",
                    socket_path.display()
                )
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};
    use std::time::Instant;

    use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};
    use tokio::net::UnixListener;
    use tokio::sync::Notify;

    use uniji_protocol::backend::AdvertisedBackend;
    use uniji_protocol::envelope::{Envelope, RpcError};
    use uniji_protocol::initialize::{
        AgentCapabilities, CapabilitiesExt as _, InitializeResponseExt as _, protocol_version,
    };

    use super::*;

    /// A client brings up a daemon by running its own executable with the `daemon`
    /// subcommand: there is no sibling daemon executable to find.
    #[test]
    fn the_daemon_is_spawned_as_this_binary_with_the_daemon_subcommand() {
        let command = daemon_command();

        assert_eq!(
            command.get_program(),
            std::env::current_exe().expect("current exe").as_os_str(),
            "the daemon is this same binary, not a sibling executable"
        );
        let args: Vec<_> = command.get_args().collect();
        assert_eq!(args, ["daemon"], "the subcommand is the first argument");
    }

    #[test]
    fn a_spawned_daemon_reads_the_clients_config_settings() {
        let settings = [
            uniji_config::layers::Setting::parse("agents.a.command=my acp").expect("a key"),
            uniji_config::layers::Setting::parse("files.roots=[\"/srv\"]").expect("a key"),
        ];
        let mut command = daemon_command();
        command.args(daemon_settings_args(&settings));
        let args: Vec<_> = command
            .get_args()
            .map(|arg| arg.to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            args,
            [
                "daemon",
                "--config",
                "agents.a.command=\"my acp\"",
                "--config",
                "files.roots=[\"/srv\"]"
            ]
        );
    }

    /// Serves the socket like a daemon a client cannot get an answer out of. Not a
    /// stand-in for a *stale* daemon: this one never promotes the connection,
    /// so `shutdown` was never available on it in the first place.
    fn unidentifiable_daemon(socket_path: &Path, refuse: bool) -> tokio::task::JoinHandle<()> {
        let listener = UnixListener::bind(socket_path).expect("binds");
        tokio::spawn(async move {
            while let Ok((stream, _addr)) = listener.accept().await {
                if !refuse {
                    // A daemon that hangs up rather than answering `initialize`.
                    continue;
                }
                let (read_half, mut write_half) = stream.into_split();
                let mut lines = BufReader::new(read_half).lines();
                let Ok(Some(line)) = lines.next_line().await else {
                    continue;
                };
                let Ok(Envelope::Request { id, .. }) = serde_json::from_str::<Envelope>(&line)
                else {
                    continue;
                };
                let refusal = Envelope::error(
                    id,
                    RpcError::unsupported_protocol_version("this daemon speaks 9.0.0"),
                );
                let mut answer = serde_json::to_string(&refusal).expect("encodes");
                answer.push('\n');
                let _ = write_half.write_all(answer.as_bytes()).await;
            }
        })
    }

    /// A daemon that will not say what it is running cannot be handed a user —
    /// and equally cannot be replaced, because nothing ever asked it to stop.
    /// Waiting for its socket to disappear would burn the ten second deadline
    /// and then blame it for "not stopping when asked".
    #[tokio::test]
    async fn a_daemon_that_will_not_identify_itself_is_reported_not_waited_out() {
        for refuse in [true, false] {
            let dir = tempfile::tempdir().expect("temp dir");
            let socket_path = dir.path().join("uniji.sock");
            let _daemon = unidentifiable_daemon(&socket_path, refuse);

            let started = Instant::now();
            // Not `expect_err`: `Connection` carries a live socket rather than
            // anything printable, so the success arm is named by hand.
            let Err(error) =
                connect_or_spawn(&Instance::at(dir.path()), &wanting("some-adapter")).await
            else {
                panic!("a client must not hand a user to a daemon it cannot identify");
            };
            let waited = started.elapsed();

            let message = format!("{error:#}");
            assert!(
                waited < Duration::from_secs(5),
                "reported after {waited:?}; a socket nobody was asked to close is not worth waiting on"
            );
            assert!(
                message.contains("does not answer Uniji's handshake"),
                "the user has to learn what is actually wrong; got {message}"
            );
            assert!(
                message.contains(&socket_path.display().to_string()),
                "...and which socket to deal with; got {message}"
            );
            assert!(
                !message.contains("did not stop when asked"),
                "it was never asked to stop; got {message}"
            );
            assert!(
                !message.contains("daemon.log"),
                "the client did not start it, so it cannot know where it logs; got {message}"
            );
        }
    }

    /// A daemon built before the Uniji members moved under `_meta` answers
    /// with them at the root; it would stream ACP updates, not the transcript.
    #[tokio::test]
    async fn a_daemon_that_sends_no_uniji_initialize_is_refused() {
        for answered in [
            serde_json::json!({
                "protocolVersion": 2, "info": {"name": "old", "version": "0"},
                "capabilities": {}, "profile": "client", "unijiVersion": "1.0.0",
            }),
            serde_json::json!({
                "protocolVersion": 2, "info": {"name": "next", "version": "0"},
                "capabilities": {},
                "_meta": {"sh.uniji/initialize": {"profile": "client", "version": "0.2.0"}},
            }),
        ] {
            let dir = tempfile::tempdir().expect("temp dir");
            let socket_path = dir.path().join("uniji.sock");
            let _daemon = answering_daemon(&socket_path, answered, Arc::default());

            let Err(error) =
                connect_or_spawn(&Instance::at(dir.path()), &wanting("some-adapter")).await
            else {
                panic!("a daemon speaking no compatible Uniji version must not be handed a user");
            };
            assert!(
                format!("{error:#}").contains("does not answer Uniji's handshake"),
                "got {error:#}"
            );
        }
    }

    /// Answers the first request only if it is `initialize`, with an
    /// `InitializeResponse` as a daemon serves it on the wire, advertising
    /// `adapters`, and records what each connection sends after it.
    fn initializing_daemon(
        socket_path: &Path,
        adapters: &[AdvertisedAgent],
        received: Arc<Received>,
    ) -> tokio::task::JoinHandle<()> {
        let mut declared = Vec::new();
        if !adapters.is_empty() {
            declared.push((
                uniji_protocol::meta::key::AGENTS,
                serde_json::to_value(adapters).expect("encodes"),
            ));
        }
        advertising_daemon(socket_path, declared, received)
    }

    fn running(command: &str) -> (tempfile::TempDir, PathBuf, tokio::task::JoinHandle<()>) {
        let dir = tempfile::tempdir().expect("temp dir");
        let socket_path = dir.path().join("uniji.sock");
        let agents = [adapter("default", command)];
        let daemon = initializing_daemon(&socket_path, &agents, Arc::default());
        (dir, socket_path, daemon)
    }

    fn advertising_daemon(
        socket_path: &Path,
        declared: Vec<(&str, serde_json::Value)>,
        received: Arc<Received>,
    ) -> tokio::task::JoinHandle<()> {
        let mut capabilities = AgentCapabilities::new();
        for (key, value) in declared {
            capabilities.declare(key, value);
        }
        let result = serde_json::json!({
            "protocolVersion": 2,
            "info": {"name": "uniji-daemon", "version": "0.0.0"},
            "capabilities": capabilities,
            "_meta": {"sh.uniji/initialize": {
                "profile": "client",
                "version": protocol_version(),
            }},
        });
        answering_daemon(socket_path, result, received)
    }

    fn answering_daemon(
        socket_path: &Path,
        result: serde_json::Value,
        received: Arc<Received>,
    ) -> tokio::task::JoinHandle<()> {
        let listener = UnixListener::bind(socket_path).expect("binds");
        tokio::spawn(async move {
            while let Ok((stream, _addr)) = listener.accept().await {
                let (read_half, mut write_half) = stream.into_split();
                let mut lines = BufReader::new(read_half).lines();
                let Ok(Some(line)) = lines.next_line().await else {
                    continue;
                };
                let Ok(Envelope::Request { id, method, .. }) =
                    serde_json::from_str::<Envelope>(&line)
                else {
                    continue;
                };
                if method != uniji_protocol::method::INITIALIZE {
                    continue;
                }
                let mut answer =
                    serde_json::to_string(&Envelope::result(id, result.clone())).expect("encodes");
                answer.push('\n');
                let _ = write_half.write_all(answer.as_bytes()).await;
                while let Ok(Some(line)) = lines.next_line().await {
                    received.lines.lock().expect("not poisoned").push(line);
                }
                received.closed.notify_one();
            }
        })
    }

    #[derive(Default)]
    struct Received {
        lines: Mutex<Vec<String>>,
        closed: Notify,
    }

    /// A supervised daemon restarting leaves no socket for a moment. A daemon the client
    /// started in that gap would hold the lock, and the supervised one would fail every retry.
    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn a_supervised_daemon_is_waited_for_and_never_started_beside() {
        let home = tempfile::tempdir().expect("temp dir");
        let instance = Instance::at(home.path().join(".uniji"));
        std::fs::create_dir_all(instance.data_dir()).expect("data dir");
        let jobs = home.path().join("Library/LaunchAgents");
        std::fs::create_dir_all(&jobs).expect("job dir");
        std::fs::write(jobs.join("sh.uniji.daemon.plist"), "").expect("job file");

        let socket_path = instance.socket();
        let _restarting = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(500)).await;
            let _ = initializing_daemon(
                &socket_path,
                &[adapter("default", "some-adapter")],
                Arc::default(),
            )
            .await;
        });

        let (local, _connection) = LocalDaemon::reach(&instance, &wanting("some-adapter"))
            .await
            .expect("reaches the supervised daemon once it is back");

        assert!(
            !instance.daemon_log().exists(),
            "the client started a daemon of its own"
        );
        assert!(
            !local.started(),
            "a supervised daemon is not the client's to restart"
        );
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn a_job_that_runs_no_daemon_is_named_without_the_wait() {
        let home = tempfile::tempdir().expect("temp dir");
        let instance = Instance::at(home.path().join(".uniji-fixtures"));
        std::fs::create_dir_all(instance.data_dir()).expect("data dir");
        let jobs = home.path().join("Library/LaunchAgents");
        std::fs::create_dir_all(&jobs).expect("job dir");
        std::fs::write(
            jobs.join("sh.uniji.fixtures.daemon.plist"),
            "<plist><dict><key>ProgramArguments</key><array>\
             <string>/opt/bin/uniji</string><string>fixtures</string>\
             <string>--listen</string><string>127.0.0.1:8430</string>\
             </array></dict></plist>",
        )
        .expect("job file");

        let started = Instant::now();
        let by_connect = connect_or_spawn(&instance, &wanting("some-adapter"))
            .await
            .expect_err("refuses a job that serves no daemon")
            .to_string();
        let by_socket = reach_socket(&instance)
            .await
            .expect_err("refuses a job that serves no daemon")
            .to_string();

        assert!(started.elapsed() < Duration::from_secs(5), "waited");
        for message in [by_connect, by_socket] {
            assert!(
                message.ends_with(
                    "sh.uniji.fixtures.daemon.plist serves no daemon: it runs `uniji fixtures`"
                ),
                "{message}"
            );
        }
        assert!(
            !instance.daemon_log().exists(),
            "the client started a daemon of its own"
        );
    }

    #[test]
    fn a_job_is_refused_only_when_it_plainly_runs_another_uniji_subcommand() {
        let dir = tempfile::tempdir().expect("temp dir");
        let verdict = |exec: &str| {
            let job = dir.path().join("job.service");
            std::fs::write(&job, format!("[Service]\nExecStart={exec}\n")).expect("job file");
            ensure_job_runs_daemon(&job)
        };

        assert!(verdict("/bin/uniji daemon --listen 127.0.0.1:1").is_ok());
        assert!(verdict("/bin/uniji-private daemon --instance fixtures").is_ok());
        assert!(verdict("/bin/sh -c 'exec /bin/uniji daemon'").is_ok());
        assert!(verdict("/bin/uniji --instance x daemon").is_ok());
        assert!(ensure_job_runs_daemon(&dir.path().join("absent.service")).is_ok());

        let refused = verdict("/bin/uniji fixtures --instance daemon --token s3cret")
            .expect_err("a fixtures job serves no daemon")
            .to_string();
        assert!(
            refused.ends_with("serves no daemon: it runs `uniji fixtures`"),
            "{refused}"
        );
    }

    #[tokio::test]
    async fn a_daemon_that_answers_initialize_is_handed_over() {
        let (dir, _, _daemon) = running("some-adapter");

        let connection = connect_or_spawn(&Instance::at(dir.path()), &wanting("some-adapter"))
            .await
            .unwrap_or_else(|error| panic!("the handshake completes; got {error:#}"));

        assert_eq!(
            connection.initialized.uniji().map(|uniji| uniji.version),
            Some(protocol_version())
        );
        assert_eq!(connection.initialized.info.name, "uniji-daemon");
    }

    #[tokio::test]
    async fn a_daemon_this_client_did_not_start_is_never_started_again() {
        let (dir, socket_path, daemon) = running("some-adapter");

        let (local, connection) =
            LocalDaemon::reach(&Instance::at(dir.path()), &wanting("some-adapter"))
                .await
                .unwrap_or_else(|error| panic!("the handshake completes; got {error:#}"));
        assert!(!local.started(), "a daemon was listening already");
        drop(connection);
        local
            .redial()
            .await
            .unwrap_or_else(|error| panic!("the daemon is reached again; got {error:#}"));

        daemon.abort();
        assert!(daemon.await.is_err(), "the daemon stops");
        std::fs::remove_file(&socket_path).expect("its socket is removed");
        let unreached = local
            .redial()
            .await
            .expect_err("nothing listens, and nothing is started");
        assert!(
            !Refused::within(&unreached),
            "the daemon may come back, so the redial goes on"
        );
        assert!(!socket_path.exists(), "no daemon was started in its place");
    }

    #[tokio::test]
    async fn a_daemon_found_in_place_of_one_this_client_started_is_not_its_own() {
        let (dir, socket_path, daemon) = running("some-adapter");
        let local = LocalDaemon {
            instance: Instance::at(dir.path()),
            wanted: wanting("some-adapter"),
            started: Arc::new(AtomicBool::new(true)),
        };

        let connection = local
            .redial()
            .await
            .unwrap_or_else(|error| panic!("the daemon in place is reached; got {error:#}"));
        assert!(
            !local.started(),
            "someone else started the daemon now listening"
        );

        drop(connection);
        daemon.abort();
        assert!(daemon.await.is_err(), "the daemon stops");
        std::fs::remove_file(&socket_path).expect("its socket is removed");
        local
            .redial()
            .await
            .expect_err("nothing listens, and nothing is started");
        assert!(!socket_path.exists(), "no daemon was started in its place");
    }

    /// A socket this client may not reach is not an absent daemon: reading it as one
    /// would report nothing running, or start a second daemon beside the first.
    #[tokio::test]
    async fn a_socket_refused_for_permission_is_an_error_not_an_absence() {
        use std::os::unix::fs::PermissionsExt as _;

        let dir = tempfile::tempdir().expect("temp dir");
        let locked = dir.path().join("locked");
        std::fs::create_dir(&locked).expect("dir");
        let _daemon = initializing_daemon(
            &locked.join("uniji.sock"),
            &[adapter("default", "some-adapter")],
            Arc::default(),
        );
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o000)).expect("chmod");
        let instance = Instance::at(&locked);

        let reached = reach_socket(&instance).await;
        let started = connect_or_spawn(&instance, &wanting("some-adapter")).await;

        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o700)).expect("chmod");
        let error = reached.expect_err("a denied socket is not read as no daemon");
        assert!(format!("{error:#}").contains("connecting to"), "{error:#}");
        let error = started.expect_err("a denied socket starts no daemon");
        assert!(format!("{error:#}").contains("connecting to"), "{error:#}");
        assert!(!instance.daemon_log().exists(), "no daemon was started");
    }

    #[tokio::test]
    async fn a_daemon_bound_by_another_process_after_a_spawn_is_not_this_clients() {
        let (dir, socket_path, _daemon) = running("some-adapter");
        let wanted = wanting("some-adapter");
        let log = dir.path().join("daemon.log");
        let reach = || async { UnixStream::connect(&socket_path).await.expect("listens") };

        let (_, started) = adopt_spawned(
            &socket_path,
            reach().await,
            &wanted,
            Agents::Wanted,
            1,
            &log,
        )
        .await
        .unwrap_or_else(|error| panic!("the daemon is handed over; got {error:#}"));
        assert!(!started, "another process bound the socket");

        let (_, started) = adopt_spawned(
            &socket_path,
            reach().await,
            &wanted,
            Agents::Wanted,
            std::process::id(),
            &log,
        )
        .await
        .unwrap_or_else(|error| panic!("the daemon is handed over; got {error:#}"));
        assert!(started, "the spawned process bound the socket");
    }

    #[test]
    fn a_peer_that_cannot_be_read_counts_as_the_spawned_daemon() {
        assert!(bound_by_child(&Err(std::io::Error::other("no cred")), 7));
        assert!(bound_by_child(&Ok(None), 7));
        assert!(bound_by_child(&Ok(Some(7)), 7));
        assert!(!bound_by_child(&Ok(Some(8)), 7));
    }

    #[tokio::test]
    async fn a_daemon_bound_after_a_spawn_is_judged_by_whose_agents_count() {
        let (dir, socket_path, _daemon) = running("agent acp");
        let stream = UnixStream::connect(&socket_path).await.expect("listens");

        let Err(error) = adopt_spawned(
            &socket_path,
            stream,
            &wanting("other-adapter"),
            Agents::Wanted,
            1,
            &dir.path().join("daemon.log"),
        )
        .await
        else {
            panic!("a daemon running other adapters must not be handed over");
        };
        assert!(Refused::within(&error), "{error:#}");

        let stream = UnixStream::connect(&socket_path).await.expect("listens");
        let (_, started) = adopt_spawned(
            &socket_path,
            stream,
            &wanting("other-adapter"),
            Agents::Running,
            1,
            &dir.path().join("daemon.log"),
        )
        .await
        .unwrap_or_else(|error| panic!("the terminal client takes it; got {error:#}"));
        assert!(!started, "another process bound the socket");
    }

    /// A daemon started by hand with another adapter may hold someone's live
    /// sessions, so a client that wanted something else refuses rather than
    /// stopping it — and says what each side declares.
    #[tokio::test]
    async fn a_daemon_running_another_adapter_is_refused_and_left_running() {
        let dir = tempfile::tempdir().expect("temp dir");
        let socket_path = dir.path().join("uniji.sock");
        let received = Arc::<Received>::default();
        let running = [adapter("default", "agent acp")];
        let _daemon = initializing_daemon(&socket_path, &running, Arc::clone(&received));

        let Err(error) =
            connect_or_spawn(&Instance::at(dir.path()), &wanting("other-adapter")).await
        else {
            panic!("a daemon running another adapter must not be handed over");
        };

        assert!(
            Refused::within(&error),
            "a redial would only meet the same daemon"
        );
        let message = format!("{error:#}");
        assert!(
            message.contains("default=agent acp"),
            "names what the daemon runs; got {message}"
        );
        assert!(
            message.contains("default=other-adapter"),
            "names what this run would declare; got {message}"
        );
        tokio::time::timeout(Duration::from_secs(5), received.closed.notified())
            .await
            .expect("the client hangs up once it has refused");
        assert!(
            received
                .lines
                .lock()
                .expect("not poisoned")
                .iter()
                .all(|line| !line.contains("_sh.uniji/shutdown")),
            "the daemon must never be asked to stop"
        );
        assert!(
            UnixStream::connect(&socket_path).await.is_ok(),
            "the daemon is still listening"
        );
    }

    #[tokio::test]
    async fn a_local_daemon_running_other_agents_is_reached_and_again_after_a_lost_link() {
        let (dir, _, _daemon) = running("agent acp");

        let (local, connection) =
            LocalDaemon::reach(&Instance::at(dir.path()), &wanting("other-adapter"))
                .await
                .unwrap_or_else(|error| panic!("its agents are its own; got {error:#}"));
        assert!(!local.started());
        drop(connection);
        local
            .redial()
            .await
            .unwrap_or_else(|error| panic!("nor do they matter to a redial; got {error:#}"));
    }

    #[tokio::test]
    async fn a_local_daemon_advertising_no_agents_is_refused() {
        let dir = tempfile::tempdir().expect("temp dir");
        let _daemon = initializing_daemon(&dir.path().join("uniji.sock"), &[], Arc::default());

        let refused = LocalDaemon::reach(&Instance::at(dir.path()), &wanting("some-adapter"))
            .await
            .expect_err("it may predate this client");
        assert!(Refused::within(&refused), "{refused:#}");
        assert!(
            format!("{refused:#}").contains("advertises no agents"),
            "{refused:#}"
        );
    }

    fn relaying(own: &str) -> Vec<(&'static str, serde_json::Value)> {
        let entry = |id: &str| AdvertisedBackend::new(id, id, "uniji");
        let mut mine = adapter("default", own);
        mine.backend = Some("core".to_string());
        let mut theirs = adapter("other/example", "example acp");
        theirs.backend = Some("other".to_string());
        vec![
            (
                uniji_protocol::meta::key::AGENTS,
                serde_json::to_value([mine, theirs]).expect("encodes"),
            ),
            (
                uniji_protocol::meta::key::BACKENDS,
                serde_json::to_value([entry("core"), entry("other")]).expect("encodes"),
            ),
        ]
    }

    #[test]
    fn only_the_daemons_own_agents_are_its_own() {
        let mut capabilities = AgentCapabilities::new();
        for (key, value) in relaying("some-adapter") {
            capabilities.declare(key, value);
        }
        let own = own_agents(&capabilities);
        assert_eq!(
            own.iter().map(|a| a.name.as_str()).collect::<Vec<_>>(),
            ["default"]
        );
        assert!(!wanting("some-adapter").differs_from(&capabilities));
        assert!(wanting("other-adapter").differs_from(&capabilities));
    }

    #[tokio::test]
    async fn a_relaying_daemon_running_the_configured_agents_is_accepted() {
        let dir = tempfile::tempdir().expect("temp dir");
        let _daemon = advertising_daemon(
            &dir.path().join("uniji.sock"),
            relaying("some-adapter"),
            Arc::default(),
        );
        let instance = Instance::at(dir.path());

        connect_or_spawn(&instance, &wanting("some-adapter"))
            .await
            .unwrap_or_else(|error| panic!("what it relays is not compared; got {error:#}"));
        LocalDaemon::reach(&instance, &wanting("some-adapter"))
            .await
            .unwrap_or_else(|error| panic!("nor by a session start; got {error:#}"));
    }

    #[tokio::test]
    async fn a_relaying_daemon_running_other_agents_is_refused_naming_its_own() {
        let dir = tempfile::tempdir().expect("temp dir");
        let _daemon = advertising_daemon(
            &dir.path().join("uniji.sock"),
            relaying("agent acp"),
            Arc::default(),
        );

        let error = connect_or_spawn(&Instance::at(dir.path()), &wanting("other-adapter"))
            .await
            .expect_err("its own agents differ");

        assert!(Refused::within(&error), "{error:#}");
        let message = format!("{error:#}");
        assert!(message.contains("default=agent acp"), "{message}");
        assert!(!message.contains("other/example"), "{message}");
    }

    fn adapter(name: &str, command: &str) -> AdvertisedAgent {
        AdvertisedAgent::new(name, command)
    }

    fn declared(name: &str, command: &str) -> DeclaredAdapter {
        DeclaredAdapter::new(name, command)
    }

    fn wanting(command: &str) -> Wanted {
        Wanted {
            client: Implementation::new("test-client", "0"),
            adapters: vec![declared("default", command)],
            settings: Vec::new(),
        }
    }

    #[test]
    fn a_daemon_running_what_we_asked_for_is_reused() {
        let running = vec![adapter("default", "npx -y adapter@1.0.0")];
        let wanted = vec![declared("default", "npx -y adapter@1.0.0")];
        assert!(!daemon_is_stale(&running, &wanted));
    }

    /// The "installed Node and re-ran, still broken" path: the daemon is
    /// running a different adapter command than this invocation asked for.
    #[test]
    fn a_daemon_running_a_different_command_is_stale() {
        let running = vec![adapter("default", "definitely-broken-adapter")];
        let wanted = vec![declared("default", "npx -y adapter@1.0.0")];
        assert!(daemon_is_stale(&running, &wanted));
    }

    #[test]
    fn a_daemon_running_different_adapter_names_is_stale() {
        let running = vec![adapter("claude", "cmd")];
        let wanted = vec![declared("codex", "cmd")];
        assert!(daemon_is_stale(&running, &wanted));
    }

    #[test]
    fn a_daemon_that_advertises_no_agents_is_stale() {
        let wanted = vec![declared("default", "npx -y adapter@1.0.0")];
        assert!(daemon_is_stale(&[], &wanted));
        assert!(!daemon_is_stale(&[], &[]));
    }

    #[test]
    fn a_daemon_that_advertises_no_agents_is_refused_with_both_causes() {
        let wanted = vec![declared("default", "npx -y adapter@1.0.0")];
        let refusal = mismatched(Path::new("/s"), &[], &wanted).to_string();
        assert!(refusal.contains("predates this client"), "{refusal}");
        assert!(refusal.contains("declares none"), "{refusal}");
        assert!(
            refusal.contains("default=npx -y adapter@1.0.0"),
            "{refusal}"
        );
    }

    #[test]
    fn a_daemon_that_only_marks_an_adapter_unavailable_is_reused() {
        let running = vec![AdvertisedAgent::unavailable(
            "default",
            "npx -y adapter@1.0.0",
            Some("install Node".to_string()),
        )];
        let wanted = vec![declared("default", "npx -y adapter@1.0.0")];
        assert!(!daemon_is_stale(&running, &wanted));
    }

    #[test]
    fn a_daemon_that_only_labels_an_adapter_is_reused() {
        let mut labelled = adapter("claude", "cmd");
        labelled.label = Some("Claude".to_string());
        labelled.icons = vec![uniji_protocol::initialize::Icon::new(
            "uniji://media/claude",
        )];
        assert!(!daemon_is_stale(&[labelled], &[declared("claude", "cmd")]));
    }

    #[test]
    fn a_daemon_running_more_adapters_is_stale() {
        let running = vec![adapter("claude", "a"), adapter("codex", "b")];
        assert!(daemon_is_stale(&running, &[declared("claude", "a")]));
    }

    /// Declaration order decides the default adapter, so it is part of the
    /// identity rather than a set comparison.
    #[test]
    fn adapter_order_is_part_of_the_check() {
        let running = vec![adapter("claude", "a"), adapter("codex", "b")];
        let wanted = vec![declared("codex", "b"), declared("claude", "a")];
        assert!(daemon_is_stale(&running, &wanted));
    }
}
