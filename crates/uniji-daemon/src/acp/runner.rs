//! Starting an adapter, directly or under its host, and serving the ACP connection to it.

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use agent_client_protocol::schema::ProtocolVersion;
use agent_client_protocol::v1::schema::{
    self as v1, AuthStatusUpdateNotification, CompleteElicitationNotification,
    CreateElicitationResponse, InitializeRequest, RequestPermissionRequest,
};
use agent_client_protocol::v1::{ConnectionTo, Responder};
use agent_client_protocol::{
    AcpAgent, AcpAgentConfig, Agent, ByteStreams, Client, ConnectTo, LineDirection,
};
use agent_client_protocol_conductor::ConductorImpl;
use anyhow::{Context, Result, anyhow};
use futures::future::BoxFuture;
use tokio::sync::mpsc;
use tokio_util::compat::{TokioAsyncReadCompatExt, TokioAsyncWriteCompatExt};
use uniji_server::sync::locked;

use uniji_adapter_host::attach::{ADAPTER_ENV, GENERATION_ENV, HostExit};
use uniji_adapter_host::host_ack::HostAcks;
use uniji_adapter_host::hosted::{AdapterSpawn, host_paths, launch_host, stop_host_taking_log};
use uniji_protocol::initialize::AdvertisedAgent;

use super::asks::{OpenRequest, await_elicitation, await_permission};
use super::commands::spawn_command;
use super::offers::{offers_of, rebind_of};
use crate::adapter::{AdapterCtx, AdapterRunner, ReadySignal};
use crate::adapter_env::AdapterEnv;
use crate::adapter_exit::AdapterExit;
use crate::agent_auth::{AuthOffer, answer_login_page};
use crate::asks::Arrival;
use crate::chain::agent_chain;
use crate::elicitation::{Eliciting, OrderedForm};
use crate::extension::SOCKET_ENV;
use crate::proxy::TraceLog;
use crate::state::{DaemonCommand, SharedState};

/// Build the runner for an adapter started as `command`, whatever it is declared with.
///
/// The adapter subprocess is spawned inside the returned future, not here —
/// that is what makes declaring an adapter free until its first session.
pub fn command_runner(command: String, socket: PathBuf, spawn: AdapterSpawn) -> AdapterRunner {
    runner_with_env(Some(command), Vec::new(), socket, spawn)
}

/// A runner per declared adapter, each started with the command it is declared with
/// when it starts, and with what `env` adds for it.
#[must_use]
pub fn command_runners(
    specs: &[AdvertisedAgent],
    env: &AdapterEnv,
    socket: &Path,
    spawn: &AdapterSpawn,
) -> Vec<(String, AdapterRunner)> {
    let runner_for = runner_by_name(env.clone(), socket.to_path_buf(), spawn.clone());
    specs
        .iter()
        .map(|spec| (spec.name.clone(), runner_for(&spec.name)))
        .collect()
}

/// [`command_runners`]' runner for any adapter, by its name.
#[must_use]
pub fn runner_by_name(
    env: AdapterEnv,
    socket: PathBuf,
    spawn: AdapterSpawn,
) -> crate::agent_reload::Runners {
    Arc::new(move |name: &str| runner_with_env(None, env.of(name), socket.clone(), spawn.clone()))
}

fn runner_with_env(
    pinned: Option<String>,
    env: Vec<(String, String)>,
    socket: PathBuf,
    spawn: AdapterSpawn,
) -> AdapterRunner {
    Arc::new(move |ctx: AdapterCtx| {
        let command = pinned.clone().unwrap_or_else(|| ctx.command.clone());
        let env = env.clone();
        let socket = socket.clone();
        let spawn = spawn.clone();
        Box::pin(async move {
            let parts = shell_words::split(&command).context("parsing agent command")?;
            // Advisory: this only fires for a program that cannot resolve at
            // all. An adapter this build has never heard of is still spawned.
            if let Err(message) = crate::preflight::check(&parts) {
                return Err(anyhow!("{message}"));
            }
            tracing::info!(adapter = %ctx.name, %command, "spawning ACP adapter");
            match spawn {
                AdapterSpawn::Direct => run_direct(ctx, parts, env, &socket).await,
                AdapterSpawn::Hosted {
                    program,
                    hosts_dir,
                    idle_timeout,
                } => run_hosted(ctx, parts, env, &socket, &program, &hosts_dir, idle_timeout).await,
            }
        }) as BoxFuture<'static, Result<()>>
    })
}

async fn run_direct(
    ctx: AdapterCtx,
    parts: Vec<String>,
    env: Vec<(String, String)>,
    socket: &Path,
) -> Result<()> {
    let stderr_tail = StderrTail::default();
    let agent = AcpAgent::new(
        agent_config(parts)?
            .envs(env)
            .env(SOCKET_ENV, socket.to_string_lossy())
            .env(ADAPTER_ENV, ctx.name.as_str())
            .env(GENERATION_ENV, ctx.generation.to_string()),
    )
    .with_debug({
        let stderr_tail = stderr_tail.clone();
        move |line, direction| {
            if matches!(direction, LineDirection::Stderr) {
                stderr_tail.push(line);
            }
        }
    });
    let result = run_agent_connection(
        ctx.name,
        ctx.generation,
        agent,
        TraceLog::new(),
        ctx.cmd_rx,
        ctx.state,
        ctx.ready,
    )
    .await;
    result.map_err(|err| AdapterExit::new(Some(&err), None, &stderr_tail.text()).into())
}

async fn run_hosted(
    ctx: AdapterCtx,
    parts: Vec<String>,
    env: Vec<(String, String)>,
    socket: &Path,
    program: &Path,
    hosts_dir: &Path,
    idle_timeout: std::time::Duration,
) -> Result<()> {
    let paths = host_paths(hosts_dir, &ctx.name, ctx.generation);
    let mut env: Vec<(&str, String)> = env
        .iter()
        .map(|(key, value)| (key.as_str(), value.clone()))
        .collect();
    env.extend([
        (SOCKET_ENV, socket.to_string_lossy().into_owned()),
        (ADAPTER_ENV, ctx.name.clone()),
        (GENERATION_ENV, ctx.generation.to_string()),
        (NO_BROWSER, "1".to_string()),
    ]);
    let redact = |text: &str| crate::redact::redactor().redact(text);
    let stream = launch_host(program, &paths, &parts, &env, idle_timeout, redact).await?;
    run_on_host(ctx, stream, &paths.socket, 0).await
}

/// Drives a connection to a host that outlived the daemon that started it, whose
/// attach reply put its acknowledgement `floor`.
pub(crate) async fn run_attached(
    ctx: AdapterCtx,
    stream: tokio::net::UnixStream,
    socket: PathBuf,
    floor: u64,
) -> Result<()> {
    run_on_host(ctx, stream, &socket, floor).await
}

/// The connection ending while this daemon lives is not a restart, so the
/// host is stopped rather than left to idle out beside a respawned adapter.
async fn run_on_host(
    ctx: AdapterCtx,
    stream: tokio::net::UnixStream,
    socket: &Path,
    floor: u64,
) -> Result<()> {
    let (result, exit) = run_host_connection(ctx, stream, socket, floor).await;
    let last_lines = stop_host_taking_log(socket);
    let exit = AdapterExit::new(result.err().as_ref(), exit, &last_lines);
    Err(exit.into())
}

/// An adapter connection through the host at `socket`, acknowledging to it
/// every update this daemon persists.
pub(crate) async fn run_host_connection(
    ctx: AdapterCtx,
    stream: tokio::net::UnixStream,
    socket: &Path,
    floor: u64,
) -> (Result<()>, Option<HostExit>) {
    let (read, write) = stream.into_split();
    let acks = HostAcks::resuming(socket.to_path_buf(), floor);
    let agent = ByteStreams::new(write.compat_write(), acks.watching(read).compat());
    let state = ctx.state.clone();
    state
        .adapters
        .host_acks
        .insert(&ctx.name, ctx.generation, acks.clone());
    let (name, generation) = (ctx.name.clone(), ctx.generation);
    let result = run_agent_connection(
        ctx.name,
        ctx.generation,
        agent,
        TraceLog::new(),
        ctx.cmd_rx,
        ctx.state,
        ctx.ready,
    )
    .await;
    acks.flush();
    acks.retire();
    state.adapters.host_acks.remove(&name, generation);
    (result, acks.exit())
}

const STDERR_TAIL_LINES: usize = 20;

/// The last lines an adapter wrote to stderr. An adapter that dies before
/// `initialize` answers shows the daemon only a closed transport; the reason
/// (a full disk, a missing file) is on stderr.
#[derive(Clone, Default)]
struct StderrTail(Arc<std::sync::Mutex<VecDeque<String>>>);

impl StderrTail {
    fn push(&self, line: &str) {
        let mut lines = locked(&self.0);
        if lines.len() == STDERR_TAIL_LINES {
            lines.pop_front();
        }
        lines.push_back(line.to_owned());
    }

    fn text(&self) -> String {
        let lines = locked(&self.0);
        lines
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>()
            .join("\n")
    }
}

/// Read by claude-agent-acp and codex-acp, which then offer a sign-in that opens no browser on
/// the daemon's host.
const NO_BROWSER: &str = "NO_BROWSER";

/// Turn an already-split adapter command into an ACP agent config. Never
/// hardcoded — the daemon takes whatever stock adapter it is given.
pub(crate) fn agent_config(mut parts: Vec<String>) -> Result<AcpAgentConfig> {
    if parts.is_empty() {
        return Err(anyhow!("agent command must not be empty"));
    }
    let program = parts.remove(0);
    Ok(AcpAgentConfig::new(program)
        .args(parts)
        .env(NO_BROWSER, "1"))
}

/// Drives one named adapter's connection, creating one ACP session per
/// `OpenSession` command routed to it.
///
/// Generic over the agent component rather than taking a command line: the
/// daemon passes a spawned subprocess, tests pass an in-process stub, and
/// every multi-adapter behaviour below is exercisable without `npx`.
///
/// # Errors
///
/// The connection failed to initialize, or ended with an error.
pub async fn run_agent_connection(
    adapter: String,
    generation: u64,
    agent: impl ConnectTo<Client> + 'static,
    trace: TraceLog,
    cmd_rx: mpsc::UnboundedReceiver<DaemonCommand>,
    state: Arc<SharedState>,
    ready: ReadySignal,
) -> Result<()> {
    // Built per connection so every adapter gets its own proxy chain, not only the first.
    let chain = agent_chain(agent, trace);
    drive_connection(adapter, generation, chain, cmd_rx, state, ready).await
}

/// Its page is opened and its arrival read before it returns, so an `elicitation/complete`
/// behind it finds the page.
fn answer_elicitation(
    eliciting: Eliciting,
    generation: u64,
    request: OrderedForm,
    responder: Responder<CreateElicitationResponse>,
) -> impl Future<Output = Result<(), agent_client_protocol::Error>> + Send + 'static {
    let arrival = Arrival::next();
    let page = eliciting.logins.opened(&request.request);
    async move {
        match page {
            Some(page) => answer_login_page(page, responder).await,
            None => await_elicitation(eliciting, generation, request, responder, arrival).await,
        }
        Ok(())
    }
}

/// Not generic over the agent: the handlers' types would hold its type, and each
/// agent would compile the whole connection again.
async fn drive_connection(
    adapter: String,
    generation: u64,
    chain: ConductorImpl<Agent>,
    mut cmd_rx: mpsc::UnboundedReceiver<DaemonCommand>,
    state: Arc<SharedState>,
    ready: ReadySignal,
) -> Result<()> {
    // Cloned for the permission handler before `connect_with` takes the
    // originals: the handler runs per request, for the life of the connection.
    let (asking_state, asking_adapter) = (state.clone(), adapter.clone());
    let eliciting = Eliciting::new(state.clone(), adapter.clone());
    let (completing, signing) = (eliciting.clone(), eliciting.clone());
    let logins = eliciting.logins.clone();
    let acks = state.adapters.host_acks.get(&adapter, generation);

    Client
        .v1()
        .with_handler(host_frames(&state, &adapter, generation, acks.clone()))
        .on_receive_notification(
            async move |update: AuthStatusUpdateNotification, _: ConnectionTo<Agent>| {
                crate::agent_auth::updated(&signing, generation, &update).await;
                Ok(())
            },
            agent_client_protocol::on_receive_notification!(),
        )
        .on_receive_request(
            // Spawned, never awaited in place: this runs inside the dispatch loop and waits on a
            // person, so awaiting would stall every other session on the adapter.
            async move |request: RequestPermissionRequest,
                        responder,
                        connection: ConnectionTo<Agent>| {
                let state = asking_state.clone();
                let adapter = asking_adapter.clone();
                let arrival = Arrival::next();
                connection.spawn(async move {
                    let open = OpenRequest::of(responder);
                    await_permission(state, adapter, generation, request, open, arrival).await;
                    Ok(())
                })
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            // Spawned for the reason the permission handler is.
            async move |request: OrderedForm,
                        responder: Responder<CreateElicitationResponse>,
                        connection: ConnectionTo<Agent>| {
                let eliciting = eliciting.clone();
                connection.spawn(answer_elicitation(
                    eliciting, generation, request, responder,
                ))
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_notification(
            async move |complete: CompleteElicitationNotification, _: ConnectionTo<Agent>| {
                completing.complete(&complete.elicitation_id.to_string());
                Ok(())
            },
            agent_client_protocol::on_receive_notification!(),
        )
        .connect_with(chain, move |cx: ConnectionTo<Agent>| {
            let state = state.clone();
            let adapter = adapter.clone();
            let ready = ready.clone();
            async move {
                let mut over = std::pin::pin!(over(acks.clone()));
                let command = state.adapter_command(&adapter);
                let raw = initialize(&cx, command.as_deref(), over.as_mut()).await?;
                let initialized: v1::InitializeResponse =
                    agent_client_protocol::util::json_cast(&raw)?;
                // Negotiated per connection: a respawned adapter may be a different build.
                let rebind = rebind_of(&initialized.agent_capabilities);
                let offers = offers_of(&initialized, AuthOffer::of(&initialized, &raw, logins));
                tracing::info!(
                    %adapter,
                    ?rebind,
                    supports_steering = offers.steering,
                    "ACP adapter initialized"
                );
                if let Some(acks) = &acks {
                    acks.connect(cx.clone().into_raw());
                }
                // Bring-up is done: a pending session request unblocks here.
                ready.ready();

                loop {
                    let command = tokio::select! {
                        command = cmd_rx.recv() => command,
                        () = &mut over => None,
                    };
                    let Some(command) = command else {
                        return Ok(());
                    };
                    spawn_command(
                        command,
                        &cx,
                        &state,
                        &adapter,
                        generation,
                        rebind,
                        offers.clone(),
                    );
                }
            }
        })
        .await
        .map_err(|err| anyhow!("ACP connection error: {err}"))?;

    Ok(())
}

fn host_frames(
    state: &Arc<SharedState>,
    adapter: &str,
    generation: u64,
    acks: Option<HostAcks>,
) -> crate::channel::HostFrames<impl Fn() + Send + Sync + use<>> {
    let socket = acks.as_ref().map(|acks| acks.socket().to_path_buf());
    let (state, adapter) = (state.clone(), adapter.to_owned());
    crate::channel::HostFrames::new(acks, move || {
        crate::reattach::fail_overflowed(&state, &adapter, generation, socket.as_deref());
    })
}

/// ACP negotiation never answers above the version asked, so every agent here agrees to this one.
pub(super) const ASKED_PROTOCOL: ProtocolVersion = ProtocolVersion::V1;

async fn initialize(
    cx: &ConnectionTo<Agent>,
    command: Option<&str>,
    over: impl Future<Output = ()>,
) -> Result<serde_json::Value, agent_client_protocol::Error> {
    let request = InitializeRequest::new(ASKED_PROTOCOL)
        .client_capabilities(crate::client_capabilities::client_capabilities(command));
    let request = agent_client_protocol::JsonRpcMessage::to_untyped_message(&request)?;
    tokio::select! {
        initialized = cx.send_request(request).block_task() => initialized,
        () = over => Err(agent_client_protocol::Error::internal_error()
            .data("the adapter exited before it answered `initialize`")),
    }
}

async fn over(acks: Option<HostAcks>) {
    match acks {
        Some(acks) => acks.over().await,
        None => std::future::pending().await,
    }
}
