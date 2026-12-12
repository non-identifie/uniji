//! The daemon's side of an ACP connection: spawning or attaching an adapter,
//! routing each session's commands to it, and folding what it streams back
//! into transcripts and events.

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use agent_client_protocol::schema::ProtocolVersion;
use agent_client_protocol::v1::schema::{
    self as v1, ArchiveSessionRequest, AuthState, AuthStatusUpdateNotification,
    BooleanConfigOptionCapabilities, ClientCapabilities, ClientSessionCapabilities,
    CloseSessionRequest, CompactionCapabilities, ContentBlock, CreateElicitationRequest,
    CreateElicitationResponse, DeleteSessionRequest, ElicitationCapabilities,
    ElicitationFormCapabilities, ElicitationScope, InitializeRequest, NoticeCapabilities,
    PermissionOptionId as AcpPermissionOptionId, PlanCapabilities, RequestPermissionOutcome,
    RequestPermissionRequest, RequestPermissionResponse, SelectedPermissionOutcome,
    SessionConfigOptionsCapabilities, StopReason, UnarchiveSessionRequest,
};
use agent_client_protocol::v1::{ConnectionTo, Responder};
use agent_client_protocol::{
    AcpAgent, AcpAgentConfig, Agent, ByteStreams, Client, ConnectTo, JsonRpcRequest,
    JsonRpcResponse, LineDirection,
};
use anyhow::{Context, Result, anyhow};
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, mpsc, oneshot};
use tokio_util::compat::{TokioAsyncReadCompatExt, TokioAsyncWriteCompatExt};

use crate::host::attach::{ADAPTER_ENV, GENERATION_ENV, HostExit};
use crate::lifecycle::Lifecycle;
use uniji_config::ADAPTER_ID_SEPARATOR;
use uniji_protocol::entry::{self, TranscriptEntry, lift_v1, v2};
use uniji_protocol::initialize::AdvertisedAgent;
use uniji_protocol::{
    RpcError,
    elicitation::{ElicitationRequestedNotification, ElicitationSchema, mark_order, unmark_order},
    entry::{ElicitationBody, EntryId},
    event::Event,
    permission::PermissionRequestedNotification,
    prompt::{
        PromptAudioCapabilities, PromptCapabilities, PromptEmbeddedContextCapabilities,
        PromptImageCapabilities, SessionNoticeNotification,
    },
    session::{
        SessionChangedNotification, SessionCommandsChangedNotification, SessionCost, SessionId,
        SessionSystemPromptCapabilities, SessionUsageChangedNotification, SetupOffer, SystemPrompt,
        check_system_prompt,
    },
    session_options::{
        InitialSessionConfigOption, SessionConfigChangedNotification, SessionConfigOption,
    },
};
use uniji_server::elicitation::Unraisable;
use uniji_server::fold::{
    FoldUpdate, TurnState, apply_call, fold_idle_update, fold_terminal_item, handle_update,
    minted_message_id, record_unknown,
};
use uniji_server::own_turn::{OwnTurns, StateSignal, UNPROMPTED_QUIET, ends_unprompted_turn};
use uniji_server::sink::{SessionChange, TranscriptSink};

use crate::adapter::{AdapterCtx, AdapterRunner, ReadySignal};
use crate::adapter_env::AdapterEnv;
use crate::adapter_exit::AdapterExit;
use crate::air_skill::SkillFile;
use crate::chain::agent_chain;
use crate::channel::{AttachedSession, ConfigHandle, SessionChannel, SteerHandle, TurnUpdate};
use crate::client_setup::{ClientSetup, Handed};
use crate::config::{
    self, DeclaredSession, ForkSessionAsDeclared, NewSessionAsDeclared, SessionConfig,
    SessionOptionsAsDeclared,
};
use crate::elicitation::{Unrepresentable, deadline_from_meta, normalize};
use crate::elicitation_lease::{Asked, ElicitationLease, RecordedElicitation};
use crate::extension::SOCKET_ENV;
use crate::hosted::{AdapterSpawn, host_paths, launch_host};
use crate::ipc::{publish_session_changed, settings_of, summary_of};
use crate::pending_steers::{PendingSteers, Progress};
use crate::permission::{
    AgentGone, AskHold, AskScope, PermissionLease, RecordedPermission, RequestedPermission,
};
use crate::proxy::TraceLog;
use crate::state::{
    Admitting, DaemonCommand, HandedPrompt, Handoff, InheritedTurn, LabelOrigin, PromptAnswer,
    PromptTx, QueuedReply, SessionEntry, SharedState, TurnControl,
};
use crate::transcript::{
    SessionHeader, Transcript, append_entry, now_ms, persist_config, persist_entries,
    persist_header, persist_rebound, persist_rewound, record_config, record_entry, record_prompt,
    record_title, update_entry,
};

/// Build the runner for an adapter declared as a command line.
///
/// The adapter subprocess is spawned inside the returned future, not here —
/// that is what makes declaring an adapter free until its first session.
pub fn command_runner(command: String, socket: PathBuf, spawn: AdapterSpawn) -> AdapterRunner {
    runner_with_env(command, Vec::new(), socket, spawn)
}

/// A runner per declared adapter, each spawned with what `env` adds for it.
#[must_use]
pub fn command_runners(
    specs: &[AdvertisedAgent],
    env: &AdapterEnv,
    socket: &Path,
    spawn: &AdapterSpawn,
) -> Vec<(String, AdapterRunner)> {
    specs
        .iter()
        .map(|spec| {
            (
                spec.name.clone(),
                runner_with_env(
                    spec.command.clone(),
                    env.of(&spec.name),
                    socket.to_path_buf(),
                    spawn.clone(),
                ),
            )
        })
        .collect()
}

fn runner_with_env(
    command: String,
    env: Vec<(String, String)>,
    socket: PathBuf,
    spawn: AdapterSpawn,
) -> AdapterRunner {
    Arc::new(move |ctx: AdapterCtx| {
        let command = command.clone();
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
    ]);
    let stream = launch_host(program, &paths, &parts, &env, idle_timeout).await?;
    run_on_host(ctx, stream, &paths.socket).await
}

/// Drives a connection to a host that outlived the daemon that started it.
pub(crate) async fn run_attached(
    ctx: AdapterCtx,
    stream: tokio::net::UnixStream,
    socket: PathBuf,
) -> Result<()> {
    run_on_host(ctx, stream, &socket).await
}

/// The connection ending while this daemon lives is not a restart, so the
/// host is stopped rather than left to idle out beside a respawned adapter.
async fn run_on_host(ctx: AdapterCtx, stream: tokio::net::UnixStream, socket: &Path) -> Result<()> {
    let (result, exit) = run_host_connection(ctx, stream, socket).await;
    crate::hosted::stop_host(socket);
    let log = socket.with_extension("log");
    let exit = AdapterExit::new(result.err().as_ref(), exit, &crate::host::log_tail(&log));
    crate::host::remove_log(&log);
    Err(exit.into())
}

/// An adapter connection through the host at `socket`, acknowledging to it
/// every update this daemon persists.
pub(crate) async fn run_host_connection(
    ctx: AdapterCtx,
    stream: tokio::net::UnixStream,
    socket: &Path,
) -> (Result<()>, Option<HostExit>) {
    let (read, write) = stream.into_split();
    let acks = crate::host_ack::HostAcks::new(socket.to_path_buf());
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
        let mut lines = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if lines.len() == STDERR_TAIL_LINES {
            lines.pop_front();
        }
        lines.push_back(line.to_owned());
    }

    fn text(&self) -> String {
        let lines = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        lines
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>()
            .join("\n")
    }
}

/// Turn an already-split adapter command into an ACP agent config. Never
/// hardcoded — the daemon takes whatever stock adapter it is given.
pub(crate) fn agent_config(mut parts: Vec<String>) -> Result<AcpAgentConfig> {
    if parts.is_empty() {
        return Err(anyhow!("agent command must not be empty"));
    }
    let program = parts.remove(0);
    Ok(AcpAgentConfig::new(program).args(parts))
}

/// Drives one named adapter's connection, creating one ACP session per
/// `NewSession` command routed to it.
///
/// Generic over the agent component rather than taking a command line: the
/// daemon passes a spawned subprocess, tests pass an in-process stub, and
/// every multi-adapter behaviour below is exercisable without `npx`.
///
/// # Errors
///
/// The connection failed to initialize, or ended with an error.
pub async fn run_agent_connection<A>(
    adapter: String,
    generation: u64,
    agent: A,
    trace: TraceLog,
    mut cmd_rx: mpsc::UnboundedReceiver<DaemonCommand>,
    state: Arc<SharedState>,
    ready: ReadySignal,
) -> Result<()>
where
    A: ConnectTo<Client> + 'static,
{
    // Built per connection so every adapter gets its own proxy chain, not only the first.
    let chain = agent_chain(agent, trace);

    // Cloned for the permission handler before `connect_with` takes the
    // originals: the handler runs per request, for the life of the connection.
    let asking_state = state.clone();
    let asking_adapter = adapter.clone();
    let eliciting_state = state.clone();
    let eliciting_adapter = adapter.clone();
    let auth_state = state.clone();
    let auth_adapter = adapter.clone();
    let acks = state.adapters.host_acks.get(&adapter, generation);

    Client
        .v1()
        .with_handler(host_frames(&state, &adapter, generation, acks.clone()))
        .on_receive_notification(
            async move |update: AuthStatusUpdateNotification, _: ConnectionTo<Agent>| {
                if update.state == AuthState::Unauthenticated {
                    notify_signed_out(&auth_state, &auth_adapter, generation).await;
                }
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
                connection.spawn(async move {
                    let open = OpenRequest::of(responder);
                    await_permission(state, adapter, generation, request, open).await;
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
                let state = eliciting_state.clone();
                let adapter = eliciting_adapter.clone();
                connection.spawn(async move {
                    await_elicitation(state, adapter, generation, request, responder).await;
                    Ok(())
                })
            },
            agent_client_protocol::on_receive_request!(),
        )
        .connect_with(chain, move |cx: ConnectionTo<Agent>| {
            let state = state.clone();
            let adapter = adapter.clone();
            let ready = ready.clone();
            async move {
                let mut over = std::pin::pin!(over(acks.clone()));
                let command = state.adapter_command(&adapter);
                let initialized = initialize(&cx, command.as_deref(), over.as_mut()).await?;
                // Negotiated per connection: a respawned adapter may be a different build.
                let rebind = rebind_of(&initialized.agent_capabilities);
                let offers = offers_of(&initialized);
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
    acks: Option<crate::host_ack::HostAcks>,
) -> crate::channel::HostFrames<impl Fn() + Send + Sync + use<>> {
    let socket = acks.as_ref().map(|acks| acks.socket().to_path_buf());
    let (state, adapter) = (state.clone(), adapter.to_owned());
    crate::channel::HostFrames::new(acks, move || {
        crate::reattach::fail_overflowed(&state, &adapter, generation, socket.as_deref());
    })
}

/// ACP's `auth/status_update` names no session, so every session this
/// connection serves hears it.
async fn notify_signed_out(state: &Arc<SharedState>, adapter: &str, generation: u64) {
    let bound: Vec<SessionId> = state
        .sessions
        .lock()
        .await
        .iter()
        .filter(|(_, entry)| {
            entry.adapter == adapter && entry.generation == generation && entry.prompt_tx.is_some()
        })
        .map(|(id, _)| id.clone())
        .collect();
    for session_id in bound {
        state.publish(Event::SessionNotice(SessionNoticeNotification {
            session_id,
            notice: signed_out_notice(adapter),
        }));
    }
}

fn signed_out_notice(adapter: &str) -> v2::Notice {
    v2::Notice::new(v2::NoticeSeverity::Error, "Signed out").description(format!(
        "{adapter} needs a new login before its next prompt."
    ))
}

/// How an adapter gets its own session back after a restart.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Rebind {
    Load,
    Resume,
    /// The adapter never lost the session: its host outlived the last daemon.
    Attach,
}

impl Rebind {
    fn method(self) -> &'static str {
        match self {
            Self::Load => "session/load",
            Self::Resume => "session/resume",
            Self::Attach => "attach",
        }
    }
}

/// The one ladder: `session/load`, else `session/resume`, else `None` — a
/// fresh `session/new`.
fn rebind_of(capabilities: &v1::AgentCapabilities) -> Option<Rebind> {
    if capabilities.load_session {
        Some(Rebind::Load)
    } else if capabilities.session_capabilities.resume.is_some() {
        Some(Rebind::Resume)
    } else {
        None
    }
}

/// Negotiated per connection, and carried per session downstream: what a
/// client is offered is a fact about the adapter behind *that* session.
fn offers_of(initialized: &v1::InitializeResponse) -> Offers {
    let sessions = &initialized.agent_capabilities.session_capabilities;
    Offers {
        steering: crate::steer::advertised(initialized),
        mcp_http: initialized.agent_capabilities.mcp_capabilities.http,
        prompt_capabilities: lift_prompt_capabilities(
            &initialized.agent_capabilities.prompt_capabilities,
        ),
        verbs: SessionVerbs {
            close: sessions.close.is_some(),
            delete: sessions.delete.is_some(),
            archive: sessions.archive.is_some(),
            fork: sessions.fork.is_some()
                && crate::fork::reads_cut_point(
                    initialized
                        .agent_info
                        .as_ref()
                        .map(|agent| agent.name.as_str()),
                ),
            options: sessions.options.is_some(),
        },
        system_prompt: crate::system_prompt::offered(&initialized.agent_capabilities),
        setup: crate::client_setup::offered(&initialized.agent_capabilities),
        catalogue: initialized
            .auth_methods
            .iter()
            .any(|method| &*method.id().0 == CURSOR_SIGN_IN),
    }
}

/// What this connection's `initialize` offered, carried onto each session it binds.
#[derive(Clone)]
struct Offers {
    steering: bool,
    mcp_http: bool,
    prompt_capabilities: PromptCapabilities,
    verbs: SessionVerbs,
    system_prompt: Option<SessionSystemPromptCapabilities>,
    setup: SetupOffer,
    /// Cursor, which answers `cursor/list_available_models`.
    catalogue: bool,
}

#[derive(Clone, Copy)]
#[allow(clippy::struct_excessive_bools)]
struct SessionVerbs {
    close: bool,
    delete: bool,
    archive: bool,
    fork: bool,
    options: bool,
}

/// ACP v1's booleans as v2's objects, where `{}` grants and absence refuses.
fn lift_prompt_capabilities(declared: &v1::PromptCapabilities) -> PromptCapabilities {
    PromptCapabilities::new()
        .image(declared.image.then(PromptImageCapabilities::new))
        .audio(declared.audio.then(PromptAudioCapabilities::new))
        .embedded_context(
            declared
                .embedded_context
                .then(PromptEmbeddedContextCapabilities::new),
        )
}

/// Fire-and-forget: the client's close, delete or archive already happened in
/// the daemon, so an agent refusing it is only logged.
fn send_lifecycle<Req>(cx: &ConnectionTo<Agent>, request: Req)
where
    Req: agent_client_protocol::JsonRpcRequest + std::fmt::Debug + Send + 'static,
{
    let cx = cx.clone();
    tokio::spawn(async move {
        let described = format!("{request:?}");
        if let Err(err) = cx.send_request(request).block_task().await {
            tracing::warn!(request = %described, %err, "the agent refused a session lifecycle request");
        }
    });
}

fn spawn_command(
    command: DaemonCommand,
    cx: &ConnectionTo<Agent>,
    state: &Arc<SharedState>,
    adapter: &str,
    generation: u64,
    rebind: Option<Rebind>,
    offers: Offers,
) {
    match command {
        DaemonCommand::ResumeHost { acked } => {
            let resume = agent_client_protocol::UntypedMessage::new(
                crate::host::attach::RESUME_METHOD,
                serde_json::json!({ "acked": acked }),
            )
            .and_then(|resume| cx.send_notification(resume));
            if let Err(error) = resume {
                tracing::warn!(%adapter, %error, "could not resume an adapter host");
            }
        }
        DaemonCommand::CloseAcpSession { acp_session_id } if offers.verbs.close => {
            send_lifecycle(cx, CloseSessionRequest::new(acp_session_id));
        }
        DaemonCommand::DeleteAcpSession { acp_session_id } if offers.verbs.delete => {
            send_lifecycle(cx, DeleteSessionRequest::new(acp_session_id));
        }
        DaemonCommand::ArchiveAcpSession { acp_session_id } if offers.verbs.archive => {
            send_lifecycle(cx, ArchiveSessionRequest::new(acp_session_id));
        }
        DaemonCommand::ArchiveAcpSession { acp_session_id } if offers.verbs.close => {
            send_lifecycle(cx, CloseSessionRequest::new(acp_session_id));
        }
        DaemonCommand::UnarchiveAcpSession { acp_session_id } if offers.verbs.archive => {
            send_lifecycle(cx, UnarchiveSessionRequest::new(acp_session_id));
        }
        DaemonCommand::CloseAcpSession { .. }
        | DaemonCommand::DeleteAcpSession { .. }
        | DaemonCommand::ArchiveAcpSession { .. }
        | DaemonCommand::UnarchiveAcpSession { .. } => {}
        new @ DaemonCommand::NewSession { .. } => {
            spawn_new(new, cx, state, adapter, generation, offers);
        }
        DaemonCommand::BindOffer {
            acp_session_id,
            reply,
        } => {
            let held = acp_session_id.is_some_and(|acp_session_id| {
                state
                    .adapters
                    .holds_held(adapter, generation, &acp_session_id)
            });
            let _ = reply.send((offers.system_prompt, offers.setup, held));
        }
        DaemonCommand::SessionOptions { cwd, roots, reply } => {
            let cx = cx.clone();
            let options = offers.verbs.options;
            tokio::spawn(async move {
                let answer = if options {
                    fetch_session_options(&cx, &cwd, roots).await
                } else {
                    None
                };
                let _ = reply.send(answer);
            });
        }
        DaemonCommand::ForkSession { source, reply, .. } if !offers.verbs.fork => {
            let _ = reply.send(Err(RpcError::fork_unsupported(
                &source,
                "the agent serves no fork",
            )));
        }
        DaemonCommand::ForkSession {
            acp_session_id,
            cwd,
            cut,
            seed,
            title,
            system_prompt,
            setup,
            reply,
            ..
        } => spawn_session_task(
            Origin::Fork {
                acp_session_id,
                cut,
                seed,
            },
            Some(cwd),
            None,
            title,
            BindAsk {
                system_prompt,
                setup,
            },
            reply,
            cx,
            state,
            adapter,
            generation,
            offers,
        ),
        rewound @ DaemonCommand::RebindRewound { .. } => {
            spawn_rebind_rewound(rewound, cx, state, adapter, generation, offers);
        }
        resume @ DaemonCommand::ResumeSession { .. } => {
            spawn_resume(resume, cx, state, adapter, generation, rebind, offers);
        }
    }
}

fn spawn_new(
    command: DaemonCommand,
    cx: &ConnectionTo<Agent>,
    state: &Arc<SharedState>,
    adapter: &str,
    generation: u64,
    offers: Offers,
) {
    let DaemonCommand::NewSession {
        cwd,
        worktree,
        notify,
        scripted,
        unattended,
        parent,
        title,
        config,
        system_prompt,
        setup,
        reply,
    } = command
    else {
        return;
    };
    spawn_session_task(
        Origin::New {
            notify,
            scripted,
            unattended,
            parent,
            config,
        },
        cwd,
        worktree,
        title,
        BindAsk {
            system_prompt,
            setup,
        },
        reply,
        cx,
        state,
        adapter,
        generation,
        offers,
    );
}

fn spawn_resume(
    command: DaemonCommand,
    cx: &ConnectionTo<Agent>,
    state: &Arc<SharedState>,
    adapter: &str,
    generation: u64,
    rebind: Option<Rebind>,
    offers: Offers,
) {
    let DaemonCommand::ResumeSession {
        session_id,
        acp_session_id,
        cwd,
        worktree,
        transcript,
        inherited_turn,
        system_prompt,
        setup,
        reply,
    } = command
    else {
        return;
    };
    let target = ResumeTarget {
        session_id,
        acp_session_id,
        cwd,
        worktree,
        transcript,
        inherited_turn,
        system_prompt,
        setup,
    };
    let held = state.adapters.hold(adapter, generation);
    let cx = cx.clone();
    let state = state.clone();
    tokio::spawn(async move {
        let _held = held;
        let replaces = target.system_prompt.is_some() || target.setup != ClientSetup::default();
        if replaces && held_by_connection(&state, &target, generation, Hold::Peek).await {
            let refused = if target.system_prompt.is_some() {
                outlived_its_daemon()
            } else if target.setup.mcp_servers.is_empty() {
                RpcError::session_setup_bound("additionalDirectories")
            } else {
                RpcError::session_setup_bound("mcpServers")
            };
            let _ = reply.send(Err(refused));
            return;
        }
        let rebind = if held_by_connection(&state, &target, generation, Hold::Take).await {
            Some(Rebind::Attach)
        } else {
            rebind
        };
        let result = resume_session(generation, cx, state, target, rebind, offers).await;
        let _ = reply.send(result.map_err(|err| bind_refusal(&err)));
    });
}

/// A restored session holds no `systemPrompt`, servers or roots, so any sent to a
/// host's held session is a replacement its agent cannot take without a rebind.
pub(crate) fn outlived_its_daemon() -> RpcError {
    RpcError::system_prompt_bound(
        "the session's agent outlived the daemon and keeps the systemPrompt it was bound with",
    )
}

#[derive(Clone, Copy)]
enum Hold {
    Peek,
    Take,
}

async fn held_by_connection(
    state: &Arc<SharedState>,
    target: &ResumeTarget,
    generation: u64,
    hold: Hold,
) -> bool {
    let Some(acp_session_id) = &target.acp_session_id else {
        return false;
    };
    let adapter = state
        .sessions
        .lock()
        .await
        .get(&target.session_id)
        .map(|entry| entry.adapter.clone());
    match (adapter, hold) {
        (Some(adapter), Hold::Peek) => {
            state
                .adapters
                .holds_held(&adapter, generation, acp_session_id)
        }
        (Some(adapter), Hold::Take) => {
            state
                .adapters
                .take_held(&adapter, generation, acp_session_id)
        }
        (None, _) => false,
    }
}

type Respond<T> = Box<
    dyn FnOnce(Result<T, agent_client_protocol::Error>) -> Result<(), agent_client_protocol::Error>
        + Send,
>;

/// An agent's open request, answered by whoever ends it first.
struct OpenRequest<T>(Arc<std::sync::Mutex<Option<Respond<T>>>>);

impl<T> Clone for OpenRequest<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T: agent_client_protocol::JsonRpcResponse> OpenRequest<T> {
    fn of(responder: Responder<T>) -> Self {
        Self::answered_by(Box::new(move |answer| {
            responder.respond_with_result(answer)
        }))
    }
}

impl<T> OpenRequest<T> {
    fn answered_by(respond: Respond<T>) -> Self {
        Self(Arc::new(std::sync::Mutex::new(Some(respond))))
    }

    fn answer(&self, answer: Result<T, agent_client_protocol::Error>) -> Result<(), AgentGone> {
        let respond = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        respond.ok_or(AgentGone)?(answer).map_err(|error| {
            tracing::warn!(%error, "the agent's connection took no answer");
            AgentGone
        })
    }
}

/// Holds the agent's request open until a client answers, and translates
/// that answer back into ACP.
///
/// Nothing in here selects an option: it hands back exactly the id a client sent, and every
/// other outcome is a cancellation. No timer: the wait ends on a decision or teardown.
async fn await_permission(
    state: Arc<SharedState>,
    adapter: String,
    generation: u64,
    request: RequestPermissionRequest,
    open: OpenRequest<RequestPermissionResponse>,
) {
    let acp_session_id = request.session_id.to_string();
    let (session_id, subagent) =
        daemon_session_id(&state, &adapter, generation, &acp_session_id).await;
    let dir = agent_dir(&state, &session_id).await;
    let request = link_call_media(&state, request).await;
    let requested = requested_permission(&request, dir.as_deref());
    if !uniji_server::permission::raisable(&requested.options) {
        tracing::warn!(%adapter, "permission request offers no option; refused");
        let _ = open.answer(Err(agent_client_protocol::Error::invalid_params()));
        return;
    }
    // A turn may end, or the agent's own turn open, while the call is queued: either side's
    // turn takes the ask, and `outlived_its_turn` withdraws one whose turn has gone.
    let arrived = ask_scope(&state, &session_id).await;
    let cancelled_on_arrival = cancel_sent(&state, &session_id).await;
    if let Some(call) = uniji_server::permission::subject_call(requested.subject.as_ref()) {
        apply_in_order(&state, &session_id, call).await;
    }
    #[cfg(test)]
    state.stalls.ask.wait(&session_id).await;
    let hold = match arrived {
        _ if subagent => AskHold::SUBAGENT,
        AskScope::Turn => arrived.into(),
        _ => ask_scope(&state, &session_id).await.into(),
    };
    // Recorded pending, before the broadcast: a client re-reading on the notification finds it,
    // and it sits where the agent asked rather than below what streamed while a person decided.
    let (params, answer, recorded) = raise_permission(
        &state,
        session_id,
        hold,
        requested,
        permission_delivery(open),
    )
    .await;
    let permission_id = params.permission_id.clone();
    tracing::info!(
        %adapter,
        %permission_id,
        session_id = %params.session_id,
        "holding a turn open for a client to answer",
    );

    // Taken before any await so a dropped future still resolves the request. Declared after
    // `answer`: locals drop in reverse, so the withdrawal lands before the receiver goes away.
    let mut lease = PermissionLease::new(state.clone(), permission_id, recorded);

    let session_id = params.session_id.clone();
    let asked_id = params.permission_id.clone();
    state.publish(Event::PermissionRequested(params));
    if subagent {
        crate::subagent_sessions::show_permission(&state, &session_id, &acp_session_id, &asked_id);
    }
    // A cancel sent while the call was queued swept before the ask was held.
    let scope = state.permissions.scope_of(&asked_id);
    let missed_cancel = scope == Some(AskScope::Turn)
        && !cancelled_on_arrival
        && cancel_sent(&state, &session_id).await;
    if missed_cancel || outlived_its_turn(&state, &session_id, scope).await {
        state.permissions.withdraw(&asked_id, |resolved| {
            state.publish(Event::PermissionResolved(resolved));
        });
    }
    // The row moved to `Blocked`, which a client watching only the session list learns only here.
    publish_session_changed(&state, &session_id).await;

    // The registry drops the sender of a request withdrawn rather than answered.
    let outcome = answer
        .await
        .unwrap_or_else(|_| uniji_server::permission::cancelled());
    note_ask_settled(&state, &session_id).await;
    // A withdrawal is recorded too: an entry left pending would read as still waiting.
    if let Some(recorded) = lease.settle() {
        update_entry(
            &state,
            &session_id,
            &recorded.transcript,
            recorded.entry_id,
            entry::EntryBody::Permission(decided(recorded.pending, outcome)),
        )
        .await;
    }
}

/// Stores the media the request's call carries, as an update's is before it is folded.
async fn link_call_media(
    state: &SharedState,
    mut request: RequestPermissionRequest,
) -> RequestPermissionRequest {
    let notification = v1::SessionNotification::new(
        request.session_id.clone(),
        v1::SessionUpdate::ToolCallUpdate(request.tool_call.clone()),
    );
    let linked = crate::media::link_agent_media(notification, &state.sessions_dir).await;
    if let v1::SessionUpdate::ToolCallUpdate(call) = linked.update {
        request.tool_call = call;
    }
    request
}

/// Applies the subject's call behind the updates the session has queued, or at once when
/// nothing reads that queue.
async fn apply_in_order(state: &Arc<SharedState>, session_id: &str, call: &v2::ToolCallUpdate) {
    let queued = state
        .sessions
        .lock()
        .await
        .get(session_id)
        .and_then(|entry| entry.turn.as_ref())
        .and_then(|turn| turn.queue_call(call.clone()));
    if let Some(applied) = queued
        && applied.await.is_ok()
    {
        return;
    }
    if let Some(transcript) = transcript_of(state, session_id).await {
        let sink = DaemonSink {
            session_id,
            transcript: &transcript,
            state,
        };
        apply_call(&sink, call, &mut TurnState::default()).await;
    }
}

fn permission_delivery(
    open: OpenRequest<RequestPermissionResponse>,
) -> impl Fn(&v2::RequestPermissionOutcome) -> Result<(), AgentGone> + Send + 'static {
    move |outcome| {
        let outcome = match outcome {
            v2::RequestPermissionOutcome::Selected(selected) => {
                RequestPermissionOutcome::Selected(SelectedPermissionOutcome::new(
                    AcpPermissionOptionId::new(selected.option_id.to_string()),
                ))
            }
            _ => RequestPermissionOutcome::Cancelled,
        };
        open.answer(Ok(RequestPermissionResponse::new(outcome)))
    }
}

/// An ACP v1 request in v2's shape: its tool call becomes the `tool_call`
/// subject, and its options pass through with their kinds, known or not.
fn requested_permission(
    request: &RequestPermissionRequest,
    dir: Option<&Path>,
) -> RequestedPermission {
    let call = &request.tool_call;
    RequestedPermission {
        title: call.fields.title.clone().unwrap_or_default(),
        description: None,
        subject: Some(uniji_server::permission::subject(call.clone(), dir)),
        options: request
            .options
            .iter()
            .filter_map(|option| lift_v1(option).ok())
            .collect(),
        meta: request.meta.clone(),
    }
}

fn pending_permission(params: &PermissionRequestedNotification) -> entry::PermissionBody {
    entry::PermissionBody {
        permission_id: params.permission_id.clone(),
        title: params.title.clone(),
        description: params.description.clone(),
        subject: params.subject.clone(),
        options: params.options.clone(),
        outcome: None,
        requested_at: now_ms(),
        decided_at: None,
        meta: params.meta.clone(),
    }
}

fn decided(
    pending: entry::PermissionBody,
    outcome: v2::RequestPermissionOutcome,
) -> entry::PermissionBody {
    entry::PermissionBody {
        outcome: Some(outcome),
        decided_at: Some(now_ms()),
        ..pending
    }
}

/// Only the agent knows which work an ask belongs to, so one raised while no turn
/// runs is taken as background work's (ACP prompt-lifecycle § Cancellation).
async fn ask_scope(state: &SharedState, session_id: &str) -> AskScope {
    let sessions = state.sessions.lock().await;
    AskScope::arriving(
        sessions
            .get(session_id)
            .and_then(|entry| entry.turn.as_ref())
            .is_some_and(TurnControl::is_running),
    )
}

async fn cancel_sent(state: &SharedState, session_id: &str) -> bool {
    state
        .sessions
        .lock()
        .await
        .get(session_id)
        .and_then(|entry| entry.turn.as_ref())
        .is_some_and(TurnControl::cancel_sent)
}

/// A turn that ended while its ask was being registered swept before the ask was held,
/// so the ask goes as that sweep would have taken it (docs/protocol/cancellation.md).
/// Read once the request is announced, so its resolution follows it.
async fn outlived_its_turn(state: &SharedState, session_id: &str, scope: Option<AskScope>) -> bool {
    scope == Some(AskScope::Turn) && ask_scope(state, session_id).await == AskScope::Background
}

async fn transcript_of(state: &SharedState, session_id: &str) -> Option<Arc<Transcript>> {
    let sessions = state.sessions.lock().await;
    Some(sessions.get(session_id)?.transcript.clone())
}

/// Registers a request and records its pending entry. One an adapter host re-sent after a
/// restart takes back the entry it was first recorded as, rather than appearing twice, and
/// that entry's id.
///
/// Nothing is recorded without a transcript, as [`daemon_session_id`]'s fallback case: an
/// entry minted here would not be the one the session later gets.
async fn raise_permission(
    state: &Arc<SharedState>,
    session_id: SessionId,
    held_as: impl Into<AskHold>,
    requested: RequestedPermission,
    deliver: impl Fn(&v2::RequestPermissionOutcome) -> Result<(), AgentGone> + Send + 'static,
) -> (
    PermissionRequestedNotification,
    oneshot::Receiver<v2::RequestPermissionOutcome>,
    Option<RecordedPermission>,
) {
    let transcript = transcript_of(state, &session_id).await;
    // Held across the registration, so two requests alike cannot take back one entry.
    let held = match &transcript {
        Some(transcript) => Some(transcript.lock().await),
        None => None,
    };
    let live: Vec<_> = state
        .permissions
        .pending_for(&session_id)
        .into_iter()
        .map(|asked| asked.permission_id)
        .collect();
    let earlier = held
        .iter()
        .flat_map(|held| held.iter().rev())
        .find_map(|entry| match &entry.body {
            entry::EntryBody::Permission(earlier)
                if earlier.title == requested.title
                    && earlier.subject == requested.subject
                    && earlier.options == requested.options
                    && earlier.decided_at.is_none()
                    && !live.contains(&earlier.permission_id) =>
            {
                Some((entry.id, earlier.permission_id.clone()))
            }
            _ => None,
        });
    let (earlier_entry, earlier_id) = earlier.unzip();
    let (params, answer) = state
        .permissions
        .register(earlier_id, session_id, requested, held_as, deliver);
    drop(held);
    let Some(transcript) = transcript else {
        return (params, answer, None);
    };
    let pending = pending_permission(&params);
    let entry_id = record_ask(
        state,
        &params.session_id,
        &transcript,
        earlier_entry,
        entry::EntryBody::Permission(pending.clone()),
    )
    .await;
    let recorded = RecordedPermission {
        session_id: params.session_id.clone(),
        transcript,
        entry_id,
        pending,
    };
    (params, answer, Some(recorded))
}

async fn record_ask(
    state: &Arc<SharedState>,
    session_id: &str,
    transcript: &Arc<Transcript>,
    earlier: Option<EntryId>,
    body: entry::EntryBody,
) -> EntryId {
    match earlier {
        Some(entry_id) => {
            crate::transcript::update_entry(state, session_id, transcript, entry_id, body).await;
            entry_id
        }
        None => record_entry(state, session_id, transcript, move |_| body).await,
    }
}

/// `elicitation/create` with the order its form asks in, which ACP v1's schema
/// type does not keep.
#[derive(Debug, Clone)]
struct OrderedForm {
    request: CreateElicitationRequest,
    order: Vec<String>,
}

impl agent_client_protocol::JsonRpcMessage for OrderedForm {
    fn matches_method(method: &str) -> bool {
        CreateElicitationRequest::matches_method(method)
    }

    fn method(&self) -> &str {
        self.request.method()
    }

    fn to_untyped_message(
        &self,
    ) -> Result<agent_client_protocol::UntypedMessage, agent_client_protocol::Error> {
        self.request.to_untyped_message()
    }

    fn parse_message(
        method: &str,
        params: &serde_json::Value,
    ) -> Result<Self, agent_client_protocol::Error> {
        let order = params
            .pointer("/requestedSchema/properties")
            .and_then(serde_json::Value::as_object)
            .map(|properties| properties.keys().cloned().collect())
            .unwrap_or_default();
        Ok(Self {
            request: CreateElicitationRequest::parse_message(method, params)?,
            order,
        })
    }
}

impl agent_client_protocol::JsonRpcRequest for OrderedForm {
    type Response = CreateElicitationResponse;
}

async fn raisable_form(
    state: &SharedState,
    adapter: &str,
    generation: u64,
    OrderedForm { request, order }: OrderedForm,
) -> Result<Asked, Unraisable> {
    let form = uniji_server::elicitation::form_mode(&request.mode)?;
    let ElicitationScope::Session(scope) = &form.scope else {
        return Err(Unraisable::RequestScope);
    };
    let mut requested_schema = lift_v1(&form.requested_schema)
        .map_err(|error| Unraisable::Form(format!("not readable as ACP v2: {error}")))?;
    mark_order(&mut requested_schema, order.iter().map(String::as_str));
    let requested_schema = normalize(requested_schema)
        .map_err(|Unrepresentable(field)| Unraisable::Form(format!("property `{field}`")))?;
    let (session_id, _) =
        daemon_session_id(state, adapter, generation, &scope.session_id.to_string()).await;
    Ok(Asked {
        session_id,
        tool_call_id: scope.tool_call_id.as_ref().map(ToString::to_string),
        message: request.message.clone(),
        requested_schema,
        deadline_at: deadline_from_meta(request.meta.as_ref(), now_ms()),
        meta: request.meta.clone(),
    })
}

fn form_delivery(
    open: OpenRequest<CreateElicitationResponse>,
) -> impl Fn(&uniji_protocol::elicitation::CreateElicitationResponse) -> Result<(), AgentGone>
+ Send
+ 'static {
    move |response| {
        let response = lift_v1(response).map_err(|error| {
            tracing::warn!(%error, "an answer ACP v1 cannot say");
            AgentGone
        })?;
        open.answer(Ok(response))
    }
}

async fn await_elicitation(
    state: Arc<SharedState>,
    adapter: String,
    generation: u64,
    request: OrderedForm,
    responder: Responder<CreateElicitationResponse>,
) {
    let cancellation = responder.cancellation();
    let open = OpenRequest::of(responder);
    let asked = match raisable_form(&state, &adapter, generation, request).await {
        Ok(asked) => asked,
        Err(unraisable) => {
            tracing::warn!(%adapter, reason = unraisable.reason(), "elicitation refused");
            let _ = open.answer(Err(unraisable.refusal()));
            return;
        }
    };

    let (params, answer, recorded) =
        raise_elicitation(&state, asked, form_delivery(open.clone())).await;
    let elicitation_id = params.elicitation_id.clone();
    tracing::info!(
        %adapter,
        %elicitation_id,
        session_id = %params.session_id,
        "holding a turn open for a client to answer an elicitation",
    );

    // Declared after `answer` so a dropped future withdraws before the receiver goes away, and
    // settles the entry on drop, as in `await_permission`.
    let lease = ElicitationLease::new(state.clone(), elicitation_id, recorded);

    let session_id = params.session_id.clone();
    let asked_id = params.elicitation_id.0.to_string();
    state.publish(Event::ElicitationRequested(params));
    if outlived_its_turn(&state, &session_id, state.elicitations.scope_of(&asked_id)).await {
        state.elicitations.withdraw(&asked_id, |resolved| {
            state.publish(Event::ElicitationResolved(resolved));
        });
    }
    publish_session_changed(&state, &session_id).await;

    tokio::select! {
        biased;
        _ = answer => {}
        () = cancellation.cancelled() => {
            let _ = open.answer(Err(agent_client_protocol::Error::request_cancelled()));
        }
    }
    note_ask_settled(&state, &session_id).await;
    drop(lease);
}

/// Whether two forms ask the same, whatever the order.
fn alike(earlier: &ElicitationSchema, asked: &ElicitationSchema) -> bool {
    let [earlier, asked] = [earlier, asked].map(|form| {
        let mut form = form.clone();
        unmark_order(&mut form);
        form
    });
    earlier == asked
}

/// [`raise_permission`] for an elicitation.
async fn raise_elicitation(
    state: &Arc<SharedState>,
    mut asked: Asked,
    deliver: impl Fn(&uniji_protocol::elicitation::CreateElicitationResponse) -> Result<(), AgentGone>
    + Send
    + 'static,
) -> (
    ElicitationRequestedNotification,
    oneshot::Receiver<()>,
    Option<RecordedElicitation>,
) {
    let scope = ask_scope(state, &asked.session_id).await;
    let transcript = transcript_of(state, &asked.session_id).await;
    // Held across the registration, so two elicitations alike cannot take back one entry.
    let held = match &transcript {
        Some(transcript) => Some(transcript.lock().await),
        None => None,
    };
    let live: Vec<_> = state
        .elicitations
        .pending_for(&asked.session_id)
        .into_iter()
        .map(|pending| pending.elicitation_id)
        .collect();
    let earlier = held
        .iter()
        .flat_map(|held| held.iter().rev())
        .find_map(|entry| match &entry.body {
            entry::EntryBody::Elicitation(earlier)
                if earlier.tool_call_id == asked.tool_call_id
                    && earlier.message == asked.message
                    && alike(&earlier.requested_schema, &asked.requested_schema)
                    && earlier.decided_at.is_none()
                    && !live.contains(&earlier.elicitation_id) =>
            {
                Some((entry.id, earlier.clone()))
            }
            _ => None,
        });
    let (earlier_entry, earlier_id) = match earlier {
        Some((entry, earlier)) => {
            asked.requested_schema = earlier.requested_schema;
            (Some(entry), Some(earlier.elicitation_id))
        }
        None => (None, None),
    };
    let (params, answer) = state
        .elicitations
        .register(earlier_id, asked, scope, deliver);
    drop(held);
    let Some(transcript) = transcript else {
        return (params, answer, None);
    };
    let pending = ElicitationBody {
        elicitation_id: params.elicitation_id.clone(),
        tool_call_id: params.tool_call_id.clone(),
        message: params.message.clone(),
        requested_schema: params.requested_schema.clone(),
        response: None,
        requested_at: now_ms(),
        decided_at: None,
        meta: params.meta.clone(),
        mode: params.mode,
    };
    let entry_id = record_ask(
        state,
        &params.session_id,
        &transcript,
        earlier_entry,
        entry::EntryBody::Elicitation(pending.clone()),
    )
    .await;
    let recorded = RecordedElicitation {
        session_id: params.session_id.clone(),
        transcript,
        entry_id,
        pending,
    };
    (params, answer, Some(recorded))
}

/// The daemon's id for the session an ACP request names.
///
/// Read from the session list, since a rebound ACP session keeps its old daemon id. A sub-agent's
/// child session asks on its root's, and says so with `true`. The minted form is the fallback, for
/// a request arriving before the list has the session.
async fn daemon_session_id(
    state: &SharedState,
    adapter: &str,
    generation: u64,
    acp_session_id: &str,
) -> (SessionId, bool) {
    let sessions = state.sessions.lock().await;
    let on_adapter = || {
        sessions
            .iter()
            .filter(|(_, entry)| entry.adapter == adapter && entry.generation == generation)
    };
    on_adapter()
        .find(|(_, entry)| entry.acp_session_id.as_deref() == Some(acp_session_id))
        .map(|(id, _)| (id.clone(), false))
        .or_else(|| {
            on_adapter()
                .find(|(_, entry)| entry.routes_child(acp_session_id))
                .map(|(id, _)| (id.clone(), true))
        })
        .unwrap_or_else(|| {
            let id = format!(
                "{adapter}{ADAPTER_ID_SEPARATOR}{generation}{ADAPTER_ID_SEPARATOR}{acp_session_id}"
            );
            (id, false)
        })
}

/// What the daemon tells an adapter it can handle.
///
/// The boolean config option, and it has to be said out loud: ACP makes
/// `session.configOptions.boolean` an opt-in, so an agent talking to a client
/// that stays silent **must omit** its boolean options entirely. Declaring
/// support is therefore not a courtesy — without it, half the option
/// vocabulary the daemon carries would never arrive to be carried.
///
/// Compaction is declared too: without it claude-agent-acp reports a
/// compaction as a `think` tool call titled "Compact conversation" rather than
/// as ACP's `compaction_update`, which the daemon already folds.
///
/// Notices are declared too: without it claude-agent-acp writes each one into the
/// transcript as an agent message (`**Fast mode turned off:** …`), which also
/// feeds recaps and headlines, and codex-acp sends none.
///
/// Plans are declared too: with it claude-agent-acp sends an approved
/// `ExitPlanMode` and codex-acp every plan as a markdown `plan_update`, and
/// without it codex-acp's plan is message text. The wire carries markdown
/// plans before this says so.
///
/// Beyond that, only form elicitation. The daemon serves no filesystem, terminal or
/// URL-elicitation methods, and claiming a capability it does not implement
/// invites requests it would then have to refuse.
///
/// And claude-agent-acp's AIR capabilities, under `JetBrains` AIR's `_meta`:
/// `recommendedValue` names the model and level a `default` choice stands for,
/// and `backgroundSubagents` ends a turn at its result while its background
/// sub-agents still run. `nativeSubagentSessions` reports each sub-agent as a
/// child session and drops its Agent call, which `air_subagents` rebuilds.
/// `sessionFailure` sends a failure typed, and takes the raw detail off the
/// internal errors it replaces, so `air_failure` reads it in the same change.
///
/// `parameterizedModelPicker` asks Cursor for one row per model. Without it
/// the same agent sends a bracketed id per combination and rejects any other.
pub(crate) fn client_capabilities(command: Option<&str>) -> ClientCapabilities {
    let mut meta = uniji_server::air::declaration(command);
    meta.insert(
        "parameterizedModelPicker".to_string(),
        serde_json::json!(true),
    );
    ClientCapabilities::new()
        .session(
            ClientSessionCapabilities::new()
                .config_options(
                    SessionConfigOptionsCapabilities::new()
                        .boolean(BooleanConfigOptionCapabilities::new()),
                )
                .compaction(CompactionCapabilities::new())
                .notices(NoticeCapabilities::new()),
        )
        .plan(PlanCapabilities::new())
        .elicitation(ElicitationCapabilities::new().form(ElicitationFormCapabilities::new()))
        .meta(meta)
}

/// The sign-in Cursor's `initialize` offers. Cursor sends no `agentInfo`, so this
/// is what tells it apart under any adapter name.
pub(crate) const CURSOR_SIGN_IN: &str = "cursor_login";

/// `cursor/list_available_models`. The SDK only routes an extension whose
/// method starts with `_`, and Cursor's does not.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonRpcRequest)]
#[request(method = "cursor/list_available_models", response = ListedModelsReply)]
pub(crate) struct ListAvailableModels {}

/// The reply to [`ListAvailableModels`], kept whole.
#[derive(Debug, Clone, Serialize, Deserialize, JsonRpcResponse)]
#[serde(transparent)]
pub(crate) struct ListedModelsReply(pub serde_json::Value);

/// Models in a [`ListedModelsReply`]. `None` when the body has no `models` list.
pub(crate) fn listed_models(
    reply: &serde_json::Value,
) -> Option<Vec<uniji_server::model_config::ListedModel>> {
    let models = reply.get("models")?.as_array()?;
    let mut listed = Vec::with_capacity(models.len());
    for model in models {
        // Cursor names the model with `value`. `id` is the earlier reading.
        let id = ["value", "id"]
            .into_iter()
            .find_map(|key| model.get(key).and_then(serde_json::Value::as_str))
            .map(str::to_string)?;
        let parameters = match model.get("configOptions") {
            Some(serde_json::Value::Array(options)) => config::decode_as_sent(options)?,
            None => Vec::new(),
            Some(_) => return None,
        };
        listed.push(uniji_server::model_config::ListedModel { id, parameters });
    }
    Some(listed)
}

const CATALOGUE_DEADLINE: std::time::Duration = std::time::Duration::from_secs(10);

/// Cursor's models, or none for another agent or a reply past the deadline.
async fn catalogue_for(
    cx: &ConnectionTo<Agent>,
    offers: &Offers,
) -> Vec<uniji_server::model_config::ListedModel> {
    if !offers.catalogue {
        return Vec::new();
    }
    tokio::time::timeout(CATALOGUE_DEADLINE, cursor_catalogue(cx))
        .await
        .unwrap_or_else(|_| {
            tracing::info!("cursor/list_available_models is past its deadline");
            Vec::new()
        })
}

async fn cursor_catalogue(
    cx: &ConnectionTo<Agent>,
) -> Vec<uniji_server::model_config::ListedModel> {
    match cx
        .send_request(ListAvailableModels::default())
        .block_task()
        .await
    {
        Ok(ListedModelsReply(body)) => {
            if let Some(models) = listed_models(&body) {
                models
            } else {
                tracing::info!("cursor/list_available_models did not decode");
                Vec::new()
            }
        }
        Err(error) => {
            tracing::info!(%error, "cursor did not answer cursor/list_available_models");
            Vec::new()
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn spawn_session_task(
    origin: Origin,
    cwd: Option<std::path::PathBuf>,
    worktree: Option<crate::worktree::ManagedWorktree>,
    title: Option<String>,
    asked: BindAsk,
    reply: tokio::sync::oneshot::Sender<Result<SessionId, RpcError>>,
    cx: &ConnectionTo<Agent>,
    state: &Arc<SharedState>,
    adapter: &str,
    generation: u64,
    offers: Offers,
) {
    let held = state.adapters.hold(adapter, generation);
    let cx = cx.clone();
    let state = state.clone();
    let adapter = adapter.to_string();
    tokio::spawn(async move {
        let _held = held;
        let result = spawn_session(
            adapter, generation, cwd, worktree, origin, title, asked, cx, state, offers,
        )
        .await;
        let _ = reply.send(result.map_err(|err| refusal_of(&err)));
    });
}

/// What a client asked a new session's agent to be bound with.
struct BindAsk {
    system_prompt: Option<Box<SystemPrompt>>,
    setup: ClientSetup,
}

enum Origin {
    New {
        notify: bool,
        scripted: bool,
        unattended: bool,
        parent: Option<SessionId>,
        config: Vec<InitialSessionConfigOption>,
    },
    Fork {
        acp_session_id: String,
        cut: String,
        seed: Vec<TranscriptEntry>,
    },
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
async fn spawn_session(
    adapter: String,
    generation: u64,
    cwd: Option<std::path::PathBuf>,
    worktree: Option<crate::worktree::ManagedWorktree>,
    origin: Origin,
    title: Option<String>,
    asked: BindAsk,
    cx: ConnectionTo<Agent>,
    state: Arc<SharedState>,
    offers: Offers,
) -> Result<SessionId> {
    let BindAsk {
        system_prompt,
        setup,
    } = asked;
    check_system_prompt(system_prompt.as_deref(), offers.system_prompt.as_ref())?;
    let notify = !matches!(origin, Origin::New { notify: false, .. });
    let scripted = matches!(origin, Origin::New { scripted: true, .. });
    let unattended = matches!(
        origin,
        Origin::New {
            unattended: true,
            ..
        }
    );
    let parent = match &origin {
        Origin::New { parent, .. } => parent.clone(),
        Origin::Fork { .. } => None,
    };
    // Resolved here so the value that opened the session is the one persisted: `session/load`
    // must quote it back exactly. A client's choice is already validated by the caller.
    let cwd = match cwd {
        Some(cwd) => cwd,
        None => std::env::current_dir().context("resolving the working directory")?,
    };
    let (servers, pending_servers) = state.extensions.session_servers(offers.mcp_http);
    setup.check(offers.setup, &servers)?;
    let (session, declared, seed, started_with_config) = open_agent_session(
        &cx,
        &cwd,
        origin,
        setup.handed(servers),
        crate::system_prompt::for_agent(system_prompt.as_deref()),
        offers.verbs.options,
        state.session_meta.for_adapter(&adapter, unattended),
    )
    .await?;
    let acp_session_id = declared.session_id.clone();
    let mut config = SessionConfig::declared(&declared);
    config.remember_catalogue(catalogue_for(&cx, &offers).await);
    let config_handle = ConfigHandle::new(cx.clone().into_raw(), acp_session_id.clone());
    let steer_handle = offers
        .steering
        .then(|| SteerHandle::new(cx.clone().into_raw(), acp_session_id.clone()));
    // ACP ids are unique only within one connection, so adapter and generation namespace them.
    // Injective: an adapter name never holds the separator and the generation is digits.
    let session_id = format!(
        "{adapter}{ADAPTER_ID_SEPARATOR}{generation}{ADAPTER_ID_SEPARATOR}{}",
        declared.session_id
    );
    #[cfg(any(test, feature = "testing"))]
    state.fixture_bind.hold().await;
    pending_servers.bind(&session_id);
    let label_n = state.next_label.fetch_add(1, Ordering::SeqCst);
    let label = format!("Session {label_n}");
    let created_at = now_ms();

    let repo = uniji_server::repo::resolve(Some(&cwd)).await;
    if let Some(worktree) = &worktree {
        crate::worktree::name_lock(worktree, &session_id).await;
    }

    // Before the id reaches any client: the restore refuses a file whose first line is not the
    // header.
    let written = persist_header(
        &state,
        &SessionHeader {
            version: crate::stored::FORMAT_VERSION,
            session_id: session_id.clone(),
            label: label.clone(),
            label_n,
            adapter: adapter.clone(),
            generation,
            created_at,
            acp_session_id: Some(acp_session_id.clone()),
            cwd: Some(cwd.clone()),
            worktree: worktree.clone(),
            repo: repo.clone(),
            notify,
            scripted,
            unattended,
            parent: parent.clone(),
            subagent: false,
        },
    )
    .await;
    // A missing sessions dir is the test harness, which runs without persistence.
    if !written && state.sessions_dir.is_dir() {
        anyhow::bail!(
            "could not write the session's header under {}",
            state.sessions_dir.display()
        );
    }
    let (label, label_origin) = match title {
        Some(title) => {
            crate::transcript::record_rename(&state, &session_id, &title).await;
            (title, LabelOrigin::Renamed)
        }
        None => (label, LabelOrigin::Ordinal),
    };
    persist_entries(&state, &session_id, &seed).await;
    let transcript = Arc::new(Transcript::persisted(
        state
            .sessions_dir
            .join(crate::transcript::transcript_file_name(&session_id)),
        seed,
    ));
    // Before the driver starts, so an agent update arriving on the first turn
    // cannot be written ahead of the declaration it supersedes.
    if !config.options().is_empty() {
        persist_config(&state, &session_id, &config).await;
    }

    let driver = drive_turns(
        session_id.clone(),
        Box::new(session),
        transcript.clone(),
        state.clone(),
        DriverStart {
            acks: state.adapters.host_acks.get(&adapter, generation),
            inherited_turn: None,
        },
    );

    // Insert, summarise and publish under one lock, as `publish_session_changed` does, so a
    // summary cannot land under a later sequence number than one built after it.
    let summary = {
        let mut sessions = state.sessions.lock().await;
        let entry = sessions
            .entry(session_id.clone())
            .insert_entry(SessionEntry {
                last_prompt_at: None,
                label,
                label_origin,
                label_n,
                adapter: adapter.clone(),
                generation,
                created_at,
                acp_session_id: Some(acp_session_id),
                cwd: Some(cwd.clone()),
                repo: repo.clone(),
                worktree,
                source_worktree: None,
                errored: false,
                prompt_tx: Some(driver.prompt_tx),
                binding: Arc::new(Mutex::new(())),
                admission: Arc::default(),
                turn: Some(driver.turn),
                transcript,
                last_activity_at: None,
                // No turn has run yet — nothing to have failed.
                last_error: None,
                config,
                config_handle: Some(config_handle),
                steer_handle,
                prompt_capabilities: Some(offers.prompt_capabilities),
                forks: offers.verbs.fork,
                system_prompt,
                system_prompt_offer: offers.system_prompt,
                client_setup: setup,
                setup_offer: offers.setup,
                started_with_config,
                archived_at: None,
                usage: None,
                available_commands: Vec::new(),
                async_tasks: crate::air_tasks::AsyncTasks::default(),
                prompt_suggestions: crate::air_suggestions::Predicted::default(),
                message_hops: 0,
                unread_since: None,
                pending_context_lost: None,
                pending_worktree_recut: None,
                mark: uniji_protocol::session::SessionMark::Unmarked,
                archive_armed: false,
                needs_user: None,
                needs_user_after: None,
                notify,
                scripted,
                unattended,
                parent,
            });
        let summary = summary_of(&state, &session_id, entry.get()).await;
        state.publish(Event::SessionChanged(SessionChangedNotification {
            session: summary.clone(),
        }));
        summary
    };
    state.emit_lifecycle(Lifecycle::SessionCreated {
        session: Box::new(summary),
    });
    crate::adapter::fail_if_ended(&state, &adapter, generation).await;

    Ok(session_id)
}

/// Binds an ACP session to a daemon session that already exists — one restored
/// from disk, or one whose adapter died under it.
///
/// The daemon's session id, and so its transcript file, are reused. Where possible the agent's
/// session is resumed too, so the transcript shown is also the context the agent has.
async fn resume_session(
    generation: u64,
    cx: ConnectionTo<Agent>,
    state: Arc<SharedState>,
    target: ResumeTarget,
    rebind: Option<Rebind>,
    offers: Offers,
) -> Result<PromptTx> {
    let ResumeTarget {
        session_id,
        acp_session_id,
        cwd,
        worktree,
        transcript,
        inherited_turn,
        system_prompt,
        setup,
    } = target;
    check_system_prompt(system_prompt.as_deref(), offers.system_prompt.as_ref())?;
    if let Some(worktree) = &worktree {
        match restore_worktree(&state, &session_id, worktree).await? {
            Some(crate::worktree::Restored::Recut) => {
                if let Some(entry) = state.sessions.lock().await.get_mut(&session_id) {
                    entry.pending_worktree_recut = Some(worktree.branch.clone());
                }
            }
            Some(crate::worktree::Restored::Released) => {
                crate::worktree::mark_released(&state, &session_id).await;
            }
            _ => {}
        }
    }
    let handed = if rebind == Some(Rebind::Attach) {
        Handed::default()
    } else {
        let (servers, pending) = state.extensions.session_servers(offers.mcp_http);
        setup.check(offers.setup, &servers)?;
        pending.bind(&session_id);
        setup.handed(servers)
    };
    let meta = adapter_session_meta(&state, &session_id).await;
    let instructions = crate::system_prompt::for_agent(system_prompt.as_deref());
    let bound = load_or_fresh(
        &cx,
        &session_id,
        acp_session_id,
        cwd,
        rebind,
        handed,
        instructions,
        meta,
    )
    .await?;

    // Persisted before the session takes a turn, or the next restart resumes the refused id.
    if let Some(rebound) = &bound.rebound_to {
        persist_rebound(&state, &session_id, rebound, bound.context_lost.as_deref()).await;
    }
    install_bound(
        generation,
        &cx,
        &state,
        session_id,
        transcript,
        Bound {
            inherited_turn,
            system_prompt,
            setup,
            ..bound
        },
        offers,
    )
    .await
}

/// A recut branch is reported on the session's next turn. Only a tree an earlier
/// removal left half deleted fails the bind.
async fn restore_worktree(
    state: &SharedState,
    session_id: &str,
    worktree: &crate::worktree::ManagedWorktree,
) -> Result<Option<crate::worktree::Restored>> {
    let path = worktree.path.display();
    let scratch = crate::checkpoint::scratch_dir(&state.sessions_dir);
    let restored = crate::worktree::recreate(worktree, session_id, &scratch).await;
    match &restored {
        Ok(crate::worktree::Restored::Recreated) => {
            tracing::info!(%session_id, %path, branch = %worktree.branch, "recreated the session's missing worktree");
        }
        Ok(crate::worktree::Restored::Recut) => {
            tracing::warn!(%session_id, %path, branch = %worktree.branch, "the session's worktree and branch were both gone; recut the branch from the main checkout's HEAD");
        }
        Ok(_) => {}
        Err(error @ crate::worktree::CreateError::RemovalUnfinished(_)) => {
            return Err(anyhow!("{error}"));
        }
        Err(error) => {
            tracing::warn!(%session_id, %path, %error, "could not recreate the session's worktree");
        }
    }
    Ok(restored.ok())
}

/// Puts a bound ACP session behind an existing daemon session: the turn driver,
/// the handles and what the agent declared.
async fn install_bound(
    generation: u64,
    cx: &ConnectionTo<Agent>,
    state: &Arc<SharedState>,
    session_id: SessionId,
    transcript: Arc<Transcript>,
    bound: Bound,
    offers: Offers,
) -> Result<PromptTx> {
    let state = state.clone();
    let adapter = state
        .sessions
        .lock()
        .await
        .get(&session_id)
        .map(|entry| entry.adapter.clone());
    let catalogue = catalogue_for(cx, &offers).await;
    let start = DriverStart {
        acks: adapter
            .as_deref()
            .and_then(|adapter| state.adapters.host_acks.get(adapter, generation)),
        inherited_turn: bound.inherited_turn,
    };
    let driver = drive_turns(
        session_id.clone(),
        bound.channel,
        transcript,
        state.clone(),
        start,
    );
    let prompt_tx = driver.prompt_tx;

    let mut sessions = state.sessions.lock().await;
    let Some(entry) = sessions.get_mut(&session_id) else {
        return Err(anyhow!("session {session_id} vanished while resuming"));
    };
    entry.prompt_tx = Some(prompt_tx.clone());
    entry.turn = Some(driver.turn);
    if let Some(rebound) = bound.rebound_to {
        entry.acp_session_id = Some(rebound);
    }
    if bound.context_lost.is_some() {
        entry.pending_context_lost = bound.context_lost;
    }
    // Rebuilt even when the id did not change: the old handle holds the previous, possibly dead,
    // connection.
    if let Some(acp_session_id) = entry.acp_session_id.clone() {
        entry.config_handle = Some(ConfigHandle::new(
            cx.clone().into_raw(),
            acp_session_id.clone(),
        ));
        // Re-decided: this connection's adapter may be a different build that does not steer.
        entry.steer_handle = offers
            .steering
            .then(|| SteerHandle::new(cx.clone().into_raw(), acp_session_id));
    }
    entry.prompt_capabilities = Some(offers.prompt_capabilities);
    entry.forks = offers.verbs.fork;
    entry.system_prompt = bound.system_prompt;
    entry.system_prompt_offer = offers.system_prompt;
    entry.client_setup = bound.setup;
    entry.setup_offer = offers.setup;
    // Replaced only when the bind actually re-declared something; see
    // `Bound::config`.
    let kept = bound.config.is_some().then(|| entry.config.clone());
    if let Some(config) = bound.config {
        entry.config = config;
    }
    entry.config.remember_catalogue(catalogue);
    if kept.is_some() {
        persist_config(&state, &session_id, &entry.config).await;
    }
    // Without the refresh, this connection's cleanup would never mark the session errored.
    entry.generation = generation;
    entry.errored = false;
    drop(sessions);

    // A re-declaration is announced once, by a record of where the restore left it; options read
    // back from the file have no new record, and are announced live.
    if let Some(kept) = kept {
        restore_kept_choices(&state, &session_id, &kept).await;
        let sessions = state.sessions.lock().await;
        if let Some(entry) = sessions.get(&session_id) {
            record_config(&state, &session_id, &entry.config).await;
        }
    } else {
        let config_options = state
            .sessions
            .lock()
            .await
            .get(&session_id)
            .map(|entry| entry.config.presented())
            .unwrap_or_default();
        if !config_options.is_empty() {
            state.publish(Event::SessionConfigChanged(
                SessionConfigChangedNotification {
                    session_id: session_id.clone(),
                    config_options,
                },
            ));
        }
    }

    // The row moved from `Asleep`, which no other publish here carries.
    publish_session_changed(&state, &session_id).await;

    tracing::info!(%session_id, generation, "bound an ACP session to an existing Uniji session");
    if let Some(adapter) = adapter {
        crate::adapter::fail_if_ended(&state, &adapter, generation).await;
    }
    Ok(prompt_tx)
}

/// Sets back each value the session had chosen before this bind, which an agent
/// re-declaring it does not keep: claude-agent-acp loads at its settings' model.
async fn restore_kept_choices(state: &Arc<SharedState>, session_id: &str, kept: &SessionConfig) {
    let mut tried: Vec<String> = Vec::new();
    loop {
        let (handle, legacy, config_id, value) = {
            let sessions = state.sessions.lock().await;
            let Some(entry) = sessions.get(session_id) else {
                return;
            };
            let Some(handle) = entry.config_handle.clone() else {
                return;
            };
            let Some((config_id, value)) = entry
                .config
                .kept_choices(kept)
                .into_iter()
                .find(|(config_id, _)| !tried.contains(config_id))
            else {
                return;
            };
            (
                handle,
                entry.config.is_legacy_mode(&config_id),
                config_id,
                value,
            )
        };
        tried.push(config_id.clone());

        let restored = if legacy {
            let Some(mode_id) = config::mode_id(&value) else {
                continue;
            };
            handle.set_mode(mode_id.to_string()).await.map(|()| None)
        } else {
            handle
                .set_config_option(config_id.clone(), config::acp_value(&value))
                .await
                .map(Some)
        };
        let declared = match restored {
            Ok(declared) => declared,
            Err(error) => {
                tracing::info!(%session_id, %config_id, ?error, "a kept choice was not restored");
                continue;
            }
        };
        let mut sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get_mut(session_id) else {
            return;
        };
        match (declared, config::mode_id(&value)) {
            (Some(declared), _) => {
                let restated = entry.config.restated(&declared);
                entry.config.replace(restated);
            }
            (None, Some(mode_id)) => entry.config.set_current_mode(mode_id),
            (None, None) => {}
        }
        persist_config(state, session_id, &entry.config).await;
    }
}

/// What a rewind rebinds: the daemon session, the ACP session it forks and where,
/// and the first entry it drops.
struct RewoundTarget {
    session_id: SessionId,
    acp_session_id: String,
    cwd: std::path::PathBuf,
    cut: Option<String>,
    from: uniji_protocol::entry::EntryId,
    files: Option<crate::checkpoint::Restore>,
}

fn spawn_rebind_rewound(
    command: DaemonCommand,
    cx: &ConnectionTo<Agent>,
    state: &Arc<SharedState>,
    adapter: &str,
    generation: u64,
    offers: Offers,
) {
    let DaemonCommand::RebindRewound {
        session_id,
        acp_session_id,
        cwd,
        cut,
        from,
        files,
        reply,
    } = command
    else {
        return;
    };
    let target = RewoundTarget {
        session_id,
        acp_session_id,
        cwd,
        cut,
        from,
        files,
    };
    if !offers.verbs.fork {
        let _ = reply.send(Err(uniji_protocol::session::rewind_unsupported(
            &target.session_id,
            &uniji_protocol::session::RewindMode::Conversation,
        )));
        return;
    }
    let held = state.adapters.hold(adapter, generation);
    let cx = cx.clone();
    let state = state.clone();
    tokio::spawn(async move {
        let _held = held;
        let _ = reply.send(rebind_rewound(generation, cx, state, target, offers).await);
    });
}

/// The fork is opened before anything is dropped, so an adapter refusing it
/// leaves the transcript whole.
async fn rebind_rewound(
    generation: u64,
    cx: ConnectionTo<Agent>,
    state: Arc<SharedState>,
    target: RewoundTarget,
    offers: Offers,
) -> Result<(), RpcError> {
    let RewoundTarget {
        session_id,
        acp_session_id,
        cwd,
        cut,
        from,
        files,
    } = target;
    let servers = state
        .extensions
        .bound_session_servers(&session_id, offers.mcp_http);
    let (system_prompt, setup) = state
        .sessions
        .lock()
        .await
        .get(&session_id)
        .map(|entry| (entry.system_prompt.clone(), entry.client_setup.clone()))
        .unwrap_or_default();
    let instructions = crate::system_prompt::for_agent(system_prompt.as_deref());
    let handed = setup.handed(servers);
    let opened = if let Some(cut) = cut {
        fork_session(&cx, &cwd, acp_session_id, cut, handed, instructions).await
    } else {
        let meta = adapter_session_meta(&state, &session_id).await;
        create_session(&cx, &cwd, handed, Vec::new(), instructions, meta).await
    };
    let (session, declared) = opened.map_err(|error| refusal_of(&error.into()))?;
    if let Some(files) = files
        && let Err(error) = files.apply().await
    {
        drop(session);
        if offers.verbs.close {
            let closed = cx
                .send_request(CloseSessionRequest::new(declared.session_id.clone()))
                .block_task()
                .await;
            if let Err(err) = closed {
                tracing::warn!(acp_session_id = %declared.session_id, %err, "the agent refused session/close");
            }
        }
        return Err(RpcError::internal_error(format!(
            "restoring the files: {error}"
        )));
    }
    let transcript = state
        .sessions
        .lock()
        .await
        .get(&session_id)
        .map(|entry| entry.transcript.clone())
        .ok_or_else(|| RpcError::unknown_session(&session_id))?;
    {
        let mut entries = transcript.lock().await;
        if let Some(at) = entries.iter().position(|entry| entry.id == from) {
            entries.truncate(at);
        }
    }
    persist_rewound(&state, &session_id, &declared.session_id, from).await;
    let bound = Bound {
        channel: Box::new(session),
        inherited_turn: None,
        config: Some(SessionConfig::declared(&declared)),
        rebound_to: Some(declared.session_id),
        context_lost: None,
        system_prompt,
        setup,
    };
    install_bound(
        generation, &cx, &state, session_id, transcript, bound, offers,
    )
    .await
    .map(drop)
    .map_err(|error| refusal_of(&error))
}

/// The daemon session a resume is binding, and everything persisted about it that
/// the bind needs. Grouped because they always travel together — they are one
/// record read out of the session list, not five independent parameters.
struct ResumeTarget {
    session_id: SessionId,
    acp_session_id: Option<String>,
    cwd: Option<std::path::PathBuf>,
    worktree: Option<crate::worktree::ManagedWorktree>,
    transcript: Arc<Transcript>,
    inherited_turn: Option<InheritedTurn>,
    system_prompt: Option<Box<SystemPrompt>>,
    setup: ClientSetup,
}

/// What a resume ended up bound to.
struct Bound {
    channel: Box<dyn SessionChannel>,
    /// A turn the previous daemon left running on the adapter host.
    inherited_turn: Option<InheritedTurn>,
    /// The ACP session now backing this daemon session, when it is **not** the
    /// one that was asked for — i.e. a fresh session was started instead.
    /// `None` when the agent's own session was resumed, since nothing changed.
    rebound_to: Option<String>,
    /// What the newly-bound agent declares it can be configured with.
    ///
    /// A restored session reaches this point holding the set persisted before
    /// the restart, which is what its clients were last shown and may be stale;
    /// this replaces it with what the agent says now. `None` when a
    /// `session/load` reply declared nothing, in which case the session keeps
    /// what it had rather than claiming the agent declared nothing.
    config: Option<SessionConfig>,
    /// Why the agent refused to resume its own session, when it did: the fresh
    /// session behind this one remembers none of the transcript.
    context_lost: Option<String>,
    /// What the bind sent the agent, which the session keeps.
    system_prompt: Option<Box<SystemPrompt>>,
    /// The client's servers and roots the bind sent, which the session keeps.
    setup: ClientSetup,
}

/// Resumes the agent's own session, or starts a fresh one when it cannot.
///
/// Every fallback is deliberate and none of them fails the prompt — a resume
/// that cannot recover the agent's context is worth strictly less than one that
/// can, but it is still worth much more than an error:
///
/// - the adapter advertises neither `loadSession` nor `session/resume`;
/// - no ACP session id was persisted (a transcript predating the field);
/// - the rebind itself was refused — the usual case being an agent that has
///   since forgotten a session it once had.
#[allow(clippy::too_many_arguments)]
async fn load_or_fresh(
    cx: &ConnectionTo<Agent>,
    session_id: &str,
    acp_session_id: Option<String>,
    cwd: Option<std::path::PathBuf>,
    rebind: Option<Rebind>,
    handed: Handed,
    system_prompt: Option<v1::SystemPrompt>,
    meta: Option<serde_json::Map<String, serde_json::Value>>,
) -> Result<Bound> {
    // The load must quote back the directory the session was created in, and the fallback below
    // must start there too, or every later restart loads its id from the wrong directory.
    let cwd = match cwd {
        Some(cwd) => cwd,
        None => std::env::current_dir().context("resolving the working directory")?,
    };

    let mut context_lost = None;
    if let Some(rebind) = rebind
        && let Some(acp_session_id) = acp_session_id
    {
        let raw = cx.clone().into_raw();
        let bound = match rebind {
            Rebind::Load => {
                AttachedSession::load(
                    raw,
                    acp_session_id.clone(),
                    cwd.clone(),
                    handed.clone(),
                    system_prompt.clone(),
                )
                .await
            }
            Rebind::Resume => {
                AttachedSession::resume(
                    raw,
                    acp_session_id.clone(),
                    cwd.clone(),
                    handed.clone(),
                    system_prompt.clone(),
                )
                .await
            }
            Rebind::Attach => {
                AttachedSession::attach(raw, acp_session_id.clone()).map(|session| (session, None))
            }
        };
        match bound {
            Ok((loaded, config)) => {
                tracing::info!(%session_id, %acp_session_id, "resumed the agent's own session");
                return Ok(Bound {
                    channel: Box::new(loaded),
                    inherited_turn: None,
                    rebound_to: None,
                    config,
                    context_lost: None,
                    system_prompt: None,
                    setup: ClientSetup::default(),
                });
            }
            Err(err) => {
                tracing::warn!(
                    %session_id,
                    %acp_session_id,
                    %err,
                    verb = rebind.method(),
                    "rebind refused; falling back to a fresh agent session"
                );
                context_lost = Some(err.to_string());
            }
        }
    }

    let (session, declared) =
        create_session(cx, &cwd, handed, Vec::new(), system_prompt, meta).await?;
    let config = SessionConfig::declared(&declared);
    Ok(Bound {
        channel: Box::new(session),
        inherited_turn: None,
        rebound_to: Some(declared.session_id),
        config: Some(config),
        context_lost,
        system_prompt: None,
        setup: ClientSetup::default(),
    })
}

/// The refusal for a failed agent request: the agent's `AUTH_REQUIRED` keeps its code, an
/// error the agent answered is a backend failure, and one no agent answered is unreachable.
fn refusal_of(error: &anyhow::Error) -> RpcError {
    if let Some(refused) = error.downcast_ref::<RpcError>() {
        return refused.clone();
    }
    let message = error.to_string();
    match error.downcast_ref::<agent_client_protocol::Error>() {
        Some(agent) if agent.code == agent_client_protocol::ErrorCode::AUTH_REQUIRED => {
            RpcError::new(
                uniji_protocol::error_code::AUTH_REQUIRED,
                agent.message.clone(),
            )
        }
        Some(agent) if !crate::ipc::no_agent_answered(agent) => {
            RpcError::agent_failed(message, Some(&agent.message))
        }
        _ => RpcError::unreachable(message),
    }
}

/// A bind's refusal: the daemon's own as it is, anything else the agent's failure.
fn bind_refusal(error: &anyhow::Error) -> RpcError {
    if let Some(refused) = error.downcast_ref::<RpcError>() {
        return refused.clone();
    }
    let message = error.to_string();
    RpcError::agent_failed(message.clone(), Some(&message))
}

async fn adapter_session_meta(
    state: &SharedState,
    session_id: &str,
) -> Option<serde_json::Map<String, serde_json::Value>> {
    let sessions = state.sessions.lock().await;
    let entry = sessions.get(session_id)?;
    state
        .session_meta
        .for_adapter(&entry.adapter, entry.unattended)
}

/// Creates an ACP session and attaches to it, keeping the whole declaration.
///
/// The daemon's own `session/new` rather than the SDK's `start_session`: the SDK
/// keeps only the session id, the modes and `_meta` off the reply, so a session
/// created its way has already lost the `config_options` the agent declared.
/// The request on the wire is ACP's own — see [`crate::config`].
async fn create_session(
    cx: &ConnectionTo<Agent>,
    cwd: &std::path::Path,
    handed: Handed,
    initial: Vec<v1::InitialSessionConfigOption>,
    system_prompt: Option<v1::SystemPrompt>,
    meta: Option<serde_json::Map<String, serde_json::Value>>,
) -> Result<(AttachedSession, DeclaredSession), agent_client_protocol::Error> {
    let request = NewSessionAsDeclared::new(cwd, handed)
        .starting_with(initial)
        .instructed(system_prompt);
    let declared = match meta {
        None => cx.send_request(request).block_task().await?,
        Some(meta) => {
            let mut with_meta = request.clone();
            with_meta.inner.meta = Some(meta);
            match cx.send_request(with_meta).block_task().await {
                Ok(declared) => declared,
                Err(error) => {
                    tracing::warn!(
                        %error,
                        "the agent refused session/new with the configured session_meta; \
                         starting the session without it"
                    );
                    cx.send_request(request).block_task().await?
                }
            }
        }
    };
    // After the reply, which carries the id the handler filters on; the SDK's own
    // `attach_session` has the same ordering.
    let session = AttachedSession::attach(cx.clone().into_raw(), declared.session_id.clone())?;
    Ok((session, declared))
}

/// What `cwd` would start a session with, or `None` when the agent answers
/// nothing or refuses.
async fn fetch_session_options(
    cx: &ConnectionTo<Agent>,
    cwd: &std::path::Path,
    roots: Vec<std::path::PathBuf>,
) -> Option<Vec<SessionConfigOption>> {
    match cx
        .send_request(SessionOptionsAsDeclared::new(cwd, roots))
        .block_task()
        .await
    {
        Ok(declared) => Some(declared.options()).filter(|options| !options.is_empty()),
        Err(error) => {
            tracing::info!(%error, "the agent did not answer session/options");
            None
        }
    }
}

/// The fourth element is whether the starting values went out on `session/new`.
async fn open_agent_session(
    cx: &ConnectionTo<Agent>,
    cwd: &std::path::Path,
    origin: Origin,
    handed: Handed,
    system_prompt: Option<v1::SystemPrompt>,
    offers_options: bool,
    meta: Option<serde_json::Map<String, serde_json::Value>>,
) -> Result<
    (AttachedSession, DeclaredSession, Vec<TranscriptEntry>, bool),
    agent_client_protocol::Error,
> {
    match origin {
        Origin::New { config, .. } => {
            let initial = if offers_options && !config.is_empty() {
                match fetch_session_options(cx, cwd, handed.roots.clone()).await {
                    Some(declared) => config::initial_options(&declared, &config),
                    None => Vec::new(),
                }
            } else {
                Vec::new()
            };
            let sent = !initial.is_empty();
            let (session, declared) =
                create_session(cx, cwd, handed, initial, system_prompt, meta).await?;
            Ok((session, declared, Vec::new(), sent))
        }
        Origin::Fork {
            acp_session_id,
            cut,
            seed,
        } => {
            let (session, declared) =
                fork_session(cx, cwd, acp_session_id, cut, handed, system_prompt).await?;
            Ok((session, declared, seed, false))
        }
    }
}

async fn fork_session(
    cx: &ConnectionTo<Agent>,
    cwd: &std::path::Path,
    acp_session_id: String,
    cut: String,
    handed: Handed,
    system_prompt: Option<v1::SystemPrompt>,
) -> Result<(AttachedSession, DeclaredSession), agent_client_protocol::Error> {
    let mut request =
        ForkSessionAsDeclared::new(acp_session_id, cwd, handed).instructed(system_prompt);
    request.inner.meta = Some(crate::fork::air_cut_meta(&cut));
    let declared = cx.send_request(request).block_task().await?;
    let session = AttachedSession::attach(cx.clone().into_raw(), declared.session_id.clone())?;
    Ok((session, declared))
}

/// What the session list keeps for one bound session: where prompts go in, and how the
/// turn they start is stopped.
struct Driver {
    prompt_tx: PromptTx,
    turn: TurnControl,
}

/// Spawns the task that runs one turn per prompt, and hands back the channel
/// that feeds it.
fn drive_turns(
    session_id: SessionId,
    mut session: Box<dyn SessionChannel>,
    transcript: Arc<Transcript>,
    state: Arc<SharedState>,
    start: DriverStart,
) -> Driver {
    let (prompt_tx, prompts) = mpsc::unbounded_channel::<HandedPrompt>();
    let (steer_tx, steers) = mpsc::unbounded_channel::<HandedPrompt>();
    let mut inbox = Inbox::new(prompts, steers);
    // Taken before the session moves into the task, after which nothing outside can reach it.
    let cancel = session.cancel_handle();
    let routes = session.subagent_routes();
    let turn = TurnControl::new(Arc::new(AtomicUsize::new(0)), cancel, steer_tx)
        .queueing_calls(session.call_queue())
        .routing_subagents(routes);
    let driving = turn.clone();

    let DriverStart {
        acks,
        inherited_turn: mut inherited,
    } = start;
    if let Some(acks) = &acks {
        session.ack_to(acks);
    }
    // Before the task first runs: a retiring host's drain puts a session with no turn to sleep.
    if inherited.is_some() {
        turn.agent_started_alone();
    }
    if inherited == Some(InheritedTurn::Cancelled) {
        turn.inherit_cancel();
    }
    tokio::spawn(async move {
        while let Some(prompt) = next_prompt(
            &session_id,
            &mut inbox,
            session.as_mut(),
            &transcript,
            &state,
            &driving,
            std::mem::take(&mut inherited),
        )
        .await
        {
            #[cfg(test)]
            state.stalls.hand_off.wait(&session_id).await;
            crate::needs_user_tool::clear(&state, &session_id).await;
            // A withdrawal took the reply and lowered the count already.
            let Some(reply) = driving.insert(&prompt.reply) else {
                continue;
            };
            // Held until the host has the prompt, so a restart never acks one no host holds.
            let delivering = state.shutdown.admitting();
            // Every sender gone means the session was closed or deleted:
            // the dropped `reply` answers the client -32800.
            if inbox.prompts.is_closed() || state.shutdown.is_draining() {
                drop(reply);
                driving.turn_ended();
                continue;
            }
            let id = record_handed(&state, &session_id, &transcript, &prompt).await;
            let message_id = minted_message_id(id);
            adopt_prompt_title(&session_id, &prompt, &state).await;
            // A client that hung up drops its receiver; the prompt still runs.
            let _ = reply.send(Ok(message_id.clone().into()));
            record_context_lost(&state, &session_id, &transcript).await;
            record_worktree_recut(&state, &session_id, &transcript).await;
            checkpoint_before(&state, &session_id, &message_id).await;
            let sink = DaemonSink {
                session_id: &session_id,
                transcript: &transcript,
                state: &state,
            };
            let outcome = run_turn(
                &sink,
                session.as_mut(),
                &prompt.prompt,
                &mut inbox.steers,
                &mut inbox.own_turns,
                &driving,
                delivering,
            )
            .await;
            inbox.turn_ended = true;
            // The adapter's exit already ended this turn on the wire and answered the queue -32800.
            // `docs/protocol/prompt-turn.md` § An agent that exits
            if outcome.is_err() && driving.ended_by_teardown() {
                break;
            }
            crate::turn_end::end(
                &state,
                &session_id,
                &transcript,
                &driving,
                outcome.into(),
                || {
                    session.handled();
                },
            )
            .await;
        }
    });

    Driver { prompt_tx, turn }
}

/// A failed checkpoint costs only a later `files` rewind to this prompt, which
/// is then refused, so the prompt is sent all the same.
async fn checkpoint_before(state: &SharedState, session_id: &str, message_id: &str) {
    let worktree = state
        .sessions
        .lock()
        .await
        .get(session_id)
        .and_then(|entry| {
            entry
                .worktree
                .as_ref()
                .map(|worktree| worktree.path.clone())
        });
    let Some(worktree) = worktree else {
        return;
    };
    if let Err(error) = crate::checkpoint::take(
        &worktree,
        &crate::checkpoint::scratch_dir(&state.sessions_dir),
        session_id,
        message_id,
    )
    .await
    {
        tracing::warn!(%session_id, %message_id, %error, "no checkpoint before this prompt");
    }
}

/// Records, once, that the agent could not resume its own session, so this turn starts
/// without the earlier conversation.
async fn record_context_lost(
    state: &Arc<SharedState>,
    session_id: &str,
    transcript: &Arc<Transcript>,
) {
    let pending = state
        .sessions
        .lock()
        .await
        .get_mut(session_id)
        .and_then(|entry| entry.pending_context_lost.take());
    let Some(refusal) = pending else {
        return;
    };
    record_entry(state, session_id, transcript, |_| {
        entry::EntryBody::Error(entry::ErrorBody {
            message: format!(
                "The agent could not resume its own session ({refusal}); it starts this turn without the earlier conversation."
            ),
            code: Some(entry::CONTEXT_LOST.to_string()),
            failure: None,
        })
    })
    .await;
}

/// Records, once, that the session's deleted worktree branch was recut from the main
/// checkout's `HEAD`.
async fn record_worktree_recut(
    state: &Arc<SharedState>,
    session_id: &str,
    transcript: &Arc<Transcript>,
) {
    let pending = state
        .sessions
        .lock()
        .await
        .get_mut(session_id)
        .and_then(|entry| entry.pending_worktree_recut.take());
    let Some(branch) = pending else {
        return;
    };
    record_entry(state, session_id, transcript, |_| {
        entry::EntryBody::Error(entry::ErrorBody {
            message: format!(
                "This session's worktree and its branch `{branch}` had been deleted; `{branch}` was recut from the main checkout's HEAD, so commits made on the old branch are not in it."
            ),
            code: Some(entry::WORKTREE_RECUT.to_string()),
            failure: None,
        })
    })
    .await;
}

/// One message holding a prompt's blocks in order, its media stored and linked; the agent is
/// still handed them inline. A `session_message` when another session sent it.
async fn prompt_message(
    blocks: &[v2::ContentBlock],
    sender: Option<&uniji_server::sender::Sender>,
    extension_meta: &serde_json::Map<String, serde_json::Value>,
    sessions_dir: &std::path::Path,
) -> impl FnOnce(EntryId) -> entry::EntryBody + use<> {
    let content: Vec<v2::ContentBlock> = crate::media::link_prompt_media(blocks, sessions_dir)
        .await
        .into_iter()
        .filter(uniji_server::fold::is_kept_block)
        .collect();
    let sender = sender.map(|sender| sender.session_id.clone());
    let extension_meta = extension_meta.clone();
    move |id| {
        let message = v2::UserMessage::new(minted_message_id(id)).content(content);
        entry::EntryBody::prompt(entry::with_meta_keys(message, extension_meta), sender)
    }
}

/// Records the message of a prompt the agent takes, with its key.
pub(crate) async fn record_handed(
    state: &SharedState,
    session_id: &str,
    transcript: &Arc<Transcript>,
    prompt: &HandedPrompt,
) -> EntryId {
    crate::message_hops::took(state, session_id, prompt.hops).await;
    let message = prompt_message(
        &prompt.prompt,
        prompt.sender.as_ref(),
        &prompt.extension_meta,
        &state.sessions_dir,
    )
    .await;
    record_prompt(state, session_id, transcript, prompt.key.as_ref(), message).await
}

/// The agents behind this daemon speak ACP v1.
pub(crate) fn lower_to_v1(
    prompt: &[v2::ContentBlock],
) -> Result<Vec<ContentBlock>, serde_json::Error> {
    prompt.iter().map(lift_v1).collect()
}

/// The daemon's [`TranscriptSink`]: one session's transcript, persisted and
/// broadcast through the shared state.
pub(crate) struct DaemonSink<'a> {
    pub(crate) session_id: &'a str,
    pub(crate) transcript: &'a Arc<Transcript>,
    pub(crate) state: &'a Arc<SharedState>,
}

impl TranscriptSink for DaemonSink<'_> {
    fn session_id(&self) -> &str {
        self.session_id
    }

    async fn find_held<T: Send>(
        &self,
        pick: impl FnMut(&TranscriptEntry) -> Option<T> + Send,
    ) -> Option<T> {
        self.transcript.lock().await.iter().rev().find_map(pick)
    }

    async fn record(&self, body: impl FnOnce(EntryId) -> entry::EntryBody + Send) -> EntryId {
        let (state, session_id) = (self.state, self.session_id);
        record_entry(
            self.state,
            self.session_id,
            self.transcript,
            move |entry_id| {
                let mut body = body(entry_id);
                state.extensions.annotate(session_id, &mut body);
                body
            },
        )
        .await
    }

    async fn append(&self, entry_id: EntryId, chunk: serde_json::Value) {
        append_entry(
            self.state,
            self.session_id,
            self.transcript,
            entry_id,
            chunk,
        )
        .await;
    }

    async fn update(&self, entry_id: EntryId, mut body: entry::EntryBody) {
        self.state.extensions.annotate(self.session_id, &mut body);
        update_entry(self.state, self.session_id, self.transcript, entry_id, body).await;
    }

    async fn change_session(&self, change: SessionChange) {
        let (session_id, state) = (self.session_id, self.state);
        match change {
            SessionChange::Mode(mode_id) => {
                publish_config(session_id, state, |config| {
                    config.set_current_mode(&mode_id);
                })
                .await;
            }
            SessionChange::ConfigOptions(options) => {
                let values = options
                    .iter()
                    .filter_map(|option| serde_json::to_value(option).ok())
                    .collect::<Vec<_>>();
                publish_config(session_id, state, |config| {
                    let restated = config.restated(&values);
                    config.replace_from_acp(restated);
                })
                .await;
            }
            SessionChange::Usage { used, size, cost } => {
                publish_usage(session_id, state, used, size, cost).await;
            }
            SessionChange::Commands(update) => publish_commands(session_id, state, update).await,
            SessionChange::AgentTitle(title) => {
                adopt_agent_title(session_id, &title, state).await;
            }
            SessionChange::Notice(notice) => {
                state.publish(Event::SessionNotice(SessionNoticeNotification {
                    session_id: session_id.to_string(),
                    notice,
                }));
            }
            SessionChange::PlanRemoved(plan_id) => {
                state.publish(Event::PlanRemoved(entry::PlanRemovedNotification {
                    session_id: session_id.to_string(),
                    removed: v2::PlanRemoved::new(plan_id),
                }));
            }
        }
    }
}

/// What a turn asks of the control over it: whether a cancel already stopped
/// it, and when its agent went away.
pub(crate) trait TurnGate {
    fn hand_over_then(
        &self,
        send: &mut dyn FnMut() -> Result<(), agent_client_protocol::Error>,
    ) -> Result<Handoff, agent_client_protocol::Error>;
    fn gone(&self) -> BoxFuture<'_, ()>;
    fn answered(&self);
    fn hand_steer(&self, reply: &QueuedReply) -> Option<PromptAnswer>;
    fn steer_settled(&self) -> bool;
    fn steer_handed_back(&self, reply: &QueuedReply, answer: PromptAnswer) -> bool;
}

impl TurnGate for TurnControl {
    fn hand_over_then(
        &self,
        send: &mut dyn FnMut() -> Result<(), agent_client_protocol::Error>,
    ) -> Result<Handoff, agent_client_protocol::Error> {
        TurnControl::hand_over_then(self, send)
    }

    fn gone(&self) -> BoxFuture<'_, ()> {
        Box::pin(TurnControl::gone(self))
    }

    fn answered(&self) {
        TurnControl::answered(self);
    }

    fn hand_steer(&self, reply: &QueuedReply) -> Option<PromptAnswer> {
        TurnControl::hand_steer(self, reply)
    }

    fn steer_settled(&self) -> bool {
        TurnControl::steer_settled(self)
    }

    fn steer_handed_back(&self, reply: &QueuedReply, answer: PromptAnswer) -> bool {
        TurnControl::steer_handed_back(self, reply, answer)
    }
}

/// The conductor relays the error its own closed connection failed the prompt with, so the
/// SDK's `is_incoming_transport_closed` marker is lost and the reason is what is left to read.
fn adapter_hung_up(error: &agent_client_protocol::Error) -> bool {
    error
        .data
        .as_ref()
        .and_then(|data| data.get("reason"))
        .is_some_and(|reason| reason == agent_client_protocol::INCOMING_TRANSPORT_CLOSED_REASON)
}

/// ACP negotiation never answers above the version asked, so every agent here agrees to this one.
const ASKED_PROTOCOL: ProtocolVersion = ProtocolVersion::V1;

async fn initialize(
    cx: &ConnectionTo<Agent>,
    command: Option<&str>,
    over: impl Future<Output = ()>,
) -> Result<v1::InitializeResponse, agent_client_protocol::Error> {
    let request =
        InitializeRequest::new(ASKED_PROTOCOL).client_capabilities(client_capabilities(command));
    tokio::select! {
        initialized = cx.send_request(request).block_task() => initialized,
        () = over => Err(agent_client_protocol::Error::internal_error()
            .data("the adapter exited before it answered `initialize`")),
    }
}

async fn over(acks: Option<crate::host_ack::HostAcks>) {
    match acks {
        Some(acks) => acks.over().await,
        None => std::future::pending().await,
    }
}

async fn unreported(
    hung_up: Option<&(agent_client_protocol::Error, tokio::time::Instant)>,
) -> agent_client_protocol::Error {
    match hung_up {
        Some((error, deadline)) => {
            tokio::time::sleep_until(*deadline).await;
            error.clone()
        }
        None => std::future::pending().await,
    }
}

/// How long a turn whose connection closed waits for the adapter's exit to end it.
const EXIT_REPORT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Also whether the update only settles the call of a background task that already ended.
async fn take_in(
    sink: &DaemonSink<'_>,
    notification: v1::SessionNotification,
) -> (v1::SessionNotification, Option<EntryId>, bool) {
    let DaemonSink {
        session_id,
        transcript,
        state,
    } = *sink;
    let mut notification = crate::media::link_agent_media(notification, &state.sessions_dir).await;
    let dir = agent_dir(state, session_id).await;
    uniji_server::agent_path::resolve_update(&mut notification.update, dir.as_deref());
    let settles_ended_task =
        crate::air_tasks::hold_running(state, session_id, &mut notification).await;
    crate::air_suggestions::take(state, session_id, transcript, &notification).await;
    let failure = crate::air_failure::take(state, session_id, transcript, &notification).await;
    (notification, failure, settles_ended_task)
}

/// Where the session's agent runs: its `cwd`, or the daemon's own directory,
/// where a session restored without one is started.
async fn agent_dir(state: &SharedState, session_id: &str) -> Option<PathBuf> {
    let cwd = state
        .sessions
        .lock()
        .await
        .get(session_id)
        .and_then(|entry| entry.cwd.clone());
    cwd.or_else(|| std::env::current_dir().ok())
}

async fn fold_unknown(sink: &DaemonSink<'_>, turn: &mut TurnState, update: serde_json::Value) {
    fold_unknown_in(sink, Some(turn), update).await;
}

/// `turn` is `None` between turns, where nothing may open one.
async fn fold_unknown_in(
    sink: &DaemonSink<'_>,
    turn: Option<&mut TurnState>,
    update: serde_json::Value,
) {
    let mut idle = TurnState::default();
    let open = turn.is_some();
    let turn = turn.unwrap_or(&mut idle);
    if crate::air_subagents::fold(sink.state, sink, open.then_some(&mut *turn), &update).await {
        return;
    }
    if !crate::air_tasks::fold(sink.state, sink, &update).await
        && !fold_terminal_item(sink, turn, &update).await
    {
        let entry_id = record_unknown(sink, update).await;
        turn.interpose(entry_id);
    }
}

/// Runs one turn against whichever kind of session backs it, fresh or resumed alike.
async fn run_turn(
    sink: &DaemonSink<'_>,
    session: &mut dyn SessionChannel,
    prompt: &[v2::ContentBlock],
    steers: &mut PendingSteers,
    own_turns: &mut OwnTurns,
    gate: &impl TurnGate,
    delivering: Admitting<'_>,
) -> Result<StopReason, agent_client_protocol::Error> {
    let DaemonSink {
        session_id, state, ..
    } = *sink;
    crate::air_suggestions::clear(state, session_id).await;
    let prompt = crate::media::hand_uploads_over(prompt, &state.sessions_dir);
    let prompt = lower_to_v1(&prompt).map_err(agent_client_protocol::Error::into_internal_error)?;
    #[cfg(test)]
    state.stalls.send.wait(session_id).await;
    let handoff = gate.hand_over_then(&mut || session.send_prompt(prompt.clone()))?;
    drop(delivering);
    match handoff {
        Handoff::Sent => {}
        Handoff::Cancelled => return Ok(StopReason::Cancelled),
        Handoff::Gone => {
            return Err(agent_client_protocol::Error::new(
                i32::try_from(uniji_protocol::error_code::AGENT_UNAVAILABLE).unwrap_or(-31004),
                "the agent went away before the prompt reached it",
            ));
        }
    }

    let mut turn = TurnState::default();
    let mut hung_up = None;

    loop {
        let update = tokio::select! {
            biased;
            () = gate.gone() => {
                return Err(agent_client_protocol::Error::internal_error().data("the agent is gone"));
            }
            progress = steers.progress() => {
                steers.advance(progress, sink, gate, Some(&mut turn)).await;
                continue;
            }
            update = session.read_update() => update?,
            error = unreported(hung_up.as_ref()) => {
                gate.answered();
                return Err(error);
            }
        };
        match update {
            TurnUpdate::Notification(notification) => {
                let (notification, failure, _) = take_in(sink, notification).await;
                if let Some(failure) = failure {
                    turn.interpose(failure);
                }
                let skill = SkillFile::named_by(&notification.update);
                handle_update(sink, notification.update.into(), &mut turn).await;
                if let Some(skill) = skill {
                    skill.attach(sink).await;
                }
                session.handled();
            }
            TurnUpdate::Unknown(update) => {
                // The prompt's answer ends this turn; its state is only learnt.
                if own_turns.state(&update).is_none() {
                    fold_unknown(sink, &mut turn, update).await;
                }
                session.handled();
            }
            TurnUpdate::Ended(stop_reason) => {
                gate.answered();
                steers.settle_before_the_end(sink, gate).await;
                return Ok(stop_reason);
            }
            TurnUpdate::Asked { call, applied } => {
                asked(sink, &call, Some(&mut turn), applied).await;
            }
            TurnUpdate::Child(child) => {
                crate::air_subagents::fold_child(state, sink, child).await;
                session.handled();
            }
            TurnUpdate::HandedOver(_) => session.handled(),
            // The adapter's exit ends this turn, saying how it exited.
            TurnUpdate::Failed(error) if session.is_hosted() && adapter_hung_up(&error) => {
                hung_up = Some((error, tokio::time::Instant::now() + EXIT_REPORT_TIMEOUT));
            }
            // Handed up, not ended here: `drive_turns` owns `last_error`, the turn end's `error`,
            // the row change and the turn count.
            TurnUpdate::Failed(error) => {
                gate.answered();
                steers.settle_before_the_end(sink, gate).await;
                return Err(error);
            }
        }
    }
}

/// Applies a [`TurnUpdate::Asked`] call, and tells the request waiting on it.
async fn asked(
    sink: &DaemonSink<'_>,
    call: &v2::ToolCallUpdate,
    turn: Option<&mut TurnState>,
    applied: oneshot::Sender<()>,
) {
    let mut idle = TurnState::default();
    apply_call(sink, call, turn.unwrap_or(&mut idle)).await;
    let _ = applied.send(());
}

/// The prompts one session has accepted and no turn has taken yet.
struct Inbox {
    prompts: mpsc::UnboundedReceiver<HandedPrompt>,
    /// Queued behind a turn the agent started on its own.
    waiting: Option<HandedPrompt>,
    steers: PendingSteers,
    turn_ended: bool,
    own_turns: OwnTurns,
}

impl Inbox {
    fn new(
        prompts: mpsc::UnboundedReceiver<HandedPrompt>,
        steers: mpsc::UnboundedReceiver<HandedPrompt>,
    ) -> Self {
        Self {
            prompts,
            waiting: None,
            steers: PendingSteers::new(steers),
            turn_ended: false,
            own_turns: OwnTurns::for_protocol(ASKED_PROTOCOL.as_u16().into()),
        }
    }

    /// What a turn that ended left to run, the steers it missed first.
    fn next_after_a_turn(&mut self) -> Option<HandedPrompt> {
        if let Some(missed) = self.steers.take_missed() {
            return Some(missed);
        }
        if std::mem::take(&mut self.turn_ended)
            && let Some(steer) = self.steers.take_waiting()
        {
            return Some(steer);
        }
        self.waiting.take()
    }

    async fn next_without_an_agent(&mut self) -> Option<HandedPrompt> {
        self.steers.give_up();
        match self.waiting.take() {
            Some(prompt) => Some(prompt),
            None => self.prompts.recv().await,
        }
    }
}

#[derive(Default)]
struct DriverStart {
    acks: Option<crate::host_ack::HostAcks>,
    /// A turn the previous daemon left running on the adapter host.
    inherited_turn: Option<InheritedTurn>,
}

/// Folds a change into a session's configuration and announces the result.
///
/// The mutation and the broadcast live together because the event carries the
/// *whole* set: read it separately and two changes landing close together can
/// each announce a set the other has already superseded, leaving clients on the
/// older one. The lock is dropped before publishing, as every other emitter on
/// this daemon does.
///
/// A session that has gone from under the update is not an error worth
/// surfacing — the agent is announcing something about a session the daemon no longer
/// lists, and there is nobody to tell.
async fn publish_config(
    session_id: &str,
    state: &Arc<SharedState>,
    change: impl FnOnce(&mut SessionConfig),
) {
    let row_moved = {
        let mut sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get_mut(session_id) else {
            return;
        };
        let before = settings_of(&entry.config);
        change(&mut entry.config);
        record_config(state, session_id, &entry.config).await;
        before != settings_of(&entry.config)
    };

    if row_moved {
        publish_session_changed(state, &session_id.to_string()).await;
    }
}

async fn publish_usage(
    session_id: &str,
    state: &Arc<SharedState>,
    used: u64,
    size: u64,
    cost: Option<SessionCost>,
) {
    let usage = {
        let mut sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get_mut(session_id) else {
            return;
        };
        let Some(usage) = uniji_server::usage::changed(
            entry.usage.as_ref(),
            used,
            size,
            cost,
            crate::transcript::now_ms(),
        ) else {
            return;
        };
        entry.usage = Some(usage.clone());
        usage
    };
    state.publish(Event::SessionUsageChanged(
        SessionUsageChangedNotification {
            session_id: session_id.to_string(),
            usage,
        },
    ));
    publish_session_changed(state, &session_id.to_string()).await;
}

async fn publish_commands(
    session_id: &str,
    state: &Arc<SharedState>,
    update: v2::AvailableCommandsUpdate,
) {
    let (adapter, cwd) = {
        let mut sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get_mut(session_id) else {
            return;
        };
        entry
            .available_commands
            .clone_from(&update.available_commands);
        (entry.adapter.clone(), entry.cwd.clone())
    };
    if let Ok(mut record) = state.command_record.lock() {
        record.record(&adapter, cwd.as_deref(), &update.available_commands);
    }
    state.publish(Event::SessionCommandsChanged(
        SessionCommandsChangedNotification {
            session_id: session_id.to_string(),
            update,
        },
    ));
}

/// Waits for the next prompt, draining session updates that arrive while idle.
///
/// A turn's own loop stops reading the moment the prompt response lands, so
/// anything the agent sends *after* that would sit unread until the next turn —
/// and a session prompted once would never see it at all. `codex-acp@1.12.0`,
/// for one, sends the first prompt's text as the title
/// during the turn, then replaces it with a derived one 3.4s after `end_turn`,
/// with further updates at +12s, +33s and +55s. Only the first of those is
/// reachable from inside a turn.
///
/// It is also where a turn the agent starts **on its own** arrives, with no
/// `session/prompt` behind it: Claude Code, for one, wakes a session when a
/// background shell command exits and runs tool calls unasked. Its first output opens an
/// unprompted turn, folded and counted like a prompted one.
///
/// All three arms must stay cancel-safe or the `select!` silently drops
/// whichever it did not pick — today they are: `tokio::sync::mpsc::Receiver::recv`
/// documents it, [`AttachedSession::read_update`] awaits `futures` `next()` on
/// an unbounded receiver (`channel.rs`), and the timer holds nothing. Swapping
/// either of the first two for a future that buffers mid-poll would lose
/// prompts or output with nothing to show for it.
///
/// [`AttachedSession::read_update`]: crate::channel::AttachedSession
async fn next_prompt(
    session_id: &SessionId,
    inbox: &mut Inbox,
    session: &mut dyn SessionChannel,
    transcript: &Arc<Transcript>,
    state: &Arc<SharedState>,
    turns: &TurnControl,
    inherited_turn: Option<InheritedTurn>,
) -> Option<HandedPrompt> {
    let sink = DaemonSink {
        session_id,
        transcript,
        state,
    };
    if inherited_turn.is_some() {
        announce_unprompted_turn(session_id, state).await;
    }
    let mut unprompted = inherited_turn.map(|_| TurnState::default());
    let mut inherited = inherited_turn == Some(InheritedTurn::Prompted);
    let mut was_unprompted = unprompted.is_some();
    loop {
        if unprompted.is_none() {
            inbox.turn_ended |= was_unprompted;
            if let Some(prompt) = inbox.next_after_a_turn() {
                return Some(prompt);
            }
        }
        was_unprompted = unprompted.is_some();
        tokio::select! {
            // Prompts before idle updates, so a chattering adapter cannot starve one.
            biased;
            // Ahead of the prompts, which the same exit closes: it ended this turn already.
            () = turns.gone(), if unprompted.is_some() => (unprompted, inherited) = (None, false),
            prompt = inbox.prompts.recv(), if inbox.waiting.is_none() => match prompt {
                // Held while the agent's own turn runs, or the rest of that turn would fold under a
                // user message it never answered.
                Some(prompt) if unprompted.is_some() => inbox.waiting = Some(prompt),
                prompt => {
                    if unprompted.take().is_some() {
                        end_own_turn(session_id, transcript, state, turns, Ok(inferred_end(turns))).await;
                    }
                    return prompt;
                }
            },
            // After the prompts: a steer sent while one waits for its turn joins that turn.
            progress = inbox.steers.progress() => match progress {
                Progress::Waiting(steer) if unprompted.is_none() => return Some(*steer),
                progress => {
                    inbox.steers.advance(progress, &sink, turns, unprompted.as_mut()).await;
                    if inbox.steers.has_missed() && unprompted.take().is_some() {
                        inherited = false;
                        end_own_turn(session_id, transcript, state, turns, Ok(inferred_end(turns))).await;
                    }
                }
            },
            update = session.read_update() => match update {
                Ok(TurnUpdate::Notification(notification)) => {
                    let (notification, failure, settles_ended_task) = take_in(&sink, notification).await;
                    let skill = SkillFile::named_by(&notification.update);
                    let ends = inbox.own_turns.infers_end() && ends_unprompted_turn(&notification.update);
                    let update = FoldUpdate::from(notification.update);
                    if unprompted.is_none() && opens_own_turn(&sink, inbox.own_turns, turns, &update, settles_ended_task).await {
                        unprompted = Some(TurnState::default());
                    }
                    if let Some(turn) = unprompted.as_mut() {
                        if let Some(failure) = failure {
                            turn.interpose(failure);
                        }
                        let ends = ends_own_turn(&sink, turns, &update, ends, settles_ended_task).await;
                        handle_update(&sink, update, turn).await;
                        if ends {
                            unprompted = None;
                            inherited = false;
                            end_own_turn(session_id, transcript, state, turns, Ok(inferred_end(turns))).await;
                        }
                    } else {
                        fold_between_turns(&sink, update, settles_ended_task).await;
                    }
                    if let Some(skill) = skill {
                        skill.attach(&sink).await;
                    }
                    session.handled();
                }
                Ok(TurnUpdate::Unknown(update)) => {
                    take_idle_unknown(&sink, &mut inbox.own_turns, turns, &mut unprompted, inherited, update).await;
                    session.handled();
                }
                Ok(TurnUpdate::Asked { call, applied }) => asked(&sink, &call, unprompted.as_mut(), applied).await,
                // A child's work is the background work it is counted as: it opens no turn of the root's.
                Ok(TurnUpdate::Child(child)) => { crate::air_subagents::fold_child(state, &sink, child).await; session.handled(); }
                Ok(TurnUpdate::HandedOver(outcome)) if inherited => {
                    inherited = false;
                    unprompted = None;
                    end_own_turn(session_id, transcript, state, turns, outcome).await;
                    session.handled();
                }
                // A boundary with no prompt in flight is dropped: ending a turn here would lower a
                // count no prompt raised.
                Ok(_) => session.handled(),
                // Not closed: the adapter's death already ends every turn it held (`adapter.rs`).
                Err(err) => {
                    tracing::debug!(%session_id, %err, "idle session update stream ended");
                    return inbox.next_without_an_agent().await;
                }
            },
            // Each pass arms a fresh quiet window, so an answered ask gives the agent a full one.
            () = turns.next_ask_settled(), if unprompted.is_some() => {}
            () = tokio::time::sleep(UNPROMPTED_QUIET), if unprompted.is_some() && !inherited && inbox.own_turns.infers_end() => {
                // An agent waiting on a person, or compacting (silent 90 s or more), is silent, not
                // done. Read here: the guard misses a cancel sent mid-wait.
                if state.blocks_turn(session_id) || (turns.is_upkeep() && !turns.cancel_sent()) {
                    continue;
                }
                tracing::info!(%session_id, "closing an unprompted turn that went quiet");
                unprompted = None;
                end_own_turn(session_id, transcript, state, turns, Ok(inferred_end(turns))).await;
            }
        }
    }
}

/// Reads an update the SDK cannot type while no prompt runs: an agent's
/// `state_update` opens or ends its own turn, anything else is folded. A turn
/// the previous daemon prompted (`inherited`) ends on its handed-over answer.
async fn take_idle_unknown(
    sink: &DaemonSink<'_>,
    own_turns: &mut OwnTurns,
    turns: &TurnControl,
    unprompted: &mut Option<TurnState>,
    inherited: bool,
    update: serde_json::Value,
) {
    let session_id = &sink.session_id.to_owned();
    let DaemonSink {
        transcript, state, ..
    } = *sink;
    match own_turns.state(&update) {
        Some(StateSignal::Running) if unprompted.is_none() => {
            open_unprompted_turn(session_id, state, turns).await;
            *unprompted = Some(TurnState::default());
        }
        Some(StateSignal::Idle { stop_reason, error }) if unprompted.is_some() && !inherited => {
            *unprompted = None;
            let outcome = reported_end(stop_reason.as_deref(), error, turns);
            end_own_turn(session_id, transcript, state, turns, outcome).await;
        }
        Some(_) => {}
        None => fold_unknown_in(sink, unprompted.as_mut(), update).await,
    }
}

/// A late update to an ended background task's call still amends that call, though it opens no
/// turn, as does an agent that reports its state amending a call already held: background work.
/// So does a late update to a compaction already held. A call first announced while idle is not
/// recorded, since an entry would open a transcript turn.
async fn fold_between_turns(sink: &DaemonSink<'_>, update: FoldUpdate, settles_ended_task: bool) {
    let background_call = match update.tool_call_id() {
        Some(id) => uniji_server::fold::holds_call(sink, id).await,
        None => false,
    };
    let held_compaction = match update.compaction_id() {
        Some(id) => uniji_server::fold::holds_compaction(sink, &id).await,
        None => false,
    };
    if settles_ended_task || background_call || held_compaction {
        handle_update(sink, update, &mut TurnState::default()).await;
    } else {
        fold_idle_update(sink, update).await;
    }
}

/// Opens the agent's own turn when `update` arriving between turns starts one: agent output,
/// or a compaction, which opens it as upkeep.
async fn opens_own_turn(
    sink: &DaemonSink<'_>,
    own_turns: OwnTurns,
    turns: &TurnControl,
    update: &FoldUpdate,
    settles_ended_task: bool,
) -> bool {
    if settles_ended_task {
        return false;
    }
    let upkeep = if own_turns.opens_on(update) {
        None
    } else if own_turns.infers_end() && opens_upkeep(sink, update).await {
        update.compaction_id()
    } else {
        return false;
    };
    turns.set_upkeep(upkeep);
    open_unprompted_turn(&sink.session_id.to_owned(), sink.state, turns).await;
    true
}

/// Whether `update` ends the agent's own turn, given whether its adapter marked the end
/// (`marked`). Upkeep ends with its own compaction, and turns to work once the agent speaks;
/// the adapter settling an ended task's call is not the agent speaking.
async fn ends_own_turn(
    sink: &DaemonSink<'_>,
    turns: &TurnControl,
    update: &FoldUpdate,
    marked: bool,
    settles_ended_task: bool,
) -> bool {
    if turns.is_upkeep() && update.is_agent_output() && !settles_ended_task {
        turns.set_upkeep(None);
        publish_session_changed(sink.state, &sink.session_id.to_owned()).await;
    }
    match turns.upkeep_compaction() {
        Some(upkeep) => update.ends_compaction() && update.compaction_id() == Some(upkeep),
        None => marked,
    }
}

/// Whether `update` opens an upkeep turn: a compaction the transcript does not hold yet,
/// which the agent started between turns.
async fn opens_upkeep(sink: &DaemonSink<'_>, update: &FoldUpdate) -> bool {
    match update.compaction_id() {
        Some(id) => !uniji_server::fold::holds_compaction(sink, &id).await,
        None => false,
    }
}

/// The end of an unprompted turn the agent reports no stop reason for: `cancelled` once a
/// cancel was sent to the agent for it, `end_turn` otherwise.
// docs/protocol/prompt-turn.md § A turn the agent starts on its own
fn inferred_end(turns: &TurnControl) -> StopReason {
    if turns.ending_cancelled() {
        StopReason::Cancelled
    } else {
        StopReason::EndTurn
    }
}

/// How an `idle` `state_update` ended the turn: failed for `error`, else its stop reason,
/// or the inferred one when it named none ACP v1 defines.
/// <https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#failures>
fn reported_end(
    stop_reason: Option<&str>,
    error: Option<serde_json::Value>,
    turns: &TurnControl,
) -> Result<StopReason, agent_client_protocol::Error> {
    if stop_reason == Some("error") {
        return Err(error
            .and_then(|error| serde_json::from_value(error).ok())
            .unwrap_or_else(|| {
                agent_client_protocol::Error::internal_error()
                    .data("the agent reported its work failed")
            }));
    }
    Ok(stop_reason
        .and_then(|reason| serde_json::from_value(serde_json::Value::from(reason)).ok())
        .unwrap_or_else(|| inferred_end(turns)))
}

async fn note_ask_settled(state: &Arc<SharedState>, session_id: &str) {
    if let Some(turn) = state
        .sessions
        .lock()
        .await
        .get(session_id)
        .and_then(|entry| entry.turn.as_ref())
    {
        turn.ask_settled();
    }
}

async fn open_unprompted_turn(
    session_id: &SessionId,
    state: &Arc<SharedState>,
    turns: &TurnControl,
) {
    tracing::info!(%session_id, "the agent started a turn on its own");
    turns.agent_started_alone();
    state.adopt_asks_into_turn(session_id);
    announce_unprompted_turn(session_id, state).await;
}

async fn end_own_turn(
    session_id: &SessionId,
    transcript: &Arc<Transcript>,
    state: &Arc<SharedState>,
    turns: &TurnControl,
    outcome: Result<StopReason, agent_client_protocol::Error>,
) {
    crate::turn_end::end(state, session_id, transcript, turns, outcome.into(), || {}).await;
}

async fn announce_unprompted_turn(session_id: &SessionId, state: &Arc<SharedState>) {
    crate::air_suggestions::hide(state, session_id).await;
    crate::needs_user_tool::clear(state, session_id).await;
    publish_session_changed(state, session_id).await;
}

/// Adopts a title the agent volunteered as this session's label, over anything
/// but a rename or a generated title.
///
/// An over-long title is dropped rather than truncated: `rename` rejects one at
/// the same bound, and cutting to fit would invent a label no one wrote.
async fn adopt_agent_title(session_id: &str, title: &str, state: &Arc<SharedState>) {
    let title = title.trim();
    if title.is_empty() || title.chars().count() > crate::ipc::LABEL_LIMIT {
        return;
    }
    adopt_title(session_id, title, state, |origin| {
        origin.yields_to(LabelOrigin::Titled)
    })
    .await;
}

const PROMPT_TITLE_LIMIT: usize = 80;

/// Adopts a prompt's first line as the label of a session that has no title
/// yet.
async fn adopt_prompt_title(session_id: &str, prompt: &HandedPrompt, state: &Arc<SharedState>) {
    let Some(title) = prompt_title(&prompt.prompt, prompt.sender.as_ref()) else {
        return;
    };
    adopt_title(session_id, &title, state, |origin| {
        origin == LabelOrigin::Ordinal
    })
    .await;
}

fn prompt_title(
    prompt: &[v2::ContentBlock],
    sender: Option<&uniji_server::sender::Sender>,
) -> Option<String> {
    let line = prompt
        .iter()
        .filter_map(|block| match block {
            v2::ContentBlock::Text(text) => Some(match sender {
                Some(sender) => crate::ipc::unframed(sender, &text.text),
                None => text.text.as_str(),
            }),
            _ => None,
        })
        .flat_map(str::lines)
        .map(str::trim)
        .find(|line| !line.is_empty())?;
    if line.chars().count() <= PROMPT_TITLE_LIMIT {
        return Some(line.to_string());
    }
    let kept: String = line.chars().take(PROMPT_TITLE_LIMIT - 1).collect();
    Some(format!("{}…", kept.trim_end()))
}

async fn adopt_title(
    session_id: &str,
    title: &str,
    state: &Arc<SharedState>,
    may_replace: impl FnOnce(LabelOrigin) -> bool,
) {
    {
        let mut sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get_mut(session_id) else {
            return;
        };
        let unchanged = entry.label == title && entry.label_origin == LabelOrigin::Titled;
        if !may_replace(entry.label_origin) || unchanged {
            return;
        }
        entry.label = title.to_string();
        entry.label_origin = LabelOrigin::Titled;
        record_title(state, session_id, title).await;
    }

    publish_session_changed(state, &session_id.to_string()).await;
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use agent_client_protocol::v1::schema::{
        ContentChunk, Diff as AcpDiff, PermissionOption as AcpPermissionOption,
        PermissionOptionKind as AcpPermissionOptionKind, Plan as AcpPlan,
        PlanEntry as AcpPlanEntry, PlanEntryPriority, PlanEntryStatus, SessionId as AcpSessionId,
        SessionNotification, SessionUpdate, StopReason, ToolCall as AcpToolCall, ToolCallContent,
        ToolCallLocation, ToolCallStatus as AcpToolCallStatus, ToolCallUpdate,
        ToolCallUpdateFields, ToolKind,
    };
    use uniji_server::fold::update_variant;

    use serde_json::{Value, json};

    use super::*;
    use crate::channel::CancelHandle;

    /// A turn no cancel stops and whose agent never goes away.
    struct Ungated;

    impl TurnGate for Ungated {
        fn hand_over_then(
            &self,
            send: &mut dyn FnMut() -> Result<(), agent_client_protocol::Error>,
        ) -> Result<Handoff, agent_client_protocol::Error> {
            send().map(|()| Handoff::Sent)
        }

        fn gone(&self) -> BoxFuture<'_, ()> {
            Box::pin(std::future::pending())
        }

        fn answered(&self) {}

        fn hand_steer(&self, _: &QueuedReply) -> Option<PromptAnswer> {
            None
        }

        fn steer_settled(&self) -> bool {
            true
        }

        fn steer_handed_back(&self, _: &QueuedReply, _: PromptAnswer) -> bool {
            false
        }
    }

    fn no_steers() -> PendingSteers {
        PendingSteers::new(mpsc::unbounded_channel().1)
    }
    use crate::testing::{failing_runner, harness, said};

    fn agent(message_id: &str, text: &str) -> entry::EntryBody {
        entry::EntryBody::AgentMessage(v2::AgentMessage::new(message_id).content(vec![text.into()]))
    }

    fn blocks(chunks: &[&str]) -> Vec<v2::ContentBlock> {
        chunks.iter().map(|&chunk| chunk.into()).collect()
    }

    #[test]
    fn a_prompt_title_is_its_first_non_empty_line_within_the_limit() {
        assert_eq!(
            prompt_title(&blocks(&["", " \n  fix it \nmore"]), None).as_deref(),
            Some("fix it")
        );
        assert_eq!(prompt_title(&blocks(&["  \n"]), None), None);

        let long = "word ".repeat(40);
        let title = prompt_title(&blocks(&[&long]), None).expect("a title");
        assert_eq!(title.chars().count(), PROMPT_TITLE_LIMIT);
        assert!(title.ends_with("word…"));
    }

    fn agent_chunks(message_id: &str, chunks: &[&str]) -> entry::EntryBody {
        entry::EntryBody::AgentMessage(v2::AgentMessage::new(message_id).content(blocks(chunks)))
    }

    fn thought_chunks(message_id: &str, chunks: &[&str]) -> entry::EntryBody {
        entry::EntryBody::AgentThought(v2::AgentThought::new(message_id).content(blocks(chunks)))
    }

    fn user_chunks(message_id: &str, chunks: &[&str]) -> entry::EntryBody {
        entry::EntryBody::UserMessage(v2::UserMessage::new(message_id).content(blocks(chunks)))
    }

    fn thought(message_id: &str, text: &str) -> entry::EntryBody {
        entry::EntryBody::AgentThought(v2::AgentThought::new(message_id).content(vec![text.into()]))
    }

    fn turn_end(stop_reason: &str) -> entry::EntryBody {
        entry::EntryBody::TurnEnd(entry::TurnEndBody {
            stop_reason: stop_reason.to_string(),
        })
    }

    fn wire(entry: &TranscriptEntry) -> Value {
        serde_json::to_value(&entry.body).expect("a body serialises")
    }

    fn is_call(entry: &TranscriptEntry) -> bool {
        matches!(entry.body, entry::EntryBody::ToolCallUpdate(_))
    }

    /// Drives a list of ACP updates through the fold and hands back the
    /// transcript they produced.
    async fn folded(updates: Vec<SessionUpdate>) -> Vec<TranscriptEntry> {
        fold_with(&mut TurnState::default(), updates).await
    }

    /// [`folded`], against a caller-held [`TurnState`] — for the assertions
    /// about what the fold *remembered*, which the state has to outlive the
    /// call to make.
    async fn fold_with(turn: &mut TurnState, updates: Vec<SessionUpdate>) -> Vec<TranscriptEntry> {
        fold_publishing(turn, updates).await.0
    }

    /// [`fold_with`], also handing back every event the fold published.
    async fn fold_publishing(
        turn: &mut TurnState,
        updates: Vec<SessionUpdate>,
    ) -> (Vec<TranscriptEntry>, Vec<Event>) {
        let (state, mut events) = harness(vec![("stub".to_string(), failing_runner())]);
        let session_id = "stub:fold";
        let transcript = Arc::new(Transcript::held(Vec::new()));
        let sink = DaemonSink {
            session_id,
            transcript: &transcript,
            state: &state,
        };

        for update in updates {
            handle_update(&sink, update.into(), turn).await;
        }

        let mut published = Vec::new();
        while let Ok(sequenced) = events.try_recv() {
            published.push(sequenced.event);
        }
        let entries = transcript.lock().await.clone();
        (entries, published)
    }

    fn chunk(text: &str, message_id: &'static str) -> ContentChunk {
        ContentChunk::new(text.to_string().into()).message_id(message_id)
    }

    fn idless(text: &str) -> ContentChunk {
        ContentChunk::new(text.to_string().into())
    }

    /// A session channel that hands `run_turn` a fixed script.
    ///
    /// The whole point is to reach `run_turn` itself: the arm that ends a turn
    /// is unreachable through [`handle_update`], so a fold-level fixture
    /// cannot observe what a turn's end records.
    struct ScriptedSession(VecDeque<TurnUpdate>);

    impl ScriptedSession {
        fn new(script: Vec<TurnUpdate>) -> Self {
            Self(script.into())
        }

        fn ended(stop_reason: StopReason) -> TurnUpdate {
            TurnUpdate::Ended(stop_reason)
        }

        fn says(update: SessionUpdate) -> TurnUpdate {
            TurnUpdate::Notification(SessionNotification::new(AcpSessionId::new("acp-1"), update))
        }
    }

    impl SessionChannel for ScriptedSession {
        fn send_prompt(
            &mut self,
            _prompt: Vec<ContentBlock>,
        ) -> Result<(), agent_client_protocol::Error> {
            Ok(())
        }

        fn read_update(
            &mut self,
        ) -> BoxFuture<'_, Result<TurnUpdate, agent_client_protocol::Error>> {
            Box::pin(async move { Ok(self.0.pop_front().expect("the script has another update")) })
        }

        fn cancel_handle(&self) -> CancelHandle {
            unreachable!("`run_turn` never cancels the session it drives")
        }
    }

    /// A hosted session whose connection closed and whose exit report never comes.
    struct HungUp(Option<TurnUpdate>);

    impl SessionChannel for HungUp {
        fn send_prompt(
            &mut self,
            _prompt: Vec<ContentBlock>,
        ) -> Result<(), agent_client_protocol::Error> {
            Ok(())
        }

        fn read_update(
            &mut self,
        ) -> BoxFuture<'_, Result<TurnUpdate, agent_client_protocol::Error>> {
            let next = self.0.take();
            Box::pin(async move {
                match next {
                    Some(update) => Ok(update),
                    None => std::future::pending().await,
                }
            })
        }

        fn cancel_handle(&self) -> CancelHandle {
            unreachable!("`run_turn` never cancels the session it drives")
        }

        fn is_hosted(&self) -> bool {
            true
        }
    }

    /// [`Ungated`], noting whether the turn was answered.
    #[derive(Default)]
    struct Answering(std::sync::atomic::AtomicBool);

    impl TurnGate for Answering {
        fn hand_over_then(
            &self,
            send: &mut dyn FnMut() -> Result<(), agent_client_protocol::Error>,
        ) -> Result<Handoff, agent_client_protocol::Error> {
            Ungated.hand_over_then(send)
        }

        fn gone(&self) -> BoxFuture<'_, ()> {
            Box::pin(std::future::pending())
        }

        fn answered(&self) {
            self.0.store(true, Ordering::SeqCst);
        }

        fn hand_steer(&self, _: &QueuedReply) -> Option<PromptAnswer> {
            None
        }

        fn steer_settled(&self) -> bool {
            true
        }

        fn steer_handed_back(&self, _: &QueuedReply, _: PromptAnswer) -> bool {
            false
        }
    }

    /// Unanswered, the turn would still read as held by the agent while its failure is
    /// recorded, and an exit report arriving then would end it a second time.
    #[tokio::test(start_paused = true)]
    async fn a_turn_whose_exit_report_never_came_is_answered() {
        let (state, _events) = harness(vec![("stub".to_string(), failing_runner())]);
        let transcript = Arc::new(Transcript::held(Vec::new()));
        let hung_up = agent_client_protocol::Error::internal_error()
            .data(json!({"reason": agent_client_protocol::INCOMING_TRANSPORT_CLOSED_REASON}));
        let mut session = HungUp(Some(TurnUpdate::Failed(hung_up)));
        let gate = Answering::default();

        let ended = run_turn(
            &DaemonSink {
                session_id: "stub:hung-up",
                transcript: &transcript,
                state: &state,
            },
            &mut session,
            &[v2::ContentBlock::from("hi")],
            &mut no_steers(),
            &mut OwnTurns::default(),
            &gate,
            state.shutdown.admitting(),
        )
        .await;

        assert!(ended.is_err());
        assert!(gate.0.load(Ordering::SeqCst), "the turn was never answered");
    }

    #[tokio::test]
    async fn a_handed_over_turn_end_does_not_end_a_prompted_turn() {
        let (state, _events) = harness(vec![("stub".to_string(), failing_runner())]);
        let transcript = Arc::new(Transcript::held(Vec::new()));
        let mut session = ScriptedSession::new(vec![
            TurnUpdate::HandedOver(Ok(StopReason::EndTurn)),
            ScriptedSession::ended(StopReason::Cancelled),
        ]);
        let ended = run_turn(
            &DaemonSink {
                session_id: "stub:steered",
                transcript: &transcript,
                state: &state,
            },
            &mut session,
            &[v2::ContentBlock::from("cut in")],
            &mut no_steers(),
            &mut OwnTurns::default(),
            &Ungated,
            state.shutdown.admitting(),
        )
        .await
        .expect("the scripted turn runs to its end");
        assert_eq!(ended, StopReason::Cancelled);
    }

    /// The turn's end is history, not just live state: it is recorded as an
    /// entry from the same arm that broadcasts the turn's end, so a reloaded
    /// client groups a restored transcript into the turns a live one saw.
    ///
    #[tokio::test]
    async fn a_turn_records_its_end_as_the_last_entry_of_the_turn_it_ends() {
        let (state, _events) = harness(vec![("stub".to_string(), failing_runner())]);
        let session_id = "stub:turns";
        let transcript = Arc::new(Transcript::held(Vec::new()));
        let mut session = ScriptedSession::new(vec![
            ScriptedSession::says(SessionUpdate::AgentMessageChunk(chunk("first", "m1"))),
            ScriptedSession::ended(StopReason::EndTurn),
            ScriptedSession::says(SessionUpdate::AgentMessageChunk(chunk("second", "m2"))),
            ScriptedSession::ended(StopReason::Cancelled),
        ]);

        for prompt in ["hi", "again"] {
            let reason = run_turn(
                &DaemonSink {
                    session_id,
                    transcript: &transcript,
                    state: &state,
                },
                &mut session,
                &[v2::ContentBlock::from(prompt)],
                &mut no_steers(),
                &mut OwnTurns::default(),
                &Ungated,
                state.shutdown.admitting(),
            )
            .await
            .expect("the scripted turn runs to its end");
            crate::turn_end::record_ending(
                &state,
                session_id,
                &transcript,
                &crate::turn_end::Ending::Stopped(reason),
            )
            .await;
        }

        let entries = transcript.lock().await.clone();
        let shape: Vec<(uniji_protocol::entry::TurnIndex, entry::EntryBody)> = entries
            .iter()
            .map(|entry| (entry.turn, entry.body.clone()))
            .collect();

        assert_eq!(
            shape,
            vec![
                (0, agent("m1", "first")),
                (0, turn_end("end_turn")),
                (1, agent("m2", "second")),
                (1, turn_end("cancelled")),
            ],
            "each turn's end closes the turn it ended, and carries that turn's own stop reason"
        );
    }

    #[tokio::test]
    async fn an_update_the_sdk_cannot_type_is_kept_as_unknown_with_its_payload() {
        let raw = json!({"sessionUpdate": "hologram", "x": 1});
        let entries = turns(vec![
            ScriptedSession::says(SessionUpdate::AgentMessageChunk(chunk("first", "m1"))),
            TurnUpdate::Unknown(raw.clone()),
            ScriptedSession::ended(StopReason::EndTurn),
        ])
        .await;

        let shape: Vec<(uniji_protocol::entry::TurnIndex, entry::EntryBody)> = entries
            .into_iter()
            .map(|entry| (entry.turn, entry.body))
            .collect();
        assert_eq!(
            shape,
            [
                (0, agent("m1", "first")),
                (
                    0,
                    entry::EntryBody::Unknown(entry::UnknownBody::relayed(raw))
                ),
                (0, turn_end("end_turn")),
            ]
        );
    }

    #[tokio::test]
    async fn a_skill_call_opens_to_the_file_its_update_names_and_keeps_it() {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let path = dir.path().join("SKILL.md");
        std::fs::write(&path, "---\nname: proofread\n---\n\n# Proofread\n").expect("writes");
        let meta = json!({"jetbrains": {"air": {"skill": {"name": "proofread", "path": path}}}});
        let entries = turns(vec![
            ScriptedSession::says(SessionUpdate::ToolCall(AcpToolCall::new(
                "toolu_1",
                "Load skill",
            ))),
            ScriptedSession::says(SessionUpdate::ToolCallUpdate(
                ToolCallUpdate::new(
                    "toolu_1",
                    ToolCallUpdateFields::new().title("Load skill: proofread".to_string()),
                )
                .meta(meta.as_object().cloned().unwrap_or_default()),
            )),
            ScriptedSession::says(SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
                "toolu_1",
                ToolCallUpdateFields::new().status(AcpToolCallStatus::Completed),
            ))),
            ScriptedSession::ended(StopReason::EndTurn),
        ])
        .await;

        let wire = serde_json::to_value(&entries[0].body).expect("serializes");
        assert_eq!(wire["status"], "completed");
        assert_eq!(
            wire["content"],
            json!([{"type": "content", "content": {"type": "text", "text": "# Proofread\n"}}])
        );
    }

    #[tokio::test]
    async fn a_terminal_is_recorded_before_the_call_naming_it_and_its_output_appended() {
        let entries = turns(vec![
            TurnUpdate::Unknown(json!({
                "sessionUpdate": "terminal_update", "terminalId": "term_1", "command": "ls"
            })),
            ScriptedSession::says(SessionUpdate::ToolCall(
                AcpToolCall::new("call_1", "Run ls").content(vec![ToolCallContent::Terminal(
                    agent_client_protocol::v1::schema::Terminal::new("term_1"),
                )]),
            )),
            TurnUpdate::Unknown(json!({
                "sessionUpdate": "terminal_output_chunk", "terminalId": "term_1", "data": "aGk="
            })),
            TurnUpdate::Unknown(json!({
                "sessionUpdate": "terminal_output_chunk", "terminalId": "term_1", "data": "eW8="
            })),
            ScriptedSession::ended(StopReason::EndTurn),
        ])
        .await;

        let bodies: Vec<Value> = entries
            .iter()
            .map(|entry| serde_json::to_value(&entry.body).expect("serializes"))
            .collect();
        assert_eq!(
            bodies[0],
            json!({
                "sessionUpdate": "terminal_update", "terminalId": "term_1",
                "command": "ls", "output": {"data": "aGl5bw=="}
            })
        );
        assert_eq!(bodies[1]["toolCallId"], "call_1");
        assert_eq!(bodies[1]["content"][0]["terminalId"], "term_1");
        assert_eq!(bodies[2]["sessionUpdate"], "_sh.uniji/turn_end");
        assert_eq!(bodies.len(), 3, "{bodies:#?}");
    }

    /// Runs one prompted turn per `Ended` in the script, through `run_turn`.
    async fn turns(script: Vec<TurnUpdate>) -> Vec<TranscriptEntry> {
        let (state, _events) = harness(vec![("stub".to_string(), failing_runner())]);
        let transcript = Arc::new(Transcript::held(Vec::new()));
        let count = script
            .iter()
            .filter(|update| matches!(update, TurnUpdate::Ended(_)))
            .count();
        let mut session = ScriptedSession::new(script);
        for _ in 0..count {
            let reason = run_turn(
                &DaemonSink {
                    session_id: "stub:turns",
                    transcript: &transcript,
                    state: &state,
                },
                &mut session,
                &[v2::ContentBlock::from("go")],
                &mut no_steers(),
                &mut OwnTurns::default(),
                &Ungated,
                state.shutdown.admitting(),
            )
            .await
            .expect("the scripted turn runs to its end");
            crate::turn_end::record_ending(
                &state,
                "stub:turns",
                &transcript,
                &crate::turn_end::Ending::Stopped(reason),
            )
            .await;
        }
        transcript.lock().await.clone()
    }

    #[tokio::test]
    async fn an_id_resumed_in_the_same_turn_appends_to_its_first_entry() {
        let entries = folded(vec![
            SessionUpdate::AgentMessageChunk(chunk("Hel", "m1")),
            SessionUpdate::ToolCall(AcpToolCall::new("call_1", "Read src/lib.rs")),
            SessionUpdate::AgentMessageChunk(chunk("Other.", "m2")),
            SessionUpdate::AgentMessageChunk(chunk("lo", "m1")),
        ])
        .await;

        assert_eq!(entries.len(), 3, "{entries:?}");
        assert_eq!(entries[0].body, agent_chunks("m1", &["Hel", "lo"]));
        assert_eq!(entries[2].body, agent("m2", "Other."));
    }

    #[tokio::test]
    async fn chunks_minting_a_fresh_id_each_fold_into_one_entry_per_run() {
        let entries = folded(vec![
            SessionUpdate::AgentMessageChunk(chunk("I'll", "m_a")),
            SessionUpdate::AgentMessageChunk(chunk(" check", "m_b")),
            SessionUpdate::ToolCall(AcpToolCall::new("call_1", "Read src/lib.rs")),
            SessionUpdate::AgentThoughtChunk(chunk("The", "t_a")),
            SessionUpdate::AgentThoughtChunk(chunk(" user", "t_b")),
            SessionUpdate::AgentMessageChunk(chunk("I'm", "m_c")),
            SessionUpdate::AgentMessageChunk(chunk(" **Auto**", "m_d")),
        ])
        .await;

        let bodies: Vec<entry::EntryBody> = entries.into_iter().map(|e| e.body).collect();
        assert_eq!(bodies.len(), 4, "{bodies:?}");
        assert_eq!(bodies[0], agent_chunks("m_a", &["I'll", " check"]));
        assert_eq!(bodies[2], thought_chunks("t_a", &["The", " user"]));
        assert_eq!(bodies[3], agent_chunks("m_c", &["I'm", " **Auto**"]));
    }

    #[tokio::test]
    async fn an_id_reused_in_a_later_turn_gets_a_minted_id() {
        let entries = turns(vec![
            ScriptedSession::says(SessionUpdate::AgentMessageChunk(chunk("first", "m1"))),
            ScriptedSession::ended(StopReason::EndTurn),
            ScriptedSession::says(SessionUpdate::AgentThoughtChunk(chunk("hmm", "m1"))),
            ScriptedSession::says(SessionUpdate::AgentMessageChunk(chunk("sec", "m1"))),
            ScriptedSession::says(SessionUpdate::AgentMessageChunk(chunk("ond", "m1"))),
            ScriptedSession::ended(StopReason::EndTurn),
        ])
        .await;

        let bodies: Vec<entry::EntryBody> = entries.into_iter().map(|e| e.body).collect();
        assert_eq!(
            bodies,
            [
                agent("m1", "first"),
                turn_end("end_turn"),
                thought("m1", "hmm"),
                agent_chunks("msg-4", &["sec", "ond"]),
                turn_end("end_turn"),
            ]
        );
    }

    #[tokio::test]
    async fn a_message_and_a_thought_sharing_an_id_keep_it() {
        let entries = folded(vec![
            SessionUpdate::AgentMessageChunk(chunk("said", "m1")),
            SessionUpdate::AgentThoughtChunk(chunk("hmm", "m1")),
        ])
        .await;

        let bodies: Vec<entry::EntryBody> = entries.into_iter().map(|e| e.body).collect();
        assert_eq!(bodies, [agent("m1", "said"), thought("m1", "hmm")]);
    }

    #[tokio::test]
    async fn a_call_updated_in_a_later_turn_stays_one_entry() {
        let entries = turns(vec![
            ScriptedSession::says(SessionUpdate::ToolCall(
                AcpToolCall::new("call_1", "Run the tests").status(AcpToolCallStatus::InProgress),
            )),
            ScriptedSession::ended(StopReason::EndTurn),
            ScriptedSession::says(SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
                "call_1",
                ToolCallUpdateFields::new().status(AcpToolCallStatus::Completed),
            ))),
            ScriptedSession::ended(StopReason::EndTurn),
        ])
        .await;

        let calls: Vec<(uniji_protocol::entry::TurnIndex, Value)> = entries
            .iter()
            .filter(|entry| is_call(entry))
            .map(|entry| (entry.turn, wire(entry)))
            .collect();
        assert_eq!(
            calls,
            [(
                0,
                json!({"sessionUpdate": "tool_call_update", "toolCallId": "call_1",
                       "title": "Run the tests", "kind": "other", "status": "completed"})
            )]
        );
    }

    #[tokio::test]
    async fn a_plan_revised_in_a_later_turn_patches_the_same_entry() {
        let plan = |status| {
            ScriptedSession::says(SessionUpdate::Plan(AcpPlan::new(vec![AcpPlanEntry::new(
                "read the fold",
                PlanEntryPriority::High,
                status,
            )])))
        };
        let entries = turns(vec![
            plan(PlanEntryStatus::Pending),
            ScriptedSession::ended(StopReason::EndTurn),
            plan(PlanEntryStatus::Completed),
            ScriptedSession::ended(StopReason::EndTurn),
        ])
        .await;

        let plans: Vec<Value> = entries
            .iter()
            .filter(|entry| matches!(entry.body, entry::EntryBody::PlanUpdate(_)))
            .map(|entry| wire(entry)["plan"].clone())
            .collect();
        assert_eq!(
            plans,
            [json!({"type": "items", "planId": "plan-1", "entries": [
                {"content": "read the fold", "priority": "high", "status": "completed"}
            ]})]
        );
    }

    #[tokio::test]
    async fn a_removed_plan_is_patched_empty_then_removed_live_and_replays_without_the_removal() {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let (state, mut events) = crate::testing::harness_at(
            dir.path().to_path_buf(),
            vec![("stub".to_string(), failing_runner())],
        );
        let session_id = "stub:plan-removed";
        let transcript = Arc::new(Transcript::held(Vec::new()));
        let sink = DaemonSink {
            session_id,
            transcript: &transcript,
            state: &state,
        };
        let mut turn = TurnState::default();
        for update in [
            json!({"sessionUpdate": "plan_update",
                   "plan": {"type": "markdown", "planId": "p1", "content": "# Plan"}}),
            json!({"sessionUpdate": "plan_removed", "planId": "p1"}),
            json!({"sessionUpdate": "plan_removed", "planId": "unseen"}),
        ] {
            let update: SessionUpdate = serde_json::from_value(update).expect("an ACP update");
            handle_update(&sink, update.into(), &mut turn).await;
        }
        let mut live = Vec::new();
        while let Ok(sequenced) = events.try_recv() {
            live.push(sequenced);
        }

        let [announced, emptied, removed] = live.as_slice() else {
            panic!("expected three events, got {live:#?}");
        };
        assert!(matches!(announced.event, Event::TranscriptEntry(_)));
        assert!(matches!(
            &emptied.event,
            Event::TranscriptUpdate(patch)
                if patch.body.0.get("plan") == Some(&json!({"type": "items", "planId": "p1", "entries": []}))
        ));
        assert_eq!(
            removed.event,
            Event::PlanRemoved(entry::PlanRemovedNotification {
                session_id: session_id.to_string(),
                removed: v2::PlanRemoved::new("p1"),
            })
        );
        assert_eq!(removed.seq, None, "live only: no `sh.uniji/seq`");

        let file = std::fs::read_to_string(
            state
                .sessions_dir
                .join(crate::transcript::transcript_file_name(session_id)),
        )
        .expect("the session's records");
        let replayed: Vec<(Option<uniji_protocol::sequence::Seq>, Event)> =
            crate::transcript::replay_file(session_id, &file)
                .into_iter()
                .map(|replayed| (Some(replayed.seq), replayed.event))
                .collect();
        let sequenced: Vec<(Option<uniji_protocol::sequence::Seq>, Event)> = live
            .iter()
            .filter(|sequenced| sequenced.seq.is_some())
            .map(|sequenced| (sequenced.seq, sequenced.event.clone()))
            .collect();
        assert_eq!(
            sequenced.len(),
            2,
            "the plan's entry and its patch are records"
        );
        assert_eq!(
            replayed, sequenced,
            "a replay is the live stream's records: the emptied plan, and no `plan_removed`"
        );
    }

    /// The `_ => return` this fold replaces: a tool call never crossed the
    /// daemon boundary, so no client could render one.
    #[tokio::test]
    async fn a_tool_call_becomes_a_transcript_entry() {
        let entries = folded(vec![SessionUpdate::ToolCall(
            AcpToolCall::new("call_1", "Read src/lib.rs")
                .kind(ToolKind::Read)
                .status(AcpToolCallStatus::Pending),
        )])
        .await;

        assert_eq!(entries.len(), 1);
        assert!(is_call(&entries[0]), "a tool call is an entry now");
        let call = wire(&entries[0]);
        assert_eq!(call["toolCallId"], "call_1");
        assert_eq!(call["title"], "Read src/lib.rs");
        assert_eq!(call["kind"], "read");
        assert_eq!(call["status"], "pending");
    }

    /// An update names the *tool call*; the daemon maps that to the entry it
    /// minted and replaces the whole body. No second entry is created.
    #[tokio::test]
    async fn a_tool_call_update_mutates_the_entry_rather_than_adding_one() {
        let entries = folded(vec![
            SessionUpdate::ToolCall(
                AcpToolCall::new("call_1", "Read src/lib.rs").status(AcpToolCallStatus::Pending),
            ),
            SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
                "call_1",
                ToolCallUpdateFields::new().status(AcpToolCallStatus::Completed),
            )),
        ])
        .await;

        assert_eq!(entries.len(), 1, "the update mutates, it does not append");
        assert!(is_call(&entries[0]), "still a tool call");
        let call = wire(&entries[0]);
        assert_eq!(call["status"], "completed");
        assert_eq!(
            call["title"], "Read src/lib.rs",
            "a field the update did not name is carried forward, not blanked"
        );
    }

    /// Output and locations carry forward the same way, and are *replaced*
    /// rather than extended when an update does name them — ACP's own rule for
    /// its collections.
    #[tokio::test]
    async fn an_update_replaces_the_collections_it_names_and_keeps_the_rest() {
        let entries = folded(vec![
            SessionUpdate::ToolCall(
                AcpToolCall::new("call_1", "Read src/lib.rs")
                    .kind(ToolKind::Read)
                    .locations(vec![ToolCallLocation::new("/tmp/src/lib.rs")])
                    .content(vec!["first".to_string().into()]),
            ),
            SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
                "call_1",
                ToolCallUpdateFields::new().content(vec!["second".to_string().into()]),
            )),
        ])
        .await;

        let call = wire(&entries[0]);
        assert_eq!(
            call["content"],
            json!([{"type": "content", "content": {"type": "text", "text": "second"}}])
        );
        assert_eq!(call["locations"], json!([{"path": "/tmp/src/lib.rs"}]));
        assert_eq!(call["kind"], "read");
    }

    /// The carry-forward, pinned against the two fields whose *defaults* would
    /// otherwise hide a blanking bug: a blanked status reads `pending` and a
    /// blanked output reads empty, which is exactly what a fixture built from
    /// defaults produces either way. So the held body carries `in_progress` and
    /// real output, and the update under test names neither.
    #[tokio::test]
    async fn an_update_carries_forward_the_status_and_output_it_does_not_name() {
        let entries = folded(vec![
            SessionUpdate::ToolCall(
                AcpToolCall::new("call_1", "Run the tests")
                    .kind(ToolKind::Execute)
                    .status(AcpToolCallStatus::InProgress)
                    .content(vec!["12 passed".to_string().into()]),
            ),
            SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
                "call_1",
                ToolCallUpdateFields::new().title("Ran the tests".to_string()),
            )),
        ])
        .await;

        let call = wire(&entries[0]);
        assert_eq!(call["title"], "Ran the tests", "the one field it did name");
        assert_eq!(
            call["status"], "in_progress",
            "unnamed, so carried forward — not reset to the default `pending`"
        );
        assert_eq!(
            call["content"],
            json!([{"type": "content", "content": {"type": "text", "text": "12 passed"}}]),
            "unnamed, so carried forward — not blanked to an empty output"
        );
    }

    #[tokio::test]
    async fn a_calls_text_blocks_lift_into_one_item_on_separate_lines() {
        let entries = folded(vec![SessionUpdate::ToolCall(
            AcpToolCall::new("call_1", "Fetch a page")
                .kind(ToolKind::Fetch)
                .status(AcpToolCallStatus::Failed)
                .content(vec![
                    "partial result".to_string().into(),
                    "Request failed".to_string().into(),
                ]),
        )])
        .await;

        assert_eq!(
            wire(&entries[0])["content"],
            json!([{"type": "content", "content": {"type": "text",
                "text": "partial result\nRequest failed"}}])
        );
    }

    /// An update for a call the fold never saw opens an entry rather than
    /// vanishing — an adapter is free to send one, and dropping it is the
    /// silent-discard behaviour this fold exists to end.
    #[tokio::test]
    async fn an_update_for_an_unseen_call_still_lands() {
        let entries = folded(vec![SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
            "call_9",
            ToolCallUpdateFields::new()
                .title("Ran a command".to_string())
                .status(AcpToolCallStatus::InProgress),
        ))])
        .await;

        assert_eq!(entries.len(), 1);
        assert!(is_call(&entries[0]), "an unseen update opens a call");
        let call = wire(&entries[0]);
        assert_eq!(call["toolCallId"], "call_9");
        assert_eq!(call["title"], "Ran a command");
        assert_eq!(call["status"], "in_progress");
    }

    /// The interleaving the whole widening is for: a tool call between an agent
    /// message and its continuation must not capture the continuation.
    #[tokio::test]
    async fn a_tool_call_between_chunks_does_not_capture_the_continuation() {
        let entries = folded(vec![
            SessionUpdate::AgentMessageChunk(chunk("Reading ", "m1")),
            SessionUpdate::ToolCall(AcpToolCall::new("call_1", "Read src/lib.rs")),
            SessionUpdate::AgentMessageChunk(chunk("the file now.", "m1")),
        ])
        .await;

        assert_eq!(
            entries.len(),
            2,
            "the message is one entry, the call another"
        );
        assert_eq!(
            entries[0].body,
            agent_chunks("m1", &["Reading ", "the file now."])
        );
        assert!(is_call(&entries[1]));
    }

    /// A v1 chunk's own id names its message; one without gets one minted from
    /// the entry it opened.
    #[tokio::test]
    async fn idless_chunks_get_a_minted_message_id() {
        let entries = folded(vec![
            SessionUpdate::AgentMessageChunk(idless("Hello")),
            SessionUpdate::ToolCall(AcpToolCall::new("call_1", "Read src/lib.rs")),
            SessionUpdate::AgentThoughtChunk(idless("hmm")),
            SessionUpdate::AgentMessageChunk(chunk("Bye", "m7")),
        ])
        .await;

        let ids: Vec<Option<String>> = entries
            .iter()
            .map(|entry| entry.body.acp_id().map(|(_, id)| id))
            .collect();
        assert_eq!(
            ids,
            [
                Some("msg-1".to_string()),
                Some("call_1".to_string()),
                Some("msg-3".to_string()),
                Some("m7".to_string()),
            ]
        );
    }

    /// The fold keeps text, links and text resources; an image it is handed unlinked is dropped.
    #[tokio::test]
    async fn a_chunk_keeps_its_link_and_drops_its_image() {
        let link = ContentBlock::ResourceLink(
            agent_client_protocol::v1::schema::ResourceLink::new("a.png", "file:///tmp/a.png"),
        );
        let image = ContentBlock::Image(agent_client_protocol::v1::schema::ImageContent::new(
            "AAAA",
            "image/png",
        ));
        let entries = folded(vec![
            SessionUpdate::AgentMessageChunk(chunk("see ", "m1")),
            SessionUpdate::AgentMessageChunk(ContentChunk::new(image).message_id("m1")),
            SessionUpdate::AgentMessageChunk(ContentChunk::new(link).message_id("m1")),
        ])
        .await;

        assert_eq!(entries.len(), 1, "{entries:?}");
        assert_eq!(
            wire(&entries[0])["content"],
            json!([
                {"type": "text", "text": "see "},
                {"type": "resource_link", "name": "a.png", "uri": "file:///tmp/a.png"}
            ])
        );
    }

    #[tokio::test]
    async fn a_chunk_keeps_a_text_resource_and_drops_an_unlinked_blob() {
        let resource = |contents: serde_json::Value| -> ContentBlock {
            serde_json::from_value(json!({"type": "resource", "resource": contents}))
                .expect("a resource block")
        };
        let text = json!({"uri": "file:///t/a.rs", "text": "fn main() {}"});
        let entries = folded(vec![
            SessionUpdate::AgentMessageChunk(
                ContentChunk::new(resource(text.clone())).message_id("m1"),
            ),
            SessionUpdate::AgentMessageChunk(
                ContentChunk::new(resource(json!({"uri": "file:///t/a.pdf", "blob": "AAAA"})))
                    .message_id("m1"),
            ),
        ])
        .await;

        assert_eq!(entries.len(), 1, "{entries:?}");
        assert_eq!(
            wire(&entries[0])["content"],
            json!([{"type": "resource", "resource": text}])
        );
    }

    #[tokio::test]
    async fn chunks_without_a_message_id_fold_into_one_message() {
        let entries = folded(vec![
            SessionUpdate::AgentMessageChunk(idless("Here is ")),
            SessionUpdate::AgentMessageChunk(idless("**bold** and\n\n")),
            SessionUpdate::AgentMessageChunk(idless("```ts\nconst x = 1;\n```\n")),
        ])
        .await;

        assert_eq!(
            entries.len(),
            1,
            "one message, not one per chunk; got {entries:?}"
        );
        assert_eq!(
            entries[0].body,
            agent_chunks(
                "msg-1",
                &["Here is ", "**bold** and\n\n", "```ts\nconst x = 1;\n```\n"]
            ),
            "the chunks are blocks of one entry, not one entry per chunk"
        );
    }

    #[tokio::test]
    async fn thought_chunks_without_a_message_id_fold_into_one_thought() {
        let entries = folded(vec![
            SessionUpdate::AgentThoughtChunk(idless("weighing ")),
            SessionUpdate::AgentThoughtChunk(idless("the options")),
        ])
        .await;

        assert_eq!(entries.len(), 1);
        assert_eq!(
            entries[0].body,
            thought_chunks("msg-1", &["weighing ", "the options"])
        );
    }

    /// The counterpart of `a_tool_call_between_chunks_does_not_capture_the_continuation`:
    /// same script, no ids, opposite outcome.
    #[tokio::test]
    async fn a_tool_call_ends_a_run_that_has_no_id_to_resume() {
        let entries = folded(vec![
            SessionUpdate::AgentMessageChunk(idless("Reading the file.")),
            SessionUpdate::ToolCall(AcpToolCall::new("call_1", "Read src/lib.rs")),
            SessionUpdate::AgentMessageChunk(idless("It defines one function.")),
        ])
        .await;

        assert!(
            entries.len() == 3
                && entries[0].body == agent("msg-1", "Reading the file.")
                && is_call(&entries[1])
                && entries[2].body == agent("msg-3", "It defines one function."),
            "prose either side of a call reads as two blocks, in arrival order; got {entries:?}"
        );
    }

    /// The rule is "anything outside the two streams", not a list of one.
    #[tokio::test]
    async fn a_plan_ends_a_run_that_has_no_id_to_resume() {
        let entries = folded(vec![
            SessionUpdate::AgentMessageChunk(idless("Planning.")),
            SessionUpdate::Plan(AcpPlan::new(vec![])),
            SessionUpdate::AgentMessageChunk(idless("Done planning.")),
        ])
        .await;

        assert_eq!(entries.len(), 3, "got {entries:?}");
        assert!(matches!(entries[1].body, entry::EntryBody::PlanUpdate(_)));
    }

    /// Driven through `run_turn` because the fold fixture cannot reach a
    /// turn's end.
    #[tokio::test]
    async fn a_turn_end_closes_a_run_that_has_no_id() {
        let (state, _events) = harness(vec![("stub".to_string(), failing_runner())]);
        let session_id = "stub:idless-turns";
        let transcript = Arc::new(Transcript::held(Vec::new()));
        let mut session = ScriptedSession::new(vec![
            ScriptedSession::says(SessionUpdate::AgentMessageChunk(idless("first"))),
            ScriptedSession::ended(StopReason::EndTurn),
            ScriptedSession::says(SessionUpdate::AgentMessageChunk(idless("second"))),
            ScriptedSession::ended(StopReason::EndTurn),
        ]);

        for prompt in ["hi", "again"] {
            let reason = run_turn(
                &DaemonSink {
                    session_id,
                    transcript: &transcript,
                    state: &state,
                },
                &mut session,
                &[v2::ContentBlock::from(prompt)],
                &mut no_steers(),
                &mut OwnTurns::default(),
                &Ungated,
                state.shutdown.admitting(),
            )
            .await
            .expect("the scripted turn runs to its end");
            crate::turn_end::record_ending(
                &state,
                session_id,
                &transcript,
                &crate::turn_end::Ending::Stopped(reason),
            )
            .await;
        }

        let messages: Vec<String> = transcript
            .lock()
            .await
            .iter()
            .filter_map(said)
            .map(|(_, text)| text)
            .collect();

        assert_eq!(
            messages,
            vec!["first".to_string(), "second".to_string()],
            "two turns are two messages, never one entry spanning both"
        );
    }

    /// Reasoning is tracked apart from the message, so a thought landing
    /// mid-message ends neither.
    #[tokio::test]
    async fn a_thought_between_chunks_does_not_end_the_message() {
        let entries = folded(vec![
            SessionUpdate::AgentMessageChunk(chunk("Reading ", "m1")),
            SessionUpdate::AgentThoughtChunk(chunk("hmm, ", "t1")),
            SessionUpdate::AgentMessageChunk(chunk("the file now.", "m1")),
            SessionUpdate::AgentThoughtChunk(chunk("that reads fine.", "t1")),
        ])
        .await;

        assert_eq!(entries.len(), 2);
        assert_eq!(
            entries[0].body,
            agent_chunks("m1", &["Reading ", "the file now."])
        );
        assert_eq!(
            entries[1].body,
            thought_chunks("t1", &["hmm, ", "that reads fine."])
        );
    }

    /// The same with no ids: neither stream interposes on the other, so the
    /// fallback survives the interleaving the id-carrying path does.
    #[tokio::test]
    async fn an_idless_thought_between_idless_chunks_ends_neither() {
        let entries = folded(vec![
            SessionUpdate::AgentMessageChunk(idless("Reading ")),
            SessionUpdate::AgentThoughtChunk(idless("hmm, ")),
            SessionUpdate::AgentMessageChunk(idless("the file now.")),
            SessionUpdate::AgentThoughtChunk(idless("that reads fine.")),
        ])
        .await;

        assert_eq!(entries.len(), 2, "got {entries:?}");
        assert_eq!(
            entries[0].body,
            agent_chunks("msg-1", &["Reading ", "the file now."])
        );
        assert_eq!(
            entries[1].body,
            thought_chunks("msg-2", &["hmm, ", "that reads fine."])
        );
    }

    /// A user message chunk before any agent output is an adapter echoing back
    /// the prompt `ipc.rs` already recorded, so translating it here would put
    /// the same prompt in the transcript twice. It takes the warn-once path
    /// instead — audible, but never a second entry.
    #[tokio::test]
    async fn an_echoed_user_message_chunk_is_audible_but_records_nothing() {
        let update = SessionUpdate::UserMessageChunk(chunk("hi", "u1"));
        assert_eq!(
            update_variant(&update),
            "user_message_chunk",
            "the drop is named on the warn path, not silent"
        );

        let entries = folded(vec![update]).await;
        assert!(
            entries.is_empty(),
            "ipc.rs is the daemon's only writer of user prompts; got {entries:?}"
        );
    }

    /// After agent output, a user message is one the agent relays — a replayed
    /// session's next prompt — so it is recorded inside the running turn, its
    /// chunks streaming into one entry, and the reasoning after it opens a
    /// fresh thought rather than continuing the one above it.
    #[tokio::test]
    async fn a_user_message_after_agent_output_is_recorded_in_the_turn() {
        let entries = folded(vec![
            SessionUpdate::AgentThoughtChunk(idless("t")),
            SessionUpdate::AgentMessageChunk(idless("a")),
            SessionUpdate::UserMessageChunk(idless("second")),
            SessionUpdate::UserMessageChunk(idless(" prompt")),
            SessionUpdate::AgentThoughtChunk(idless("u")),
            SessionUpdate::AgentMessageChunk(idless("b")),
        ])
        .await;

        assert!(entries.iter().all(|e| e.turn == 0), "{entries:?}");
        let bodies: Vec<entry::EntryBody> = entries.into_iter().map(|e| e.body).collect();
        assert_eq!(
            bodies,
            [
                thought("msg-1", "t"),
                agent("msg-2", "a"),
                user_chunks("msg-3", &["second", " prompt"]),
                thought("msg-4", "u"),
                agent("msg-5", "b"),
            ]
        );
    }

    /// Real ACP JSON, in ACP's own camelCase, exactly as an adapter puts it on
    /// the wire — decoded through the SDK's own `Deserialize`, never
    /// hand-built in Rust. A fixture built in Rust would test the daemon's
    /// understanding of ACP, not ACP itself.
    fn acp_fixture_updates() -> Vec<SessionUpdate> {
        let raw = std::fs::read_to_string(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("tests/fixtures/acp/tool-call-lifecycle.json"),
        )
        .expect("the fixture is checked in");
        serde_json::from_str(&raw).expect("the SDK decodes its own wire format")
    }

    /// The mapping obligation, made visible.
    ///
    /// This test decodes real ACP v1 JSON through the SDK's own `Deserialize`
    /// and the daemon's actual [`handle_update`], and pins the v2 items
    /// that come out. A failure here after a
    /// `cargo update -p agent-client-protocol-schema` is the test working, not
    /// breaking.
    #[tokio::test]
    async fn the_acp_tool_call_lifecycle_lifts_into_v2_items() {
        let entries = folded(acp_fixture_updates()).await;

        let kinds: Vec<&str> = entries
            .iter()
            .map(|entry| entry.body.session_update())
            .collect();
        assert_eq!(
            kinds,
            [
                "agent_message",
                "tool_call_update",
                "tool_call_update",
                "plan_update"
            ],
            "one message, two tool calls, and the plan; the diff is inside the first call"
        );

        assert_eq!(
            entries[0].body,
            agent_chunks("m1", &["Reading ", "the file now."]),
            "the message survives a tool call landing inside it"
        );

        let first = wire(&entries[1]);
        assert_eq!(first["toolCallId"], "call_1");
        assert_eq!(first["kind"], "read");
        assert_eq!(first["status"], "completed", "the last update wins");
        assert_eq!(
            first["content"][0],
            json!({"type": "content", "content": {"type": "text", "text": "fn main() {}"}})
        );
        assert_eq!(first["content"][1]["type"], "diff");
        assert_eq!(
            first["content"][1]["changes"],
            json!([{"operation": "modify", "path": "/tmp/project/src/lib.rs", "fileType": "text"}])
        );
        let patch = first["content"][1]["patch"]["text"]
            .as_str()
            .expect("the diff carries a patch");
        assert!(
            patch.starts_with("diff --git /tmp/project/src/lib.rs /tmp/project/src/lib.rs\n"),
            "{patch}"
        );
        assert!(
            patch.ends_with(" fn main() {\n-    old();\n+    new();\n }\n"),
            "{patch}"
        );
        assert_eq!(
            first["locations"],
            json!([{"path": "/tmp/project/src/lib.rs"}])
        );
        assert_eq!(
            first["title"], "Read src/lib.rs",
            "a field no update named carried forward"
        );

        let second = wire(&entries[2]);
        assert_eq!(
            second["kind"], "other",
            "an unheard-of kind degrades rather than failing the entry"
        );
        assert_eq!(
            second["status"], "pending",
            "ACP v1's schema defaults an unrecognised status to `pending` on decode \
             (`DefaultOnError`), before the fold ever runs"
        );

        assert_eq!(
            wire(&entries[3])["plan"],
            json!({"type": "items", "planId": "plan-4", "entries": [
                {"content": "step one", "priority": "high", "status": "pending"}
            ]})
        );
    }

    #[tokio::test]
    async fn a_write_over_an_existing_file_reaches_the_wire_as_a_modify() {
        let entries = folded(vec![SessionUpdate::ToolCall(
            AcpToolCall::new("call_1", "Write a.rs")
                .kind(ToolKind::Edit)
                .content(vec![ToolCallContent::Diff(
                    AcpDiff::new("/tmp/a.rs", "new\n").old_text(""),
                )]),
        )])
        .await;

        let call = wire(&entries[0]);
        assert_eq!(
            call["content"],
            json!([{
                "type": "diff",
                "changes": [{"operation": "modify", "path": "/tmp/a.rs", "fileType": "text"}],
                "patch": {
                    "format": "git_patch",
                    "text": "diff --git /tmp/a.rs /tmp/a.rs\n--- /tmp/a.rs\n+++ /tmp/a.rs\n@@ -0,0 +1 @@\n+new\n"
                }
            }]),
            "the file existed, empty: its patch starts from line zero yet is no add"
        );
    }

    #[tokio::test]
    async fn a_tool_calls_diff_is_in_its_content_not_an_entry_of_its_own() {
        let entries = folded(vec![SessionUpdate::ToolCall(
            AcpToolCall::new("call_1", "Write a.rs")
                .kind(ToolKind::Edit)
                .content(vec![ToolCallContent::Diff(AcpDiff::new(
                    "/tmp/a.rs",
                    "a\n",
                ))]),
        )])
        .await;

        assert_eq!(entries.len(), 1, "{entries:?}");
        let call = wire(&entries[0]);
        assert_eq!(
            call["content"],
            json!([{
                "type": "diff",
                "changes": [{"operation": "add", "path": "/tmp/a.rs", "fileType": "text"}],
                "patch": {
                    "format": "git_patch",
                    "text": "diff --git /tmp/a.rs /tmp/a.rs\nnew file mode 100644\n--- /dev/null\n+++ /tmp/a.rs\n@@ -0,0 +1 @@\n+a\n"
                }
            }])
        );
    }

    /// ACP's content array is a complete replacement, so a revised diff
    /// replaces the one before it rather than joining it.
    #[tokio::test]
    async fn a_re_sent_diff_replaces_the_calls_content() {
        let diff =
            |new: &str| ToolCallContent::Diff(AcpDiff::new("/tmp/a.rs", new).old_text("a\n"));
        let entries = folded(vec![
            SessionUpdate::ToolCall(
                AcpToolCall::new("call_1", "Edit a.rs")
                    .kind(ToolKind::Edit)
                    .status(AcpToolCallStatus::InProgress)
                    .content(vec![diff("b\n")]),
            ),
            SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
                "call_1",
                ToolCallUpdateFields::new()
                    .status(AcpToolCallStatus::Completed)
                    .content(vec![diff("c\n")]),
            )),
        ])
        .await;

        assert_eq!(entries.len(), 1, "{entries:?}");
        let content = wire(&entries[0])["content"].clone();
        assert_eq!(content.as_array().map(Vec::len), Some(1), "{content}");
        let patch = content[0]["patch"]["text"].as_str().unwrap_or_default();
        assert!(patch.ends_with("-a\n+c\n"), "{patch}");
    }

    /// An update that changes nothing sends no patch at all, not a
    /// patch carrying only the call's id.
    #[tokio::test]
    async fn an_unchanged_update_emits_nothing() {
        let call = AcpToolCall::new("call_1", "Read a.rs")
            .kind(ToolKind::Read)
            .status(AcpToolCallStatus::InProgress);
        let (entries, events) = fold_publishing(
            &mut TurnState::default(),
            vec![
                SessionUpdate::ToolCall(call.clone()),
                SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
                    "call_1",
                    ToolCallUpdateFields::new().status(AcpToolCallStatus::InProgress),
                )),
                SessionUpdate::ToolCall(call),
            ],
        )
        .await;

        assert_eq!(entries.len(), 1, "{entries:?}");
        let updates = events
            .iter()
            .filter(|event| matches!(event, Event::TranscriptUpdate(_)))
            .count();
        assert_eq!(updates, 0, "{events:?}");
    }

    /// ACP v1 plans carry no id: the session has one plan, and a revision
    /// patches it where it was first announced.
    #[tokio::test]
    async fn a_revised_plan_patches_the_sessions_one_plan_entry() {
        let plan = |status| {
            SessionUpdate::Plan(AcpPlan::new(vec![AcpPlanEntry::new(
                "read the fold",
                PlanEntryPriority::High,
                status,
            )]))
        };
        let entries = folded(vec![
            plan(PlanEntryStatus::Pending),
            SessionUpdate::AgentMessageChunk(idless("Reading.")),
            plan(PlanEntryStatus::Completed),
        ])
        .await;

        assert_eq!(entries.len(), 2, "{entries:?}");
        assert_eq!(
            wire(&entries[0])["plan"],
            json!({"type": "items", "planId": "plan-1", "entries": [
                {"content": "read the fold", "priority": "high", "status": "completed"}
            ]})
        );
    }

    #[test]
    fn a_permission_entry_carries_the_call_as_its_subject() {
        let request = RequestPermissionRequest::new(
            "acp-1",
            ToolCallUpdate::new(
                "call_2",
                ToolCallUpdateFields::new()
                    .title("Write a.rs".to_string())
                    .kind(ToolKind::Edit)
                    .locations(vec![ToolCallLocation::new("/tmp/a.rs").line(3)])
                    .content(vec![ToolCallContent::Diff(AcpDiff::new(
                        "/tmp/a.rs",
                        "a\n",
                    ))]),
            ),
            vec![
                AcpPermissionOption::new("allow", "Allow", AcpPermissionOptionKind::AllowOnce),
                AcpPermissionOption::new("reject", "Reject", AcpPermissionOptionKind::RejectOnce),
            ],
        );

        let pending = recorded(&request, "perm-1");
        let held = serde_json::to_value(entry::EntryBody::Permission(pending.clone()))
            .expect("a body serialises");
        assert_eq!(held["permissionId"], "perm-1");
        assert_eq!(held["title"], "Write a.rs");
        assert_eq!(held["subject"]["type"], "tool_call");
        let call = &held["subject"]["toolCall"];
        assert_eq!(call["toolCallId"], "call_2");
        assert_eq!(call["kind"], "edit");
        assert_eq!(call["locations"], json!([{"path": "/tmp/a.rs", "line": 3}]));
        assert_eq!(call["content"][0]["type"], "diff");
        assert_eq!(
            held["options"],
            json!([
                {"optionId": "allow", "name": "Allow", "kind": "allow_once"},
                {"optionId": "reject", "name": "Reject", "kind": "reject_once"}
            ])
        );
        assert!(held.get("outcome").is_none(), "pending: {held}");

        let resolved = decided(
            pending,
            v2::RequestPermissionOutcome::Selected(v2::SelectedPermissionOutcome::new("allow")),
        );
        assert_eq!(
            resolved.outcome,
            Some(v2::RequestPermissionOutcome::Selected(
                v2::SelectedPermissionOutcome::new("allow")
            ))
        );
        assert!(resolved.decided_at.is_some());

        let untitled = RequestPermissionRequest::new(
            "acp-1",
            ToolCallUpdate::new("call_3", ToolCallUpdateFields::new()),
            vec![],
        );
        assert_eq!(recorded(&untitled, "perm-2").title, "");
    }

    fn recorded(request: &RequestPermissionRequest, permission_id: &str) -> entry::PermissionBody {
        let requested = requested_permission(request, None);
        pending_permission(&PermissionRequestedNotification {
            session_id: "s".to_string(),
            permission_id: permission_id.to_string(),
            title: requested.title,
            description: requested.description,
            subject: requested.subject,
            options: requested.options,
            meta: requested.meta,
        })
    }

    /// The request's `_meta` reaches the push and the entry unchanged.
    #[test]
    fn a_requests_meta_is_relayed_unchanged() {
        let Value::Object(meta) = json!({"vendor": {"trace": "t-1"}}) else {
            unreachable!("an object literal");
        };
        let request = RequestPermissionRequest::new(
            "acp-1",
            ToolCallUpdate::new("call_1", ToolCallUpdateFields::new()),
            vec![v1::PermissionOption::new(
                "allow",
                "Allow",
                v1::PermissionOptionKind::AllowOnce,
            )],
        )
        .meta(meta.clone());
        assert_eq!(
            requested_permission(&request, None).meta,
            Some(meta.clone())
        );
        assert_eq!(recorded(&request, "perm-1").meta, Some(meta));
    }

    /// The elicitation protocol page, § *Forms that are not raised*.
    #[tokio::test]
    async fn what_the_daemon_cannot_raise_is_refused_with_its_reason() {
        use agent_client_protocol::JsonRpcMessage;

        let (state, _events) = harness(vec![("stub".to_string(), failing_runner())]);
        let form = |params: Value| {
            OrderedForm::parse_message("elicitation/create", &params).expect("an elicitation")
        };
        let cases = [
            json!({"sessionId": "acp-1", "mode": "url", "message": "Sign in",
                "elicitationId": "e1", "url": "https://example.com"}),
            json!({"sessionId": "acp-1", "mode": "_vendor", "message": "Which?"}),
            json!({"sessionId": "acp-1", "mode": "form", "message": "Which?",
                "requestedSchema": {"type": "object",
                    "properties": {"where": {"type": "object"}}}}),
            json!({"requestId": 7, "mode": "form", "message": "Which?",
                "requestedSchema": {"type": "object",
                    "properties": {"ok": {"type": "boolean"}}}}),
        ];
        let mut outcomes = Vec::new();
        for params in cases {
            outcomes.push(match raisable_form(&state, "stub", 1, form(params)).await {
                Ok(_) => "raised".to_string(),
                Err(unraisable) => unraisable.reason(),
            });
        }
        assert_eq!(
            outcomes,
            [
                "elicitation mode `url` is not supported; only `form` is",
                "elicitation mode `_vendor` is not supported; only `form` is",
                "the form cannot be shown: property `where`",
                "elicitation scoped by `requestId` is not supported; only a session's is",
            ]
        );
    }

    /// ACP requires an option, so a request offering none is refused `-32602` and raises nothing.
    #[tokio::test]
    async fn a_request_with_no_options_is_refused_unraised() {
        let (state, mut events) = harness(vec![("stub".to_string(), failing_runner())]);
        let request = RequestPermissionRequest::new(
            "acp-1",
            ToolCallUpdate::new("call_1", ToolCallUpdateFields::new()),
            vec![],
        );
        let (told, agent) = std::sync::mpsc::channel();
        let open = OpenRequest::answered_by(Box::new(move |answer| {
            let _ = told.send(answer);
            Ok(())
        }));
        await_permission(state.clone(), "stub".to_string(), 1, request, open).await;
        assert_eq!(
            agent.try_recv(),
            Ok(Err(agent_client_protocol::Error::invalid_params()))
        );
        assert!(
            events.try_recv().is_err(),
            "a refused request publishes nothing"
        );
    }

    /// The elicitation protocol page, § `_sh.uniji/elicitation/requested`: the order is the
    /// agent's, and one the agent names itself stands.
    #[tokio::test]
    async fn a_form_is_raised_in_the_order_its_agent_asks() {
        use agent_client_protocol::JsonRpcMessage;

        let (state, _events) = harness(vec![("stub".to_string(), failing_runner())]);
        let properties = json!({"z": {"type": "boolean"}, "m": {"type": "boolean"},
            "a": {"type": "boolean"}});
        for (meta, order) in [
            (Value::Null, ["z", "m", "a"]),
            (json!({"sh.uniji/form": {"order": ["a"]}}), ["a", "z", "m"]),
        ] {
            let mut schema = json!({"type": "object", "properties": properties});
            if !meta.is_null() {
                schema["_meta"] = meta;
            }
            let params = json!({"sessionId": "acp-1", "mode": "form", "message": "Which?",
                "requestedSchema": schema});
            let form = OrderedForm::parse_message("elicitation/create", &params).expect("a form");
            let Ok(asked) = raisable_form(&state, "stub", 1, form).await else {
                panic!("raised");
            };
            assert!(asked.requested_schema.properties.keys().eq(order));
            assert_eq!(
                asked.requested_schema.meta.expect("marked")["sh.uniji/form"],
                json!({"order": order})
            );
        }
    }

    /// The reason is history too: recorded in the turn it ended, ahead of
    /// that turn's end.
    #[tokio::test]
    async fn a_failed_turn_records_an_error_before_its_end() {
        let (state, _events) = harness(vec![("stub".to_string(), failing_runner())]);
        let session_id = "stub:failed";
        let transcript = Arc::new(Transcript::held(Vec::new()));
        let mut session = ScriptedSession::new(vec![
            ScriptedSession::says(SessionUpdate::AgentMessageChunk(chunk("trying", "m1"))),
            TurnUpdate::Failed(agent_client_protocol::Error::internal_error()),
        ]);
        let failed = run_turn(
            &DaemonSink {
                session_id,
                transcript: &transcript,
                state: &state,
            },
            &mut session,
            &[v2::ContentBlock::from("hi")],
            &mut no_steers(),
            &mut OwnTurns::default(),
            &Ungated,
            state.shutdown.admitting(),
        )
        .await
        .expect_err("the scripted turn fails");

        crate::turn_end::record_ending(
            &state,
            session_id,
            &transcript,
            &crate::turn_end::Ending::Failed(failed.clone()),
        )
        .await;

        let entries = transcript.lock().await.clone();
        let shape: Vec<(uniji_protocol::entry::TurnIndex, Value)> = entries
            .iter()
            .map(|entry| (entry.turn, wire(entry)))
            .collect();
        assert_eq!(
            shape,
            [
                (
                    0,
                    serde_json::to_value(agent("m1", "trying")).expect("serialises")
                ),
                (
                    0,
                    json!({
                        "sessionUpdate": "_sh.uniji/error",
                        "message": failed.to_string(),
                        "code": "-32603",
                    })
                ),
                (
                    0,
                    json!({"sessionUpdate": "_sh.uniji/turn_end", "stopReason": "error"})
                ),
            ]
        );
    }

    /// Every entry the translation produces must survive a round trip through
    /// the daemon's own wire — the property a client on the other end depends on.
    #[tokio::test]
    async fn every_translated_entry_round_trips_through_the_daemons_wire() {
        for entry in folded(acp_fixture_updates()).await {
            let json = serde_json::to_value(&entry).expect("serialises");
            let back: TranscriptEntry = serde_json::from_value(json.clone()).expect("decodes");
            assert_eq!(back, entry, "round trip changed {json}");
            assert!(
                json["body"]["sessionUpdate"].is_string(),
                "the body is tagged and nested, never flattened"
            );
        }
    }

    /// The updates a real `claude-agent-acp` sent after answering the prompt:
    /// the wake its background command raised when it exited.
    fn recorded_wake_updates() -> Vec<SessionUpdate> {
        let raw = std::fs::read_to_string(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("tests/fixtures/acp/background-wake.tape.jsonl"),
        )
        .expect("the fixture is checked in");
        let lines: Vec<Value> = raw
            .lines()
            .skip(1)
            .map(|line| serde_json::from_str(line).expect("a tape line is JSON"))
            .collect();
        let answered = lines
            .iter()
            .position(|line| {
                line["kind"] == "response" && line["payload"]["result"]["stopReason"].is_string()
            })
            .expect("the tape answers its prompt");
        lines[answered + 1..]
            .iter()
            .filter(|line| line["method"] == "session/update")
            .map(|line| {
                serde_json::from_value::<SessionNotification>(line["payload"]["params"].clone())
                    .expect("the SDK decodes the recorded update")
                    .update
            })
            .collect()
    }

    #[test]
    fn a_recorded_wake_ends_on_its_last_usage_update_and_no_earlier() {
        let ends: Vec<(String, bool)> = recorded_wake_updates()
            .iter()
            .map(|update| (update_variant(update), ends_unprompted_turn(update)))
            .collect();

        assert_eq!(
            ends,
            [
                ("usage_update".to_string(), false),
                ("agent_message_chunk".to_string(), false),
                ("usage_update".to_string(), true),
            ]
        );
    }

    #[tokio::test]
    async fn a_spawned_adapter_is_told_its_socket_name_and_generation() {
        let dir = tempfile::tempdir().expect("tempdir");
        let seen = dir.path().join("seen");
        let command = format!(
            "sh -c 'printf \"%s %s %s\\n\" \"$UNIJI_SOCKET\" \"$UNIJI_ADAPTER\" \"$UNIJI_GENERATION\" >> {}'",
            seen.display()
        );
        let runner = command_runner(
            command,
            PathBuf::from("/tmp/uniji-declared.sock"),
            AdapterSpawn::Direct,
        );
        let (state, _events) = harness(vec![("echoer".to_string(), runner)]);

        for _ in 0..2 {
            let request = uniji_protocol::request::ClientRequest::NewSession(
                uniji_protocol::session::NewSessionRequest::default(),
            );
            assert!(
                crate::ipc::handle_request(request, &state).await.is_err(),
                "an adapter that exits before initialize fails its session"
            );
        }

        assert_eq!(
            std::fs::read_to_string(&seen).expect("the adapter ran"),
            "/tmp/uniji-declared.sock echoer 1\n/tmp/uniji-declared.sock echoer 2\n",
            "the respawn carries the next generation"
        );
    }

    async fn spawned_prompt_suggestion_env(env: &AdapterEnv, adapter: &str) -> String {
        let dir = tempfile::tempdir().expect("tempdir");
        let seen = dir.path().join("seen");
        let command = format!(
            "sh -c 'printf \"%s\" \"${{{}-unset}}\" > {}'",
            crate::adapter_env::FORCE_PROMPT_SUGGESTIONS,
            seen.display()
        );
        let runners = command_runners(
            &[AdvertisedAgent::new(adapter, command)],
            env,
            Path::new("/tmp/uniji-declared.sock"),
            &AdapterSpawn::Direct,
        );
        let (state, _events) = harness(runners);
        let request = uniji_protocol::request::ClientRequest::NewSession(
            uniji_protocol::session::NewSessionRequest::default(),
        );
        assert!(
            crate::ipc::handle_request(request, &state).await.is_err(),
            "an adapter that exits before initialize fails its session"
        );
        std::fs::read_to_string(&seen).expect("the adapter ran")
    }

    #[tokio::test]
    async fn force_prompt_suggestions_reaches_only_the_adapter_that_sets_it() {
        let forcing_claude = AdapterEnv::forcing_prompt_suggestions(["claude".to_string()]);
        let inherited = std::env::var(crate::adapter_env::FORCE_PROMPT_SUGGESTIONS)
            .unwrap_or_else(|_| "unset".to_string());

        assert_eq!(
            spawned_prompt_suggestion_env(&forcing_claude, "claude").await,
            "true"
        );
        assert_eq!(
            spawned_prompt_suggestion_env(&forcing_claude, "codex").await,
            inherited,
            "another adapter's environment is left as it was"
        );
        assert_eq!(
            spawned_prompt_suggestion_env(&AdapterEnv::default(), "claude").await,
            inherited,
            "off, the adapter's environment is left as it was"
        );
    }

    #[tokio::test]
    async fn an_adapter_that_dies_before_initialize_has_its_stderr_in_the_refusal() {
        let command = "sh -c 'echo no space left on device >&2; exit 1'".to_string();
        let runner = command_runner(
            command,
            PathBuf::from("/tmp/uniji-declared.sock"),
            AdapterSpawn::Direct,
        );
        let (state, _events) = harness(vec![("dying".to_string(), runner)]);

        let request = uniji_protocol::request::ClientRequest::NewSession(
            uniji_protocol::session::NewSessionRequest::default(),
        );
        let refusal = crate::ipc::handle_request(request, &state)
            .await
            .expect_err("an adapter that exits before initialize fails its session");

        assert!(
            format!("{refusal:?}").contains("no space left on device"),
            "got {refusal:?}"
        );
    }

    fn stub_token(servers: &[agent_client_protocol::v1::schema::McpServer]) -> String {
        let server = stdio_named(servers, "stub");
        assert_eq!(server.command, PathBuf::from("/tmp/uniji-extension.sock"));
        server.args[0].clone()
    }

    fn session_token(servers: &[agent_client_protocol::v1::schema::McpServer]) -> String {
        let server = stdio_named(servers, "uniji");
        assert_eq!(server.args, ["session-mcp"]);
        server
            .env
            .iter()
            .find(|variable| variable.name == uniji_server::SESSION_TOKEN_ENV)
            .expect("carries its token")
            .value
            .clone()
    }

    fn stdio_named<'a>(
        servers: &'a [agent_client_protocol::v1::schema::McpServer],
        name: &str,
    ) -> &'a agent_client_protocol::v1::schema::McpServerStdio {
        servers
            .iter()
            .find_map(|server| match server {
                agent_client_protocol::v1::schema::McpServer::Stdio(stdio)
                    if stdio.name == name =>
                {
                    Some(stdio)
                }
                _ => None,
            })
            .unwrap_or_else(|| panic!("no {name} server in {servers:?}"))
    }

    async fn fork_of(state: &Arc<SharedState>, session_id: &str) -> String {
        let forked = crate::ipc::handle_request(
            uniji_protocol::request::ClientRequest::Fork(
                uniji_protocol::session::ForkSessionRequest::new(session_id.to_string()),
            ),
            state,
        )
        .await
        .expect("forks");
        serde_json::from_value::<uniji_protocol::session::ForkSessionResponse>(forked)
            .expect("decodes")
            .session_id
            .to_string()
    }

    /// A close, a resume, and the prompt that binds the session again.
    fn rebound(session_id: &str) -> [uniji_protocol::request::ClientRequest; 3] {
        use uniji_protocol::prompt::{PromptRequest, PromptRequestExt};
        [
            uniji_protocol::request::ClientRequest::Close(
                uniji_protocol::session::CloseSessionRequest::new(session_id.to_string()),
            ),
            uniji_protocol::request::ClientRequest::Resume(
                uniji_protocol::session::ResumeSessionRequest {
                    system_prompt: None,
                    mcp_servers: None,
                    additional_directories: None,
                    session_id: session_id.to_string(),
                    replay_from: None,
                    config_options: Vec::new(),
                },
            ),
            uniji_protocol::request::ClientRequest::Prompt(PromptRequest::text(session_id, "go")),
        ]
    }

    #[tokio::test]
    async fn every_session_request_carries_the_extension_servers() {
        let forks = crate::testing::ForkLog::new();
        let loads = crate::testing::LoadLog::new();
        let (state, _events) = harness(vec![
            (
                "forker".to_string(),
                crate::testing::forking_stub_runner(
                    "acp",
                    crate::testing::cut_reader_packages()[1].clone(),
                    forks.clone(),
                ),
            ),
            (
                "loader".to_string(),
                crate::testing::loadable_stub_runner("load", loads.clone(), TraceLog::new()),
            ),
        ]);
        let stub = Arc::new(crate::extension::stub::StubExtension::default());
        state.extensions.link(vec![stub.clone()]);
        state
            .extensions
            .serve_at(PathBuf::from("/tmp/uniji-extension.sock"));
        let new_on = async |adapter: &str| {
            let created = crate::ipc::handle_request(
                uniji_protocol::request::ClientRequest::NewSession(
                    uniji_protocol::session::NewSessionRequest {
                        ..uniji_protocol::session::NewSessionRequest::default()
                    }
                    .with_adapter(adapter.to_string()),
                ),
                &state,
            )
            .await
            .expect("the adapter starts");
            serde_json::from_value::<uniji_protocol::session::NewSessionResponse>(created)
                .expect("decodes")
                .session_id
                .to_string()
        };

        let created = new_on("forker").await;
        let forked = fork_of(&state, &created).await;

        let loaded = new_on("loader").await;
        for request in rebound(&loaded) {
            crate::ipc::handle_request(request, &state)
                .await
                .expect("answered");
        }

        let opened = forks.servers();
        assert_eq!(opened.len(), 2, "{opened:?}");
        let loads = loads.servers();
        assert_eq!(loads.len(), 1, "{loads:?}");
        let tokens = [
            stub_token(&opened[0]),
            stub_token(&opened[1]),
            stub_token(&loads[0]),
        ];
        assert_ne!(tokens[0], tokens[1]);
        assert_ne!(tokens[1], tokens[2]);
        assert_eq!(stub.session_of(&tokens[0]), Some(created.clone()));
        assert_eq!(stub.session_of(&tokens[1]), Some(forked.clone()));
        assert_eq!(stub.session_of(&tokens[2]), Some(loaded.clone()));
        let session_tokens = state.extensions.session_tokens();
        assert_eq!(
            session_tokens.session(&session_token(&opened[0])),
            Some(created)
        );
        assert_eq!(
            session_tokens.session(&session_token(&opened[1])),
            Some(forked)
        );
        assert_eq!(
            session_tokens.session(&session_token(&loads[0])),
            Some(loaded.clone()),
            "the load's token is the later bind's, and outlives the close before it"
        );
        assert!(
            stub.calls().contains(&format!("closed {loaded}")),
            "{:?}",
            stub.calls()
        );
    }

    async fn servers_across_binds(off: &str, http: bool) -> Vec<Vec<(String, bool)>> {
        let forks = crate::testing::ForkLog::new();
        let loads = if http {
            crate::testing::LoadLog::taking_http_servers()
        } else {
            crate::testing::LoadLog::new()
        };
        let (state, _events) = harness(vec![
            (
                "forker".to_string(),
                crate::testing::forking_stub_runner(
                    "acp",
                    crate::testing::cut_reader_packages()[1].clone(),
                    forks.clone(),
                ),
            ),
            (
                "loader".to_string(),
                crate::testing::loadable_stub_runner("load", loads.clone(), TraceLog::new()),
            ),
        ]);
        state
            .extensions
            .turn_off(std::collections::BTreeSet::from([off.to_string()]));
        state.extensions.link(vec![Arc::new(
            crate::extension::stub::StubExtension::serving("other"),
        )]);
        state
            .extensions
            .serve_at(PathBuf::from("/tmp/uniji-extension.sock"));
        state.extensions.mount(vec![crate::mcp_http::HttpMount {
            server: crate::extension::SESSION_SERVER,
            path: crate::extension::SESSION_PATH,
            tokens: state.extensions.session_tokens().clone(),
            open: Arc::new(|_| Box::pin(async { anyhow::bail!("not reached") })),
        }]);
        state
            .extensions
            .serve_http_at("http://127.0.0.1:8450".to_string());
        let new_on = async |adapter: &str| {
            let created = crate::ipc::handle_request(
                uniji_protocol::request::ClientRequest::NewSession(
                    uniji_protocol::session::NewSessionRequest::default()
                        .with_adapter(adapter.to_string()),
                ),
                &state,
            )
            .await
            .expect("the adapter starts");
            serde_json::from_value::<uniji_protocol::session::NewSessionResponse>(created)
                .expect("decodes")
                .session_id
                .to_string()
        };
        let created = new_on("forker").await;
        fork_of(&state, &created).await;
        let loaded = new_on("loader").await;
        for request in rebound(&loaded) {
            crate::ipc::handle_request(request, &state)
                .await
                .expect("answered");
        }
        let bound = state.extensions.bound_session_servers(&loaded, http);
        forks
            .servers()
            .into_iter()
            .chain(loads.servers())
            .chain([bound])
            .map(|servers| {
                servers
                    .into_iter()
                    .map(|server| match server {
                        agent_client_protocol::v1::schema::McpServer::Http(server) => {
                            (server.name, true)
                        }
                        agent_client_protocol::v1::schema::McpServer::Stdio(server) => {
                            (server.name, false)
                        }
                        other => panic!("unexpected {other:?}"),
                    })
                    .collect()
            })
            .collect()
    }

    #[tokio::test]
    async fn a_server_turned_off_is_in_no_session_request_or_bind() {
        for http in [false, true] {
            for (off, left) in [("uniji", "other"), ("other", "uniji")] {
                let handed = servers_across_binds(off, http).await;
                assert_eq!(handed.len(), 4, "new, fork, load and a bind: {handed:?}");
                assert!(
                    handed
                        .iter()
                        .all(|servers| matches!(&servers[..], [(name, _)] if name == left)),
                    "{off} off, http {http}: {handed:?}"
                );
                // The forker takes no HTTP, and the stub offers none.
                let over_http: Vec<bool> = handed.iter().map(|servers| servers[0].1).collect();
                let endpoint = http && left == "uniji";
                assert_eq!(
                    over_http,
                    [false, false, endpoint, endpoint],
                    "{off} off, http {http}: {handed:?}"
                );
            }
        }
    }

    fn http_named<'a>(
        servers: &'a [agent_client_protocol::v1::schema::McpServer],
        name: &str,
    ) -> &'a agent_client_protocol::v1::schema::McpServerHttp {
        servers
            .iter()
            .find_map(|server| match server {
                agent_client_protocol::v1::schema::McpServer::Http(http) if http.name == name => {
                    Some(http)
                }
                _ => None,
            })
            .unwrap_or_else(|| panic!("no {name} HTTP server in {servers:?}"))
    }

    #[tokio::test]
    async fn an_agent_taking_http_gets_the_session_tools_as_an_endpoint() {
        let plain = crate::testing::LoadLog::new();
        let http = crate::testing::LoadLog::taking_http_servers();
        let (state, _events) = harness(vec![
            (
                "plain".to_string(),
                crate::testing::loadable_stub_runner("plain", plain.clone(), TraceLog::new()),
            ),
            (
                "http".to_string(),
                crate::testing::loadable_stub_runner("http", http.clone(), TraceLog::new()),
            ),
        ]);
        state
            .extensions
            .serve_at(PathBuf::from("/tmp/uniji-extension.sock"));
        state.extensions.mount(vec![crate::mcp_http::HttpMount {
            server: crate::extension::SESSION_SERVER,
            path: crate::extension::SESSION_PATH,
            tokens: state.extensions.session_tokens().clone(),
            open: Arc::new(|_| Box::pin(async { anyhow::bail!("not reached") })),
        }]);
        state
            .extensions
            .serve_http_at("http://127.0.0.1:8450".to_string());
        let reload_on = async |adapter: &str| {
            let created = crate::ipc::handle_request(
                uniji_protocol::request::ClientRequest::NewSession(
                    uniji_protocol::session::NewSessionRequest::default()
                        .with_adapter(adapter.to_string()),
                ),
                &state,
            )
            .await
            .expect("the adapter starts");
            let session_id =
                serde_json::from_value::<uniji_protocol::session::NewSessionResponse>(created)
                    .expect("decodes")
                    .session_id
                    .to_string();
            for request in rebound(&session_id) {
                crate::ipc::handle_request(request, &state)
                    .await
                    .expect("answered");
            }
            session_id
        };

        let over_http = reload_on("http").await;
        let over_stdio = reload_on("plain").await;

        let loaded = http.servers();
        assert_eq!(loaded.len(), 1, "{loaded:?}");
        assert!(
            !loaded[0].iter().any(|server| matches!(
                server,
                agent_client_protocol::v1::schema::McpServer::Stdio(_)
            )),
            "an agent taking HTTP spawns no server: {loaded:?}"
        );
        let endpoint = http_named(&loaded[0], "uniji");
        assert_eq!(endpoint.url, "http://127.0.0.1:8450/mcp/session");
        let [header] = endpoint.headers.as_slice() else {
            panic!("one header: {endpoint:?}");
        };
        assert_eq!(header.name, "Authorization");
        let token = header
            .value
            .strip_prefix("Bearer ")
            .expect("a bearer token");
        let tokens = state.extensions.session_tokens();
        assert_eq!(tokens.session(token), Some(over_http));

        let loaded = plain.servers();
        assert_eq!(loaded.len(), 1, "{loaded:?}");
        assert_eq!(tokens.session(&session_token(&loaded[0])), Some(over_stdio));
    }

    #[tokio::test]
    async fn a_relayed_tool_call_reaches_the_extension_annotator() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (state, _events) = crate::testing::harness_at(
            dir.path().join("sessions"),
            vec![("stub".to_string(), failing_runner())],
        );
        let stub = Arc::new(crate::extension::stub::StubExtension::default());
        state.extensions.link(vec![stub.clone()]);
        let session_id = "stub:review";
        let transcript = Arc::new(Transcript::held(Vec::new()));
        let sink = DaemonSink {
            session_id,
            transcript: &transcript,
            state: &state,
        };
        let mut turn = TurnState::default();
        for update in [
            SessionUpdate::ToolCall(AcpToolCall::new("call_1", "mcp__uniji-review__post")),
            SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
                "call_1",
                ToolCallUpdateFields::new()
                    .status(AcpToolCallStatus::Completed)
                    .content(vec![ToolCallContent::from("Posted.".to_string())]),
            )),
        ] {
            handle_update(&sink, update.into(), &mut turn).await;
        }

        let annotated = stub.calls();
        assert!(!annotated.is_empty(), "the update reached no annotator");
        assert!(
            annotated.iter().all(|call| call == "annotate stub:review"),
            "{annotated:?}"
        );
    }

    mod hand_off {
        use std::sync::Arc;
        use std::time::Duration;

        use tokio::sync::broadcast;
        use uniji_protocol::{
            event::Event,
            prompt::{CancelSessionNotification, PromptRequest, PromptRequestExt},
            request::ClientRequest,
            session::NewSessionRequest,
        };

        use crate::sequence::SequencedEvent;
        use crate::state::SharedState;
        use crate::testing::{
            CancelLog, Gate, PromptLog, SteerAnswer, SteerLog, cancellable_stub_runner, harness,
            steering_stub_runner,
        };

        const SOON: Duration = Duration::from_secs(5);

        async fn new_session(state: &Arc<SharedState>) -> String {
            let created = crate::ipc::handle_request(
                ClientRequest::NewSession(NewSessionRequest::default()),
                state,
            )
            .await
            .expect("the adapter starts");
            serde_json::from_value::<uniji_protocol::session::NewSessionResponse>(created)
                .expect("decodes")
                .session_id
                .to_string()
        }

        fn prompt(state: &Arc<SharedState>, session_id: &str, text: &str) {
            let request = ClientRequest::Prompt(PromptRequest::text(session_id, text));
            let state = Arc::clone(state);
            tokio::spawn(async move { crate::ipc::handle_request(request, &state).await });
        }

        async fn cancel(state: &Arc<SharedState>, session_id: &str) {
            crate::ipc::cancel_session(
                CancelSessionNotification::new(session_id.to_string()),
                state,
            )
            .await
            .expect("an accepted turn can be cancelled");
        }

        async fn turn_ends(events: &mut broadcast::Receiver<SequencedEvent>) -> String {
            tokio::time::timeout(SOON, async {
                loop {
                    if let Ok(SequencedEvent {
                        event: Event::StateUpdate(update),
                        ..
                    }) = events.recv().await
                        && let Some(stop_reason) = update.stop_reason
                    {
                        return stop_reason;
                    }
                }
            })
            .await
            .expect("the turn ends")
        }

        fn prompting(
            state: &Arc<SharedState>,
            session_id: &str,
            text: &str,
        ) -> tokio::task::JoinHandle<Result<serde_json::Value, uniji_protocol::RpcError>> {
            let request = ClientRequest::Prompt(PromptRequest::text(session_id, text));
            let state = Arc::clone(state);
            tokio::spawn(async move { crate::ipc::handle_request(request, &state).await })
        }

        async fn withdrawn(
            answering: tokio::task::JoinHandle<Result<serde_json::Value, uniji_protocol::RpcError>>,
        ) {
            let refused = tokio::time::timeout(SOON, answering)
                .await
                .expect("a withdrawn prompt is answered")
                .expect("joins")
                .expect_err("withdrawn");
            assert_eq!(refused.code, uniji_protocol::error_code::REQUEST_CANCELLED);
        }

        fn heard(
            events: &mut broadcast::Receiver<SequencedEvent>,
        ) -> Vec<uniji_protocol::prompt::StateUpdateNotification> {
            let mut heard = Vec::new();
            while let Ok(event) = events.try_recv() {
                if let Event::StateUpdate(update) = event.event {
                    heard.push(update);
                }
            }
            heard
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn a_cancel_before_the_hand_off_withdraws_the_prompt_and_records_nothing() {
            let cancels = CancelLog::new();
            let (state, mut events) = harness(vec![(
                "claude".to_string(),
                cancellable_stub_runner("acp", Some(Gate::closed()), cancels.clone()),
            )]);
            let session_id = new_session(&state).await;
            let held = state.stalls.hand_off.arm(&session_id);

            if let Some(entry) = state.sessions.lock().await.get_mut(&session_id) {
                entry.last_error = Some("out of quota".to_string());
            }

            let answering = prompting(&state, &session_id, "never sent");
            held.reached().await;
            cancel(&state, &session_id).await;
            withdrawn(answering).await;
            held.release();

            let last_error = state.sessions.lock().await[&session_id].last_error.clone();
            assert_eq!(
                last_error.as_deref(),
                Some("out of quota"),
                "a withdrawn prompt ends no turn"
            );

            assert_eq!(entries(&state, &session_id).await, 0);
            assert_eq!(cancels.sessions(), Vec::<String>::new());
            assert!(!turn_of(&state, &session_id).await.is_running());
            assert!(
                heard(&mut events)
                    .iter()
                    .all(|update| update.stop_reason.is_none()),
                "no turn ran, so none ends"
            );
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn a_cancel_as_a_turn_is_ending_leaves_the_queued_prompt_alone() {
            let (state, _events) = harness(vec![(
                "claude".to_string(),
                cancellable_stub_runner("acp", Some(Gate::closed()), CancelLog::new()),
            )]);
            let session_id = new_session(&state).await;
            let turn = turn_of(&state, &session_id).await;
            let (first, _answered) = crate::state::QueuedReply::new();
            turn.accepted_prompt(&first);
            let _ = turn.insert(&first).expect("not withdrawn");
            turn.answered();
            let (second, mut queued) = crate::state::QueuedReply::new();
            turn.accepted_prompt(&second);

            turn.cancel()
                .expect("a cancel of an ending turn stops nothing");
            assert!(
                matches!(
                    queued.try_recv(),
                    Err(tokio::sync::oneshot::error::TryRecvError::Empty)
                ),
                "the queued prompt still waits"
            );

            turn.turn_ended();
            turn.cancel().expect("withdraws");
            assert!(turn.insert(&second).is_none(), "withdrawn");
            assert!(!turn.is_running());
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn a_cancel_once_an_unprompted_turn_is_ending_is_not_sent() {
            let cancels = CancelLog::new();
            let (state, _events) = harness(vec![(
                "claude".to_string(),
                cancellable_stub_runner("acp", Some(Gate::closed()), cancels.clone()),
            )]);
            let session_id = new_session(&state).await;
            let turn = turn_of(&state, &session_id).await;
            turn.agent_started_alone();
            turn.cancel().expect("sent");
            assert!(turn.ending_cancelled(), "the cancel sent is remembered");
            assert!(
                !turn.is_handed(),
                "a cancel from here on is not sent for the turn being closed"
            );
            assert_eq!(cancels.cancelled(1).await.len(), 1);

            turn.turn_ended();
            turn.agent_started_alone();
            assert!(!turn.ending_cancelled(), "the next turn starts uncancelled");
        }

        async fn entries(state: &Arc<SharedState>, session_id: &str) -> usize {
            state
                .sessions
                .lock()
                .await
                .get(session_id)
                .expect("listed")
                .transcript
                .lock()
                .await
                .len()
        }

        async fn user_messages(state: &Arc<SharedState>, session_id: &str) -> usize {
            let opened = crate::ipc::handle_request(
                ClientRequest::OpenSession(uniji_protocol::session::OpenSessionRequest {
                    session_id: session_id.to_string(),
                    limit: None,
                }),
                state,
            )
            .await
            .expect("the session is listed");
            serde_json::from_value::<uniji_protocol::session::OpenSessionResponse>(opened)
                .expect("decodes")
                .transcript
                .iter()
                .filter(|entry| matches!(crate::testing::said(entry), Some(("user_message", _))))
                .count()
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn a_prompt_is_recorded_and_answered_only_once_its_turn_takes_it() {
            let (state, _events) = harness(vec![(
                "claude".to_string(),
                cancellable_stub_runner("acp", Some(Gate::closed()), CancelLog::new()),
            )]);
            let session_id = new_session(&state).await;
            let held = state.stalls.hand_off.arm(&session_id);

            let request = ClientRequest::Prompt(PromptRequest::text(session_id.clone(), "hi"));
            let answering = {
                let state = Arc::clone(&state);
                tokio::spawn(async move { crate::ipc::handle_request(request, &state).await })
            };
            held.reached().await;
            assert_eq!(user_messages(&state, &session_id).await, 0);
            assert!(!answering.is_finished(), "answered before its turn took it");

            held.release();
            answering
                .await
                .expect("joins")
                .expect("the prompt is answered once taken");
            assert_eq!(user_messages(&state, &session_id).await, 1);
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn a_steer_sent_before_the_hand_off_joins_the_turn_it_was_sent_behind() {
            let steers = SteerLog::answering(SteerAnswer::Injected);
            let (state, _events) = harness(vec![(
                "claude".to_string(),
                steering_stub_runner("acp", Some(Gate::closed()), steers, PromptLog::new()),
            )]);
            let session_id = new_session(&state).await;
            let held = state.stalls.hand_off.arm(&session_id);
            let first = prompting(&state, &session_id, "first");
            held.reached().await;

            let steer = steering(&state, &session_id, "steered");
            tokio::time::sleep(Duration::from_millis(50)).await;
            held.release();

            first.await.expect("joins").expect("the prompt runs");
            tokio::time::timeout(SOON, steer)
                .await
                .expect("the steer is answered")
                .expect("joins")
                .expect("the steer joins");
            assert_eq!(
                said_by_turn(&state, &session_id).await,
                [(0, "first".to_string()), (0, "steered".to_string())]
            );
        }

        async fn said_by_turn(state: &Arc<SharedState>, session_id: &str) -> Vec<(u64, String)> {
            let transcript = state.sessions.lock().await[session_id].transcript.clone();
            let held = transcript.lock().await;
            held.iter()
                .filter_map(|entry| match crate::testing::said(entry) {
                    Some(("user_message", text)) => Some((entry.turn, text)),
                    _ => None,
                })
                .collect()
        }

        fn steering(
            state: &Arc<SharedState>,
            session_id: &str,
            text: &str,
        ) -> tokio::task::JoinHandle<Result<serde_json::Value, uniji_protocol::RpcError>> {
            let request = ClientRequest::Prompt(PromptRequest::text(session_id, text).steering());
            let state = Arc::clone(state);
            tokio::spawn(async move { crate::ipc::handle_request(request, &state).await })
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn a_steer_waiting_on_a_turn_cancelled_before_its_hand_off_still_passes_the_queue() {
            let steers = SteerLog::answering(SteerAnswer::PromptRequired);
            let (state, _events) = harness(vec![(
                "claude".to_string(),
                steering_stub_runner("acp", Some(Gate::closed()), steers, PromptLog::new()),
            )]);
            let session_id = new_session(&state).await;
            prompting(&state, &session_id, "first")
                .await
                .expect("joins")
                .expect("runs");
            let settled = || tokio::time::sleep(Duration::from_millis(50));
            settled().await;
            let queued = prompting(&state, &session_id, "queued");
            settled().await;
            let one = steering(&state, &session_id, "one");
            settled().await;
            let two = steering(&state, &session_id, "two");
            settled().await;
            let held = state.stalls.send.arm(&session_id);

            cancel(&state, &session_id).await;
            held.reached().await;
            cancel(&state, &session_id).await;
            held.release();

            one.await.expect("joins").expect("it opened a turn");
            tokio::time::timeout(SOON, two)
                .await
                .expect("the second steer is next")
                .expect("joins")
                .expect("runs");
            assert!(!queued.is_finished(), "the queued prompt still waits");
            let said: Vec<String> = said_by_turn(&state, &session_id)
                .await
                .into_iter()
                .map(|(_, text)| text)
                .collect();
            assert_eq!(said, ["first", "one", "two"]);
        }

        async fn turn_of(state: &Arc<SharedState>, session_id: &str) -> crate::state::TurnControl {
            state
                .sessions
                .lock()
                .await
                .get(session_id)
                .and_then(|entry| entry.turn.clone())
                .expect("a bound session has turn control")
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn a_cancel_that_lands_after_its_turn_ended_leaves_the_next_prompt_alone() {
            let gate = Gate::closed();
            gate.open();
            let (state, mut events) = harness(vec![(
                "claude".to_string(),
                cancellable_stub_runner("acp", Some(gate), CancelLog::new()),
            )]);
            let session_id = new_session(&state).await;
            prompt(&state, &session_id, "first");
            assert_eq!(turn_ends(&mut events).await, "end_turn");

            turn_of(&state, &session_id)
                .await
                .cancel()
                .expect("a cancel with nothing outstanding is a no-op");

            prompt(&state, &session_id, "second");
            assert_eq!(
                turn_ends(&mut events).await,
                "end_turn",
                "a cancel for a turn already over must not stop the next one"
            );
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn an_adapter_exit_between_turns_answers_every_queued_prompt_request_cancelled() {
            let (state, _events) = harness(vec![(
                "claude".to_string(),
                cancellable_stub_runner("acp", Some(Gate::closed()), CancelLog::new()),
            )]);
            let session_id = new_session(&state).await;
            let held = state.stalls.hand_off.arm(&session_id);
            let first = {
                let request = ClientRequest::Prompt(PromptRequest::text(session_id.clone(), "a"));
                let state = Arc::clone(&state);
                tokio::spawn(async move { crate::ipc::handle_request(request, &state).await })
            };
            held.reached().await;
            let queued: Vec<_> = ["b", "c"]
                .into_iter()
                .map(|text| {
                    let request =
                        ClientRequest::Prompt(PromptRequest::text(session_id.clone(), text));
                    let state = Arc::clone(&state);
                    tokio::spawn(async move { crate::ipc::handle_request(request, &state).await })
                })
                .collect();
            tokio::time::sleep(Duration::from_millis(50)).await;
            let (adapter, generation) = {
                let sessions = state.sessions.lock().await;
                let entry = sessions.get(&session_id).expect("listed");
                (entry.adapter.clone(), entry.generation)
            };

            crate::adapter::fail_adapter_sessions(&state, &adapter, generation, "gone").await;

            for answer in queued.into_iter().chain([first]) {
                let answer = tokio::time::timeout(SOON, answer)
                    .await
                    .expect("every waiting prompt is answered")
                    .expect("joins");
                assert_eq!(
                    answer.expect_err("none was handed over").code,
                    uniji_protocol::error_code::REQUEST_CANCELLED
                );
            }
            held.release();
            assert_eq!(user_messages(&state, &session_id).await, 0);
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn a_cancel_just_before_the_send_never_reaches_the_agent() {
            let cancels = CancelLog::new();
            let (state, mut events) = harness(vec![(
                "claude".to_string(),
                cancellable_stub_runner("acp", Some(Gate::closed()), cancels.clone()),
            )]);
            let session_id = new_session(&state).await;
            let held = state.stalls.send.arm(&session_id);

            prompt(&state, &session_id, "never sent");
            held.reached().await;
            cancel(&state, &session_id).await;
            held.release();

            assert_eq!(turn_ends(&mut events).await, "cancelled");
            assert_eq!(cancels.sessions(), Vec::<String>::new());
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn leaving_waits_for_an_acknowledged_prompt_to_reach_the_host() {
            let (state, _events) = harness(vec![(
                "claude".to_string(),
                cancellable_stub_runner("acp", Some(Gate::closed()), CancelLog::new()),
            )]);
            let session_id = new_session(&state).await;
            let held = state.stalls.send.arm(&session_id);
            prompt(&state, &session_id, "acknowledged, not yet sent");
            held.reached().await;
            assert_eq!(user_messages(&state, &session_id).await, 1);

            let leaving = tokio::spawn({
                let state = Arc::clone(&state);
                async move { crate::restart::leave(&state).await }
            });
            tokio::time::sleep(Duration::from_millis(250)).await;
            assert!(
                !state.shutdown.is_triggered(),
                "left holding a prompt no host has"
            );

            held.release();
            tokio::time::timeout(SOON, leaving)
                .await
                .expect("leaves once the host has the prompt")
                .expect("joins");
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn a_prompt_picked_up_once_leaving_began_is_refused_unrecorded() {
            let (state, _events) = harness(vec![(
                "claude".to_string(),
                cancellable_stub_runner("acp", Some(Gate::closed()), CancelLog::new()),
            )]);
            let session_id = new_session(&state).await;
            let held = state.stalls.hand_off.arm(&session_id);
            let answer = tokio::spawn({
                let state = Arc::clone(&state);
                let request =
                    ClientRequest::Prompt(PromptRequest::text(session_id.as_str(), "too late"));
                async move { crate::ipc::handle_request(request, &state).await }
            });
            held.reached().await;

            crate::restart::leave(&state).await;
            held.release();

            tokio::time::timeout(SOON, answer)
                .await
                .expect("answered")
                .expect("joins")
                .expect_err("never acknowledged");
            assert_eq!(user_messages(&state, &session_id).await, 0);
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn an_adapter_exit_after_a_prompt_is_recorded_still_ends_its_turn() {
            let (state, mut events) = harness(vec![(
                "claude".to_string(),
                cancellable_stub_runner("acp", Some(Gate::closed()), CancelLog::new()),
            )]);
            let session_id = new_session(&state).await;
            let held = state.stalls.send.arm(&session_id);
            prompt(&state, &session_id, "recorded, never sent");
            held.reached().await;
            let (adapter, generation) = {
                let sessions = state.sessions.lock().await;
                let entry = sessions.get(&session_id).expect("listed");
                (entry.adapter.clone(), entry.generation)
            };

            crate::adapter::fail_adapter_sessions(&state, &adapter, generation, "gone").await;
            held.release();

            assert_eq!(turn_ends(&mut events).await, "error");
            assert_eq!(user_messages(&state, &session_id).await, 1);
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn a_cancel_before_the_hand_off_leaves_the_queued_prompt_to_run() {
            let cancels = CancelLog::new();
            let (state, mut events) = harness(vec![(
                "claude".to_string(),
                cancellable_stub_runner("acp", Some(Gate::closed()), cancels.clone()),
            )]);
            let session_id = new_session(&state).await;
            let held = state.stalls.hand_off.arm(&session_id);

            let first = prompting(&state, &session_id, "never sent");
            held.reached().await;
            let second = prompting(&state, &session_id, "runs after");
            tokio::time::sleep(Duration::from_millis(50)).await;
            cancel(&state, &session_id).await;
            withdrawn(first).await;
            held.release();
            assert_eq!(cancels.sessions(), Vec::<String>::new());
            tokio::time::timeout(SOON, second)
                .await
                .expect("the queued prompt is handed over")
                .expect("joins")
                .expect("inserted");
            assert_eq!(user_messages(&state, &session_id).await, 1);

            let second = tokio::time::timeout(Duration::from_millis(300), turn_ends(&mut events));
            assert!(
                second.await.is_err(),
                "the queued prompt runs; the cancel stopped only the turn ahead of it"
            );
        }
    }

    mod inherited_turn {
        use std::sync::atomic::AtomicUsize;
        use std::time::Duration;

        use uniji_protocol::{request::ClientRequest, session::NewSessionRequest};

        use super::*;
        use crate::testing::{harness, stub_runner};

        /// What a host hands over, fed one update at a time; silent in between.
        struct Fed(
            tokio::sync::mpsc::UnboundedReceiver<TurnUpdate>,
            CancelHandle,
        );

        impl SessionChannel for Fed {
            fn send_prompt(
                &mut self,
                _prompt: Vec<ContentBlock>,
            ) -> Result<(), agent_client_protocol::Error> {
                Ok(())
            }

            fn read_update(
                &mut self,
            ) -> BoxFuture<'_, Result<TurnUpdate, agent_client_protocol::Error>> {
                Box::pin(async move {
                    match self.0.recv().await {
                        Some(update) => Ok(update),
                        None => std::future::pending().await,
                    }
                })
            }

            fn cancel_handle(&self) -> CancelHandle {
                self.1.clone()
            }
        }

        struct Inherited {
            state: Arc<SharedState>,
            session_id: SessionId,
            transcript: Arc<Transcript>,
            turns: TurnControl,
            feed: tokio::sync::mpsc::UnboundedSender<TurnUpdate>,
            _prompts: mpsc::UnboundedSender<HandedPrompt>,
        }

        async fn inherit() -> Inherited {
            let runner = stub_runner("stub", None, TraceLog::new(), Arc::new(AtomicUsize::new(0)));
            let (state, _events) = harness(vec![("stub".to_string(), runner)]);
            inherit_from(state, NewSessionRequest::default(), InheritedTurn::Prompted).await
        }

        /// Borrows a live session's turn control, since only a real connection
        /// can make one, and drives `next_prompt` over a fed channel instead.
        async fn inherit_from(
            state: Arc<SharedState>,
            request: NewSessionRequest,
            kind: InheritedTurn,
        ) -> Inherited {
            let created = crate::ipc::handle_request(ClientRequest::NewSession(request), &state)
                .await
                .expect("the adapter starts");
            let session_id: SessionId =
                serde_json::from_value::<uniji_protocol::session::NewSessionResponse>(created)
                    .expect("decodes")
                    .session_id
                    .to_string();
            let (turns, transcript) = {
                let sessions = state.sessions.lock().await;
                let entry = sessions.get(&session_id).expect("listed");
                (entry.turn.clone().expect("bound"), entry.transcript.clone())
            };
            turns.agent_started_alone();
            let (feed, handed) = tokio::sync::mpsc::unbounded_channel();
            let (prompts, prompt_rx) = mpsc::unbounded_channel();
            let mut inbox = Inbox::new(prompt_rx, mpsc::unbounded_channel().1);
            {
                let (transcript, turns) = (transcript.clone(), turns.clone());
                let (state, session_id) = (state.clone(), session_id.clone());
                tokio::spawn(async move {
                    let mut session = Fed(handed, turns.cancel_handle());
                    next_prompt(
                        &session_id,
                        &mut inbox,
                        &mut session,
                        &transcript,
                        &state,
                        &turns,
                        Some(kind),
                    )
                    .await
                });
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
            Inherited {
                state,
                session_id,
                transcript,
                turns,
                feed,
                _prompts: prompts,
            }
        }

        #[tokio::test]
        async fn an_inherited_turn_runs_before_its_driver_does() {
            let Inherited {
                state,
                session_id,
                transcript,
                turns,
                ..
            } = inherit().await;
            let (_feed, handed) = tokio::sync::mpsc::unbounded_channel();

            let driver = drive_turns(
                session_id,
                Box::new(Fed(handed, turns.cancel_handle())),
                transcript,
                state,
                DriverStart {
                    acks: None,
                    inherited_turn: Some(InheritedTurn::Prompted),
                },
            );

            assert!(driver.turn.is_running());
        }

        async fn last_turn_end(transcript: &Transcript) -> Option<String> {
            transcript
                .lock()
                .await
                .last()
                .and_then(|entry| match &entry.body {
                    entry::EntryBody::TurnEnd(end) => Some(end.stop_reason.clone()),
                    _ => None,
                })
        }

        #[tokio::test]
        async fn an_inherited_turn_reads_running_and_ends_on_turn_ended() {
            let inherited = inherit().await;
            assert!(inherited.turns.is_running(), "the turn is open");
            assert_eq!(last_turn_end(&inherited.transcript).await, None);

            inherited
                .feed
                .send(TurnUpdate::HandedOver(Ok(StopReason::MaxTokens)))
                .expect("fed");
            tokio::time::timeout(Duration::from_secs(5), async {
                while last_turn_end(&inherited.transcript).await.is_none() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("the turn ends");
            assert_eq!(
                last_turn_end(&inherited.transcript).await.as_deref(),
                Some("max_tokens")
            );
            // The count drops once the end is recorded.
            tokio::time::timeout(Duration::from_secs(5), async {
                while inherited.turns.is_running() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("the turn stops counting");
        }

        #[tokio::test]
        async fn an_inherited_prompted_turn_ends_on_its_answer_not_an_idle_state() {
            let inherited = inherit().await;
            inherited
                .feed
                .send(TurnUpdate::Unknown(serde_json::json!(
                    {"sessionUpdate": "state_update", "state": "idle", "stopReason": "end_turn"}
                )))
                .expect("fed");
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(
                inherited.turns.is_running(),
                "the prompt's answer is still owed"
            );

            inherited
                .feed
                .send(TurnUpdate::HandedOver(Ok(StopReason::MaxTokens)))
                .expect("fed");
            tokio::time::timeout(Duration::from_secs(5), async {
                while last_turn_end(&inherited.transcript).await.is_none() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("the turn ends");
            assert_eq!(
                last_turn_end(&inherited.transcript).await.as_deref(),
                Some("max_tokens")
            );
        }

        fn run_git(dir: &std::path::Path, args: &[&str]) {
            let status = crate::testing::fixture_git(dir)
                .args(args)
                .status()
                .expect("git runs");
            assert!(status.success(), "git {args:?}");
        }

        async fn last_seen_branch(inherited: &Inherited) -> Option<String> {
            inherited.state.sessions.lock().await[&inherited.session_id]
                .worktree
                .as_ref()
                .expect("a managed worktree")
                .last_seen_branch
                .clone()
        }

        #[tokio::test]
        async fn an_inherited_turn_ending_records_the_branch_the_session_renamed_to() {
            let tmp = tempfile::tempdir().expect("temp dir");
            let root = tmp.path().join("project");
            std::fs::create_dir(&root).expect("the repo dir");
            run_git(&root, &["init", "-q"]);
            run_git(&root, &["commit", "-q", "--allow-empty", "-m", "c"]);
            let runner = stub_runner("stub", None, TraceLog::new(), Arc::new(AtomicUsize::new(0)));
            let (state, _events) = crate::testing::harness_at(
                tmp.path().join("data/sessions"),
                vec![("stub".to_string(), runner)],
            );
            let request = NewSessionRequest {
                cwd: Some(root),
                ..NewSessionRequest::default()
            }
            .with_worktree(uniji_protocol::session::NewWorktree {});
            let inherited = inherit_from(state, request, InheritedTurn::Prompted).await;
            let tree = inherited.state.sessions.lock().await[&inherited.session_id]
                .worktree
                .as_ref()
                .expect("a managed worktree")
                .path
                .clone();
            run_git(&tree, &["branch", "-m", "feat/x"]);

            inherited
                .feed
                .send(TurnUpdate::HandedOver(Ok(StopReason::EndTurn)))
                .expect("fed");

            tokio::time::timeout(Duration::from_secs(5), async {
                while last_seen_branch(&inherited).await.is_none() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("the turn end records the branch");
            assert_eq!(
                last_seen_branch(&inherited).await.as_deref(),
                Some("feat/x")
            );
        }

        fn asked(decided_at: Option<u64>) -> entry::PermissionBody {
            entry::PermissionBody {
                permission_id: "p".to_string(),
                title: "Run it".to_string(),
                description: None,
                subject: None,
                options: Vec::new(),
                meta: None,
                outcome: decided_at.map(|_| {
                    v2::RequestPermissionOutcome::Cancelled(v2::CancelledPermissionOutcome::new())
                }),
                requested_at: 1,
                decided_at,
            }
        }

        async fn session(state: &Arc<SharedState>) -> (String, Arc<Transcript>) {
            let created = crate::ipc::handle_request(
                ClientRequest::NewSession(NewSessionRequest::default()),
                state,
            )
            .await
            .expect("the adapter starts");
            let session_id =
                serde_json::from_value::<uniji_protocol::session::NewSessionResponse>(created)
                    .expect("decodes")
                    .session_id
                    .to_string();
            let transcript = transcript_of(state, &session_id)
                .await
                .expect("a transcript");
            (session_id, transcript)
        }

        /// The id of each permission entry once `again` is asked over `earlier`.
        async fn permissions_after(
            earlier: Vec<entry::PermissionBody>,
            again: entry::PermissionBody,
        ) -> Vec<String> {
            let runner = stub_runner("stub", None, TraceLog::new(), Arc::new(AtomicUsize::new(0)));
            let (state, _events) = harness(vec![("stub".to_string(), runner)]);
            let (session_id, transcript) = session(&state).await;
            for body in earlier {
                record_entry(&state, &session_id, &transcript, move |_| {
                    entry::EntryBody::Permission(body)
                })
                .await;
            }
            let requested = RequestedPermission {
                title: again.title,
                description: again.description,
                subject: again.subject,
                options: again.options,
                meta: again.meta,
            };
            let (params, _answer, _recorded) =
                raise_permission(&state, session_id, AskScope::Background, requested, |_| {
                    Ok(())
                })
                .await;
            let ids: Vec<String> = transcript
                .lock()
                .await
                .iter()
                .filter_map(|entry| match &entry.body {
                    entry::EntryBody::Permission(body) => Some(body.permission_id.clone()),
                    _ => None,
                })
                .collect();
            assert!(ids.contains(&params.permission_id));
            ids
        }

        #[tokio::test]
        async fn an_ask_re_sent_after_a_restart_takes_back_its_entry_and_its_id() {
            assert_eq!(
                permissions_after(vec![asked(None)], asked(None)).await,
                ["p"]
            );
        }

        #[tokio::test]
        async fn an_ask_re_sent_behind_another_takes_back_its_own_entry() {
            let asked_as = |id: &str, title: &str| entry::PermissionBody {
                permission_id: id.to_string(),
                title: title.to_string(),
                ..asked(None)
            };
            let earlier = vec![asked_as("a", "A"), asked_as("b", "B")];
            assert_eq!(
                permissions_after(earlier, asked_as("", "A")).await,
                ["a", "b"]
            );
        }

        #[tokio::test]
        async fn an_ask_a_person_already_decided_is_not_taken_back() {
            let ids = permissions_after(vec![asked(Some(2))], asked(None)).await;
            assert_eq!(ids.len(), 2);
            assert_ne!(ids[1], "p");
        }

        #[tokio::test]
        async fn an_elicitation_re_sent_after_a_restart_takes_back_its_entry_and_its_id() {
            let runner = stub_runner("stub", None, TraceLog::new(), Arc::new(AtomicUsize::new(0)));
            let (state, _events) = harness(vec![("stub".to_string(), runner)]);
            let (session_id, transcript) = session(&state).await;
            let ask = || Asked {
                session_id: session_id.clone(),
                tool_call_id: Some("call".to_string()),
                message: "Which?".to_string(),
                requested_schema: uniji_protocol::elicitation::ElicitationSchema::new(),
                deadline_at: None,
                meta: None,
            };
            let (first, _answer, _recorded) = raise_elicitation(&state, ask(), |_| Ok(())).await;
            // A restart: the registry forgets the elicitation, its entry stays pending.
            state.elicitations.withdraw(&first.elicitation_id.0, |_| {});

            let (again, _answer, _recorded) = raise_elicitation(&state, ask(), |_| Ok(())).await;

            assert_eq!(again.elicitation_id, first.elicitation_id);
            let asked: Vec<_> = transcript
                .lock()
                .await
                .iter()
                .filter_map(|entry| match &entry.body {
                    entry::EntryBody::Elicitation(body) => Some(body.elicitation_id.clone()),
                    _ => None,
                })
                .collect();
            assert_eq!(asked, [first.elicitation_id]);
        }

        #[tokio::test(start_paused = true)]
        async fn an_inherited_turn_outlives_the_quiet_window() {
            let inherited = inherit().await;
            tokio::time::sleep(UNPROMPTED_QUIET * 3).await;
            assert!(inherited.turns.is_running(), "still running");
            assert_eq!(last_turn_end(&inherited.transcript).await, None);
        }

        #[tokio::test(start_paused = true)]
        async fn a_turn_its_adapters_exit_ended_does_not_end_again_once_quiet() {
            let runner = stub_runner("stub", None, TraceLog::new(), Arc::new(AtomicUsize::new(0)));
            let (state, _events) = harness(vec![("stub".to_string(), runner)]);
            let inherited = inherit_from(
                state,
                NewSessionRequest::default(),
                InheritedTurn::Unprompted,
            )
            .await;
            assert!(inherited.turns.abandoned(), "the agent held the turn");
            tokio::time::sleep(UNPROMPTED_QUIET * 2).await;
            assert_eq!(last_turn_end(&inherited.transcript).await, None);
        }

        #[tokio::test(start_paused = true)]
        async fn an_inherited_turn_the_agent_started_closes_once_quiet() {
            let runner = stub_runner("stub", None, TraceLog::new(), Arc::new(AtomicUsize::new(0)));
            let (state, _events) = harness(vec![("stub".to_string(), runner)]);
            let inherited = inherit_from(
                state,
                NewSessionRequest::default(),
                InheritedTurn::Unprompted,
            )
            .await;
            assert!(inherited.turns.is_running(), "the turn is open");
            tokio::time::sleep(UNPROMPTED_QUIET * 2).await;
            assert_eq!(
                last_turn_end(&inherited.transcript).await.as_deref(),
                Some("end_turn")
            );
            assert!(!inherited.turns.is_running());
        }
    }
}
