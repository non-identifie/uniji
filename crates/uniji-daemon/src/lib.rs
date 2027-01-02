//! A daemon that runs ACP agents and serves the Uniji protocol to clients.
//!
//! It owns what only a daemon running the agents itself can do: it starts each agent
//! through its ACP adapter, under an adapter host that outlives the daemon so a restart
//! hands a running turn on, keeps each session's transcript on disk and restores it on
//! the next start, and answers every client verb as the backend `uniji-server`'s connection
//! loop serves ([`ipc`]), over a Unix socket and, given an address, WebSocket ([`ws`]). Background
//! work, push, worktrees, file upload and fetch, fork and rewind live here too.
//!
//! It does not own the wire types, which are `uniji-protocol`'s, nor what every server
//! shares whatever backs it (transports and framing, pairing, the WebSocket upgrade),
//! which is `uniji-server`'s, nor the configuration file, which `uniji-config` reads.
//!
//! [`run`] is the whole daemon, and a binary is a thin wrapper over it, so the socket
//! surface can be driven by integration tests without an ACP adapter. The `testing`
//! feature exposes the in-process stub agents and daemon harnesses those tests use.
//!
//! The wire is the contract. This crate's Rust API carries no stability promise: a release
//! may change a type's fields, constructors or module while the bytes a client reads and
//! writes stay the same.
//!
//! ```
//! use uniji_daemon::session_file::transcript_file_name;
//!
//! // A session id is the adapter's to choose, so its file name is escaped, never folded.
//! assert_eq!(transcript_file_name("claude:a/b"), "claude%3Aa%2Fb.jsonl");
//! assert_ne!(transcript_file_name("a:x/y"), transcript_file_name("a:x_y"));
//! ```

pub mod acp;
#[cfg(test)]
mod acp_through_requests;
pub mod adapter;
pub mod adapter_env;
mod adapter_exit;
pub mod adapter_upgrade;
pub mod agent_auth;
pub mod agent_cursors;
pub mod agent_plugins;
pub(crate) mod agent_refusal;
pub mod agent_reload;
pub(crate) mod air_failure;
pub(crate) mod air_output;
pub(crate) mod air_skill;
pub(crate) mod air_subagents;
pub mod air_suggestions;
pub mod air_tasks;
pub mod archive_tool;
pub mod asks;
pub(crate) mod attach_tool;
pub mod attention;
mod backend;
pub mod browse;
pub(crate) mod chain;
pub mod channel;
pub mod checkpoint;
pub(crate) mod client_capabilities;
pub mod client_setup;
pub mod config;
pub(crate) mod cursors;
pub mod declared_setup;
pub mod discover;
pub mod drain;
pub(crate) mod elicitation;
pub mod elicitation_lease;
pub mod ephemeral;
mod explain;
pub mod extension;
mod external_links;
pub mod file_links;
pub mod finish_notice;
pub mod fixtures;
pub(crate) mod fork;
#[cfg(any(test, feature = "testing"))]
pub(crate) mod fork_fixture;
#[cfg(any(test, feature = "testing"))]
pub(crate) mod held_fixture;
pub mod hooks;
pub mod hub;
pub(crate) mod instance;
pub mod ipc;
pub mod lifecycle;
#[cfg(test)]
pub(crate) mod log_capture;
pub mod mcp_http;
pub mod media;
pub mod message_hops;
pub(crate) mod needs_user_tool;
mod new_session;
mod opentunnel;
mod path_turns;
mod peer_requests;
mod pending_steers;
pub mod permission;
pub mod pre_acp;
pub mod preflight;
pub mod preview;
pub mod probe;
pub mod proxy;
pub mod push;
pub mod reattach;
pub mod recording;
mod redact;
pub mod relay_callers;
mod relayed_archive;
mod relayed_attention;
pub mod restart;
pub mod restore;
pub(crate) mod resume_replay;
pub(crate) mod revocation;
pub(crate) mod rewind;
#[cfg(any(test, feature = "testing"))]
pub(crate) mod rewind_fixture;
pub mod sequence;
mod session_diff;
pub mod session_file;
pub mod session_home;
pub(crate) mod session_mentions;
pub mod session_meta;
mod session_references;
pub mod session_token;
pub(crate) mod session_view;
pub mod shim;
mod side_chat;
mod side_chat_tie;
#[cfg(test)]
pub(crate) mod stall;
pub mod start_keys;
pub mod state;
pub mod steer;
pub mod stored;
pub mod subagent_sessions;
mod system_prompt;
pub mod terminal_cancel;
#[cfg(any(test, feature = "testing"))]
pub mod testing;
pub(crate) mod turn_end;
#[cfg(any(test, feature = "testing"))]
pub(crate) mod turn_end_fixture;
pub(crate) mod turn_notice;
pub(crate) mod turn_signal;
pub(crate) mod unanswered;
pub mod unread;
pub mod usage;
pub mod vault;
#[cfg(any(test, feature = "testing"))]
pub(crate) mod withheld_fixture;
pub mod worktree;
mod worktree_include;
pub mod worktree_removal;
mod worktree_source;
pub mod ws;

pub(crate) use uniji_server::diff;
pub use uniji_server::transport;

use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::{Context, Result};
use tokio::net::{TcpListener, UnixListener};

use crate::adapter::AdapterRegistry;
use crate::browse::Roots;
use crate::state::SharedState;
use uniji_config::DeclaredAdapter;
use uniji_protocol::initialize::AdvertisedAgent;

/// What the handshake advertises for each adapter the configuration declares, in order.
#[must_use]
pub fn advertised(declared: Vec<DeclaredAdapter>) -> Vec<AdvertisedAgent> {
    declared
        .into_iter()
        .map(|adapter| AdvertisedAgent {
            label: adapter.label,
            ..AdvertisedAgent::new(adapter.name, adapter.command)
        })
        .collect()
}

/// Applies `redaction.agent-stderr`. The process keeps its first choice, so this must run
/// before any adapter starts.
pub fn redact_adapter_stderr(redact: bool) {
    redact::install(redact::Redactor::configured(redact));
}

/// Warns with `config`'s hint, which names a renamed table, when `declared` is empty. The
/// caller holds the configuration, so [`run`] does not.
pub fn warn_if_none_declared(declared: &[DeclaredAdapter], config: &uniji_config::UserConfig) {
    if declared.is_empty() {
        tracing::warn!("{}", config.no_agent_hint());
    }
}

fn log_adapters(adapters: &AdapterRegistry) {
    if let Some(default) = adapters.default_name() {
        tracing::info!(
            agents = %adapters.names().join(", "),
            default = %default,
            "agents declared; each spawns on its first session"
        );
    }
}

/// The adapters the daemon starts with, and how it starts one a reload adds.
fn hosted_adapters(
    specs: &[AdvertisedAgent],
    adapter_env: &adapter_env::AdapterEnv,
    instance: &uniji_config::Instance,
) -> Result<(AdapterRegistry, agent_reload::Runners)> {
    let spawn = uniji_adapter_host::hosted::AdapterSpawn::Hosted {
        program: std::env::current_exe().context("locating the uniji binary")?,
        hosts_dir: instance.hosts_dir(),
        idle_timeout: uniji_adapter_host::DEFAULT_IDLE_TIMEOUT,
    };
    let runner_for = acp::runner_by_name(adapter_env.clone(), instance.socket(), spawn);
    let adapters = AdapterRegistry::new(
        specs
            .iter()
            .map(|spec| (spec.name.clone(), runner_for(&spec.name)))
            .collect(),
    )?;
    Ok((adapters, runner_for))
}

/// Brings the daemon up and serves it until shutdown.
///
/// Takes already-resolved values: arg parsing and tracing initialization
/// belong to the `uniji` binary, so this is drivable from a test or another
/// process without a command line. `listen_addr` being `None` is the whole of
/// "WebSocket off by default" — there is no address to fall back to.
/// `product_version` is the Uniji release the binary ships in, which the
/// handshake reports.
///
/// # Errors
///
/// When another daemon holds the instance, an adapter's name is malformed, the `uniji`
/// binary cannot be located for the adapter hosts, a socket or `listen_addr` cannot be
/// bound, or a listener fails while serving.
// Each argument is a value the binary resolves on its own; a struct would only rename them.
#[allow(clippy::too_many_arguments)]
pub async fn run(
    declared: Vec<DeclaredAdapter>,
    session_meta: session_meta::SessionMeta,
    adapter_env: adapter_env::AdapterEnv,
    roots: Roots,
    worktrees: uniji_config::Worktrees,
    hooks: Vec<uniji_config::Hook>,
    agent_plugins: agent_plugins::AgentPlugins,
    instance: uniji_config::Instance,
    listen_addr: Option<SocketAddr>,
    extensions: Vec<extension::Factory>,
    mounts: extension::Mounts,
    tools_off: std::collections::BTreeSet<String>,
    declared_setup: declared_setup::DeclaredSetup,
    product_version: semver::Version,
    opentunnel: uniji_config::OpenTunnel,
    relays: hub::Relaying,
    reread: agent_reload::Reread,
) -> Result<()> {
    let specs = advertised(declared);
    let claim = instance::claim(&instance)?;
    let sessions_dir = claim.sessions_dir.clone();
    let socket_path = instance.socket();
    checkpoint::clear_scratch(&checkpoint::scratch_dir(&sessions_dir));
    let worktree_root = instance.worktrees_dir();
    if worktree_root.exists() {
        worktree::apply_backup_choice(&worktree_root, worktrees.exclude_from_backups);
    }

    let (adapters, runner_for) = hosted_adapters(&specs, &adapter_env, &instance)?;
    log_adapters(&adapters);

    // Restored before the socket opens, so the first client sees the restored sessions.
    let (restored, unsettled) = restore::restore_unsettled(&sessions_dir).await;
    // ...and before any adapter can mint an id, so a fresh connection cannot
    // reuse a generation a restored session already occupies.
    adapters.seed_generations(&restored.generations);

    // Seeded before the listener binds: a client that connects and resumes
    // must not be answered off a counter that has not caught up with the disk.
    let sequences = crate::sequence::Sequences::default();
    sequences.seed(restored.sequences).await;

    let restored_subagents = restored.subagents;
    let state = SharedState::new(state::Parts {
        extensions: crate::extension::Extensions::beside_sessions(&sessions_dir),
        command_record: uniji_server::command_record::CommandRecord::open(instance.commands_file()),
        sessions: restored.sessions,
        next_label: restored.next_label,
        sequences,
        config_previews: crate::preview::ConfigPreviews::seeded(
            restored
                .declarations
                .iter()
                .map(|(adapter, declared)| (adapter.as_str(), declared.presented())),
        ),
        session_meta,
        roots,
        hooks: hooks::Hooks::new(hooks, Some(socket_path.clone()))
            .calling(&declared_setup)
            .with_agent_plugins(agent_plugins.clone()),
        shims: Some(Arc::new(shim::Shims::of_this_process())),
        worktrees_excluded_from_backups: worktrees.exclude_from_backups,
        worktree_idle_grace: state::idle_grace(&worktrees),
        persistence: state::Persistence::Required,
        own_id: instance.daemon_id(&rustix::system::uname().nodename().to_string_lossy()),
        ..state::Parts::new(
            sessions_dir,
            adapters,
            specs,
            crate::push::Push::new(instance.push_file(), crate::push::Timings::default()),
            product_version,
        )
    });
    state.subagents.seed(restored_subagents);
    state.agent_source.set(reread);
    state.agent_source.start_added_with(runner_for);
    hub::relay(&state, relays, &instance);
    state.extensions.turn_off(tools_off);
    state.extensions.declare(declared_setup);
    link(&state, extensions, &agent_plugins);
    ipc::seed_push_with_restored(&state).await;
    reattach::resume_last_run(&state, &instance.hosts_dir(), unsettled).await;
    start_watchers(&state);
    let devices_file = instance
        .data_dir()
        .join(uniji_server::devices::DEVICES_FILE);
    follow_devices(&state, &devices_file);

    let listener = ipc::bind(&socket_path)?;
    state.extensions.serve_at(socket_path.clone());
    // Bound before the extensions start: a `--listen` that cannot be bound then
    // fails with nothing started yet.
    let ws_listener = match listen_addr {
        Some(addr) => Some(ws::bind_gated(addr, &devices_file).await?),
        None => None,
    };
    let mcp_listener = match listen_addr {
        Some(addr) => mcp_http::bind_beside(addr).await,
        None => None,
    };
    state.extensions.revoke_tokens_turned_off();
    state
        .extensions
        .mount(mounts(&socket_path, state.extensions.session_tokens()));
    if let Some(base) = mcp_listener.as_ref().and_then(mcp_http::base) {
        state.extensions.serve_http_at(base);
    }
    tracing::info!(socket = %socket_path.display(), "Uniji daemon listening");

    state.extensions.started(&socket_path).await;
    // After the listeners: binding a parent hands its agent their addresses.
    deliver_owed(&state).await;

    let served = opentunnel::serve_all(
        Listeners {
            unix: listener,
            ws: ws_listener,
            mcp: mcp_listener,
        },
        state.clone(),
        &opentunnel,
        &instance,
        &devices_file,
    )
    .await;
    state.extensions.stopped().await;
    drop(claim);
    served
}

fn link(
    state: &SharedState,
    extensions: Vec<extension::Factory>,
    agent_plugins: &agent_plugins::AgentPlugins,
) {
    let seat = extension::Seat {
        sessions_dir: &state.sessions_dir,
        agent_plugins,
    };
    let linked = extensions.into_iter().map(|make| make(&seat)).collect();
    state.extensions.link(linked);
}

/// Sends what the previous daemon stopped before sending.
async fn deliver_owed(state: &Arc<SharedState>) {
    finish_notice::deliver_owed(state).await;
    extension::deliver_owed(state).await;
}

fn follow_devices(state: &SharedState, file: &std::path::Path) {
    match uniji_server::devices::DeviceStore::open(file) {
        Ok(devices) => state.push.follow_devices(devices),
        Err(err) => tracing::warn!("revoked devices keep their push bindings: {err:#}"),
    }
}

fn start_watchers(state: &Arc<SharedState>) {
    usage::watch(state, usage::discovered());
    session_file::held::watch(state);
    state.push.start();
    push::follow_relays(state);
    relayed_attention::follow(state);
    restart::guard(state);
    worktree_removal::watch(state);
    tokio::spawn(shim::warn_of_unhooked(state.clone()));
}

/// Serves the Uniji protocol on every transport this daemon was asked for, and
/// the MCP endpoints beside the WebSocket listener.
///
/// Every listener arrives already **bound**, never as an address or a path to
/// bind here: an extension starts between the bind and the first accept, and
/// may start a process whose first act is to connect ([`ipc::bind`],
/// [`ws::bind`]). It also means a `--listen` that cannot be bound fails before
/// any extension has started, rather than after.
///
/// The absent WebSocket listener is the whole of "off by default": there is no
/// address to fall back to and nothing to default, so a daemon that was handed
/// none cannot serve TCP.
pub(crate) async fn serve_all(
    listeners: Listeners,
    state: Arc<state::SharedState>,
) -> anyhow::Result<()> {
    let Listeners { unix, ws, mcp } = listeners;
    let Some((ws_listener, gate)) = ws else {
        return ipc::serve_on(unix, state).await;
    };

    if ws_listener
        .local_addr()
        .is_ok_and(|addr| !addr.ip().is_loopback())
    {
        tracing::warn!(
            "the websocket listener is reachable beyond this machine; it refuses \
             anyone but a paired device",
        );
    }
    let serve_mcp = async {
        if let Some(listener) = mcp {
            mcp_http::serve_on(listener, state.clone()).await;
        }
        Ok(())
    };
    // Every listener shares one shutdown signal; `try_join!` so one failing stops the
    // daemon rather than leaving it half-served.
    tokio::try_join!(
        ipc::serve_on(unix, state.clone()),
        ws::serve_on(ws_listener, state.clone(), Some(gate)),
        serve_mcp,
    )?;
    Ok(())
}

/// What a daemon serves on, each already bound ([`serve_all`]).
pub(crate) struct Listeners {
    pub(crate) unix: UnixListener,
    pub(crate) ws: Option<(TcpListener, uniji_server::devices::DeviceStore)>,
    /// Bound only beside a WebSocket listener, and only ever on loopback.
    pub(crate) mcp: Option<TcpListener>,
}
