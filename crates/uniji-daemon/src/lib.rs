//! A daemon that runs ACP agents and serves the Uniji protocol to clients.
//!
//! It starts each agent through its ACP adapter, under an adapter host that outlives the
//! daemon, keeps each session's transcript on disk, and serves clients over a Unix socket,
//! and over WebSocket when it is given an address. [`run`] is the whole daemon, and a
//! binary is a thin wrapper over it, so the socket surface can be driven by integration
//! tests without an ACP adapter. The `testing` feature exposes the in-process stub agents
//! and daemon harnesses those tests use.
//!
//! The wire is the contract. This crate's Rust API carries no stability promise: a release
//! may change a type's fields, constructors or module while the bytes a client reads and
//! writes stay the same.
//!
//! ```
//! use uniji_daemon::transcript::transcript_file_name;
//!
//! // A session id is the adapter's to choose, so its file name is escaped, never folded.
//! assert_eq!(transcript_file_name("claude:a/b"), "claude%3Aa%2Fb.jsonl");
//! assert_ne!(transcript_file_name("a:x/y"), transcript_file_name("a:x_y"));
//! ```

pub mod acp;
pub mod adapter;
pub mod adapter_env;
mod adapter_exit;
pub(crate) mod air_failure;
pub(crate) mod air_output;
pub(crate) mod air_skill;
pub mod air_suggestions;
pub mod air_tasks;
pub(crate) mod archive_tool;
pub mod browse;
pub(crate) mod chain;
pub mod channel;
pub mod checkpoint;
pub mod client_setup;
pub mod config;
pub mod drain;
pub(crate) mod elicitation;
pub mod elicitation_lease;
pub mod ephemeral;
pub mod extension;
pub mod file_links;
pub(crate) mod fork;
#[cfg(any(test, feature = "testing"))]
pub(crate) mod fork_fixture;
#[cfg(any(test, feature = "testing"))]
pub(crate) mod held_fixture;
pub mod host;
pub mod host_ack;
pub mod hosted;
pub(crate) mod instance;
pub mod ipc;
pub mod lifecycle;
pub mod mcp_http;
pub mod media;
pub mod message_hops;
pub(crate) mod needs_user_tool;
mod pending_steers;
pub mod permission;
pub mod pre_acp;
pub mod preflight;
pub mod preview;
pub mod probe;
pub mod proxy;
pub mod push;
pub mod reattach;
mod redact;
pub mod restart;
pub mod restore;
pub(crate) mod revocation;
pub(crate) mod rewind;
#[cfg(any(test, feature = "testing"))]
pub(crate) mod rewind_fixture;
pub mod sequence;
pub(crate) mod session_mentions;
pub mod session_meta;
pub mod session_token;
#[cfg(test)]
pub(crate) mod stall;
pub mod start_keys;
pub mod state;
pub mod steer;
pub mod stored;
mod system_prompt;
pub mod terminal_cancel;
#[cfg(any(test, feature = "testing"))]
pub mod testing;
pub mod transcript;
pub mod turn_end;
#[cfg(any(test, feature = "testing"))]
pub(crate) mod turn_end_fixture;
pub mod unread;
pub mod usage;
pub mod vault;
pub(crate) mod vault_link;
pub mod wikilink;
pub mod wire;
#[cfg(any(test, feature = "testing"))]
pub(crate) mod withheld_fixture;
pub mod worktree;
pub mod worktree_removal;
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
use uniji_protocol::initialize::AdvertisedAgent;

/// Applies `redaction.agent-stderr`. The process keeps its first choice, so this must run
/// before any adapter starts.
pub fn redact_adapter_stderr(redact: bool) {
    redact::install(redact::Redactor::configured(redact));
}

fn log_adapters(adapters: &AdapterRegistry) {
    if let Some(default) = adapters.default_name() {
        tracing::info!(
            adapters = %adapters.names().join(", "),
            default = %default,
            "adapters declared; each spawns on its first session"
        );
    } else {
        tracing::warn!("{}", uniji_config::NO_ADAPTER_HINT);
    }
}

fn hosted_adapters(
    specs: &[AdvertisedAgent],
    adapter_env: &adapter_env::AdapterEnv,
    instance: &uniji_config::Instance,
) -> Result<AdapterRegistry> {
    let spawn = hosted::AdapterSpawn::Hosted {
        program: std::env::current_exe().context("locating the uniji binary")?,
        hosts_dir: instance.hosts_dir(),
        idle_timeout: host::DEFAULT_IDLE_TIMEOUT,
    };
    AdapterRegistry::new(acp::command_runners(
        specs,
        adapter_env,
        &instance.socket(),
        &spawn,
    ))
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
    specs: Vec<AdvertisedAgent>,
    session_meta: session_meta::SessionMeta,
    adapter_env: adapter_env::AdapterEnv,
    roots: Roots,
    worktrees: uniji_config::Worktrees,
    instance: uniji_config::Instance,
    listen_addr: Option<SocketAddr>,
    extensions: Vec<extension::Factory>,
    mounts: extension::Mounts,
    tools_off: std::collections::BTreeSet<String>,
    product_version: semver::Version,
) -> Result<()> {
    let claim = instance::claim(&instance)?;
    let sessions_dir = claim.sessions_dir.clone();
    let socket_path = instance.socket();
    let worktree_root = instance.worktrees_dir();
    if worktree_root.exists() {
        worktree::apply_backup_choice(&worktree_root, worktrees.exclude_from_backups);
    }

    let adapters = hosted_adapters(&specs, &adapter_env, &instance)?;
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
        worktrees_excluded_from_backups: worktrees.exclude_from_backups,
        worktree_idle_grace: state::idle_grace(&worktrees),
        ..state::Parts::new(
            sessions_dir,
            adapters,
            specs,
            crate::push::Push::new(instance.push_file(), crate::push::Timings::default()),
            product_version,
        )
    });
    state.extensions.turn_off(tools_off);
    state.extensions.link(
        extensions
            .into_iter()
            .map(|make| make(&state.sessions_dir))
            .collect(),
    );
    ipc::seed_push_with_restored(&state).await;
    reattach::resume_last_run(&state, &instance.hosts_dir(), unsettled).await;
    start_watchers(&state);
    match uniji_server::devices::DeviceStore::open(&instance.devices_file()) {
        Ok(devices) => state.push.follow_devices(devices),
        Err(err) => tracing::warn!("revoked devices keep their push bindings: {err:#}"),
    }

    let listener = ipc::bind(&socket_path)?;
    state.extensions.serve_at(socket_path.clone());
    // Bound before the extensions start: a `--listen` that cannot be bound then
    // fails with nothing started yet.
    let ws_listener = match listen_addr {
        Some(addr) => Some(ws::bind_gated(addr, &instance.devices_file()).await?),
        None => None,
    };
    state.extensions.revoke_tokens_turned_off();
    state
        .extensions
        .mount(mounts(&socket_path, state.extensions.session_tokens()));
    if let Some(base) = ws_listener
        .as_ref()
        .and_then(|(listener, _)| listener.local_addr().ok())
        .and_then(mcp_base)
    {
        state.extensions.serve_http_at(base);
    }
    tracing::info!(socket = %socket_path.display(), "Uniji daemon listening");

    state.extensions.started(&socket_path).await;

    let served = serve_all(listener, ws_listener, state).await;
    drop(claim);
    served
}

/// Where an agent on this machine reaches the listener; `None` for any address
/// but `127.0.0.1`, `::1` or every interface, since rmcp's default `Host`
/// allowlist names only those.
fn mcp_base(bound: SocketAddr) -> Option<String> {
    let v4 = std::net::Ipv4Addr::LOCALHOST;
    let v6 = std::net::Ipv6Addr::LOCALHOST;
    let ip: std::net::IpAddr = match bound.ip() {
        std::net::IpAddr::V4(ip) if ip == v4 || ip.is_unspecified() => v4.into(),
        std::net::IpAddr::V6(ip) if ip == v6 || ip.is_unspecified() => v6.into(),
        _ => return None,
    };
    Some(format!("http://{}", SocketAddr::new(ip, bound.port())))
}

fn start_watchers(state: &Arc<SharedState>) {
    usage::watch(state, usage::discovered());
    transcript::held::watch(state);
    state.push.start();
    restart::guard(state);
    worktree_removal::watch(state);
}

/// Serves the Uniji protocol on every transport this daemon was asked for.
///
/// Both listeners arrive already **bound**, never as an address or a path to
/// bind here: an extension starts between the bind and the first accept, and
/// may start a process whose first act is to connect ([`ipc::bind`],
/// [`ws::bind`]). It also means a `--listen` that cannot be bound fails before
/// any extension has started, rather than after.
///
/// The absent WebSocket listener is the whole of "off by default": there is no
/// address to fall back to and nothing to default, so a daemon that was handed
/// none cannot serve TCP.
pub(crate) async fn serve_all(
    listener: UnixListener,
    ws_listener: Option<(TcpListener, uniji_server::devices::DeviceStore)>,
    state: Arc<state::SharedState>,
) -> anyhow::Result<()> {
    let Some((ws_listener, gate)) = ws_listener else {
        return ipc::serve_on(listener, state).await;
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
    // Both listeners share one shutdown signal; `try_join!` so either one failing stops the
    // daemon rather than leaving it half-served.
    tokio::try_join!(
        ipc::serve_on(listener, state.clone()),
        ws::serve_on(ws_listener, state, Some(gate)),
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::mcp_base;

    #[test]
    fn the_mcp_endpoints_are_offered_only_where_their_host_is_allowed() {
        let base = |addr: &str| mcp_base(addr.parse().expect("an address"));
        assert_eq!(
            base("127.0.0.1:8450").as_deref(),
            Some("http://127.0.0.1:8450")
        );
        assert_eq!(
            base("0.0.0.0:8450").as_deref(),
            Some("http://127.0.0.1:8450")
        );
        assert_eq!(base("[::]:8450").as_deref(), Some("http://[::1]:8450"));
        assert_eq!(base("127.0.0.2:8450"), None);
        assert_eq!(base("100.64.0.7:8450"), None);
    }
}
