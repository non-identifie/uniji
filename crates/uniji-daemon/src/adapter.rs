//! The adapter registry: named ACP adapters, each with its own connection.
//!
//! The daemon used to own exactly one adapter subprocess for its whole
//! lifetime. It now owns a registry of *named* adapters and routes each
//! session to one of them, which is what lets two vendors be live at once.
//!
//! Two properties shape the design:
//!
//! - **Adapters spawn lazily.** Declaring three adapters must not cost three
//!   subprocesses on an idle daemon, so a handle holds no channel until its
//!   first session asks for one.
//! - **A runner is a boxed factory**, not a command string. The indirection
//!   buys the test seam with the same mechanism as the laziness: a production
//!   handle closes over a command line and spawns a subprocess, while a test
//!   handle closes over an in-process stub component. Nothing about
//!   multi-adapter behaviour then needs `npx` to be exercised.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::{Result, anyhow};
use futures::future::BoxFuture;
use tokio::sync::{Mutex, mpsc};

use crate::adapter_exit::AdapterExit;
use crate::lifecycle::{CloseReason, Lifecycle};
use uniji_config::ADAPTER_ID_SEPARATOR;
use uniji_protocol::RpcError;

#[cfg(test)]
use crate::sequence::SequencedEvent;
use crate::session_file::Transcript;
use crate::state::{DaemonCommand, SharedState};

/// The outcome of one bring-up: `Ok(())` once the connection is serving,
/// `Err(reason)` if it never got there.
type BringUpOutcome = Result<(), String>;
type BringUpTx = tokio::sync::oneshot::Sender<BringUpOutcome>;
type BringUpRx = tokio::sync::oneshot::Receiver<BringUpOutcome>;

/// How a connection reports the outcome of its own bring-up.
///
/// Exactly one of `ready` and `fail` takes effect:
/// the runner raises `ready` once its ACP `initialize` has succeeded, and the
/// task that owns the runner raises `fail` if the future returned before that
/// ever happened. Whichever lands first wins, so a runner that fails *after*
/// coming up cannot retroactively fail a session that was already created.
#[derive(Debug, Clone)]
pub struct ReadySignal {
    tx: Arc<std::sync::Mutex<Option<BringUpTx>>>,
}

impl ReadySignal {
    fn new() -> (Self, BringUpRx) {
        let (tx, rx) = tokio::sync::oneshot::channel();
        (
            Self {
                tx: Arc::new(std::sync::Mutex::new(Some(tx))),
            },
            rx,
        )
    }

    fn take(&self) -> Option<BringUpTx> {
        // Recovered from poison rather than propagated: a missed signal would hang a pending
        // session forever.
        match self.tx.lock() {
            Ok(mut slot) => slot.take(),
            Err(poisoned) => poisoned.into_inner().take(),
        }
    }

    /// Report that this connection is up and serving.
    pub fn ready(&self) {
        if let Some(tx) = self.take() {
            let _ = tx.send(Ok(()));
        }
    }

    /// Report that this connection never came up, and why.
    pub(crate) fn fail(&self, message: impl Into<String>) {
        if let Some(tx) = self.take() {
            let _ = tx.send(Err(message.into()));
        }
    }
}

/// Everything a runner needs to drive one adapter connection.
pub struct AdapterCtx {
    /// The adapter's declared name, which prefixes every session id it mints.
    pub name: String,
    /// Which connection of this adapter the runner is driving. An adapter
    /// that dies and is respawned gets a fresh generation, so a late cleanup
    /// cannot fail the replacement's sessions.
    pub generation: u64,
    /// The command the adapter is declared with as this connection starts.
    pub command: String,
    /// The commands the daemon routes to this connection.
    pub cmd_rx: mpsc::UnboundedReceiver<DaemonCommand>,
    /// The daemon's state, which the connection reads and publishes into.
    pub state: Arc<SharedState>,
    /// Raise this once the connection is serving — a session request is
    /// blocked on it, so a runner that never signals never returns a session.
    pub ready: ReadySignal,
}

impl fmt::Debug for AdapterCtx {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AdapterCtx")
            .field("name", &self.name)
            .field("generation", &self.generation)
            .field("command", &self.command)
            .finish_non_exhaustive()
    }
}

/// Drives one adapter connection until it ends. Boxed so a registry can hold
/// production and test adapters side by side.
pub type AdapterRunner = Arc<dyn Fn(AdapterCtx) -> BoxFuture<'static, Result<()>> + Send + Sync>;

/// Routing a session to an adapter failed.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum AdapterError {
    /// The session named an adapter this daemon does not declare.
    Unknown {
        /// The name asked for.
        name: String,
        /// The names declared, in declaration order.
        available: Vec<String>,
    },
    /// The adapter's connection never came up. Carries the underlying reason
    /// verbatim: it is the only actionable half of the message.
    BringUp {
        /// The adapter that failed.
        name: String,
        /// Why its connection never came up.
        message: String,
    },
    /// A session named no adapter and none is declared.
    NoneDeclared,
}

impl fmt::Display for AdapterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unknown { name, available } if available.is_empty() => write!(
                f,
                "no agent named {name} is configured, and this daemon declares none: \
                 run `uniji config check`, or check the agents the daemon was started with"
            ),
            Self::Unknown { name, available } => write!(
                f,
                "no agent named {name} is configured; this daemon declares: {}. \
                 Run `uniji config check`, or check the agents the daemon was started with",
                available.join(", ")
            ),
            Self::BringUp { name, message } => {
                write!(f, "adapter {name:?} failed to start: {message}")
            }
            Self::NoneDeclared => f.write_str(uniji_config::NO_ADAPTER_HINT),
        }
    }
}

impl std::error::Error for AdapterError {}

impl AdapterError {
    /// The refusal when the caller named this adapter in its params.
    pub(crate) fn named_refusal(&self) -> RpcError {
        match self {
            Self::Unknown { name, available } => {
                RpcError::unknown_agent(name, self.to_string(), Some(available))
            }
            Self::BringUp { .. } | Self::NoneDeclared => self.unavailable(),
        }
    }

    /// The refusal when the adapter is the session's own: the caller named
    /// none, so has no params to correct even if it is no longer declared.
    pub(crate) fn unavailable(&self) -> RpcError {
        match self {
            Self::Unknown { name, .. } => RpcError::not_configured(name, self.to_string()),
            Self::BringUp { name, message } => {
                RpcError::cannot_run(name, self.to_string(), Some(message))
            }
            Self::NoneDeclared => RpcError::no_provider(self.to_string()),
        }
    }
}

/// The adapter's current connection: which generation it is, and how to
/// reach it.
struct LiveConnection {
    generation: u64,
    /// The adapter's declared command when this connection started.
    command: String,
    cmd_tx: mpsc::UnboundedSender<DaemonCommand>,
    /// Finishing what it has in flight; new work goes to a fresh connection.
    retiring: bool,
    /// Adopted, with the re-attach still binding the sessions it holds, which
    /// bind to it as it is: the re-attach decides whether it retires.
    adopting: bool,
}

struct Held {
    generation: u64,
    sessions: HashSet<String>,
}

fn lock_held(held: &std::sync::Mutex<Option<Held>>) -> std::sync::MutexGuard<'_, Option<Held>> {
    held.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

struct AdapterHandle {
    runner: AdapterRunner,
    /// The sessions an adopted host's adapter already holds, which bind
    /// without asking the adapter to load them.
    held: std::sync::Mutex<Option<Held>>,
    /// `None` until this adapter's first session — the laziness lives here.
    connection: Mutex<Option<LiveConnection>>,
    /// Connections finishing their work after a fresh one took the slot, by
    /// generation. Holding a sender here is what keeps each one open.
    retiring: std::sync::Mutex<HashMap<u64, mpsc::UnboundedSender<DaemonCommand>>>,
    next_generation: AtomicU64,
}

impl AdapterHandle {
    fn new(runner: AdapterRunner, next_generation: u64) -> Self {
        Self {
            runner,
            held: std::sync::Mutex::new(None),
            connection: Mutex::new(None),
            retiring: std::sync::Mutex::default(),
            next_generation: AtomicU64::new(next_generation),
        }
    }
}

fn check_name(name: &str) -> Result<()> {
    if name.contains(ADAPTER_ID_SEPARATOR) {
        return Err(anyhow!(
            "adapter name {name:?} must not contain {ADAPTER_ID_SEPARATOR:?}"
        ));
    }
    Ok(())
}

/// The adapters a daemon declares, by name, each spawned on its first session.
pub struct AdapterRegistry {
    /// The names declared now, in declaration order, so the default and any listing are
    /// deterministic.
    declared: std::sync::RwLock<Vec<String>>,
    /// Every adapter ever declared: one a reload removes keeps its handle, so what it still
    /// runs keeps serving and a later return does not mint its generations again.
    handles: std::sync::RwLock<HashMap<String, Arc<AdapterHandle>>>,
    /// The next generation of each adapter with no handle yet, raised past what a restored
    /// session or a foreign host holds, so one a reload adds does not mint those again.
    unhandled_floors: std::sync::Mutex<HashMap<String, u64>>,
    pub(crate) host_acks: uniji_adapter_host::host_ack::HostAckRegistry,
    /// By adapter and generation, kept only while a [`GenerationHold`] can
    /// still read how that connection ended.
    generations: Arc<Generations>,
}

type Generations = std::sync::Mutex<HashMap<(String, u64), Generation>>;

#[derive(Default)]
struct Generation {
    holds: usize,
    ended: Option<Ended>,
}

/// Keeps how one connection ended readable: a bind holds one from the moment
/// its connection hands it out until it has read whether that connection ended,
/// and the connection's own end holds one while it ends its sessions.
pub(crate) struct GenerationHold {
    generations: Arc<Generations>,
    key: (String, u64),
}

impl Drop for GenerationHold {
    fn drop(&mut self) {
        let mut generations = lock_generations(&self.generations);
        if let Some(generation) = generations.get_mut(&self.key) {
            generation.holds = generation.holds.saturating_sub(1);
            if generation.holds == 0 {
                generations.remove(&self.key);
            }
        }
    }
}

fn lock_generations(
    generations: &Generations,
) -> std::sync::MutexGuard<'_, HashMap<(String, u64), Generation>> {
    generations
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[derive(Clone)]
struct Ended {
    headline: String,
    stderr: Option<String>,
}

impl fmt::Debug for AdapterRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AdapterRegistry")
            .field("declared", &self.names())
            .finish_non_exhaustive()
    }
}

impl AdapterRegistry {
    /// Build from named runners in declaration order; the first is the
    /// default adapter.
    ///
    /// # Errors
    ///
    /// A name declared twice, or one containing the adapter id separator.
    pub fn new(entries: Vec<(String, AdapterRunner)>) -> Result<Self> {
        let mut order = Vec::with_capacity(entries.len());
        let mut handles = HashMap::with_capacity(entries.len());
        for (name, runner) in entries {
            if handles.contains_key(&name) {
                return Err(anyhow!("adapter {name:?} declared more than once"));
            }
            check_name(&name)?;
            order.push(name.clone());
            handles.insert(name, Arc::new(AdapterHandle::new(runner, 1)));
        }

        Ok(Self {
            declared: std::sync::RwLock::new(order),
            handles: std::sync::RwLock::new(handles),
            unhandled_floors: std::sync::Mutex::default(),
            host_acks: uniji_adapter_host::host_ack::HostAckRegistry::default(),
            generations: Arc::default(),
        })
    }

    /// Taken while `adapter`'s connection `generation` still runs: a hold taken
    /// after its last one dropped finds its end forgotten.
    pub(crate) fn hold(&self, adapter: &str, generation: u64) -> GenerationHold {
        let key = (adapter.to_string(), generation);
        lock_generations(&self.generations)
            .entry(key.clone())
            .or_default()
            .holds += 1;
        GenerationHold {
            generations: self.generations.clone(),
            key,
        }
    }

    fn record_ended(&self, adapter: &str, generation: u64, ended: Ended) {
        lock_generations(&self.generations)
            .entry((adapter.to_string(), generation))
            .or_default()
            .ended = Some(ended);
    }

    fn ended(&self, adapter: &str, generation: u64) -> Option<Ended> {
        lock_generations(&self.generations)
            .get(&(adapter.to_string(), generation))
            .and_then(|generation| generation.ended.clone())
    }

    /// Declared adapter names, in declaration order.
    pub(crate) fn names(&self) -> Vec<String> {
        self.read_declared().clone()
    }

    /// The first adapter declared now.
    pub(crate) fn default_name(&self) -> Option<String> {
        self.read_declared().first().cloned()
    }

    pub(crate) fn is_declared(&self, name: &str) -> bool {
        self.read_declared().iter().any(|declared| declared == name)
    }

    /// Declares `names`, in that order, giving a name that never had a handle one running
    /// what `runner_for` builds for it. A name left out keeps its handle and loses only its
    /// declaration.
    ///
    /// # Errors
    ///
    /// A name declared twice, one containing the adapter id separator, or a new one with no
    /// `runner_for`; nothing changes.
    pub(crate) fn redeclare(
        &self,
        names: Vec<String>,
        runner_for: Option<&(dyn Fn(&str) -> AdapterRunner + Send + Sync)>,
    ) -> Result<()> {
        let mut handles = self.write_handles();
        let mut seen = HashSet::new();
        for name in &names {
            if !seen.insert(name.as_str()) {
                return Err(anyhow!("adapter {name:?} declared more than once"));
            }
            check_name(name)?;
            if runner_for.is_none() && !handles.contains_key(name) {
                return Err(anyhow!(
                    "adapter {name:?} is new, and this daemon was given no way to start one"
                ));
            }
        }
        if let Some(runner_for) = runner_for {
            let floors = self.lock_floors();
            for name in &names {
                if !handles.contains_key(name) {
                    let next = floors.get(name).copied().unwrap_or(1);
                    let handle = AdapterHandle::new(runner_for(name), next);
                    handles.insert(name.clone(), Arc::new(handle));
                }
            }
        }
        drop(handles);
        *self
            .declared
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = names;
        Ok(())
    }

    fn handle(&self, name: &str) -> Option<Arc<AdapterHandle>> {
        self.handles
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(name)
            .cloned()
    }

    fn write_handles(
        &self,
    ) -> std::sync::RwLockWriteGuard<'_, HashMap<String, Arc<AdapterHandle>>> {
        self.handles
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Raises `name`'s next generation to `next` at least, whether or not it has a handle.
    fn raise_generation(&self, name: &str, next: u64) {
        let handles = self
            .handles
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(handle) = handles.get(name) {
            handle.next_generation.fetch_max(next, Ordering::SeqCst);
            return;
        }
        let mut floors = self.lock_floors();
        let floor = floors.entry(name.to_string()).or_insert(next);
        *floor = (*floor).max(next);
    }

    fn lock_floors(&self) -> std::sync::MutexGuard<'_, HashMap<String, u64>> {
        self.unhandled_floors
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn read_declared(&self) -> std::sync::RwLockReadGuard<'_, Vec<String>> {
        self.declared
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn unknown(&self, name: String) -> AdapterError {
        AdapterError::Unknown {
            name,
            available: self.names(),
        }
    }

    /// Whether this adapter has a live connection. Only meaningful for
    /// asserting the laziness — nothing in the daemon branches on it, so it
    /// exists solely for the tests that pin lazy spawning.
    #[cfg(test)]
    pub(crate) async fn is_running(&self, name: &str) -> bool {
        match self.handle(name) {
            Some(handle) => handle.connection.lock().await.is_some(),
            None => false,
        }
    }

    #[cfg(test)]
    pub(crate) fn generations_kept(&self) -> usize {
        lock_generations(&self.generations).len()
    }

    /// Raise each named adapter's generation counter above the highest
    /// generation already minted into a restored session id.
    /// Without it, the first session after a restart could reproduce a restored
    /// `<adapter>:<generation>:<acp id>` and evict it from the session list.
    pub(crate) fn seed_generations(&self, floors: &HashMap<String, u64>) {
        for (name, floor) in floors {
            self.raise_generation(name, floor.saturating_add(1));
        }
    }

    /// Forget `name`'s connection if it is still `generation`, so a later
    /// session respawns the adapter instead of queueing into a channel nobody
    /// reads. Guarded on the generation because a respawn may already have
    /// replaced it.
    async fn clear_connection(&self, name: &str, generation: u64) {
        let Some(handle) = self.handle(name) else {
            return;
        };
        let mut slot = handle.connection.lock().await;
        if slot
            .as_ref()
            .is_some_and(|live| live.generation == generation)
        {
            *slot = None;
        }
        let mut held = lock_held(&handle.held);
        if held
            .as_ref()
            .is_some_and(|held| held.generation == generation)
        {
            *held = None;
        }
    }

    /// Keeps `generation` of `name` from being minted again while a host this
    /// daemon did not adopt still holds its socket path.
    pub(crate) fn reserve_generation(&self, name: &str, generation: u64) {
        self.raise_generation(name, generation.saturating_add(1));
    }

    /// Sends `name`'s next session to a fresh connection rather than
    /// `generation`, which keeps serving the sessions already bound to it.
    pub(crate) async fn mark_retiring(&self, name: &str, generation: u64) {
        let Some(handle) = self.handle(name) else {
            return;
        };
        if let Some(live) = handle.connection.lock().await.as_mut()
            && live.generation == generation
        {
            live.retiring = true;
            lock_retiring(&handle.retiring).insert(generation, live.cmd_tx.clone());
        }
    }

    /// Ends `name`'s adoption of `generation`, once the re-attach has bound
    /// the sessions it holds.
    pub(crate) async fn adopted(&self, name: &str, generation: u64) {
        if let Some(handle) = self.handle(name)
            && let Some(live) = handle.connection.lock().await.as_mut()
            && live.generation == generation
        {
            live.adopting = false;
        }
    }

    /// Lets go of a retired connection, which ends it once nothing else holds it.
    pub(crate) fn release_retired(&self, name: &str, generation: u64) {
        if let Some(handle) = self.handle(name) {
            lock_retiring(&handle.retiring).remove(&generation);
        }
    }

    /// [`Self::take_held`]'s answer, leaving it to be taken.
    pub(crate) fn holds_held(&self, name: &str, generation: u64, acp_session_id: &str) -> bool {
        self.handle(name).is_some_and(|handle| {
            lock_held(&handle.held).as_ref().is_some_and(|held| {
                held.generation == generation && held.sessions.contains(acp_session_id)
            })
        })
    }

    /// Whether `acp_session_id` lived on `name`'s adopted connection
    /// `generation` when it was adopted; true once, for its first bind.
    pub(crate) fn take_held(&self, name: &str, generation: u64, acp_session_id: &str) -> bool {
        self.handle(name).is_some_and(|handle| {
            lock_held(&handle.held).as_mut().is_some_and(|held| {
                held.generation == generation && held.sessions.remove(acp_session_id)
            })
        })
    }
}

fn lock_retiring(
    retiring: &std::sync::Mutex<HashMap<u64, mpsc::UnboundedSender<DaemonCommand>>>,
) -> std::sync::MutexGuard<'_, HashMap<u64, mpsc::UnboundedSender<DaemonCommand>>> {
    retiring
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// The command channel of `name`'s connection `generation`, whether it holds
/// the slot or is retiring beside a fresh one; never starts one.
pub async fn sender_for(
    state: &Arc<SharedState>,
    name: &str,
    generation: u64,
) -> Option<mpsc::UnboundedSender<DaemonCommand>> {
    let handle = state.adapters.handle(name)?;
    if let Some(live) = handle.connection.lock().await.as_ref()
        && live.generation == generation
        && !live.cmd_tx.is_closed()
    {
        return Some(live.cmd_tx.clone());
    }
    lock_retiring(&handle.retiring)
        .get(&generation)
        .filter(|cmd_tx| !cmd_tx.is_closed())
        .cloned()
}

/// # Errors
///
/// No adapter is declared as `name`.
pub(crate) fn declared(state: &SharedState, name: &str) -> Result<(), AdapterError> {
    let registry = &state.adapters;
    if registry.is_declared(name) {
        return Ok(());
    }
    Err(registry.unknown(name.to_string()))
}

/// The command channel of an adapter that is already connected, never starting one.
pub(crate) async fn running_sender(
    state: &Arc<SharedState>,
    name: &str,
) -> Option<mpsc::UnboundedSender<DaemonCommand>> {
    let handle = state.adapters.handle(name)?;
    let slot = handle.connection.lock().await;
    slot.as_ref()
        .filter(|existing| !existing.cmd_tx.is_closed())
        .map(|existing| existing.cmd_tx.clone())
}

/// Resolve `name` (or the default adapter) to a live command channel,
/// spawning the adapter's connection if this is its first session.
///
/// Free function rather than a method: the spawned runner needs the whole
/// `Arc<SharedState>`, and the registry lives *inside* that state.
///
/// # Errors
///
/// The name is not declared, none is declared, or the connection never came up.
pub async fn adapter_sender(
    state: &Arc<SharedState>,
    name: Option<&str>,
) -> Result<mpsc::UnboundedSender<DaemonCommand>, AdapterError> {
    let registry = &state.adapters;
    let Some(resolved) = name.map(str::to_string).or_else(|| registry.default_name()) else {
        return Err(AdapterError::NoneDeclared);
    };

    let Some(handle) = registry
        .handle(&resolved)
        .filter(|_| registry.is_declared(&resolved))
    else {
        return Err(registry.unknown(resolved));
    };

    let mut slot = handle.connection.lock().await;
    if let Some(existing) = slot.as_mut()
        && !existing.cmd_tx.is_closed()
        && !existing.retiring
        && !retire_upgraded(state, &handle, &resolved, existing)
    {
        return Ok(existing.cmd_tx.clone());
    }

    let generation = handle.next_generation.fetch_add(1, Ordering::SeqCst);
    let runner = handle.runner.clone();
    let command = state.adapter_command(&resolved).unwrap_or_default();
    tracing::info!(adapter = %resolved, generation, "spawning adapter connection on first use");
    bring_up(
        state,
        &mut slot,
        resolved,
        generation,
        command,
        None,
        move |ctx| runner(ctx),
    )
    .await
}

/// Whether `name`'s connection `generation` is retiring, retiring it first when
/// the adapter its host runs was upgraded since.
pub(crate) async fn retire_if_upgraded(
    state: &Arc<SharedState>,
    name: &str,
    generation: u64,
) -> bool {
    let Some(handle) = state.adapters.handle(name) else {
        return false;
    };
    // The slot's lock is held across a fresh connection's bring-up.
    if lock_retiring(&handle.retiring).contains_key(&generation) {
        return true;
    }
    let mut slot = handle.connection.lock().await;
    match slot.as_mut() {
        Some(live) if live.generation == generation => retire_upgraded(state, &handle, name, live),
        _ => lock_retiring(&handle.retiring).contains_key(&generation),
    }
}

/// Whether `live` is retiring, retiring it first when its adapter was upgraded or
/// its command changed. An adopted connection is left to the re-attach, which
/// decides that itself.
fn retire_upgraded(
    state: &Arc<SharedState>,
    handle: &AdapterHandle,
    name: &str,
    live: &mut LiveConnection,
) -> bool {
    if live.retiring {
        return true;
    }
    if live.adopting || live.cmd_tx.is_closed() {
        return false;
    }
    let Some(socket) = outdated_host(state, name, live) else {
        return false;
    };
    tracing::info!(adapter = %name, generation = live.generation, "retiring an adapter host whose adapter was upgraded or redeclared");
    live.retiring = true;
    lock_retiring(&handle.retiring).insert(live.generation, live.cmd_tx.clone());
    crate::drain::retire(state, name.to_string(), live.generation, socket);
    true
}

/// Retires the connection `name` holds now that it is no longer declared, so what it has in
/// flight finishes there and its host stops once none is left. A directly spawned adapter has
/// no host to drain, and is left to end with the sessions bound to it.
pub(crate) async fn retire_undeclared(state: &Arc<SharedState>, name: &str) {
    let Some(handle) = state.adapters.handle(name) else {
        return;
    };
    let mut slot = handle.connection.lock().await;
    let Some(live) = slot.as_mut() else {
        return;
    };
    if live.retiring || live.adopting || live.cmd_tx.is_closed() {
        return;
    }
    let Some(acks) = state.adapters.host_acks.get(name, live.generation) else {
        return;
    };
    tracing::info!(adapter = %name, generation = live.generation, "retiring an adapter host whose adapter is no longer declared");
    live.retiring = true;
    lock_retiring(&handle.retiring).insert(live.generation, live.cmd_tx.clone());
    crate::drain::retire(
        state,
        name.to_string(),
        live.generation,
        acks.socket().to_path_buf(),
    );
}

/// The socket of the host behind `live`, when `name` is now declared with another
/// command, or the program its command starts was replaced after that host started.
fn outdated_host(state: &SharedState, name: &str, live: &LiveConnection) -> Option<PathBuf> {
    let acks = state.adapters.host_acks.get(name, live.generation)?;
    let declared = state.adapter_command(name)?;
    let outdated = declared != live.command
        || shell_words::split(&declared).is_ok_and(|command| {
            crate::adapter_upgrade::runs_an_older_adapter(&command, acks.socket())
        });
    outdated.then(|| acks.socket().to_path_buf())
}

/// How long an adopted host has to answer `initialize`, which it does at once
/// unless its agent never did.
const ADOPT_TIMEOUT: Duration = Duration::from_secs(5);

/// Puts a connection to an adapter host that outlived the previous daemon
/// behind `name`, under the generation the host reports, as if this daemon had
/// spawned it. `held` is the ACP sessions the host says its adapter holds.
pub(crate) async fn adopt(
    state: &Arc<SharedState>,
    name: &str,
    generation: u64,
    held: Vec<String>,
    run: impl FnOnce(AdapterCtx) -> BoxFuture<'static, Result<()>> + Send + 'static,
) -> Result<(), AdapterError> {
    let registry = &state.adapters;
    let Some(handle) = registry.handle(name) else {
        return Err(registry.unknown(name.to_string()));
    };
    let mut slot = handle.connection.lock().await;
    handle
        .next_generation
        .fetch_max(generation.saturating_add(1), Ordering::SeqCst);
    *lock_held(&handle.held) = Some(Held {
        generation,
        sessions: held.into_iter().collect(),
    });
    tracing::info!(adapter = %name, generation, "adopting a running adapter host");
    let command = state.adapter_command(name).unwrap_or_default();
    let adopted = bring_up(
        state,
        &mut slot,
        name.to_string(),
        generation,
        command,
        Some(ADOPT_TIMEOUT),
        run,
    )
    .await;
    if adopted.is_err() {
        *lock_held(&handle.held) = None;
    } else if let Some(live) = slot.as_mut() {
        live.adopting = true;
    }
    adopted.map(|_| ())
}

/// Spawns the task driving one connection, publishes it in `slot`, and waits
/// for it to come up, for `within` at most. One that did not is out of `slot`
/// again, and its task ends once its host does.
async fn bring_up(
    state: &Arc<SharedState>,
    slot: &mut Option<LiveConnection>,
    resolved: String,
    generation: u64,
    command: String,
    within: Option<Duration>,
    run: impl FnOnce(AdapterCtx) -> BoxFuture<'static, Result<()>> + Send + 'static,
) -> Result<mpsc::UnboundedSender<DaemonCommand>, AdapterError> {
    let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
    let (ready, ready_rx) = ReadySignal::new();
    let ctx = AdapterCtx {
        name: resolved.clone(),
        generation,
        command: command.clone(),
        cmd_rx,
        state: state.clone(),
        ready: ready.clone(),
    };

    let state_for_task = state.clone();
    tokio::spawn(async move {
        let name = ctx.name.clone();
        let outcome = run(ctx).await;

        // Kept bare for a failed bring-up, which `AdapterError::BringUp` frames once; the
        // headline is for a connection that died under live sessions.
        let exit = match outcome {
            Ok(()) => AdapterExit::default(),
            Err(err) => err
                .downcast()
                .unwrap_or_else(|err| AdapterExit::new(Some(&err), None, "")),
        };
        let headline = exit.headline(&name);
        tracing::warn!(adapter = %name, generation, %headline, ?exit, "adapter connection ended");

        // Before the cleanup: a bring-up waiter holds the connection lock that
        // `clear_connection` needs. A no-op once the connection came up.
        ready.fail(exit.to_string());
        state_for_task.fixtures.hold_connection_end().await;

        // Only this generation's sessions: a replacement connection may already have taken over.
        let ending = state_for_task.adapters.hold(&name, generation);
        state_for_task.adapters.record_ended(
            &name,
            generation,
            Ended {
                headline,
                stderr: exit.stderr().map(str::to_string),
            },
        );
        fail_if_ended(&state_for_task, &name, generation).await;
        drop(ending);
        state_for_task
            .adapters
            .clear_connection(&name, generation)
            .await;
    });

    // Publish the connection before awaiting, so a concurrent session joins
    // this bring-up rather than starting a second one.
    *slot = Some(LiveConnection {
        generation,
        command,
        cmd_tx: cmd_tx.clone(),
        retiring: false,
        adopting: false,
    });
    // Hold the slot lock across the await deliberately: two sessions racing a
    // cold adapter must not spawn two subprocesses.
    let came_up = match within {
        None => ready_rx.await,
        Some(within) => tokio::time::timeout(within, ready_rx)
            .await
            .unwrap_or_else(|_| Ok(Err(format!("no answer to `initialize` within {within:?}")))),
    };
    match came_up {
        Ok(Ok(())) => Ok(cmd_tx),
        Ok(Err(message)) => {
            // Unpublished so the next session gets a fresh attempt.
            *slot = None;
            Err(AdapterError::BringUp {
                name: resolved,
                message,
            })
        }
        Err(_) => {
            *slot = None;
            Err(AdapterError::BringUp {
                name: resolved,
                message: "adapter connection ended without reporting a reason".to_string(),
            })
        }
    }
}

/// One session losing its adapter — read under the session lock, acted on
/// after it is released.
///
/// The transcript comes along because recording the turn's end takes a lock of
/// its own, and taking it while the session map is held is the ordering every
/// other emitter on this daemon avoids.
struct Lost {
    session_id: String,
    transcript: Arc<Transcript>,
    settled: crate::turn_end::Settled,
    abandoned_calls: Option<Vec<String>>,
}

/// Mark every live session belonging to one connection of `adapter` errored
/// and report each to clients.
///
/// Keyed on the generation as well as the name: an adapter that died and was
/// respawned must not have the replacement's fresh sessions marked dead by
/// the old connection's cleanup.
pub async fn fail_adapter_sessions(
    state: &Arc<SharedState>,
    adapter: &str,
    generation: u64,
    message: &str,
) {
    end_adapter_sessions(state, adapter, generation, message, None).await;
}

/// Ends the sessions of a connection that is over, for one bound while it was ending too.
pub(crate) async fn fail_if_ended(state: &Arc<SharedState>, adapter: &str, generation: u64) {
    if let Some(Ended { headline, stderr }) = state.adapters.ended(adapter, generation) {
        end_adapter_sessions(state, adapter, generation, &headline, stderr.as_deref()).await;
    }
}

async fn end_adapter_sessions(
    state: &Arc<SharedState>,
    adapter: &str,
    generation: u64,
    headline: &str,
    stderr: Option<&str>,
) {
    let message = match stderr {
        Some(stderr) => format!("{headline}\n{stderr}"),
        None => headline.to_string(),
    };
    let affected: Vec<Lost> = {
        let mut sessions = state.sessions.lock().await;
        sessions
            .iter_mut()
            .filter(|(_, entry)| {
                entry.adapter == adapter
                    && entry.generation == generation
                    && !entry.errored
                    && entry.prompt_tx.is_some()
            })
            .map(|(id, entry)| {
                entry.errored = true;
                // The task driving the turn is parked on the dead connection and never
                // reaches its own ending, so this one lowers the count.
                let settled = crate::turn_signal::lost_locked(state, id, entry, &message);
                // The turn task outlives its ACP session, so the open sender would route every
                // later prompt into the dead one; dropping it lets the next prompt rebind.
                entry.prompt_tx = None;
                // These hold the dead connection; the rebind rebuilds them.
                entry.config_handle = None;
                entry.steer_handle = None;
                entry.prompt_capabilities = None;
                Lost {
                    session_id: id.clone(),
                    transcript: Arc::clone(&entry.transcript),
                    settled,
                    abandoned_calls: entry.async_tasks.abandon(),
                }
            })
            .collect()
    };

    for Lost {
        session_id,
        transcript,
        settled,
        abandoned_calls,
    } in affected
    {
        crate::air_tasks::settle_abandoned(state, &session_id, &transcript, abandoned_calls).await;
        crate::turn_signal::lost(state, &session_id, &transcript, settled, headline, stderr).await;
        // The daemon session survives with its transcript and id; the reason says it was not
        // deleted.
        state.emit_lifecycle(Lifecycle::SessionClosed {
            session_id: session_id.clone(),
            reason: CloseReason::AdapterExited,
        });
    }
}

#[cfg(test)]
mod tests;
