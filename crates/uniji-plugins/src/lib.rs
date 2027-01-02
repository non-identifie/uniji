//! The plugin surface of the Uniji daemon: the commands, hooks and items a program contributes
//! once it connects, and the processes the daemon keeps running for it.
//!
//! **Experimental.** Nothing here is promised between versions: neither the messages in [`wire`],
//! nor this crate's Rust API. A server serves the surface only when it advertises
//! [`PLUGINS_KEY`]: the released `uniji` does, and a daemon that links no extension does not.
//!
//! ```
//! use uniji_plugins::wire::{HookEventNotification, SessionCloseReason};
//!
//! let hook: HookEventNotification = serde_json::from_value(serde_json::json!({
//!     "hook_event_name": "SessionEnd", "session_id": "claude:7f3a", "reason": "adapter_exited",
//! }))?;
//! let HookEventNotification::SessionEnd { reason, .. } = hook else {
//!     panic!("another event");
//! };
//! assert_eq!(reason, SessionCloseReason::AdapterExited);
//! # Ok::<(), serde_json::Error>(())
//! ```

// docs/plugin-protocol.md

pub mod commands;
pub mod hooks;
pub mod host;
pub mod items;
mod restarts;
pub mod wire;

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use futures::future::BoxFuture;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tokio::sync::{broadcast, oneshot};
use tokio::task::JoinHandle;
use uniji_daemon::agent_plugins::{AgentPlugins, LIST_PLUGINS};
use uniji_daemon::extension::{
    ConnectionId, ContributedHook, DaemonExtension, Factory, Host, Peer, Reply, Seat, Unanswered,
};
use uniji_daemon::lifecycle::{CloseReason, Lifecycle};
use uniji_protocol::daemon::Profile;
use uniji_protocol::initialize::InitializeRequest;
use uniji_protocol::session::{Reference, ReferenceKind, SessionId};
use uniji_protocol::{Envelope, RpcError, meta};

use commands::{CommandRegistry, Invoker, Resolved};
use hooks::HookRegistry;
use host::{Board, PluginTokens, Supervisor};
use items::ItemRegistry;
use wire::{
    CommandInvokedNotification, CommandsChangedNotification, HookEvent, HookEventNotification,
    InvokeCommandRequest, InvokeCommandResponse, InvokeControlResponse, ItemReference,
    ListCommandsResponse, PublishItemsResponse, RegisterCommandsRequest, RegisterCommandsResponse,
    RegisterHooksRequest, RegisterHooksResponse, RequestAttentionRequest, RequestAttentionResponse,
    SessionCloseReason, SessionItem, SessionItems, SubscribeHooksRequest, SubscribeHooksResponse,
};

/// The capability of a server that serves the plugin surface.
pub const PLUGINS_KEY: &str = "sh.uniji/plugins";
/// The member of `sh.uniji/initialize` a spawned plugin presents its token in.
pub const TOKEN_MEMBER: &str = "pluginToken";

/// How long a plugin has to answer for a control, short of the 30 seconds a client waits on a
/// request.
pub const CONTROL_ANSWERED_WITHIN: Duration = Duration::from_secs(20);
/// The longest refusal passed on to a client, in characters.
pub const MAX_REFUSAL_CHARS: usize = 200;

type Subscriptions = Arc<Mutex<BTreeMap<ConnectionId, BTreeSet<HookEvent>>>>;

/// The plugin surface, linked into a daemon.
#[derive(Debug)]
pub struct PluginExtension {
    /// What every client can offer in its composer.
    pub commands: CommandRegistry,
    /// The tokens of the plugins' processes.
    pub tokens: Arc<PluginTokens>,
    subscriptions: Subscriptions,
    hooks: HookRegistry,
    items: ItemRegistry,
    control_answered_within: Duration,
    installed: AgentPlugins,
    board: Arc<Board>,
    /// What stops the processes, once they are started.
    running: Mutex<Option<(oneshot::Sender<()>, JoinHandle<()>)>>,
}

impl PluginExtension {
    /// One that keeps the processes of `installed` running.
    #[must_use]
    pub fn new(installed: &AgentPlugins) -> Arc<Self> {
        Self::answered_within(installed, CONTROL_ANSWERED_WITHIN)
    }

    /// [`Self::new`], giving a plugin `control_answered_within` to answer for a control.
    #[must_use]
    pub fn answered_within(
        installed: &AgentPlugins,
        control_answered_within: Duration,
    ) -> Arc<Self> {
        Arc::new(Self {
            hooks: HookRegistry::default(),
            installed: installed.clone(),
            board: Arc::new(Board::of(installed)),
            running: Mutex::default(),
            items: ItemRegistry::default(),
            control_answered_within,
            commands: CommandRegistry::default(),
            tokens: Arc::default(),
            subscriptions: Subscriptions::default(),
        })
    }

    /// One for the plugins a daemon reads.
    pub fn factory() -> Factory {
        Box::new(|seat: &Seat<'_>| -> Arc<dyn DaemonExtension> { Self::new(seat.agent_plugins) })
    }

    fn running(&self) -> std::sync::MutexGuard<'_, Option<(oneshot::Sender<()>, JoinHandle<()>)>> {
        self.running.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn subscriptions(
        &self,
    ) -> std::sync::MutexGuard<'_, BTreeMap<ConnectionId, BTreeSet<HookEvent>>> {
        self.subscriptions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn serve(&self, method: &str, params: Value, host: &Host) -> Result<Reply, RpcError> {
        match method {
            wire::method::LIST_COMMANDS => encode(&ListCommandsResponse {
                commands: self.commands.snapshot(),
            })
            .map(Reply::from),
            wire::method::INVOKE_COMMAND => self.invoke(&decode(params)?).map(Reply::from),
            wire::method::SUBSCRIBE_HOOKS => self.subscribe(plugin(host, method)?, params, host),
            wire::method::REGISTER_COMMANDS => self
                .register(plugin(host, method)?, params, host)
                .map(Reply::from),
            wire::method::REGISTER_HOOKS => {
                let peer = plugin(host, method)?;
                let params: RegisterHooksRequest = decode(params)?;
                let hooks = self
                    .hooks
                    .register(peer, params.plugin, params.hooks)
                    .map_err(RpcError::invalid_params)?;
                encode(&RegisterHooksResponse { hooks }).map(Reply::from)
            }
            LIST_PLUGINS => encode(&self.board.listing()).map(Reply::from),
            unknown => Err(RpcError::method_not_found(unknown)),
        }
    }

    /// Replaces whatever the connection subscribed to before.
    fn subscribe(&self, peer: &Peer, params: Value, host: &Host) -> Result<Reply, RpcError> {
        let params: SubscribeHooksRequest = decode(params)?;
        let events: BTreeSet<HookEvent> = params.events.into_iter().collect();
        if let Some(event) = events.iter().find(|event| !event.notifies_plugins()) {
            return Err(RpcError::invalid_params(format!(
                "{event} is not delivered to plugins by this build"
            )));
        }
        let result = encode(&SubscribeHooksResponse {
            events: events.iter().copied().collect(),
        })?;
        // `DaemonStart` cannot be broadcast at boot: a plugin the daemon
        // spawns connects strictly afterwards.
        let follow_ups = if events.contains(&HookEvent::DaemonStart) {
            let started = encode(&HookEventNotification::DaemonStart {
                protocol_version: peer.protocol_version().to_string(),
            })?;
            vec![Envelope::notification(
                wire::notification::HOOK_EVENT,
                started,
            )]
        } else {
            Vec::new()
        };
        let first = self.subscriptions().insert(peer.id(), events).is_none();
        if first {
            tokio::spawn(forward(
                host.lifecycle(),
                peer.clone(),
                self.subscriptions.clone(),
            ));
        }
        Ok(Reply { result, follow_ups })
    }

    /// Replaces whatever the connection registered before. Keyed on the
    /// connection, so a plugin cannot deregister another by claiming its name.
    fn register(&self, peer: &Peer, params: Value, host: &Host) -> Result<Value, RpcError> {
        let params: RegisterCommandsRequest = decode(params)?;
        let name = params.plugin.clone();
        let owner = peer.clone();
        let invoke = Invoker::new(move |invocation: CommandInvokedNotification| {
            serde_json::to_value(&invocation)
                .is_ok_and(|params| owner.notify(wire::notification::COMMAND_INVOKED, params))
        });
        self.commands
            .register(peer.id(), params.plugin, params.commands, invoke)
            .map_err(|err| RpcError::invalid_params(err.to_string()))?;
        self.publish_commands(host);
        encode(&RegisterCommandsResponse {
            commands: self
                .commands
                .snapshot()
                .into_iter()
                .filter(|command| command.plugin == name)
                .collect(),
        })
    }

    /// Acknowledges delivery, not completion: the command's effect arrives
    /// through the session methods the plugin calls on its own connection.
    fn invoke(&self, params: &InvokeCommandRequest) -> Result<Value, RpcError> {
        let (invoke, command) = match self.commands.resolve(&params.name) {
            Resolved::Found { invoke, command } => (invoke, command),
            Resolved::Unknown => return Err(wire::unknown_command(&params.name)),
            Resolved::Ambiguous(candidates) => {
                return Err(wire::ambiguous_command(&params.name, &candidates));
            }
        };
        if !invoke.invoke(CommandInvokedNotification {
            command,
            session_id: params.session_id.clone(),
            args: params.args.clone(),
        }) {
            return Err(wire::unknown_command(&params.name));
        }
        encode(&InvokeCommandResponse {})
    }

    /// Recorded before the future is polled, so two publications of one connection keep their
    /// order.
    fn publish_items(
        &self,
        params: Value,
        host: Host,
    ) -> BoxFuture<'static, Result<Reply, RpcError>> {
        let recorded = plugin(&host, wire::method::PUBLISH_ITEMS).and_then(|peer| {
            self.items
                .publish(peer, decode(params)?)
                .map_err(RpcError::invalid_params)
        });
        Box::pin(async move {
            let recorded = recorded?;
            republish(&host, &recorded.moved).await;
            let mut unknown_sessions = Vec::new();
            for session_id in recorded.named {
                if !host.has_session(&session_id).await {
                    unknown_sessions.push(session_id);
                }
            }
            encode(&PublishItemsResponse { unknown_sessions }).map(Reply::from)
        })
    }

    async fn invoke_control(&self, params: Value) -> Result<Reply, RpcError> {
        let offered = self
            .items
            .asked(decode(params)?)
            .map_err(RpcError::invalid_params)?;
        let Some((peer, asked)) = offered else {
            return Err(wire::unknown_control());
        };
        let answered = peer.request(wire::method::CONTROL_INVOKED, encode(&asked)?);
        match tokio::time::timeout(self.control_answered_within, answered).await {
            Ok(Ok(_)) => encode(&InvokeControlResponse {}).map(Reply::from),
            Ok(Err(Unanswered::Refused(error))) => {
                Err(wire::control_refused(&sentence(&error.message)))
            }
            _ => Err(wire::control_unanswered()),
        }
    }

    /// Snapshot and send are one critical section: taken separately, two
    /// publishers can interleave so the older snapshot is sent last.
    fn publish_commands(&self, host: &Host) {
        self.commands.publish(|commands| {
            match (CommandsChangedNotification { commands }).into_event() {
                Ok(event) => host.publish(event),
                Err(error) => tracing::warn!(%error, "commands_changed did not serialize"),
            }
        });
    }
}

/// The item's state stays on the row, which a client holds live.
fn reference(SessionItem { plugin, item }: SessionItem) -> Reference {
    let kind = ReferenceKind::Other(wire::ITEM_REFERENCE.into());
    let mut reference = Reference::new(kind, item.label);
    reference.uri = Some(item.url);
    let names = ItemReference {
        plugin,
        id: item.id,
    };
    meta::put(&mut reference.meta, wire::ITEM_KEY, &names);
    reference
}

impl DaemonExtension for PluginExtension {
    fn owns(&self, method: &str) -> bool {
        matches!(
            method,
            wire::method::LIST_COMMANDS
                | wire::method::INVOKE_COMMAND
                | wire::method::SUBSCRIBE_HOOKS
                | wire::method::REGISTER_COMMANDS
                | wire::method::REGISTER_HOOKS
                | wire::method::REQUEST_ATTENTION
                | wire::method::PUBLISH_ITEMS
                | wire::method::INVOKE_CONTROL
                | LIST_PLUGINS
                | wire::notification::COMMANDS_CHANGED
        )
    }

    /// The contribution methods refuse a client with a code of their own.
    fn grants(&self, _profile: Profile, _method: &str) -> bool {
        true
    }

    fn capability(&self) -> (&'static str, Value) {
        (PLUGINS_KEY, json!({}))
    }

    fn handle(
        &self,
        method: &str,
        params: Value,
        host: Host,
    ) -> BoxFuture<'_, Result<Reply, RpcError>> {
        match method {
            wire::method::REQUEST_ATTENTION => Box::pin(request_attention(params, host)),
            wire::method::PUBLISH_ITEMS => self.publish_items(params, host),
            wire::method::INVOKE_CONTROL => Box::pin(self.invoke_control(params)),
            _ => Box::pin(std::future::ready(self.serve(method, params, &host))),
        }
    }

    fn serves_beside(&self, method: &str) -> bool {
        method == wire::method::INVOKE_CONTROL
    }

    /// A token this daemon handed a plugin pins its holder to the trusted
    /// profile. Read as a member on its own: an undecodable sibling reads the
    /// rest of `sh.uniji/initialize` as absent.
    fn admit(&self, initialize: &InitializeRequest) -> Result<(), RpcError> {
        let Some(presented) = presented(initialize) else {
            return Ok(());
        };
        if !presented
            .as_str()
            .is_some_and(|token| self.tokens.holds(token))
        {
            return Err(RpcError::invalid_params(
                "pluginToken was not handed out by this daemon",
            ));
        }
        if Profile::declared(initialize) != Profile::Trusted {
            return Err(RpcError::invalid_params(
                "a connection presenting a pluginToken must initialize as trusted",
            ));
        }
        Ok(())
    }

    fn joined(&self, peer: &Peer, initialize: &InitializeRequest) {
        if let Some(token) = presented(initialize).and_then(Value::as_str) {
            self.tokens.present(token, peer);
        }
    }

    fn started<'a>(&'a self, socket: &'a Path) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let mut supervisor = Supervisor::new(
                self.installed.clone(),
                socket.to_path_buf(),
                self.tokens.clone(),
                self.board.clone(),
            );
            supervisor.look(tokio::time::Instant::now());
            let (stop, stopping) = oneshot::channel();
            let running = tokio::spawn(supervisor.run(async {
                let _ = stopping.await;
            }));
            *self.running() = Some((stop, running));
        })
    }

    fn stopped(&self) -> BoxFuture<'_, ()> {
        let running = self.running().take();
        Box::pin(async move {
            if let Some((stop, running)) = running {
                let _ = stop.send(());
                let _ = running.await;
            }
        })
    }

    fn hooks(&self) -> Vec<ContributedHook> {
        self.hooks.contributed(self.board.hooks())
    }

    fn row_keys(&self, session_id: &SessionId) -> Vec<(&'static str, Value)> {
        let items = self.items.of(session_id);
        if items.is_empty() {
            return Vec::new();
        }
        encode(&SessionItems { items })
            .map(|items| (wire::ITEMS_KEY, items))
            .into_iter()
            .collect()
    }

    fn references<'a>(&'a self, session_id: &'a SessionId) -> BoxFuture<'a, Vec<Reference>> {
        let items = self.items.of(session_id);
        Box::pin(std::future::ready(
            items.into_iter().map(reference).collect(),
        ))
    }

    fn disconnected(&self, connection: ConnectionId, host: &Host) {
        self.tokens.left(connection);
        let moved = self.items.withdraw(connection);
        // No runtime is left to send from while the daemon goes down, and no client to send to.
        if !moved.is_empty()
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            let host = host.clone();
            runtime.spawn(async move { republish(&host, &moved).await });
        }
        self.hooks.unregister(connection);
        self.subscriptions().remove(&connection);
        if self.commands.unregister(connection) {
            self.publish_commands(host);
        }
    }
}

/// The token a connection says it was handed.
fn presented(initialize: &InitializeRequest) -> Option<&Value> {
    meta::member(
        initialize.meta.as_ref(),
        meta::key::INITIALIZE,
        TOKEN_MEMBER,
    )
}

async fn republish(host: &Host, sessions: &[SessionId]) {
    for session_id in sessions {
        host.republish(session_id).await;
    }
}

/// A plugin's refusal as one short line.
fn sentence(message: &str) -> String {
    let line = message.trim().lines().next().unwrap_or_default().trim();
    if line.is_empty() {
        return "The plugin refused, and did not say why.".into();
    }
    line.chars().take(MAX_REFUSAL_CHARS).collect()
}

async fn request_attention(params: Value, host: Host) -> Result<Reply, RpcError> {
    plugin(&host, wire::method::REQUEST_ATTENTION)?;
    let asked: RequestAttentionRequest = decode(params)?;
    host.request_attention(&asked.session_id, &asked.reason)
        .await?;
    encode(&RequestAttentionResponse {}).map(Reply::from)
}

fn plugin<'a>(host: &'a Host, method: &str) -> Result<&'a Peer, RpcError> {
    host.peer()
        .filter(|peer| peer.profile() == Profile::Trusted)
        .ok_or_else(|| wire::plugin_profile_required(method))
}

/// Hands one plugin the hooks it subscribed to until its connection ends. One that lags behind
/// loses the hooks it missed; one that stops reading its socket is disconnected.
async fn forward(
    mut lifecycle: broadcast::Receiver<Lifecycle>,
    peer: Peer,
    subscriptions: Subscriptions,
) {
    loop {
        let event = tokio::select! {
            () = peer.gone() => return,
            event = lifecycle.recv() => event,
        };
        let hook = match event {
            Ok(event) => hook(event),
            Err(broadcast::error::RecvError::Lagged(missed)) => {
                tracing::warn!(missed, "a plugin lagged; hooks were dropped for it");
                continue;
            }
            Err(broadcast::error::RecvError::Closed) => return,
        };
        let Some(hook) = hook else { continue };
        let wanted = subscriptions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&peer.id())
            .is_some_and(|events| events.contains(&hook.event()));
        if !wanted {
            continue;
        }
        let Ok(params) = serde_json::to_value(&hook) else {
            continue;
        };
        if !peer.deliver(wire::notification::HOOK_EVENT, params).await {
            return;
        }
    }
}

fn hook(event: Lifecycle) -> Option<HookEventNotification> {
    Some(match event {
        Lifecycle::SessionStarted(started) => HookEventNotification::SessionStart(started),
        Lifecycle::SessionClosed { session_id, reason } => HookEventNotification::SessionEnd {
            session_id,
            reason: match reason {
                CloseReason::AdapterExited => SessionCloseReason::AdapterExited,
                CloseReason::ClientRequested => SessionCloseReason::ClientRequested,
                _ => return None,
            },
        },
        Lifecycle::TurnEnded(turn) => HookEventNotification::Stop(turn),
        Lifecycle::SessionArchived(archived) => HookEventNotification::PostArchive(archived),
        _ => return None,
    })
}

fn decode<T: DeserializeOwned>(params: Value) -> Result<T, RpcError> {
    serde_json::from_value(params).map_err(|error| RpcError::invalid_params(error.to_string()))
}

fn encode(result: &impl Serialize) -> Result<Value, RpcError> {
    serde_json::to_value(result).map_err(|error| RpcError::internal_error(error.to_string()))
}
