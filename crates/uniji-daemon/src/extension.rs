//! The private, in-process seam a linked extension serves the daemon through.
//! It carries no stability promise and no public API.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use uniji_server::backend::Notice;

use agent_client_protocol::v1::schema::{EnvVariable, McpServer, McpServerHttp, McpServerStdio};
use futures::future::BoxFuture;
use serde_json::Value;
use tokio::sync::{broadcast, mpsc, oneshot};
use uniji_protocol::entry::EntryBody;
use uniji_protocol::initialize::InitializeRequest;
use uniji_protocol::session::{Reference, SessionId, SessionInfo, SetupOffer};
use uniji_protocol::{Envelope, RpcError, event::Event, prompt::PromptRequest};
use uniji_server::sender::Sender;

use crate::agent_plugins::AgentPlugins;
use crate::declared_setup::DeclaredSetup;
use crate::hooks::Contributors;
use crate::ipc::Insertion;
use crate::lifecycle::Lifecycle;
use crate::mcp_http::{HttpMount, Mount};
use crate::peer_requests::PeerRequests;
use crate::recording::Recording;
use crate::session_token::SessionTokens;
use crate::state::SharedState;
use uniji_protocol::daemon::Profile;

pub use crate::hooks::{Answerer, Answers, ContributedHook};
pub use crate::peer_requests::Unanswered;

/// Builds an extension once the daemon knows what it runs on.
pub type Factory = Box<dyn FnOnce(&Seat<'_>) -> Arc<dyn DaemonExtension> + Send>;

/// What a daemon hands an extension as it links it.
#[derive(Debug, Clone, Copy)]
pub struct Seat<'a> {
    /// Where the daemon keeps its sessions, with its other files beside it.
    pub sessions_dir: &'a Path,
    /// The person's plugins, and what they approved of them for this daemon.
    pub agent_plugins: &'a AgentPlugins,
}

/// Builds the MCP endpoints from the daemon's socket and session tokens, after
/// every [`Factory`] has run.
pub type Mounts = Box<dyn FnOnce(&Path, &Arc<SessionTokens>) -> Vec<HttpMount> + Send>;

/// The environment variable a process the daemon starts finds the daemon by.
pub const SOCKET_ENV: &str = "UNIJI_SOCKET";

/// Identifies one connection for as long as the daemon runs.
pub type ConnectionId = u64;

/// The daemon's own MCP server, the session tools.
pub const SESSION_SERVER: &str = "uniji";

/// What a linked extension implements to serve methods of its own and to follow
/// the lifecycle of the sessions the daemon runs.
pub trait DaemonExtension: Send + Sync + 'static {
    /// Whether `method` is this extension's: a request it owns routes to
    /// [`Self::handle`], and a notification it publishes must be one it owns.
    fn owns(&self, method: &str) -> bool;

    /// Whether `profile` is granted `method`, one this extension owns.
    fn grants(&self, profile: Profile, _method: &str) -> bool {
        profile == Profile::Client
    }

    /// The MCP server this extension hands sessions, by which
    /// `[tools.<server>]` turns the whole extension off. `None` cannot be.
    fn server_name(&self) -> Option<&'static str> {
        None
    }

    /// Listed by `initialize` only while this extension is linked.
    fn capability(&self) -> (&'static str, Value);

    /// Serves one request this extension owns, reaching the daemon through
    /// `host`.
    fn handle(
        &self,
        method: &str,
        params: Value,
        host: Host,
    ) -> BoxFuture<'_, Result<Reply, RpcError>>;

    /// Whether `method`, one this extension owns, waits on none of the connection's requests
    /// and holds none of them: [`Self::handle`]'s future is then dropped when the client cancels.
    fn serves_beside(&self, _method: &str) -> bool {
        false
    }

    /// Runs before a connection is promoted.
    ///
    /// # Errors
    ///
    /// The refusal its `initialize` is answered with.
    fn admit(&self, _initialize: &InitializeRequest) -> Result<(), RpcError> {
        Ok(())
    }

    /// A connection [`Self::admit`] let through, first or again on the same connection.
    fn joined(&self, _peer: &Peer, _initialize: &InitializeRequest) {}

    /// The daemon's socket is bound and nothing is served on it yet.
    fn started<'a>(&'a self, _socket: &'a Path) -> BoxFuture<'a, ()> {
        Box::pin(std::future::ready(()))
    }

    /// The daemon serves nothing any more, and exits once this ends.
    fn stopped(&self) -> BoxFuture<'_, ()> {
        Box::pin(std::future::ready(()))
    }

    /// The restored sessions can be prompted: what a previous daemon accepted and never
    /// handed over is sent now. Startup waits on it, so what may wait goes in a task.
    fn deliver_owed(&self, _host: Host) -> BoxFuture<'_, ()> {
        Box::pin(std::future::ready(()))
    }

    /// A connection ended, however it ended. Runs as it is dropped, so it must
    /// not block.
    fn disconnected(&self, _connection: ConnectionId, _host: &Host) {}

    /// Minted before the session's own id is known; each server's `bind`
    /// runs once the agent's reply names it.
    fn session_servers(&self, _reach: &Reach<'_>) -> Vec<SessionServer> {
        Vec::new()
    }

    /// The hooks it contributes now, in the order they run, after the person's own. Asked at
    /// each event, so it must not block.
    fn hooks(&self) -> Vec<ContributedHook> {
        Vec::new()
    }

    /// Runs under the session's transcript lock, so it must not block.
    fn annotate(&self, _session_id: &str, _body: &mut EntryBody) {}

    /// What it adds to a session's row, each value under a `_meta` key of its own beside
    /// `sh.uniji/session`. Runs under the session list's lock, so it must not block;
    /// [`Host::republish`] sends the row again once a value moves.
    fn row_keys(&self, _session_id: &SessionId) -> Vec<(&'static str, Value)> {
        Vec::new()
    }

    /// What it adds to `_sh.uniji/session/references`, each of a kind of its own. No lock is held.
    /// One whose `uri` is a web address stands for that address wherever a message names it.
    fn references<'a>(&'a self, _session_id: &'a SessionId) -> BoxFuture<'a, Vec<Reference>> {
        Box::pin(std::future::ready(Vec::new()))
    }

    /// `cut` is the first entry id the fork dropped.
    fn forked<'a>(
        &'a self,
        _from: &'a SessionId,
        _to: &'a SessionId,
        _cut: u64,
    ) -> BoxFuture<'a, ()> {
        Box::pin(std::future::ready(()))
    }

    /// `cut` is the first entry id the rewind dropped.
    fn rewound<'a>(&'a self, _session_id: &'a SessionId, _cut: u64) -> BoxFuture<'a, ()> {
        Box::pin(std::future::ready(()))
    }

    /// The session was deleted for good.
    fn deleted<'a>(&'a self, _session_id: &'a SessionId) -> BoxFuture<'a, ()> {
        Box::pin(std::future::ready(()))
    }

    /// The session was closed, and stays in the session list.
    fn closed<'a>(&'a self, _session_id: &'a SessionId) -> BoxFuture<'a, ()> {
        Box::pin(std::future::ready(()))
    }
}

/// What an extension answers a request with.
#[derive(Debug, Clone, PartialEq)]
pub struct Reply {
    /// The request's result.
    pub result: Value,
    /// Notifications for the connection that asked, written right after the
    /// result with nothing between them.
    pub follow_ups: Vec<Envelope>,
}

impl From<Value> for Reply {
    fn from(result: Value) -> Self {
        Self {
            result,
            follow_ups: Vec::new(),
        }
    }
}

/// A connection an extension can notify, and ask, on its own.
#[derive(Clone)]
pub struct Peer {
    pub(crate) id: ConnectionId,
    pub(crate) profile: Profile,
    pub(crate) protocol_version: uniji_protocol::initialize::UnijiVersion,
    pub(crate) notices: mpsc::UnboundedSender<Notice>,
    pub(crate) requests: Arc<PeerRequests>,
}

impl std::fmt::Debug for Peer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Peer")
            .field("id", &self.id)
            .field("profile", &self.profile)
            .finish_non_exhaustive()
    }
}

impl Peer {
    /// The connection.
    #[must_use]
    pub fn id(&self) -> ConnectionId {
        self.id
    }

    /// What the connection initialized as.
    #[must_use]
    pub fn profile(&self) -> Profile {
        self.profile
    }

    /// The protocol version agreed with the connection.
    #[must_use]
    pub fn protocol_version(&self) -> uniji_protocol::initialize::UnijiVersion {
        self.protocol_version
    }

    /// Queues a notification for this connection alone, and never waits on it.
    /// `false` once the connection has ended.
    #[must_use]
    pub fn notify(&self, method: &str, params: Value) -> bool {
        self.notices
            .send(Notice::Send {
                envelope: Envelope::notification(method, params),
                taken: None,
            })
            .is_ok()
    }

    /// [`Self::notify`], resolving once the notice is queued on the connection, and false if it
    /// never is. It waits for no room: a full queue ends the connection.
    pub async fn deliver(&self, method: &str, params: Value) -> bool {
        let (taken, queued) = oneshot::channel();
        let sent = self.notices.send(Notice::Send {
            envelope: Envelope::notification(method, params),
            taken: Some(taken),
        });
        sent.is_ok() && queued.await.is_ok()
    }

    /// Ends the connection, dropping what is queued on it.
    pub fn close(&self) {
        let _ = self.notices.send(Notice::Close);
    }

    /// Resolves once the connection has ended.
    pub async fn gone(&self) {
        self.notices.closed().await;
    }
}

pub(crate) type Bind = Box<dyn FnOnce(&SessionId) + Send>;
pub(crate) type Release = Box<dyn FnOnce() + Send>;

/// Where a session's servers reach the daemon: the socket a stdio server
/// connects to, and the endpoints an agent that takes HTTP is handed instead.
#[derive(Debug)]
pub struct Reach<'a> {
    /// Handed to a stdio server in its environment.
    pub socket: &'a Path,
    http: Option<(&'a str, &'a [Mount])>,
}

impl Reach<'_> {
    /// The URL to hand the agent for the endpoint at `path`, when this agent
    /// takes HTTP and the daemon serves that endpoint.
    #[must_use]
    pub fn url(&self, path: &str) -> Option<String> {
        let (base, mounts) = self.http?;
        mounts
            .iter()
            .any(|mount| mount.path == path)
            .then(|| format!("{base}{path}"))
    }
}

/// The path the daemon's own session tools are served at over HTTP.
pub const SESSION_PATH: &str = "/mcp/session";

/// An MCP server an extension offers every new session, with the step that
/// ties it to the session once the agent's reply names it.
pub struct SessionServer {
    /// The server the agent is told to start.
    pub server: McpServer,
    /// Runs once the session's id is known.
    pub bind: Bind,
    /// Runs instead of `bind` when no session is made, as for a refused start.
    pub release: Release,
}

impl SessionServer {
    /// `server`, reached with `token`, which binds to the session once its id
    /// is known and is dropped if no session is made.
    pub fn tokened(server: McpServer, tokens: &Arc<SessionTokens>, token: String) -> Self {
        let binding = tokens.clone();
        let releasing = tokens.clone();
        let released = token.clone();
        Self {
            server,
            bind: Box::new(move |session_id: &SessionId| {
                binding.bind(&token, session_id.clone());
            }),
            release: Box::new(move || releasing.drop_unbound(&released)),
        }
    }
}

impl std::fmt::Debug for SessionServer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionServer").finish_non_exhaustive()
    }
}

/// Dropped unbound, it releases each server's token, so a refused start keeps none.
#[must_use = "a server that is never bound reaches no session"]
pub(crate) struct PendingServers(Vec<(Bind, Release)>);

impl PendingServers {
    pub(crate) fn bind(mut self, session_id: &SessionId) {
        for (bind, _) in std::mem::take(&mut self.0) {
            bind(session_id);
        }
    }
}

impl Drop for PendingServers {
    fn drop(&mut self) {
        for (_, release) in std::mem::take(&mut self.0) {
            release();
        }
    }
}

/// The extensions linked into the daemon, the socket their session servers
/// reach it on, and the tokens that bind those servers to sessions.
#[derive(Default)]
pub struct Extensions {
    linked: Contributors,
    /// Turned off: they serve nothing, and follow the sessions' lifecycle only.
    switched_off: OnceLock<Vec<Arc<dyn DaemonExtension>>>,
    socket: OnceLock<PathBuf>,
    session_tokens: Arc<SessionTokens>,
    mounts: OnceLock<Arc<[Mount]>>,
    http_base: OnceLock<String>,
    off: OnceLock<BTreeSet<String>>,
    declared: OnceLock<DeclaredSetup>,
}

impl std::fmt::Debug for Extensions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Extensions")
            .field("linked", &self.all().len())
            .finish_non_exhaustive()
    }
}

impl Extensions {
    /// Extensions whose session tokens are kept across restarts, in a file
    /// beside `sessions_dir`.
    #[must_use]
    pub(crate) fn beside_sessions(sessions_dir: &Path) -> Self {
        Self {
            session_tokens: Arc::new(SessionTokens::persisted(
                sessions_dir.with_file_name("session-tokens.json"),
            )),
            ..Self::default()
        }
    }

    /// The servers configuration turns off. Only the first call takes effect,
    /// and it must precede [`Self::link`] and [`Self::mount`].
    pub fn turn_off(&self, servers: BTreeSet<String>) {
        let _ = self.off.set(servers);
    }

    /// What configuration declares for every session. Only the first call takes effect.
    pub fn declare(&self, setup: DeclaredSetup) {
        let _ = self.declared.set(setup);
    }

    /// Whether the daemon titles a session nobody has named.
    pub(crate) fn auto_titles(&self) -> bool {
        self.declared.get().is_some_and(DeclaredSetup::auto_title)
    }

    /// The agent `explain.agent` names and the model `explain.model` does.
    pub(crate) fn explainer(&self) -> (Option<&str>, Option<&str>) {
        self.declared.get().map_or((None, None), |declared| {
            let explain = declared.explain();
            (explain.agent.as_deref(), explain.model.as_deref())
        })
    }

    /// Every declared server, those an agent cannot take included.
    pub(crate) fn declared_servers(&self) -> &[McpServer] {
        self.declared.get().map_or(&[], DeclaredSetup::servers)
    }

    /// The declared roots, or none for an agent whose offer takes none: the
    /// configuration asked for them, not a client, so nothing is refused.
    pub(crate) fn declared_directories(&self, offered: SetupOffer) -> &[PathBuf] {
        self.declared
            .get()
            .filter(|_| offered.additional_directories)
            .map_or(&[], DeclaredSetup::directories)
    }

    /// With the session tools off, drops the tokens agents still hold for them. Call
    /// once the listeners are bound: a start that fails must keep the tokens.
    pub fn revoke_tokens_turned_off(&self) {
        if !self.offers(SESSION_SERVER) {
            self.session_tokens.retain_sessions(|_| false);
        }
    }

    /// Whether `server` is on.
    #[must_use]
    pub fn offers(&self, server: &str) -> bool {
        self.off.get().is_none_or(|off| !off.contains(server))
    }

    /// Only the first call takes effect, and it must precede serving: a
    /// connection reads the set at `initialize`.
    pub fn link(&self, extensions: Vec<Arc<dyn DaemonExtension>>) {
        self.warn_of_unknown_servers(&extensions);
        let (on, off) = extensions.into_iter().partition(|extension| {
            extension
                .server_name()
                .is_none_or(|server| self.offers(server))
        });
        if self.linked.0.set(on).is_err() {
            tracing::warn!("extensions were already linked; the later set is ignored");
            return;
        }
        let _ = self.switched_off.set(off);
    }

    fn warn_of_unknown_servers(&self, extensions: &[Arc<dyn DaemonExtension>]) {
        for server in self.off.get().into_iter().flatten() {
            let known = server == SESSION_SERVER
                || extensions
                    .iter()
                    .any(|extension| extension.server_name() == Some(server.as_str()));
            if !known {
                tracing::warn!(server, "this daemon has no such tool server to turn off");
            }
        }
    }

    /// Sessions get no extension server until the daemon names the socket
    /// those servers reach it on.
    pub fn serve_at(&self, socket: PathBuf) {
        let _ = self.socket.set(socket);
    }

    /// Only the first call takes effect.
    pub fn mount(&self, mounts: Vec<HttpMount>) {
        let mounts: Arc<[Mount]> = mounts
            .into_iter()
            .filter(|mount| self.offers(mount.server))
            .map(Mount::from)
            .collect();
        if self.mounts.set(mounts).is_err() {
            tracing::warn!("MCP endpoints were already mounted; the later set is ignored");
        }
    }

    /// Agents that take HTTP get the mounted endpoints under `base`, such as
    /// `http://127.0.0.1:8450`, once it is named.
    pub fn serve_http_at(&self, base: String) {
        let _ = self.http_base.set(base);
    }

    pub(crate) fn mounts(&self) -> Option<Arc<[Mount]>> {
        self.mounts
            .get()
            .filter(|mounts| !mounts.is_empty())
            .cloned()
    }

    /// Which session each session-tools server was handed to.
    #[must_use]
    pub fn session_tokens(&self) -> &Arc<SessionTokens> {
        &self.session_tokens
    }

    fn all(&self) -> &[Arc<dyn DaemonExtension>] {
        self.linked.0.get().map_or(&[], Vec::as_slice)
    }

    /// What every linked extension adds to a session's references.
    pub(crate) async fn references(&self, session_id: &SessionId) -> Vec<Reference> {
        let mut added = Vec::new();
        for extension in self.all() {
            added.extend(extension.references(session_id).await);
        }
        added
    }

    /// The linked extensions as the hooks' runner asks them, those linked later included.
    pub(crate) fn contributors(&self) -> Contributors {
        self.linked.clone()
    }

    /// Every linked extension, those turned off included, so the state they
    /// keep still follows a fork, rewind, delete or close.
    fn following(&self) -> impl Iterator<Item = &Arc<dyn DaemonExtension>> {
        self.all()
            .iter()
            .chain(self.switched_off.get().into_iter().flatten())
    }

    #[must_use]
    pub(crate) fn owner(&self, method: &str) -> Option<&Arc<dyn DaemonExtension>> {
        self.all().iter().find(|extension| extension.owns(method))
    }

    pub(crate) fn admit(&self, initialize: &InitializeRequest) -> Result<(), RpcError> {
        self.all()
            .iter()
            .try_for_each(|extension| extension.admit(initialize))
    }

    /// Starts the linked extensions; `socket` is bound and not yet served.
    pub async fn started(&self, socket: &Path) {
        for extension in self.all() {
            extension.started(socket).await;
        }
    }

    pub(crate) fn joined(&self, peer: &Peer, initialize: &InitializeRequest) {
        for extension in self.all() {
            extension.joined(peer, initialize);
        }
    }

    /// Has the linked extensions end what they started, all at once.
    pub async fn stopped(&self) {
        let ending = self.all().iter().map(|extension| extension.stopped());
        futures::future::join_all(ending).await;
    }

    pub(crate) fn capabilities(&self) -> impl Iterator<Item = (&'static str, Value)> + '_ {
        self.all().iter().map(|extension| extension.capability())
    }

    /// What a session of `agent` is handed before its client's servers: the
    /// daemon's own, then the declared ones. `http` is whether the agent
    /// advertised `mcpCapabilities.http`.
    pub(crate) fn session_servers(
        &self,
        agent: &str,
        http: bool,
    ) -> (Vec<McpServer>, PendingServers) {
        let (mut servers, pending) = self.own_servers(http);
        if let Some(declared) = self.declared.get() {
            servers.extend(declared.servers_for(agent, http));
        }
        (servers, pending)
    }

    fn own_servers(&self, http: bool) -> (Vec<McpServer>, PendingServers) {
        let Some(socket) = self.socket.get() else {
            return (Vec::new(), PendingServers(Vec::new()));
        };
        let http = http
            .then(|| self.http_base.get().zip(self.mounts.get()))
            .flatten()
            .map(|(base, mounts)| (base.as_str(), &**mounts));
        let reach = Reach { socket, http };
        let (servers, binds) = self
            .all()
            .iter()
            .flat_map(|extension| extension.session_servers(&reach))
            .chain(self.session_server(&reach))
            .map(|granted| (granted.server, (granted.bind, granted.release)))
            .unzip();
        (servers, PendingServers(binds))
    }

    /// The session tools, at [`SESSION_PATH`] for an agent that takes HTTP and
    /// otherwise as `uniji session-mcp`, which the agent runs and which reaches
    /// the daemon on the socket. Either way as the session its token is bound
    /// to. See the session-setup protocol page, § The archive tool.
    fn session_server(&self, reach: &Reach<'_>) -> Option<SessionServer> {
        if !self.offers(SESSION_SERVER) {
            return None;
        }
        let (token, server) = if let Some(url) = reach.url(SESSION_PATH) {
            let token = self.mint_session_token()?;
            let server = McpServerHttp::new(SESSION_SERVER, url)
                .headers(vec![crate::mcp_http::authorization(&token)]);
            (token, McpServer::Http(server))
        } else {
            let command = std::env::current_exe()
                .inspect_err(
                    |error| tracing::warn!(%error, "no session tools: the binary has no path"),
                )
                .ok()?;
            let token = self.mint_session_token()?;
            let mut server = McpServerStdio::new(SESSION_SERVER, command);
            server.args = vec!["session-mcp".to_string()];
            server.env = vec![
                EnvVariable::new(SOCKET_ENV, reach.socket.to_string_lossy()),
                EnvVariable::new(uniji_server::SESSION_TOKEN_ENV, &token),
            ];
            (token, McpServer::Stdio(server))
        };
        Some(SessionServer::tokened(server, &self.session_tokens, token))
    }

    fn mint_session_token(&self) -> Option<String> {
        self.session_tokens
            .mint()
            .inspect_err(|error| tracing::warn!(%error, "no session tools: no token"))
            .ok()
    }

    pub(crate) fn bound_session_servers(
        &self,
        session_id: &SessionId,
        agent: &str,
        http: bool,
    ) -> Vec<McpServer> {
        let (servers, pending) = self.session_servers(agent, http);
        pending.bind(session_id);
        servers
    }

    pub(crate) fn annotate(&self, session_id: &str, body: &mut EntryBody) {
        for extension in self.all() {
            extension.annotate(session_id, body);
        }
    }

    pub(crate) fn add_row_keys(&self, row: &mut SessionInfo) {
        for extension in self.all() {
            for (key, value) in extension.row_keys(&row.id) {
                row.set_extension(key, &value);
            }
        }
    }

    pub(crate) async fn forked(&self, from: &SessionId, to: &SessionId, cut: u64) {
        for extension in self.following() {
            extension.forked(from, to, cut).await;
        }
    }

    pub(crate) async fn rewound(&self, session_id: &SessionId, cut: u64) {
        for extension in self.following() {
            extension.rewound(session_id, cut).await;
        }
    }

    pub(crate) async fn deleted(&self, session_id: &SessionId) {
        self.session_tokens.forget_session(session_id);
        for extension in self.following() {
            extension.deleted(session_id).await;
        }
    }

    pub(crate) async fn closed(&self, session_id: &SessionId) {
        self.session_tokens.forget_session(session_id);
        for extension in self.following() {
            extension.closed(session_id).await;
        }
    }
}

pub(crate) fn disconnected(state: &Arc<SharedState>, connection: ConnectionId) {
    for extension in state.extensions.all() {
        extension.disconnected(connection, &Host::of(extension, state, None));
    }
}

/// Has each linked extension send what a previous daemon owed.
pub async fn deliver_owed(state: &Arc<SharedState>) {
    for extension in state.extensions.all() {
        extension
            .deliver_owed(Host::of(extension, state, None))
            .await;
    }
}

/// Hands a request to the extension that owns it. `peer` is the connection that
/// asked, when one did.
///
/// # Errors
///
/// Method-not-found when no linked extension owns `method`, method-not-granted
/// when its owner withholds it from the peer, and whatever the owner's
/// [`DaemonExtension::handle`] returns otherwise.
pub async fn route(
    state: &Arc<SharedState>,
    method: &str,
    params: Value,
    peer: Option<Peer>,
) -> Result<Reply, RpcError> {
    let Some(extension) = state.extensions.owner(method) else {
        return Err(RpcError::method_not_found(method));
    };
    if let Some(peer) = &peer
        && !extension.grants(peer.profile, method)
    {
        return Err(uniji_protocol::daemon::refused_to(peer.profile, method));
    }
    extension
        .handle(method, params, Host::of(extension, state, peer))
        .await
}

/// What an extension reaches the daemon through while it serves a request.
#[derive(Clone)]
pub struct Host {
    state: Arc<SharedState>,
    extension: Arc<dyn DaemonExtension>,
    peer: Option<Peer>,
}

impl std::fmt::Debug for Host {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Host")
            .field("peer", &self.peer)
            .finish_non_exhaustive()
    }
}

impl Host {
    fn of(
        extension: &Arc<dyn DaemonExtension>,
        state: &Arc<SharedState>,
        peer: Option<Peer>,
    ) -> Self {
        Self {
            state: state.clone(),
            extension: extension.clone(),
            peer,
        }
    }

    /// The connection whose request is being served.
    #[must_use]
    pub fn peer(&self) -> Option<&Peer> {
        self.peer.as_ref()
    }

    /// What happens to the sessions from now on. A reader too slow to keep up
    /// is told how many events it missed.
    #[must_use]
    pub fn lifecycle(&self) -> broadcast::Receiver<Lifecycle> {
        self.state.lifecycle_tx.subscribe()
    }

    /// A notification the extension does not own is dropped.
    pub fn publish(&self, event: Event) {
        if self.extension.owns(event.method()) {
            self.state.publish(event);
        } else {
            tracing::warn!(
                method = event.method(),
                "an extension's notification it does not own is dropped"
            );
        }
    }

    /// The directory the daemon keeps its sessions in.
    #[must_use]
    pub fn sessions_dir(&self) -> &Path {
        &self.state.sessions_dir
    }

    /// The media type of the upload the daemon holds at `uri` for `session_id`, if it holds
    /// one.
    pub async fn held_upload_type(&self, session_id: &SessionId, uri: &str) -> Option<String> {
        crate::media::held_upload_type(&self.state.sessions_dir, session_id, uri).await
    }

    /// Whether the daemon holds a session under `session_id`.
    pub async fn has_session(&self, session_id: &SessionId) -> bool {
        self.state.sessions.lock().await.contains_key(session_id)
    }

    /// Sends the session's row to every client again, for a value of
    /// [`DaemonExtension::row_keys`] that moved. A session the daemon does not hold sends none.
    pub async fn republish(&self, session_id: &SessionId) {
        crate::session_view::publish_session_changed(&self.state, session_id).await;
    }

    /// The id of the session's last transcript entry, or 0 when it has none or
    /// the session is unknown.
    pub async fn last_entry_id(&self, session_id: &SessionId) -> u64 {
        let transcript = self
            .state
            .sessions
            .lock()
            .await
            .get(session_id)
            .map(|entry| entry.transcript.clone());
        match transcript {
            Some(transcript) => transcript.lock().await.last().map_or(0, |entry| entry.id),
            None => 0,
        }
    }

    /// Files the session under *Needs you* until its next turn starts, as the
    /// agent's `request_attention` does. A reason over one line is cut to fit,
    /// and one the person dismissed stays quiet until they write.
    ///
    /// # Errors
    ///
    /// An error when the session is gone.
    pub async fn request_attention(
        &self,
        session_id: &SessionId,
        reason: &str,
    ) -> Result<(), RpcError> {
        let one_line = reason.split(['\n', '\r']).next().unwrap_or_default().trim();
        let reason = one_line
            .chars()
            .take(crate::needs_user_tool::REASON_MAX_CHARS)
            .collect::<String>();
        crate::needs_user_tool::set(
            &self.state,
            session_id,
            crate::attention::Request::new(reason, None),
        )
        .await
        .map(|_shown| ())
    }

    /// Queues behind a running turn rather than steering it. `recording` says what the
    /// message records, its marks included; a client's prompt can set none of them.
    ///
    /// # Errors
    ///
    /// The refusals a client's own prompt would meet, such as an unknown
    /// session.
    pub async fn prompt(
        &self,
        params: PromptRequest,
        sender: Sender,
        recording: Recording,
    ) -> Result<Insertion, RpcError> {
        Box::pin(crate::ipc::accept_prompt(
            params,
            Some(sender),
            recording,
            &self.state,
        ))
        .await
    }

    /// Sends again a keyed prompt a previous daemon accepted, once the session's old turn is
    /// off a draining host. `None` when the transcript already has it.
    ///
    /// # Errors
    ///
    /// The refusals of [`Self::prompt`], and one for an archived session.
    pub async fn resend(
        &self,
        params: PromptRequest,
        sender: Sender,
        recording: Recording,
    ) -> Result<Option<Insertion>, RpcError> {
        let session_id = params.session_id.0.to_string();
        while self.state.drains.holds(&session_id) {
            tokio::time::sleep(crate::drain::DRAIN_POLL).await;
        }
        if let Some(key) = &params.idempotency_key
            && crate::ipc::recorded(&session_id, key, &self.state)
                .await
                .is_some()
        {
            return Ok(None);
        }
        Box::pin(crate::ipc::accept_uploaded_prompt(
            params,
            &session_id,
            Some(sender),
            recording,
            crate::ipc::Revive::No,
            crate::ipc::Origin::Caller,
            &self.state,
        ))
        .await
        .map(Some)
    }

    /// Whether the daemon is stopping, so a prompt discarded now is still owed.
    #[must_use]
    pub fn is_leaving(&self) -> bool {
        self.state.shutdown.is_draining() || self.state.shutdown.is_triggered()
    }
}

/// An extension that records what the daemon calls it with, for tests.
#[cfg(any(test, feature = "testing"))]
pub mod stub {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};
    use uniji_server::sync::locked;

    use agent_client_protocol::v1::schema::{McpServer, McpServerStdio};
    use futures::future::BoxFuture;
    use serde_json::{Value, json};
    use uniji_protocol::daemon::Profile;
    use uniji_protocol::entry::EntryBody;
    use uniji_protocol::event::{Event, ExtensionEvent};
    use uniji_protocol::initialize::InitializeRequest;
    use uniji_protocol::{Envelope, RpcError, meta, session::SessionId};

    use super::{ConnectionId, DaemonExtension, Host, Reach, Reply, SessionServer};

    /// The method prefix the stub serves.
    pub const PREFIX: &str = "stub/";
    /// The notification [`changed`] carries.
    pub const CHANGED: &str = "stub/changed";
    /// The one method the stub grants the trusted profile.
    pub const TRUSTED: &str = "stub/trusted";
    /// Answered with a notification of the same name after the reply.
    pub const FOLLOWED: &str = "stub/followed";
    /// Answered, with a notification of the same name to the caller alone.
    pub const NOTIFIED: &str = "stub/notified";
    /// The member of `_meta` whose presence the stub refuses an `initialize` over.
    pub const REFUSED: &str = "stub/refused";
    /// The capability the stub advertises.
    pub const CAPABILITY: &str = "stub";
    /// Answered once the row of the session its `sessionId` names was sent again.
    pub const REPUBLISHED: &str = "stub/republished";
    /// The key the stub adds to every row, holding the session's id.
    pub const ROW_KEY: &str = "stub/row";

    /// A notification of the stub's, on no topic.
    #[must_use]
    pub fn changed() -> Event {
        Event::Extension(ExtensionEvent {
            method: CHANGED,
            session_id: None,
            params: json!({}),
        })
    }

    /// Records every hook the daemon calls it through. Each server it hands
    /// out carries its token as its only argument.
    #[derive(Debug, Default)]
    pub struct StubExtension {
        /// What `server_name` answers.
        server_name: Option<&'static str>,
        minted: Mutex<u32>,
        bound: Arc<Mutex<HashMap<String, SessionId>>>,
        calls: Mutex<Vec<String>>,
    }

    impl StubExtension {
        /// A stub whose server, entry included, is `server_name`.
        #[must_use]
        pub fn serving(server_name: &'static str) -> Self {
            Self {
                server_name: Some(server_name),
                ..Self::default()
            }
        }

        fn record(&self, call: String) {
            locked(&self.calls).push(call);
        }

        /// Every hook the daemon has called, in order, as one line each.
        #[must_use]
        pub fn calls(&self) -> Vec<String> {
            locked(&self.calls).clone()
        }

        /// The session a server of the stub's was bound to, by the token the
        /// server carries.
        #[must_use]
        pub fn session_of(&self, token: &str) -> Option<SessionId> {
            locked(&self.bound).get(token).cloned()
        }
    }

    impl DaemonExtension for StubExtension {
        fn owns(&self, method: &str) -> bool {
            method.starts_with(PREFIX)
        }

        fn grants(&self, profile: Profile, method: &str) -> bool {
            profile == Profile::Client || method == TRUSTED
        }

        fn admit(&self, initialize: &InitializeRequest) -> Result<(), RpcError> {
            match meta::get::<Value>(initialize.meta.as_ref(), REFUSED) {
                Some(_) => Err(RpcError::invalid_params("refused by the stub")),
                None => Ok(()),
            }
        }

        fn started<'a>(&'a self, socket: &'a std::path::Path) -> BoxFuture<'a, ()> {
            self.record(format!("started {}", socket.display()));
            Box::pin(std::future::ready(()))
        }

        fn disconnected(&self, connection: ConnectionId, _host: &Host) {
            self.record(format!("disconnected {connection}"));
        }

        fn server_name(&self) -> Option<&'static str> {
            self.server_name
        }

        fn capability(&self) -> (&'static str, Value) {
            (CAPABILITY, json!({}))
        }

        fn handle(
            &self,
            method: &str,
            params: Value,
            host: Host,
        ) -> BoxFuture<'_, Result<Reply, RpcError>> {
            let mut reply = Reply::from(json!({ "method": method, "params": &params }));
            if method == FOLLOWED {
                reply
                    .follow_ups
                    .push(Envelope::notification(FOLLOWED, json!({})));
            }
            if method == NOTIFIED
                && let Some(peer) = host.peer()
            {
                let _ = peer.notify(NOTIFIED, json!({}));
            }
            if method == REPUBLISHED {
                return Box::pin(async move {
                    let session_id = params["sessionId"].as_str().unwrap_or_default();
                    host.republish(&session_id.to_string()).await;
                    Ok(reply)
                });
            }
            Box::pin(std::future::ready(Ok(reply)))
        }

        fn session_servers(&self, reach: &Reach<'_>) -> Vec<SessionServer> {
            let token = {
                let mut minted = locked(&self.minted);
                *minted += 1;
                format!("t{minted}")
            };
            let mut server = McpServerStdio::new(self.server_name.unwrap_or("stub"), reach.socket);
            server.args = vec![token.clone()];
            let bound = self.bound.clone();
            vec![SessionServer {
                server: McpServer::Stdio(server),
                bind: Box::new(move |session_id: &SessionId| {
                    locked(&bound).insert(token, session_id.clone());
                }),
                release: Box::new(|| {}),
            }]
        }

        fn row_keys(&self, session_id: &SessionId) -> Vec<(&'static str, Value)> {
            vec![(ROW_KEY, json!(session_id))]
        }

        fn annotate(&self, session_id: &str, body: &mut EntryBody) {
            if matches!(body, EntryBody::ToolCallUpdate(_)) {
                self.record(format!("annotate {session_id}"));
            }
        }

        fn forked<'a>(
            &'a self,
            from: &'a SessionId,
            to: &'a SessionId,
            cut: u64,
        ) -> BoxFuture<'a, ()> {
            self.record(format!("forked {from} {to} {cut}"));
            Box::pin(std::future::ready(()))
        }

        fn rewound<'a>(&'a self, session_id: &'a SessionId, cut: u64) -> BoxFuture<'a, ()> {
            self.record(format!("rewound {session_id} {cut}"));
            Box::pin(std::future::ready(()))
        }

        fn deleted<'a>(&'a self, session_id: &'a SessionId) -> BoxFuture<'a, ()> {
            self.record(format!("deleted {session_id}"));
            Box::pin(std::future::ready(()))
        }

        fn closed<'a>(&'a self, session_id: &'a SessionId) -> BoxFuture<'a, ()> {
            self.record(format!("closed {session_id}"));
            Box::pin(std::future::ready(()))
        }
    }
}
