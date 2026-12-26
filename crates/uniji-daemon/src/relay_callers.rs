//! The session tools for agents running on a relayed server: one token per server, registered
//! once in that server's configuration, and the caller each call names resolved to a token of
//! its own session.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use serde_json::Value;
use tokio::sync::oneshot;
use uniji_client::backends::Declared;
use uniji_client::merge::{BackendId, LinkState, ListState, Merge, Refusal};
use uniji_config::BackendKind;
use uniji_protocol::RpcError;
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{OpenSessionRequest, OpenSessionResponse, SessionId, SessionInfo};
use uniji_protocol::session_options::SessionConfigOption;

use crate::session_token::{SessionTokens, random_hex, write_private};
use crate::state::SharedState;

/// How a relayed server's agents call the session tools, as its kind registers it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ToolCaller {
    /// Each `tools/call` names the calling session in its `_meta`, under this key.
    Named(&'static str),
    /// A call names no session.
    Unnamed,
    /// A call names its session under this key when it has one, and acts as no session when
    /// it names none.
    Optional(&'static str),
}

/// The kinds whose agents get the session tools, each with how its calls name their caller.
pub type ToolCallers = Vec<(BackendKind, ToolCaller)>;

/// How long a relayed server has to be reached, and to list a session, before a call on it fails.
const WITHIN: Duration = Duration::from_secs(10);

/// A relayed server whose agents reach the session tools with one token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallerServer {
    /// Its id in the configuration file.
    pub id: BackendId,
    /// How its calls name their caller.
    pub caller: ToolCaller,
}

/// Every relayed server's token, and the token minted for each relayed session that called.
#[derive(Debug, Default)]
pub struct RelayCallers {
    servers: HashMap<String, CallerServer>,
    sessions: Mutex<HashMap<SessionId, String>>,
}

impl RelayCallers {
    /// The tokens `file` keeps for the relayed servers in `declared` whose kind `callers`
    /// registers, minting and writing one for each server that has none yet. A file that cannot
    /// be read or decoded is left as it is, and no server is given a token.
    pub fn keep(file: &Path, declared: &[Declared], callers: &[(BackendKind, ToolCaller)]) -> Self {
        let mut kept = match kept_tokens(file) {
            Ok(kept) => kept,
            Err(error) => {
                tracing::warn!(file = %file.display(), %error, "serving no relayed server's token");
                return Self::default();
            }
        };
        let mut servers = HashMap::new();
        let mut minted = false;
        for server in declared {
            let Some(caller) = callers
                .iter()
                .find_map(|(kind, caller)| (*kind == server.backend.kind).then_some(*caller))
            else {
                continue;
            };
            let id = server.id.0.clone();
            let token = match kept.get(&id) {
                Some(token) => token.clone(),
                None => match random_hex(16) {
                    Ok(token) => {
                        minted = true;
                        kept.insert(id.clone(), token.clone());
                        token
                    }
                    Err(error) => {
                        tracing::warn!(server = %id, %error, "no token minted for a relayed server's agents");
                        continue;
                    }
                },
            };
            servers.insert(
                token,
                CallerServer {
                    id: server.id.clone(),
                    caller,
                },
            );
        }
        if minted {
            let written = serde_json::to_vec_pretty(&kept)
                .map_err(std::io::Error::other)
                .and_then(|bytes| write_private(file, &bytes));
            if let Err(error) = written {
                tracing::warn!(file = %file.display(), %error, "could not keep the relayed servers' tokens");
            }
        }
        Self {
            servers,
            sessions: Mutex::default(),
        }
    }

    /// Every relayed server's token.
    pub fn tokens(&self) -> impl Iterator<Item = &str> {
        self.servers.keys().map(String::as_str)
    }

    /// The relayed server `token` was handed to.
    #[must_use]
    pub fn server(&self, token: &str) -> Option<&CallerServer> {
        self.servers.get(token)
    }

    /// A token bound to `session`, minted on its first call.
    ///
    /// # Errors
    ///
    /// When the system has no randomness to give.
    pub fn session_token(
        &self,
        tokens: &SessionTokens,
        session: &SessionId,
    ) -> std::io::Result<String> {
        let mut sessions = self.sessions.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(token) = sessions.get(session)
            && tokens.session(token).as_ref() == Some(session)
        {
            return Ok(token.clone());
        }
        let token = tokens.mint_unkept(session.clone())?;
        sessions.insert(session.clone(), token.clone());
        Ok(token)
    }
}

/// The caller a `tools/call` names under `key`, in its `_meta`.
#[must_use]
pub fn named_caller<'a>(call: &'a Value, key: &str) -> Option<&'a str> {
    call.get("params")?
        .get("_meta")?
        .get(key)?
        .as_str()
        .filter(|caller| !caller.is_empty())
}

fn kept_tokens(file: &Path) -> std::io::Result<BTreeMap<String, String>> {
    match std::fs::read(file) {
        Ok(bytes) => serde_json::from_slice(&bytes).map_err(std::io::Error::from),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(BTreeMap::new()),
        Err(error) => Err(error),
    }
}

fn watched(state: &SharedState) -> Option<Arc<Merge>> {
    state.relays.watched(&state.product_version.to_string())
}

/// Waits up to [`WITHIN`] for `holds` to read true off the watch link.
async fn once<T>(merge: &Merge, mut holds: impl FnMut(&Merge) -> Option<T>) -> Option<T> {
    let mut changes = merge.changes();
    tokio::time::timeout(WITHIN, async {
        loop {
            if let Some(held) = holds(merge) {
                return held;
            }
            changes.changed().await;
        }
    })
    .await
    .ok()
}

/// The relayed server whose list holds `session`, once its list is loaded; `None` for a session
/// no relayed server lists.
///
/// # Errors
///
/// When a server that may list it has not listed in time.
pub async fn server_of(
    state: &SharedState,
    session: &SessionId,
) -> Result<Option<BackendId>, RpcError> {
    let Some(merge) = watched(state) else {
        return Ok(None);
    };
    let loading = |merge: &Merge| {
        let mut backends = merge.backends();
        backends.retain(|backend| matches!(merge.list_on(backend), ListState::Loading));
        backends
    };
    once(&merge, |merge| {
        if let Some(key) = merge.lookup(session) {
            return Some(Some(key.backend));
        }
        loading(merge).is_empty().then_some(None)
    })
    .await
    .ok_or_else(|| {
        let silent: Vec<String> = loading(&merge).iter().map(ToString::to_string).collect();
        RpcError::internal_error(format!(
            "the relayed server {} did not answer in time",
            silent.join(" and ")
        ))
    })
}

/// `session`'s row on the relayed server listing it.
///
/// # Errors
///
/// As [`server_of`].
pub async fn row(
    state: &SharedState,
    session: &SessionId,
) -> Result<Option<SessionInfo>, RpcError> {
    Ok(server_of(state, session)
        .await?
        .and_then(|backend| row_on(state, &backend, session)))
}

/// `session`'s row on the relayed server `backend`, as last listed.
pub(crate) fn row_on(
    state: &SharedState,
    backend: &BackendId,
    session: &SessionId,
) -> Option<SessionInfo> {
    match watched(state)?.list_on(backend) {
        ListState::Loaded(rows) => rows
            .into_iter()
            .find(|row| row.key.backend == *backend && row.key.id == *session)
            .map(|row| row.info),
        _ => None,
    }
}

/// Whether `id` names a server this daemon relays.
#[must_use]
pub fn relays(state: &SharedState, id: &str) -> bool {
    state
        .relays
        .get()
        .is_some_and(|relays| relays.declared().iter().any(|server| server.id.0 == id))
}

async fn reached(state: &SharedState, backend: &BackendId) -> Result<Arc<Merge>, RpcError> {
    let merge = watched(state)
        .ok_or_else(|| RpcError::invalid_params(format!("no server is relayed as {backend}")))?;
    once(&merge, |merge| {
        matches!(merge.link(backend), Some(LinkState::Live)).then_some(())
    })
    .await
    .ok_or_else(|| {
        RpcError::internal_error(format!("the relayed server {backend} is not reached"))
    })?;
    Ok(merge)
}

fn refused(backend: &BackendId, error: anyhow::Error) -> RpcError {
    match error.downcast::<Refusal>() {
        Ok(refusal) => RpcError::new(refusal.code, refusal.message),
        Err(error) => RpcError::internal_error(format!("{backend}: {error:#}")),
    }
}

/// Sends `request` to the relayed server `backend` and answers its result, once its link is live.
///
/// # Errors
///
/// When the server is not reached in time, or refuses the request.
pub async fn request(
    state: &SharedState,
    backend: &BackendId,
    request: ClientRequest,
) -> Result<Value, RpcError> {
    let merge = reached(state, backend).await?;
    merge
        .request(backend, request)
        .await
        .map_err(|error| refused(backend, error))
}

/// How long a sent request's caller waits for the server's answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Wait {
    No,
    Bounded,
}

/// Sends `request` as [`request`] does, answering no sooner than it is written: `None` when no
/// answer is waited for or none came in time, a later refusal being logged.
pub(crate) async fn send(
    state: &SharedState,
    backend: &BackendId,
    request: ClientRequest,
    wait: Wait,
) -> Result<Option<Value>, RpcError> {
    let merge = reached(state, backend).await?;
    let sent = merge
        .send(backend, request)
        .await
        .map_err(|error| refused(backend, error))?;
    let (answer, mut waiting) = oneshot::channel();
    if wait == Wait::No {
        waiting.close();
    }
    let server = backend.clone();
    tokio::spawn(async move {
        if let Err(Err(error)) = answer.send(sent.await) {
            tracing::warn!(%server, %error, "a relayed server refused a request sent to it");
        }
    });
    if wait == Wait::No {
        return Ok(None);
    }
    match tokio::time::timeout(WITHIN, waiting).await {
        Ok(Ok(answer)) => answer.map(Some).map_err(|error| refused(backend, error)),
        Ok(Err(_)) => Err(RpcError::internal_error(format!(
            "the request to {backend} was abandoned"
        ))),
        Err(_) => Ok(None),
    }
}

/// The options `session` stands at on the relayed server `backend`, read by opening it there:
/// some servers' rows leave them out.
///
/// # Errors
///
/// When the server is not reached or does not answer in time, or refuses the open.
pub(crate) async fn config_options(
    state: &SharedState,
    backend: &BackendId,
    session: &SessionId,
) -> Result<Vec<SessionConfigOption>, RpcError> {
    let open = ClientRequest::OpenSession(OpenSessionRequest {
        session_id: session.clone(),
        limit: Some(1),
    });
    let opened = send(state, backend, open, Wait::Bounded)
        .await?
        .ok_or_else(|| {
            RpcError::internal_error(format!(
                "the relayed server {backend} did not open {session} in time"
            ))
        })?;
    serde_json::from_value::<OpenSessionResponse>(opened)
        .map(|opened| opened.config_options)
        .map_err(|error| RpcError::internal_error(format!("{backend}: {error}")))
}

/// The rows of every relayed server whose link is live, as last listed.
pub fn listed(state: &SharedState) -> Vec<SessionInfo> {
    match watched(state).map(|merge| merge.list()) {
        Some(ListState::Loaded(rows)) => rows
            .into_iter()
            .filter(|row| !row.last_known)
            .map(|row| row.info)
            .collect(),
        _ => Vec::new(),
    }
}

/// What a relayed server has, or may have, open in a directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Holder {
    /// The server named lists an unarchived session there, or last did.
    Session(BackendId),
    /// The server named has not listed all its sessions, so what it runs there is unknown.
    Unlisted(BackendId),
}

/// What keeps a directory from being deleted under a relayed server's session. `names` are the
/// directory's paths, since a server may name one with its links resolved.
pub(crate) fn holder_of(state: &SharedState, names: &[PathBuf]) -> Option<Holder> {
    let merge = watched(state)?;
    let is_inside = |row: &SessionInfo| {
        row.cwd
            .as_deref()
            .is_some_and(|cwd| names.iter().any(|name| cwd.starts_with(name)))
    };
    let is_open = |row: &SessionInfo| row.archived != Some(true) && row.uniji.archived_at.is_none();
    let mut unlisted = None;
    for backend in merge.backends() {
        match merge.list_on(&backend) {
            ListState::Loaded(rows) => {
                if rows
                    .iter()
                    .any(|row| is_open(&row.info) && is_inside(&row.info))
                {
                    return Some(Holder::Session(backend));
                }
                if merge.is_rereading(&backend) {
                    unlisted.get_or_insert(backend);
                }
            }
            _ => {
                unlisted.get_or_insert(backend);
            }
        }
    }
    unlisted.map(Holder::Unlisted)
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    fn keep(file: &Path) -> RelayCallers {
        let declared = Declared {
            id: "desk".into(),
            backend: serde_json::from_value(serde_json::json!({"kind": "desk", "address": "desk"}))
                .expect("a server table"),
            credential: uniji_config::Credential::default(),
        };
        let callers = [(BackendKind::named("desk"), ToolCaller::Unnamed)];
        RelayCallers::keep(file, &[declared], &callers)
    }

    fn file_holding(bytes: &[u8]) -> (tempfile::TempDir, std::path::PathBuf) {
        let dir = tempfile::tempdir().expect("tempdir");
        let file = dir.path().join("relay-tokens.json");
        std::fs::write(&file, bytes).expect("written");
        (dir, file)
    }

    #[test]
    fn a_missing_file_is_given_a_token_that_the_next_run_reads() {
        let dir = tempfile::tempdir().expect("tempdir");
        let file = dir.path().join("relay-tokens.json");

        let minted: Vec<String> = keep(&file).tokens().map(str::to_string).collect();

        assert_eq!(minted.len(), 1);
        assert_eq!(keep(&file).tokens().collect::<Vec<_>>(), minted);
    }

    #[test]
    fn a_file_that_does_not_decode_is_left_as_it_is_and_serves_no_token() {
        let (_dir, file) = file_holding(b"{\"desk\":");

        let callers = keep(&file);

        assert_eq!(callers.tokens().count(), 0);
        assert_eq!(std::fs::read(&file).expect("read"), b"{\"desk\":");
    }

    #[test]
    fn a_file_that_cannot_be_read_is_left_as_it_is_and_serves_no_token() {
        let dir = tempfile::tempdir().expect("tempdir");
        let file = dir.path().join("relay-tokens.json");
        // A link to itself fails to read for root too, and minting would rename a file over it.
        std::os::unix::fs::symlink(&file, &file).expect("linked");

        let callers = keep(&file);

        assert_eq!(callers.tokens().count(), 0);
        assert_eq!(std::fs::read_link(&file).expect("still a link"), file);
    }
}
