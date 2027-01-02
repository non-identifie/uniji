//! Where a session or an agent lives, this daemon or a server it relays, and what reaches the
//! relayed one: its row, as a client of the hub reads it, and the requests sent to it.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;
use tokio::sync::oneshot;
use uniji_client::hub::relayed_row;
use uniji_client::merge::{
    BackendId, Capability, LinkState, ListState, Merge, Refusal, SessionKey,
};
use uniji_protocol::RpcError;
use uniji_protocol::prompt::PromptRequest;
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{
    OpenSessionRequest, OpenSessionResponse, SessionId, SessionInfo, SessionState,
};
use uniji_protocol::session_options::SessionConfigOption;

use crate::state::SharedState;

/// How long a relayed server has to be reached, and to list a session, before a call on it fails.
pub(crate) const WITHIN: Duration = Duration::from_secs(10);

/// Where a session lives.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Home {
    /// On this daemon.
    Own { archived: bool },
    /// On the relayed server listing it, with its row there.
    Relayed(BackendId, Box<SessionInfo>),
    /// On none this daemon knows of.
    Unlisted,
}

impl Home {
    pub(crate) fn is_archived(&self) -> bool {
        match self {
            Self::Own { archived } => *archived,
            Self::Relayed(_, row) => is_archived(row),
            Self::Unlisted => false,
        }
    }
}

/// Where `session` lives.
///
/// # Errors
///
/// As [`server_of`].
pub(crate) async fn home_of(state: &SharedState, session: &SessionId) -> Result<Home, RpcError> {
    if let Some(entry) = state.sessions.lock().await.get(session) {
        return Ok(Home::Own {
            archived: entry.archived_at.is_some(),
        });
    }
    let Some(server) = server_of(state, session).await? else {
        return Ok(Home::Unlisted);
    };
    Ok(match row_on(state, &server, session) {
        Some(row) => Home::Relayed(server, Box::new(row)),
        None => Home::Unlisted,
    })
}

/// The relayed server and the agent name it knows, for an agent named `<server>/<agent>`.
pub(crate) fn relayed_agent(
    state: &SharedState,
    agent: Option<&str>,
) -> Option<(BackendId, String)> {
    let (server, agent) = agent?.split_once(uniji_config::SERVER_NAME_SEPARATOR)?;
    relays(state, server).then(|| (BackendId(server.to_string()), agent.to_string()))
}

/// A server keeps its archive in either field.
pub(crate) fn is_archived(row: &SessionInfo) -> bool {
    row.archived == Some(true) || row.uniji.archived_at.is_some()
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

/// `row`, listed by the relayed server `backend`, as a client of the hub reads it.
fn client_row(state: &SharedState, backend: &BackendId, row: SessionInfo) -> SessionInfo {
    let mut row = relayed_row(backend, row);
    state.relays.attention().mark(backend, &mut row);
    row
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
            .map(|row| client_row(state, backend, row.info)),
        _ => None,
    }
}

/// Whether `id` names a server this daemon relays.
fn relays(state: &SharedState, id: &str) -> bool {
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
        Ok(refusal) => {
            let error = RpcError::new(refusal.code, refusal.message);
            [("reason", refusal.reason), ("confirm", refusal.confirm)]
                .into_iter()
                .filter_map(|(member, value)| Some((member, value?)))
                .fold(error, |error, (member, value)| {
                    error.with_member(member, value)
                })
        }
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

/// How long a prompt's caller waits for the server's answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Wait {
    /// Until the prompt is written.
    Written,
    Answered,
}

/// Sends `prompt` to the relayed server `backend`, once its link is live, and waits up to
/// [`WITHIN`]: `None` when no answer is waited for or none came in time. The prompt outlives the
/// wait, a later refusal being logged.
///
/// # Errors
///
/// When the server is not reached in time, or refuses the prompt in time.
pub(crate) async fn prompt(
    state: &SharedState,
    backend: &BackendId,
    prompt: PromptRequest,
    wait: Wait,
) -> Result<Option<Value>, RpcError> {
    let merge = reached(state, backend).await?;
    let sending = merge.send(backend, ClientRequest::Prompt(prompt));
    let (told, waiting) = oneshot::channel();
    let server = backend.clone();
    tokio::spawn(async move {
        let mut caller = Some(told);
        let outcome = async {
            let answer = sending.await?;
            if wait == Wait::Written
                && let Some(caller) = caller.take()
            {
                let _ = caller.send(Ok(None));
            }
            answer.await.map(Some)
        }
        .await;
        let unheard = match caller {
            Some(caller) => caller.send(outcome).err(),
            None => Some(outcome),
        };
        if let Some(Err(error)) = unheard {
            tracing::warn!(%server, %error, "a relayed server refused a prompt sent to it");
        }
    });
    match tokio::time::timeout(WITHIN, waiting).await {
        Ok(Ok(answer)) => answer.map_err(|error| refused(backend, error)),
        Ok(Err(_)) => Err(RpcError::internal_error(format!(
            "the prompt to {backend} was abandoned"
        ))),
        Err(_) => Ok(None),
    }
}

/// `session` as the relayed server `backend` opens it, with its transcript's last entry alone.
///
/// # Errors
///
/// When the server is not reached or does not answer in time, or refuses the open.
pub(crate) async fn opened(
    state: &SharedState,
    backend: &BackendId,
    session: &SessionId,
) -> Result<OpenSessionResponse, RpcError> {
    let open = ClientRequest::OpenSession(OpenSessionRequest {
        session_id: session.clone(),
        limit: Some(1),
    });
    let merge = reached(state, backend).await?;
    let opened = tokio::time::timeout(WITHIN, merge.request(backend, open))
        .await
        .map_err(|_| {
            RpcError::internal_error(format!(
                "the relayed server {backend} did not open {session} in time"
            ))
        })?
        .map_err(|error| refused(backend, error))?;
    serde_json::from_value::<OpenSessionResponse>(opened)
        .map_err(|error| RpcError::internal_error(format!("{backend}: {error}")))
}

/// The options `session` stands at on the relayed server `backend`, read by opening it there:
/// some servers' rows leave them out.
///
/// # Errors
///
/// As [`opened`].
pub(crate) async fn config_options(
    state: &SharedState,
    backend: &BackendId,
    session: &SessionId,
) -> Result<Vec<SessionConfigOption>, RpcError> {
    Ok(opened(state, backend, session).await?.config_options)
}

/// Whether the relayed server `backend` serves `session/archive` for `session`.
pub(crate) fn offers_archive(
    state: &SharedState,
    backend: &BackendId,
    session: &SessionId,
) -> bool {
    let key = SessionKey {
        backend: backend.clone(),
        id: session.clone(),
    };
    watched(state).is_some_and(|merge| merge.offers(&key, Capability::Archive))
}

/// Whether `session`'s row on the relayed server `backend` reads a running turn, waiting up to
/// [`WITHIN`] for a row that lags the turn.
pub(crate) async fn has_turn_soon(
    state: &SharedState,
    backend: &BackendId,
    session: &SessionId,
) -> bool {
    let Some(merge) = watched(state) else {
        return false;
    };
    once(&merge, |merge| {
        matches!(turn_on(merge, backend, session), Turn::Running).then_some(())
    })
    .await
    .is_some()
}

/// Waits, however long, for `session`'s turn on the relayed server `backend` to be over, and
/// answers whether the session is still there, unarchived and with its agent.
pub(crate) async fn turn_over(
    state: &SharedState,
    backend: &BackendId,
    session: &SessionId,
) -> bool {
    let Some(merge) = watched(state) else {
        return false;
    };
    let mut changes = merge.changes();
    loop {
        match turn_on(&merge, backend, session) {
            Turn::Over => return true,
            Turn::Gone => return false,
            Turn::Running | Turn::Unread => changes.changed().await,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Turn {
    Running,
    Over,
    /// The session is archived, its server no longer lists it, or its agent is gone, under which
    /// a turn ends in no way the server can tell.
    Gone,
    /// The server's list is not live or not whole.
    Unread,
}

impl Turn {
    fn of(state: &SessionState) -> Self {
        match state {
            SessionState::Running | SessionState::RequiresAction => Self::Running,
            SessionState::Idle => Self::Over,
            _ => Self::Gone,
        }
    }
}

fn turn_on(merge: &Merge, backend: &BackendId, session: &SessionId) -> Turn {
    match listed_on(merge, backend, session) {
        Listed::Row(row) if is_archived(&row) => Turn::Gone,
        Listed::Row(row) => Turn::of(row.status()),
        Listed::Gone { .. } => Turn::Gone,
        Listed::Unread => Turn::Unread,
    }
}

/// What a relayed server's list says of a session.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Listed {
    Row(Box<SessionInfo>),
    /// The server does not list it. Where its list is not `whole`, only a session it listed
    /// before is known to be gone.
    Gone {
        whole: bool,
    },
    /// The server's list is not live or not whole.
    Unread,
}

pub(crate) fn listed_on(merge: &Merge, backend: &BackendId, session: &SessionId) -> Listed {
    let ListState::Loaded(rows) = merge.list_on(backend) else {
        return Listed::Unread;
    };
    let live = matches!(merge.link(backend), Some(LinkState::Live));
    match rows.into_iter().find(|row| row.key.id == *session) {
        Some(row) if row.last_known => Listed::Unread,
        Some(row) => Listed::Row(Box::new(row.info)),
        None if live && !merge.is_rereading(backend) => Listed::Gone {
            whole: merge.is_whole(backend),
        },
        None => Listed::Unread,
    }
}

/// The rows of every relayed server whose link is live, as last listed.
pub fn listed(state: &SharedState) -> Vec<SessionInfo> {
    match watched(state).map(|merge| merge.list()) {
        Some(ListState::Loaded(rows)) => rows
            .into_iter()
            .filter(|row| !row.last_known)
            .map(|row| client_row(state, &row.key.backend, row.info))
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
    let mut unlisted = None;
    let mut may_run_unseen = |backend: BackendId| {
        if !merge.is_away(&backend) {
            unlisted.get_or_insert(backend);
        }
    };
    for backend in merge.backends() {
        match merge.list_on(&backend) {
            ListState::Loaded(rows) => {
                if rows
                    .iter()
                    .any(|row| !is_archived(&row.info) && is_inside(&row.info))
                {
                    return Some(Holder::Session(backend));
                }
                if merge.is_rereading(&backend) {
                    may_run_unseen(backend);
                }
            }
            _ => may_run_unseen(backend),
        }
    }
    unlisted.map(Holder::Unlisted)
}

#[cfg(test)]
mod tests;
