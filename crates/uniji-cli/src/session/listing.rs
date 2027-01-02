//! Reading `session/list` whole: a daemon answers a connection's first one before every server
//! it relays has, as `docs/protocol/session-setup.md` § Applying a result says.

use std::time::Duration;

use anyhow::{Context, Result};
use tokio::time::error::Elapsed;

use uniji_client::daemon::Connection;
use uniji_client::merge::apply_partial;
use uniji_protocol::initialize::InitializeResponse;
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{ListSessionsRequestExt as _, ListSessionsResponse, SessionInfo};

use super::{Env, Which, answered, caller, every_session};
use crate::exit::{ExitKind, Failure, classify, exit_kind};
use crate::print::await_response;

/// Past the ten seconds a daemon gives the servers it relays to answer a later list.
pub(super) const REREAD_WITHIN: Duration = Duration::from_secs(12);

/// The connection's list, `reread` asking for a whole one.
pub(super) async fn ask(connection: &mut Connection, reread: bool) -> Result<ListSessionsResponse> {
    let lost_link = |error: anyhow::Error| classify(ExitKind::NoDaemon, error);
    let every = every_session(&connection.initialized).with_reread(reread);
    let sent = connection.writer.send(ClientRequest::ListSessions(every));
    let (asked, _) = sent.await.map_err(lost_link)?;
    let payload = await_response(&mut connection.lines, &asked)
        .await
        .map_err(lost_link)?;
    let listed = answered(&connection.initialized, "list", payload)?;
    serde_json::from_value(listed).context("reading the daemon's session list")
}

/// Every session the server can name within [`REREAD_WITHIN`] of its first answer.
pub(super) async fn whole(connection: &mut Connection) -> Result<ListSessionsResponse> {
    let first = ask(connection, false).await?;
    complete(connection, first).await
}

async fn complete(
    connection: &mut Connection,
    first: ListSessionsResponse,
) -> Result<ListSessionsResponse> {
    if !first.partial() {
        return Ok(first);
    }
    let next = tokio::time::timeout(REREAD_WITHIN, ask(connection, true)).await;
    completed(&connection.initialized, first, next)
}

/// What is known once `next` was asked for over the partial `first`, which stands when `next`
/// is refused or too late.
///
/// # Errors
///
/// When the connection closed before `next` was answered.
pub(super) fn completed(
    initialized: &InitializeResponse,
    mut first: ListSessionsResponse,
    next: Result<Result<ListSessionsResponse>, Elapsed>,
) -> Result<ListSessionsResponse> {
    match next {
        Ok(Ok(mut next)) => {
            if next.partial() {
                apply_partial(&initialized.capabilities, &mut first.sessions, &next);
                next.sessions = first.sessions;
            }
            Ok(next)
        }
        Ok(Err(error)) if exit_kind(&error) == ExitKind::NoDaemon => Err(error),
        Ok(Err(_)) | Err(_) => Ok(first),
    }
}

/// Which servers left `listed` partial, for a person; `None` when it is whole.
pub(super) fn left_out(listed: &ListSessionsResponse) -> Option<String> {
    if !listed.partial() {
        return None;
    }
    let named = listed.list_meta().partial_backends.unwrap_or_default();
    let servers = if named.is_empty() {
        "some servers".to_string()
    } else {
        named.join(", ")
    };
    Some(format!(
        "{servers} did not answer with every session, so some may be missing"
    ))
}

/// The row of the session `which` names, asking for the whole list only when the first answer
/// does not hold it.
pub(crate) async fn resolve(
    connection: &mut Connection,
    which: &Which,
    env: Env<'_>,
) -> Result<SessionInfo> {
    let first = ask(connection, false).await?;
    match find(&first.sessions, which, env) {
        Err(error) if first.partial() && exit_kind(&error) == ExitKind::NotFound => {}
        found => return found,
    }
    let listed = complete(connection, first).await?;
    find(&listed.sessions, which, env).map_err(|error| not_found_in(&listed, error))
}

fn find(rows: &[SessionInfo], which: &Which, env: Env<'_>) -> Result<SessionInfo> {
    match which {
        Which::Id(id) => rows
            .iter()
            .find(|row| row.id == *id)
            .cloned()
            .ok_or_else(|| crate::exit::no_session(id)),
        Which::Calling => caller::calling(rows, env).cloned(),
    }
}

/// `error`, a session missing from `listed`, with the servers that may hold it.
pub(super) fn not_found_in(listed: &ListSessionsResponse, error: anyhow::Error) -> anyhow::Error {
    match left_out(listed) {
        Some(left_out) => Failure::error(ExitKind::NotFound, format!("{error:#}; {left_out}")),
        None => error,
    }
}
