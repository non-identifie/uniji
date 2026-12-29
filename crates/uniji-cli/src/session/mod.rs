//! `uniji session`: the running daemon's sessions, and the verbs that start and
//! steer them.

mod act;
mod answer;
pub(crate) mod caller;
pub(crate) mod later;
pub(crate) mod set;
mod start;
mod tail;
mod turns;
mod wait;

use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use serde_json::Value;
use tokio::io::{AsyncWrite, AsyncWriteExt as _};

use uniji_client::daemon::{self, Connection};
use uniji_protocol::envelope::{ResponsePayload, RpcError, error_code};
use uniji_protocol::initialize::{AgentCapabilitiesExt as _, InitializeResponse};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{
    ListSessionsRequest, ListSessionsRequestExt as _, ListSessionsResponse, SessionArchiveFilter,
    SessionInfo,
};

pub use act::{archive, cancel, close, deliver, fork, rename, send, show};
pub(crate) use answer::AnswerArgs;
pub use answer::{Answer, answer, requests};
pub use caller::Env;
pub use set::set;
pub(crate) use start::{Asked, Preview, initial as starting_options, starting_values};
pub use start::{StartRequest, first_prompt, start};
pub(crate) use tail::last_turns;
pub use tail::tail;
pub(crate) use turns::Turns;
pub use wait::{Until, wait};

use crate::document;
use crate::exit::{ExitKind, Failure, classify};
use crate::print::{await_response, refusal};
use crate::terminal::neutralize;

/// What a `uniji session` verb reads from its process, passed in so a test can run the
/// verb in-process against a daemon of its own.
pub struct SessionContext<'a> {
    /// The instance whose daemon the verb talks to.
    pub instance: &'a uniji_config::Instance,
    /// What `session start` asks of the daemon; `None` is what the configuration declares.
    pub wanted: Option<&'a uniji_client::daemon::Wanted>,
    /// The process environment, as the calling session is found in it.
    pub env: Env<'a>,
    /// The directory `session start` defaults `--cwd` to.
    pub cwd: &'a Path,
}

impl std::fmt::Debug for SessionContext<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionContext")
            .field("cwd", &self.cwd)
            .finish_non_exhaustive()
    }
}

/// Which session a verb acts on.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Which {
    /// The session with this id.
    Id(String),
    /// The session the command runs inside, found from its environment.
    Calling,
}

impl From<Option<String>> for Which {
    fn from(id: Option<String>) -> Self {
        id.map_or(Self::Calling, Self::Id)
    }
}

/// `uniji session list`'s say over archived sessions.
#[derive(Debug, clap::Args)]
pub(crate) struct ArchivedArgs {
    /// List archived sessions too.
    #[arg(long)]
    pub(crate) archived: bool,
    /// With `--archived`, list at most this many archived sessions, the most recently
    /// archived. Live sessions are always listed.
    #[arg(
        long,
        value_name = "N",
        default_value_t = 50,
        requires = "archived",
        value_parser = clap::value_parser!(u32).range(1..)
    )]
    pub(crate) limit: u32,
}

/// What `uniji session list` keeps. Every filter given must hold.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Filters {
    /// Only the sessions on this adapter.
    pub agent: Option<String>,
    /// Only the sessions running in this directory.
    pub cwd: Option<PathBuf>,
    /// Only the sessions in this state, as the wire spells it.
    pub state: Option<String>,
    /// Archived sessions are listed too; without it they are left out.
    pub archived: bool,
    /// At most this many archived sessions, the most recently archived.
    pub limit: Option<usize>,
}

impl Filters {
    fn admits(&self, row: &SessionInfo) -> bool {
        self.agent
            .as_ref()
            .is_none_or(|agent| row.uniji.adapter == *agent)
            && self
                .cwd
                .as_ref()
                .is_none_or(|cwd| row.cwd.as_ref() == Some(cwd))
            && self
                .state
                .as_ref()
                .is_none_or(|state| state_of(row) == *state)
            && (self.archived || !is_archived(row))
    }
}

/// Whether the session is archived.
#[must_use]
pub fn is_archived(row: &SessionInfo) -> bool {
    row.archived == Some(true) || row.uniji.archived_at.is_some()
}

/// The row of the session `which` names, archived or not. It starts no daemon.
///
/// # Errors
///
/// When no daemon listens at `socket`, the session is not listed, or `which` is the calling
/// session and `env` is not inside one.
pub async fn named(socket: &Path, which: &Which, env: Env<'_>) -> Result<SessionInfo> {
    resolve(&mut connect(socket).await?, which, env).await
}

/// Every session the daemon at `socket` holds, archived ones included. It starts no daemon.
///
/// # Errors
///
/// When no daemon listens at `socket`, or it refuses the listing.
pub async fn every(socket: &Path) -> Result<Vec<SessionInfo>> {
    rows(&mut connect(socket).await?).await
}

/// Never starts a daemon: a listing that spawned one would list nothing.
///
/// # Errors
///
/// When no daemon listens at `socket`, it refuses the listing, or `out` cannot be written.
pub async fn list(
    socket: &Path,
    filters: &Filters,
    json: bool,
    out: &mut (impl AsyncWrite + Unpin),
) -> Result<()> {
    list_on(connect(socket).await?, filters, json, out).await
}

/// [`list`] on a connection already made, such as a declared backend's.
///
/// # Errors
///
/// When the server refuses the listing, or `out` cannot be written.
pub async fn list_on(
    mut connection: Connection,
    filters: &Filters,
    json: bool,
    out: &mut (impl AsyncWrite + Unpin),
) -> Result<()> {
    let admitted: Vec<SessionInfo> = rows(&mut connection)
        .await?
        .into_iter()
        .filter(|row| filters.admits(row))
        .collect();
    let (sessions, left_out) = bounded(admitted, filters.limit);
    let text = if json {
        document::render(&document::SessionList {
            sessions: &sessions,
            archived_left_out: (left_out > 0).then_some(left_out),
        })?
    } else {
        render(&sessions)
    };
    write(out, &text).await?;
    if left_out > 0 && !json {
        eprintln!("{left_out} archived sessions left out; `--limit <N>` lists more");
    }
    Ok(())
}

/// Keeps the `limit` most recently archived of `rows`' archived sessions, in `rows`' order,
/// and says how many it left out.
fn bounded(rows: Vec<SessionInfo>, limit: Option<usize>) -> (Vec<SessionInfo>, usize) {
    let mut archived: Vec<(usize, &SessionInfo)> = rows
        .iter()
        .enumerate()
        .filter(|(_, row)| is_archived(row))
        .collect();
    let Some(limit) = limit.filter(|limit| archived.len() > *limit) else {
        return (rows, 0);
    };
    archived.sort_by(|(_, a), (_, b)| {
        (b.uniji.archived_at, &b.updated_at).cmp(&(a.uniji.archived_at, &a.updated_at))
    });
    let dropped: std::collections::HashSet<usize> =
        archived[limit..].iter().map(|(at, _)| *at).collect();
    let left_out = dropped.len();
    let kept = rows
        .into_iter()
        .enumerate()
        .filter(|(at, _)| !dropped.contains(at))
        .map(|(_, row)| row)
        .collect();
    (kept, left_out)
}

pub(crate) async fn write(out: &mut (impl AsyncWrite + Unpin), text: &str) -> Result<()> {
    crate::exit::closed_or(out.write_all(text.as_bytes()).await)?;
    crate::exit::closed_or(out.flush().await)
}

/// The daemon that runs at `socket`; none is started.
pub(crate) async fn connect(socket: &Path) -> Result<Connection> {
    daemon::connect_existing(socket, &crate::client_implementation())
        .await
        .map_err(|error| classify(ExitKind::NoDaemon, error))?
        .ok_or_else(|| {
            Failure::error(
                ExitKind::NoDaemon,
                format!(
                    "no Uniji daemon is running at {}; `uniji` or `uniji daemon` starts one",
                    socket.display()
                ),
            )
        })
}

/// Sends `request` for `uniji session <verb>` and reads its answer.
pub(crate) async fn call(
    connection: &mut Connection,
    verb: &str,
    request: ClientRequest,
) -> Result<Value> {
    let (id, _) = connection.writer.send(request).await?;
    answered(
        &connection.initialized,
        verb,
        await_response(&mut connection.lines, &id).await?,
    )
}

pub(crate) fn answered(
    initialized: &InitializeResponse,
    verb: &str,
    payload: ResponsePayload,
) -> Result<Value> {
    match payload {
        ResponsePayload::Result(result) => Ok(result),
        ResponsePayload::Error(error) => Err(refused(initialized, verb, &error)),
        _ => bail!("the server answered `session {verb}` with an unknown payload"),
    }
}

/// A method the server does not serve names the server and the verb.
pub(crate) fn refused(
    initialized: &InitializeResponse,
    verb: &str,
    error: &RpcError,
) -> anyhow::Error {
    if error.code == error_code::METHOD_NOT_FOUND {
        return Failure::error(
            ExitKind::Failed,
            format!("{} does not serve session {verb}", server_name(initialized)),
        );
    }
    refusal(error, &format!("session {verb}"))
}

/// What the server translates, else its own name.
fn server_name(initialized: &InitializeResponse) -> String {
    initialized
        .capabilities
        .upstream()
        .map_or_else(|| initialized.info.name.clone(), |upstream| upstream.name)
}

pub(crate) async fn rows(connection: &mut Connection) -> Result<Vec<SessionInfo>> {
    let every = every_session(&connection.initialized);
    let listed = call(connection, "list", ClientRequest::ListSessions(every)).await?;
    Ok(serde_json::from_value::<ListSessionsResponse>(listed)
        .context("reading the daemon's session list")?
        .sessions)
}

/// `session/list` for every session, archived ones included where the server serves archive.
pub(crate) fn every_session(initialized: &InitializeResponse) -> ListSessionsRequest {
    ListSessionsRequest::default()
        .archived_if_served(SessionArchiveFilter::Include, &initialized.capabilities)
}

/// The row of the session `which` names.
pub(crate) async fn resolve(
    connection: &mut Connection,
    which: &Which,
    env: Env<'_>,
) -> Result<SessionInfo> {
    let rows = rows(connection).await?;
    match which {
        Which::Id(id) => rows
            .into_iter()
            .find(|row| row.id == *id)
            .ok_or_else(|| crate::exit::no_session(id)),
        Which::Calling => caller::calling(&rows, env).cloned(),
    }
}

pub(crate) async fn row(connection: &mut Connection, id: &str) -> Result<SessionInfo> {
    resolve(connection, &Which::Id(id.to_string()), &|_| None).await
}

pub(crate) fn render(sessions: &[SessionInfo]) -> String {
    if sessions.is_empty() {
        return "no sessions\n".to_string();
    }
    let header = ["ID", "AGENT", "STATE", "TITLE", "DIRECTORY"].map(String::from);
    let rows: Vec<[String; 5]> = std::iter::once(header)
        .chain(sessions.iter().map(|session| {
            [
                session.id.clone(),
                session.uniji.adapter.clone(),
                short_state(session),
                session.title.clone(),
                directory(session),
            ]
        }))
        .map(|row| row.map(|cell| neutralize(&cell).into_owned()))
        .collect();
    let mut widths = [0; 5];
    for row in &rows {
        for (width, cell) in widths.iter_mut().zip(row) {
            *width = (*width).max(cell.chars().count());
        }
    }
    let mut text = String::new();
    for row in &rows {
        let cells: Vec<String> = row
            .iter()
            .zip(widths)
            .map(|(cell, width)| format!("{cell:width$}"))
            .collect();
        text.push_str(cells.join("  ").trim_end());
        text.push('\n');
    }
    text
}

fn directory(session: &SessionInfo) -> String {
    session
        .cwd
        .as_ref()
        .map_or_else(String::new, |cwd| cwd.display().to_string())
}

/// The wire's spelling, for what a program reads.
pub(crate) fn state_of(session: &SessionInfo) -> String {
    serde_json::to_value(session.status())
        .ok()
        .and_then(|value| value.as_str().map(str::to_string))
        .unwrap_or_default()
}

const STATE_PREFIX: &str = "_sh.uniji/";

/// Without the `_sh.uniji/` prefix, for what a person reads.
fn short_state(session: &SessionInfo) -> String {
    let wire = state_of(session);
    wire.strip_prefix(STATE_PREFIX).unwrap_or(&wire).to_string()
}

/// Takes a state as the wire spells it or as `short_state` prints it, and
/// yields the wire's spelling.
pub(crate) fn state_parser() -> impl clap::builder::TypedValueParser<Value = String> {
    use clap::builder::TypedValueParser as _;
    let spellings = STATES.into_iter().flat_map(|state| {
        state
            .strip_prefix(STATE_PREFIX)
            .into_iter()
            .chain(std::iter::once(state))
    });
    clap::builder::PossibleValuesParser::new(spellings).map(|state| wire_state(&state))
}

fn wire_state(state: &str) -> String {
    if STATES.contains(&state) {
        state.to_string()
    } else {
        format!("{STATE_PREFIX}{state}")
    }
}

/// Spelled as the wire spells a `SessionState`, which a test holds them to.
pub const STATES: [&str; 5] = [
    "running",
    "requires_action",
    "idle",
    "_sh.uniji/asleep",
    "_sh.uniji/lost",
];

pub(crate) fn has_turn_in_flight(row: &SessionInfo) -> bool {
    row.status().has_turn()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn initialized(value: serde_json::Value) -> InitializeResponse {
        serde_json::from_value(value).expect("an initialize answer")
    }

    #[test]
    fn a_method_the_server_does_not_serve_names_the_server_and_the_verb() {
        let not_served = RpcError::method_not_found("session/fork");
        let translator = initialized(serde_json::json!({
            "protocolVersion": 2,
            "info": {"name": "uniji-translator", "version": "1"},
            "capabilities": {"_meta": {"sh.uniji/upstream": {"name": "relay"}}},
        }));
        let error = refused(&translator, "fork", &not_served);
        assert_eq!(format!("{error:#}"), "relay does not serve session fork");

        let server = initialized(serde_json::json!({
            "protocolVersion": 2,
            "info": {"name": "uniji", "version": "1"},
            "capabilities": {},
        }));
        let error = refused(&server, "close", &not_served);
        assert_eq!(format!("{error:#}"), "uniji does not serve session close");
    }

    #[test]
    fn the_states_asked_for_are_the_wires() {
        use uniji_protocol::session::SessionState;
        let wire = [
            SessionState::Running,
            SessionState::RequiresAction,
            SessionState::Idle,
            SessionState::Asleep,
            SessionState::Lost,
        ]
        .map(|state| serde_json::to_value(state).expect("a state"));
        assert_eq!(wire, STATES.map(serde_json::Value::from));
    }

    #[test]
    fn a_title_reaches_the_list_without_its_escapes() {
        let row: SessionInfo = serde_json::from_value(serde_json::json!({
            "sessionId": "s", "title": "notes\u{1b}]52;c;aGVsbG8=\u{7}", "cwd": null,
            "_meta": {"sh.uniji/session": {
                "agent": "a", "capabilities": {}, "promptCapabilities": {},
                "createdAt": 1, "state": "idle", "lastError": null,
            }},
        }))
        .expect("a row");
        let listed = render(&[row]);
        assert!(!listed.contains('\u{1b}'), "{listed}");
        assert!(listed.contains("notes\\x1b]52;c;aGVsbG8=\\x07"), "{listed}");
    }
}
