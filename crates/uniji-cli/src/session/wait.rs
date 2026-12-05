//! `uniji session wait`: blocks on the daemon's push until a session's turn
//! ends or it needs the person, and exits with a code naming which.

use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result};
use tokio::io::AsyncWrite;

use uniji_client::daemon::Connection;
use uniji_protocol::envelope::Envelope;
use uniji_protocol::event::Event;
use uniji_protocol::request::ClientRequest;
use uniji_protocol::sequence::SeqMeta;
use uniji_protocol::session::{ListSessionsResponse, SessionInfo, SessionState};

use super::{connect, has_turn_in_flight, write};
use crate::document;
use crate::exit::{ExitKind, Failure, classify, exit_kind};

/// How long a wait with no `--timeout` keeps redialing a daemon that went away.
const REDIAL_WINDOW: Duration = Duration::from_secs(30);
const REDIAL_PAUSE: Duration = Duration::from_millis(100);

/// The earliest state that ends a wait. A turn that ends always does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Until {
    /// The turn ends.
    Idle,
    /// The session needs the person: a permission or a question is pending, or
    /// the agent said a person is awaited.
    RequiresAction,
}

/// What a session reached.
#[derive(Debug, PartialEq, Eq)]
enum Reached {
    Idle,
    NeedsUser,
    Lost,
}

fn reached(row: &SessionInfo, until: Until) -> Option<Reached> {
    if *row.status() == SessionState::Lost {
        return Some(Reached::Lost);
    }
    let awaited = row.uniji.needs_user.is_some();
    let asking = *row.status() == SessionState::RequiresAction;
    if until == Until::RequiresAction && (asking || awaited) {
        return Some(Reached::NeedsUser);
    }
    if has_turn_in_flight(row) {
        return None;
    }
    Some(if awaited {
        Reached::NeedsUser
    } else {
        Reached::Idle
    })
}

enum Change {
    Row(Box<SessionInfo>),
    Deleted,
}

/// A change to session `id` that `line` pushes, with its `sessions` sequence.
fn change_of(line: &str, id: &str) -> Option<(Option<u64>, Change)> {
    let Ok(Envelope::Notification {
        method,
        params: Some(params),
    }) = serde_json::from_str::<Envelope>(line)
    else {
        return None;
    };
    let seq = SeqMeta::of(&params).map(|sits| sits.seq);
    match Event::from_notification(&method, params)?.ok()? {
        Event::SessionChanged(changed) if changed.session.id == id => {
            Some((seq, Change::Row(Box::new(changed.session))))
        }
        Event::SessionDeleted(deleted) if deleted.session_id == id => Some((seq, Change::Deleted)),
        _ => None,
    }
}

/// The session's row, with the changes pushed while the list was read applied
/// when the list does not reflect them yet.
async fn snapshot(connection: &mut Connection, id: &str) -> Result<(SessionInfo, bool)> {
    let lost_link = |error: anyhow::Error| classify(ExitKind::NoDaemon, error);
    let (asked, _) = connection
        .writer
        .send(ClientRequest::ListSessions(super::every_session(
            &connection.initialized,
        )))
        .await
        .map_err(lost_link)?;
    let mut pushed = Vec::new();
    let listed = loop {
        let Some(line) = connection
            .lines
            .next_line()
            .await
            .map_err(|error| lost_link(error.into()))?
        else {
            return Err(Failure::error(
                ExitKind::NoDaemon,
                "the daemon closed the connection before answering",
            ));
        };
        if let Some(change) = change_of(&line, id) {
            pushed.push(change);
            continue;
        }
        if let Ok(Envelope::Response {
            id: Some(answered),
            payload,
        }) = serde_json::from_str::<Envelope>(&line)
            && answered == asked
        {
            let listed = super::answered(&connection.initialized, "wait", payload)?;
            break serde_json::from_value::<ListSessionsResponse>(listed)
                .context("reading the daemon's session list")?;
        }
    };
    let reflected = listed.seq();
    let current = listed
        .sessions
        .into_iter()
        .find(|row| row.id == id)
        .ok_or_else(|| crate::exit::no_session(id))?;
    Ok(reconcile(current, reflected, pushed))
}

/// A change the list already reflects is older than the list, and left out.
fn reconcile(
    mut current: SessionInfo,
    reflected: u64,
    pushed: Vec<(Option<u64>, Change)>,
) -> (SessionInfo, bool) {
    let mut deleted = false;
    for (seq, change) in pushed {
        if seq.is_some_and(|seq| seq <= reflected) {
            continue;
        }
        match change {
            Change::Row(row) => current = row.pushed_over(Some(&current), false),
            Change::Deleted => deleted = true,
        }
    }
    (current, deleted)
}

/// A fresh connection and snapshot after the last one closed, retried while no
/// daemon answers: one restarting hands its turns to the next.
async fn redial(
    socket: &Path,
    id: &str,
    window: Option<Duration>,
) -> Result<(Connection, (SessionInfo, bool))> {
    let started = tokio::time::Instant::now();
    loop {
        let attempt = async {
            let mut connection = connect(socket).await?;
            let snapshot = snapshot(&mut connection, id).await?;
            Ok::<_, anyhow::Error>((connection, snapshot))
        };
        let attempted = match window {
            Some(window) => {
                let left = window.saturating_sub(started.elapsed());
                tokio::time::timeout(left, attempt)
                    .await
                    .unwrap_or_else(|_| {
                        Err(Failure::error(
                            ExitKind::NoDaemon,
                            format!("no daemon answered within {}s", window.as_secs()),
                        ))
                    })
            }
            None => attempt.await,
        };
        match attempted {
            Ok(redialed) => return Ok(redialed),
            Err(error) if exit_kind(&error) != ExitKind::NoDaemon => return Err(error),
            Err(error) => {
                if window.is_some_and(|window| started.elapsed() >= window) {
                    return Err(error);
                }
            }
        }
        tokio::time::sleep(REDIAL_PAUSE).await;
    }
}

/// Waits on session `id`, then prints its row, or with `json` the wire's row.
/// Exits `0` on the turn's end, `6` when the session needs the person, `4`
/// when its adapter exited, and `8` once `timeout` passes. A connection that
/// closes is redialed until `timeout`, or for 30 seconds without one.
///
/// # Errors
///
/// Each state but the turn's end, as above; and when no daemon runs or the
/// session is not listed or is deleted.
pub async fn wait(
    socket: &Path,
    id: &str,
    until: Until,
    timeout: Option<Duration>,
    json: bool,
    out: &mut (impl AsyncWrite + Unpin),
) -> Result<()> {
    let mut connection = connect(socket).await?;
    let (mut current, mut deleted) = snapshot(&mut connection, id).await?;
    let window = timeout.is_none().then_some(REDIAL_WINDOW);
    let watched = async {
        loop {
            if deleted {
                anyhow::bail!("session {id} was deleted during the wait");
            }
            if let Some(reached) = reached(&current, until) {
                return Ok(reached);
            }
            let Ok(Some(line)) = connection.lines.next_line().await else {
                (connection, (current, deleted)) = redial(socket, id, window).await?;
                continue;
            };
            match change_of(&line, id) {
                Some((_, Change::Row(row))) => current = row.pushed_over(Some(&current), false),
                Some((_, Change::Deleted)) => deleted = true,
                None => {}
            }
        }
    };
    let outcome = match timeout {
        Some(limit) => tokio::time::timeout(limit, watched).await.ok(),
        None => Some(watched.await),
    };
    let text = if json {
        document::render(&current)?
    } else {
        format!("{id}  {}\n", super::short_state(&current))
    };
    let failure = match outcome {
        Some(Ok(Reached::Idle)) => None,
        Some(Ok(Reached::NeedsUser)) => Some(Failure::error(
            ExitKind::RequiresAction,
            format!(
                "session {id} needs the person{}",
                current
                    .uniji
                    .needs_user
                    .as_ref()
                    .map_or_else(String::new, |reason| format!(": {reason}"))
            ),
        )),
        Some(Ok(Reached::Lost)) => Some(Failure::adapter_exited()),
        Some(Err(error)) => return Err(error),
        None => Some(Failure::error(
            ExitKind::TimedOut,
            format!("session {id} reached nothing awaited before the timeout"),
        )),
    };
    write(out, &text).await?;
    failure.map_or(Ok(()), Err)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(status: &str, needs_user: Option<&str>) -> SessionInfo {
        serde_json::from_value(serde_json::json!({
            "sessionId": "s", "title": "t", "cwd": null,
            "_meta": {"sh.uniji/session": {
                "agent": "a", "capabilities": {}, "promptCapabilities": {},
                "createdAt": 1, "state": status, "lastError": null,
                "needsUser": needs_user,
            }},
        }))
        .expect("a row")
    }

    #[test]
    fn a_turn_in_flight_holds_a_wait_for_its_end() {
        assert_eq!(reached(&row("running", None), Until::Idle), None);
        assert_eq!(reached(&row("requires_action", None), Until::Idle), None);
        assert_eq!(
            reached(&row("idle", None), Until::Idle),
            Some(Reached::Idle)
        );
        assert_eq!(
            reached(&row("_sh.uniji/asleep", None), Until::Idle),
            Some(Reached::Idle)
        );
    }

    #[test]
    fn a_pending_ask_ends_a_wait_for_the_person() {
        assert_eq!(
            reached(&row("requires_action", None), Until::RequiresAction),
            Some(Reached::NeedsUser)
        );
        assert_eq!(reached(&row("running", None), Until::RequiresAction), None);
        assert_eq!(
            reached(&row("idle", None), Until::RequiresAction),
            Some(Reached::Idle)
        );
    }

    #[test]
    fn a_change_pushed_while_the_list_was_read_counts_only_when_newer() {
        let awaited = row("idle", Some("review"));
        let earlier = row("idle", Some("stale"));
        let (current, deleted) = reconcile(
            row("idle", None),
            10,
            vec![
                (Some(9), Change::Row(Box::new(earlier))),
                (Some(11), Change::Row(Box::new(awaited.clone()))),
            ],
        );
        assert_eq!((current, deleted), (awaited, false));
        let (current, _) = reconcile(
            row("idle", None),
            10,
            vec![(Some(10), Change::Row(Box::new(row("idle", Some("stale")))))],
        );
        assert_eq!(current.uniji.needs_user, None);
    }

    #[test]
    fn a_pushed_row_without_turn_state_keeps_the_last_one() {
        let mut pushed = row("idle", Some("review"));
        pushed.uniji.state = None;
        let current = pushed.pushed_over(Some(&row("running", None)), false);
        assert_eq!(*current.status(), SessionState::Running);
        assert_eq!(current.uniji.needs_user.as_deref(), Some("review"));
        assert_eq!(reached(&current, Until::Idle), None);

        let lost = row("_sh.uniji/lost", None).pushed_over(Some(&row("running", None)), false);
        assert_eq!(reached(&lost, Until::Idle), Some(Reached::Lost));
    }

    #[test]
    fn a_turn_that_ends_awaiting_the_person_needs_them() {
        assert_eq!(
            reached(&row("idle", Some("merge the PR")), Until::Idle),
            Some(Reached::NeedsUser)
        );
        assert_eq!(
            reached(&row("_sh.uniji/lost", None), Until::Idle),
            Some(Reached::Lost)
        );
    }
}
