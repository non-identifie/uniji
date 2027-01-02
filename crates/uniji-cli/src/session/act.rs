//! The verbs that act on one session: each answers with its exit code, and
//! `show` and `fork` report.

use std::fmt::Write as _;
use std::path::Path;

use anyhow::{Context, Result};
use tokio::io::AsyncWrite;

use uniji_protocol::archive::is_archive_checking;
use uniji_protocol::envelope::{Envelope, ResponsePayload};
use uniji_protocol::prompt::{
    CancelSessionNotification, PromptRequest, PromptRequestExt, name_sender,
};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{
    ArchiveSessionRequest, CloseSessionRequest, ForkSessionRequest, ForkSessionResponse,
    ListSessionsRequest, ResumeSessionRequest, SetSessionTitleRequest,
};

use super::{Env, Which, call, caller, connect, refused, resolve, write};
use crate::document;
use crate::exit::{ExitKind, Failure};
use crate::print::{await_response, is_archived, resume_to_prompt};
use crate::terminal::neutralize;

const ARCHIVE_HELD: &str = "not archived yet: the session's agent checks first, or its turn has \
                            still to end; `uniji session list` shows it until then\n";

/// `uniji session show`: the session's row, or with `json` the wire's row as is.
///
/// # Errors
///
/// When no daemon runs, the session is not listed, or `which` is the calling
/// session and this does not run inside one.
pub async fn show(
    socket: &Path,
    which: &Which,
    env: Env<'_>,
    json: bool,
    out: &mut (impl AsyncWrite + Unpin),
) -> Result<()> {
    let mut connection = connect(socket).await?;
    let row = resolve(&mut connection, which, env).await?;
    let text = if json {
        document::render(&row)?
    } else {
        let lines = [
            ("id", row.id.clone()),
            ("title", row.title.clone()),
            ("agent", row.uniji.adapter.clone()),
            ("state", super::short_state(&row)),
            ("directory", super::directory(&row)),
            (
                "scripted",
                if uniji_protocol::daemon::is_scripted(&row) {
                    "yes"
                } else {
                    "no"
                }
                .to_string(),
            ),
            (
                "unattended",
                if row.uniji.unattended { "yes" } else { "no" }.to_string(),
            ),
        ];
        lines.iter().fold(String::new(), |mut text, (name, value)| {
            let _ = writeln!(text, "{name:<10} {}", neutralize(value));
            text
        })
    };
    write(out, &text).await
}

/// `uniji session rename`. Named by id or not, it is the person's title: an
/// agent naming the session it runs in acts for the person.
///
/// # Errors
///
/// As [`show`], or when the server refuses the title.
pub async fn rename(socket: &Path, which: &Which, env: Env<'_>, title: &str) -> Result<()> {
    let mut connection = connect(socket).await?;
    let row = resolve(&mut connection, which, env).await?;
    let request = SetSessionTitleRequest::new(row.id, title.to_string());
    call(&mut connection, "rename", ClientRequest::SetTitle(request)).await?;
    Ok(())
}

/// `uniji session archive`. An archive the server holds is said on `said`, since the session is
/// still listed.
///
/// # Errors
///
/// As [`show`], or when the server refuses the archive.
pub async fn archive(
    socket: &Path,
    which: &Which,
    env: Env<'_>,
    said: &mut (impl AsyncWrite + Unpin),
) -> Result<()> {
    let mut connection = connect(socket).await?;
    let row = resolve(&mut connection, which, env).await?;
    let request = ArchiveSessionRequest::new(row.id);
    let answer = call(&mut connection, "archive", ClientRequest::Archive(request)).await?;
    if serde_json::from_value(answer).is_ok_and(|answer| is_archive_checking(&answer)) {
        return write(said, ARCHIVE_HELD).await;
    }
    Ok(())
}

/// `uniji session cancel`: ends the running turn and keeps the session. An archived one runs no
/// turn and stays archived, which is said on `said`.
///
/// # Errors
///
/// When no daemon runs or no session has `id`. Nothing answers a cancel, so a session with no
/// turn running is not refused.
pub async fn cancel(socket: &Path, id: &str, said: &mut (impl AsyncWrite + Unpin)) -> Result<()> {
    let mut connection = connect(socket).await?;
    let request = ClientRequest::Resume(ResumeSessionRequest::of(id));
    let (asked, _) = connection.writer.send(request).await?;
    let resumed = await_response(&mut connection.lines, &asked).await?;
    if is_archived(&resumed) {
        let archived = format!("session {id} is archived, so no turn runs in it\n");
        return write(said, &archived).await;
    }
    super::answered(&connection.initialized, "cancel", resumed)?;
    let cancel = CancelSessionNotification::new(id.to_string());
    connection.writer.send_cancel(cancel).await?;
    // A connection's frames are read in order, so a list answered says the cancel was taken;
    // closing at once can drop it before a relayed server is sent it.
    super::rows(&mut connection).await?;
    Ok(())
}

/// `uniji session close`: stops the session's agent; the next prompt starts it again.
///
/// # Errors
///
/// When no daemon runs, no session has `id`, or the server refuses the close.
pub async fn close(socket: &Path, id: &str) -> Result<()> {
    let mut connection = connect(socket).await?;
    super::row(&mut connection, id).await?;
    let request = CloseSessionRequest::new(id.to_string());
    call(&mut connection, "close", ClientRequest::Close(request)).await?;
    Ok(())
}

/// `uniji session fork`: prints the fork's id, or with `json` `{"sessionId"}`.
///
/// # Errors
///
/// When no daemon runs, no session has `id`, or the server refuses the fork.
pub async fn fork(
    socket: &Path,
    id: &str,
    json: bool,
    out: &mut (impl AsyncWrite + Unpin),
) -> Result<()> {
    let mut connection = connect(socket).await?;
    let request = ForkSessionRequest::new(id.to_string());
    let forked = call(&mut connection, "fork", ClientRequest::Fork(request)).await?;
    let session_id = serde_json::from_value::<ForkSessionResponse>(forked)
        .context("reading the fork's id")?
        .session_id
        .to_string();
    let text = if json {
        document::render(&document::Forked { session_id })?
    } else {
        format!("{session_id}\n")
    };
    write(out, &text).await
}

/// `uniji session send`: a prompt the session queues behind a running turn, or
/// with `steer` puts into it. Returns once the server has taken it, or with
/// `steer` once it is in a turn, without waiting for the reply. Run inside a
/// session the daemon lists, the message names that session as its sender.
///
/// # Errors
///
/// When no daemon runs, or the server refuses the message: a steer on a
/// session whose running turn takes none.
pub async fn send(socket: &Path, id: &str, prompt: &str, steer: bool, env: Env<'_>) -> Result<()> {
    let mut connection = connect(socket).await?;
    let rows = super::rows(&mut connection).await?;
    let sender = caller::calling_if_any(&rows, env).map(|row| row.id.clone());
    let mut request = PromptRequest::text(id.to_string(), prompt.to_string());
    if let Some(sender) = sender {
        name_sender(&mut request.meta, sender);
    }
    if steer {
        resume_to_send(&mut connection, id).await?;
        return send_steer(&mut connection, id, request.steering()).await;
    }
    deliver_on(&mut connection, request).await
}

/// Sends `request` as [`send`] sends a message, and returns once the server has taken it. One
/// sent again under its own `idempotencyKey` is taken once.
///
/// # Errors
///
/// When no daemon runs, or the server refuses the prompt.
pub async fn deliver(socket: &Path, request: PromptRequest) -> Result<()> {
    deliver_on(&mut connect(socket).await?, request).await
}

async fn deliver_on(
    connection: &mut uniji_client::daemon::Connection,
    request: PromptRequest,
) -> Result<()> {
    resume_to_send(connection, &request.session_id.0).await?;
    let (sent, _) = connection
        .writer
        .send(ClientRequest::Prompt(request))
        .await?;
    // A queued prompt is answered only when its turn starts, but one connection's requests
    // are read in order, so the answer to this one says the prompt was taken.
    let (taken, _) = connection
        .writer
        .send(ClientRequest::ListSessions(ListSessionsRequest::default()))
        .await?;
    while let Some(line) = connection.lines.next_line().await? {
        let Ok(Envelope::Response {
            id: Some(answered),
            payload,
        }) = serde_json::from_str::<Envelope>(&line)
        else {
            continue;
        };
        if answered == sent
            && let ResponsePayload::Error(error) = payload
        {
            return Err(refused(&connection.initialized, "send", &error));
        }
        if answered == taken {
            return Ok(());
        }
    }
    Err(Failure::error(
        ExitKind::NoDaemon,
        "the daemon closed the connection before taking the prompt",
    ))
}

/// A session takes a prompt only on a connection it is active on, so this one resumes it first.
pub(super) async fn resume(
    connection: &mut uniji_client::daemon::Connection,
    id: &str,
    verb: &str,
) -> Result<()> {
    let request = ClientRequest::Resume(ResumeSessionRequest::of(id));
    call(connection, verb, request).await.map(drop)
}

async fn resume_to_send(connection: &mut uniji_client::daemon::Connection, id: &str) -> Result<()> {
    let resumed = resume_to_prompt(&mut connection.writer, &mut connection.lines, id).await?;
    super::answered(&connection.initialized, "send", resumed).map(drop)
}

async fn send_steer(
    connection: &mut uniji_client::daemon::Connection,
    id: &str,
    request: PromptRequest,
) -> Result<()> {
    let (sent, _) = connection
        .writer
        .send(ClientRequest::Prompt(request))
        .await?;
    let payload = await_response(&mut connection.lines, &sent).await?;
    if let ResponsePayload::Error(error) = &payload
        && error.reason() == Some("steeringUnsupported")
    {
        return Err(anyhow::anyhow!(
            "session {id} cannot be steered as it is bound now; send it without --steer"
        ));
    }
    super::answered(&connection.initialized, "send --steer", payload).map(drop)
}
