//! `uniji run --detach` — hand a session a prompt, and leave.
//!
//! The launcher's surface rather than the script's: where a waiting `uniji run`
//! stays for the reply, this returns as soon as the daemon has accepted the
//! prompt and prints only the session id. The turn keeps running in the daemon,
//! and anything it asks permission for waits there for whichever client opens
//! the session next — this run answers nothing.

use anyhow::Result;
use tokio::io::{AsyncWrite, AsyncWriteExt as _};

use uniji_client::daemon::{self, Connection};
use uniji_protocol::envelope::ResponsePayload;
use uniji_protocol::prompt::{PromptRequest, PromptRequestExt};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::SessionId;

use crate::print::{Target, attach_session, await_response, connect, create_session, refusal};

#[derive(Debug, Clone, PartialEq, Eq)]
/// What `uniji run --detach` sends.
pub struct StartRequest {
    /// The prompt's text.
    pub prompt: String,
    /// The session it goes to.
    pub target: Target,
}

/// Sends the prompt and writes the session's id, newline-terminated, to `out`.
///
/// `wanted` as for [`crate::print::run`].
///
/// # Errors
///
/// When no daemon answers, the session cannot be opened, or the prompt is refused.
pub async fn run(
    instance: &uniji_config::Instance,
    wanted: &daemon::Wanted,
    request: StartRequest,
    out: &mut (impl AsyncWrite + Unpin),
) -> Result<SessionId> {
    run_on(connect(instance, wanted), request, out).await
}

/// [`run`] over whatever `connection` resolves to, such as a declared backend's.
pub(crate) async fn run_on(
    connection: impl Future<Output = Result<Connection>>,
    request: StartRequest,
    out: &mut (impl AsyncWrite + Unpin),
) -> Result<SessionId> {
    let Connection {
        mut writer,
        mut lines,
        ..
    } = connection.await?;

    let session_id = match request.target {
        Target::Continue(session_id) => attach_session(&mut writer, &mut lines, session_id).await?,
        Target::New {
            agent,
            cwd,
            unattended,
        } => {
            create_session(
                &mut writer,
                &mut lines,
                Target::new_session(agent, cwd, unattended),
            )
            .await?
        }
    };

    let (id, _) = writer
        .send(ClientRequest::Prompt(PromptRequest::text(
            session_id.clone(),
            request.prompt,
        )))
        .await?;
    // The daemon answers `prompt` once the prompt is inserted, not once it ends,
    // so this reply is the whole of "accepted".
    if let ResponsePayload::Error(error) = await_response(&mut lines, &id).await? {
        return Err(refusal(
            &error,
            &format!("the daemon refused the prompt to session {session_id}"),
        ));
    }

    out.write_all(format!("{session_id}\n").as_bytes()).await?;
    out.flush().await?;
    Ok(session_id)
}
