//! The methods an agent's session tools call with their token: naming, forking, starting and
//! messaging sessions on the agent's behalf.

use std::path::PathBuf;
use std::sync::Arc;

use serde_json::Value;

use uniji_protocol::daemon::{self};
use uniji_protocol::{
    RpcError,
    prompt::{PromptRequest, PromptRequestExt as _},
    request::ClientRequest,
    session::{ForkSessionRequest, NewSessionRequest, NewSessionResponse, SetSessionTitleRequest},
};

use super::create::make_session;
use super::dispatch::{encode_result, handle_request};
use super::history::fork;
use super::options::untaken;
use super::prompt::{Revive, accept_uploaded_prompt, named_sender};
use super::title::{checked_title, rename};
use crate::archive_tool::token_session;
use crate::message_hops::framed;
use crate::state::SharedState;

/// The session a token is bound to naming itself. The agent acts for the person, who has no
/// other way to call the tool, so the title is the person's and replaces any title.
pub(super) async fn set_self_title(
    params: daemon::SetSelfTitleRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let session_id = token_session(state, &params.token)?;
    rename(SetSessionTitleRequest::new(session_id, params.title), state).await
}

pub(super) async fn fork_self(
    params: daemon::ForkSelfRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let session_id = token_session(state, &params.token)?;
    let title = params.title.as_deref().map(checked_title).transpose()?;
    let transcript = {
        let sessions = state.sessions.lock().await;
        let entry = sessions
            .get(&session_id)
            .ok_or_else(crate::archive_tool::session_gone)?;
        entry.transcript.clone()
    };
    let cut = crate::fork::self_cut(&transcript.lock().await);
    let request = ForkSessionRequest::new(session_id);
    let request = match cut {
        Some(before) => request.with_message_id(before),
        None => request,
    };
    Box::pin(fork(request, title, state)).await
}

/// Runs under the daemon's configuration for the adapter, never the caller's.
pub(super) async fn start_self(
    params: daemon::StartSelfRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let parent = token_session(state, &params.token)?;
    let title = params.title.as_deref().map(checked_title).transpose()?;
    let cwd = match params.cwd {
        Some(cwd) => Some(PathBuf::from(cwd)),
        None => state
            .sessions
            .lock()
            .await
            .get(&parent)
            .ok_or_else(crate::archive_tool::session_gone)?
            .cwd
            .clone(),
    };
    let mut request = daemon::titled(
        daemon::scripted(
            NewSessionRequest {
                cwd,
                config_options: params.config_options.clone(),
                ..NewSessionRequest::default()
            }
            .with_adapter(params.adapter),
        ),
        title,
    );
    if params.worktree == Some(true) {
        request = request.with_worktree(uniji_protocol::session::NewWorktree {});
    }
    if params.unattended == Some(true) {
        request = request.with_unattended(true);
    }
    let uniji = request.uniji();
    let started = Box::pin(make_session(
        request,
        uniji,
        Some(parent.clone()),
        Arc::clone(state),
    ))
    .await?;
    let created = serde_json::from_value::<NewSessionResponse>(started.clone())
        .map_err(|error| RpcError::internal_error(error.to_string()))?;
    let session_id = created.session_id.to_string();
    let started_with = |error: RpcError| error.with_member("sessionId", &session_id);
    if let Some(refusal) = untaken(&created.config_options, &params.config_options) {
        return Err(started_with(refusal));
    }
    if let Some(prompt) = params.prompt.filter(|prompt| !prompt.is_empty()) {
        let mut request = PromptRequest::text(session_id.clone(), prompt);
        uniji_protocol::prompt::name_sender(&mut request.meta, parent);
        Box::pin(handle_request(ClientRequest::Prompt(request), state))
            .await
            .map_err(started_with)?;
    }
    Ok(started)
}

/// Answers once the message is accepted, without waiting for the turn it queues behind.
pub(super) async fn send_self(
    params: daemon::SendSelfRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let caller = token_session(state, &params.token)?;
    if params.message.trim().is_empty() {
        return Err(RpcError::invalid_params("the message is empty"));
    }
    if params.session_id == caller {
        return Err(RpcError::invalid_params("a session cannot message itself"));
    }
    let sender = named_sender(Some(caller), state)
        .await?
        .ok_or_else(crate::archive_tool::session_gone)?;
    let uploader = params.session_id.clone();
    let prompt = PromptRequest::text(params.session_id, framed(&sender, &params.message));
    let accepted = accept_uploaded_prompt(
        prompt,
        &uploader,
        Some(sender),
        serde_json::Map::new(),
        Revive::No,
        state,
    )
    .await?;
    // Dropping the insertion leaves a queued prompt queued (`state.rs` `QueuedReply`).
    let queued = accepted.queued;
    drop(accepted);
    encode_result(&daemon::SendSelfResponse { queued })
}
