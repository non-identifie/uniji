//! The methods an agent's session tools call with their token: naming, forking, starting and
//! messaging sessions on the agent's behalf.

use std::path::PathBuf;
use std::sync::Arc;

use serde_json::Value;

use uniji_client::merge::BackendId;
use uniji_protocol::daemon::{self};
use uniji_protocol::mode_risk::ModeRisk;
use uniji_protocol::session::{CloseSessionRequest, SessionId, SessionOrigin};
use uniji_protocol::{
    RpcError,
    prompt::{PromptRequest, PromptRequestExt as _},
    request::ClientRequest,
    session::{
        ForkSessionRequest, GenerateTitleRequest, NewSessionRequest, NewSessionResponse,
        SetSessionTitleRequest,
    },
};
use uniji_server::sender::Sender;

use super::close::close;
use super::create::make_session;
use super::dispatch::{encode_result, handle_request};
use super::history::fork;
use super::mode_gate::{allow_mode, asked_mode, recipient_mode, start_in};
use super::options::untaken;
use super::prompt::{Origin, Revive, accept_uploaded_prompt, archived, named_sender};
use super::title::{checked_title, generate_title, rename};
use crate::archive_tool::token_session;
use crate::message_hops::{framed, next_hops};
use crate::recording::Recording;
use crate::relay_callers::ToolCaller;
use crate::session_home::{self, Home, Wait, home_of, relayed_agent};
use crate::state::SharedState;

/// Who a token calls for.
pub(super) enum Caller {
    /// A session of the daemon's own.
    Core(SessionId),
    /// A session of the relayed server named.
    Relayed(SessionId, BackendId),
    /// A relayed server whose calls name no session.
    Unnamed,
}

impl Caller {
    pub(super) fn session(&self) -> Option<&SessionId> {
        match self {
            Self::Core(id) | Self::Relayed(id, _) => Some(id),
            Self::Unnamed => None,
        }
    }
}

pub(super) async fn caller(state: &SharedState, token: &str) -> Result<Caller, RpcError> {
    if let Some(server) = state
        .relays
        .callers()
        .and_then(|callers| callers.server(token))
    {
        return match server.caller {
            ToolCaller::Unnamed | ToolCaller::Optional(_) => Ok(Caller::Unnamed),
            ToolCaller::Named(key) => Err(RpcError::invalid_params(format!(
                "{} names its caller in _meta[\"{key}\"]: call as that session",
                server.id
            ))),
        };
    }
    let session_id = token_session(state, token)?;
    match home_of(state, &session_id).await? {
        Home::Own { .. } => Ok(Caller::Core(session_id)),
        Home::Relayed(backend, _) => Ok(Caller::Relayed(session_id, backend)),
        Home::Unlisted => Err(crate::archive_tool::session_gone()),
    }
}

/// Refuses a caller other than a session of the daemon's own, for a tool that reads or marks
/// what only the daemon holds about its sessions.
pub(super) async fn own_session(
    state: &SharedState,
    token: &str,
    what: &str,
) -> Result<(), RpcError> {
    match caller(state, token).await? {
        Caller::Core(_) => Ok(()),
        Caller::Relayed(..) | Caller::Unnamed => Err(RpcError::invalid_request(format!(
            "{what} is served only to the daemon's own sessions, not to one on a relayed server"
        ))),
    }
}

pub(super) fn unnamed(what: &str) -> RpcError {
    RpcError::invalid_request(format!(
        "{what} needs the calling session, and this server's calls name none"
    ))
}

/// The session a token is bound to naming itself. The agent acts for the person, who has no
/// other way to call the tool, so a title it gives is the person's and replaces any title. One
/// it asks to be generated is nobody's choice.
pub(super) async fn set_self_title(
    params: daemon::SetSelfTitleRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    match (caller(state, &params.token).await?, params.title) {
        (Caller::Core(session_id), Some(title)) => {
            rename(SetSessionTitleRequest::new(session_id, title), state).await
        }
        (Caller::Core(session_id), None) => {
            generate_title(GenerateTitleRequest::new(session_id).generated(), state).await
        }
        (Caller::Relayed(session_id, backend), title) => {
            let request = match title {
                Some(title) => ClientRequest::SetTitle(SetSessionTitleRequest::new(
                    session_id,
                    checked_title(&title)?,
                )),
                None => {
                    ClientRequest::GenerateTitle(GenerateTitleRequest::new(session_id).generated())
                }
            };
            session_home::request(state, &backend, request).await
        }
        (Caller::Unnamed, _) => Err(unnamed("rename_session")),
    }
}

pub(super) async fn fork_self(
    params: daemon::ForkSelfRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let title = params.title.as_deref().map(checked_title).transpose()?;
    let session_id = match caller(state, &params.token).await? {
        Caller::Core(session_id) => session_id,
        Caller::Relayed(session_id, backend) => {
            return fork_relayed(state, &backend, session_id, title).await;
        }
        Caller::Unnamed => return Err(unnamed("fork_session")),
    };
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

/// A relayed server forks the whole session: where the calling turn began is the server's.
async fn fork_relayed(
    state: &SharedState,
    backend: &BackendId,
    session_id: SessionId,
    title: Option<String>,
) -> Result<Value, RpcError> {
    let forked = session_home::request(
        state,
        backend,
        ClientRequest::Fork(ForkSessionRequest::new(session_id)),
    )
    .await?;
    if let Some(title) = title
        && let Some(fork) = forked.get("sessionId").and_then(Value::as_str)
    {
        let request = SetSessionTitleRequest::new(fork.to_string(), title);
        session_home::request(state, backend, ClientRequest::SetTitle(request)).await?;
    }
    Ok(forked)
}

/// Refuses a caller the daemon holds no card for a mode that asks less than the server's default.
pub(super) fn asks_no_less(
    asked: Option<(ModeRisk, String)>,
    what: impl FnOnce(&str) -> String,
) -> Result<(), RpcError> {
    match asked {
        Some((risk, mode)) if risk > ModeRisk::Asks => Err(RpcError::invalid_request(format!(
            "{}: only the daemon's own sessions may ask for a mode that asks less",
            what(&mode)
        ))),
        _ => Ok(()),
    }
}

/// Refuses a finish notice the daemon could not send: it sees the end of its own sessions' turns
/// alone, and prompts only its own.
fn can_notify(
    state: &SharedState,
    caller: &Caller,
    params: &daemon::StartSelfRequest,
) -> Result<(), RpcError> {
    let refusal = if params.prompt.as_deref().unwrap_or_default().is_empty() {
        "a finish notice needs a prompt, whose turn it waits for"
    } else if !matches!(caller, Caller::Core(_)) {
        "a finish notice is sent only to the daemon's own sessions, not to one on a relayed server"
    } else if relayed_agent(state, params.adapter.as_deref()).is_some() {
        "a finish notice is sent only for an agent of the daemon's own, not one on a relayed server"
    } else {
        return Ok(());
    };
    Err(RpcError::invalid_params(refusal))
}

/// The agent a start naming none runs on: the caller's, or `None`, the daemon's default, for a
/// caller that is no session of the daemon's own.
pub(super) async fn caller_agent(
    state: &SharedState,
    caller: &Caller,
) -> Result<Option<String>, RpcError> {
    let Caller::Core(session_id) = caller else {
        return Ok(None);
    };
    let sessions = state.sessions.lock().await;
    let entry = sessions
        .get(session_id)
        .ok_or_else(crate::archive_tool::session_gone)?;
    Ok(Some(entry.adapter.clone()))
}

/// Where a start runs, or the repository its worktree is cut from: `given`, else the caller's.
async fn start_cwd(
    state: &SharedState,
    given: Option<String>,
    caller: &Caller,
) -> Result<Option<PathBuf>, RpcError> {
    Ok(match (given, caller) {
        (Some(cwd), _) => Some(PathBuf::from(cwd)),
        (None, Caller::Core(parent)) => state
            .sessions
            .lock()
            .await
            .get(parent)
            .ok_or_else(crate::archive_tool::session_gone)?
            .cwd
            .clone(),
        (None, Caller::Relayed(parent, _)) => {
            session_home::row(state, parent)
                .await?
                .ok_or_else(crate::archive_tool::session_gone)?
                .cwd
        }
        (None, Caller::Unnamed) => {
            return Err(RpcError::invalid_params(
                "cwd is required: this server's calls name no session to start beside",
            ));
        }
    })
}

/// Runs under the daemon's configuration for the adapter, never the caller's.
pub(super) async fn start_self(
    params: daemon::StartSelfRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let caller = caller(state, &params.token).await?;
    let title = params.title.as_deref().map(checked_title).transpose()?;
    let given_title = title.clone();
    let asked = asked_mode(&params.config_options);
    let notify = params.notify_on_finish == Some(true);
    if notify {
        can_notify(state, &caller, &params)?;
    }
    let relayed = relayed_agent(state, params.adapter.as_deref());
    if let (Some((server, _)), Some(agent)) = (&relayed, &params.adapter)
        && let Some(refusal) = crate::shim::relayed_refusal(state, agent, &server.0)
    {
        return Err(refusal);
    }
    match &caller {
        Caller::Core(parent) => allow_mode(state, parent, asked, start_in).await?,
        Caller::Relayed(..) | Caller::Unnamed => asks_no_less(asked, start_in)?,
    }
    let cwd = start_cwd(state, params.cwd, &caller).await?;
    let adapter = match &relayed {
        Some((_, agent)) => Some(agent.clone()),
        None if params.adapter.is_some() => params.adapter,
        None => caller_agent(state, &caller).await?,
    };
    let mut request = daemon::titled(
        daemon::scripted(
            NewSessionRequest {
                cwd,
                config_options: params.config_options.clone(),
                ..NewSessionRequest::default()
            }
            .with_adapter(adapter),
        ),
        title,
    );
    if params.worktree == Some(true) {
        request = request.with_worktree(uniji_protocol::session::NewWorktree {});
    }
    if params.unattended == Some(true) {
        request = request.with_unattended(true);
    }
    let parent = caller.session().cloned();
    // A relayed server cuts its own worktree, and says nothing of what from.
    let cut_from = if params.worktree == Some(true) && relayed.is_none() {
        crate::worktree_source::read(&super::create::cwd_or_own(request.cwd.clone())?).await
    } else {
        None
    };
    let mut started = if let Some((backend, _)) = &relayed {
        session_home::request(state, backend, ClientRequest::NewSession(request)).await?
    } else {
        let uniji = request.uniji();
        Box::pin(make_session(
            request,
            uniji,
            parent.clone().map(SessionOrigin::started),
            Arc::clone(state),
        ))
        .await?
    };
    let created = serde_json::from_value::<NewSessionResponse>(started.clone())
        .map_err(|error| RpcError::internal_error(error.to_string()))?;
    let session_id = created.session_id.to_string();
    let started_with = |error: RpcError| error.with_member("sessionId", &session_id);
    if let Some(refusal) = untaken(&created.config_options, &params.config_options) {
        return Err(started_with(refusal));
    }
    if let Some(prompt) = params.prompt.filter(|prompt| !prompt.is_empty()) {
        let backend = relayed.map(|(backend, _)| backend);
        if let Some(parent) = parent.as_ref().filter(|_| notify) {
            // Before the prompt, whose turn can end before its answer is read here.
            crate::finish_notice::arm(state, &session_id, parent, given_title).await;
        }
        let prompted = prompt_started(state, backend, session_id.clone(), parent, prompt).await;
        if notify && prompted.is_err() {
            crate::finish_notice::disarm(state, &session_id).await;
        }
        prompted.map_err(started_with)?;
    }
    if let (Value::Object(members), Some(cut_from)) = (&mut started, cut_from) {
        members.insert("worktreeSource".to_string(), encode_result(&cut_from)?);
    }
    Ok(started)
}

/// Closes a session of the daemon's own or of a relayed server.
pub(super) async fn close_self(
    params: daemon::CloseSelfRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let caller = caller(state, &params.token).await?;
    let Some(caller) = caller.session() else {
        return Err(unnamed("close_session"));
    };
    let request = CloseSessionRequest::new(params.session_id);
    let home = home_of(state, &request.session_id.to_string()).await?;
    if let Home::Relayed(backend, _) = home {
        return session_home::request(state, &backend, ClientRequest::Close(request)).await;
    }
    crate::finish_notice::disarm_for(state, &request.session_id.0, caller).await;
    close(request, state).await
}

/// A relayed server does not list the parent, so its prompt names the parent in the text.
async fn prompt_started(
    state: &Arc<SharedState>,
    backend: Option<BackendId>,
    session_id: SessionId,
    parent: Option<SessionId>,
    prompt: String,
) -> Result<(), RpcError> {
    if let Some(backend) = backend {
        let request = |text| ClientRequest::Prompt(PromptRequest::text(session_id.clone(), text));
        if let Some(sender) = named_sender(parent, state).await? {
            let framed = request(framed(&sender, &prompt));
            let sending = session_home::request(state, &backend, framed);
            counted(state, &session_id, &sender, false, sending).await?;
        } else {
            session_home::request(state, &backend, request(prompt)).await?;
        }
        return Ok(());
    }
    let mut request = PromptRequest::text(session_id, prompt);
    if let Some(parent) = parent {
        uniji_protocol::prompt::name_sender(&mut request.meta, parent);
    }
    Box::pin(handle_request(ClientRequest::Prompt(request), state)).await?;
    Ok(())
}

/// Runs `sending`, a message from `sender` to the relayed `session`, counted against the message
/// budget here since the relayed server keeps no count. It keeps an armed `session`, disarmed
/// before the message is written so that none reaches a session already archived.
async fn counted<T>(
    state: &SharedState,
    session: &SessionId,
    sender: &Sender,
    waits: bool,
    sending: impl Future<Output = Result<T, RpcError>>,
) -> Result<T, RpcError> {
    let hops = next_hops(state, Some(sender)).await?;
    state.relays.arms().disarm(session);
    let counts = state.relays.hops();
    let counted = counts.count(session, hops, waits);
    let sent = sending.await;
    if sent.is_err() {
        counts.undo(counted);
    }
    sent
}

/// Answers once the message is accepted, without waiting for the turn it queues behind. A
/// relayed server answers only when a turn takes the prompt, so a busy or slow one reads queued.
pub(super) async fn send_self(
    params: daemon::SendSelfRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let caller = caller(state, &params.token).await?;
    let Some(caller_id) = caller.session().cloned() else {
        return Err(unnamed("send_message"));
    };
    if params.message.trim().is_empty() {
        return Err(RpcError::invalid_params("the message is empty"));
    }
    if params.session_id == caller_id {
        return Err(RpcError::invalid_params("a session cannot message itself"));
    }
    let home = home_of(state, &params.session_id).await?;
    if home.is_archived() {
        return Err(archived(&params.session_id));
    }
    let mode = recipient_mode(state, &params.session_id, &home).await?;
    let what = |mode: &str| format!("Message a session in {mode} mode");
    if let Caller::Relayed(..) = caller {
        asks_no_less(mode, what)?;
    } else {
        allow_mode(state, &caller_id, mode, what).await?;
    }
    let sender = named_sender(Some(caller_id), state)
        .await?
        .ok_or_else(crate::archive_tool::session_gone)?;
    // Two servers can list one id, so the message goes to the server whose mode was allowed.
    if let Home::Relayed(backend, _) = home {
        let session_id = params.session_id;
        let row = session_home::row_on(state, &backend, &session_id);
        if row.as_ref().is_some_and(session_home::is_archived) {
            return Err(archived(&session_id));
        }
        let busy = row.is_some_and(|row| row.status().has_turn());
        let wait = if busy { Wait::Written } else { Wait::Answered };
        let prompt = PromptRequest::text(session_id.clone(), framed(&sender, &params.message));
        let sending = session_home::prompt(state, &backend, prompt, wait);
        let answered = counted(state, &session_id, &sender, busy, sending).await?;
        return encode_result(&daemon::SendSelfResponse {
            queued: answered.is_none(),
        });
    }
    let uploader = params.session_id.clone();
    let handed = framed(&sender, &params.message);
    let prompt = PromptRequest::text(params.session_id, handed.clone());
    let accepted = accept_uploaded_prompt(
        prompt,
        &uploader,
        Some(sender),
        Recording::default().reworded(handed, params.message),
        Revive::No,
        Origin::Caller,
        state,
    )
    .await?;
    // Dropping the insertion leaves a queued prompt queued (`state.rs` `QueuedReply`).
    let queued = accepted.queued;
    drop(accepted);
    encode_result(&daemon::SendSelfResponse { queued })
}
