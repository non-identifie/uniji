//! Which handler answers each verb, and how an answer is encoded.

use std::sync::Arc;

use serde_json::Value;

use uniji_protocol::daemon::{self, DaemonRequest};
use uniji_protocol::{
    RpcError, method,
    push::PushRegisterResponse,
    request::ClientRequest,
    session::{CloseSessionRequest, ListSessionsRequest},
};

use super::agent_tools::{fork_self, send_self, set_self_title, start_self};
use super::answers::{respond_elicitation, respond_permission};
use super::bind::resume;
use super::cancel::{cancel_terminal, cancel_tool_call};
use super::close::{archive, close, unarchive};
use super::history::{fork, rewind};
use super::list::{list_directory, list_sessions};
use super::mark::set_mark;
use super::open::{open_session, page_session};
use super::options::{session_options, set_config_option};
use super::prompt::served_prompt;
use super::title::rename;
use crate::archive_tool::token_session;
use crate::state::SharedState;
use uniji_server::snapshot::SnapshotHold;

/// Serves one verb. Public because the daemon's adapter tests drive the client
/// surface through it rather than through a socket — the routing, session and
/// session-list behaviour under test is the same either way.
///
/// # Errors
///
/// The verb's refusal, as the error the client is answered with.
pub async fn handle_request(
    request: ClientRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    match request {
        // Both are `uniji_server::serve`'s, which answers them before a verb reaches here.
        ClientRequest::Initialize(_) => Err(RpcError::already_initialized()),
        ClientRequest::Subscribe(_) => Err(RpcError::internal_error(
            "a topic is named by the connection, not the session list",
        )),
        ClientRequest::ListSessions(params) => list_sessions(params, state).await,
        ClientRequest::ListAccounts if state.usage.advertised() => {
            encode_result(&state.usage.list(&SnapshotHold::none()))
        }
        ClientRequest::ListAccounts => Err(RpcError::method_not_found(method::LIST_ACCOUNTS)),
        ClientRequest::AuthStatus(params) => {
            encode_result(&crate::agent_auth::status(state, params).await?)
        }
        ClientRequest::AuthLogin(_) => Err(RpcError::internal_error(
            "a login asks the connection that called it",
        )),
        ClientRequest::AuthLogout(params) => {
            encode_result(&crate::agent_auth::log_out(state, params).await?)
        }
        ClientRequest::NewSession(params) => {
            uniji_server::starting_values::check(&params.config_options)?;
            crate::new_session::new_session(params, state).await
        }
        ClientRequest::OpenSession(params) => {
            open_session(params, state, &SnapshotHold::none()).await
        }
        ClientRequest::Page(params) => page_session(params, state, &SnapshotHold::none()).await,
        ClientRequest::Prompt(params) => {
            served_prompt(params, uniji_server::backend::Withdrawal::never(), state).await
        }
        ClientRequest::SessionOptions(params) => session_options(params, state).await,
        ClientRequest::UploadFile(params) if state.fixtures.serves_upload() => {
            crate::media::upload(params, state).await
        }
        ClientRequest::UploadFile(_) => Err(RpcError::method_not_found(method::FILE_UPLOAD)),
        ClientRequest::FetchFile(params) => crate::media::fetch(params, state).await,
        ClientRequest::CancelToolCall(params) => cancel_tool_call(params, state).await,
        ClientRequest::CancelTerminal(params) => cancel_terminal(params, state).await,
        ClientRequest::Rewind(params) => rewind(params, state).await,
        ClientRequest::RewindSession(params) => {
            rewind(uniji_server::rewind::at_cursor(&params)?, state).await
        }
        ClientRequest::Fork(params) => {
            let params = uniji_server::fork::at_cursor(params)?;
            uniji_server::starting_values::check(&params.config_options)?;
            fork(params, None, state).await
        }
        ClientRequest::Close(params) => close(params, state).await,
        ClientRequest::Resume(params) => {
            uniji_server::starting_values::check(&params.config_options)?;
            resume(params, state).await
        }
        ClientRequest::Delete(params) => super::delete::delete(params, state).await,
        ClientRequest::Archive(params) => archive(params, state).await,
        ClientRequest::Unarchive(params) => unarchive(params, state).await,
        ClientRequest::MarkRead(params) => crate::unread::mark_read(params, state).await,
        ClientRequest::SetMark(params) => set_mark(params, state).await,
        ClientRequest::PushRegister(params) => {
            let events = state.push.register(params, None).await?;
            encode_result(&PushRegisterResponse { events })
        }
        ClientRequest::SetTitle(params) => rename(params, state).await,
        ClientRequest::SetConfigOption(params) => set_config_option(params, state).await,
        ClientRequest::ListDirectory(params) => list_directory(params, state).await,
        ClientRequest::ListAgents => encode_result(&uniji_protocol::session::AgentList {
            agents: state.adapter_specs(),
        }),
        // The only way an answer reaches the wire: no branch of the daemon selects an option.
        ClientRequest::RespondPermission(params) => respond_permission(params, state).await,
        ClientRequest::RespondElicitation(params) => respond_elicitation(params, state).await,
    }
}

/// Serves one method only the daemon serves. Public for the same reason as
/// [`handle_request`].
///
/// # Errors
///
/// The method's refusal, as the error the caller is answered with.
pub async fn handle_daemon_request(
    request: DaemonRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    match request {
        DaemonRequest::ArchiveSelf(params) => crate::archive_tool::arm(params, state).await,
        DaemonRequest::NeedsUser(params) => crate::needs_user_tool::declare(params, state).await,
        DaemonRequest::SetSelfTitle(params) => set_self_title(params, state).await,
        DaemonRequest::ForkSelf(params) => fork_self(params, state).await,
        DaemonRequest::StartSelf(params) => start_self(params, state).await,
        DaemonRequest::ListSelf(params) => {
            let caller = token_session(state, &params.token)?;
            let request = if params.archived == Some(true) {
                ListSessionsRequest::default()
                    .archived(uniji_protocol::session::SessionArchiveFilter::Include)
            } else {
                ListSessionsRequest::default()
            };
            let mut listed = list_sessions(request, state).await?;
            if let Value::Object(members) = &mut listed {
                members.insert("caller".to_string(), Value::String(caller));
            }
            Ok(listed)
        }
        DaemonRequest::CloseSelf(params) => {
            token_session(state, &params.token)?;
            close(CloseSessionRequest::new(params.session_id), state).await
        }
        DaemonRequest::SendSelf(params) => send_self(params, state).await,
        DaemonRequest::AttachSelf(params) => crate::attach_tool::attach(params, state).await,
        // Answered here, but never *signalled* here: the connection loop stops the daemon once
        // this reply has reached the socket ([`AfterReply::Shutdown`]), so the answer is written.
        DaemonRequest::Shutdown => encode_result(&daemon::ShutdownResponse {}),
        DaemonRequest::ReloadAgents => encode_result(&crate::agent_reload::reload(state).await?),
    }
}

pub(crate) fn encode_result<T: serde::Serialize>(result: &T) -> Result<Value, RpcError> {
    serde_json::to_value(result).map_err(|err| RpcError::internal_error(err.to_string()))
}
