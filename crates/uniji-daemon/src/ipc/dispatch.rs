//! How the seam reaches the verb table, which handler answers a daemon-only method, and how
//! an answer is encoded.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;

use uniji_protocol::daemon::{self, DaemonRequest};
use uniji_protocol::{RpcError, request::ClientRequest, session::ListSessionsRequest};

use super::agent_tools::{
    Caller, caller, caller_agent, close_self, fork_self, own_session, send_self, set_self_title,
    start_self, unnamed,
};
use super::list::list_sessions;
use crate::backend::{DaemonBackend, DaemonClient};
use crate::session_home;
use crate::state::SharedState;

/// Serves one verb through the connection's table ([`uniji_server::serve::dispatch`]), as a
/// client with no device and no connection: the extension seam's way in, and the daemon's
/// adapter tests' too, so either gets exactly what a connection would.
///
/// # Errors
///
/// The verb's refusal, as the error the client is answered with. `initialize`, `subscribe`
/// and an agent login belong to a connection, and a push registration to a device, so the
/// seam refuses each.
pub fn handle_request(
    request: ClientRequest,
    state: &Arc<SharedState>,
) -> Pin<Box<dyn Future<Output = Result<Value, RpcError>> + Send + '_>> {
    // A named type rather than an `async fn`'s: a verb's handler can call back into the seam,
    // and that cycle cannot close through an opaque future.
    Box::pin(async move {
        if let Some(refusal) = refused_to_the_seam(&request) {
            return Err(refusal);
        }
        let name = request.method();
        let params = request
            .params()
            .map_err(|err| RpcError::internal_error(err.to_string()))?;
        let backend = DaemonBackend::new(Arc::clone(state));
        let client = DaemonClient::seam();
        Box::pin(uniji_server::serve::dispatch(
            &backend, &client, name, params,
        ))
        .await
    })
}

fn refused_to_the_seam(request: &ClientRequest) -> Option<RpcError> {
    match request {
        ClientRequest::Initialize(_) => Some(RpcError::already_initialized()),
        ClientRequest::Subscribe(_) => Some(RpcError::internal_error(
            "a topic is named by the connection, not the session list",
        )),
        ClientRequest::AuthLogin(_) => Some(RpcError::internal_error(
            "a login asks the connection that called it",
        )),
        ClientRequest::PushRegister(_) => Some(RpcError::internal_error(
            "a push registration comes from a client's connection",
        )),
        _ => None,
    }
}

/// Serves one method only the daemon serves. Public because the daemon's tests drive
/// these methods through it rather than through a socket.
///
/// # Errors
///
/// The method's refusal, as the error the caller is answered with.
pub async fn handle_daemon_request(
    request: DaemonRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    match request {
        DaemonRequest::ArchiveSelf(params) => match caller(state, &params.token).await? {
            Caller::Core(_) => crate::archive_tool::arm(params, state).await,
            Caller::Relayed(session, backend) => {
                crate::relayed_archive::arm(params, session, backend, state).await
            }
            Caller::Unnamed => Err(unnamed("archive_session")),
        },
        DaemonRequest::NeedsUser(params) => match caller(state, &params.token).await? {
            Caller::Core(_) => crate::needs_user_tool::declare(params, state).await,
            Caller::Relayed(session, backend) => {
                crate::relayed_attention::declare(params, session, backend, state).await
            }
            Caller::Unnamed => Err(unnamed("request_attention")),
        },
        DaemonRequest::SetSelfTitle(params) => set_self_title(params, state).await,
        DaemonRequest::ForkSelf(params) => fork_self(params, state).await,
        DaemonRequest::StartSelf(params) => start_self(params, state).await,
        DaemonRequest::ListSelf(params) => {
            let caller = caller(state, &params.token).await?;
            let with_archived = params.archived == Some(true);
            let request = if with_archived {
                ListSessionsRequest::default()
                    .archived(uniji_protocol::session::SessionArchiveFilter::Include)
            } else {
                ListSessionsRequest::default()
            };
            let mut listed = list_sessions(request, state).await?;
            with_relayed_rows(&mut listed, with_archived, state);
            let agent = caller_agent(state, &caller).await?;
            if let Value::Object(members) = &mut listed
                && let Caller::Core(caller) | Caller::Relayed(caller, _) = caller
            {
                members.insert("caller".to_string(), Value::String(caller));
                if let Some(agent) = agent {
                    members.insert("callerAgent".to_string(), Value::String(agent));
                }
            }
            Ok(listed)
        }
        DaemonRequest::CloseSelf(params) => close_self(params, state).await,
        DaemonRequest::SendSelf(params) => send_self(params, state).await,
        DaemonRequest::ConfigureSelf(params) => {
            super::configure::configure_self(params, state).await
        }
        DaemonRequest::AttachSelf(params) => {
            own_session(state, &params.token, "attach_file").await?;
            crate::attach_tool::attach(params, state).await
        }
        DaemonRequest::AskMode(params) => {
            own_session(state, &params.token, "a mode ask").await?;
            super::mode_gate::ask_mode(params, state).await
        }
        // Answered here, but never *signalled* here: the connection loop stops the daemon once
        // this reply has reached the socket ([`AfterReply::Shutdown`]), so the answer is written.
        DaemonRequest::Shutdown => encode_result(&daemon::ShutdownResponse {}),
        DaemonRequest::ReloadAgents => encode_result(&crate::agent_reload::reload(state).await?),
        DaemonRequest::DiscoverServers => encode_result(&crate::discover::discover(state).await?),
        DaemonRequest::RunHooks(params) => {
            let input = uniji_config::HookInput::read(params.input)
                .map_err(|error| RpcError::invalid_params(error.to_string()))?;
            let within = params.timeout.map(Duration::from_secs);
            let caller = crate::hooks::Caller {
                cwd: params.cwd.as_deref(),
                until: within.and_then(|within| tokio::time::Instant::now().checked_add(within)),
            };
            let adapter = params.adapter.as_deref();
            encode_result(&state.hooks.requested(state, input, adapter, caller).await)
        }
    }
}

/// Adds each live relayed server's rows to a `session/list` answer, after the core's.
fn with_relayed_rows(listed: &mut Value, with_archived: bool, state: &SharedState) {
    let Some(Value::Array(rows)) = listed.get_mut("sessions") else {
        return;
    };
    for row in session_home::listed(state) {
        if session_home::is_archived(&row) && !with_archived {
            continue;
        }
        let held = rows
            .iter()
            .any(|held| held.get("sessionId").and_then(Value::as_str) == Some(row.id.as_str()));
        if !held && let Ok(row) = serde_json::to_value(row) {
            rows.push(row);
        }
    }
}

pub(crate) fn encode_result<T: serde::Serialize>(result: &T) -> Result<Value, RpcError> {
    serde_json::to_value(result).map_err(|err| RpcError::internal_error(err.to_string()))
}
