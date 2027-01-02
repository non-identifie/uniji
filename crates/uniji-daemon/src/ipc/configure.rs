//! `_sh.uniji/self/configure`: a session's tools changing a session's options.

use std::sync::Arc;

use serde_json::Value;
use uniji_protocol::RpcError;
use uniji_protocol::daemon::{ConfigureSelfRequest, ConfigureSelfResponse};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::SessionId;
use uniji_protocol::session_options::{
    InitialSessionConfigOption, SessionConfigOption, SetSessionConfigOptionRequest,
    SetSessionConfigOptionResponse,
};
use uniji_server::option_changes::{Change, asked, check};

use super::agent_tools::{Caller, asks_no_less, caller, unnamed};
use super::dispatch::encode_result;
use super::mode_gate::{allow_mode, mode_set};
use super::options::{bind, set_config_option};
use super::prompt::Revive;
use crate::session_home::{self, Home, home_of};
use crate::state::SharedState;

pub(super) async fn configure_self(
    params: ConfigureSelfRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let caller = caller(state, &params.token).await?;
    let own = caller.session();
    let Some(session_id) = params.session_id.or_else(|| own.cloned()) else {
        return Err(unnamed("configure_session with no id"));
    };
    let mut changes = asked(&params.changes);
    if changes.is_empty() {
        return Err(RpcError::invalid_params("name an option to change"));
    }
    let mut gate = Gate {
        state,
        caller: &caller,
        whose: if own == Some(&session_id) {
            "this"
        } else {
            "another"
        },
        allowed: Vec::new(),
    };

    let home = home_of(state, &session_id).await?;
    let mut options = held(state, &session_id, &home).await?;
    if matches!(home, Home::Own { .. }) && !is_bound(state, &session_id).await {
        // The agent can offer other choices than the ones kept from its last run.
        gate.pass(&changes, &options).await?;
        bind(&session_id, Revive::Yes, state).await?;
        options = held(state, &session_id, &home).await?;
    }
    check(&mut changes, &options).map_err(RpcError::invalid_params)?;
    // Every mode is allowed before the first change, so a refusal changes nothing.
    gate.pass(&changes, &options).await?;

    let mut done: Vec<&str> = Vec::new();
    for change in &changes {
        let answer = async {
            let set = change.settle(&options).map_err(RpcError::invalid_params)?;
            // A new model can give the name asked for to another mode than the one allowed.
            gate.pass(std::slice::from_ref(change), &options).await?;
            set_on(state, &session_id, &home, set)
                .await
                .map_err(|error| naming(change, error))
        };
        options = answer.await.map_err(|error| after(&done, error))?;
        done.push(change.name());
    }
    encode_result(&ConfigureSelfResponse {
        config_options: options,
    })
}

/// Holds each mode asked for that asks less than the caller's until the person allows it.
struct Gate<'a> {
    state: &'a Arc<SharedState>,
    caller: &'a Caller,
    whose: &'static str,
    /// What was let through, so that only the mode a card named passes on it.
    allowed: Vec<InitialSessionConfigOption>,
}

impl Gate<'_> {
    async fn pass(
        &mut self,
        changes: &[Change],
        options: &[SessionConfigOption],
    ) -> Result<(), RpcError> {
        for change in changes {
            let set = change
                .settle(options)
                .unwrap_or_else(|_| change.as_asked(options));
            if change.is_effort() || self.allowed.contains(&set) {
                continue;
            }
            let whose = self.whose;
            let what = |mode: &str| format!("Put {whose} session in {mode} mode");
            let mode = mode_set(options, &set);
            match self.caller {
                Caller::Core(own) => allow_mode(self.state, own, mode, what).await?,
                // The daemon has no card of theirs to ask on.
                Caller::Relayed(..) | Caller::Unnamed => asks_no_less(mode, what)?,
            }
            self.allowed.push(set);
        }
        Ok(())
    }
}

async fn is_bound(state: &SharedState, session_id: &SessionId) -> bool {
    let sessions = state.sessions.lock().await;
    sessions
        .get(session_id)
        .is_some_and(|entry| entry.config_handle.is_some())
}

async fn held(
    state: &SharedState,
    session_id: &SessionId,
    home: &Home,
) -> Result<Vec<SessionConfigOption>, RpcError> {
    match home {
        Home::Own { .. } => state
            .sessions
            .lock()
            .await
            .get(session_id)
            .map(|entry| entry.config.presented())
            .ok_or_else(|| RpcError::unknown_session(session_id)),
        Home::Relayed(server, _) => session_home::config_options(state, server, session_id).await,
        Home::Unlisted => Err(RpcError::unknown_session(session_id)),
    }
}

/// Two servers can list one id, so the set goes to the server whose options were read.
async fn set_on(
    state: &Arc<SharedState>,
    session_id: &SessionId,
    home: &Home,
    set: InitialSessionConfigOption,
) -> Result<Vec<SessionConfigOption>, RpcError> {
    let request = SetSessionConfigOptionRequest::new(session_id.clone(), set.config_id, set.value);
    let answer = match home {
        Home::Relayed(server, _) => {
            session_home::request(state, server, ClientRequest::SetConfigOption(request)).await?
        }
        Home::Own { .. } | Home::Unlisted => Box::pin(set_config_option(request, state)).await?,
    };
    serde_json::from_value::<SetSessionConfigOptionResponse>(answer)
        .map(|answer| answer.config_options)
        .map_err(|error| RpcError::internal_error(error.to_string()))
}

fn naming(change: &Change, mut error: RpcError) -> RpcError {
    error.message = format!("{}: {}", change.name(), error.message);
    error
}

/// `error`, saying which changes were made before it.
fn after(done: &[&str], mut error: RpcError) -> RpcError {
    if !done.is_empty() {
        error.message = format!("{} (already changed: {})", error.message, done.join(", "));
    }
    error
}
