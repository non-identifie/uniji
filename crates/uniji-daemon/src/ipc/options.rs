//! A session's configuration options: previewed before it exists, set once it does.

use std::path::PathBuf;
use std::sync::Arc;

use serde_json::Value;

use uniji_protocol::{
    RpcError,
    session::SessionId,
    session_options::{
        InitialSessionConfigOption, SessionOptionsMeta, SessionOptionsRequest,
        SessionOptionsResponse, SetSessionConfigOptionRequest, SetSessionConfigOptionResponse,
    },
};

use super::bind::bind_session;
use super::close::reopen_unless;
use super::create::validated_cwd;
use super::dispatch::encode_result;
use super::prompt::Revive;
use crate::adapter::{adapter_sender, ask};
use crate::config;
use crate::preview::PreviewKey;
use crate::session_file::record_config;
use crate::session_view::{publish_session_changed, settings_of};
use crate::state::{DaemonCommand, SharedState};
use crate::unanswered::no_agent_answered;

/// What `cwd` would start a session with, from an adapter that advertises
/// `session/options`; `None` from one that does not.
async fn adapter_session_options(
    cmd_tx: &tokio::sync::mpsc::UnboundedSender<DaemonCommand>,
    cwd: Option<PathBuf>,
    roots: Vec<PathBuf>,
) -> Option<Vec<uniji_protocol::session_options::SessionConfigOption>> {
    let cwd = match cwd {
        Some(cwd) => cwd,
        None => std::env::current_dir().ok()?,
    };
    let (reply, answer) = tokio::sync::oneshot::channel();
    cmd_tx
        .send(DaemonCommand::SessionOptions { cwd, roots, reply })
        .ok()?;
    answer.await.ok().flatten()
}

/// Options before a session exists: asked of an adapter that advertises
/// `session/options`, else answered from what the last matching session declared.
pub(crate) async fn session_options(
    params: SessionOptionsRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    if let Some(session_id) = &params.session_id {
        return current_options(session_id, &params.additional_directories, state).await;
    }
    let SessionOptionsMeta {
        adapter,
        config_options: starting,
    } = params.uniji();
    let cwd = validated_cwd(params.cwd).await?;
    let cmd_tx = adapter_sender(state, adapter.as_deref())
        .await
        .map_err(|err| err.named_refusal())?;
    let available_commands = adapter
        .as_deref()
        .map(str::to_string)
        .or_else(|| state.adapters.default_name())
        .zip(state.command_record.lock().ok())
        .map(|(adapter, record)| record.answer(&adapter, cwd.as_deref()))
        .unwrap_or_default();
    if !params.additional_directories.is_empty() {
        let (_, offered, _) = ask(&cmd_tx, "adapter", |reply| DaemonCommand::BindOffer {
            acp_session_id: None,
            reply,
        })
        .await?;
        uniji_protocol::session::check_additional_directories(
            &params.additional_directories,
            offered,
        )?;
    }
    let rooted = !params.additional_directories.is_empty();
    if let Some(declared) =
        adapter_session_options(&cmd_tx, cwd.clone(), params.additional_directories).await
    {
        let mut config_options = uniji_server::model_config::present(&declared);
        crate::preview::start_at_each(&mut config_options, &starting);
        return encode_result(
            &SessionOptionsResponse::new()
                .config_options(config_options)
                .available_commands(available_commands),
        );
    }
    let key = PreviewKey::new(adapter.as_deref(), cwd.as_deref(), &starting);
    // A preview is recorded for a rootless session only, so it answers no roots.
    let config_options = state
        .config_previews
        .lock()
        .ok()
        .filter(|_| !rooted)
        .map(|previews| previews.answer(&key))
        .unwrap_or_default();
    encode_result(
        &SessionOptionsResponse::new()
            .config_options(config_options)
            .available_commands(available_commands),
    )
}

/// A session's own options, read with its own roots: naming others asks for
/// options no bound or rebound agent answers.
async fn current_options(
    session_id: &SessionId,
    roots: &[PathBuf],
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    if let Some(config_options) = crate::subagent_sessions::options_of(state, session_id) {
        if !roots.is_empty() {
            return Err(foreign_roots());
        }
        return encode_result(&SessionOptionsResponse::new().config_options(config_options));
    }
    let sessions = state.sessions.lock().await;
    let Some(entry) = sessions.get(session_id) else {
        return Err(RpcError::unknown_session(session_id));
    };
    if !roots.is_empty() && entry.client_setup.additional_directories != roots {
        return Err(foreign_roots());
    }
    encode_result(
        &SessionOptionsResponse::new()
            .config_options(entry.config.presented())
            .available_commands(entry.available_commands.clone()),
    )
}

fn foreign_roots() -> RpcError {
    RpcError::invalid_params(
        "a session's options are read with its own additionalDirectories; omit sessionId to preview others",
    )
}

/// The first starting value the session does not hold, as a refusal.
pub(super) fn untaken(
    options: &[uniji_protocol::session_options::SessionConfigOption],
    starting: &[InitialSessionConfigOption],
) -> Option<RpcError> {
    use uniji_protocol::session_options::{
        SessionConfigKind, SessionConfigOption, SessionConfigOptionValue,
    };
    let holds = |option: &SessionConfigOption, value: &SessionConfigOptionValue| {
        if let SessionConfigKind::Select(select) = &option.kind {
            return matches!(value, SessionConfigOptionValue::Id { value }
                if select.current_value == *value);
        }
        let mut probe = option.clone();
        crate::preview::start_at(&mut probe, value);
        probe == *option
    };
    starting
        .iter()
        .find(|starting| {
            !options.iter().any(|option| {
                option.config_id == starting.config_id && holds(option, &starting.value)
            })
        })
        .map(|starting| {
            RpcError::invalid_params(format!(
                "the agent did not take the starting value of {}",
                starting.config_id
            ))
        })
}

/// A refused value leaves its option where the agent put it, and the session is
/// still created.
pub(crate) async fn take_starting_values(
    session_id: &SessionId,
    values: &[InitialSessionConfigOption],
    state: &Arc<SharedState>,
) {
    for starting in values {
        let set = SetSessionConfigOptionRequest::new(
            session_id.clone(),
            starting.config_id.clone(),
            starting.value.clone(),
        );
        if let Err(error) = set_option(set, Revive::No, state).await {
            tracing::info!(%session_id, ?error, "a starting value was not taken");
        }
    }
}

/// Changes one of the agent's own settings, and tells everyone watching.
///
/// The session-list lock is taken **twice, and deliberately not held across the
/// ACP call**. Talking to the agent is a round trip over a pipe to another
/// process: held across it, this lock would block every other client's
/// `list_sessions` on an agent that is thinking, and one wedged adapter would
/// freeze the whole daemon rather than one session. The first hold reads how to
/// speak to this agent; the second folds in what it answered.
///
/// Nothing here gates on turn state. ACP says an option is settable "whether
/// the Agent is idle or actively generating a response", so a daemon that
/// deferred it until a turn ended would silently not apply it to the turn the
/// person was watching when they asked for it.
pub(crate) async fn set_config_option(
    params: SetSessionConfigOptionRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    set_option(params, Revive::Yes, state).await
}

async fn set_option(
    params: SetSessionConfigOptionRequest,
    revive: Revive,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let session_id = params.session_id.0.to_string();
    let config_id = &*params.config_id.0;
    bind(&session_id, revive, state).await?;

    // Read after the bind, which may have replaced the declared set.
    let (handle, is_legacy_mode, value) = {
        let sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get(&session_id) else {
            return Err(RpcError::unknown_session(&session_id));
        };
        let Some(handle) = entry.config_handle.clone() else {
            return Err(RpcError::unreachable(format!(
                "session {session_id} has no agent bound to configure"
            )));
        };
        (
            handle,
            entry.config.is_legacy_mode(config_id),
            entry.config.upstream_value(config_id, &params.value),
        )
    };

    let (options, row_moved) = if is_legacy_mode {
        // The older mechanism answers with nothing, so the resulting set is
        // the daemon's own record with the new current value folded into it.
        let Some(mode_id) = config::mode_id(&params.value) else {
            return Err(RpcError::invalid_params(
                "a session mode is chosen from its declared list".to_string(),
            ));
        };
        handle
            .set_mode(mode_id.to_string())
            .await
            .map_err(|err| config_refusal(&err))?;

        let mut sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get_mut(&session_id) else {
            return Err(RpcError::unknown_session(&session_id));
        };
        let before = settings_of(&entry.config);
        entry.config.set_current_mode(mode_id);
        record_config(state, &session_id, &entry.config).await;
        (
            entry.config.presented(),
            before != settings_of(&entry.config),
        )
    } else {
        // The reply is the whole option set, since setting one option can move another,
        // so it replaces the record rather than patching one field.
        let declared = handle
            .set_config_option(config_id.to_string(), config::acp_value(&value))
            .await
            .map_err(|err| config_refusal(&err))?;

        let mut sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get_mut(&session_id) else {
            return Err(RpcError::unknown_session(&session_id));
        };
        let before = settings_of(&entry.config);
        let restated = entry.config.restated(&declared);
        entry.config.replace(restated);
        record_config(state, &session_id, &entry.config).await;
        (
            entry.config.presented(),
            before != settings_of(&entry.config),
        )
    };

    if row_moved {
        publish_session_changed(state, &session_id).await;
    }

    encode_result(&SetSessionConfigOptionResponse::new(options))
}

/// Starts the agent of a session that has none running, an archived one brought back first or
/// refused, as `revive` says.
pub(super) async fn bind(
    session_id: &SessionId,
    revive: Revive,
    state: &Arc<SharedState>,
) -> Result<(), RpcError> {
    crate::subagent_sessions::refuse(state, session_id, "configuration change")?;
    reopen_unless(session_id, revive, "set_config_option", state).await?;
    let unbound = {
        let sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get(session_id) else {
            return Err(RpcError::unknown_session(session_id));
        };
        entry
            .config_handle
            .is_none()
            .then(|| entry.transcript.clone())
    };
    if let Some(transcript) = unbound {
        bind_session(session_id, &transcript, state).await?;
    }
    Ok(())
}

/// Only a closed connection is unavailable: the agent's error code cannot say
/// so, since agents on ACP's TypeScript SDK refuse with `-32603`.
pub(super) fn config_refusal(error: &agent_client_protocol::Error) -> RpcError {
    if no_agent_answered(error) {
        return RpcError::unreachable(error.to_string());
    }
    if let Some(relayed) = crate::agent_refusal::relayed(error) {
        return relayed;
    }
    RpcError::option_refused(error.to_string(), Some(&error.message))
}
