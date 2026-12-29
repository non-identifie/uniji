//! `session/new`: a session, in a worktree of its own when asked for one.

use std::path::PathBuf;
use std::sync::Arc;

use serde_json::Value;

use uniji_config::StartSource;
use uniji_protocol::{
    RpcError,
    session::{NewSessionRequest, NewSessionResponse, SessionNewMeta, SessionOrigin},
};

use super::dispatch::encode_result;
use super::options::take_starting_values;
use super::title::checked_title;
use crate::adapter::adapter_sender;
use crate::client_setup::ClientSetup;
use crate::fork::Ancestry;
use crate::hooks::Opened;
use crate::preview::PreviewKey;
use crate::state::{DaemonCommand, SharedState};

/// Check a client's chosen working directory against the host.
///
/// The daemon's job rather than the client's: a client on another machine
/// cannot stat a path here, and ACP requires `cwd` absolute. Refusing up front
/// beats letting the adapter fail after the session has a place in the list.
///
/// The path is named in every message — the caller sent it, but a client
/// composing it from a base and a relative part cannot otherwise see which
/// composition it actually sent.
/// The stat is `tokio::fs` rather than `std::fs` because the path is the
/// caller's: one naming a hung network mount would block a runtime worker for
/// as long as the mount takes to answer, and enough of them would starve the
/// runtime that serves every other session.
pub(crate) async fn validated_cwd(cwd: Option<PathBuf>) -> Result<Option<PathBuf>, RpcError> {
    let Some(cwd) = cwd else {
        return Ok(None);
    };
    uniji_server::check_cwd(&cwd)?;
    match tokio::fs::metadata(&cwd).await {
        Ok(meta) if meta.is_dir() => Ok(Some(cwd)),
        Ok(_) => Err(RpcError::cwd_unavailable(
            cwd.display(),
            format!("cwd is not a directory: {}", cwd.display()),
            None,
        )),
        Err(err) => Err(RpcError::cwd_unavailable(
            cwd.display(),
            format!("cwd is not readable: {} ({err})", cwd.display()),
            None,
        )),
    }
}

pub(crate) async fn make_session(
    params: NewSessionRequest,
    uniji: SessionNewMeta,
    origin: Option<SessionOrigin>,
    state: Arc<SharedState>,
) -> Result<Value, RpcError> {
    let source = StartSource::New;
    let (answer, opened) =
        create_session(params, uniji, origin.map(Into::into), &state, source).await?;
    state
        .hooks
        .session_started(&state, &opened.session_id, source, opened.place)
        .await;
    Ok(answer)
}

/// Opens a session and answers it as `session/new` does. Its start is the caller's to say, once
/// it has set what else the session begins with.
pub(crate) async fn create_session(
    params: NewSessionRequest,
    uniji: SessionNewMeta,
    from: Option<Ancestry>,
    state: &Arc<SharedState>,
    source: StartSource,
) -> Result<(Value, Opened), RpcError> {
    let title = uniji_protocol::daemon::asked_title(&params)
        .map_err(|error| RpcError::invalid_params(format!("a session title is text: {error}")))?
        .as_deref()
        .map(checked_title)
        .transpose()?;
    let params = uniji_protocol::daemon::titled(params, title);
    // Before the adapter is asked for: starting one, only to refuse the
    // session it was started for, leaves a process running for nothing.
    let cwd = validated_cwd(params.cwd.clone()).await?;
    if uniji.worktree.is_none() {
        return start_session(params, &uniji, from, cwd, None, state, source).await;
    }
    let checkout = match cwd.clone() {
        Some(cwd) => cwd,
        None => std::env::current_dir().map_err(|error| {
            RpcError::internal_error(format!("resolving the working directory: {error}"))
        })?,
    };
    let root = state.sessions_dir.with_file_name("worktrees");
    let agent = uniji
        .adapter
        .clone()
        .or_else(|| state.adapters.default_name())
        .unwrap_or_default();
    let preparing = crate::worktree::Preparing {
        hooks: &state.hooks,
        agent: &agent,
    };
    let excluded = state.worktrees_excluded_from_backups;
    let worktree = crate::worktree::create_prepared(&checkout, &root, excluded, preparing)
        .await
        .map_err(|error| match error {
            crate::worktree::CreateError::NotARepository(ref cwd) => {
                RpcError::not_a_repository(cwd.display(), error.to_string())
            }
            crate::worktree::CreateError::NoCommits(ref cwd) => {
                RpcError::no_commits(cwd.display(), error.to_string())
            }
            crate::worktree::CreateError::Git(ref said)
            | crate::worktree::CreateError::MadeThenFailed(ref said)
            | crate::worktree::CreateError::RemovalUnfinished(ref said)
            | crate::worktree::CreateError::Refused(ref said) => {
                RpcError::worktree_failed(checkout.display(), error.to_string(), Some(said))
            }
        })?;
    let made = worktree.clone();
    let started = start_session(params, &uniji, from, cwd, Some(worktree), state, source).await;
    if started.is_err() {
        crate::worktree::remove(&made).await;
    }
    started
}

/// Starts the session in `worktree` where there is one, else in `cwd`.
async fn start_session(
    params: NewSessionRequest,
    uniji: &SessionNewMeta,
    from: Option<Ancestry>,
    cwd: Option<PathBuf>,
    worktree: Option<crate::worktree::ManagedWorktree>,
    state: &Arc<SharedState>,
    source: StartSource,
) -> Result<(Value, Opened), RpcError> {
    let key = PreviewKey::new(
        uniji.adapter.as_deref(),
        cwd.as_deref(),
        &params.config_options,
    );
    let cwd = worktree.as_ref().map(|made| made.path.clone()).or(cwd);
    if let Some(adapter) = uniji
        .adapter
        .clone()
        .or_else(|| state.adapters.default_name())
    {
        let meta = state
            .session_meta
            .for_adapter(&adapter, uniji.is_unattended());
        crate::shim::refuse_unhooked(state, &adapter, cwd.as_deref(), meta).await?;
    }
    // An unknown adapter name is refused, never routed to the default adapter's vendor.
    let cmd_tx = adapter_sender(state, uniji.adapter.as_deref())
        .await
        .map_err(|err| err.named_refusal())?;

    let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
    if cmd_tx
        .send(DaemonCommand::NewSession {
            cwd,
            worktree,
            notify: uniji.notifies(),
            scripted: uniji_protocol::daemon::asks_scripted(&params),
            unattended: uniji.is_unattended(),
            side_chat: false,
            source,
            from,
            title: uniji_protocol::daemon::asked_title(&params).ok().flatten(),
            config: params.config_options.clone(),
            system_prompt: params.system_prompt.clone(),
            setup: ClientSetup {
                mcp_servers: params.mcp_servers.clone(),
                additional_directories: params.additional_directories.clone(),
            },
            reply: reply_tx,
        })
        .is_err()
    {
        return Err(RpcError::unreachable("adapter connection is not running"));
    }
    match reply_rx.await {
        Ok(Ok(opened)) => {
            let session_id = opened.session_id.clone();
            let started_with_config = state
                .sessions
                .lock()
                .await
                .get(&session_id)
                .is_some_and(|entry| entry.started_with_config);
            if !started_with_config {
                take_starting_values(&session_id, &params.config_options, state).await;
            }
            // Read back off the session list: `DaemonCommand::NewSession` answers with an id only,
            // and the options are recorded beside it by then.
            let (config_options, available_commands) = {
                let sessions = state.sessions.lock().await;
                let entry = sessions.get(&session_id);
                if let (Some(entry), Ok(mut record)) = (entry, state.command_record.lock()) {
                    record.record(
                        &entry.adapter,
                        entry.cwd.as_deref(),
                        &entry.available_commands,
                    );
                }
                entry
                    .map(|entry| {
                        (
                            state.answered_options(&session_id, entry),
                            entry.available_commands.clone(),
                        )
                    })
                    .unwrap_or_default()
            };
            // A scripted session's cwd can carry settings of its own (a reviewer's
            // plan-only sandbox), so its declaration never answers a person's draft.
            if !config_options.is_empty()
                && params.additional_directories.is_empty()
                && !uniji_protocol::daemon::asks_scripted(&params)
                && let Ok(mut previews) = state.config_previews.lock()
            {
                previews.record(key, config_options.clone());
            }
            encode_result(
                &NewSessionResponse::new(session_id)
                    .config_options(config_options)
                    .available_commands(available_commands),
            )
            .map(|answer| (answer, opened))
        }
        Ok(Err(refusal)) => Err(refusal),
        Err(_) => Err(RpcError::unreachable(
            "adapter connection dropped the reply",
        )),
    }
}
