//! Binding an ACP session behind a Uniji session, and `session/resume`, which names what the
//! next bind takes.

use std::path::PathBuf;
use std::sync::Arc;

use serde_json::Value;

use uniji_protocol::{
    RpcError,
    session::{
        McpServer, ResumeSessionRequest, ResumeSessionResponse, SessionSystemPromptCapabilities,
        SetupOffer, SystemPrompt, check_system_prompt,
    },
};

use super::dispatch::encode_result;
use super::options::take_starting_values;
use super::prompt::archived;
use crate::adapter::{adapter_sender, ask};
use crate::client_setup::ClientSetup;
use crate::session_file::Transcript;
use crate::state::{DaemonCommand, PromptTx, ResumeTarget, SessionEntry, SharedState};

pub(crate) async fn resume(
    params: ResumeSessionRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let replacement = Replacement {
        system_prompt: params.system_prompt,
        mcp_servers: params.mcp_servers,
        additional_directories: params.additional_directories,
    };
    refuse_archived(&params.session_id, state).await?;
    refuse_unappliable_bind(&params.session_id, &replacement, state).await?;
    keep_for_the_next_bind(&params.session_id, replacement, state).await?;
    take_starting_values(&params.session_id, &params.config_options, state).await;
    let (config_options, available_commands) = {
        let sessions = state.sessions.lock().await;
        sessions
            .get(&params.session_id)
            .map(|entry| {
                (
                    state.answered_options(&params.session_id, entry),
                    entry.available_commands.clone(),
                )
            })
            .unwrap_or_default()
    };
    encode_result(
        &ResumeSessionResponse::new()
            .config_options(config_options)
            .available_commands(available_commands),
    )
}

/// A resume binds nothing, so what it names waits on an unbound session for the bind a prompt
/// makes. A bound session already holds it: `refuse_unappliable_bind` refused anything else.
async fn keep_for_the_next_bind(
    session_id: &str,
    replacement: Replacement,
    state: &Arc<SharedState>,
) -> Result<(), RpcError> {
    let mut sessions = state.sessions.lock().await;
    let Some(entry) = sessions.get_mut(session_id) else {
        return Err(RpcError::unknown_session(session_id));
    };
    // An archive can land while the bind was being checked.
    if entry.archived_at.is_some() {
        return Err(archived(session_id));
    }
    if entry.live_prompt_tx().is_some() {
        return Ok(());
    }
    if let Some(system_prompt) = replacement.system_prompt {
        entry.system_prompt = Some(system_prompt);
    }
    entry.client_setup = std::mem::take(&mut entry.client_setup)
        .replaced(replacement.mcp_servers, replacement.additional_directories);
    Ok(())
}

const STILL_FINISHING: &str = "this session's last turn is still finishing on an adapter host \
                               this daemon cannot attach to; prompt again once it ends";

/// Binds a restored session whose adapter outlived the previous daemon.
pub(crate) async fn bind_held(
    state: &Arc<SharedState>,
    session_id: &str,
    inherited_turn: Option<crate::state::InheritedTurn>,
) -> Result<(), RpcError> {
    let transcript = {
        let sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get(session_id) else {
            return Err(RpcError::unknown_session(session_id));
        };
        entry.transcript.clone()
    };
    bind_session_inheriting(
        session_id,
        &transcript,
        state,
        inherited_turn,
        true,
        Replacement::default(),
    )
    .await
    .map(|_| ())
}

/// Binds a fresh ACP session to an existing Uniji session, on the adapter the
/// session was created against.
pub(super) async fn bind_session(
    session_id: &str,
    transcript: &Arc<Transcript>,
    state: &Arc<SharedState>,
) -> Result<PromptTx, RpcError> {
    bind_session_inheriting(
        session_id,
        transcript,
        state,
        None,
        false,
        Replacement::default(),
    )
    .await
}

async fn bind_session_inheriting(
    session_id: &str,
    transcript: &Arc<Transcript>,
    state: &Arc<SharedState>,
    inherited_turn: Option<crate::state::InheritedTurn>,
    taken_back: bool,
    replacement: Replacement,
) -> Result<PromptTx, RpcError> {
    let (adapter, binding, acp_session_id, cwd, worktree) = {
        let sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get(session_id) else {
            return Err(RpcError::unknown_session(session_id));
        };
        (
            entry.adapter.clone(),
            entry.binding.clone(),
            entry.acp_session_id.clone(),
            entry.cwd.clone(),
            entry.worktree.clone(),
        )
    };

    // One bind at a time per session: two clients prompting an unbound session would otherwise
    // each start an ACP session streaming into one transcript.
    let _binding = binding.lock().await;
    let (already_bound, closed, held, offer, held_setup, setup_offer) = {
        let sessions = state.sessions.lock().await;
        let entry = sessions.get(session_id);
        (
            entry.and_then(SessionEntry::live_prompt_tx),
            entry.is_some_and(|entry| entry.archived_at.is_some()),
            entry.and_then(|entry| entry.system_prompt.clone()),
            entry.and_then(|entry| entry.system_prompt_offer.clone()),
            entry
                .map(|entry| entry.client_setup.clone())
                .unwrap_or_default(),
            entry.map(|entry| entry.setup_offer).unwrap_or_default(),
        )
    };
    // A close that landed between the caller's reopen and this lock wins.
    if closed {
        return Err(RpcError::unreachable(format!(
            "session {session_id} was closed"
        )));
    }
    if let Some(prompt_tx) = already_bound {
        keeps_bound_system_prompt(
            replacement.system_prompt.as_deref(),
            held.as_deref(),
            offer.as_ref(),
        )?;
        keeps_bound_setup(&replacement, &held_setup, setup_offer)?;
        return Ok(prompt_tx);
    }
    if state.is_toolless(session_id) {
        return Err(RpcError::unreachable(
            "the agent of a session without tools is gone, and another would have them",
        ));
    }
    if worktree.is_none() {
        crate::worktree::restore_shared(state, session_id)
            .await
            .map_err(|error| RpcError::unreachable(error.to_string()))?;
    }
    if state.drains.holds(session_id) {
        return Err(RpcError::unreachable(STILL_FINISHING));
    }

    // An adapter no longer declared is refused, never swapped for another vendor. Both
    // `AdapterError` kinds are `agent_unavailable`: the caller named no adapter of its own.
    let cmd_tx = adapter_sender(state, Some(&adapter))
        .await
        .map_err(|err| err.unavailable())?;

    ask(&cmd_tx, "adapter", |reply| DaemonCommand::ResumeSession {
        target: ResumeTarget {
            session_id: session_id.to_string(),
            acp_session_id,
            cwd,
            worktree,
            transcript: transcript.clone(),
            inherited_turn,
            taken_back,
            system_prompt: replacement.system_prompt.or(held),
            setup: held_setup.replaced(replacement.mcp_servers, replacement.additional_directories),
        },
        reply,
    })
    .await?
}

/// `_meta` carries nothing a server may act on, so it tells no two prompts apart.
fn same_instructions(held: &SystemPrompt, asked: &SystemPrompt) -> bool {
    held.mode == asked.mode && held.content == asked.content
}

/// What a `session/resume` names to replace a session's own; `None` keeps it.
#[derive(Default)]
struct Replacement {
    system_prompt: Option<Box<SystemPrompt>>,
    mcp_servers: Option<Vec<McpServer>>,
    additional_directories: Option<Vec<PathBuf>>,
}

impl Replacement {
    fn names_setup(&self) -> bool {
        self.mcp_servers.is_some() || self.additional_directories.is_some()
    }
}

/// `docs/protocol/session-setup.md` § Resuming a session
async fn refuse_archived(session_id: &str, state: &Arc<SharedState>) -> Result<(), RpcError> {
    let sessions = state.sessions.lock().await;
    match sessions.get(session_id) {
        None => Err(RpcError::unknown_session(session_id)),
        Some(entry) if entry.archived_at.is_some() => Err(archived(session_id)),
        Some(_) => Ok(()),
    }
}

async fn refuse_unappliable_bind(
    session_id: &str,
    replacement: &Replacement,
    state: &Arc<SharedState>,
) -> Result<(), RpcError> {
    if replacement.system_prompt.is_none() && !replacement.names_setup() {
        return Ok(());
    }
    let prompt = replacement.system_prompt.as_deref();
    let (adapter, acp_session_id, bound, held, offer, held_setup, setup_offer) = {
        let sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get(session_id) else {
            return Err(RpcError::unknown_session(session_id));
        };
        (
            entry.adapter.clone(),
            entry.acp_session_id.clone(),
            entry.live_prompt_tx().is_some(),
            entry.system_prompt.clone(),
            entry.system_prompt_offer.clone(),
            entry.client_setup.clone(),
            entry.setup_offer,
        )
    };
    if bound {
        keeps_bound_system_prompt(prompt, held.as_deref(), offer.as_ref())?;
        return keeps_bound_setup(replacement, &held_setup, setup_offer);
    }
    let cmd_tx = adapter_sender(state, Some(&adapter))
        .await
        .map_err(|err| err.unavailable())?;
    let (offered, setup_offered, held_by_host) =
        ask(&cmd_tx, "adapter", |reply| DaemonCommand::BindOffer {
            acp_session_id,
            reply,
        })
        .await?;
    if held_by_host {
        return Err(match prompt {
            Some(_) => crate::system_prompt::outlived_its_daemon(),
            None => setup_outlived_its_daemon(replacement),
        });
    }
    if prompt.is_some() {
        check_system_prompt(prompt, offered.as_ref())?;
    }
    let (own, unbound) = state
        .extensions
        .session_servers(&adapter, setup_offered.http);
    let checked = held_setup
        .replaced(
            replacement.mcp_servers.clone(),
            replacement.additional_directories.clone(),
        )
        .check(setup_offered, &own, state.extensions.declared_servers());
    drop(unbound);
    checked
}

/// A restored session holds no client servers or roots, so naming any for a
/// host's held session asks its agent for what only a rebind can give.
fn setup_outlived_its_daemon(replacement: &Replacement) -> RpcError {
    RpcError::session_setup_bound(if replacement.mcp_servers.is_some() {
        "mcpServers"
    } else {
        "additionalDirectories"
    })
}

/// A bound agent keeps the servers and roots it was bound with.
fn keeps_bound_setup(
    replacement: &Replacement,
    held: &ClientSetup,
    offer: SetupOffer,
) -> Result<(), RpcError> {
    if !replacement.names_setup() {
        return Ok(());
    }
    let wanted = held.clone().replaced(
        replacement.mcp_servers.clone(),
        replacement.additional_directories.clone(),
    );
    wanted.check(offer, &[], &[])?;
    if wanted.mcp_servers != held.mcp_servers {
        return Err(RpcError::session_setup_bound("mcpServers"));
    }
    if wanted.additional_directories != held.additional_directories {
        return Err(RpcError::session_setup_bound("additionalDirectories"));
    }
    Ok(())
}

/// A bound agent cannot take another `systemPrompt` without a rebind.
fn keeps_bound_system_prompt(
    replacement: Option<&SystemPrompt>,
    held: Option<&SystemPrompt>,
    offer: Option<&SessionSystemPromptCapabilities>,
) -> Result<(), RpcError> {
    let Some(replacement) = replacement else {
        return Ok(());
    };
    check_system_prompt(Some(replacement), offer)?;
    if held.is_some_and(|held| same_instructions(held, replacement)) {
        return Ok(());
    }
    Err(RpcError::system_prompt_bound(
        "the session's agent is bound with another systemPrompt; close the session to bind one with this",
    ))
}
