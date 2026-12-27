//! Loading, creating, opening and forking the agent's own sessions.

use std::sync::Arc;

use agent_client_protocol::Agent;
use agent_client_protocol::v1::ConnectionTo;
use agent_client_protocol::v1::schema::{self as v1, CloseSessionRequest};
use anyhow::{Context, Result};

use uniji_protocol::entry::TranscriptEntry;
use uniji_protocol::{
    RpcError,
    session::{SessionId, SystemPrompt},
    session_options::SessionConfigOption,
};

use super::bind::Origin;
use super::offers::{Offers, Rebind};
use crate::channel::{AttachedSession, SessionChannel};
use crate::client_setup::{ClientSetup, Handed};
use crate::config::{
    self, DeclaredSession, ForkSessionAsDeclared, NewSessionAsDeclared, SessionConfig,
    SessionOptionsAsDeclared,
};
use crate::fork::AgentCut;
use crate::session_file::Transcript;
use crate::state::{InheritedTurn, SharedState};

/// Closes an agent session opened for a rewind that will not use it.
pub(super) async fn close_unused(cx: &ConnectionTo<Agent>, acp_session_id: &str, offers: &Offers) {
    if !offers.verbs.close {
        return;
    }
    let closed = cx
        .send_request(CloseSessionRequest::new(acp_session_id.to_owned()))
        .block_task()
        .await;
    if let Err(err) = closed {
        tracing::warn!(%acp_session_id, %err, "the agent refused session/close");
    }
}

/// The daemon session a resume is binding, and everything persisted about it that
/// the bind needs. Grouped because they always travel together — they are one
/// record read out of the session list, not five independent parameters.
pub(super) struct ResumeTarget {
    pub(super) session_id: SessionId,
    pub(super) acp_session_id: Option<String>,
    pub(super) cwd: Option<std::path::PathBuf>,
    pub(super) worktree: Option<crate::worktree::ManagedWorktree>,
    pub(super) transcript: Arc<Transcript>,
    pub(super) inherited_turn: Option<InheritedTurn>,
    pub(super) system_prompt: Option<Box<SystemPrompt>>,
    pub(super) setup: ClientSetup,
}

/// What a resume ended up bound to.
pub(super) struct Bound {
    pub(super) channel: Box<dyn SessionChannel>,
    /// A turn the previous daemon left running on the adapter host.
    pub(super) inherited_turn: Option<InheritedTurn>,
    /// The ACP session now backing this daemon session, when it is **not** the
    /// one that was asked for — i.e. a fresh session was started instead.
    /// `None` when the agent's own session was resumed, since nothing changed.
    pub(super) rebound_to: Option<String>,
    /// What the newly-bound agent declares it can be configured with.
    ///
    /// A restored session reaches this point holding the set persisted before
    /// the restart, which is what its clients were last shown and may be stale;
    /// this replaces it with what the agent says now. `None` when a
    /// `session/load` reply declared nothing, in which case the session keeps
    /// what it had rather than claiming the agent declared nothing.
    pub(super) config: Option<SessionConfig>,
    /// Why the agent refused to resume its own session, when it did: the fresh
    /// session behind this one remembers none of the transcript.
    pub(super) context_lost: Option<String>,
    /// What the bind sent the agent, which the session keeps.
    pub(super) system_prompt: Option<Box<SystemPrompt>>,
    /// The client's servers and roots the bind sent, which the session keeps.
    pub(super) setup: ClientSetup,
}

/// Resumes the agent's own session, or starts a fresh one when it cannot.
///
/// A lost context fails no prompt, since a fresh session beats an error, though that one is
/// still checked for the hooks on tool calls, as any start is. It is started when:
///
/// - the adapter advertises neither `loadSession` nor `session/resume`;
/// - no ACP session id was persisted (a transcript predating the field);
/// - the rebind itself was refused — the usual case being an agent that has
///   since forgotten a session it once had.
#[allow(clippy::too_many_arguments)]
pub(super) async fn load_or_fresh(
    cx: &ConnectionTo<Agent>,
    state: &SharedState,
    adapter: &str,
    session_id: &str,
    acp_session_id: Option<String>,
    cwd: Option<std::path::PathBuf>,
    rebind: Option<Rebind>,
    handed: Handed,
    system_prompt: Option<v1::SystemPrompt>,
    meta: Option<serde_json::Map<String, serde_json::Value>>,
) -> Result<Bound> {
    // The load must quote back the directory the session was created in, and the fallback below
    // must start there too, or every later restart loads its id from the wrong directory.
    let cwd = match cwd {
        Some(cwd) => cwd,
        None => std::env::current_dir().context("resolving the working directory")?,
    };

    let mut context_lost = None;
    if let Some(rebind) = rebind
        && let Some(acp_session_id) = acp_session_id
    {
        // An agent that never lost the session was checked when it started it.
        if rebind != Rebind::Attach {
            crate::shim::refuse_unhooked(state, adapter, Some(&cwd), None).await?;
        }
        let raw = cx.clone().into_raw();
        let bound = match rebind {
            Rebind::Load => {
                AttachedSession::load(
                    raw,
                    acp_session_id.clone(),
                    cwd.clone(),
                    handed.clone(),
                    system_prompt.clone(),
                )
                .await
            }
            Rebind::Resume => {
                AttachedSession::resume(
                    raw,
                    acp_session_id.clone(),
                    cwd.clone(),
                    handed.clone(),
                    system_prompt.clone(),
                )
                .await
            }
            Rebind::Attach => {
                AttachedSession::attach(raw, acp_session_id.clone()).map(|session| (session, None))
            }
        };
        match bound {
            Ok((loaded, config)) => {
                tracing::info!(%session_id, %acp_session_id, "resumed the agent's own session");
                return Ok(Bound {
                    channel: Box::new(loaded),
                    inherited_turn: None,
                    rebound_to: None,
                    config,
                    context_lost: None,
                    system_prompt: None,
                    setup: ClientSetup::default(),
                });
            }
            Err(err) if crate::agent_refusal::is_overload(&err) => return Err(err.into()),
            Err(err) => {
                tracing::warn!(
                    %session_id,
                    %acp_session_id,
                    %err,
                    verb = rebind.method(),
                    "rebind refused; falling back to a fresh agent session"
                );
                context_lost = Some(err.to_string());
            }
        }
    }

    crate::shim::refuse_unhooked(state, adapter, Some(&cwd), meta.clone()).await?;
    let (session, declared) =
        create_session(cx, &cwd, handed, Vec::new(), system_prompt, meta).await?;
    let config = SessionConfig::declared(&declared);
    Ok(Bound {
        channel: Box::new(session),
        inherited_turn: None,
        rebound_to: Some(declared.session_id),
        config: Some(config),
        context_lost,
        system_prompt: None,
        setup: ClientSetup::default(),
    })
}

/// The refusal for a failed agent request: a code [`crate::agent_refusal::relayed`] names is kept,
/// an error the agent answered is a backend failure, and one no agent answered is unreachable.
pub(crate) fn refusal_of(error: &anyhow::Error) -> RpcError {
    let kept = error.downcast_ref::<RpcError>().cloned();
    if let Some(kept) = kept.or_else(|| crate::agent_refusal::relayed_from(error)) {
        return kept;
    }
    let message = error.to_string();
    match error.downcast_ref::<agent_client_protocol::Error>() {
        Some(agent) if !crate::unanswered::no_agent_answered(agent) => {
            RpcError::agent_failed(message, Some(&agent.message))
        }
        _ => RpcError::unreachable(message),
    }
}

/// A bind's refusal: the daemon's own or a relayed code as it is, else the agent's failure.
pub(super) fn bind_refusal(error: &anyhow::Error) -> RpcError {
    let kept = error.downcast_ref::<RpcError>().cloned();
    if let Some(kept) = kept.or_else(|| crate::agent_refusal::relayed_from(error)) {
        return kept;
    }
    let message = error.to_string();
    RpcError::agent_failed(message.clone(), Some(&message))
}

pub(super) async fn adapter_session_meta(
    state: &SharedState,
    session_id: &str,
) -> Option<serde_json::Map<String, serde_json::Value>> {
    let sessions = state.sessions.lock().await;
    let entry = sessions.get(session_id)?;
    state
        .session_meta
        .for_adapter(&entry.adapter, entry.unattended)
}

/// Creates an ACP session and attaches to it, keeping the whole declaration.
///
/// The daemon's own `session/new` rather than the SDK's `start_session`: the SDK
/// keeps only the session id, the modes and `_meta` off the reply, so a session
/// created its way has already lost the `config_options` the agent declared.
/// The request on the wire is ACP's own — see [`crate::config`].
pub(super) async fn create_session(
    cx: &ConnectionTo<Agent>,
    cwd: &std::path::Path,
    handed: Handed,
    initial: Vec<v1::InitialSessionConfigOption>,
    system_prompt: Option<v1::SystemPrompt>,
    meta: Option<serde_json::Map<String, serde_json::Value>>,
) -> Result<(AttachedSession, DeclaredSession), agent_client_protocol::Error> {
    let request = NewSessionAsDeclared::new(cwd, handed)
        .starting_with(initial)
        .instructed(system_prompt);
    let declared = match meta {
        None => cx.send_request(request).block_task().await?,
        Some(meta) => {
            let mut with_meta = request.clone();
            with_meta.inner.meta = Some(meta);
            match cx.send_request(with_meta).block_task().await {
                Ok(declared) => declared,
                Err(error) => {
                    tracing::warn!(
                        %error,
                        "the agent refused session/new with the configured session_meta; \
                         starting the session without it"
                    );
                    cx.send_request(request).block_task().await?
                }
            }
        }
    };
    // After the reply, which carries the id the handler filters on; the SDK's own
    // `attach_session` has the same ordering.
    let session = AttachedSession::attach(cx.clone().into_raw(), declared.session_id.clone())?;
    Ok((session, declared))
}

/// What `cwd` would start a session with, or `None` when the agent answers
/// nothing or refuses.
pub(super) async fn fetch_session_options(
    cx: &ConnectionTo<Agent>,
    cwd: &std::path::Path,
    roots: Vec<std::path::PathBuf>,
) -> Option<Vec<SessionConfigOption>> {
    match cx
        .send_request(SessionOptionsAsDeclared::new(cwd, roots))
        .block_task()
        .await
    {
        Ok(declared) => Some(declared.options()).filter(|options| !options.is_empty()),
        Err(error) => {
            tracing::info!(%error, "the agent did not answer session/options");
            None
        }
    }
}

/// The fourth element is whether the starting values went out on `session/new`.
pub(super) async fn open_agent_session(
    cx: &ConnectionTo<Agent>,
    cwd: &std::path::Path,
    origin: Origin,
    handed: Handed,
    system_prompt: Option<v1::SystemPrompt>,
    offers_options: bool,
    meta: Option<serde_json::Map<String, serde_json::Value>>,
) -> Result<
    (AttachedSession, DeclaredSession, Vec<TranscriptEntry>, bool),
    agent_client_protocol::Error,
> {
    match origin {
        Origin::New { config, .. } => {
            let initial = if offers_options && !config.is_empty() {
                match fetch_session_options(cx, cwd, handed.roots.clone()).await {
                    Some(declared) => config::initial_options(&declared, &config),
                    None => Vec::new(),
                }
            } else {
                Vec::new()
            };
            let sent = !initial.is_empty();
            let (session, declared) =
                create_session(cx, cwd, handed, initial, system_prompt, meta).await?;
            Ok((session, declared, Vec::new(), sent))
        }
        Origin::Fork {
            acp_session_id,
            cut,
            seed,
            from: _,
            inherits_through: _,
        } => {
            let (session, declared) = fork_session(
                cx,
                cwd,
                acp_session_id,
                AgentCut::AfterMessage(cut),
                handed,
                system_prompt,
            )
            .await?;
            Ok((session, declared, seed, false))
        }
    }
}

pub(super) async fn fork_session(
    cx: &ConnectionTo<Agent>,
    cwd: &std::path::Path,
    acp_session_id: String,
    cut: AgentCut,
    handed: Handed,
    system_prompt: Option<v1::SystemPrompt>,
) -> Result<(AttachedSession, DeclaredSession), agent_client_protocol::Error> {
    let mut request =
        ForkSessionAsDeclared::new(acp_session_id, cwd, handed).instructed(system_prompt);
    match cut {
        AgentCut::AfterMessage(message) => {
            request.inner.meta = Some(crate::fork::air_cut_meta(&message));
        }
        AgentCut::AtCursor(cursor) => request.inner.cursor_id = Some(cursor.into()),
    }
    let declared = cx.send_request(request).block_task().await?;
    let session = AttachedSession::attach(cx.clone().into_raw(), declared.session_id.clone())?;
    Ok((session, declared))
}
