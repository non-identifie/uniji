//! Binding a daemon session to an agent session: a new one, a fork, or a resumed one.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use agent_client_protocol::Agent;
use agent_client_protocol::v1::ConnectionTo;
use anyhow::{Context, Result, anyhow};
use tokio::sync::Mutex;

use crate::hooks::Opened;
use crate::lifecycle::Lifecycle;
use uniji_config::{ADAPTER_ID_SEPARATOR, StartSource};
use uniji_protocol::entry::TranscriptEntry;
use uniji_protocol::{
    RpcError,
    event::Event,
    session::{SessionChangedNotification, SessionId, SystemPrompt, check_system_prompt},
    session_options::{InitialSessionConfigOption, SessionConfigChangedNotification},
};

use super::agent_session::{
    Bound, ResumeTarget, adapter_session_meta, load_or_fresh, open_agent_session, refusal_of,
};
use super::cursor_models::catalogue_for;
use super::driver::{DriverStart, drive_turns};
use super::offers::{Offers, Rebind};
use crate::channel::{ConfigHandle, SteerHandle};
use crate::client_setup::{ClientSetup, Handed};
use crate::config::{self, SessionConfig};
use crate::fork::Ancestry;
use crate::session_file::{
    SessionHeader, Transcript, now_ms, persist_config, persist_entries, persist_header,
    persist_rebound, record_config,
};
use crate::session_view::{publish_session_changed, summary_of};
use crate::state::{LabelOrigin, PromptTx, SessionEntry, SharedState};

#[allow(clippy::too_many_arguments)]
pub(super) fn spawn_session_task(
    origin: Origin,
    cwd: Option<std::path::PathBuf>,
    worktree: Option<crate::worktree::ManagedWorktree>,
    title: Option<String>,
    asked: BindAsk,
    reply: tokio::sync::oneshot::Sender<Result<Opened, RpcError>>,
    cx: &ConnectionTo<Agent>,
    state: &Arc<SharedState>,
    adapter: &str,
    generation: u64,
    offers: Offers,
) {
    let held = state.adapters.hold(adapter, generation);
    let cx = cx.clone();
    let state = state.clone();
    let adapter = adapter.to_string();
    tokio::spawn(async move {
        let _held = held;
        let result = spawn_session(
            adapter, generation, cwd, worktree, origin, title, asked, cx, state, offers,
        )
        .await;
        let _ = reply.send(result.map_err(|err| refusal_of(&err)));
    });
}

/// What a client asked a new session's agent to be bound with.
pub(super) struct BindAsk {
    pub(super) system_prompt: Option<Box<SystemPrompt>>,
    pub(super) setup: ClientSetup,
    pub(super) side_chat: bool,
}

pub(super) enum Origin {
    New {
        notify: bool,
        scripted: bool,
        unattended: bool,
        source: StartSource,
        from: Option<Ancestry>,
        config: Vec<InitialSessionConfigOption>,
    },
    Fork {
        from: Ancestry,
        acp_session_id: String,
        cut: String,
        seed: Vec<TranscriptEntry>,
    },
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
async fn spawn_session(
    adapter: String,
    generation: u64,
    cwd: Option<std::path::PathBuf>,
    worktree: Option<crate::worktree::ManagedWorktree>,
    origin: Origin,
    title: Option<String>,
    asked: BindAsk,
    cx: ConnectionTo<Agent>,
    state: Arc<SharedState>,
    offers: Offers,
) -> Result<Opened> {
    let BindAsk {
        system_prompt,
        setup,
        side_chat,
    } = asked;
    check_system_prompt(system_prompt.as_deref(), offers.system_prompt.as_ref())?;
    let notify = !side_chat && !matches!(origin, Origin::New { notify: false, .. });
    let scripted = matches!(origin, Origin::New { scripted: true, .. });
    let unattended = matches!(
        origin,
        Origin::New {
            unattended: true,
            ..
        }
    );
    let from = match &origin {
        Origin::New { from, .. } => from.clone(),
        Origin::Fork { from, .. } => Some(from.clone()),
    };
    let (from, inherits_through, unfinished_turn) = match from {
        Some(from) => (
            Some(from.origin),
            from.inherits_through,
            from.unfinished_turn,
        ),
        None => (None, None, None),
    };
    let parent = from.as_ref().map(|from| from.session_id.clone());
    let source = match &origin {
        Origin::New { source, .. } => *source,
        Origin::Fork { .. } => StartSource::Fork,
    };
    // Resolved here so the value that opened the session is the one persisted: `session/load`
    // must quote it back exactly. A client's choice is already validated by the caller.
    let cwd = match cwd {
        Some(cwd) => cwd,
        None => std::env::current_dir().context("resolving the working directory")?,
    };
    let (servers, pending_servers) = state.extensions.session_servers(&adapter, offers.mcp_http);
    setup.check(offers.setup, &servers, state.extensions.declared_servers())?;
    let _bind = state.hooks.binding(&adapter, &cwd);
    let (session, declared, seed, started_with_config) = open_agent_session(
        &cx,
        &cwd,
        origin,
        setup.handed(servers, state.extensions.declared_directories(offers.setup)),
        crate::system_prompt::for_agent(system_prompt.as_deref()),
        offers.verbs.options,
        state.session_meta.for_adapter(&adapter, unattended),
    )
    .await?;
    let acp_session_id = declared.session_id.clone();
    let mut config = SessionConfig::declared(&declared);
    config.remember_catalogue(catalogue_for(&cx, &offers).await);
    let config_handle = ConfigHandle::new(cx.clone().into_raw(), acp_session_id.clone());
    let steer_handle = offers
        .steering
        .then(|| SteerHandle::new(cx.clone().into_raw(), acp_session_id.clone()));
    // ACP ids are unique only within one connection, so adapter and generation namespace them.
    // Injective: an adapter name never holds the separator and the generation is digits.
    let session_id = format!(
        "{adapter}{ADAPTER_ID_SEPARATOR}{generation}{ADAPTER_ID_SEPARATOR}{}",
        declared.session_id
    );
    if side_chat {
        state.mark_side_chat(&session_id);
    }
    state.fixtures.hold_bind().await;
    pending_servers.bind(&session_id);
    let label_n = state.next_label.fetch_add(1, Ordering::SeqCst);
    let label = format!("Session {label_n}");
    let created_at = now_ms();

    let repo = uniji_server::repo::resolve(Some(&cwd)).await;
    if let Some(worktree) = &worktree {
        crate::worktree::name_lock(worktree, &session_id).await;
    }

    // Before the id reaches any client: the restore refuses a file whose first line is not the
    // header.
    let written = persist_header(
        &state,
        &SessionHeader {
            version: crate::stored::FORMAT_VERSION,
            session_id: session_id.clone(),
            label: label.clone(),
            label_n,
            adapter: adapter.clone(),
            generation,
            created_at,
            acp_session_id: Some(acp_session_id.clone()),
            cwd: Some(cwd.clone()),
            worktree: worktree.clone(),
            repo: repo.clone(),
            notify,
            scripted,
            unattended,
            parent: parent.clone(),
            origin: from.clone(),
            inherits_through: inherits_through.clone(),
            unfinished_turn: unfinished_turn.clone(),
            subagent: false,
        },
    )
    .await;
    if !written && !side_chat && state.persistence.required(&state.sessions_dir) {
        anyhow::bail!(
            "could not write the session's header under {}",
            state.sessions_dir.display()
        );
    }
    let (label, label_origin) = match title {
        Some(title) => {
            crate::session_file::record_rename(&state, &session_id, &title, false).await;
            (title, LabelOrigin::Renamed)
        }
        None => (label, LabelOrigin::Ordinal),
    };
    persist_entries(&state, &session_id, &seed).await;
    let transcript = Arc::new(Transcript::persisted(
        state
            .sessions_dir
            .join(crate::session_file::transcript_file_name(&session_id)),
        seed,
    ));
    // Before the driver starts, so an agent update arriving on the first turn
    // cannot be written ahead of the declaration it supersedes.
    if !config.options().is_empty() {
        persist_config(&state, &session_id, &config).await;
    }

    let driver = drive_turns(
        session_id.clone(),
        Box::new(session),
        transcript.clone(),
        state.clone(),
        DriverStart {
            acks: state.adapters.host_acks.get(&adapter, generation),
            inherited_turn: None,
        },
    );

    let place = (!side_chat)
        .then(|| state.hooks.hold_prompts(&session_id))
        .flatten();
    // Insert, summarise and publish under one lock, as `publish_session_changed` does, so a
    // summary cannot land under a later sequence number than one built after it.
    {
        let mut sessions = state.sessions.lock().await;
        let entry = sessions
            .entry(session_id.clone())
            .insert_entry(SessionEntry {
                last_prompt_at: None,
                label,
                label_origin,
                title_requests: crate::state::TitleRequests::default(),
                label_n,
                adapter: adapter.clone(),
                generation,
                created_at,
                acp_session_id: Some(acp_session_id),
                cwd: Some(cwd.clone()),
                repo: repo.clone(),
                worktree,
                source_worktree: None,
                errored: false,
                prompt_tx: Some(driver.prompt_tx),
                binding: Arc::new(Mutex::new(())),
                admission: Arc::default(),
                turn: Some(driver.turn),
                transcript,
                last_activity_at: None,
                // No turn has run yet — nothing to have failed.
                last_error: None,
                config,
                config_handle: Some(config_handle),
                steer_handle,
                prompt_capabilities: Some(offers.prompt_capabilities),
                forks: offers.verbs.fork,
                system_prompt,
                system_prompt_offer: offers.system_prompt,
                client_setup: setup,
                setup_offer: offers.setup,
                started_with_config,
                archived_at: None,
                usage: None,
                available_commands: Vec::new(),
                async_tasks: crate::air_tasks::AsyncTasks::default(),
                prompt_suggestions: crate::air_suggestions::Predicted::default(),
                agent_cursors: crate::agent_cursors::AgentCursors::default(),
                message_hops: 0,
                unread_since: None,
                pending_context_lost: None,
                pending_worktree_recut: None,
                pending_worktree_unrestored: None,
                mark: uniji_protocol::session::SessionMark::Unmarked,
                pending_archive: None,
                archive_arm: 0,
                attention: crate::attention::Attention::default(),
                finish_notice: None,
                notify,
                scripted,
                unattended,
                parent,
                origin: from,
                inherits_through,
                unfinished_turn,
            });
        let summary = summary_of(&state, &session_id, entry.get()).await;
        state.publish(Event::SessionChanged(SessionChangedNotification {
            session: summary,
        }));
    }
    emit_started(&state, &session_id, source).await;
    crate::adapter::fail_if_ended(&state, &adapter, generation).await;

    Ok(Opened { session_id, place })
}

async fn emit_started(state: &Arc<SharedState>, session_id: &SessionId, source: StartSource) {
    if let Some(started) = crate::hooks::start_input(state, session_id, source).await {
        state.emit_lifecycle(Lifecycle::SessionStarted(Box::new(started)));
    }
}

/// Binds an ACP session to a daemon session that already exists — one restored
/// from disk, or one whose adapter died under it.
///
/// The daemon's session id, and so its transcript file, are reused. Where possible the agent's
/// session is resumed too, so the transcript shown is also the context the agent has.
pub(super) async fn resume_session(
    adapter: &str,
    generation: u64,
    cx: ConnectionTo<Agent>,
    state: Arc<SharedState>,
    target: ResumeTarget,
    rebind: Option<Rebind>,
    offers: Offers,
) -> Result<PromptTx> {
    let ResumeTarget {
        session_id,
        acp_session_id,
        cwd,
        worktree,
        transcript,
        inherited_turn,
        system_prompt,
        setup,
    } = target;
    check_system_prompt(system_prompt.as_deref(), offers.system_prompt.as_ref())?;
    if let Some(worktree) = &worktree {
        match restore_worktree(&state, adapter, &session_id, worktree).await? {
            Some(crate::worktree::Restored::Recut) => {
                if let Some(entry) = state.sessions.lock().await.get_mut(&session_id) {
                    entry.pending_worktree_recut = Some(worktree.branch.clone());
                }
            }
            Some(crate::worktree::Restored::Released) => {
                crate::worktree::mark_released(&state, &session_id).await;
            }
            Some(crate::worktree::Restored::Unrestored(unapplied)) => {
                if let Some(entry) = state.sessions.lock().await.get_mut(&session_id) {
                    entry.pending_worktree_unrestored = Some(unapplied);
                }
            }
            _ => {}
        }
    }
    let meta = adapter_session_meta(&state, &session_id).await;
    let handed = if rebind == Some(Rebind::Attach) {
        Handed::default()
    } else {
        let (servers, pending) = state.extensions.session_servers(adapter, offers.mcp_http);
        setup.check(offers.setup, &servers, state.extensions.declared_servers())?;
        pending.bind(&session_id);
        setup.handed(servers, state.extensions.declared_directories(offers.setup))
    };
    let instructions = crate::system_prompt::for_agent(system_prompt.as_deref());
    let _bind = cwd.as_deref().map(|cwd| state.hooks.binding(adapter, cwd));
    let bound = load_or_fresh(
        &cx,
        &state,
        adapter,
        &session_id,
        acp_session_id,
        cwd,
        rebind,
        handed,
        instructions,
        meta,
    )
    .await?;

    // Persisted before the session takes a turn, or the next restart resumes the refused id.
    if let Some(rebound) = &bound.rebound_to {
        persist_rebound(&state, &session_id, rebound, bound.context_lost.as_deref()).await;
        if let Some(entry) = state.sessions.lock().await.get_mut(&session_id) {
            entry.inherits_through = None;
        }
    }
    let prompt_tx = install_bound(
        generation,
        &cx,
        &state,
        session_id.clone(),
        transcript,
        Bound {
            inherited_turn,
            system_prompt,
            setup,
            ..bound
        },
        offers,
    )
    .await?;
    // An agent that outlived the daemon never stopped, so nothing started.
    if rebind != Some(Rebind::Attach) {
        emit_started(&state, &session_id, StartSource::Resume).await;
        state
            .hooks
            .session_started(&state, &session_id, StartSource::Resume, None)
            .await;
    }
    Ok(prompt_tx)
}

/// A recut branch is reported on the session's next turn. Only a tree an earlier
/// removal left half deleted, or one a hook refused, fails the bind.
async fn restore_worktree(
    state: &SharedState,
    agent: &str,
    session_id: &str,
    worktree: &crate::worktree::ManagedWorktree,
) -> Result<Option<crate::worktree::Restored>> {
    let path = worktree.path.display();
    let scratch = crate::checkpoint::scratch_dir(&state.sessions_dir);
    let preparing = crate::worktree::Preparing {
        hooks: &state.hooks,
        agent,
    };
    let restored = crate::worktree::recreate(worktree, session_id, &scratch, preparing).await;
    match &restored {
        Ok(crate::worktree::Restored::Recreated) => {
            tracing::info!(%session_id, %path, branch = %worktree.branch, "recreated the session's missing worktree");
        }
        Ok(crate::worktree::Restored::Recut) => {
            tracing::warn!(%session_id, %path, branch = %worktree.branch, "the session's worktree and branch were both gone; recut the branch from the main checkout's HEAD");
        }
        Ok(_) => {}
        Err(error) if error.holds_the_session() => return Err(anyhow!("{error}")),
        Err(error) => {
            tracing::warn!(%session_id, %path, %error, "could not recreate the session's worktree");
        }
    }
    Ok(restored.ok())
}

/// Puts a bound ACP session behind an existing daemon session: the turn driver,
/// the handles and what the agent declared.
pub(super) async fn install_bound(
    generation: u64,
    cx: &ConnectionTo<Agent>,
    state: &Arc<SharedState>,
    session_id: SessionId,
    transcript: Arc<Transcript>,
    bound: Bound,
    offers: Offers,
) -> Result<PromptTx> {
    let state = state.clone();
    let adapter = state
        .sessions
        .lock()
        .await
        .get(&session_id)
        .map(|entry| entry.adapter.clone());
    let catalogue = catalogue_for(cx, &offers).await;
    let start = DriverStart {
        acks: adapter
            .as_deref()
            .and_then(|adapter| state.adapters.host_acks.get(adapter, generation)),
        inherited_turn: bound.inherited_turn,
    };
    let driver = drive_turns(
        session_id.clone(),
        bound.channel,
        transcript,
        state.clone(),
        start,
    );
    let prompt_tx = driver.prompt_tx;

    let mut sessions = state.sessions.lock().await;
    let Some(entry) = sessions.get_mut(&session_id) else {
        return Err(anyhow!("session {session_id} vanished while resuming"));
    };
    entry.prompt_tx = Some(prompt_tx.clone());
    entry.turn = Some(driver.turn);
    if let Some(rebound) = bound.rebound_to {
        entry.acp_session_id = Some(rebound);
    }
    if bound.context_lost.is_some() {
        entry.pending_context_lost = bound.context_lost;
    }
    // Rebuilt even when the id did not change: the old handle holds the previous, possibly dead,
    // connection.
    if let Some(acp_session_id) = entry.acp_session_id.clone() {
        entry.config_handle = Some(ConfigHandle::new(
            cx.clone().into_raw(),
            acp_session_id.clone(),
        ));
        // Re-decided: this connection's adapter may be a different build that does not steer.
        entry.steer_handle = offers
            .steering
            .then(|| SteerHandle::new(cx.clone().into_raw(), acp_session_id));
    }
    entry.prompt_capabilities = Some(offers.prompt_capabilities);
    entry.forks = offers.verbs.fork;
    let lost = std::mem::take(&mut entry.agent_cursors).prompts();
    entry.system_prompt = bound.system_prompt;
    entry.system_prompt_offer = offers.system_prompt;
    entry.client_setup = bound.setup;
    entry.setup_offer = offers.setup;
    // Replaced only when the bind actually re-declared something; see
    // `Bound::config`.
    let kept = bound.config.is_some().then(|| entry.config.clone());
    if let Some(config) = bound.config {
        entry.config = config;
    }
    entry.config.remember_catalogue(catalogue);
    if kept.is_some() {
        persist_config(&state, &session_id, &entry.config).await;
    }
    // Without the refresh, this connection's cleanup would never mark the session errored.
    entry.generation = generation;
    entry.errored = false;
    drop(sessions);

    // A re-declaration is announced once, by a record of where the restore left it; options read
    // back from the file have no new record, and are announced live.
    if let Some(kept) = kept {
        restore_kept_choices(&state, &session_id, &kept).await;
        let sessions = state.sessions.lock().await;
        if let Some(entry) = sessions.get(&session_id) {
            record_config(&state, &session_id, &entry.config).await;
        }
    } else {
        let config_options = state
            .sessions
            .lock()
            .await
            .get(&session_id)
            .map(|entry| entry.config.presented())
            .unwrap_or_default();
        if !config_options.is_empty() {
            state.publish(Event::SessionConfigChanged(
                SessionConfigChangedNotification {
                    session_id: session_id.clone(),
                    config_options,
                },
            ));
        }
    }

    // The row moved from `Asleep`, which no other publish here carries.
    publish_session_changed(&state, &session_id).await;
    // Opened while asleep, the session named no cursor.
    crate::cursors::announce(&state, &session_id, None).await;
    for prompt in lost {
        crate::cursors::changed(&state, &session_id, prompt).await;
    }

    tracing::info!(%session_id, generation, "bound an ACP session to an existing Uniji session");
    if let Some(adapter) = adapter {
        crate::adapter::fail_if_ended(&state, &adapter, generation).await;
    }
    Ok(prompt_tx)
}

/// Sets back each value the session had chosen before this bind, which an agent
/// re-declaring it does not keep: claude-agent-acp loads at its settings' model.
async fn restore_kept_choices(state: &Arc<SharedState>, session_id: &str, kept: &SessionConfig) {
    let mut tried: Vec<String> = Vec::new();
    loop {
        let (handle, legacy, config_id, value) = {
            let sessions = state.sessions.lock().await;
            let Some(entry) = sessions.get(session_id) else {
                return;
            };
            let Some(handle) = entry.config_handle.clone() else {
                return;
            };
            let Some((config_id, value)) = entry
                .config
                .kept_choices(kept)
                .into_iter()
                .find(|(config_id, _)| !tried.contains(config_id))
            else {
                return;
            };
            (
                handle,
                entry.config.is_legacy_mode(&config_id),
                config_id,
                value,
            )
        };
        tried.push(config_id.clone());

        let restored = if legacy {
            let Some(mode_id) = config::mode_id(&value) else {
                continue;
            };
            handle.set_mode(mode_id.to_string()).await.map(|()| None)
        } else {
            handle
                .set_config_option(config_id.clone(), config::acp_value(&value))
                .await
                .map(Some)
        };
        let declared = match restored {
            Ok(declared) => declared,
            Err(error) => {
                tracing::info!(%session_id, %config_id, ?error, "a kept choice was not restored");
                continue;
            }
        };
        let mut sessions = state.sessions.lock().await;
        let Some(entry) = sessions.get_mut(session_id) else {
            return;
        };
        match (declared, config::mode_id(&value)) {
            (Some(declared), _) => {
                let restated = entry.config.restated(&declared);
                entry.config.replace(restated);
            }
            (None, Some(mode_id)) => entry.config.set_current_mode(mode_id),
            (None, None) => {}
        }
        persist_config(state, session_id, &entry.config).await;
    }
}
