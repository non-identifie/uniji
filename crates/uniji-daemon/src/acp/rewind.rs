//! Rebinding a rewound session to an agent session cut at the rewind point.

use std::sync::Arc;

use agent_client_protocol::Agent;
use agent_client_protocol::v1::ConnectionTo;
use anyhow::Result;

use uniji_protocol::{RpcError, session::SessionId};

use super::agent_session::{
    Bound, adapter_session_meta, close_unused, create_session, fork_session, refusal_of,
};
use super::bind::install_bound;
use super::offers::Offers;
use crate::config::SessionConfig;
use crate::fork::AgentCut;
use crate::session_file::persist_rewound;
use crate::state::{DaemonCommand, SharedState};

/// What a rewind rebinds: the daemon session, the ACP session it forks and where,
/// and the first entry it drops.
struct RewoundTarget {
    session_id: SessionId,
    acp_session_id: String,
    cwd: std::path::PathBuf,
    cut: Option<AgentCut>,
    from: uniji_protocol::entry::EntryId,
    files: Option<crate::checkpoint::Restore>,
}

pub(super) fn spawn_rebind_rewound(
    command: DaemonCommand,
    cx: &ConnectionTo<Agent>,
    state: &Arc<SharedState>,
    adapter: &str,
    generation: u64,
    offers: Offers,
) {
    let DaemonCommand::RebindRewound {
        session_id,
        acp_session_id,
        cwd,
        cut,
        from,
        files,
        reply,
    } = command
    else {
        return;
    };
    let target = RewoundTarget {
        session_id,
        acp_session_id,
        cwd,
        cut,
        from,
        files,
    };
    if !offers.verbs.fork {
        let _ = reply.send(Err(uniji_protocol::session::rewind_unsupported(
            &target.session_id,
            &uniji_protocol::session::RewindMode::Conversation,
        )));
        return;
    }
    let held = state.adapters.hold(adapter, generation);
    let adapter = adapter.to_string();
    let cx = cx.clone();
    let state = state.clone();
    tokio::spawn(async move {
        let _held = held;
        let rebound = rebind_rewound(&adapter, generation, cx, state, target, offers);
        let _ = reply.send(Box::pin(rebound).await);
    });
}

/// The fork is opened before anything is dropped, so an adapter refusing it
/// leaves the transcript whole.
async fn rebind_rewound(
    adapter: &str,
    generation: u64,
    cx: ConnectionTo<Agent>,
    state: Arc<SharedState>,
    target: RewoundTarget,
    offers: Offers,
) -> Result<(), RpcError> {
    let RewoundTarget {
        session_id,
        acp_session_id,
        cwd,
        cut,
        from,
        files,
    } = target;
    let servers = state
        .extensions
        .bound_session_servers(&session_id, adapter, offers.mcp_http);
    let (system_prompt, setup) = state
        .sessions
        .lock()
        .await
        .get(&session_id)
        .map(|entry| (entry.system_prompt.clone(), entry.client_setup.clone()))
        .unwrap_or_default();
    let instructions = crate::system_prompt::for_agent(system_prompt.as_deref());
    let handed = setup.handed(servers, state.extensions.declared_directories(offers.setup));
    let _bind = state.hooks.binding(adapter, &cwd);
    let opened = if let Some(cut) = cut {
        fork_session(&cx, &cwd, acp_session_id, cut, handed, instructions).await
    } else {
        let meta = adapter_session_meta(&state, &session_id).await;
        create_session(&cx, &cwd, handed, Vec::new(), instructions, meta).await
    };
    let (session, declared) = opened.map_err(|error| refusal_of(&error.into()))?;
    if let Some(files) = &files
        && let Err(error) = files.apply().await
    {
        drop(session);
        close_unused(&cx, &declared.session_id, &offers).await;
        return Err(RpcError::internal_error(format!(
            "restoring the files: {error}"
        )));
    }
    let transcript = state
        .sessions
        .lock()
        .await
        .get(&session_id)
        .map(|entry| entry.transcript.clone())
        .ok_or_else(|| RpcError::unknown_session(&session_id))?;
    {
        let mut entries = transcript.lock().await;
        let Some(at) = entries.iter().position(|entry| entry.id == from) else {
            drop(entries);
            drop(session);
            close_unused(&cx, &declared.session_id, &offers).await;
            return Err(RpcError::no_fork_point("the prompt is gone", None));
        };
        // Recorded first: memory cut short of a record that did not land would come back whole
        // on the next start, bound to the agent session it had left.
        if !persist_rewound(&state, &session_id, &declared.session_id, &entries[at]).await {
            drop(entries);
            drop(session);
            close_unused(&cx, &declared.session_id, &offers).await;
            let refusal = crate::checkpoint::unrecorded_rewind(files.as_ref(), &session_id).await;
            return Err(RpcError::internal_error(refusal));
        }
        entries.truncate(at);
    }
    let bound = Bound {
        channel: Box::new(session),
        inherited_turn: None,
        config: Some(SessionConfig::declared(&declared)),
        rebound_to: Some(declared.session_id),
        context_lost: None,
        system_prompt,
        setup,
    };
    install_bound(
        generation, &cx, &state, session_id, transcript, bound, offers,
    )
    .await
    .map(drop)
    .map_err(|error| refusal_of(&error))
}
