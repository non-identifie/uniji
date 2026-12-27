//! Routing the daemon's commands for one adapter onto its ACP connection.

use std::sync::Arc;

use agent_client_protocol::Agent;
use agent_client_protocol::v1::ConnectionTo;
use agent_client_protocol::v1::schema::{
    ArchiveSessionRequest, CloseSessionRequest, DeleteSessionRequest, UnarchiveSessionRequest,
};

use uniji_adapter_host::attach::RESUME_METHOD;
use uniji_protocol::RpcError;

use super::agent_session::{ResumeTarget, bind_refusal, fetch_session_options};
use super::bind::{BindAsk, Origin, resume_session, spawn_session_task};
use super::offers::{Offers, Rebind};
use super::rewind::spawn_rebind_rewound;
use crate::client_setup::ClientSetup;
use crate::state::{DaemonCommand, SharedState};

/// Fire-and-forget: the client's close, delete or archive already happened in
/// the daemon, so an agent refusing it is only logged.
fn send_lifecycle<Req>(cx: &ConnectionTo<Agent>, request: Req)
where
    Req: agent_client_protocol::JsonRpcRequest + std::fmt::Debug + Send + 'static,
{
    let cx = cx.clone();
    tokio::spawn(async move {
        let described = format!("{request:?}");
        if let Err(err) = cx.send_request(request).block_task().await {
            tracing::warn!(request = %described, %err, "the agent refused a session lifecycle request");
        }
    });
}

pub(super) fn spawn_command(
    command: DaemonCommand,
    cx: &ConnectionTo<Agent>,
    state: &Arc<SharedState>,
    adapter: &str,
    generation: u64,
    rebind: Option<Rebind>,
    offers: Offers,
) {
    match command {
        DaemonCommand::ResumeHost { acked } => {
            let resume = agent_client_protocol::UntypedMessage::new(
                RESUME_METHOD,
                serde_json::json!({ "acked": acked }),
            )
            .and_then(|resume| cx.send_notification(resume));
            if let Err(error) = resume {
                tracing::warn!(%adapter, %error, "could not resume an adapter host");
            }
        }
        DaemonCommand::CloseAcpSession { acp_session_id } if offers.verbs.close => {
            send_lifecycle(cx, CloseSessionRequest::new(acp_session_id));
        }
        DaemonCommand::DeleteAcpSession { acp_session_id } if offers.verbs.delete => {
            send_lifecycle(cx, DeleteSessionRequest::new(acp_session_id));
        }
        DaemonCommand::ArchiveAcpSession { acp_session_id } if offers.verbs.archive => {
            send_lifecycle(cx, ArchiveSessionRequest::new(acp_session_id));
        }
        DaemonCommand::ArchiveAcpSession { acp_session_id } if offers.verbs.close => {
            send_lifecycle(cx, CloseSessionRequest::new(acp_session_id));
        }
        DaemonCommand::UnarchiveAcpSession { acp_session_id } if offers.verbs.archive => {
            send_lifecycle(cx, UnarchiveSessionRequest::new(acp_session_id));
        }
        DaemonCommand::CloseAcpSession { .. }
        | DaemonCommand::DeleteAcpSession { .. }
        | DaemonCommand::ArchiveAcpSession { .. }
        | DaemonCommand::UnarchiveAcpSession { .. } => {}
        DaemonCommand::Auth(command) => offers.auth.serve(command, cx.clone(), state.clone()),
        DaemonCommand::BindOffer {
            acp_session_id,
            reply,
        } => {
            let held = acp_session_id.is_some_and(|acp_session_id| {
                state
                    .adapters
                    .holds_held(adapter, generation, &acp_session_id)
            });
            let _ = reply.send((offers.system_prompt, offers.setup, held));
        }
        DaemonCommand::SessionOptions { cwd, roots, reply } => {
            let cx = cx.clone();
            let declared = state.extensions.declared_directories(offers.setup);
            let asked = offers.verbs.options.then(|| [declared, &roots].concat());
            tokio::spawn(async move {
                let answer = match asked {
                    Some(roots) => fetch_session_options(&cx, &cwd, roots).await,
                    None => None,
                };
                let _ = reply.send(answer);
            });
        }
        DaemonCommand::ForkSession { origin, reply, .. } if !offers.verbs.fork => {
            let _ = reply.send(Err(RpcError::fork_unsupported(
                &origin.session_id,
                "the agent serves no fork",
            )));
        }
        ask @ (DaemonCommand::NewSession { .. } | DaemonCommand::ForkSession { .. }) => {
            spawn_new_or_fork(ask, cx, state, adapter, generation, offers);
        }
        rewound @ DaemonCommand::RebindRewound { .. } => {
            spawn_rebind_rewound(rewound, cx, state, adapter, generation, offers);
        }
        resume @ DaemonCommand::ResumeSession { .. } => {
            spawn_resume(resume, cx, state, adapter, generation, rebind, offers);
        }
    }
}

fn spawn_new_or_fork(
    command: DaemonCommand,
    cx: &ConnectionTo<Agent>,
    state: &Arc<SharedState>,
    adapter: &str,
    generation: u64,
    offers: Offers,
) {
    let (origin, cwd, worktree, title, asked, reply) = match command {
        DaemonCommand::ForkSession {
            origin: from,
            inherits_through,
            acp_session_id,
            cwd,
            cut,
            seed,
            title,
            system_prompt,
            setup,
            side_chat,
            reply,
        } => (
            Origin::Fork {
                from,
                inherits_through,
                acp_session_id,
                cut,
                seed,
            },
            Some(cwd),
            None,
            title,
            BindAsk {
                system_prompt,
                setup,
                side_chat,
            },
            reply,
        ),
        DaemonCommand::NewSession {
            cwd,
            worktree,
            notify,
            scripted,
            unattended,
            side_chat,
            source,
            origin,
            title,
            config,
            system_prompt,
            setup,
            reply,
        } => (
            Origin::New {
                notify,
                scripted,
                unattended,
                source,
                from: origin,
                config,
            },
            cwd,
            worktree,
            title,
            BindAsk {
                system_prompt,
                setup,
                side_chat,
            },
            reply,
        ),
        _ => return,
    };
    spawn_session_task(
        origin, cwd, worktree, title, asked, reply, cx, state, adapter, generation, offers,
    );
}

fn spawn_resume(
    command: DaemonCommand,
    cx: &ConnectionTo<Agent>,
    state: &Arc<SharedState>,
    adapter: &str,
    generation: u64,
    rebind: Option<Rebind>,
    offers: Offers,
) {
    let DaemonCommand::ResumeSession {
        session_id,
        acp_session_id,
        cwd,
        worktree,
        transcript,
        inherited_turn,
        system_prompt,
        setup,
        reply,
    } = command
    else {
        return;
    };
    let target = ResumeTarget {
        session_id,
        acp_session_id,
        cwd,
        worktree,
        transcript,
        inherited_turn,
        system_prompt,
        setup,
    };
    let held = state.adapters.hold(adapter, generation);
    let adapter = adapter.to_string();
    let cx = cx.clone();
    let state = state.clone();
    tokio::spawn(async move {
        let _held = held;
        let replaces = target.system_prompt.is_some() || target.setup != ClientSetup::default();
        if replaces && held_by_connection(&state, &target, generation, Hold::Peek).await {
            let refused = if target.system_prompt.is_some() {
                crate::system_prompt::outlived_its_daemon()
            } else if target.setup.mcp_servers.is_empty() {
                RpcError::session_setup_bound("additionalDirectories")
            } else {
                RpcError::session_setup_bound("mcpServers")
            };
            let _ = reply.send(Err(refused));
            return;
        }
        let rebind = if held_by_connection(&state, &target, generation, Hold::Take).await {
            Some(Rebind::Attach)
        } else {
            rebind
        };
        let resumed = resume_session(&adapter, generation, cx, state, target, rebind, offers);
        let result = Box::pin(resumed).await;
        let _ = reply.send(result.map_err(|err| bind_refusal(&err)));
    });
}

#[derive(Clone, Copy)]
enum Hold {
    Peek,
    Take,
}

async fn held_by_connection(
    state: &Arc<SharedState>,
    target: &ResumeTarget,
    generation: u64,
    hold: Hold,
) -> bool {
    let Some(acp_session_id) = &target.acp_session_id else {
        return false;
    };
    let adapter = state
        .sessions
        .lock()
        .await
        .get(&target.session_id)
        .map(|entry| entry.adapter.clone());
    match (adapter, hold) {
        (Some(adapter), Hold::Peek) => {
            state
                .adapters
                .holds_held(&adapter, generation, acp_session_id)
        }
        (Some(adapter), Hold::Take) => {
            state
                .adapters
                .take_held(&adapter, generation, acp_session_id)
        }
        (None, _) => false,
    }
}
