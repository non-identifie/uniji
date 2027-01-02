//! A side chat made a session of its own, by moving its chat to one.

use ahp::ClientError;
use ahp_types::commands::{
    ChatMoveDestination, ChatMoveToNewSessionDestination, MoveChatParams, MoveChatResult,
};
use ahp_types::state::{SessionStatus, SessionSummary};
use serde_json::json;
use uniji_protocol::envelope::RpcError;
use uniji_protocol::session::{
    DetachRequest, DetachResponse, SessionInfo, SessionOrigin, SessionState,
};
use uniji_server::backend::{Reply, encoded};
use uniji_server::placement::{Placed, check_detach};

use super::{Hub, locked};
use crate::fork::Asked;
use crate::list;

/// Where a detached side chat came from and sat, which the host keeps on neither session.
pub(super) struct Kept {
    parent: Option<String>,
    pub(super) origin: Option<Box<SessionOrigin>>,
    /// What it was asked about, which its origin's message is read from.
    pub(super) asked: Option<Asked>,
}

impl Kept {
    pub(super) fn lay_on(&self, row: &mut SessionInfo) {
        row.uniji.parent.clone_from(&self.parent);
        row.uniji.origin.clone_from(&self.origin);
    }
}

impl Hub {
    /// Serves `_sh.uniji/session/detach` as `moveChat` to a new session, and answers that session's
    /// id. The side chat's own row is deleted; a chat under it that the host moves too is listed
    /// under the new session, and one it leaves under the side chat's parent.
    ///
    /// # Errors
    ///
    /// `RESOURCE_NOT_FOUND` for a session not listed here, `sessionArchived` for one archived with
    /// its session, `notDetachable` for one that is no side chat, that the host does not mark
    /// `movable` or whose move it refuses, or that
    /// holds a prompt queued from here, and `unreachable` when the host does not answer.
    pub async fn detach(&self, params: DetachRequest) -> Reply {
        let chat = params.session_id;
        let row = self.session_row(&self.list.lock(), &chat);
        check_detach(&chat, row.as_ref().map(Placed::from).as_ref())?;
        let row = row.ok_or_else(|| RpcError::unknown_session(&chat))?;
        let live = self.live(&chat).await?;
        if live.holds_queued() {
            return Err(RpcError::not_detachable("a prompt is queued in it"));
        }
        let choice = live.held().choice.clone();
        let asked = locked(&self.workers)
            .get(&chat)
            .and_then(|worker| worker.asked.clone());
        let MoveChatResult { session } = self
            .client()
            .request(
                "moveChat",
                MoveChatParams {
                    channel: chat.clone(),
                    meta: None,
                    destination: ChatMoveDestination::NewSession(
                        ChatMoveToNewSessionDestination {},
                    ),
                },
            )
            .await
            .map_err(|error| match error {
                ClientError::Rpc(refused) => RpcError::not_detachable(refused.message),
                error => RpcError::unreachable(error.to_string()),
            })?;
        self.list_detached(&row, asked, &session);
        locked(&self.starting).insert(session.clone(), choice);
        let children = self.reparent_children(&chat);
        self.forget_session(&chat).await;
        self.drop_worker(&chat);
        if let Err(error) = self.live(&session).await {
            tracing::debug!(session, %error, "a detached side chat did not open");
        }
        for child in children {
            self.announce(&child);
        }
        encoded(&DetachResponse {
            session_id: session,
        })
    }

    /// Lists `session`, which the side chat of `row` became, whether or not the host has announced
    /// it yet.
    fn list_detached(&self, row: &SessionInfo, asked: Option<Asked>, session: &str) {
        let kept = Kept {
            parent: row.uniji.parent.clone(),
            origin: row.uniji.origin.clone(),
            asked,
        };
        locked(&self.detached).insert(session.to_string(), kept);
        if self.lists(session) {
            self.announce(session);
        } else if let Some(summary) = summary(row, session) {
            self.drafted(&summary);
        }
    }
}

/// The summary `session` is listed with until the host sends its own.
fn summary(row: &SessionInfo, session: &str) -> Option<SessionSummary> {
    let working = match row.uniji.state {
        Some(SessionState::Running) => SessionStatus::InProgress,
        Some(SessionState::RequiresAction) => SessionStatus::InputNeeded,
        _ => SessionStatus::Idle,
    };
    let now = jiff::Timestamp::now().to_string();
    let directories = row.cwd.iter().chain(&row.additional_directories);
    serde_json::from_value(json!({
        "resource": session,
        "provider": row.uniji.adapter,
        "title": row.title,
        "status": working.bits() | SessionStatus::IsRead.bits(),
        "createdAt": now,
        "modifiedAt": now,
        "workingDirectories": directories.map(|path| list::file_uri(path)).collect::<Vec<_>>(),
    }))
    .ok()
}
