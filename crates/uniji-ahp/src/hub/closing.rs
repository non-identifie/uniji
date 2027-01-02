//! A session the connection stops following: closed, archived, removed or failed to be made, and
//! a chat the host renames.

use ahp_types::state::ErrorInfo;
use uniji_protocol::entry::v2;
use uniji_protocol::event::Event;
use uniji_protocol::prompt::{CancelSessionNotification, SessionNoticeNotification};
use uniji_protocol::session::{
    ArchiveSessionRequest, ArchiveSessionResponse, CloseSessionRequest, CloseSessionResponse,
    ListSessionsRequest,
};
use uniji_server::backend::{Reply, encoded};

use super::registry::Forgotten;
use super::{Hub, locked};
use crate::workers::Kind;

impl Hub {
    /// A followed chat the host renamed: its row reads the new title.
    pub(super) fn chat_retitled(&self, chat: &str, title: &str) {
        let renamed = locked(&self.workers)
            .get_mut(chat)
            .filter(|worker| worker.kind == Kind::Chat && worker.title != title)
            .map(|worker| worker.title = title.to_string())
            .is_some();
        if renamed {
            self.announce(chat);
        }
    }

    /// A session the host failed to make: the failure is announced on it, and the row made at
    /// once is deleted.
    pub(super) async fn creation_failed(&self, session_id: &str, error: &ErrorInfo) {
        let provider = session_id
            .split_once(":/")
            .map_or("", |(provider, _)| provider);
        let why = self
            .signed_out_making(provider, error)
            .map_or_else(|| error.message.clone(), |refused| refused.message);
        let notice = v2::Notice::new(v2::NoticeSeverity::Error, "The session could not be made")
            .description(why);
        let _ = self.events.send((
            Event::SessionNotice(SessionNoticeNotification {
                session_id: session_id.to_string(),
                notice,
            }),
            None,
        ));
        self.forget_session(session_id).await;
        self.withdraw_made(session_id).await;
    }

    /// Deletes the row of a session the host did not make, and what a start retried under its
    /// key would otherwise find of it.
    pub(super) async fn withdraw_made(&self, session_id: &str) {
        locked(&self.starting).remove(session_id);
        if let Some((_, key)) = session_id.split_once(":/") {
            self.starts.lock().await.remove(key);
        }
        self.removed(session_id);
    }

    /// Serves `session/close`: the running turn of a chat open here is cancelled, and a session
    /// and its chats are no longer followed; the session stays listed, and is read afresh by its
    /// next open. A chat followed as a session of its own is left to the close of its session.
    ///
    /// # Errors
    ///
    /// When the response cannot be built.
    pub async fn close(&self, params: CloseSessionRequest) -> Reply {
        let session_id = params.session_id.0.to_string();
        self.stop_turn(&session_id).await;
        if !locked(&self.workers).contains_key(&session_id) {
            self.forget_session(&session_id).await;
            self.announce(&session_id);
        }
        encoded(&CloseSessionResponse::new())
    }

    /// Serves `session/archive`: the work of the session and of the side chats tied to it is
    /// stopped before the host is told, since a host may read whether the session is idle when the
    /// flag arrives. The session is then no longer followed; a side chat is left to the close of
    /// its session. An archived one is left as it is, so a session not listed yet is looked up.
    ///
    /// # Errors
    ///
    /// For a sub-agent or a chat beside the main one, a session that cannot be opened, or a
    /// change the host rejects or does not confirm, which leaves the turn cancelled and the
    /// session followed.
    pub async fn archive(&self, params: ArchiveSessionRequest) -> Reply {
        let session_id = params.session_id.0.to_string();
        if !self.lists(&session_id) {
            self.list_sessions(ListSessionsRequest::default()).await?;
        }
        if !self.reads_archived(&session_id) {
            let is_side_chat = self.is_side_chat(&session_id);
            if !is_side_chat {
                self.refuse_worker(&session_id)?;
            }
            self.live(&session_id).await?;
            self.stop_work(&session_id).await;
            self.set_archived(&session_id, true).await?;
            if !is_side_chat {
                self.forget_session(&session_id).await;
                self.announce(&session_id);
            }
        }
        encoded(&ArchiveSessionResponse::new())
    }

    /// Withdraws the prompts queued from here, which the host would start once the turn ends, and
    /// cancels the running turn, in the open chat `session_id` and in each side chat tied to it.
    async fn stop_work(&self, session_id: &str) {
        if let Some(live) = self.open.get(session_id) {
            while let Some(key) = live.discard_oldest() {
                let _ = self.remove_queued(&live, &key).await;
            }
        }
        self.stop_turn(session_id).await;
        for tied in self.side_chats_under(session_id) {
            Box::pin(self.stop_work(&tied)).await;
        }
    }

    /// Cancels the running turn of a chat open here.
    pub(super) async fn stop_turn(&self, session_id: &str) {
        if self.open.lock().await.get(session_id).is_some() {
            let _ = self
                .cancel(CancelSessionNotification::new(session_id.to_string()))
                .await;
        }
    }

    /// Stops following a session the host no longer has, or the connection closed: its channel,
    /// its chats' and its terminals' are unsubscribed. A chat another open session names stays
    /// followed, under that session.
    pub(super) async fn forget_session(&self, session_id: &str) {
        let forgotten = self.open.forget(session_id).await;
        locked(&self.backgrounds).remove(session_id);
        if let Some(Forgotten {
            live,
            on_session_channel,
        }) = forgotten
        {
            self.unfollow_session(&live).await;
            live.leave();
            let _ = self.client().unsubscribe(live.chat.clone()).await;
            if on_session_channel {
                let _ = self.client().unsubscribe(session_id.to_string()).await;
            }
        }
        let orphans: Vec<String> = locked(&self.workers)
            .iter()
            .filter(|(_, worker)| worker.parent == session_id)
            .map(|(chat, _)| chat.clone())
            .collect();
        for chat in orphans {
            if let Some(keeper) = self.named_elsewhere(&chat, session_id).await {
                if let Some(worker) = locked(&self.workers).get_mut(&chat) {
                    worker.parent = keeper;
                }
                self.announce(&chat);
                continue;
            }
            Box::pin(self.forget_session(&chat)).await;
            self.drop_worker(&chat);
        }
    }

    /// The open session other than `leaving` whose main chat names `chat` as a worker.
    async fn named_elsewhere(&self, chat: &str, leaving: &str) -> Option<String> {
        for live in self.open.sessions() {
            if live.session_id != leaving
                && live
                    .workers()
                    .await
                    .1
                    .iter()
                    .any(|named| named.chat == chat)
            {
                return Some(live.session_id.clone());
            }
        }
        None
    }
}
