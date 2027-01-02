//! What a person does to a chat as a whole: rename it, close it, delete it and mark it read.
//! The Orca backend page § Sessions

use serde_json::{Value, json};
use uniji_protocol::envelope::RpcError;
use uniji_protocol::prompt::CancelSessionNotification;
use uniji_protocol::session::{
    CloseSessionRequest, CloseSessionResponse, DeleteSessionRequest, DeleteSessionResponse,
    MarkReadRequest, MarkReadResponse, SetSessionTitleRequest, is_generated_title,
};
use uniji_server::backend::{Reply, encoded};

use crate::hub::{Hub, failure, request_failure};
use crate::list::publish;
use crate::marks;

impl Hub {
    /// Stops the turn, sends none of the queued prompts and closes the chat's tabs in Orca.
    pub(crate) async fn close(&self, params: CloseSessionRequest) -> Reply {
        let id = params.session_id.0.to_string();
        if self.known(&id).is_ok() {
            let _closing = self.closing(&id);
            // A queue paused by the stop is resumed by whoever still waits on a card.
            if let Some(live) = self.followed_live(&id) {
                self.withdraw_waiting(&live).await;
            }
            let stop = CancelSessionNotification::new(id.clone());
            if let Err(error) = self.cancel(stop).await {
                tracing::debug!(session_id = %id, %error, "stopping a turn before a close");
            }
            self.chat_request("agentSession.close", &id).await?;
        }
        encoded(&CloseSessionResponse::new())
    }

    pub(crate) async fn delete(&self, params: DeleteSessionRequest) -> Reply {
        let id = params.session_id.0.to_string();
        self.refuse_on_bot(&id, "deleted")?;
        // Orca keeps the record of a chat it no longer streams, so it is asked for any id.
        refused_delete(&self.chat_request("agentSession.delete", &id).await?)?;
        self.media.forget_session(&id);
        encoded(&DeleteSessionResponse::new())
    }

    pub(crate) async fn rename(&self, params: SetSessionTitleRequest) -> Reply {
        let id = params.session_id.0.to_string();
        self.refuse_on_bot(&id, "renamed")?;
        let title = uniji_server::title::checked(&params.title)?;
        self.known(&id)?;
        let mut titles = self.titles.lock().await;
        if let Some(kept) = titles.kept(&params) {
            return kept;
        }
        let generated = is_generated_title(&params);
        if generated && let Some(named) = self.sessions.lock().persons_name(&id) {
            return uniji_server::title::persisted(&named);
        }
        let renamed = self
            .link
            .request(
                "agentSession.rename",
                &json!({"sessionId": id, "name": title}),
            )
            .await
            .map_err(|error| request_failure(&id, &error))?;
        let title = renamed["name"].as_str().unwrap_or(title);
        titles.record(&params, title);
        if generated {
            self.sessions.lock().wrote_generated_title(&id, title);
        }
        uniji_server::title::persisted(title)
    }

    pub(crate) async fn mark_read(&self, params: MarkReadRequest) -> Reply {
        let id = params.session_id;
        self.known(&id)?;
        let (unread, latest) = {
            let sessions = self.sessions.lock();
            (sessions.read_through(&id), sessions.latest_end(&id))
        };
        if let Some(turn_end) = unread {
            // Read before the write, so a turn ending meanwhile keeps its notification.
            let cursor = self
                .followed_live(&id)
                .and_then(|live| live.position().cursor.clone());
            marks::mark(&self.link, &id, turn_end)
                .await
                .map_err(|error| request_failure(&id, &error))?;
            publish(&self.sessions, |rows| {
                rows.acknowledge(&id, turn_end);
            });
            if let Some(cursor) = cursor {
                self.retire_notifications(&id, cursor).await;
            }
        }
        // The mark has no date, so a run that ended meanwhile keeps it.
        if self.sessions.lock().latest_end(&id) == latest {
            self.clear_home_workspace(&id).await;
        }
        encoded(&MarkReadResponse::default())
    }

    /// Orca's own notifications of a chat are retired apart from its marks, up to a cursor only
    /// a followed chat has.
    async fn retire_notifications(&self, session_id: &str, cursor: Value) {
        let params = json!({"sessionId": session_id, "observedCursor": cursor});
        if let Err(error) = self
            .link
            .request("agentSession.acknowledgeAttention", &params)
            .await
        {
            tracing::debug!(%error, "retiring Orca's notifications");
        }
    }

    /// Orca's sidebar draws a bot from its home workspace's mark, apart from the chat's.
    /// `acknowledgeAttention` is left out, since it would cover the bot's side chats too.
    async fn clear_home_workspace(&self, session_id: &str) {
        let workspace = {
            let sessions = self.sessions.lock();
            let home = sessions.bots().is_home(session_id);
            home.then(|| sessions.workspace(session_id)).flatten()
        };
        let Some(workspace) = workspace else {
            return;
        };
        let params = json!({"worktree": format!("id:{workspace}"), "isUnread": false});
        if let Err(error) = self.link.request("worktree.set", &params).await {
            tracing::debug!(%error, "clearing a bot's unread mark in Orca");
        }
    }

    async fn chat_request(&self, method: &str, session_id: &str) -> Result<Value, RpcError> {
        self.link
            .request(method, &json!({"sessionId": session_id}))
            .await
            .map_err(|error| request_failure(session_id, &error))
    }
}

/// `OrcaChatDeleteRefusal`, of which a chat already gone is no failure.
fn refused_delete(answer: &Value) -> Result<(), RpcError> {
    if answer["outcome"] != "refused" {
        return Ok(());
    }
    let reason = match answer["reason"].as_str().unwrap_or_default() {
        "not-found" => return Ok(()),
        "home" => return Err(uniji_server::bot::session_is_bot("deleted")),
        "workers" => "workers it dispatched are still on it; delete it once they finish",
        "group" => "it is a member of a bot group",
        _ => "it could not stop the chat; try again",
    };
    Err(failure(format!("Orca did not delete the chat: {reason}")))
}
