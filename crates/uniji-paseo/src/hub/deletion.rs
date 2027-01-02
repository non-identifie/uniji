//! How a session leaves the hub.

use serde_json::json;

use super::{
    DeleteSessionRequest, DeleteSessionResponse, Emitted, Event, Hub, Inner, Reply,
    SessionDeletedNotification, encoded, upstream_failure,
};

impl Hub {
    pub(crate) async fn delete(&self, params: DeleteSessionRequest) -> Reply {
        if self.known(&params.session_id.0).await.is_ok() {
            self.upstream
                .request(
                    "delete_agent_request",
                    json!({ "agentId": params.session_id }),
                )
                .await
                .map_err(|error| upstream_failure(&error))?;
            // The pump may fold Paseo's removal push only after this has answered.
            let mut inner = self.inner.lock().await;
            inner.kept.forget_uploads(&params.session_id.0);
        }
        encoded(&DeleteSessionResponse::new())
    }

    pub(super) fn remove(inner: &mut Inner, id: &str, out: &mut Vec<Emitted>) {
        Self::touched_mid_reread(inner, id);
        inner.recall.forget(id);
        inner.kept.forget_uploads(id);
        inner
            .withdrawn
            .retain(|_, withdrawal| withdrawal.agent_id != id);
        let removed = inner.sessions.remove(id);
        if removed.is_some_and(|session| session.summary.is_some()) {
            inner.sessions_seq += 1;
            out.push((
                Event::SessionDeleted(SessionDeletedNotification {
                    session_id: id.to_string(),
                }),
                Some(inner.sessions_seq),
            ));
        }
    }
}
