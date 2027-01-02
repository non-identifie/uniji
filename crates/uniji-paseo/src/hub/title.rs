//! How a session is renamed.

use serde_json::json;
use uniji_protocol::session::SetSessionTitleRequest;

use super::{Hub, Reply, upstream_failure};

impl Hub {
    pub(crate) async fn rename(&self, params: SetSessionTitleRequest) -> Reply {
        let title = uniji_server::title::checked(&params.title)?;
        self.known(&params.session_id.0).await?;
        let mut person_titles = self.person_titles.lock().await;
        if let Some(kept) = person_titles.kept(&params) {
            return kept;
        }
        self.upstream
            .request(
                "update_agent_request",
                json!({ "agentId": params.session_id, "name": title }),
            )
            .await
            .map_err(|error| upstream_failure(&error))?;
        person_titles.record(&params, title);
        uniji_server::title::persisted(title)
    }
}
