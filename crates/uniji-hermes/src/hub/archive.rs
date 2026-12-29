//! The sessions Hermes archived, which its own list leaves out.

use std::collections::HashMap;

use serde_json::{Value, json};
use uniji_protocol::envelope::RpcError;
use uniji_protocol::session::{ListSessionsRequest, SessionArchiveFilter, UnarchiveSessionRequest};

use super::{Filed, GatewayError, Hub, RouteAnswer, locked, row_path};
use crate::{list, profiles};

/// Every profile's archived rows by id, and why some may be missing.
pub(super) struct Archive {
    pub(super) rows: HashMap<String, Value>,
    pub(super) unread: Option<GatewayError>,
}

pub(super) fn asked_for(filter: Option<&SessionArchiveFilter>) -> bool {
    matches!(
        filter,
        Some(SessionArchiveFilter::Only | SessionArchiveFilter::Include)
    )
}

impl Hub {
    pub(super) async fn read_archive(&self) -> Archive {
        let mut rows = HashMap::new();
        let mut unread = None;
        for profile in self.roster() {
            if !self
                .dashboard_rows_of(profile.param(), Filed::Archived, &mut rows)
                .await
            {
                tracing::warn!(profile = %profile.name, "the dashboard's archived sessions could not be read");
                unread = Some(GatewayError::Unreachable(anyhow::anyhow!(
                    "the dashboard's archived sessions could not be read"
                )));
            }
        }
        rows.retain(|_, row| list::shown_archived(row));
        locked(&self.archived).extend(rows.clone());
        Archive { rows, unread }
    }

    /// The archived row of `id` as each profile's store has it now: another client may have
    /// unarchived or deleted a chat last read as archived.
    pub(super) async fn find_archived(&self, id: &str) -> Option<Value> {
        let mut unread = false;
        for profile in self.roster() {
            let answered = self
                .signed_in(hyper::Method::GET, &row_path(id, profile.param()), None)
                .await;
            match answered {
                Ok(RouteAnswer::Done(mut row)) if list::is_archived(&row) => {
                    if let Some(name) = profile.param() {
                        row[profiles::ROW_KEY] = json!(name);
                    }
                    locked(&self.archived).insert(id.to_string(), row.clone());
                    return Some(row);
                }
                Ok(RouteAnswer::Done(_)) => {
                    locked(&self.archived).remove(id);
                    return None;
                }
                Ok(RouteAnswer::Failed(hyper::StatusCode::NOT_FOUND, _)) => {}
                _ => unread = true,
            }
        }
        let mut archived = locked(&self.archived);
        if !unread {
            archived.remove(id);
        }
        archived.get(id).cloned()
    }

    /// Reads what Hermes holds of `id`, listed or archived, when nothing is known of it yet.
    pub(super) async fn look_up(&self, id: &str) {
        if self.lists(id) || locked(&self.archived).contains_key(id) {
            return;
        }
        let _ = self.list_sessions(ListSessionsRequest::default()).await;
        if !self.lists(id) {
            self.find_archived(id).await;
        }
    }

    /// Takes `id` out of the archive before what would run its agent, as Hermes does not itself.
    pub(super) async fn leave_archive(&self, id: &str) -> Result<(), RpcError> {
        if self.lists(id) {
            return Ok(());
        }
        let known = locked(&self.archived).contains_key(id);
        let archived = if known {
            self.find_archived(id).await.is_some()
        } else if self.sessions.lock().await.contains_key(id) {
            false
        } else {
            self.look_up(id).await;
            locked(&self.archived).contains_key(id)
        };
        if !archived {
            return Ok(());
        }
        self.unarchive(UnarchiveSessionRequest::new(id.to_string()))
            .await
            .map(|_| ())
    }
}
