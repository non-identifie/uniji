//! A session made here, listed before the host lists it.

use std::path::Path;

use ahp_types::state::{SessionStatus, SessionSummary};
use serde_json::json;

use super::{Hub, locked};
use crate::list;

impl Hub {
    /// Lists a session made here, unless the host announced it before answering that it was made.
    pub(super) fn drafted(&self, summary: &SessionSummary) {
        let mut listed = self.list.lock();
        if listed.contains_key(&summary.resource) {
            return;
        }
        locked(&self.made).insert(summary.resource.clone(), summary.clone());
        listed.put(&summary.resource, summary.clone());
        listed.send_changed(self.row(summary));
    }
}

/// The row a session made here reads as until the host lists it: a host may list a draft only
/// once its first turn runs, and a client looks for a new session in the list.
pub(super) fn draft(channel: &str, provider: &str, cwd: &Path) -> Option<SessionSummary> {
    let now = jiff::Timestamp::now().to_string();
    serde_json::from_value(json!({
        "resource": channel,
        "provider": provider,
        "title": "",
        "status": SessionStatus::Idle.bits(),
        "createdAt": now,
        "modifiedAt": now,
        "workingDirectories": [list::file_uri(cwd)],
    }))
    .ok()
}
