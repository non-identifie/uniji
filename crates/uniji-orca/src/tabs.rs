//! The chats that have a tab in Orca, from `session.tabs.subscribeAll`: a chat closed there
//! has none. The Orca backend page § Sessions

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Weak};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::mpsc;
use uniji_server::list_feed::ListFeed;

use crate::link::Link;
use crate::list::{Sessions, publish};

const RESUBSCRIBE_CEILING: Duration = Duration::from_secs(5);
/// `UNPUBLISHED_WORKTREE_PUBLICATION_EPOCH`, which Orca may suffix: its frame says nothing of
/// what the workspace holds.
const UNPUBLISHED: &str = "none";

/// The chat tabs of each workspace whose tabs have been read.
#[derive(Debug, Default)]
pub(crate) struct Tabs(HashMap<String, HashSet<String>>);

impl Tabs {
    /// Takes one frame of the stream, saying whether it was one.
    pub(crate) fn apply(&mut self, frame: &Value) -> bool {
        match frame["type"].as_str() {
            Some("snapshots") => {
                for snapshot in frame["snapshots"].as_array().into_iter().flatten() {
                    self.take(snapshot);
                }
                true
            }
            Some("updated") => {
                self.take(frame);
                true
            }
            _ => false,
        }
    }

    fn take(&mut self, snapshot: &Value) {
        let Some(workspace) = snapshot["worktree"].as_str() else {
            return;
        };
        let chats = snapshot["tabs"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|tab| tab["type"] == "agent-session")
            .filter_map(|tab| tab["sessionId"].as_str().map(ToString::to_string));
        if snapshot["removed"] == true || affirms(snapshot) {
            self.0.insert(workspace.to_string(), chats.collect());
        } else if let Some(held) = self.0.get_mut(workspace) {
            held.extend(chats);
        }
    }

    /// Whether a chat of `workspace` may still have a tab.
    pub(crate) fn shows(&self, session_id: &str, workspace: Option<&str>) -> bool {
        workspace.is_some_and(|workspace| !self.0.contains_key(workspace))
            || self.0.values().any(|chats| chats.contains(session_id))
    }
}

/// Whether a frame says what its workspace holds, so that a chat it leaves out has no tab.
fn affirms(snapshot: &Value) -> bool {
    snapshot["agentSessionsUnverifiable"] != true
        && snapshot["publicationEpoch"]
            .as_str()
            .is_none_or(|epoch| epoch.split(':').next() != Some(UNPUBLISHED))
}

/// The stream of every workspace's chat tabs, its first frame a census of them.
pub(crate) async fn subscribe(link: &Link) -> Result<mpsc::UnboundedReceiver<Value>, String> {
    let connection = link.connection().await.map_err(|error| error.to_string())?;
    connection
        .subscribe(
            "session.tabs.subscribeAll",
            &json!({"scope": "agent-sessions"}),
        )
        .map_err(|error| error.to_string())
}

/// Keeps the listed chats to those with a tab until the hub is dropped, from the stream opened
/// at connect and then one per reconnect.
pub(crate) async fn follow(
    link: Arc<Link>,
    sessions: Weak<ListFeed<Sessions>>,
    mut stream: Option<mpsc::UnboundedReceiver<Value>>,
) {
    let mut wait = Duration::from_millis(50);
    loop {
        while let Some(frames) = &mut stream {
            let Some(frame) = frames.recv().await else {
                break;
            };
            if frame["ok"] != true {
                tracing::debug!(error = %frame["error"], "Orca ended its tab stream");
                break;
            }
            let Some(sessions) = sessions.upgrade() else {
                return;
            };
            wait = Duration::from_millis(50);
            publish(&sessions, |rows| rows.take_tabs(&frame["result"]));
        }
        tokio::time::sleep(wait).await;
        wait = (wait * 2).min(RESUBSCRIBE_CEILING);
        if sessions.strong_count() == 0 {
            return;
        }
        stream = subscribe(&link)
            .await
            .inspect_err(|error| tracing::debug!(%error, "following Orca's tabs"))
            .ok();
    }
}
