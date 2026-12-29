//! The host's `runtime.clientEvents.subscribe` stream, which says when to read the bots and the
//! marks again.

use std::sync::{Arc, Weak};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::mpsc;
use uniji_server::list_feed::ListFeed;

use crate::bots;
use crate::link::Link;
use crate::list::{Sessions, publish};
use crate::marks;

const RESUBSCRIBE_CEILING: Duration = Duration::from_secs(5);

/// Keeps the rows' bots and marks current until the hub is dropped. Each subscription's `ready`
/// reads both, so a reconnect catches up on what changed while the socket was down.
pub(crate) async fn follow(link: Arc<Link>, sessions: Weak<ListFeed<Sessions>>) {
    let mut wait = Duration::from_millis(50);
    loop {
        match subscribe(&link).await {
            Ok(mut stream) => {
                while let Some(frame) = stream.recv().await {
                    if frame["ok"] != true {
                        tracing::debug!(error = %frame["error"], "Orca ended its client events");
                        break;
                    }
                    wait = Duration::from_millis(50);
                    let mut roster_moved = bots::moves_the_roster(&frame["result"]);
                    let mut marks_moved = moves_the_marks(&frame["result"]);
                    while let Ok(next) = stream.try_recv() {
                        roster_moved |= bots::moves_the_roster(&next["result"]);
                        marks_moved |= moves_the_marks(&next["result"]);
                    }
                    let roster = if roster_moved {
                        bots::read(&link).await
                    } else {
                        None
                    };
                    let marks = if marks_moved {
                        marks::read(&link).await
                    } else {
                        None
                    };
                    let Some(sessions) = sessions.upgrade() else {
                        return;
                    };
                    publish(&sessions, |rows| {
                        if let Some(roster) = roster {
                            rows.set_bots(roster);
                        }
                        if let Some(marks) = marks {
                            rows.set_marks(marks);
                        }
                    });
                }
            }
            Err(error) => tracing::debug!(%error, "following Orca's client events"),
        }
        tokio::time::sleep(wait).await;
        wait = (wait * 2).min(RESUBSCRIBE_CEILING);
    }
}

fn moves_the_marks(event: &Value) -> bool {
    matches!(
        event["type"].as_str(),
        Some("ready" | "activityMarksChanged")
    )
}

async fn subscribe(link: &Link) -> Result<mpsc::UnboundedReceiver<Value>, String> {
    let connection = link.connection().await.map_err(|error| error.to_string())?;
    connection
        .subscribe("runtime.clientEvents.subscribe", &json!({}))
        .map_err(|error| error.to_string())
}
