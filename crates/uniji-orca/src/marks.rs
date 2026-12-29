//! What Orca's `agentActivity.marks` say has been read, keyed on the pane key its own sidebar
//! keys a chat on. The Orca backend page § Unread

use std::collections::HashMap;
use std::time::Duration;

use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};

use crate::link::{Link, LinkError};

const FIRST_READ: Duration = Duration::from_secs(8);
const ACKS: &str = "acknowledgedAgentsByPaneKey";

/// When each pane was last read, in the host's epoch milliseconds.
#[derive(Debug, Default)]
pub(crate) struct Marks(HashMap<String, u64>);

impl Marks {
    pub(crate) fn read(answer: &Value) -> Option<Self> {
        let acks = answer["marks"][ACKS].as_object()?;
        Some(Self(
            acks.iter()
                .filter_map(|(pane, at)| Some((pane.clone(), at.as_u64()?)))
                .collect(),
        ))
    }

    pub(crate) fn has_read(&self, session_id: &str, turn_end: u64) -> bool {
        self.0
            .get(&pane_key(session_id))
            .is_some_and(|read| *read >= turn_end)
    }

    pub(crate) fn acknowledge(&mut self, session_id: &str, turn_end: u64) {
        let read = self.0.entry(pane_key(session_id)).or_default();
        *read = turn_end.max(*read);
    }
}

/// `structuredAgentSessionPaneKey`. `src/shared/agent-session/view/chat-pane-address.ts`
pub(crate) fn pane_key(session_id: &str) -> String {
    let hex = data_encoding::HEXLOWER.encode(&Sha256::digest(session_id.as_bytes())[..16]);
    format!(
        "structured-agent-session-{session_id}:{}-{}-4{}-a{}-{}",
        &hex[..8],
        &hex[8..12],
        &hex[13..16],
        &hex[17..20],
        &hex[20..32],
    )
}

/// `None` when the host does not answer, which leaves the marks last read.
pub(crate) async fn read(link: &Link) -> Option<Marks> {
    let params = json!({});
    let answer = tokio::time::timeout(FIRST_READ, link.request("agentActivity.marks", &params))
        .await
        .ok()?
        .inspect_err(|error| tracing::debug!(%error, "reading Orca's marks"))
        .ok()?;
    Marks::read(&answer)
}

/// Marks `session_id` read up to `turn_end`, a turn marked unread by hand included.
pub(crate) async fn mark(link: &Link, session_id: &str, turn_end: u64) -> Result<(), LinkError> {
    let pane = pane_key(session_id);
    let patch = json!({"patch": {
        ACKS: {&pane: turn_end},
        "manuallyUnreadTurnsByPaneKey": {&pane: null},
    }});
    link.request("agentActivity.mark", &patch).await.map(drop)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Read from Orca 1.4.318's `session.tabs.subscribeAll`.
    #[test]
    fn a_chats_pane_key_is_the_one_orca_publishes() {
        assert_eq!(
            pane_key("a2203e8a-24f9-414c-9074-3b8cf61a6c02"),
            "structured-agent-session-a2203e8a-24f9-414c-9074-3b8cf61a6c02:\
             6f88af78-9d0e-49e0-ad5a-1711f060daab"
        );
    }
}
