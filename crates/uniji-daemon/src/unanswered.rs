//! Whether an agent's error means no agent answered the request at all.

use serde_json::Value;

/// The SDK's own failures for a request no agent answered, which carry no
/// marker: their text is matched, from agent-client-protocol 5.0.0's
/// `SentRequest::block_task` and `subscribe` (`jsonrpc.rs`).
const UNANSWERED: [&str; 2] = ["` never received: ", NEVER_SENT];
const NEVER_SENT: &str = "`: connection is no longer running";

pub(crate) fn no_agent_answered(error: &agent_client_protocol::Error) -> bool {
    agent_client_protocol::is_incoming_transport_closed(error)
        || agent_client_protocol::is_connection_terminated(error)
        || failed_locally(error)
}

fn failed_locally(error: &agent_client_protocol::Error) -> bool {
    UNANSWERED.iter().any(|text| fails_saying(error, text))
}

pub(crate) fn never_sent(error: &agent_client_protocol::Error) -> bool {
    fails_saying(error, NEVER_SENT)
}

fn fails_saying(error: &agent_client_protocol::Error, text: &str) -> bool {
    error.code == agent_client_protocol::ErrorCode::INTERNAL_ERROR
        && error
            .data
            .as_ref()
            .and_then(Value::as_str)
            .is_some_and(|data| data.contains(text))
}
