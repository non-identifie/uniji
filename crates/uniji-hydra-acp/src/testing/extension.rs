//! The extension side of the fake: what an extension registers, and the calls hydra forwards it.

use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::Message;

use super::FakeHydra;

impl FakeHydra {
    /// The params of the last `hydra-acp/mcp_tools/register`, while its connection is open.
    pub fn registered(&self) -> Option<Value> {
        let state = self.state();
        let (connection, params) = state.registered.as_ref()?;
        state
            .connections
            .contains_key(connection)
            .then(|| params.clone())
    }

    /// Sends `hydra-acp/mcp_tools/invoke` to the extension that registered, as hydra forwards an
    /// agent's `tools/call`, and returns the request's id; its answer lands in [`Self::answers`].
    pub fn invoke(&self, tool: &str, args: &Value, session_id: &str) -> Option<String> {
        let mut state = self.state();
        let connection = state.registered.as_ref()?.0;
        state.invokes += 1;
        let request_id = format!("invoke-{}", state.invokes);
        let request = json!({
            "jsonrpc": "2.0",
            "id": request_id,
            "method": "hydra-acp/mcp_tools/invoke",
            "params": {"server": "uniji", "tool": tool, "args": args, "sessionId": session_id},
        });
        state
            .connections
            .get(&connection)?
            .out
            .send(Message::text(request.to_string()))
            .ok()?;
        Some(request_id)
    }
}
