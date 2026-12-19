//! Scripted Paseo answers and Uniji protocol requests the fronts' tests share.

use serde_json::{Value, json};
use uniji_protocol::initialize::InitializeRequestExt;
use uniji_protocol::initialize::{Implementation, InitializeRequest};

pub(crate) fn paseo_listing_one_agent(request: &Value) -> Vec<Value> {
    let payload = match request["type"].as_str() {
        Some("fetch_agents_request") => json!({
            "entries": [{"agent": {
                "id": "a1", "provider": "claude", "cwd": "/tmp", "status": "idle",
                "createdAt": "2026-10-07T08:00:00Z", "updatedAt": "2026-10-07T08:00:00Z",
            }}],
            "pageInfo": {"hasMore": false},
        }),
        _ => json!({"entries": []}),
    };
    vec![json!({"type": "reply", "payload": payload})]
}

pub(crate) fn initialize_params() -> Value {
    serde_json::to_value(InitializeRequest::uniji_client(Implementation::new(
        "uniji-test",
        "0.0.0",
    )))
    .expect("serialises")
}
