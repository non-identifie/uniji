//! Scripted Paseo answers and Uniji protocol requests the fronts' tests share.

use std::sync::Arc;

use serde_json::{Value, json};
use tokio::sync::mpsc;
use uniji_protocol::initialize::InitializeRequestExt;
use uniji_protocol::initialize::{Implementation, InitializeRequest};

use crate::hub::{Host, Hub};
use crate::kept::Kept;
use crate::upstream::{ServerInfo, Upstream};

pub(crate) async fn started(upstream: Arc<Upstream>) -> Arc<Hub> {
    Hub::start(upstream, ServerInfo::default())
        .await
        .expect("started")
}

pub(crate) async fn started_as_app(upstream: Arc<Upstream>) -> Arc<Hub> {
    Hub::start_hosted(
        upstream,
        ServerInfo::default(),
        Host::default(),
        Kept::default(),
    )
    .await
    .expect("started")
}

pub(crate) fn pumped(hub: &Arc<Hub>) -> mpsc::UnboundedSender<Value> {
    let (push, pushes) = mpsc::unbounded_channel();
    tokio::spawn(Arc::clone(hub).pump(pushes));
    push
}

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
