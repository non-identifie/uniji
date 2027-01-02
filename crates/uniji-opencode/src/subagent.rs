//! The call that started a background sub-agent: in progress and cancellable while the
//! sub-agent's job runs.
//! The `OpenCode` backend page § Background jobs

use serde_json::Value;
use uniji_protocol::entry::v2;
use uniji_server::fold::{amend_held_call, cancellable};
use uniji_server::transcript::Sink;

/// A sub-agent's job this hub follows, by the call that started it.
#[derive(Debug, Clone)]
pub(crate) struct Followed {
    pub job_id: String,
    pub stop_asked: bool,
}

/// Each running sub-agent's child session and job.
pub(crate) fn running_subagents(jobs: &[Value]) -> impl Iterator<Item = (&str, &str)> {
    jobs.iter()
        .filter(|job| job["kind"] == "subagent" && job["status"] == "running")
        .filter_map(|job| Some((job["childSessionID"].as_str()?, job["id"].as_str()?)))
}

pub(crate) async fn show_running(sink: &Sink<'_, ()>, call_id: &str) {
    amend_held_call(sink, call_id, |call| {
        cancellable(call.status(v2::ToolCallStatus::InProgress), true)
    })
    .await;
}

/// Ends the call `cancelled` when this hub stopped its job, `completed` otherwise, returning
/// that status.
pub(crate) async fn finish(
    sink: &Sink<'_, ()>,
    call_id: &str,
    followed: &Followed,
) -> v2::ToolCallStatus {
    let status = if followed.stop_asked {
        v2::ToolCallStatus::Cancelled
    } else {
        v2::ToolCallStatus::Completed
    };
    amend_held_call(sink, call_id, |call| {
        cancellable(call.status(status.clone()), false)
    })
    .await;
    status
}
