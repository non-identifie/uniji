//! The handshake a daemon opens an adapter host's connection with: a vendor
//! request the host answers itself, never relaying it to the adapter.

use serde::{Deserialize, Serialize};

/// An agent composes its Uniji session id as `<UNIJI_ADAPTER>:<UNIJI_GENERATION>:<its ACP id>`,
/// from these two variables in its environment.
pub(crate) const ADAPTER_ENV: &str = "UNIJI_ADAPTER";
pub(crate) const GENERATION_ENV: &str = "UNIJI_GENERATION";

pub(crate) const ATTACH_METHOD: &str = "_sh.uniji/attach";
pub(crate) const HOST_WIRE_VERSION: u32 = 3;
pub(crate) const ATTACH_ID: &str = "uniji-attach";
pub(crate) const RESUME_METHOD: &str = "_sh.uniji/resume";
pub(crate) const ACK_METHOD: &str = "_sh.uniji/ack";
pub(crate) const TURN_ENDED_METHOD: &str = "_sh.uniji/turn_ended";
pub(crate) const OVERFLOWED_METHOD: &str = "_sh.uniji/overflowed";
pub(crate) const ADAPTER_EXITED_METHOD: &str = "_sh.uniji/adapter_exited";
pub(crate) const HOST_SEQ_META: &str = "sh.uniji/hostSeq";
/// Where a prompt error's own `data` sits when it is not an object to stamp.
pub(crate) const HOST_WRAPPED_DATA: &str = "sh.uniji/data";

/// What a host says about itself when a daemon attaches.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Attached {
    pub(crate) wire_version: u32,
    /// The adapter the host holds.
    pub adapter: String,
    /// Which launch of that adapter the host is.
    pub generation: u64,
    /// The adapter's program and arguments.
    #[serde(default)]
    pub command: Vec<String>,
    /// The ACP session ids the adapter holds, learned from the frames relayed.
    #[serde(default)]
    pub(crate) sessions: Vec<String>,
    /// The ACP sessions whose turn the previous daemon did not see end.
    pub(crate) turns: Vec<String>,
    /// The sessions of `turns` whose turn the agent started on its own, which
    /// no `_sh.uniji/turn_ended` will end.
    #[serde(default)]
    pub(crate) unprompted: Vec<String>,
    /// The sessions of `unprompted` the previous daemon sent a cancel for.
    #[serde(default)]
    pub(crate) cancelled: Vec<String>,
    /// The ACP sessions with a request from the agent nobody answered.
    pub(crate) asking: Vec<String>,
    /// The replay buffer filled, so updates were not kept.
    #[serde(default)]
    pub(crate) overflowed: bool,
}

/// The last a host says before it closes a connection because its adapter exited.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct HostExit {
    /// The last sequence number the host stamped.
    pub(crate) seq: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) code: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) signal: Option<i32>,
}

/// What a host's status socket says, without a daemon attaching.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostStatus {
    /// The host wire version.
    pub wire_version: u32,
    /// The adapter the host holds.
    pub adapter: String,
    /// Which launch of that adapter the host is.
    pub generation: u64,
    /// The adapter's program and arguments.
    pub command: Vec<String>,
    /// The host's process id.
    pub pid: u32,
    /// Whether a daemon is attached.
    pub attached: bool,
    /// Seconds before an orphan ends; `None` while attached, or while a turn
    /// or a question to a person holds it.
    pub idle_exit_in_secs: Option<u64>,
    /// The ACP session ids the adapter holds.
    pub sessions: Vec<String>,
    /// The ACP sessions with a turn in flight.
    pub turns: Vec<String>,
    /// The ACP sessions with a request from the agent nobody answered.
    pub asking: Vec<String>,
}

#[derive(Clone, Debug)]
pub(crate) struct HostIdentity {
    pub(crate) adapter: String,
    pub(crate) generation: u64,
    pub(crate) command: Vec<String>,
}

/// The attach request as one line, newline included.
#[must_use]
pub fn attach_request() -> Vec<u8> {
    let request = serde_json::json!({
        "jsonrpc": "2.0",
        "id": ATTACH_ID,
        "method": ATTACH_METHOD,
        "params": {},
    });
    let mut line = request.to_string().into_bytes();
    line.push(b'\n');
    line
}
