//! The handshake a daemon opens an adapter host's connection with: a vendor
//! request the host answers itself, never relaying it to the adapter.

use serde::{Deserialize, Serialize};

/// An agent composes its Uniji session id as `<UNIJI_ADAPTER>:<UNIJI_GENERATION>:<its ACP id>`,
/// from these two variables in its environment.
pub const ADAPTER_ENV: &str = "UNIJI_ADAPTER";
/// The launch generation half of an agent's Uniji session id, beside [`ADAPTER_ENV`].
pub const GENERATION_ENV: &str = "UNIJI_GENERATION";

/// The request a daemon opens a host's connection with.
pub const ATTACH_METHOD: &str = "_sh.uniji/attach";
/// The version of the daemon–host wire a host speaks, in [`Attached::wire_version`].
pub const HOST_WIRE_VERSION: u32 = 3;
/// The JSON-RPC id of the attach request, so its reply is told from the adapter's.
pub const ATTACH_ID: &str = "uniji-attach";
/// The notification a daemon sends once it has read the attach reply, asking for the replay.
pub const RESUME_METHOD: &str = "_sh.uniji/resume";
/// The notification a daemon acknowledges stamped notifications with.
pub const ACK_METHOD: &str = "_sh.uniji/ack";
/// The notification a host sends for a turn that ended while no daemon was attached.
pub const TURN_ENDED_METHOD: &str = "_sh.uniji/turn_ended";
/// The notification a host sends when its replay buffer dropped updates.
pub const OVERFLOWED_METHOD: &str = "_sh.uniji/overflowed";
/// The notification a host sends before it closes a connection because its adapter exited.
pub const ADAPTER_EXITED_METHOD: &str = "_sh.uniji/adapter_exited";
/// The `_meta` key a host stamps each relayed notification's sequence number under.
pub const HOST_SEQ_META: &str = "sh.uniji/hostSeq";
/// Where a prompt error's own `data` sits when it is not an object to stamp.
pub const HOST_WRAPPED_DATA: &str = "sh.uniji/data";

/// What a host says about itself when a daemon attaches.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Attached {
    /// The host wire version.
    pub wire_version: u32,
    /// The adapter the host holds.
    pub adapter: String,
    /// Which launch of that adapter the host is.
    pub generation: u64,
    /// The adapter's program and arguments.
    #[serde(default)]
    pub command: Vec<String>,
    /// The ACP session ids the adapter holds, learned from the frames relayed.
    #[serde(default)]
    pub sessions: Vec<String>,
    /// The ACP sessions whose turn the previous daemon did not see end.
    pub turns: Vec<String>,
    /// The sessions of `turns` whose turn the agent started on its own, which
    /// no `_sh.uniji/turn_ended` will end.
    #[serde(default)]
    pub unprompted: Vec<String>,
    /// The sessions of `unprompted` the previous daemon sent a cancel for.
    #[serde(default)]
    pub cancelled: Vec<String>,
    /// The ACP sessions with a request from the agent nobody answered.
    pub asking: Vec<String>,
    /// The replay buffer filled, so updates were not kept.
    #[serde(default)]
    pub overflowed: bool,
    /// The highest sequence a daemon acknowledged to the host: everything it still
    /// keeps follows it.
    #[serde(default)]
    pub acked: u64,
}

/// The last a host says before it closes a connection because its adapter exited.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostExit {
    /// The last sequence number the host stamped.
    pub seq: u64,
    /// The adapter's exit code, when it exited.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<i32>,
    /// The signal that ended the adapter, when one did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signal: Option<i32>,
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

/// Which adapter launch a host holds, as it reports itself.
#[derive(Clone, Debug)]
pub struct HostIdentity {
    /// The adapter the host holds.
    pub adapter: String,
    /// Which launch of that adapter the host is.
    pub generation: u64,
    /// The adapter's program and arguments.
    pub command: Vec<String>,
}

/// The attach request as one line, newline included.
#[must_use]
pub fn attach_request() -> Vec<u8> {
    encode(serde_json::json!({
        "jsonrpc": "2.0",
        "id": ATTACH_ID,
        "method": ATTACH_METHOD,
        "params": {},
    }))
}

/// `frame` as one line of the stream, its newline included.
pub(crate) fn encode(frame: impl Into<serde_json::Value>) -> Vec<u8> {
    let mut line = frame.into().to_string().into_bytes();
    line.push(b'\n');
    line
}
