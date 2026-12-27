//! What the hub asks every server for, and their answers until it merges them into one.

use serde_json::Value;

use uniji_protocol::envelope::{RequestId, RpcError};

use super::sequence::Topic;

#[derive(Debug)]
pub(super) enum Part {
    /// A server this connection does not reach, which adds nothing.
    Absent,
    Waiting,
    Answered(Value),
    Failed(RpcError),
}

/// What a gathering asks every server for, and how their answers merge.
#[derive(Debug)]
pub(super) enum Gathered {
    /// A `session/list`, with the params whose filters a down server's known rows go through.
    Sessions(Option<Value>),
    Agents,
    Accounts,
    /// The core's answer to the client's handshake, which the relayed servers' agents join.
    Initialize {
        accepted: Value,
        /// Whether the client is a Uniji client, which hears a backend change.
        uniji: bool,
    },
    /// A `_sh.uniji/subscribe` to the topic named.
    Subscribe(String),
}

impl Gathered {
    /// The merged topic whose `seq` the answer names.
    pub(super) fn topic(&self) -> Option<Topic> {
        match self {
            Self::Sessions(_) => Some(Topic::Sessions),
            Self::Accounts => Some(Topic::Accounts),
            Self::Subscribe(topic) => Topic::named(topic),
            Self::Agents | Self::Initialize { .. } => None,
        }
    }

    /// What a server's answer must hold to count as its part, as an error names it.
    pub(super) fn expected(&self) -> &'static str {
        match self {
            Self::Sessions(_) => "sessions",
            Self::Agents => "agents",
            Self::Accounts => "accounts",
            Self::Initialize { .. } => "capabilities",
            Self::Subscribe(_) => "topic and seq",
        }
    }

    pub(super) fn accepts(&self, result: &Value) -> bool {
        match self {
            Self::Sessions(_) | Self::Agents | Self::Accounts => result[self.expected()].is_array(),
            Self::Initialize { .. } => result.is_object(),
            Self::Subscribe(_) => {
                result.get("topic").is_some_and(Value::is_string)
                    && result.get("seq").is_some_and(Value::is_u64)
            }
        }
    }
}

/// One client request answered from every server's part.
#[derive(Debug)]
pub(super) struct Gathering {
    pub(super) client: RequestId,
    pub(super) kind: Gathered,
    pub(super) parts: Vec<Part>,
}
