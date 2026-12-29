//! The client capabilities sealed in `e2ee_auth`. The host serves older shapes to a client that
//! does not opt in, so each one is a behaviour the translator has to read. The Orca backend page
//! § Versioning

/// A capability this client declares, and what declaring it makes the host do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClientCapability {
    /// The string the host reads.
    pub name: &'static str,
    /// What the host does differently for a client that declares it.
    pub opts_into: &'static str,
}

/// Sealed in every `e2ee_auth`: a subset of what Orca's mobile app declares.
pub const CLIENT_CAPABILITIES: &[ClientCapability] = &[
    ClientCapability {
        name: "agent-session.structured.v1",
        opts_into: "agentSession.* at all: without it the host refuses with clientCapabilityMissing",
    },
    ClientCapability {
        name: "agent-session.structured.claude.v1",
        opts_into: "Claude's structured sessions in the status stream",
    },
    ClientCapability {
        name: "agent-session.structured.registered-agents.v1",
        opts_into: "every registered agent's sessions, Codex's and the ACP agents' among them",
    },
    ClientCapability {
        name: "agent-session.turn-item.v1",
        opts_into: "the typed turn record in place of the legacy status carrier",
    },
];

pub(crate) fn names() -> Vec<&'static str> {
    CLIENT_CAPABILITIES
        .iter()
        .map(|capability| capability.name)
        .collect()
}
