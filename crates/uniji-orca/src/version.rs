//! What this crate was read against, and the check that refuses a host outside it. A client never
//! states its own version: it reads `status.get` and judges. The Orca backend page § Versioning

use std::ops::RangeInclusive;

use serde_json::Value;

/// The Orca release this crate's wire was last read from. The recorded fixtures are older.
pub const KNOWN_VERSION: &str = "1.4.318";

/// The `runtimeProtocolVersion`s this crate speaks. Orca bumps it for a removed method or
/// required param, a changed field meaning, framing or auth (`protocol-version.ts`).
pub const PROTOCOL_VERSIONS: RangeInclusive<u64> = 3..=3;

/// Compared with the host's `minCompatibleRuntimeClientVersion`.
pub const CLIENT_PROTOCOL_VERSION: u64 = 3;

/// The host capabilities the crate relies on, each beside what it would lose without it.
pub const REQUIRED_HOST_CAPABILITIES: &[(&str, &str)] = &[
    (
        "pairing.e2ee-v2-token-capabilities.v1",
        "reads the client capabilities sealed in a token's e2ee_auth",
    ),
    (
        "agent-session.structured.v1",
        "serves agentSession.subscribeStatus",
    ),
    (
        "agent-session.structured.registered-agents.v1",
        "lists every registered agent's sessions, not only Claude's and Codex's",
    ),
    (
        "agent-session.turn-item.v1",
        "sends the typed turn record rather than the legacy status carrier",
    ),
    (
        "agent-session.question-answers.v1",
        "takes respondToQuestion's structured answers rather than one packed option id",
    ),
    (
        "agent-session.prompt-cancel.v1",
        "takes agentSession.cancel naming a prompt, which dismisses an approval or a question",
    ),
];

/// A host this crate refuses before it reads anything else.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum Incompatible {
    /// A `runtimeProtocolVersion` outside [`PROTOCOL_VERSIONS`], or none.
    #[error("{}", .0.map_or_else(unstated_protocol, unsupported_protocol))]
    Protocol(Option<u64>),
    /// A `minCompatibleRuntimeClientVersion` above [`CLIENT_PROTOCOL_VERSION`].
    #[error(
        "Orca no longer accepts this version of Uniji (it needs runtime protocol {0}); update Uniji"
    )]
    ClientTooOld(u64),
    /// One of [`REQUIRED_HOST_CAPABILITIES`] is not listed.
    #[error("Orca does not offer {0}, which this translator relies on")]
    MissingCapability(&'static str),
}

fn unstated_protocol() -> String {
    format!(
        "Orca did not say which runtime protocol it speaks, so Uniji cannot tell whether they work together; Uniji was checked against Orca {KNOWN_VERSION}"
    )
}

fn unsupported_protocol(found: u64) -> String {
    if found > *PROTOCOL_VERSIONS.end() {
        format!(
            "Orca is newer than this version of Uniji can work with (runtime protocol {found}); update Uniji"
        )
    } else {
        format!(
            "Orca is too old for Uniji (runtime protocol {found}); update Orca to {KNOWN_VERSION} or later"
        )
    }
}

/// Refuses the host whose `status.get` result is `status`.
///
/// # Errors
///
/// [`Incompatible`] naming the first reason.
pub fn check(status: &Value) -> Result<(), Incompatible> {
    let found = status["runtimeProtocolVersion"].as_u64();
    if !found.is_some_and(|version| PROTOCOL_VERSIONS.contains(&version)) {
        return Err(Incompatible::Protocol(found));
    }
    if let Some(minimum) = status["minCompatibleRuntimeClientVersion"].as_u64()
        && minimum > CLIENT_PROTOCOL_VERSION
    {
        return Err(Incompatible::ClientTooOld(minimum));
    }
    let offered: Vec<&str> = status["capabilities"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    REQUIRED_HOST_CAPABILITIES
        .iter()
        .find(|(capability, _)| !offered.contains(capability))
        .map_or(Ok(()), |(capability, _)| {
            Err(Incompatible::MissingCapability(capability))
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn recorded() -> Value {
        let host: Value =
            serde_json::from_str(include_str!("../tests/fixtures/host.json")).expect("fixture");
        host["status"].clone()
    }

    #[test]
    fn the_recorded_host_passes() {
        assert_eq!(check(&recorded()), Ok(()));
    }

    #[test]
    fn a_protocol_outside_the_range_is_refused() {
        for found in [Some(2), Some(4), None] {
            let mut status = recorded();
            status["runtimeProtocolVersion"] = found.into();
            assert_eq!(check(&status), Err(Incompatible::Protocol(found)));
        }
    }

    #[test]
    fn a_protocol_refusal_says_which_side_to_update() {
        assert_eq!(
            Incompatible::Protocol(Some(4)).to_string(),
            "Orca is newer than this version of Uniji can work with (runtime protocol 4); update Uniji"
        );
        assert_eq!(
            Incompatible::Protocol(Some(2)).to_string(),
            "Orca is too old for Uniji (runtime protocol 2); update Orca to 1.4.318 or later"
        );
        assert_eq!(
            Incompatible::Protocol(None).to_string(),
            "Orca did not say which runtime protocol it speaks, so Uniji cannot tell whether they work together; Uniji was checked against Orca 1.4.318"
        );
        assert_eq!(
            Incompatible::ClientTooOld(4).to_string(),
            "Orca no longer accepts this version of Uniji (it needs runtime protocol 4); update Uniji"
        );
    }

    #[test]
    fn a_client_floor_above_this_client_is_refused() {
        let mut status = recorded();
        status["minCompatibleRuntimeClientVersion"] = 4.into();

        assert_eq!(check(&status), Err(Incompatible::ClientTooOld(4)));
    }

    #[test]
    fn a_missing_host_capability_is_refused() {
        let mut status = recorded();
        status["capabilities"]
            .as_array_mut()
            .expect("capabilities")
            .retain(|capability| capability != "agent-session.turn-item.v1");

        assert_eq!(
            check(&status),
            Err(Incompatible::MissingCapability(
                "agent-session.turn-item.v1"
            ))
        );
    }
}
