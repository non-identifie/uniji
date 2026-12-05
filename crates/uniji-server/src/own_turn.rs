//! When a turn the agent runs on its own opens and ends, for every server that
//! relays an ACP agent: from the agent's `state_update` when it reports one,
//! from its output and silence when it does not.
//!
//! docs/protocol/prompt-turn.md § A turn the agent starts on its own

use serde_json::Value;

use crate::fold::FoldUpdate;

/// One session's reading of the agent's own turns.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OwnTurns {
    reports_state: bool,
}

/// What a `state_update` says about the agent's own turn.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum StateSignal {
    /// `running`, or `requires_action`, where ACP v2 also lets foreground work
    /// start: the agent is at work, which opens a turn when none runs.
    Running,
    /// `idle`: the agent's work is over, which ends the turn it ran.
    Idle {
        /// The stop reason the agent reported, when it named one.
        stop_reason: Option<String>,
        /// The `error` object, for a turn that ended `error`.
        error: Option<Value>,
    },
    /// Any state ACP does not define, or none, as an adapter host resends to a
    /// reattaching daemon: it holds the agent to its state and moves no turn.
    Other,
}

impl OwnTurns {
    /// The reading for an agent that agreed protocol `major` at `initialize`.
    /// ACP v2 makes `state_update` a MUST, so a v2 agent is held to it from
    /// the start (prompt-lifecycle § Foreground and background work).
    #[must_use]
    pub fn for_protocol(major: u64) -> Self {
        Self {
            reports_state: major >= 2,
        }
    }

    /// Whether the agent's turns are read from its `state_update`s.
    #[must_use]
    pub fn reports_state(&self) -> bool {
        self.reports_state
    }

    /// Reads a `session/update`'s raw `update`: `Some` only for a
    /// `state_update`, whose arrival holds the agent to it from then on.
    pub fn state(&mut self, update: &Value) -> Option<StateSignal> {
        if update.get("sessionUpdate").and_then(Value::as_str) != Some("state_update") {
            return None;
        }
        self.reports_state = true;
        Some(match update.get("state").and_then(Value::as_str) {
            Some("running" | "requires_action") => StateSignal::Running,
            Some("idle") => StateSignal::Idle {
                stop_reason: update
                    .get("stopReason")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                error: update.get("error").cloned(),
            },
            _ => StateSignal::Other,
        })
    }

    /// Whether `update`, arriving while no turn runs, opens one: agent output
    /// does, unless the agent reports its state, where output while idle is
    /// background work.
    #[must_use]
    pub fn opens_on(&self, update: &FoldUpdate) -> bool {
        !self.reports_state && update.is_agent_output()
    }

    /// Whether the server infers the end of the agent's own turn, from its
    /// silence or an adapter's own marker, rather than reading it from `idle`.
    #[must_use]
    pub fn infers_end(&self) -> bool {
        !self.reports_state
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn tool_call_update() -> FoldUpdate {
        FoldUpdate::from(
            serde_json::from_value::<agent_client_protocol::v1::schema::SessionUpdate>(json!({
                "sessionUpdate": "tool_call_update",
                "toolCallId": "bg",
                "status": "in_progress",
            }))
            .expect("a v1 tool_call_update"),
        )
    }

    #[test]
    fn an_agent_that_sends_no_state_opens_a_turn_on_output() {
        let turns = OwnTurns::for_protocol(1);
        assert!(turns.opens_on(&tool_call_update()));
        assert!(turns.infers_end());
    }

    #[test]
    fn a_state_update_holds_the_agent_to_its_state_from_then_on() {
        let mut turns = OwnTurns::for_protocol(1);
        let idle =
            json!({"sessionUpdate": "state_update", "state": "idle", "stopReason": "end_turn"});
        assert_eq!(
            turns.state(&idle),
            Some(StateSignal::Idle {
                stop_reason: Some("end_turn".to_owned()),
                error: None,
            })
        );
        assert!(!turns.opens_on(&tool_call_update()));
        assert!(!turns.infers_end());
    }

    #[test]
    fn a_v2_agent_is_held_to_its_state_before_it_sends_one() {
        let turns = OwnTurns::for_protocol(2);
        assert!(!turns.opens_on(&tool_call_update()));
    }

    #[test]
    fn running_requires_action_and_other_states_read_as_such_and_other_updates_as_none() {
        let mut turns = OwnTurns::default();
        assert_eq!(
            turns.state(&json!({"sessionUpdate": "state_update", "state": "running"})),
            Some(StateSignal::Running)
        );
        assert_eq!(
            turns.state(&json!({"sessionUpdate": "state_update", "state": "requires_action"})),
            Some(StateSignal::Running),
            "foreground work may start blocked"
        );
        assert_eq!(
            turns.state(&json!({"sessionUpdate": "state_update", "state": "dozing"})),
            Some(StateSignal::Other)
        );
        let mut resumed = OwnTurns::default();
        assert_eq!(
            resumed.state(&json!({"sessionUpdate": "state_update"})),
            Some(StateSignal::Other),
            "a host's resend names no state"
        );
        assert!(resumed.reports_state());
        assert_eq!(
            turns.state(&json!({"sessionUpdate": "agent_message_chunk"})),
            None
        );
    }
}
