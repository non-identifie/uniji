//! When a turn the agent runs on its own opens and ends, for every server that
//! relays an ACP agent: from the agent's `state_update` when it reports one,
//! from its output and silence when it does not.
//!
//! The protocol specification's *Prompt turn* page, § A turn the agent starts on its
//! own, states the rules.

use std::time::Duration;

use agent_client_protocol::v1::schema::SessionUpdate;
use serde_json::Value;

use crate::fold::FoldUpdate;

/// How long a turn the agent started on its own may stay silent, with nothing
/// pending for a person to answer, before it is taken as over.
///
/// A fallback, not the usual end: ACP ends a turn by answering `session/prompt`,
/// and a turn nobody prompted has no request to answer. Without it, an adapter
/// that never marks the end (see [`ends_unprompted_turn`]) would leave the
/// session busy and a queued prompt waiting forever. Output arriving after the
/// window is not lost — it opens another turn.
pub const UNPROMPTED_QUIET: Duration = Duration::from_secs(30);

/// Whether this update ends a turn the agent started on its own.
///
/// `claude-agent-acp` sends nothing named "turn over" for one, but it reports
/// each cycle's result as a `usage_update` stamped `_meta["_claude/origin"]`,
/// and stamps no other update of that cycle that way (`acp-agent.js`, read at
/// 0.81.2; recorded at 0.95.0 in
/// `crates/uniji-daemon/tests/fixtures/acp/background-wake.tape.jsonl`).
#[must_use]
pub fn ends_unprompted_turn(update: &SessionUpdate) -> bool {
    matches!(update, SessionUpdate::UsageUpdate(usage)
        if usage.meta.as_ref().is_some_and(|meta| meta.contains_key("_claude/origin")))
}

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

    fn usage_update(meta: &Value) -> SessionUpdate {
        serde_json::from_value(json!({
            "sessionUpdate": "usage_update",
            "used": 1,
            "size": 2,
            "_meta": meta,
        }))
        .expect("a v1 usage_update")
    }

    #[test]
    fn only_a_usage_update_stamped_with_its_origin_ends_an_unprompted_turn() {
        assert!(ends_unprompted_turn(&usage_update(
            &json!({"_claude/origin": {}})
        )));
        assert!(!ends_unprompted_turn(&usage_update(&json!({}))));
        assert!(!ends_unprompted_turn(
            &serde_json::from_value(json!({
                "sessionUpdate": "agent_message_chunk",
                "content": {"type": "text", "text": "hi"},
                "_meta": {"_claude/origin": {}},
            }))
            .expect("a v1 agent_message_chunk")
        ));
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
        assert!(!resumed.infers_end());
        assert_eq!(
            turns.state(&json!({"sessionUpdate": "agent_message_chunk"})),
            None
        );
    }
}
