//! A session's ACP v2 state, followed from what every server already sends.

use std::collections::HashMap;

use uniji_protocol::event::Event;
use uniji_protocol::prompt::{StateUpdateNotification, TurnState};
use uniji_protocol::session::{SessionId, SessionState};

/// Fed every event in the order it is sent; answers the `state_update`
/// to send right after it, if any. A turn's end is published as its own idle
/// `state_update`, which this only records.
#[derive(Debug, Default)]
pub struct StateFollower {
    sent: HashMap<SessionId, TurnState>,
}

impl StateFollower {
    /// The `state_update` that `event` implies, when it changes the state last sent.
    pub fn follow(&mut self, event: &Event) -> Option<Event> {
        let update = match event {
            Event::StateUpdate(update) => {
                self.sent.insert(update.session_id.clone(), update.state);
                return None;
            }
            Event::SessionChanged(changed) => {
                let id = &changed.session.id;
                let state = state_of(changed.session.uniji.state.as_ref()?);
                let before = self.sent.insert(id.clone(), state);
                if before == Some(state) || (before.is_none() && state == TurnState::Idle) {
                    return None;
                }
                StateUpdateNotification {
                    session_id: id.clone(),
                    state,
                    stop_reason: None,
                    error: None,
                }
            }
            Event::SessionDeleted(deleted) => {
                self.sent.remove(&deleted.session_id);
                return None;
            }
            _ => return None,
        };
        Some(Event::StateUpdate(update))
    }
}

/// An ask pending while no turn runs is background work's, which leaves `idle`.
#[must_use]
pub fn bound_status(blocking_ask: bool, turn_running: bool) -> SessionState {
    if blocking_ask && turn_running {
        SessionState::RequiresAction
    } else if turn_running {
        SessionState::Running
    } else {
        SessionState::Idle
    }
}

/// `needsUser` for a background ask the agent gave no reason for.
pub const BACKGROUND_ASK: &str = "A request is waiting for your answer";

/// Surfaces a background ask, which `state` no longer does.
#[must_use]
pub fn needs_user(declared: Option<String>, background_ask: bool) -> Option<String> {
    declared.or_else(|| background_ask.then(|| BACKGROUND_ASK.to_string()))
}

fn state_of(status: &SessionState) -> TurnState {
    match status {
        SessionState::Running => TurnState::Running,
        SessionState::RequiresAction => TurnState::RequiresAction,
        _ => TurnState::Idle,
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use uniji_protocol::envelope::{Envelope, RpcError};

    use super::*;

    fn changed(status: SessionState) -> Event {
        let status = serde_json::to_value(status).expect("encodes");
        Event::SessionChanged(
            serde_json::from_value(json!({"session": {
                "sessionId": "s1",
                "title": "t",
                "_meta": {"sh.uniji/session": {
                    "agent": "a",
                    "capabilities": {},
                    "promptCapabilities": {},
                    "createdAt": 1,
                    "state": status,
                    "lastError": null,
                }},
            }}))
            .expect("a row"),
        )
    }

    fn ended(stop_reason: &str, error: Option<RpcError>) -> Event {
        Event::StateUpdate(StateUpdateNotification::turn_ended(
            "s1".into(),
            stop_reason.into(),
            error,
        ))
    }

    fn wire(event: Option<Event>) -> Option<serde_json::Value> {
        event.map(|event| match event.into_envelope().expect("encodes") {
            Envelope::Notification { method, params } => {
                json!({"method": method, "params": params})
            }
            other => panic!("not a notification: {other:?}"),
        })
    }

    fn state(state: &str) -> serde_json::Value {
        json!({
            "method": "session/update",
            "params": {"sessionId": "s1", "update": {"sessionUpdate": "state_update", "state": state}},
        })
    }

    #[test]
    fn a_turn_reads_running_then_requires_action_then_running() {
        let mut follower = StateFollower::default();
        let heard: Vec<_> = [
            changed(SessionState::Running),
            changed(SessionState::RequiresAction),
            changed(SessionState::Running),
        ]
        .iter()
        .map(|event| wire(follower.follow(event)))
        .collect();
        assert_eq!(
            heard,
            [
                Some(state("running")),
                Some(state("requires_action")),
                Some(state("running")),
            ]
        );
    }

    #[test]
    fn a_published_turn_end_is_not_followed_by_a_second_idle() {
        let mut follower = StateFollower::default();
        follower.follow(&changed(SessionState::Running));
        assert!(follower.follow(&ended("cancelled", None)).is_none());
        assert!(follower.follow(&changed(SessionState::Idle)).is_none());
        assert_eq!(
            wire(follower.follow(&changed(SessionState::Running))),
            Some(state("running"))
        );
    }

    #[test]
    fn an_unchanged_state_or_a_first_idle_row_sends_nothing() {
        let mut follower = StateFollower::default();
        assert!(follower.follow(&changed(SessionState::Asleep)).is_none());
        assert!(follower.follow(&changed(SessionState::Idle)).is_none());
        assert!(follower.follow(&changed(SessionState::Running)).is_some());
        assert!(follower.follow(&changed(SessionState::Running)).is_none());
    }

    #[test]
    fn a_row_stating_no_state_moves_no_state_update() {
        let mut follower = StateFollower::default();
        follower.follow(&changed(SessionState::Running));
        let Event::SessionChanged(mut unknown) = changed(SessionState::Idle) else {
            unreachable!("a row");
        };
        unknown.session.uniji.state = None;
        assert!(follower.follow(&Event::SessionChanged(unknown)).is_none());
        assert_eq!(
            wire(follower.follow(&changed(SessionState::Idle))),
            Some(state("idle"))
        );
    }

    #[test]
    fn a_session_that_goes_idle_without_a_turn_end_reads_idle_with_no_stop_reason() {
        let mut follower = StateFollower::default();
        follower.follow(&changed(SessionState::Running));
        assert_eq!(
            wire(follower.follow(&changed(SessionState::Lost))),
            Some(state("idle"))
        );
    }

    #[test]
    fn only_an_ask_blocking_a_running_turn_requires_action() {
        assert_eq!(bound_status(true, true), SessionState::RequiresAction);
        assert_eq!(bound_status(true, false), SessionState::Idle);
        assert_eq!(bound_status(false, true), SessionState::Running);
        assert_eq!(bound_status(false, false), SessionState::Idle);
    }

    #[test]
    fn a_background_ask_reads_as_needs_user_unless_the_agent_said_why() {
        assert_eq!(needs_user(None, true).as_deref(), Some(BACKGROUND_ASK));
        assert_eq!(needs_user(None, false), None);
        assert_eq!(
            needs_user(Some("merge".into()), true).as_deref(),
            Some("merge")
        );
    }
}
