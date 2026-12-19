//! What a `session/resume` sends before it answers.

use uniji_protocol::entry::TranscriptEntry;
use uniji_protocol::entry::TranscriptEntryNotification;
use uniji_protocol::envelope::RpcError;
use uniji_protocol::event::Event;
use uniji_protocol::prompt::{StateUpdateNotification, TurnState};
use uniji_protocol::session::{
    CursorUpdate, CursorUpdateNotification, Replay, ReplayCompleteNotification,
    ResumeSessionRequest, SessionId, SessionInfo, SessionState, SessionUsage,
    SessionUsageChangedNotification,
};

/// What a `session/resume` sends before it answers: the session's current
/// state on every resume, after its history when `replayFrom` asks for one.
/// <https://agentclientprotocol.com/protocol/v2/session-setup#current-state-synchronization>
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Replaying {
    /// [`history`], for `replayFrom: {type: "start"}`.
    History,
    /// [`current`] alone, for a resume with no `replayFrom`.
    State,
}

impl Replaying {
    /// # Errors
    ///
    /// `INVALID_PARAMS` for a cursor other than `start`, refused before the
    /// resume does anything.
    pub fn of(resume: &ResumeSessionRequest) -> Result<Self, RpcError> {
        match resume.replay() {
            Replay::Nothing => Ok(Self::State),
            Replay::FromStart => Ok(Self::History),
            Replay::Unsupported => Err(RpcError::invalid_params(
                "replayFrom names a cursor this server does not support",
            )),
        }
    }
}

/// Each entry whole, the cursors before its prompts, then `replay_complete`, then the session's state and its
/// usage when it has a reading: ACP has the current state follow the marker.
/// <https://agentclientprotocol.com/protocol/v2/session-setup#replay-complete>
#[must_use]
pub fn history(
    session_id: &SessionId,
    entries: &[TranscriptEntry],
    cursors: Vec<CursorUpdate>,
    summary: Option<&SessionInfo>,
) -> Vec<Event> {
    let mut events: Vec<Event> = entries
        .iter()
        .map(|entry| {
            Event::TranscriptEntry(TranscriptEntryNotification {
                session_id: session_id.clone(),
                entry: entry.clone(),
            })
        })
        .collect();
    events.extend(cursors.into_iter().map(|cursor| {
        Event::CursorUpdate(CursorUpdateNotification {
            session_id: session_id.clone(),
            cursor,
        })
    }));
    events.push(Event::ReplayComplete(ReplayCompleteNotification {
        session_id: session_id.clone(),
    }));
    if let Some(summary) = summary {
        events.extend(current(session_id, summary));
    }
    events
}

/// The session's state, whole, then its usage when it has a reading, as its row holds them.
#[must_use]
pub fn current(session_id: &SessionId, summary: &SessionInfo) -> Vec<Event> {
    state(session_id, summary.status(), summary.uniji.usage.as_ref())
}

/// The state `state` stands for, whole, then `usage` when there is a reading.
#[must_use]
pub fn state(
    session_id: &SessionId,
    status: &SessionState,
    usage: Option<&SessionUsage>,
) -> Vec<Event> {
    let mut events = vec![Event::StateUpdate(StateUpdateNotification {
        session_id: session_id.clone(),
        state: state_of(status),
        stop_reason: None,
        error: None,
    })];
    if let Some(usage) = usage {
        events.push(Event::SessionUsageChanged(
            SessionUsageChangedNotification {
                session_id: session_id.clone(),
                usage: usage.clone(),
            },
        ));
    }
    events
}

/// Whether `event` only reads the session's state or usage, so that a later [`current`]
/// supersedes it. A turn's completion is not one: the snapshot carries no stop reason or error,
/// and a client closes the turn on it, so only the transcript that records it covers it.
#[must_use]
pub fn is_reading(event: &Event) -> bool {
    match event {
        Event::StateUpdate(params) => params.stop_reason.is_none() && params.error.is_none(),
        Event::SessionUsageChanged(_) => true,
        _ => false,
    }
}

/// The session whose replay already holds `event`: true of its transcript and
/// the cursors in it, its state and its usage, and of nothing a replay leaves out.
#[must_use]
pub fn reflected(event: &Event) -> Option<&SessionId> {
    match event {
        Event::TranscriptEntry(params) => Some(&params.session_id),
        Event::TranscriptAppend(params) => Some(&params.session_id),
        Event::TranscriptUpdate(params) => Some(&params.session_id),
        Event::CursorUpdate(params) => Some(&params.session_id),
        Event::SessionRewound(params) => Some(&params.session_id),
        Event::StateUpdate(params) => Some(&params.session_id),
        Event::SessionUsageChanged(params) => Some(&params.session_id),
        _ => None,
    }
}

/// Idle stands for every status with no foreground work.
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

    use super::*;

    fn entry(id: u64) -> TranscriptEntry {
        serde_json::from_value(json!({
            "id": id, "turn": 0,
            "body": {"sessionUpdate": "_sh.uniji/turn_end", "stopReason": "end_turn"}
        }))
        .unwrap()
    }

    fn row(usage: Option<serde_json::Value>) -> SessionInfo {
        let mut meta = json!({
            "agent": "a", "createdAt": 1, "state": "idle",
            "capabilities": {}, "promptCapabilities": {},
        });
        if let Some(usage) = usage {
            meta["usage"] = usage;
        }
        serde_json::from_value(json!({
            "sessionId": "s1", "title": "t", "_meta": {"sh.uniji/session": meta},
        }))
        .unwrap()
    }

    #[test]
    fn a_history_is_each_entry_whole_then_the_marker_then_state_then_usage() {
        let id: SessionId = "s1".into();
        let summary = row(Some(json!({"used": 1, "size": 2, "measuredAt": 3})));
        let events = history(&id, &[entry(1), entry(2)], Vec::new(), Some(&summary));
        let shape: Vec<_> = events
            .iter()
            .map(|event| match event {
                Event::TranscriptEntry(params) => format!("entry {}", params.entry.id),
                Event::StateUpdate(params) => {
                    format!("state {:?} {:?}", params.state, params.stop_reason)
                }
                Event::SessionUsageChanged(params) => format!("usage {}", params.usage.used),
                Event::ReplayComplete(_) => "replay_complete".to_string(),
                other => format!("{other:?}"),
            })
            .collect();
        assert_eq!(
            shape,
            [
                "entry 1",
                "entry 2",
                "replay_complete",
                "state Idle None",
                "usage 1"
            ]
        );

        let without_usage = history(&id, &[entry(1)], Vec::new(), Some(&row(None)));
        assert!(matches!(without_usage.last(), Some(Event::StateUpdate(_))));

        let empty = history(&id, &[], Vec::new(), None);
        assert!(matches!(empty.as_slice(), [Event::ReplayComplete(_)]));
    }

    #[test]
    fn every_resume_sends_the_state_and_only_start_sends_the_history() {
        let resume = |replay_from: serde_json::Value| -> ResumeSessionRequest {
            let mut params = json!({"sessionId": "s1"});
            if !replay_from.is_null() {
                params["replayFrom"] = replay_from;
            }
            serde_json::from_value(params).unwrap()
        };
        assert_eq!(
            Replaying::of(&resume(serde_json::Value::Null)),
            Ok(Replaying::State)
        );
        assert_eq!(
            Replaying::of(&resume(json!({"type": "start"}))),
            Ok(Replaying::History)
        );
        assert!(Replaying::of(&resume(json!({"type": "later"}))).is_err());

        let id: SessionId = "s1".into();
        let summary = row(Some(json!({"used": 1, "size": 2, "measuredAt": 3})));
        assert!(matches!(
            current(&id, &summary).as_slice(),
            [Event::StateUpdate(_), Event::SessionUsageChanged(_)]
        ));
        assert!(matches!(
            current(&id, &row(None)).as_slice(),
            [Event::StateUpdate(_)]
        ));
    }

    #[test]
    fn a_replay_reflects_the_cursors_and_the_rewinds_before_it() {
        use uniji_protocol::entry::v2;
        use uniji_protocol::session::{SessionRewoundNotification, prompt_cursor};
        for event in [
            Event::CursorUpdate(CursorUpdateNotification {
                session_id: "s1".into(),
                cursor: prompt_cursor("m1", true, &[]),
            }),
            Event::SessionRewound(SessionRewoundNotification {
                session_id: "s1".into(),
                rewound: v2::SessionRewound::new("before:m1"),
            }),
        ] {
            assert_eq!(reflected(&event).map(String::as_str), Some("s1"));
            assert!(!is_reading(&event), "covered with the transcript");
        }
    }

    #[test]
    fn a_permission_is_never_reflected_by_a_replay() {
        let permission: Event = Event::from_notification(
            uniji_protocol::notification::PERMISSION_RESOLVED,
            json!({"sessionId": "s1", "permissionId": "p", "outcome": {"outcome": "cancelled"}}),
        )
        .expect("known")
        .expect("decodes");
        assert_eq!(reflected(&permission), None);
        let state = Event::StateUpdate(StateUpdateNotification::turn_ended(
            "s1".into(),
            "end_turn".into(),
            None,
        ));
        assert_eq!(reflected(&state).map(String::as_str), Some("s1"));
    }
}
