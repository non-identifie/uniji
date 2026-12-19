//! What the agent gave that ended its turn, read into how the turn ended.

use std::sync::Arc;

use agent_client_protocol::v1::schema::StopReason;
use uniji_protocol::entry::TranscriptEntry;
use uniji_protocol::session::SessionId;

use crate::session_file::{Record, Transcript};
use crate::state::{SessionEntry, SharedState, TurnControl};
use crate::turn_end::{Ending, Settled};

/// A signal from the agent that its turn is over.
#[derive(Debug)]
pub(crate) enum Signal {
    /// Its answer to a prompt, this daemon's or one handed over by the previous daemon.
    Answered(Result<StopReason, agent_client_protocol::Error>),
    /// An `idle` `state_update` closing a turn it started, with what it reported.
    Idle {
        stop_reason: Option<String>,
        error: Option<serde_json::Value>,
    },
    /// A turn it started ended with no reason given: its adapter marked the end, a steer was
    /// missed, or the session's prompts closed.
    Inferred,
    /// A turn it started went quiet for the quiet window. Its open calls keep running, unless a
    /// cancel was sent for it, which settles them even when silence is all that followed.
    Quiet,
}

/// Ends the turn on `turns` as `signal` says; `recorded` as [`crate::turn_end::end`] runs it.
pub(crate) async fn end(
    state: &Arc<SharedState>,
    session_id: &SessionId,
    transcript: &Arc<Transcript>,
    turns: &TurnControl,
    signal: Signal,
    recorded: impl FnOnce(),
) {
    let ending = ending(signal, || turns.ending_cancelled());
    crate::turn_end::end(state, session_id, transcript, turns, ending, recorded).await;
}

/// The restart's signal: the daemon that ran the turn stopped mid-turn, a stop on the client's
/// side that ends it cancelled. Closed as the records restore writes in one batch, since no
/// connection is there for an `idle`.
// docs/protocol/prompt-turn.md § A turn a restart cut off
pub(crate) fn restored(transcript: &[TranscriptEntry]) -> serde_json::Result<Vec<Record>> {
    crate::turn_end::restored(transcript, StopReason::Cancelled)
}

/// The adapter's exit, for one of its sessions, under the session-list lock it already holds:
/// the turn's asks go before any prompt can bind a new agent and raise its own. The turn is
/// closed by [`lost`], once the lock is released.
pub(crate) fn lost_locked(
    state: &SharedState,
    session_id: &str,
    entry: &mut SessionEntry,
    message: &str,
) -> Settled {
    crate::turn_end::settle_locked(state, session_id, entry, message)
}

/// The exit's signal: the agent is gone, so a turn it took fails `AGENT_UNAVAILABLE` for
/// `headline`, after the `lost` row.
// docs/protocol/prompt-turn.md § An agent that exits
pub(crate) async fn lost(
    state: &Arc<SharedState>,
    session_id: &SessionId,
    transcript: &Arc<Transcript>,
    settled: Settled,
    headline: &str,
    stderr: Option<&str>,
) {
    let (recorded, error) = crate::adapter_exit::turn_failure(headline, stderr);
    crate::turn_end::finish(state, session_id, transcript, settled, recorded, error).await;
}

/// `cancelled` answers whether a cancel was sent for the turn. It also records the turn as
/// ending, so it runs only for a signal that names no reason.
// docs/protocol/prompt-turn.md § A turn the agent starts on its own
fn ending(signal: Signal, cancelled: impl FnOnce() -> bool) -> Ending {
    let inferred = |cancelled: bool| {
        if cancelled {
            StopReason::Cancelled
        } else {
            StopReason::EndTurn
        }
    };
    match signal {
        Signal::Answered(outcome) => outcome.into(),
        Signal::Idle { stop_reason, error } => {
            reported(stop_reason.as_deref(), error, || inferred(cancelled()))
        }
        Signal::Inferred => Ending::Stopped(inferred(cancelled())),
        Signal::Quiet if cancelled() => Ending::Stopped(StopReason::Cancelled),
        Signal::Quiet => Ending::WentQuiet,
    }
}

/// Failed for `error`, else the stop reason, or the inferred one when it named none ACP v1
/// defines.
/// <https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#failures>
fn reported(
    stop_reason: Option<&str>,
    error: Option<serde_json::Value>,
    inferred: impl FnOnce() -> StopReason,
) -> Ending {
    if stop_reason == Some("error") {
        return Ending::Failed(
            error
                .and_then(|error| serde_json::from_value(error).ok())
                .unwrap_or_else(|| {
                    agent_client_protocol::Error::internal_error()
                        .data("the agent reported its work failed")
                }),
        );
    }
    Ending::Stopped(
        stop_reason
            .and_then(|reason| serde_json::from_value(serde_json::Value::from(reason)).ok())
            .unwrap_or_else(inferred),
    )
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use agent_client_protocol::v1::schema::StopReason;
    use serde_json::json;

    use super::{Signal, ending};
    use crate::turn_end::Ending;

    /// The ending `signal` reads as, with a cancel sent or not, and whether it read the cancel.
    fn read(signal: Signal, cancel_sent: bool) -> (Ending, bool) {
        let asked = Cell::new(false);
        let ending = ending(signal, || {
            asked.set(true);
            cancel_sent
        });
        (ending, asked.get())
    }

    fn stopped(signal: Signal, cancel_sent: bool) -> StopReason {
        match read(signal, cancel_sent).0 {
            Ending::Stopped(reason) => reason,
            other => panic!("expected a stop, got {other:?}"),
        }
    }

    fn idle(stop_reason: Option<&str>, error: Option<serde_json::Value>) -> Signal {
        Signal::Idle {
            stop_reason: stop_reason.map(str::to_owned),
            error,
        }
    }

    #[test]
    fn an_answer_ends_as_answered_without_reading_the_cancel() {
        let (ending, asked) = read(Signal::Answered(Ok(StopReason::MaxTokens)), true);
        assert!(matches!(ending, Ending::Stopped(StopReason::MaxTokens)));
        assert!(!asked);
        let failure = agent_client_protocol::Error::invalid_params();
        let (ending, asked) = read(Signal::Answered(Err(failure.clone())), true);
        assert!(matches!(ending, Ending::Failed(error) if error.code == failure.code));
        assert!(!asked);
    }

    #[test]
    fn an_idle_naming_its_reason_ends_on_it_without_reading_the_cancel() {
        let (ending, asked) = read(idle(Some("refusal"), None), true);
        assert!(matches!(ending, Ending::Stopped(StopReason::Refusal)));
        assert!(!asked);
    }

    #[test]
    fn an_idle_naming_no_known_reason_ends_as_inferred() {
        for reason in [None, Some("napping")] {
            assert_eq!(stopped(idle(reason, None), false), StopReason::EndTurn);
            assert_eq!(stopped(idle(reason, None), true), StopReason::Cancelled);
        }
    }

    #[test]
    fn an_idle_reporting_an_error_fails_the_turn() {
        let reported = json!({"code": -32603, "message": "the model is overloaded"});
        let (ending, asked) = read(idle(Some("error"), Some(reported)), false);
        assert!(
            matches!(&ending, Ending::Failed(error) if error.message == "the model is overloaded"),
            "{ending:?}"
        );
        assert!(!asked);
        let (ending, _) = read(idle(Some("error"), None), false);
        assert!(
            matches!(&ending, Ending::Failed(error) if error.code == agent_client_protocol::Error::internal_error().code),
            "{ending:?}"
        );
    }

    #[test]
    fn an_inferred_end_is_cancelled_after_a_cancel() {
        assert_eq!(stopped(Signal::Inferred, false), StopReason::EndTurn);
        assert_eq!(stopped(Signal::Inferred, true), StopReason::Cancelled);
    }

    #[test]
    fn a_quiet_turn_goes_quiet_unless_cancelled() {
        assert!(matches!(read(Signal::Quiet, false).0, Ending::WentQuiet));
        assert_eq!(stopped(Signal::Quiet, true), StopReason::Cancelled);
    }
}
