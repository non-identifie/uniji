//! `_sh.uniji/session/rewind`'s admission: which sessions can rewind, and how far.

use uniji_protocol::envelope::RpcError;
use uniji_protocol::session::{RewindCapability, RewindDuringTurn, RewindRequest};

/// Refuses before the backend is asked, so a refused rewind sends it nothing.
///
/// # Errors
///
/// `rewind_unsupported` when `grant` does not list the requested mode; `turn_running` when a turn
/// is `running` that `grant` does not stop.
pub fn admit(
    params: &RewindRequest,
    grant: Option<&RewindCapability>,
    running: bool,
) -> Result<(), RpcError> {
    let Some(grant) = grant.filter(|grant| grant.modes.contains(&params.mode)) else {
        return Err(uniji_protocol::session::rewind_unsupported(
            &params.session_id,
            &params.mode,
        ));
    };
    if running && grant.during_turn != RewindDuringTurn::Stop {
        return Err(RpcError::turn_running(&params.session_id));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use uniji_protocol::envelope::error_code;
    use uniji_protocol::session::RewindMode;

    use super::*;

    fn rewind(mode: RewindMode) -> RewindRequest {
        RewindRequest {
            session_id: "s".to_string(),
            message_id: "m1".to_string(),
            mode,
        }
    }

    fn refused(result: Result<(), RpcError>) -> bool {
        result.is_err_and(|error| error.code == error_code::REWIND_UNSUPPORTED)
    }

    #[test]
    fn a_session_granting_no_rewind_admits_none() {
        assert!(refused(admit(
            &rewind(RewindMode::Conversation),
            None,
            false
        )));
    }

    #[test]
    fn only_a_listed_mode_is_admitted() {
        let grant = RewindCapability {
            modes: vec![RewindMode::Conversation],
            during_turn: uniji_protocol::session::RewindDuringTurn::Stop,
        };
        assert!(admit(&rewind(RewindMode::Conversation), Some(&grant), true).is_ok());
        assert!(refused(admit(
            &rewind(RewindMode::Files),
            Some(&grant),
            false
        )));
        assert!(refused(admit(
            &rewind(RewindMode::Both),
            Some(&grant),
            false
        )));
    }

    #[test]
    fn a_running_turn_refuses_a_rewind_that_does_not_stop_it() {
        for during_turn in [
            RewindDuringTurn::Refuse,
            RewindDuringTurn::Other("ask".to_string()),
        ] {
            let grant = RewindCapability {
                modes: vec![RewindMode::Conversation],
                during_turn,
            };
            let conversation = rewind(RewindMode::Conversation);
            assert!(admit(&conversation, Some(&grant), false).is_ok());
            assert_eq!(
                admit(&conversation, Some(&grant), true)
                    .expect_err("refused")
                    .code,
                error_code::TURN_RUNNING
            );
            assert!(
                refused(admit(&rewind(RewindMode::Files), Some(&grant), true)),
                "the mode is checked before the turn"
            );
        }
    }
}
