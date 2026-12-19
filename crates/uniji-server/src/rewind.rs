//! A rewind's admission, which sessions can rewind and how far, and the prompt a cursor
//! rewinds before.

use agent_client_protocol::schema::MaybeUndefined;
use uniji_protocol::envelope::RpcError;
use uniji_protocol::meta::{self, key};
use uniji_protocol::session::{
    CursorId, CursorUpdate, RewindCapability, RewindDuringTurn, RewindMode, RewindRequest,
    RewindSessionRequest, SessionRewindMeta, cursor_prompt,
};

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

/// The prompt `cursor` lies before.
///
/// # Errors
///
/// `no_fork_point` for a cursor no Uniji server mints.
pub(crate) fn prompt_at(cursor: &CursorId) -> Result<&str, RpcError> {
    cursor_prompt(&cursor.0)
        .ok_or_else(|| RpcError::no_fork_point(format!("no cursor {cursor}"), None))
}

/// The rewind ACP's `params` ask for: before the prompt their cursor lies before, of the
/// conversation unless Uniji's member names another mode.
///
/// # Errors
///
/// `no_fork_point` for a cursor no Uniji server mints.
pub fn at_cursor(params: &RewindSessionRequest) -> Result<RewindRequest, RpcError> {
    let asked: SessionRewindMeta =
        meta::get(params.meta.as_ref(), key::SESSION_REWIND).unwrap_or_default();
    Ok(RewindRequest {
        session_id: params.session_id.to_string(),
        message_id: prompt_at(&params.cursor_id)?.to_owned(),
        mode: asked.mode.unwrap_or(RewindMode::Conversation),
    })
}

/// Takes `capabilities.rewind` off a cursor, for a client that did not declare `session.rewind`.
pub(crate) fn withhold(cursor: &mut CursorUpdate) {
    if let MaybeUndefined::Value(capabilities) = &mut cursor.capabilities {
        capabilities.rewind = None;
    }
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
        result.is_err_and(|error| error.is_rewind_unsupported())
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
