//! Which `session/fork` a session admits, and the prompt a cursor forks before.

use uniji_protocol::envelope::RpcError;
use uniji_protocol::session::{ForkCapability, ForkHistory, ForkSessionRequest};

/// Refuses before the backend is asked, so a refused fork sends it nothing.
///
/// # Errors
///
/// `fork_unsupported` when `grant` names no fork history, or names only a context fork and
/// the request carries no prompt.
pub fn admit(params: &ForkSessionRequest, grant: Option<&ForkCapability>) -> Result<(), RpcError> {
    let Some(grant) = grant.filter(|grant| !grant.history.is_empty()) else {
        return Err(RpcError::fork_unsupported(
            &params.session_id,
            "it grants no fork",
        ));
    };
    let carries_without_prompt = grant
        .history
        .iter()
        .any(|history| matches!(history, ForkHistory::Verbatim | ForkHistory::Summary));
    if !carries_without_prompt && !params.prompted() {
        return Err(RpcError::fork_unsupported(
            &params.session_id,
            "a context fork needs a prompt",
        ));
    }
    Ok(())
}

/// `params` with the prompt its cursor lies before as Uniji's `messageId`.
///
/// # Errors
///
/// `no_fork_point` for a cursor no Uniji server mints.
pub fn at_cursor(mut params: ForkSessionRequest) -> Result<ForkSessionRequest, RpcError> {
    let Some(cursor) = params.cursor_id.take() else {
        return Ok(params);
    };
    let prompt = crate::rewind::prompt_at(&cursor)?.to_owned();
    Ok(params.with_message_id(prompt))
}

/// `refused`, naming the fork it leaves behind when `deleted`, the cleanup that should have
/// left no session, failed too.
pub fn discarded<T>(refused: RpcError, forked: &str, deleted: Result<T, RpcError>) -> RpcError {
    match deleted {
        Ok(_) => refused,
        Err(left) => RpcError {
            message: format!(
                "{}; the fork {forked} it made is left behind, since deleting it failed: {}",
                refused.message, left.message
            ),
            ..refused
        },
    }
}

#[cfg(test)]
mod tests {
    use uniji_protocol::prompt::ContentBlock;

    use super::*;

    fn fork(prompt: Option<&str>) -> ForkSessionRequest {
        let bare = ForkSessionRequest::new("s".to_string());
        match prompt {
            Some(text) => bare.with_prompt(vec![ContentBlock::from(text)]),
            None => bare,
        }
    }

    fn grant(history: &[ForkHistory]) -> ForkCapability {
        ForkCapability {
            history: history.to_vec(),
        }
    }

    fn refused(result: Result<(), RpcError>) -> bool {
        result.is_err_and(|error| error.is_fork_unsupported())
    }

    #[test]
    fn a_session_granting_no_fork_admits_none() {
        assert!(refused(admit(&fork(Some("go")), None)));
        assert!(refused(admit(&fork(Some("go")), Some(&grant(&[])))));
    }

    #[test]
    fn a_context_fork_is_admitted_only_with_a_prompt() {
        let context = grant(&[ForkHistory::Context]);
        assert!(refused(admit(&fork(None), Some(&context))));
        assert!(refused(admit(
            &fork(None).with_prompt(Vec::new()),
            Some(&context)
        )));
        assert!(admit(&fork(Some("go")), Some(&context)).is_ok());
    }

    #[test]
    fn a_copy_or_a_summary_needs_no_prompt() {
        for history in [ForkHistory::Verbatim, ForkHistory::Summary] {
            assert!(admit(&fork(None), Some(&grant(&[history, ForkHistory::Context]))).is_ok());
        }
    }

    #[test]
    fn a_discarded_fork_keeps_the_refusal_and_names_one_left_behind() {
        let refused = || RpcError::agent_failed("the agent refused", None);
        let kept = discarded(refused(), "f1", Ok(()));
        assert_eq!(kept, refused());

        let left = discarded(
            refused(),
            "f1",
            Err::<(), _>(RpcError::internal_error("delete refused")),
        );
        assert_eq!((left.code, &left.data), (refused().code, &refused().data));
        assert_eq!(
            left.message,
            "the agent refused; the fork f1 it made is left behind, since deleting it failed: \
             delete refused"
        );
    }
}
