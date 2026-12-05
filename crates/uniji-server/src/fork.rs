//! Which `session/fork` a session admits.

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

#[cfg(test)]
mod tests {
    use uniji_protocol::envelope::error_code;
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
        result.is_err_and(|error| error.code == error_code::FORK_UNSUPPORTED)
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
}
