//! Which `session/fork` a session admits, and the prompt a cursor forks before.

use uniji_protocol::envelope::RpcError;
use uniji_protocol::session::{ForkCapability, ForkHistory, ForkSessionRequest};

/// Refuses before the backend is asked, so a refused fork sends it nothing.
///
/// # Errors
///
/// `fork_unsupported` when `grant` names no fork history, when it names only a context fork and
/// the request carries no prompt, and for a side chat it does not grant or that carries no
/// prompt. `invalid_params` for a side chat that names a prompt to cut before.
pub fn admit(params: &ForkSessionRequest, grant: Option<&ForkCapability>) -> Result<(), RpcError> {
    let side_chat = params.asks_a_side_chat();
    if side_chat && params.cuts_before_a_prompt() {
        return Err(RpcError::invalid_params(
            "a side chat names its message in sideChat, not a cursorId or a messageId to cut before",
        ));
    }
    let Some(grant) = grant.filter(|grant| !grant.history.is_empty()) else {
        return Err(RpcError::fork_unsupported(
            &params.session_id,
            "it grants no fork",
        ));
    };
    if side_chat && !grant.side_chat {
        return Err(RpcError::fork_unsupported(
            &params.session_id,
            "it serves no side chat",
        ));
    }
    if side_chat && !params.prompted() {
        return Err(RpcError::fork_unsupported(
            &params.session_id,
            "a side chat needs a prompt",
        ));
    }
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
    use uniji_protocol::session::SideChatRequest;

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
            side_chat: false,
        }
    }

    fn serving_side_chats() -> ForkCapability {
        ForkCapability {
            side_chat: true,
            ..grant(&[ForkHistory::Verbatim])
        }
    }

    fn side_chat(prompt: Option<&str>) -> ForkSessionRequest {
        fork(prompt).with_side_chat(SideChatRequest::default())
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
    fn a_side_chat_needs_a_session_that_serves_it_and_a_prompt() {
        let plain = grant(&[ForkHistory::Verbatim]);
        assert!(refused(admit(&side_chat(Some("why?")), Some(&plain))));
        assert!(refused(admit(&side_chat(Some("why?")), None)));
        let serving = serving_side_chats();
        assert!(refused(admit(&side_chat(None), Some(&serving))));
        assert!(admit(&side_chat(Some("why?")), Some(&serving)).is_ok());
    }

    #[test]
    fn a_side_chat_cut_before_a_prompt_is_refused() {
        let serving = serving_side_chats();
        let by_message = side_chat(Some("why?")).with_message_id("m");
        let mut by_cursor = side_chat(Some("why?"));
        by_cursor.cursor_id =
            Some(uniji_protocol::session::prompt_cursor("m", true, &[]).cursor_id);
        let by_cursor = at_cursor(by_cursor).expect("a cursor this server mints");
        for both in [by_message, by_cursor] {
            let error = admit(&both, Some(&serving)).expect_err("refused");
            assert_eq!(error.code, uniji_protocol::error_code::INVALID_PARAMS);
            assert_eq!(error.reason(), None);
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
