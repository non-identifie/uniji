//! The session a client names as a message's sender: it gives only an id, and a
//! server that keeps senders vouches for the title from its own session list.
//! The protocol specification's *Transcript* page, § Messages from another session,
//! states the rules.

use serde::{Deserialize, Serialize};
use uniji_protocol::RpcError;
use uniji_protocol::prompt::{PromptRequest, named_sender};
use uniji_protocol::session::SessionId;

/// The session whose agent sent a prompt, as the server vouches for it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Sender {
    /// The sending session.
    pub session_id: SessionId,
    /// The sending session's title, when the server knows one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
}

/// The session `_meta["sh.uniji/prompt"].sender` names on a prompt.
#[must_use]
pub fn named_on_prompt(params: &PromptRequest) -> Option<SessionId> {
    named_sender(params.meta.as_ref())
}

/// `listed_title` is the sender's row title as the server lists it, empty for
/// an untitled row, and `None` when it lists no such session.
///
/// # Errors
///
/// `INVALID_PARAMS` for a session the server does not list.
pub fn vouch(session_id: SessionId, listed_title: Option<String>) -> Result<Sender, RpcError> {
    let title = listed_title.ok_or_else(|| {
        RpcError::invalid_params(format!(
            "the sender {session_id} is not in the session list"
        ))
    })?;
    Ok(Sender {
        session_id,
        title: Some(title).filter(|title| !title.is_empty()),
    })
}

#[cfg(test)]
mod tests {
    use uniji_protocol::prompt::{PromptRequestExt, name_sender};

    use super::*;

    #[test]
    fn a_listed_sender_carries_the_servers_title() {
        let sender = vouch("a1".into(), Some("Fix login".into())).unwrap();
        assert_eq!(sender.session_id, "a1");
        assert_eq!(sender.title.as_deref(), Some("Fix login"));
    }

    #[test]
    fn an_untitled_sender_omits_the_title() {
        assert_eq!(vouch("a1".into(), Some(String::new())).unwrap().title, None);
    }

    #[test]
    fn an_unlisted_sender_is_refused_as_invalid_params() {
        let refused = vouch("gone".into(), None).unwrap_err();
        assert_eq!(
            refused,
            RpcError::invalid_params("the sender gone is not in the session list")
        );
    }

    #[test]
    fn the_sender_is_read_off_a_prompt() {
        let mut prompt = PromptRequest::text("b1", "hi");
        assert_eq!(named_on_prompt(&prompt), None);
        name_sender(&mut prompt.meta, "a1".into());
        assert_eq!(named_on_prompt(&prompt).as_deref(), Some("a1"));
    }
}
