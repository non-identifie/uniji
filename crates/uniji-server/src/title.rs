//! What `session/set_title` accepts as a title, and what it answers.

use std::collections::HashMap;

use tokio::sync::{Mutex, MutexGuard};

use uniji_protocol::envelope::RpcError;
use uniji_protocol::session::{
    SetSessionTitleRequest, SetSessionTitleResponse, is_generated_title,
};

use crate::backend::Reply;

pub(crate) use uniji_protocol::session::TITLE_LIMIT as LIMIT;

/// The title trimmed, or the refusal a rename answers.
///
/// # Errors
///
/// [`RpcError::title_empty`] for a blank title, [`RpcError::title_too_long`] past the limit.
pub fn checked(title: &str) -> Result<&str, RpcError> {
    let title = title.trim();
    if title.is_empty() {
        return Err(RpcError::title_empty());
    }
    if title.chars().count() > LIMIT {
        return Err(RpcError::title_too_long(LIMIT));
    }
    Ok(title)
}

/// The answer to a title a backend has stored: the title itself, as ACP's draft has it.
///
/// # Errors
///
/// An internal error when the answer cannot be serialised.
pub fn persisted(title: &str) -> Reply {
    serde_json::to_value(SetSessionTitleResponse::new(title.to_string()))
        .map_err(|error| RpcError::internal_error(error.to_string()))
}

/// The titles a person set through this server, so a generated title leaves them.
///
/// Held for the server's run: no backend records who set a title, so one set in the
/// backend's own client, or before a restart, is not known as a person's.
#[derive(Debug, Default)]
pub struct PersonTitles(Mutex<HashMap<String, String>>);

impl PersonTitles {
    /// Hold it across the backend's write, from [`HeldTitles::kept`] to
    /// [`HeldTitles::record`], or a generated title can land after a person's.
    pub async fn lock(&self) -> HeldTitles<'_> {
        HeldTitles(self.0.lock().await)
    }
}

/// Every other rename waits until this is dropped.
#[derive(Debug)]
pub struct HeldTitles<'a>(MutexGuard<'a, HashMap<String, String>>);

impl HeldTitles<'_> {
    /// The answer to a generated title for a session a person titled: their title, unsent.
    #[must_use]
    pub fn kept(&self, request: &SetSessionTitleRequest) -> Option<Reply> {
        if !is_generated_title(request) {
            return None;
        }
        self.0
            .get(request.session_id.0.as_ref())
            .map(|title| persisted(title))
    }

    /// Notes a title the backend stored; only a person's is held.
    pub fn record(&mut self, request: &SetSessionTitleRequest, title: &str) {
        if !is_generated_title(request) {
            self.0
                .insert(request.session_id.0.to_string(), title.to_string());
        }
    }
}

#[cfg(test)]
mod tests {
    use uniji_protocol::envelope::error_code;
    use uniji_protocol::session::generated_title;

    use super::*;

    #[test]
    fn a_title_is_trimmed() {
        assert_eq!(
            checked("  Fix the parser \n").expect("accepted"),
            "Fix the parser"
        );
    }

    #[test]
    fn an_empty_or_blank_title_is_refused() {
        for title in ["", "   \t"] {
            let refused = checked(title).expect_err("refused");
            assert_eq!(refused.code, error_code::INVALID_PARAMS);
            assert_eq!(refused.reason(), Some("titleEmpty"));
        }
    }

    #[test]
    fn the_limit_counts_characters_not_bytes() {
        let at_limit = "é".repeat(LIMIT);
        assert!(checked(&at_limit).is_ok());

        let over = "é".repeat(LIMIT + 1);
        assert_eq!(
            checked(&over).expect_err("refused").reason(),
            Some("titleTooLong")
        );
        assert_eq!(
            checked(&over).expect_err("refused").code,
            error_code::INVALID_PARAMS
        );
    }

    fn request(title: &str, generated: bool) -> SetSessionTitleRequest {
        let request = SetSessionTitleRequest::new("s".to_string(), title.to_string());
        if generated {
            generated_title(request)
        } else {
            request
        }
    }

    #[tokio::test]
    async fn a_generated_title_passes_until_a_person_titles_the_session() {
        let titles = PersonTitles::default();
        let mut held = titles.lock().await;
        let generated = request("Named itself", true);
        assert!(held.kept(&generated).is_none());
        held.record(&generated, "Named itself");
        assert!(held.kept(&generated).is_none());

        held.record(&request("Mine", false), "Mine");
        let kept = held.kept(&generated).expect("the person's title is kept");
        assert_eq!(
            kept.expect("answered"),
            serde_json::json!({"title": "Mine"})
        );
    }

    #[tokio::test]
    async fn a_persons_title_always_passes_and_replaces_theirs() {
        let titles = PersonTitles::default();
        let mut held = titles.lock().await;
        held.record(&request("Mine", false), "Mine");
        assert!(held.kept(&request("Mine again", false)).is_none());

        held.record(&request("Again", false), "Again");
        let kept = held.kept(&request("Generated", true)).expect("kept");
        assert_eq!(
            kept.expect("answered"),
            serde_json::json!({"title": "Again"})
        );
    }

    #[tokio::test]
    async fn a_generated_title_waits_for_a_persons_write_in_flight() {
        let titles = PersonTitles::default();
        let mut person = titles.lock().await;
        let generated = titles.lock();
        tokio::pin!(generated);
        let early = tokio::time::timeout(std::time::Duration::from_millis(20), &mut generated);
        assert!(
            early.await.is_err(),
            "checked before the person's write ended"
        );

        person.record(&request("Mine", false), "Mine");
        drop(person);
        let kept = generated.await.kept(&request("Generated", true));
        assert_eq!(
            kept.expect("kept").expect("answered"),
            serde_json::json!({"title": "Mine"})
        );
    }
}
