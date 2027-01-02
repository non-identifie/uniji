//! What `session/set_title` accepts as a title, and what it answers.

use std::collections::HashMap;

use tokio::sync::{Mutex, MutexGuard};

use uniji_protocol::envelope::RpcError;
use uniji_protocol::session::{
    NewSessionRequest, SetSessionTitleRequest, SetSessionTitleResponse, is_generated_title,
};

use crate::backend::{Reply, encoded};

pub use uniji_protocol::session::TITLE_LIMIT as LIMIT;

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

/// The title a `session/new` names its session with, trimmed and cut to `limit`, so a long one
/// never refuses the start. Absent or blank is none.
///
/// `limit` counts UTF-16 units, never fewer than the characters, since a backend may count either.
///
/// # Errors
///
/// `INVALID_PARAMS` when the title is not text.
pub fn asked(request: &NewSessionRequest, limit: usize) -> Result<Option<String>, RpcError> {
    let title = uniji_protocol::daemon::asked_title(request)
        .map_err(|error| RpcError::invalid_params(format!("a session title is text: {error}")))?;
    Ok(title
        .map(|title| cut(title.trim(), limit).trim_end().to_string())
        .filter(|title| !title.is_empty()))
}

fn cut(title: &str, limit: usize) -> &str {
    let mut units = 0;
    let end = title.char_indices().find_map(|(at, character)| {
        units += character.len_utf16();
        (units > limit).then_some(at)
    });
    &title[..end.unwrap_or(title.len())]
}

/// Renames a session just started to the title its start asked for, where the backend's create
/// takes none. A refused rename leaves the session started under the backend's own title.
pub async fn give(
    session_id: &str,
    title: Option<String>,
    rename: impl AsyncFnOnce(SetSessionTitleRequest) -> Reply,
) {
    let Some(title) = title else { return };
    let request = SetSessionTitleRequest::new(session_id.to_string(), title);
    if let Err(error) = rename(request).await {
        tracing::warn!(session = %session_id, %error, "started a session without the title asked for");
    }
}

/// The answer to a title a backend has stored: the title itself, as ACP's draft has it.
///
/// # Errors
///
/// An internal error when the answer cannot be serialised.
pub fn persisted(title: &str) -> Reply {
    encoded(&SetSessionTitleResponse::new(title.to_string()))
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

    /// Notes the title a session was started with, which is a person's.
    pub async fn started_with(&self, session_id: &str, title: Option<String>) {
        if let Some(title) = title {
            self.0.lock().await.insert(session_id.to_string(), title);
        }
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

    fn start(title: &str) -> NewSessionRequest {
        uniji_protocol::daemon::titled(NewSessionRequest::default(), Some(title.to_string()))
    }

    #[test]
    fn a_start_without_a_title_or_with_a_blank_one_asks_for_none() {
        for request in [NewSessionRequest::default(), start(" \t")] {
            assert_eq!(asked(&request, LIMIT).expect("read"), None);
        }
    }

    #[test]
    fn a_start_title_is_trimmed_and_cut_to_the_limit_in_utf_16_units() {
        let asked = |title: &str| asked(&start(title), 4).expect("read");
        assert_eq!(asked("  abcd "), Some("abcd".to_string()));
        assert_eq!(asked("abcde"), Some("abcd".to_string()));
        assert_eq!(asked("abc de"), Some("abc".to_string()));
        assert_eq!(asked("a🐛🐛"), Some("a🐛".to_string()));
    }

    #[test]
    fn a_start_title_that_is_not_text_is_refused() {
        let request: NewSessionRequest =
            serde_json::from_value(serde_json::json!({"_meta": {"sh.uniji/daemon": {"title": 4}}}))
                .expect("a request");
        let refused = asked(&request, LIMIT).expect_err("refused");
        assert_eq!(refused.code, error_code::INVALID_PARAMS);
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
