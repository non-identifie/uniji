//! What a push says once the phone decrypts it.

use serde::Serialize;
use uniji_protocol::{push::PushEvent, session::SessionId};

use super::ask::{Ask, Waits};
use super::cipher;
use super::tracker::Observation;

/// The push service's ciphertext budget, beside its 4 KB APNs payload: the Worker's
/// envelope with the longest `daemonId` and `collapseId` takes the rest.
/// The push service holds the same limit.
pub(super) const MAX_CIPHERTEXT_CHARS: usize = 3400;
const MAX_TITLE_BYTES: usize = 256;
const ELLIPSIS: char = '…';

/// What the session says, read beside its status for the push it may owe.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Said {
    pub(crate) title: String,
    pub(crate) headline: Option<String>,
    pub(crate) last_error: Option<String>,
    /// The ask that has waited longest, `None` when the session takes a prompt.
    pub(crate) ask: Option<Waits>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Detail {
    pub(crate) session_id: SessionId,
    pub(crate) title: String,
    /// Empty leaves the phone's localized line for the event.
    pub(crate) body: String,
    /// Of `needsUser` alone, as `takes_prompt` is, and never beside it.
    #[serde(skip_serializing_if = "Option::is_none")]
    ask: Option<Ask>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    takes_prompt: bool,
}

impl Detail {
    pub(super) fn of(event: &PushEvent, observation: &Observation) -> Self {
        let said = &observation.said;
        let body = match event {
            PushEvent::NeedsUser => said
                .ask
                .as_ref()
                .and_then(|waits| waits.words.as_ref())
                .or(observation.needs_user.as_ref()),
            PushEvent::Finished => said.headline.as_ref(),
            PushEvent::Failed => said.last_error.as_ref(),
            _ => None,
        };
        let needs_user = *event == PushEvent::NeedsUser;
        Self {
            session_id: observation.session_id.clone(),
            title: said.title.clone(),
            body: body.cloned().unwrap_or_default(),
            ask: said
                .ask
                .as_ref()
                .filter(|_| needs_user)
                .map(|waits| waits.ask.clone()),
            takes_prompt: needs_user && said.ask.is_none(),
        }
    }

    /// The JSON the phone decrypts. What does not fit whole drops what `ask` holds, then has its
    /// body and its title shortened until the record fits [`MAX_CIPHERTEXT_CHARS`]; `None` when not even the bare id fits.
    pub(super) fn plaintext(mut self) -> Option<Vec<u8>> {
        shorten(&mut self.title, MAX_TITLE_BYTES);
        loop {
            let json = serde_json::to_vec(&self).ok()?;
            let over = cipher::ciphertext_chars(json.len()).saturating_sub(MAX_CIPHERTEXT_CHARS);
            if over == 0 {
                return Some(json);
            }
            let cut = over * 3 / 4 + ELLIPSIS.len_utf8();
            if self.ask.as_ref().is_some_and(|ask| *ask != Ask::default()) {
                self.ask = Some(Ask::default());
            } else if !self.body.is_empty() {
                cut_down(&mut self.body, cut);
            } else if !self.title.is_empty() {
                cut_down(&mut self.title, cut);
            } else {
                return None;
            }
        }
    }
}

/// Always shortens, so the loop above ends: by at most half, since an escaped
/// character costs the JSON more than its bytes, and to nothing once only the ellipsis
/// would be left.
fn cut_down(text: &mut String, by: usize) {
    let keep = text.len() - by.min(text.len() / 2).max(1);
    if keep <= ELLIPSIS.len_utf8() {
        text.clear();
    } else {
        shorten(text, keep);
    }
}

fn shorten(text: &mut String, max: usize) {
    if text.len() <= max {
        return;
    }
    let mut end = max.saturating_sub(ELLIPSIS.len_utf8());
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text.truncate(end);
    text.push(ELLIPSIS);
}

#[cfg(test)]
mod tests {
    use uniji_protocol::session::SessionState;

    use super::*;

    fn said() -> Said {
        Said {
            title: "Fix the parser".to_string(),
            headline: Some("Opened PR #57".to_string()),
            last_error: Some("credential expired".to_string()),
            ask: Some(Waits {
                words: Some("Run cargo build".to_string()),
                ..Waits::default()
            }),
        }
    }

    fn observed(said: &Said) -> Observation {
        Observation {
            session_id: "s".to_string(),
            status: SessionState::Idle,
            upkeep: false,
            background_open: false,
            failed: false,
            set_aside: false,
            notify: true,
            unattended: false,
            needs_user: Some("PR #57 is green".to_string()),
            silenced: false,
            last_prompt_at: None,
            oldest_ask: None,
            said: said.clone(),
        }
    }

    fn body(event: &PushEvent, said: &Said) -> String {
        Detail::of(event, &observed(said)).body
    }

    #[test]
    fn each_event_says_what_the_design_names() {
        let said = said();
        assert_eq!(body(&PushEvent::NeedsUser, &said), "Run cargo build");
        let no_ask = Said {
            ask: None,
            ..said.clone()
        };
        assert_eq!(body(&PushEvent::NeedsUser, &no_ask), "PR #57 is green");
        assert_eq!(body(&PushEvent::Finished, &said), "Opened PR #57");
        assert_eq!(body(&PushEvent::Failed, &said), "credential expired");
        assert_eq!(body(&PushEvent::Lost, &said), "");
    }

    fn command(command: &str) -> Waits {
        Waits {
            words: Some(command.to_string()),
            ask: Ask::Command {
                permission_id: "perm-1".to_string(),
                command: command.to_string(),
                options: Vec::new(),
            },
        }
    }

    fn sent(event: &PushEvent, said: &Said) -> serde_json::Value {
        let plaintext = Detail::of(event, &observed(said))
            .plaintext()
            .expect("fits");
        assert!(cipher::ciphertext_chars(plaintext.len()) <= MAX_CIPHERTEXT_CHARS);
        serde_json::from_slice(&plaintext).expect("JSON")
    }

    #[test]
    fn needs_user_says_the_ask_or_that_it_takes_a_prompt_and_no_other_event_does() {
        let asking = said();
        let idle = Said {
            ask: None,
            ..said()
        };
        let detail = sent(&PushEvent::NeedsUser, &asking);
        assert_eq!(detail["ask"], serde_json::json!({}));
        assert!(detail.get("takesPrompt").is_none(), "{detail}");

        let detail = sent(&PushEvent::NeedsUser, &idle);
        assert_eq!(detail["takesPrompt"], true);
        assert!(detail.get("ask").is_none(), "{detail}");

        for event in [PushEvent::Finished, PushEvent::Failed, PushEvent::Lost] {
            for said in [&asking, &idle] {
                let detail = sent(&event, said);
                assert!(detail.get("ask").is_none(), "{detail}");
                assert!(detail.get("takesPrompt").is_none(), "{detail}");
            }
        }
    }

    #[test]
    fn an_ask_that_does_not_fit_whole_is_emptied_before_the_body_is_cut() {
        let asking = |bytes: usize| {
            let said = Said {
                ask: Some(command(&"x".repeat(bytes))),
                ..said()
            };
            sent(&PushEvent::NeedsUser, &said)
        };
        let whole = asking(1000);
        assert_eq!(whole["ask"]["command"], "x".repeat(1000));
        assert_eq!(whole["body"], "x".repeat(1000));

        let emptied = asking(2000);
        assert_eq!(emptied["ask"], serde_json::json!({}));
        assert_eq!(emptied["body"], "x".repeat(2000));

        let cut = asking(4000);
        assert_eq!(cut["ask"], serde_json::json!({}));
        assert!(cut["body"].as_str().expect("a body").ends_with(ELLIPSIS));
    }

    #[test]
    fn the_longest_detail_still_fits_the_ciphertext_budget() {
        let longest = Said {
            title: "\u{1F600}\"\u{0}".repeat(4000),
            headline: Some("é\"\\\u{1}\u{1F600}".repeat(20_000)),
            ..Said::default()
        };
        let detail = Detail::of(
            &PushEvent::Finished,
            &Observation {
                session_id: "claude:1:session".repeat(16),
                ..observed(&longest)
            },
        );
        let plaintext = detail.plaintext().expect("fits");
        assert!(cipher::ciphertext_chars(plaintext.len()) <= MAX_CIPHERTEXT_CHARS);

        let read: serde_json::Value = serde_json::from_slice(&plaintext).expect("JSON");
        let title = read["title"].as_str().expect("a title");
        assert!(title.len() <= MAX_TITLE_BYTES && title.ends_with(ELLIPSIS));
        assert!(read["body"].as_str().expect("a body").ends_with(ELLIPSIS));
    }

    #[test]
    fn a_short_detail_is_sent_whole() {
        let plaintext = Detail::of(&PushEvent::Finished, &observed(&said()))
            .plaintext()
            .expect("fits");
        assert_eq!(
            plaintext,
            br#"{"sessionId":"s","title":"Fix the parser","body":"Opened PR #57"}"#
        );
    }

    #[test]
    fn an_escape_heavy_id_and_title_still_end_within_the_budget() {
        let heavy = Said {
            title: "\u{1}".repeat(256),
            headline: Some("x".repeat(10)),
            ..Said::default()
        };
        let detail = Detail::of(
            &PushEvent::Finished,
            &Observation {
                session_id: "\u{1}".repeat(180),
                ..observed(&heavy)
            },
        );
        let plaintext = detail.plaintext().expect("the id alone fits");
        assert!(cipher::ciphertext_chars(plaintext.len()) <= MAX_CIPHERTEXT_CHARS);
        let read: serde_json::Value = serde_json::from_slice(&plaintext).expect("JSON");
        assert_eq!(read["body"], "");
    }

    #[test]
    fn an_id_too_long_for_any_detail_sends_none() {
        let detail = Detail::of(
            &PushEvent::Finished,
            &Observation {
                session_id: "\u{1}".repeat(1000),
                ..observed(&said())
            },
        );
        assert_eq!(detail.plaintext(), None);
    }
}
