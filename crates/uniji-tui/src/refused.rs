//! What the shell says when a backend refuses what it was asked, or a setting
//! could not be kept.

use uniji_client::merge::SessionKey;

use crate::composer::Said;
use crate::shell::Shell;

const NOT_MARKED_READ: &str = "Not marked read";

impl Shell {
    /// What keeping the pin came to: a refusal is said under the composer,
    /// or under the list's header while the pane draws no composer.
    pub fn pin_kept(&mut self, kept: Result<(), String>) {
        let Err(reason) = kept else {
            return;
        };
        let words = format!("The pin was not kept for the next run: {reason}");
        match self.draft_mut() {
            Some(draft) => {
                draft.said = Some(Said {
                    words,
                    failed: true,
                });
            }
            None => self.list_said = Some(words),
        }
    }

    /// Takes the answer to a row's action: a refusal is said under the list's
    /// header, after `not_done`.
    pub fn acted(&mut self, not_done: &str, answer: Result<(), String>) {
        if let Err(reason) = answer {
            self.list_said = Some(format!("{not_done}: {reason}"));
        }
    }

    /// What the list says under its header about a row's action or the pin.
    pub fn list_said(&self) -> Option<&str> {
        self.list_said.as_deref()
    }

    /// Takes the answer to telling `session`'s backend its turn end was read:
    /// a refusal is said over the session's draft, and cleared by a mark taken.
    pub fn marked_read(&mut self, session: &SessionKey, answer: Result<(), String>) {
        let said = &mut self.drafts.entry(session.clone()).or_default().said;
        match answer {
            Err(reason) => {
                *said = Some(Said {
                    words: format!("{NOT_MARKED_READ}: {reason}"),
                    failed: true,
                });
            }
            Ok(())
                if said
                    .as_ref()
                    .is_some_and(|said| said.words.starts_with(NOT_MARKED_READ)) =>
            {
                *said = None;
            }
            Ok(()) => {}
        }
    }

    /// Takes the answer to [`crate::Request::Cancel`]: a refusal is said over the
    /// session's draft.
    pub fn cancelled(&mut self, session: &SessionKey, answer: Result<(), String>) {
        if let Err(reason) = answer {
            self.drafts.entry(session.clone()).or_default().said = Some(Said {
                words: format!("Not cancelled: {reason}"),
                failed: true,
            });
        }
    }
}
