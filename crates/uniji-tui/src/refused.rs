//! What the shell says when a backend refuses what it was asked, or a setting
//! could not be kept.

use uniji_client::merge::SessionKey;

use crate::composer::Said;
use crate::secret::LEFT;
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

    /// Takes the answer to a row's action on `session`: a refusal is said after
    /// `not_done`, under the list's header, or over the draft where `session` is
    /// open with no list drawn. Any answer clears the last one over its draft.
    pub fn acted(&mut self, session: &SessionKey, not_done: &str, answer: Result<(), String>) {
        if let Some(draft) = self.drafts.get_mut(session) {
            draft.said.take_if(|said| said.words.starts_with(not_done));
        }
        let Err(reason) = answer else {
            return;
        };
        let words = format!("{not_done}: {reason}");
        if self.open().is_some_and(|open| open.key == *session) && !self.list_drawn() {
            self.list_said.take_if(|said| said.starts_with(not_done));
            self.drafts.entry(session.clone()).or_default().said = Some(Said {
                words,
                failed: true,
            });
        } else {
            self.list_said = Some(words);
        }
    }

    /// What the list says under its header: that keys are held, or what a
    /// row's action or the pin came to.
    pub fn list_said(&self) -> Option<&str> {
        if self.held_with_no_session {
            return Some(LEFT);
        }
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
