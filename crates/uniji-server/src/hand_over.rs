//! The prompts a server has accepted and its backend has not taken yet, so that a
//! `session/cancel` finds them.

use std::sync::{Mutex, MutexGuard, PoisonError};

use uniji_protocol::envelope::RpcError;

/// Every prompt on its way to the backend, oldest first.
#[derive(Debug, Default)]
pub struct HandOvers(Mutex<Held>);

#[derive(Debug, Default)]
struct Held {
    next: u64,
    prompts: Vec<Prompt>,
}

impl Held {
    fn remove(&mut self, id: u64) -> Option<Prompt> {
        let at = self.prompts.iter().position(|prompt| prompt.id == id)?;
        Some(self.prompts.remove(at))
    }
}

#[derive(Debug)]
struct Prompt {
    id: u64,
    session_id: String,
    sent: bool,
    cancelled: bool,
}

impl HandOvers {
    /// Holds a prompt until the returned guard drops.
    pub fn accept(&self, session_id: &str) -> HandOver<'_> {
        let mut held = self.held();
        let id = held.next;
        held.next += 1;
        held.prompts.push(Prompt {
            id,
            session_id: session_id.to_string(),
            sent: false,
            cancelled: false,
        });
        HandOver { of: self, id }
    }

    /// Cancels the session's oldest prompt, whether there is one: withdrawn while unsent, and
    /// otherwise left for [`HandOver::taken`] to report.
    pub fn cancel(&self, session_id: &str) -> bool {
        let mut held = self.held();
        let next = held
            .prompts
            .iter_mut()
            .find(|prompt| prompt.session_id == session_id && (prompt.sent || !prompt.cancelled));
        match next {
            Some(prompt) => {
                prompt.cancelled = true;
                true
            }
            None => false,
        }
    }

    fn held(&self) -> MutexGuard<'_, Held> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// One prompt on its way to the backend.
#[derive(Debug)]
pub struct HandOver<'a> {
    of: &'a HandOvers,
    id: u64,
}

impl HandOver<'_> {
    /// Marks the prompt sent, which no cancel withdraws any more.
    ///
    /// # Errors
    ///
    /// `request_cancelled` when a cancel withdrew it first; it must not be sent.
    pub fn send(&self) -> Result<(), RpcError> {
        let mut held = self.of.held();
        let Some(prompt) = held.prompts.iter_mut().find(|prompt| prompt.id == self.id) else {
            return Ok(());
        };
        if prompt.cancelled {
            return Err(RpcError::request_cancelled(
                "cancelled before the prompt was handed to the agent",
            ));
        }
        prompt.sent = true;
        Ok(())
    }

    /// Ends the hand-over of a prompt the backend took, whether a cancel landed since the send:
    /// the turn it opened is then the caller's to stop.
    #[must_use]
    pub fn taken(self) -> bool {
        let taken = self.of.held().remove(self.id);
        taken.is_some_and(|prompt| prompt.cancelled)
    }
}

impl Drop for HandOver<'_> {
    fn drop(&mut self) {
        self.of.held().remove(self.id);
    }
}

#[cfg(test)]
mod tests {
    use uniji_protocol::envelope::error_code;

    use super::*;

    #[test]
    fn a_cancel_before_the_send_withdraws_the_prompt() {
        let prompts = HandOvers::default();
        let prompt = prompts.accept("s");
        assert!(prompts.cancel("s"));
        let refused = prompt.send().expect_err("withdrawn");
        assert_eq!(refused.code, error_code::REQUEST_CANCELLED);
        assert!(!prompts.cancel("s"), "there is no other to cancel");
    }

    #[test]
    fn a_cancel_after_the_send_is_left_to_the_turn_it_opens() {
        let prompts = HandOvers::default();
        let prompt = prompts.accept("s");
        prompt.send().expect("sent");
        assert!(prompts.cancel("s"));
        assert!(prompt.taken());
        assert!(!prompts.cancel("s"));
    }

    #[test]
    fn a_cancel_takes_the_oldest_prompt_of_its_session_only() {
        let prompts = HandOvers::default();
        let other = prompts.accept("other");
        let first = prompts.accept("s");
        let second = prompts.accept("s");
        assert!(prompts.cancel("s"));
        assert!(first.send().is_err());
        assert!(second.send().is_ok());
        assert!(other.send().is_ok());
    }

    #[test]
    fn a_prompt_that_ended_is_cancelled_by_nothing() {
        let prompts = HandOvers::default();
        drop(prompts.accept("s"));
        assert!(!prompts.cancel("s"));
    }
}
