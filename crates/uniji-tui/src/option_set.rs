//! Setting one of a session's options, and the pick an agent holds until it is confirmed.

use uniji_client::merge::SessionKey;

use crate::composer::Said;
use crate::shell::{Request, Shell};

/// A pick its agent takes only once the person confirms it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unconfirmed {
    /// The session it was for.
    pub session: SessionKey,
    /// The option's `configId`.
    pub option: String,
    /// The choice's value.
    pub value: String,
    /// What confirming it sends back.
    pub confirm: String,
}

/// Why an option was not set.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum NotSet {
    /// Refused, with the reason.
    Refused(String),
    /// Waiting for the same pick again, with what the agent said.
    Unconfirmed(Unconfirmed, String),
}

impl Shell {
    /// Sets an option, confirming the refusal that asked for this same pick again.
    pub(crate) fn set_choice(&mut self, session: SessionKey, option: String, value: String) {
        let confirm = self
            .unconfirmed
            .take()
            .filter(|asked| {
                asked.session == session && asked.option == option && asked.value == value
            })
            .map(|asked| asked.confirm);
        self.requests.push(Request::SetOption {
            session,
            option,
            value,
            confirm,
        });
    }

    /// Takes the answer to [`Request::SetOption`]: a refusal is said over its
    /// session's draft, and one that asks for a confirmation waits for the same pick again. A
    /// set that took arrives as the session's options.
    pub fn option_set(&mut self, session: &SessionKey, answer: Result<(), NotSet>) {
        let Err(refused) = answer else { return };
        let words = match &refused {
            NotSet::Refused(reason) => format!("Not set: {reason}"),
            NotSet::Unconfirmed(_, reason) => {
                let reason = reason.split_whitespace().collect::<Vec<_>>().join(" ");
                format!("Not set: pick it again to confirm. {reason}")
            }
        };
        if let NotSet::Unconfirmed(asked, _) = refused {
            self.unconfirmed = Some(asked);
        }
        self.drafts.entry(session.clone()).or_default().said = Some(Said {
            words,
            failed: true,
        });
    }
}
