//! What a session asks of a person, and whether they put it aside.
//! Specified in the session-setup protocol page, § Dismissing a request.

use uniji_protocol::entry::EntryId;
use uniji_protocol::session::AttentionRequest;

/// What an agent, or a review, asks of a person.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Request {
    /// The row's `needsUser`.
    pub reason: String,
    /// Markdown to read before acting.
    pub details: Option<String>,
}

impl Request {
    /// A request read from `reason` alone when it carries no `details`.
    #[must_use]
    pub fn new(reason: impl Into<String>, details: Option<String>) -> Self {
        Self {
            reason: reason.into(),
            details,
        }
    }
}

/// Where a session's request stands. An entry id is the transcript's last when the call
/// came, `0` for none; it is live state, and a restart reads it as `0`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Attention {
    /// Nobody is awaited.
    #[default]
    Quiet,
    /// A person is awaited.
    Requested {
        /// What is asked.
        request: Request,
        /// Where the transcript stood at the call.
        after: EntryId,
    },
    /// A person put this reason aside, and has not written since.
    Dismissed {
        /// The reason put aside.
        reason: String,
        /// Set while the last call repeated the reason, which showed nothing.
        silenced_after: Option<EntryId>,
    },
}

impl Attention {
    /// The request a person has not dismissed.
    #[must_use]
    pub fn request(&self) -> Option<&Request> {
        match self {
            Self::Requested { request, .. } => Some(request),
            Self::Quiet | Self::Dismissed { .. } => None,
        }
    }

    /// The open request's reason.
    #[must_use]
    pub fn reason(&self) -> Option<&str> {
        self.request().map(|request| request.reason.as_str())
    }

    /// The reason a person put aside.
    #[must_use]
    pub fn dismissed(&self) -> Option<&str> {
        match self {
            Self::Dismissed { reason, .. } => Some(reason),
            Self::Quiet | Self::Requested { .. } => None,
        }
    }

    /// Whether the agent's last word was a request the person had put aside.
    pub(crate) fn is_silenced(&self) -> bool {
        matches!(
            self,
            Self::Dismissed {
                silenced_after: Some(_),
                ..
            }
        )
    }

    /// The transcript's last entry when the agent last called, if that call still stands.
    pub(crate) fn called_after(&self) -> Option<EntryId> {
        match self {
            Self::Quiet => None,
            Self::Requested { after, .. } => Some(*after),
            Self::Dismissed { silenced_after, .. } => *silenced_after,
        }
    }

    /// Raises `request`, or answers `false` when the person already put its reason aside.
    pub(crate) fn raise(&mut self, request: Request, after: EntryId) -> bool {
        if let Self::Dismissed {
            reason,
            silenced_after,
        } = self
            && *reason == request.reason
        {
            *silenced_after = Some(after);
            return false;
        }
        *self = Self::Requested { request, after };
        true
    }

    /// Ends the last call's effect, keeping a dismissal. Answers whether a request was open.
    pub(crate) fn withdraw(&mut self) -> bool {
        match self {
            Self::Quiet => false,
            Self::Requested { .. } => {
                *self = Self::Quiet;
                true
            }
            Self::Dismissed { silenced_after, .. } => {
                *silenced_after = None;
                false
            }
        }
    }

    /// Puts the open request aside when `reason` is its own. Answers whether it was.
    pub(crate) fn dismiss(&mut self, reason: &str) -> bool {
        if self.reason() != Some(reason) {
            return false;
        }
        *self = Self::Dismissed {
            reason: reason.to_string(),
            silenced_after: None,
        };
        true
    }

    /// Forgets a dismissal once the person writes. Answers whether there was one.
    pub(crate) fn person_wrote(&mut self) -> bool {
        let held = self.dismissed().is_some();
        if held {
            *self = Self::Quiet;
        }
        held
    }

    /// What a session file's last `needs_user` record leaves standing.
    pub(crate) fn stored(
        reason: Option<String>,
        details: Option<String>,
        dismissed: Option<String>,
    ) -> Self {
        match (reason, dismissed) {
            (Some(reason), _) => Self::Requested {
                request: Request::new(reason, details),
                after: 0,
            },
            (None, Some(reason)) => Self::Dismissed {
                reason,
                silenced_after: None,
            },
            (None, None) => Self::Quiet,
        }
    }

    /// The row's `attention`.
    pub(crate) fn on_row(&self) -> Option<AttentionRequest> {
        let mut row = AttentionRequest::default();
        row.details.clone_from(&self.request()?.details);
        Some(row)
    }
}
