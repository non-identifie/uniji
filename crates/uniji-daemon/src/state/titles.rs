//! Where a session's title came from, and which of several asked for is kept.

/// Who may replace a label: an agent's title replaces any label but one a
/// person gave or the session generated.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum LabelOrigin {
    /// The minted `Session <n>`, which counts as no title.
    #[default]
    Ordinal,
    /// The first line of the first prompt.
    Prompt,
    /// A title the agent volunteered.
    Titled,
    /// A title the session generated for itself, which no agent title replaces.
    Generated,
    /// A name a person gave it, which no agent title replaces.
    Renamed,
}

impl LabelOrigin {
    /// Whether a title from `incoming` replaces one from `self`; the live
    /// session and its replay must agree, or a restart restores another label.
    pub(crate) fn yields_to(self, incoming: Self) -> bool {
        match incoming {
            Self::Renamed => true,
            Self::Generated => self != Self::Renamed,
            Self::Titled => !matches!(self, Self::Renamed | Self::Generated),
            Self::Prompt => self == Self::Ordinal,
            Self::Ordinal => false,
        }
    }

    /// What a hook reads as `title_source`; the minted ordinal has none.
    pub(crate) fn source(self) -> Option<uniji_config::TitleSource> {
        use uniji_config::TitleSource;
        match self {
            Self::Ordinal => None,
            Self::Prompt => Some(TitleSource::Prompt),
            Self::Titled => Some(TitleSource::Agent),
            Self::Generated => Some(TitleSource::Generated),
            Self::Renamed => Some(TitleSource::Person),
        }
    }
}

/// The order a session's titles were asked for or set in, so one still being generated is
/// dropped once a later one has landed. A person's gives way to a person's alone.
#[derive(Clone, Copy, Debug, Default)]
pub struct TitleRequests {
    issued: u64,
    landed: u64,
    persons_landed: u64,
    /// Whether `[sessions] auto-title` is having one generated.
    automatic: bool,
}

impl TitleRequests {
    /// Whether an automatic title may start now, which it then counts as doing until
    /// [`Self::automatic_ended`].
    pub(crate) fn start_automatic(&mut self) -> bool {
        !std::mem::replace(&mut self.automatic, true)
    }

    pub(crate) fn automatic_ended(&mut self) {
        self.automatic = false;
    }

    /// The ticket of a request arriving now.
    pub(crate) fn issue(&mut self) -> u64 {
        self.issued += 1;
        self.issued
    }

    /// Whether the title `ticket` asked for may be set as `origin`'s, which it then counts as.
    pub(crate) fn land(&mut self, ticket: u64, origin: LabelOrigin) -> bool {
        let persons = origin == LabelOrigin::Renamed;
        let overtaken_by = if persons {
            self.persons_landed
        } else {
            self.landed
        };
        if ticket <= overtaken_by {
            return false;
        }
        self.landed = self.landed.max(ticket);
        if persons {
            self.persons_landed = ticket;
        }
        true
    }

    /// Counts a title of `origin` set now, which drops every one being generated that gives
    /// way to it.
    pub(crate) fn set(&mut self, origin: LabelOrigin) {
        let ticket = self.issue();
        self.land(ticket, origin);
    }
}
