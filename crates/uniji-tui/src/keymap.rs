//! The keymap: one table of chords, each a shortcut to an action the palette names.
//!
//! The table is provisional. A chord is only ever a shortcut: every [`Action`]
//! is reached by name from the palette, so a chord a terminal cannot send costs
//! nothing but the shortcut.

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

use crate::shell::Pane;

/// Something the client does, named in the palette.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Action {
    /// Opens the palette, or closes it.
    Palette,
    /// Opens the picker a new session starts from.
    NewSession,
    /// Gives the keyboard to the session list's search, or clears and closes it.
    Search,
    /// Lists the archived sessions under the others, or stops listing them.
    Archive,
    /// Brings the session list to the front, or the open session's transcript.
    Sessions,
    /// Keeps the list beside the transcript wherever the window holds both,
    /// or lets it go; where it does not, opens the list as *Open session list* does.
    PinSessions,
    /// Opens the next session that needs the reader, else the next unread one.
    NextWaiting,
    /// Shows more of each turn of the transcript, and the least after the most.
    Level,
    /// Opens the view of the accounts the backends report, or closes it.
    Usage,
    /// Opens the view of the open session's background work, or closes it.
    Background,
    /// Hands the draft to the person's editor, and takes back what it saved.
    EditDraft,
    /// Takes a start that was refused back into the new session's draft.
    RecoverStart,
    /// Stops the open session's running turn, and takes its queued prompt back
    /// into the draft.
    CancelTurn,
    /// Takes the open session's queued prompt back into the draft, ahead of what
    /// was typed since.
    TakeBackQueued,
    /// Gives the keyboard to a field holding the selected session's title.
    RenameSession,
    /// Files the selected session in the archive.
    ArchiveSession,
    /// Brings the selected archived session back to the list.
    RestoreSession,
    /// Opens the choices of the open session's mode, and sets the one picked.
    Mode,
    /// Sets the open session's mode to the choice after the current one, the
    /// first after the last.
    NextMode,
    /// Opens the choices of the open session's model, and sets the one picked.
    Model,
    /// Opens the choices of the open session's thinking level, and sets the
    /// one picked.
    ThinkingLevel,
    /// Removes the selected archived session from every list.
    DeleteSession,
    /// Gives the keyboard to a search of the open transcript, or closes it.
    SearchTranscript,
    /// Moves the transcript's cursor to the block above, or onto the newest
    /// block in view when it rests nowhere.
    BlockAbove,
    /// Moves the transcript's cursor to the block below.
    BlockBelow,
    /// Copies the block the transcript's cursor is on to the clipboard.
    CopyBlock,
    /// Hands the whole transcript to the person's pager.
    Pager,
    /// Puts the prompt the transcript's cursor is on back in the composer,
    /// where Enter returns the session to before it; on a prompt already
    /// there, keeps the files or takes them back too.
    Rewind,
    /// Makes a new session from the open one, up to before the prompt the
    /// transcript's cursor is on.
    Fork,
    /// Lets the terminal's mouse reach the client, or gives it back to the
    /// terminal's own selection.
    MouseCapture,
    /// Shows what the terminal answered to the probes, or hides it.
    TerminalReport,
    /// Leaves the client.
    Quit,
}

impl Action {
    /// Every action, in the order the palette lists them.
    pub const ALL: &[Self] = &[
        Self::Palette,
        Self::NewSession,
        Self::Search,
        Self::Archive,
        Self::Sessions,
        Self::PinSessions,
        Self::NextWaiting,
        Self::Level,
        Self::Usage,
        Self::Background,
        Self::EditDraft,
        Self::RecoverStart,
        Self::CancelTurn,
        Self::TakeBackQueued,
        Self::RenameSession,
        Self::ArchiveSession,
        Self::RestoreSession,
        Self::DeleteSession,
        Self::Mode,
        Self::NextMode,
        Self::Model,
        Self::ThinkingLevel,
        Self::SearchTranscript,
        Self::BlockAbove,
        Self::BlockBelow,
        Self::CopyBlock,
        Self::Pager,
        Self::Rewind,
        Self::Fork,
        Self::MouseCapture,
        Self::TerminalReport,
        Self::Quit,
    ];

    /// The name the palette lists it under. No name holds another, so typing
    /// one in full selects it.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Palette => "Palette",
            Self::NewSession => "New session",
            Self::Search => "Search sessions",
            Self::Archive => "Archived sessions",
            Self::Sessions => "Open session list",
            Self::PinSessions => "Pin session list",
            Self::NextWaiting => "Next session that waits",
            Self::Level => "Transcript level",
            Self::Usage => "Usage",
            Self::Background => "Background work",
            Self::EditDraft => "Edit draft in $EDITOR",
            Self::RecoverStart => "Recover start",
            Self::CancelTurn => "Cancel turn",
            Self::TakeBackQueued => "Take back queued prompt",
            Self::RenameSession => "Rename session",
            Self::ArchiveSession => "Archive session",
            Self::RestoreSession => "Restore session",
            Self::DeleteSession => "Delete session",
            Self::Mode => "Agent mode",
            Self::NextMode => "Cycle mode",
            Self::Model => "Model",
            Self::ThinkingLevel => "Thinking level",
            Self::SearchTranscript => "Search transcript",
            Self::BlockAbove => "Block above",
            Self::BlockBelow => "Block below",
            Self::CopyBlock => "Copy block",
            Self::Pager => "Transcript in $PAGER",
            Self::Rewind => "Rewind to prompt",
            Self::Fork => "Fork from prompt",
            Self::MouseCapture => "Mouse capture",
            Self::TerminalReport => "Terminal report",
            Self::Quit => "Quit",
        }
    }

    /// The word a footer hint gives it.
    pub const fn hint(self) -> &'static str {
        match self {
            Self::Palette => "palette",
            Self::NewSession => "new",
            Self::Search => "search",
            Self::Archive => "archive",
            Self::Sessions => "sessions",
            Self::PinSessions => "pin",
            Self::NextWaiting => "next waiting",
            Self::Level => "level",
            Self::Usage => "usage",
            Self::Background => "background",
            Self::EditDraft => "editor",
            Self::RecoverStart => "recover",
            Self::CancelTurn => "cancel",
            Self::TakeBackQueued => "take back",
            Self::RenameSession => "rename",
            Self::ArchiveSession => "archive it",
            Self::RestoreSession => "restore",
            Self::DeleteSession => "delete",
            Self::Mode => "mode",
            Self::NextMode => "next mode",
            Self::Model => "model",
            Self::ThinkingLevel => "thinking",
            Self::SearchTranscript => "find",
            Self::BlockAbove => "above",
            Self::BlockBelow => "below",
            Self::CopyBlock => "copy",
            Self::Pager => "pager",
            Self::Rewind => "rewind",
            Self::Fork => "fork",
            Self::MouseCapture => "mouse",
            Self::TerminalReport => "terminal",
            Self::Quit => "quit",
        }
    }

    /// The pane it acts on, where it acts on one: the footer hints it only
    /// while that pane is at the front.
    pub const fn pane(self) -> Option<Pane> {
        match self {
            Self::Search | Self::Archive => Some(Pane::List),
            Self::Level
            | Self::EditDraft
            | Self::CancelTurn
            | Self::TakeBackQueued
            | Self::SearchTranscript
            | Self::BlockAbove
            | Self::BlockBelow
            | Self::CopyBlock
            | Self::Pager
            | Self::Rewind
            | Self::Fork
            | Self::NextWaiting => Some(Pane::Transcript),
            _ => None,
        }
    }
}

/// A key held with modifiers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Chord {
    /// Exactly these: with Shift held too it is another chord.
    pub modifiers: KeyModifiers,
    /// A letter is written in lower case.
    pub code: KeyCode,
}

impl Chord {
    /// Control held with a character key.
    pub const fn ctrl(key: char) -> Self {
        Self {
            modifiers: KeyModifiers::CONTROL,
            code: KeyCode::Char(key),
        }
    }

    /// Shift with Tab, which a legacy terminal sends as Back Tab.
    pub const SHIFT_TAB: Self = Self {
        modifiers: KeyModifiers::SHIFT,
        code: KeyCode::BackTab,
    };

    /// Whether a terminal sends it without the kitty keyboard protocol.
    ///
    /// The legacy encoding has a byte for Control with a letter and for nothing
    /// else, and gives Control with `h`, `i`, `j` and `m` the bytes of
    /// Backspace, Tab and Enter.
    pub fn legacy(self) -> bool {
        match (self.modifiers, self.code) {
            (KeyModifiers::NONE, _) | (KeyModifiers::SHIFT, KeyCode::BackTab) => true,
            (KeyModifiers::CONTROL, KeyCode::Char(key)) => {
                key.is_ascii_lowercase() && !"hijm".contains(key)
            }
            _ => false,
        }
    }

    /// Whether `key` is this chord: the same key, a letter in either case, with
    /// exactly these modifiers.
    pub fn matches(self, key: KeyEvent) -> bool {
        if self == Self::SHIFT_TAB {
            return matches!(
                (key.code, key.modifiers),
                (KeyCode::BackTab, KeyModifiers::SHIFT | KeyModifiers::NONE)
                    | (KeyCode::Tab, KeyModifiers::SHIFT)
            );
        }
        let same_key = match (self.code, key.code) {
            (KeyCode::Char(ours), KeyCode::Char(theirs)) => ours.eq_ignore_ascii_case(&theirs),
            (ours, theirs) => ours == theirs,
        };
        same_key && key.modifiers == self.modifiers
    }

    /// How a hint writes it, such as `^P`.
    pub fn label(self) -> String {
        if self == Self::SHIFT_TAB {
            return "shift+tab".to_string();
        }
        let mut label = String::new();
        for (modifier, prefix) in [
            (KeyModifiers::CONTROL, "^"),
            (KeyModifiers::ALT, "alt+"),
            (KeyModifiers::SHIFT, "shift+"),
        ] {
            if self.modifiers.contains(modifier) {
                label.push_str(prefix);
            }
        }
        match self.code {
            KeyCode::Char(key) => label.push(key.to_ascii_uppercase()),
            other => label.push_str(&other.to_string()),
        }
        label
    }
}

/// One row of the keymap.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Binding {
    /// The shortcut.
    pub chord: Chord,
    /// What the palette names, and the chord runs.
    pub action: Action,
}

/// The keymap, in the order the footer hints it.
pub const KEYMAP: &[Binding] = &[
    Binding {
        chord: Chord::ctrl('p'),
        action: Action::Palette,
    },
    Binding {
        chord: Chord::ctrl('n'),
        action: Action::NewSession,
    },
    Binding {
        chord: Chord::ctrl('f'),
        action: Action::Search,
    },
    Binding {
        chord: Chord::ctrl('a'),
        action: Action::Archive,
    },
    Binding {
        chord: Chord::ctrl('l'),
        action: Action::PinSessions,
    },
    Binding {
        chord: Chord::ctrl('t'),
        action: Action::NextWaiting,
    },
    Binding {
        chord: Chord::ctrl('o'),
        action: Action::Level,
    },
    Binding {
        chord: Chord::ctrl('g'),
        action: Action::EditDraft,
    },
    Binding {
        chord: Chord::ctrl('x'),
        action: Action::CancelTurn,
    },
    Binding {
        chord: Chord::ctrl('b'),
        action: Action::TakeBackQueued,
    },
    Binding {
        chord: Chord::ctrl('.'),
        action: Action::TerminalReport,
    },
    Binding {
        chord: Chord::ctrl('c'),
        action: Action::Quit,
    },
    Binding {
        chord: Chord::ctrl('r'),
        action: Action::Rewind,
    },
    Binding {
        chord: Chord::ctrl('k'),
        action: Action::Fork,
    },
    Binding {
        chord: Chord::ctrl('s'),
        action: Action::SearchTranscript,
    },
    Binding {
        chord: Chord::ctrl('y'),
        action: Action::CopyBlock,
    },
    Binding {
        chord: Chord::ctrl('e'),
        action: Action::Pager,
    },
    Binding {
        chord: Chord::ctrl('u'),
        action: Action::BlockAbove,
    },
    Binding {
        chord: Chord::ctrl('d'),
        action: Action::BlockBelow,
    },
    Binding {
        chord: Chord::SHIFT_TAB,
        action: Action::NextMode,
    },
];

/// How words name `action`: by its chord, or by its name where it has none.
pub(crate) fn named(action: Action) -> String {
    KEYMAP
        .iter()
        .find(|binding| binding.action == action)
        .map_or_else(
            || action.name().to_string(),
            |binding| binding.chord.label(),
        )
}

pub(crate) fn action_for(key: KeyEvent) -> Option<Action> {
    KEYMAP
        .iter()
        .find(|binding| binding.chord.matches(key))
        .map(|binding| binding.action)
}

/// The rows a terminal can send: all of them with the kitty keyboard protocol,
/// and the legacy ones without.
pub fn sendable(kitty_keyboard: bool) -> impl Iterator<Item = Binding> {
    KEYMAP
        .iter()
        .copied()
        .filter(move |binding| kitty_keyboard || binding.chord.legacy())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_chord_matches_its_key_whatever_the_letters_case() {
        let chord = Chord::ctrl('p');
        assert!(chord.matches(KeyEvent::new(KeyCode::Char('p'), KeyModifiers::CONTROL)));
        assert!(chord.matches(KeyEvent::new(KeyCode::Char('P'), KeyModifiers::CONTROL)));
        assert!(!chord.matches(KeyEvent::new(KeyCode::Char('p'), KeyModifiers::NONE)));
        assert!(!chord.matches(KeyEvent::new(
            KeyCode::Char('p'),
            KeyModifiers::CONTROL | KeyModifiers::SHIFT
        )));
    }

    #[test]
    fn only_control_with_a_letter_of_its_own_is_legacy() {
        assert!(Chord::ctrl('p').legacy());
        for collides in ['h', 'i', 'j', 'm', '.', '1'] {
            assert!(!Chord::ctrl(collides).legacy(), "{collides}");
        }
        let shifted = Chord {
            modifiers: KeyModifiers::CONTROL | KeyModifiers::SHIFT,
            code: KeyCode::Char('p'),
        };
        assert!(!shifted.legacy());
        assert_eq!(shifted.label(), "^shift+P");
    }

    #[test]
    fn shift_tab_is_legacy_and_matches_back_tab() {
        let chord = Chord::SHIFT_TAB;
        assert!(chord.legacy());
        assert_eq!(chord.label(), "shift+tab");
        assert!(chord.matches(KeyEvent::new(KeyCode::BackTab, KeyModifiers::SHIFT)));
        assert!(chord.matches(KeyEvent::new(KeyCode::BackTab, KeyModifiers::NONE)));
        assert!(chord.matches(KeyEvent::new(KeyCode::Tab, KeyModifiers::SHIFT)));
        assert!(!chord.matches(KeyEvent::new(KeyCode::Tab, KeyModifiers::NONE)));
    }

    #[test]
    fn no_name_holds_another() {
        for action in Action::ALL {
            for other in Action::ALL.iter().filter(|other| *other != action) {
                assert!(
                    !action
                        .name()
                        .to_lowercase()
                        .contains(&other.name().to_lowercase()),
                    "{action:?} holds {other:?}"
                );
            }
        }
    }

    #[test]
    fn no_two_rows_share_a_chord() {
        for (index, binding) in KEYMAP.iter().enumerate() {
            assert!(
                KEYMAP[..index]
                    .iter()
                    .all(|earlier| earlier.chord != binding.chord),
                "{binding:?}"
            );
        }
    }
}
