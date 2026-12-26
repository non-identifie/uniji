//! A session's own actions: rename, archive, restore and delete, on the session
//! at the front, and the field a rename is typed in.

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use uniji_client::merge::{MergedSession, SessionKey};
use uniji_protocol::session::TITLE_LIMIT;

use crate::keymap::Action;
use crate::sessions;
use crate::shell::{Pane, Request, Shell};

/// The field a session's new title is typed in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Rename {
    pub(crate) session: SessionKey,
    pub(crate) title: String,
}

impl Shell {
    /// The session a row's action acts on: the open one while its transcript is
    /// at the front, else the selected row.
    fn acted_on(&self) -> Option<&MergedSession> {
        match self.front {
            Pane::Transcript => self.open(),
            Pane::List => self.selected(),
        }
    }

    /// `None` for an action that is not a row's.
    pub(crate) fn offers_on_the_session(&self, action: Action) -> Option<bool> {
        if !matches!(
            action,
            Action::RenameSession
                | Action::ArchiveSession
                | Action::RestoreSession
                | Action::DeleteSession
        ) {
            return None;
        }
        let Some(row) = self.acted_on().filter(|row| !row.last_known) else {
            return Some(false);
        };
        let archived = sessions::archived(&row.info);
        let archivable = self.reading.archivable.contains(&row.key);
        Some(match action {
            Action::ArchiveSession => archivable && !archived,
            Action::RestoreSession => archivable && archived,
            Action::DeleteSession => archived && self.reading.deletable.contains(&row.key),
            _ => true,
        })
    }

    pub(crate) fn act_on_the_session(&mut self, action: Action) {
        let Some(row) = self.acted_on() else {
            return;
        };
        let session = row.key.clone();
        match action {
            Action::RenameSession => {
                let title = row.info.title.clone();
                self.selected = Some(session.clone());
                self.rename = Some(Rename { session, title });
                self.front = Pane::List;
            }
            Action::ArchiveSession => self.requests.push(Request::Archive(session)),
            Action::RestoreSession => self.requests.push(Request::Restore(session)),
            Action::DeleteSession => self.requests.push(Request::Delete(session)),
            _ => {}
        }
    }

    /// The title typed so far, or `None` while no rename is open.
    pub fn renaming(&self) -> Option<&str> {
        self.rename.as_ref().map(|rename| rename.title.as_str())
    }

    pub(crate) fn press_in_the_rename(&mut self, key: KeyEvent) {
        let Some(rename) = &mut self.rename else {
            return;
        };
        let typing = key.modifiers.difference(KeyModifiers::SHIFT).is_empty();
        match key.code {
            KeyCode::Esc => self.rename = None,
            KeyCode::Enter => {
                let title = rename.title.trim();
                let current = self
                    .reading
                    .rows()
                    .iter()
                    .find(|row| row.key == rename.session)
                    .map(|row| row.info.title.as_str());
                let changed = !title.is_empty() && current.is_some_and(|held| held != title);
                if changed && title.chars().count() > TITLE_LIMIT {
                    return;
                }
                if changed {
                    self.requests.push(Request::Rename {
                        session: rename.session.clone(),
                        title: title.to_string(),
                    });
                }
                self.rename = None;
            }
            KeyCode::Backspace => {
                rename.title.pop();
            }
            KeyCode::Char(typed) if typing && rename.title.chars().count() < TITLE_LIMIT => {
                rename.title.push(typed);
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shell::tests::{key, reading, row};

    const ROW_ACTIONS: [Action; 4] = [
        Action::RenameSession,
        Action::ArchiveSession,
        Action::RestoreSession,
        Action::DeleteSession,
    ];

    fn row_actions(shell: &Shell) -> Vec<Action> {
        ROW_ACTIONS
            .into_iter()
            .filter(|action| shell.offers(*action))
            .collect()
    }

    #[test]
    fn a_rows_actions_are_offered_where_they_apply() {
        let mut shell = Shell::new();
        assert_eq!(row_actions(&shell), [], "no row is selected");
        assert!(shell.offered().contains(&Action::Quit));

        shell.read(reading(vec![row("active", false, false)], true, true));
        assert_eq!(
            row_actions(&shell),
            [Action::RenameSession, Action::ArchiveSession]
        );

        shell.read(reading(vec![row("archived", true, false)], true, true));
        shell.run(Action::Archive);
        assert_eq!(
            row_actions(&shell),
            [
                Action::RenameSession,
                Action::RestoreSession,
                Action::DeleteSession
            ]
        );

        shell.read(reading(vec![row("archived", true, false)], false, false));
        assert_eq!(row_actions(&shell), [Action::RenameSession]);

        shell.read(reading(vec![row("archived", true, true)], true, true));
        assert_eq!(row_actions(&shell), [], "its link is down");
        shell.run(Action::RenameSession);
        shell.run(Action::DeleteSession);
        assert_eq!(shell.renaming(), None);
        assert_eq!(shell.take_requests(), []);
    }

    #[test]
    fn a_rows_action_asks_its_backend() {
        let mut shell = Shell::new();
        shell.read(reading(vec![row("active", false, false)], true, true));
        let session = shell.selected().map(|row| row.key.clone()).expect("a row");
        shell.run(Action::ArchiveSession);
        assert_eq!(shell.take_requests(), [Request::Archive(session.clone())]);
        assert_eq!(shell.take_requests(), [], "handed over once");

        shell.read(reading(vec![row("active", true, false)], true, true));
        shell.run(Action::Archive);
        shell.run(Action::RestoreSession);
        shell.run(Action::DeleteSession);
        assert_eq!(
            shell.take_requests(),
            [Request::Restore(session.clone()), Request::Delete(session)]
        );
    }

    fn run_from_the_palette(shell: &mut Shell, action: Action) {
        shell.run(Action::Palette);
        for letter in action.name().chars() {
            shell.press(key(KeyCode::Char(letter), KeyModifiers::NONE));
        }
        shell.press(key(KeyCode::Enter, KeyModifiers::NONE));
        if shell.palette().is_some() {
            shell.press(key(KeyCode::Esc, KeyModifiers::NONE));
        }
    }

    #[test]
    fn a_rows_action_acts_on_the_open_session_while_its_transcript_is_in_front() {
        let mut shell = Shell::new();
        let rows = |archived| vec![row("a-open", archived, false), row("b-other", false, false)];
        shell.read(reading(rows(false), true, true));
        shell.press(key(KeyCode::Enter, KeyModifiers::NONE));
        let open = shell.open().expect("a session is open").key.clone();
        assert_eq!(open.id, "a-open");

        run_from_the_palette(&mut shell, Action::ArchiveSession);
        assert_eq!(shell.take_requests(), [Request::Archive(open.clone())]);
        shell.read(reading(rows(true), true, true));
        run_from_the_palette(&mut shell, Action::ArchiveSession);
        assert_eq!(shell.take_requests(), [], "the other session is untouched");

        run_from_the_palette(&mut shell, Action::RestoreSession);
        run_from_the_palette(&mut shell, Action::DeleteSession);
        assert_eq!(
            shell.take_requests(),
            [Request::Restore(open.clone()), Request::Delete(open)]
        );
        run_from_the_palette(&mut shell, Action::RenameSession);
        assert_eq!(shell.renaming(), Some("a-open"));
    }

    #[test]
    fn renaming_the_only_session_once_archived_draws_its_field() {
        let mut shell = Shell::new();
        shell.read(reading(vec![row("only", false, false)], true, true));
        shell.press(key(KeyCode::Enter, KeyModifiers::NONE));
        shell.read(reading(vec![row("only", true, false)], true, true));
        shell.run(Action::RenameSession);
        assert_eq!(shell.renaming(), Some("only"));
        assert!(!shell.landing(), "the empty list would hide the field");
        shell.press(key(KeyCode::Esc, KeyModifiers::NONE));
        assert!(shell.landing());
    }

    #[test]
    fn a_rows_action_acts_on_the_selected_row_while_the_list_is_in_front() {
        let mut shell = Shell::new();
        let rows = vec![row("a-open", false, false), row("b-other", false, false)];
        shell.read(reading(rows, true, true));
        shell.press(key(KeyCode::Enter, KeyModifiers::NONE));
        shell.run(Action::Sessions);
        assert_eq!(shell.front(), Pane::List);
        shell.press(key(KeyCode::Down, KeyModifiers::NONE));

        run_from_the_palette(&mut shell, Action::ArchiveSession);
        assert!(
            matches!(shell.take_requests().as_slice(), [Request::Archive(row)] if row.id == "b-other")
        );
        run_from_the_palette(&mut shell, Action::RenameSession);
        assert_eq!(shell.renaming(), Some("b-other"));
    }

    #[test]
    fn the_rename_field_sends_a_changed_title_on_enter() {
        let mut shell = Shell::new();
        shell.read(reading(vec![row("draft", false, false)], false, false));
        let session = shell.selected().map(|row| row.key.clone()).expect("a row");

        shell.run(Action::RenameSession);
        assert_eq!(shell.renaming(), Some("draft"));
        shell.press(key(KeyCode::Down, KeyModifiers::NONE));
        shell.press(key(KeyCode::Esc, KeyModifiers::NONE));
        assert_eq!(shell.renaming(), None);
        assert_eq!(shell.take_requests(), []);

        shell.run(Action::RenameSession);
        shell.press(key(KeyCode::Enter, KeyModifiers::NONE));
        assert_eq!(shell.take_requests(), [], "an unchanged title is not sent");

        shell.run(Action::RenameSession);
        for _ in 0.."draft".len() {
            shell.press(key(KeyCode::Backspace, KeyModifiers::NONE));
        }
        shell.press(key(KeyCode::Char(' '), KeyModifiers::NONE));
        shell.press(key(KeyCode::Enter, KeyModifiers::NONE));
        assert_eq!(shell.take_requests(), [], "a blank title is not sent");

        shell.run(Action::RenameSession);
        for typed in " Plan ".chars() {
            shell.press(key(KeyCode::Char(typed), KeyModifiers::SHIFT));
        }
        shell.press(key(KeyCode::Enter, KeyModifiers::NONE));
        assert_eq!(shell.renaming(), None);
        assert_eq!(
            shell.take_requests(),
            [Request::Rename {
                session,
                title: "draft Plan".to_string()
            }]
        );
    }

    #[test]
    fn the_rename_field_holds_no_more_than_a_backend_takes() {
        let mut shell = Shell::new();
        shell.read(reading(vec![row("draft", false, false)], false, false));
        shell.run(Action::RenameSession);
        for _ in 0..TITLE_LIMIT {
            shell.press(key(KeyCode::Char('x'), KeyModifiers::NONE));
        }
        assert_eq!(
            shell.renaming().map(|title| title.chars().count()),
            Some(TITLE_LIMIT),
            "typing stops at the limit"
        );
        shell.press(key(KeyCode::Enter, KeyModifiers::NONE));
        let session = shell.selected().map(|row| row.key.clone()).expect("a row");
        assert_eq!(
            shell.take_requests(),
            [Request::Rename {
                session,
                title: "draft"
                    .chars()
                    .chain("x".repeat(TITLE_LIMIT - 5).chars())
                    .collect()
            }]
        );
    }

    #[test]
    fn search_takes_the_keyboard_from_the_rename_field() {
        let mut shell = Shell::new();
        shell.read(reading(vec![row("draft", false, false)], false, false));
        shell.run(Action::RenameSession);
        shell.run(Action::Search);
        assert_eq!(shell.renaming(), None);
        shell.press(key(KeyCode::Char('d'), KeyModifiers::NONE));
        shell.press(key(KeyCode::Enter, KeyModifiers::NONE));
        assert_eq!(shell.query(), Some("d"));
        assert_eq!(shell.take_requests(), []);
    }

    #[test]
    fn the_rename_field_closes_when_its_row_leaves() {
        let mut shell = Shell::new();
        shell.read(reading(vec![row("draft", false, false)], false, false));
        shell.run(Action::RenameSession);
        shell.read(reading(vec![row("draft", false, false)], false, false));
        assert_eq!(shell.renaming(), Some("draft"));
        shell.read(reading(vec![row("other", false, false)], false, false));
        assert_eq!(shell.renaming(), None);
    }
}
