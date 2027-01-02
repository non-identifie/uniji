//! The palette: every action by name, narrowed by what is typed.

use std::convert::Infallible;

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

use crate::keymap::Action;

/// What a press in a view over the panes comes to.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Outcome<T = Infallible> {
    Stay,
    Close,
    Take(T),
}

/// A list narrowed by what is typed, and which match has the keyboard.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Narrowed {
    pub(crate) query: String,
    pub(crate) selected: usize,
}

impl Narrowed {
    /// Whether `name` holds the query, whatever its case.
    pub(crate) fn holds(&self, name: &str) -> bool {
        name.to_lowercase().contains(&self.query.to_lowercase())
    }

    pub(crate) fn press<T: Clone>(&mut self, key: KeyEvent, matches: &[T]) -> Outcome<T> {
        let typing = key.modifiers.difference(KeyModifiers::SHIFT).is_empty();
        match key.code {
            KeyCode::Esc => return Outcome::Close,
            KeyCode::Enter => {
                return matches
                    .get(self.selected)
                    .cloned()
                    .map_or(Outcome::Stay, Outcome::Take);
            }
            KeyCode::Up => self.selected = self.selected.saturating_sub(1),
            KeyCode::Down => {
                let last = matches.len().saturating_sub(1);
                self.selected = (self.selected + 1).min(last);
            }
            KeyCode::Backspace => {
                self.query.pop();
                self.selected = 0;
            }
            KeyCode::Char(typed) if typing => {
                self.query.push(typed);
                self.selected = 0;
            }
            _ => {}
        }
        Outcome::Stay
    }
}

/// The open palette: what was typed, and which match has the keyboard.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Palette(Narrowed);

impl Palette {
    /// What was typed to narrow the list.
    pub fn query(&self) -> &str {
        &self.0.query
    }

    /// The `offered` actions whose name holds the query, whatever its case, in
    /// the order given. An empty query lists every one.
    pub fn matches(&self, offered: &[Action]) -> Vec<Action> {
        offered
            .iter()
            .copied()
            .filter(|action| self.0.holds(action.name()))
            .collect()
    }

    /// The match Enter runs.
    pub fn selected(&self, offered: &[Action]) -> Option<Action> {
        self.matches(offered).get(self.0.selected).copied()
    }

    pub(crate) fn press(&mut self, key: KeyEvent, offered: &[Action]) -> Outcome<Action> {
        let matches = self.matches(offered);
        self.0.press(key, &matches)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn press(palette: &mut Palette, code: KeyCode) -> Outcome<Action> {
        palette.press(KeyEvent::new(code, KeyModifiers::NONE), Action::ALL)
    }

    #[test]
    fn typing_narrows_the_list_whatever_the_case() {
        let mut palette = Palette::default();
        assert_eq!(palette.matches(Action::ALL), Action::ALL);
        for typed in "QUI".chars() {
            press(&mut palette, KeyCode::Char(typed));
        }
        assert_eq!(palette.matches(Action::ALL), [Action::Quit]);
        assert_eq!(palette.selected(Action::ALL), Some(Action::Quit));

        press(&mut palette, KeyCode::Char('z'));
        assert_eq!(palette.matches(Action::ALL), []);
        assert!(matches!(press(&mut palette, KeyCode::Enter), Outcome::Stay));
        press(&mut palette, KeyCode::Backspace);
        assert_eq!(palette.matches(Action::ALL), [Action::Quit]);
    }

    #[test]
    fn the_selection_stops_at_both_ends() {
        let mut palette = Palette::default();
        press(&mut palette, KeyCode::Up);
        assert_eq!(palette.selected(Action::ALL), Action::ALL.first().copied());
        for _ in 0..Action::ALL.len() + 2 {
            press(&mut palette, KeyCode::Down);
        }
        assert_eq!(palette.selected(Action::ALL), Action::ALL.last().copied());
    }

    #[test]
    fn only_the_offered_actions_are_listed() {
        let mut palette = Palette::default();
        let offered = [Action::Palette, Action::Quit];
        assert_eq!(palette.matches(&offered), offered);
        for typed in "session".chars() {
            palette.press(
                KeyEvent::new(KeyCode::Char(typed), KeyModifiers::NONE),
                &offered,
            );
        }
        assert_eq!(palette.matches(&offered), []);
        assert_eq!(palette.selected(&offered), None);
    }

    #[test]
    fn a_held_modifier_types_nothing() {
        let mut palette = Palette::default();
        palette.press(
            KeyEvent::new(KeyCode::Char('q'), KeyModifiers::ALT),
            Action::ALL,
        );
        assert_eq!(palette.query(), "");
        palette.press(
            KeyEvent::new(KeyCode::Char('Q'), KeyModifiers::SHIFT),
            Action::ALL,
        );
        assert_eq!(palette.query(), "Q");
    }
}
