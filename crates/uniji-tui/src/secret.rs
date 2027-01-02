//! The secret page of a question: what is typed for it is kept off the screen
//! and out of the draft, also once its question has left.

use std::collections::HashSet;

use crossterm::event::{KeyCode, KeyEvent};
use uniji_client::asks::Ask;

use crate::asks::Form;
use crate::composer::Said;
use crate::shell::Shell;

pub(crate) const LEFT: &str = "The question left: Esc gives the composer back";

impl Shell {
    /// The question docked and the page it shows, where a typed answer to that
    /// page is a secret. What is typed is then the form's, and no draft's.
    pub(crate) fn secret_page(&self) -> Option<(String, String)> {
        let Some(Ask::Question(asked)) = self.docked() else {
            return None;
        };
        let id = asked.elicitation_id.to_string();
        let page = match self.forms.get(&id) {
            Some(form) => form.secret_page(asked),
            None => Form::default().secret_page(asked),
        }?;
        Some((id, page))
    }

    /// Whether no path, command or skill is offered over what is typed.
    pub(crate) fn offers_nothing(&self) -> bool {
        self.secret_page().is_some() || self.composer_held()
    }

    pub(crate) fn withdraw_what_is_offered(&mut self) {
        if self.offers_nothing() {
            self.completion = None;
            self.menu = None;
        }
    }

    pub(crate) fn say_of_the_secret(&mut self, words: &str) {
        if let Some(draft) = self.draft_mut() {
            draft.said = Some(Said {
                words: words.to_string(),
                failed: false,
            });
        }
    }

    /// The questions not answered here whose secret page shows, with something
    /// typed on it and not taken.
    pub(crate) fn secrets_being_typed(&self) -> HashSet<String> {
        self.unanswered()
            .filter_map(|ask| {
                let Ask::Question(asked) = ask else {
                    return None;
                };
                let id = ask.id();
                let form = self.forms.get(&id)?;
                let page = form.secret_page(asked)?;
                (!form.secret(&page).text().is_empty()).then_some(id)
            })
            .collect()
    }

    pub(crate) fn hold_the_composer(&mut self) {
        if let Some(session) = self.open().map(|row| row.key.clone()) {
            self.held.insert(session);
        }
    }

    /// Holds every composer where the open session left the list with its
    /// secret half typed: a letter would open a new session's draft.
    pub(crate) fn hold_what_the_session_leaves(&mut self) {
        let already = self.held.iter().any(|session| self.has_open(session));
        if already || !self.secrets_being_typed().is_empty() {
            self.held_with_no_session = true;
        }
    }

    /// Whether the keys still pressed for a secret would land in the draft
    /// shown, or start one.
    pub(crate) fn composer_held(&self) -> bool {
        self.held_with_no_session || self.open().is_some_and(|row| self.held.contains(&row.key))
    }

    pub(crate) fn release_the_composer(&mut self) {
        self.held_with_no_session = false;
        if let Some(session) = self.open().map(|row| row.key.clone()) {
            self.held.remove(&session);
        }
    }

    /// `false` for a key that writes and sends nothing, which then does what
    /// it always does.
    pub(crate) fn press_during_the_hold(&mut self, key: KeyEvent) -> bool {
        match key.code {
            KeyCode::Esc => self.release_the_composer(),
            KeyCode::Left => return self.draft().is_some_and(|draft| !draft.text().is_empty()),
            KeyCode::Char(_)
            | KeyCode::Enter
            | KeyCode::Backspace
            | KeyCode::Delete
            | KeyCode::Right => {}
            _ => return false,
        }
        true
    }
}

/// What the composer says during a hold, ahead of what it `said` already.
pub(crate) fn question_left(said: Option<Said>) -> Said {
    match said {
        Some(said) => Said {
            words: format!("{LEFT} · {}", said.words),
            failed: said.failed,
        },
        None => Said {
            words: LEFT.to_string(),
            failed: false,
        },
    }
}

#[cfg(test)]
mod tests {
    use crossterm::event::KeyModifiers;
    use uniji_client::merge::SessionKey;
    use uniji_client::transcript::Transcript;

    use super::*;
    use crate::composer::{self, Draft};
    use crate::keymap::Action;
    use crate::shell::tests::{ask, key, open_turn, opened, reading, row};
    use crate::shell::{Pane, Request};

    #[test]
    fn a_path_list_leaves_once_a_secret_page_shows() {
        let (mut shell, open) = opened(row("asking", false, false));
        ask(
            &mut shell,
            &open,
            &Transcript::default(),
            &serde_json::json!({"pendingElicitations": [{
                "sessionId": open.id, "elicitationId": "q-1", "mode": "form",
                "message": "Before the upload",
                "requestedSchema": {"type": "object", "properties": {
                    "a": {"type": "string", "title": "Region"},
                    "b": {"type": "string", "title": "Token",
                          "_meta": {"codex": {"isSecret": true}}},
                }},
            }]}),
        );
        let listing = |shell: &mut Shell| {
            let mut draft = Draft::default();
            draft.insert("@nomatch");
            shell.completion =
                composer::completing(&draft, std::path::Path::new("/w"), None, None, 1);
            assert!(shell.completion().is_some());
        };

        listing(&mut shell);
        for code in [KeyCode::Tab, KeyCode::Tab, KeyCode::Enter] {
            shell.press(key(code, KeyModifiers::NONE));
        }
        assert!(shell.secret_page().is_some());
        assert_eq!(shell.completion(), None, "the page turned");

        for code in [KeyCode::BackTab, KeyCode::BackTab, KeyCode::Enter] {
            shell.press(key(code, KeyModifiers::NONE));
        }
        assert_eq!(shell.docked(), None, "submitted");
        listing(&mut shell);
        shell.replied("q-1", Err("the link to local is down".to_string()));
        assert!(shell.secret_page().is_some());
        assert_eq!(shell.completion(), None, "the question came back");
    }

    /// A question on a secret text, then a plain one.
    fn token(id: &str) -> serde_json::Value {
        serde_json::json!({
            "elicitationId": id, "mode": "form",
            "message": "Before the upload",
            "requestedSchema": {"type": "object", "properties": {
                "a": {"type": "string", "title": "Token",
                      "_meta": {"codex": {"isSecret": true}}},
                "b": {"type": "string", "title": "Region"},
            }},
        })
    }

    fn pending(shell: &mut Shell, open: &SessionKey, questions: &[serde_json::Value]) {
        let mut read = serde_json::json!({"pendingElicitations": questions});
        for question in read["pendingElicitations"].as_array_mut().expect("a list") {
            question["sessionId"] = serde_json::json!(open.id);
        }
        ask(shell, open, &Transcript::default(), &read);
    }

    fn press(shell: &mut Shell, codes: &[KeyCode]) {
        for code in codes {
            shell.press(key(*code, KeyModifiers::NONE));
        }
    }

    fn text(shell: &Shell) -> String {
        shell.draft().expect("a composer").text().to_string()
    }

    fn held(shell: &Shell) -> bool {
        shell.said().is_some_and(|said| said.starts_with(LEFT))
    }

    /// A draft of `before`, then a question that docks on its secret page.
    fn asked_over_a_draft() -> (Shell, SessionKey) {
        let (mut shell, open) = open_turn("requires_action", &serde_json::json!({"cancel": {}}));
        shell.paste("before");
        press(&mut shell, &[KeyCode::Left]);
        pending(&mut shell, &open, &[token("q-1")]);
        (shell, open)
    }

    /// The same, the secret typed when the question leaves.
    fn left_while_typed() -> (Shell, SessionKey) {
        let (mut shell, open) = asked_over_a_draft();
        shell.paste("Zq7");
        pending(&mut shell, &open, &[]);
        (shell, open)
    }

    #[test]
    fn a_question_that_leaves_while_its_secret_is_typed_holds_the_composer() {
        let (mut shell, _) = left_while_typed();
        let as_left = shell.draft();
        assert!(held(&shell), "{:?}", shell.said());
        assert_eq!(text(&shell), "before");

        press(
            &mut shell,
            &[
                KeyCode::Char('Z'),
                KeyCode::Char('/'),
                KeyCode::Backspace,
                KeyCode::Delete,
                KeyCode::Left,
                KeyCode::Right,
                KeyCode::Enter,
            ],
        );
        for (code, modifiers) in [
            (KeyCode::Char('Q'), KeyModifiers::SHIFT),
            (KeyCode::Char('j'), KeyModifiers::CONTROL),
            (KeyCode::Enter, KeyModifiers::SHIFT),
            (KeyCode::Enter, KeyModifiers::ALT),
        ] {
            shell.press(key(code, modifiers));
        }
        shell.paste("Zq7\n@Zq7");
        shell.run(Action::EditDraft);
        assert_eq!(shell.draft(), as_left);
        assert_eq!(shell.take_requests(), []);
        assert_eq!(shell.take_edit(), None);
        assert_eq!((shell.menu(), shell.completion()), (None, None));

        press(&mut shell, &[KeyCode::Esc, KeyCode::Char('_')]);
        assert_eq!(shell.said(), None);
        assert_eq!(text(&shell), "befor_e", "the draft and its cursor are back");
    }

    #[test]
    fn a_letter_typed_in_the_list_during_a_hold_shows_why_it_is_not_taken() {
        let (mut shell, _) = left_while_typed();
        shell.run(Action::Sessions);
        assert_eq!(shell.front(), Pane::List);
        press(&mut shell, &[KeyCode::Char('Z')]);
        assert_eq!(shell.front(), Pane::Transcript);
        assert!(held(&shell));
        assert_eq!(text(&shell), "before");

        shell.run(Action::Sessions);
        press(&mut shell, &[KeyCode::Esc]);
        assert!(!held(&shell), "Esc in the list lifts it too");
    }

    #[test]
    fn escape_lifts_a_hold_before_it_puts_a_chosen_item_down() {
        let (mut shell, open) = left_while_typed();
        pending(&mut shell, &open, &[token("q-2")]);
        press(&mut shell, &[KeyCode::Tab]);
        let chosen = shell.card().expect("a card").choosing;
        assert!(chosen.is_some());
        press(&mut shell, &[KeyCode::Enter]);
        assert_eq!(shell.card().expect("a card").choosing, chosen);
        press(&mut shell, &[KeyCode::Esc]);
        assert!(!held(&shell));
        assert_eq!(shell.card().expect("a card").choosing, chosen);
        press(&mut shell, &[KeyCode::Esc]);
        assert_eq!(shell.card().expect("a card").choosing, None);
    }

    #[test]
    fn the_other_keys_work_during_a_hold() {
        let (mut shell, open) = left_while_typed();
        for action in [Action::Palette, Action::Search] {
            shell.run(action);
            press(&mut shell, &[KeyCode::Char('a')]);
            press(&mut shell, &[KeyCode::Esc]);
        }
        shell.run(Action::Sessions);
        assert!(held(&shell), "an overlay's Escape is its own");
        for code in [
            KeyCode::PageUp,
            KeyCode::PageDown,
            KeyCode::Up,
            KeyCode::End,
        ] {
            assert!(!shell.press_during_the_hold(key(code, KeyModifiers::NONE)));
        }

        shell.copied("a block".to_string(), false);
        assert!(shell.said().is_some_and(|said| said.contains("clipboard")));
        shell.run(Action::Pager);
        assert_eq!(shell.take_page().as_deref(), Some("a block"));

        shell.run(Action::CancelTurn);
        assert!(shell.take_requests().contains(&Request::Cancel(open)));
    }

    #[test]
    fn a_turn_cancelled_here_while_a_secret_is_typed_holds() {
        let (mut shell, open) = asked_over_a_draft();
        shell.paste("Zq7");
        shell.run(Action::CancelTurn);
        assert_eq!(shell.take_requests(), [Request::Cancel(open.clone())]);
        assert!(!held(&shell), "the question is still there");
        pending(&mut shell, &open, &[]);
        assert!(held(&shell));
    }

    #[test]
    fn nothing_is_held_where_no_secret_was_being_typed() {
        let leaves = |typed: &dyn Fn(&mut Shell)| {
            let (mut shell, open) = asked_over_a_draft();
            typed(&mut shell);
            pending(&mut shell, &open, &[]);
            held(&shell)
        };
        assert!(leaves(&|shell| shell.paste("Zq7")));
        assert!(!leaves(&|_| {}), "nothing typed");
        assert!(
            !leaves(&|shell| {
                shell.paste("Z");
                press(shell, &[KeyCode::Backspace]);
            }),
            "typed and deleted"
        );
        let next = [KeyCode::Tab, KeyCode::Tab, KeyCode::Enter];
        assert!(
            !leaves(&|shell| {
                shell.paste("Zq7");
                press(shell, &next);
                assert_eq!(shell.secret_page(), None, "a plain page shows");
            }),
            "on a plain page"
        );
        assert!(
            !leaves(&|shell| {
                shell.paste("Zq7");
                press(shell, &[KeyCode::BackTab, KeyCode::Enter]);
                assert_eq!(shell.docked(), None, "dismissed");
            }),
            "dismissed here"
        );
        assert!(
            !leaves(&|shell| {
                shell.paste("Zq7");
                press(shell, &next);
                press(shell, &[KeyCode::Char('a'), KeyCode::Enter]);
                assert_eq!(shell.docked(), None, "declined");
            }),
            "declined here"
        );
        assert!(
            !leaves(&|shell| {
                shell.paste("Zq7");
                press(shell, &[KeyCode::Tab, KeyCode::Enter]);
                press(shell, &[KeyCode::BackTab, KeyCode::BackTab, KeyCode::Enter]);
                assert_eq!(shell.docked(), None, "submitted");
            }),
            "answered here"
        );
    }

    /// Two sessions, `asking` open.
    fn beside_another() -> (Shell, SessionKey, SessionKey) {
        let mut shell = Shell::new();
        let rows = vec![row("asking", false, false), row("other", false, false)];
        let keys: Vec<SessionKey> = rows.iter().map(|row| row.key.clone()).collect();
        shell.read(reading(rows, false, false));
        shell.show(keys[0].clone());
        pending(&mut shell, &keys[0], &[token("q-1")]);
        shell.paste("Zq7");
        (shell, keys[0].clone(), keys[1].clone())
    }

    #[test]
    fn opening_another_session_holds_neither() {
        let (mut shell, asking, other) = beside_another();
        shell.show(other.clone());
        pending(&mut shell, &other, &[]);
        assert!(!held(&shell));
        shell.show(asking.clone());
        pending(&mut shell, &asking, &[]);
        assert!(!held(&shell));
    }

    #[test]
    fn a_hold_is_its_sessions_own() {
        let (mut shell, asking, other) = beside_another();
        pending(&mut shell, &asking, &[]);
        assert!(held(&shell));

        shell.show(other.clone());
        pending(&mut shell, &other, &[]);
        assert!(!held(&shell));
        press(&mut shell, &[KeyCode::Char('a')]);
        assert_eq!(text(&shell), "a");

        shell.show(asking.clone());
        pending(&mut shell, &asking, &[]);
        assert!(held(&shell));
        press(&mut shell, &[KeyCode::Char('Z')]);
        assert_eq!(text(&shell), "");
    }

    #[test]
    fn a_session_gone_with_its_question_starts_no_draft_of_what_was_typed() {
        for already_held in [false, true] {
            let (mut shell, asking, other) = beside_another();
            if already_held {
                pending(&mut shell, &asking, &[]);
            }
            shell.run(Action::Search);
            shell.show(asking);
            shell.read(reading(vec![row("other", false, false)], false, false));
            shell.read_asks(None);
            assert_eq!(shell.front(), Pane::List);
            assert_eq!(shell.list_said(), Some(LEFT));

            press(
                &mut shell,
                &[KeyCode::Char('Z'), KeyCode::Backspace, KeyCode::Enter],
            );
            shell.paste("Zq7");
            assert_eq!(shell.query(), Some(""), "the search takes none");
            assert_eq!((shell.open(), shell.draft()), (None, None));
            assert_eq!(shell.take_requests(), []);
            assert_eq!(shell.take_start(), None);
            assert_eq!(shell.list_said(), Some(LEFT));

            press(&mut shell, &[KeyCode::Esc]);
            assert_eq!((shell.list_said(), shell.query()), (None, Some("")));
            press(&mut shell, &[KeyCode::Esc, KeyCode::Enter]);
            assert_eq!(shell.open().map(|row| &row.key), Some(&other));
        }
    }

    #[test]
    fn a_question_that_docks_during_a_hold_takes_no_key_until_escape() {
        for id in ["q-1", "q-2"] {
            let (mut shell, open) = left_while_typed();
            pending(&mut shell, &open, &[token(id)]);
            assert!(shell.secret_page().is_some());
            press(&mut shell, &[KeyCode::Char('Z'), KeyCode::Enter]);
            shell.paste("Zq7");
            assert!(held(&shell), "{id}: {:?}", shell.said());
            assert_eq!(text(&shell), "", "{id}");
            press(&mut shell, &[KeyCode::Esc, KeyCode::Char('a')]);
            assert_eq!(text(&shell), "a", "{id}: the page takes it");
            pending(&mut shell, &open, &[]);
            press(&mut shell, &[KeyCode::Esc]);
            assert_eq!(text(&shell), "before", "{id}");
        }
    }
}
