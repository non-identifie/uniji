//! The agent's commands and skills, offered over the composer while a `/` or a
//! `$` word is typed, and written into the draft as prompt text.

use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Clear, Paragraph};
use uniji_protocol::entry::v2::AvailableCommand;

use crate::composer::Draft;
use crate::text::{cells, fit, one_line};
use crate::theme::Scheme;
use crate::theme::{self, Role};

/// The most rows listed at once.
const LISTED: usize = 6;
const GAP: &str = "  ";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Command,
    Skill,
}

impl Kind {
    fn sigil(self) -> char {
        match self {
            Self::Command => '/',
            Self::Skill => '$',
        }
    }

    fn of(sigil: char) -> Option<Self> {
        match sigil {
            '/' => Some(Self::Command),
            '$' => Some(Self::Skill),
            _ => None,
        }
    }
}

/// A command or a skill as the menu lists it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Offered {
    /// Its name, without the `/` or `$` it is written after.
    pub name: String,
    /// What the agent says it does.
    pub description: String,
}

/// What `command` is offered as, if anything. A command named `$name` is a
/// skill, as codex-acp lists one; an entry of another type is not offered.
fn offered(command: &AvailableCommand) -> Option<(Kind, Offered)> {
    let AvailableCommand::Command(command) = command else {
        return None;
    };
    let (kind, name) = match command.name.strip_prefix(Kind::Skill.sigil()) {
        Some(name) => (Kind::Skill, name),
        None => (Kind::Command, command.name.as_str()),
    };
    Some((
        kind,
        Offered {
            name: name.to_string(),
            description: command.description.clone(),
        },
    ))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Rank {
    Prefix,
    Run,
    Scattered,
}

/// Where `filter` falls in `name`, whatever the case: its prefix, else a run
/// inside it, else its letters in order.
fn rank(name: &str, filter: &str) -> Option<Rank> {
    let name = name.to_lowercase();
    let filter = filter.to_lowercase();
    if name.starts_with(&filter) {
        return Some(Rank::Prefix);
    }
    if name.contains(&filter) {
        return Some(Rank::Run);
    }
    let mut letters = name.chars();
    filter
        .chars()
        .all(|wanted| letters.any(|letter| letter == wanted))
        .then_some(Rank::Scattered)
}

/// The entries of `kind` that `filter` matches, ranked, in the agent's order
/// within a rank.
fn rows(commands: &[AvailableCommand], kind: Kind, filter: &str) -> Vec<Offered> {
    let mut ranked: Vec<(Rank, Offered)> = commands
        .iter()
        .filter_map(offered)
        .filter(|(of, _)| *of == kind)
        .filter_map(|(_, row)| rank(&row.name, filter).map(|rank| (rank, row)))
        .collect();
    ranked.sort_by_key(|(rank, _)| *rank);
    ranked.into_iter().map(|(_, row)| row).collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Word<'a> {
    /// Where its `/` or `$` is.
    at: usize,
    kind: Kind,
    /// What follows the sigil, up to the cursor.
    typed: &'a str,
    /// Where it ends, at the next blank space.
    end: usize,
}

/// The word the cursor is in, when it starts with `/` or `$` and holds
/// neither again, so a path is never one.
fn word(text: &str, cursor: usize) -> Option<Word<'_>> {
    let before = text.get(..cursor)?;
    let at = before
        .char_indices()
        .rev()
        .find(|(_, letter)| letter.is_whitespace())
        .map_or(0, |(space, letter)| space + letter.len_utf8());
    let kind = Kind::of(before[at..].chars().next()?)?;
    let after = &text[cursor..];
    let end = cursor + after.find(char::is_whitespace).unwrap_or(after.len());
    if text[at + 1..end].contains(['/', '$']) {
        return None;
    }
    Some(Word {
        at,
        kind,
        typed: &before[at + 1..],
        end,
    })
}

/// The commands or skills offered under the word the cursor is in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Menu {
    at: usize,
    kind: Kind,
    rows: Vec<Offered>,
    /// The entry the arrows moved to, kept by name while it matches.
    chosen: Option<String>,
}

impl Menu {
    /// The entries that match what is typed, best first.
    pub fn rows(&self) -> &[Offered] {
        &self.rows
    }

    /// The entry Tab or Enter takes.
    pub fn selected(&self) -> Option<&Offered> {
        self.rows.get(self.selected_at())
    }

    fn selected_at(&self) -> usize {
        self.chosen
            .as_ref()
            .and_then(|name| self.rows.iter().position(|row| row.name == *name))
            .unwrap_or(0)
    }

    pub(crate) fn step(&mut self, forward: bool) {
        let at = self.selected_at();
        let last = self.rows.len().saturating_sub(1);
        let next = if forward {
            (at + 1).min(last)
        } else {
            at.saturating_sub(1)
        };
        self.chosen = self.rows.get(next).map(|row| row.name.clone());
    }

    /// Writes the selected entry into `draft` in place of the whole word, a
    /// space after it and the cursor past that space.
    pub(crate) fn take(&self, draft: &mut Draft) -> bool {
        let Some(row) = self.selected() else {
            return false;
        };
        let Some(word) = word(draft.text(), draft.cursor()).filter(|word| word.at == self.at)
        else {
            return false;
        };
        let spaced = draft.text()[word.end..].starts_with(char::is_whitespace);
        let written = format!("{}{}", self.kind.sigil(), row.name);
        draft.replace(
            word.at..word.end,
            &if spaced { written } else { written + " " },
        );
        if spaced {
            draft.right();
        }
        true
    }
}

/// The menu over the word under `draft`'s cursor, keeping the entry the arrows
/// chose in `held` selected where it still matches. `None` where the cursor is in no such word,
/// nothing matches, the word spells an entry in full with the cursor at its
/// end, or `dismissed` is the draft Escape closed the menu over.
pub(crate) fn offering(
    draft: &Draft,
    commands: &[AvailableCommand],
    held: Option<&Menu>,
    dismissed: Option<&str>,
) -> Option<Menu> {
    if dismissed == Some(draft.text()) {
        return None;
    }
    let word = word(draft.text(), draft.cursor())?;
    let rows = rows(commands, word.kind, word.typed);
    let spelt = draft.cursor() == word.end && rows.iter().any(|row| row.name == word.typed);
    if rows.is_empty() || spelt {
        return None;
    }
    let chosen = held
        .filter(|held| held.at == word.at && held.kind == word.kind)
        .and_then(|held| held.chosen.clone());
    Some(Menu {
        at: word.at,
        kind: word.kind,
        rows,
        chosen,
    })
}

/// The menu covers the last rows of `above`, so it sits on the composer's rule.
pub(crate) fn draw(frame: &mut Frame, above: Rect, menu: &Menu, colour: Scheme) {
    let width = usize::from(above.width);
    let selected = menu.selected_at();
    let listed = LISTED.min(usize::from(above.height));
    let first = (selected + 1).saturating_sub(listed);
    let lines: Vec<Line> = menu
        .rows
        .iter()
        .enumerate()
        .skip(first)
        .take(listed)
        .map(|(at, row)| {
            let here = at == selected;
            let mark = if here { " › " } else { "   " };
            let name = fit(
                &format!("{}{}", menu.kind.sigil(), one_line(&row.name)),
                width.saturating_sub(cells(mark) + 1),
            );
            let room = width.saturating_sub(cells(mark) + cells(&name) + cells(GAP) + 1);
            let description = fit(&one_line(&row.description), room);
            let mut spans = vec![Span::raw(mark), Span::raw(name)];
            if !description.is_empty() {
                spans.push(Span::raw(GAP));
                spans.push(Span::styled(description, Role::Dim.style(colour)));
            }
            let line = Line::from(spans);
            if here {
                line.style(theme::selected(colour))
            } else {
                line
            }
        })
        .collect();
    let rows = u16::try_from(lines.len())
        .unwrap_or(u16::MAX)
        .min(above.height);
    let area = Rect {
        y: above.bottom() - rows,
        height: rows,
        ..above
    };
    frame.render_widget(Clear, area);
    frame.render_widget(Paragraph::new(lines), area);
}

#[cfg(test)]
mod tests {
    use super::*;
    use uniji_protocol::entry::v2;

    fn command(name: &str) -> AvailableCommand {
        AvailableCommand::Command(v2::Command::new(name, format!("run {name}")))
    }

    fn listed(names: &[&str]) -> Vec<AvailableCommand> {
        names.iter().map(|name| command(name)).collect()
    }

    fn draft(text: &str) -> Draft {
        let mut draft = Draft::default();
        draft.insert(text);
        draft
    }

    fn names(menu: Option<&Menu>) -> Vec<&str> {
        menu.map(|menu| menu.rows().iter().map(|row| row.name.as_str()).collect())
            .unwrap_or_default()
    }

    #[test]
    fn a_slash_or_a_dollar_starts_a_word_or_is_text() {
        fn read(text: &str) -> Option<(usize, Kind, &str)> {
            word(text, text.len()).map(|word| (word.at, word.kind, word.typed))
        }
        assert_eq!(read("/"), Some((0, Kind::Command, "")));
        assert_eq!(read("fix /re"), Some((4, Kind::Command, "re")));
        assert_eq!(read("line\n$rev"), Some((5, Kind::Skill, "rev")));
        assert_eq!(read("see /src/ma"), None, "a path is text");
        assert_eq!(read("a/b"), None, "a slash inside a word is text");
        assert_eq!(read("cost $5$"), None);
        assert_eq!(read("/re then"), None, "the cursor left the word");
        assert_eq!(word("/review it", 3).map(|word| word.end), Some(7));
    }

    #[test]
    fn a_word_lists_its_kind_ranked() {
        let commands = listed(&[
            "preview",
            "$receiving-code-review",
            "compact",
            "review",
            "$review-pr",
            "rewind",
        ]);
        let menu = |text: &str| offering(&draft(text), &commands, None, None);
        assert_eq!(
            names(menu("/").as_ref()),
            ["preview", "compact", "review", "rewind"]
        );
        assert_eq!(names(menu("/rev").as_ref()), ["review", "preview"]);
        assert_eq!(names(menu("/cpt").as_ref()), ["compact"]);
        assert_eq!(
            names(menu("$").as_ref()),
            ["receiving-code-review", "review-pr"]
        );
        assert_eq!(
            names(menu("$rev").as_ref()),
            ["review-pr", "receiving-code-review"]
        );
        assert_eq!(menu("/rex"), None, "nothing matches");
        assert_eq!(menu("/review"), None, "spelt in full");
        assert_eq!(menu("$review-pr"), None, "spelt in full");
        assert_eq!(offering(&draft("/"), &[], None, None), None, "none listed");
        assert_eq!(
            offering(&draft("/re"), &commands, None, Some("/re")),
            None,
            "dismissed for this draft"
        );
        assert!(offering(&draft("/r"), &commands, None, Some("/re")).is_some());
    }

    #[test]
    fn an_entry_of_another_type_is_not_offered() {
        let skill = AvailableCommand::Skill(v2::Skill::new("tidy", "tidy up"));
        let commands = vec![skill, command("compact")];
        assert_eq!(
            names(offering(&draft("/"), &commands, None, None).as_ref()),
            ["compact"]
        );
        assert_eq!(offering(&draft("$"), &commands, None, None), None);
    }

    #[test]
    fn the_selection_follows_its_name() {
        let mut menu =
            offering(&draft("/re"), &listed(&["review", "rewind"]), None, None).expect("a menu");
        menu.step(true);
        menu.step(true);
        assert_eq!(menu.selected().map(|row| row.name.as_str()), Some("rewind"));
        let moved = listed(&["init", "rewind", "review"]);
        let kept = offering(&draft("/re"), &moved, Some(&menu), None).expect("a menu");
        assert_eq!(kept.selected().map(|row| row.name.as_str()), Some("rewind"));
        let narrowed = offering(&draft("/rew"), &moved, Some(&kept), None).expect("a menu");
        assert_eq!(
            narrowed.selected().map(|row| row.name.as_str()),
            Some("rewind")
        );
        let unmoved = offering(&draft("/"), &moved, None, None).expect("a menu");
        let typed = offering(&draft("/re"), &moved, Some(&unmoved), None).expect("a menu");
        assert_eq!(
            typed.selected().map(|row| row.name.as_str()),
            Some("rewind"),
            "the first row, with the arrows not moved"
        );
        let gone = offering(&draft("/re"), &listed(&["review"]), Some(&kept), None);
        assert_eq!(
            gone.as_ref()
                .and_then(Menu::selected)
                .map(|row| row.name.as_str()),
            Some("review"),
            "the first row once its entry is gone"
        );
    }

    #[test]
    fn the_selection_stays_drawn_where_fewer_rows_fit() {
        let commands = listed(&["a1", "a2", "a3", "a4", "a5", "a6"]);
        let mut menu = offering(&draft("/a"), &commands, None, None).expect("a menu");
        for _ in 0..5 {
            menu.step(true);
        }
        let backend = ratatui::backend::TestBackend::new(30, 3);
        let mut terminal = ratatui::Terminal::new(backend).expect("a terminal");
        terminal
            .draw(|frame| draw(frame, frame.area(), &menu, Scheme::Off))
            .expect("draws");
        let buffer = terminal.backend().buffer();
        let rows: Vec<String> = buffer
            .content()
            .chunks(usize::from(buffer.area.width))
            .map(|cells| cells.iter().map(ratatui::buffer::Cell::symbol).collect())
            .collect();
        assert_eq!(
            rows.iter().map(|row| row.trim_end()).collect::<Vec<_>>(),
            ["   /a4  run a4", "   /a5  run a5", " › /a6  run a6"]
        );
    }

    #[test]
    fn taking_an_entry_writes_it_in_place_of_the_word() {
        let commands = listed(&["review", "$review-pr"]);
        let taken = |text: &str, back: usize| {
            let mut typed = draft(text);
            for _ in 0..back {
                typed.left();
            }
            let menu = offering(&typed, &commands, None, None).expect("a menu");
            assert!(menu.take(&mut typed));
            (typed.text().to_string(), typed.cursor())
        };
        assert_eq!(taken("/re", 0), ("/review ".to_string(), 8));
        assert_eq!(
            taken("fix /re then", 5),
            ("fix /review then".to_string(), 12),
            "the rest kept, the cursor past the space"
        );
        assert_eq!(
            taken("/rvw", 2),
            ("/review ".to_string(), 8),
            "the whole word"
        );
        assert_eq!(
            taken("fix $rev then", 5),
            ("fix $review-pr then".to_string(), 15)
        );
    }
}
