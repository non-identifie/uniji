//! Markdown an agent wrote, read into the blocks a page lays out: prose that
//! wraps, and the blocks that keep their own lines.

use pulldown_cmark::{Event, Options, Parser, Tag, TagEnd};
use ratatui::style::Modifier;

use crate::text::{Ink, Run, cells, printable};
use crate::theme::Role;

/// One block of a Markdown text, in reading order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Block {
    /// Prose that wraps: `first` leads its first line and `rest` every later one.
    Text {
        first: Vec<Run>,
        rest: Vec<Run>,
        runs: Vec<Run>,
    },
    /// A code block's lines, which never wrap.
    Code(Vec<String>),
    Table {
        head: Vec<Vec<Run>>,
        rows: Vec<Vec<Vec<Run>>>,
    },
    Rule,
    Gap,
}

#[derive(Debug)]
enum Container {
    Quote,
    List { next: Option<u64> },
    Item { marker: String, led: bool },
}

#[derive(Debug, Default)]
struct Reader {
    blocks: Vec<Block>,
    containers: Vec<Container>,
    runs: Vec<Run>,
    inks: Vec<Ink>,
    /// Whether each open strikethrough was written with a doubled tilde.
    strikes: Vec<bool>,
    links: Vec<String>,
    code: Option<String>,
    row: Vec<Vec<Run>>,
    head: Vec<Vec<Run>>,
    rows: Vec<Vec<Vec<Run>>>,
    gap_owed: bool,
    names_addresses: bool,
}

/// Reads `source` as Markdown, in `ink` where the text asks for nothing else.
pub(crate) fn blocks(source: &str, ink: Ink) -> Vec<Block> {
    read_blocks(source, ink, false)
}

/// [`blocks`], a link and an image drawn with their address, whatever its scheme.
pub(crate) fn naming_addresses(source: &str, ink: Ink) -> Vec<Block> {
    read_blocks(source, ink, true)
}

fn read_blocks(source: &str, ink: Ink, names_addresses: bool) -> Vec<Block> {
    let options =
        Options::ENABLE_TABLES | Options::ENABLE_STRIKETHROUGH | Options::ENABLE_TASKLISTS;
    let mut reader = Reader {
        inks: vec![ink],
        names_addresses,
        ..Reader::default()
    };
    // Before it is parsed: a parser may part an escape from the sequence it opens.
    let source = printable(source);
    for (event, span) in Parser::new_ext(&source, options).into_offset_iter() {
        reader.take(event, &source[span]);
    }
    reader.end_text();
    reader.blocks
}

/// The first line of `source` as inline Markdown, with no block read into it.
pub(crate) fn inline(source: &str, ink: Ink) -> Vec<Run> {
    let line = source.lines().next().unwrap_or_default();
    blocks(line, ink)
        .into_iter()
        .find_map(|block| match block {
            Block::Text { runs, .. } => Some(runs),
            _ => None,
        })
        .unwrap_or_else(|| vec![Run::new(printable(line), ink)])
}

impl Reader {
    fn ink(&self) -> Ink {
        self.inks.last().copied().unwrap_or_default()
    }

    fn say(&mut self, text: &str) {
        if let Some(code) = &mut self.code {
            code.push_str(text);
            return;
        }
        let ink = self.ink();
        match self.runs.last_mut() {
            Some(run) if run.ink == ink => run.text.push_str(text),
            _ => self.runs.push(Run::new(text, ink)),
        }
    }

    fn open(&mut self, mark: Modifier) {
        self.inks.push(self.ink().with(mark));
    }

    fn close(&mut self) {
        if self.inks.len() > 1 {
            self.inks.pop();
        }
    }

    fn push(&mut self, block: Block) {
        if self.gap_owed && !self.blocks.is_empty() {
            self.blocks.push(Block::Gap);
        }
        self.gap_owed = false;
        self.blocks.push(block);
    }

    fn end_text(&mut self) {
        if self.runs.is_empty() {
            return;
        }
        let ghost = Ink::of(Role::Ghost);
        let (mut first, mut rest) = (Vec::new(), Vec::new());
        for container in &mut self.containers {
            match container {
                Container::Quote => {
                    first.push(Run::new("│ ", ghost));
                    rest.push(Run::new("│ ", ghost));
                }
                Container::Item { marker, led } => {
                    let hang = " ".repeat(cells(marker));
                    if std::mem::replace(led, true) {
                        first.push(Run::prose(hang.clone()));
                    } else {
                        first.push(Run::new(marker.clone(), ghost));
                    }
                    rest.push(Run::prose(hang));
                }
                Container::List { .. } => {}
            }
        }
        let runs = std::mem::take(&mut self.runs);
        self.push(Block::Text { first, rest, runs });
    }

    fn in_list(&self) -> bool {
        self.containers
            .iter()
            .any(|container| matches!(container, Container::List { .. }))
    }

    /// The number the next item of the innermost list takes, for a numbered one.
    fn next_number(&mut self) -> Option<u64> {
        let innermost = self.containers.iter_mut().rev().find_map(|container| {
            if let Container::List { next } = container {
                Some(next)
            } else {
                None
            }
        })?;
        let taken = (*innermost)?;
        innermost.replace(taken + 1);
        Some(taken)
    }

    fn take(&mut self, event: Event<'_>, written: &str) {
        match event {
            Event::Start(tag) => self.start(tag, written),
            Event::End(tag) => self.end(tag),
            Event::Text(text)
            | Event::Html(text)
            | Event::InlineHtml(text)
            | Event::InlineMath(text)
            | Event::DisplayMath(text) => self.say(&text),
            Event::Code(text) => {
                let mut code = self.ink();
                code.role = Some(Role::Code);
                self.inks.push(code);
                self.say(&text);
                self.close();
            }
            Event::FootnoteReference(label) => self.say(&format!("[^{label}]")),
            Event::SoftBreak => self.say(" "),
            Event::HardBreak => self.say("\n"),
            Event::Rule => {
                self.end_text();
                self.push(Block::Rule);
                self.gap_owed = true;
            }
            Event::TaskListMarker(done) => self.say(if done { "[x] " } else { "[ ] " }),
        }
    }

    fn start(&mut self, tag: Tag<'_>, written: &str) {
        match tag {
            Tag::Heading { .. } => {
                self.end_text();
                self.open(Modifier::BOLD);
            }
            Tag::BlockQuote(_) => {
                self.end_text();
                self.containers.push(Container::Quote);
            }
            Tag::CodeBlock(_) => {
                self.end_text();
                self.code = Some(String::new());
            }
            Tag::List(next) => {
                self.end_text();
                self.containers.push(Container::List { next });
            }
            Tag::Item => {
                self.end_text();
                let marker = self
                    .next_number()
                    .map_or_else(|| "• ".to_string(), |at| format!("{at}. "));
                self.containers.push(Container::Item { marker, led: false });
            }
            Tag::Image { dest_url, .. } if self.names_addresses => self.open_link(&dest_url),
            Tag::Emphasis | Tag::Image { .. } => self.open(Modifier::ITALIC),
            Tag::Strong => self.open(Modifier::BOLD),
            Tag::Strikethrough => {
                let doubled = written.starts_with("~~");
                self.strikes.push(doubled);
                if doubled {
                    self.open(Modifier::CROSSED_OUT);
                } else {
                    self.say("~");
                }
            }
            Tag::Link { dest_url, .. } => self.open_link(&dest_url),
            _ => self.end_text(),
        }
    }

    fn open_link(&mut self, address: &str) {
        self.links.push(address.to_string());
        self.open(Modifier::UNDERLINED);
    }

    fn close_link(&mut self) {
        self.close();
        let address = self.links.pop().unwrap_or_default();
        let named = self
            .runs
            .last()
            .is_some_and(|run| run.text.ends_with(&address));
        let shown = self.names_addresses || address.starts_with("http");
        if shown && !address.is_empty() && !named {
            let ghost = Ink::of(Role::Ghost);
            self.runs.push(Run::new(format!(" ({address})"), ghost));
        }
    }

    fn end(&mut self, tag: TagEnd) {
        match tag {
            TagEnd::Paragraph => {
                self.end_text();
                self.gap_owed = true;
            }
            TagEnd::Heading(_) => {
                self.end_text();
                self.close();
                self.gap_owed = true;
            }
            TagEnd::BlockQuote(_) => {
                self.end_text();
                self.containers.pop();
                self.gap_owed = true;
            }
            TagEnd::CodeBlock => {
                let code = self.code.take().unwrap_or_default();
                self.push(Block::Code(code.lines().map(str::to_string).collect()));
                self.gap_owed = true;
            }
            TagEnd::List(_) => {
                self.end_text();
                self.containers.pop();
                self.gap_owed = !self.in_list();
            }
            TagEnd::Item => {
                self.end_text();
                self.containers.pop();
                self.gap_owed = false;
            }
            TagEnd::TableCell => {
                let cell = std::mem::take(&mut self.runs);
                self.row.push(cell);
            }
            TagEnd::TableHead => self.head = std::mem::take(&mut self.row),
            TagEnd::TableRow => {
                let row = std::mem::take(&mut self.row);
                self.rows.push(row);
            }
            TagEnd::Table => {
                let table = Block::Table {
                    head: std::mem::take(&mut self.head),
                    rows: std::mem::take(&mut self.rows),
                };
                self.push(table);
                self.gap_owed = true;
            }
            TagEnd::Image if self.names_addresses => self.close_link(),
            TagEnd::Emphasis | TagEnd::Strong | TagEnd::Image => self.close(),
            TagEnd::Strikethrough => {
                if self.strikes.pop().unwrap_or(false) {
                    self.close();
                } else {
                    self.say("~");
                }
            }
            TagEnd::Link => self.close_link(),
            _ => self.end_text(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PAGE: &str = "https://example.com/a";

    fn text(block: &Block) -> String {
        match block {
            Block::Text { first, runs, .. } => first
                .iter()
                .chain(runs)
                .map(|run| run.text.as_str())
                .collect(),
            Block::Code(lines) => format!("code:{}", lines.join("|")),
            Block::Table { head, rows } => format!("table:{}x{}", head.len(), rows.len()),
            Block::Rule => "rule".to_string(),
            Block::Gap => String::new(),
        }
    }

    fn read(source: &str) -> Vec<String> {
        blocks(source, Ink::PROSE).iter().map(text).collect()
    }

    fn said(source: &str) -> String {
        inline(source, Ink::PROSE)
            .iter()
            .map(|run| run.text.as_str())
            .collect()
    }

    #[test]
    fn blocks_come_in_reading_order_with_a_gap_between_them() {
        let source = [
            "# Title",
            "",
            "A paragraph",
            "over two lines.",
            "",
            "```rust",
            "fn main() {}",
            "",
            "let x;",
            "```",
            "",
            "---",
            "",
            "After.",
        ]
        .join("\n");
        assert_eq!(
            read(&source),
            [
                "Title",
                "",
                "A paragraph over two lines.",
                "",
                "code:fn main() {}||let x;",
                "",
                "rule",
                "",
                "After.",
            ]
        );
    }

    #[test]
    fn a_tight_list_has_no_gap_between_its_items_and_a_nested_one_hangs() {
        let source = [
            "Steps:",
            "",
            "1. First",
            "2. Second",
            "   - nested",
            "   - [x] done",
            "3. Third",
            "",
            "End.",
        ]
        .join("\n");
        assert_eq!(
            read(&source),
            [
                "Steps:",
                "",
                "1. First",
                "2. Second",
                "   • nested",
                "   • [x] done",
                "3. Third",
                "",
                "End.",
            ]
        );
        let Block::Text { rest, .. } = &blocks(&source, Ink::PROSE)[4] else {
            panic!("the nested item is prose");
        };
        assert_eq!(
            rest.iter().map(|run| run.text.as_str()).collect::<String>(),
            "     ",
            "a wrapped line hangs under its item's text"
        );
    }

    #[test]
    fn a_quote_leads_every_line_with_its_bar() {
        let quoted = blocks("> quoted words", Ink::PROSE);
        let [Block::Text { first, rest, runs }] = quoted.as_slice() else {
            panic!("one block: {quoted:?}");
        };
        assert_eq!(
            (first[0].text.as_str(), rest[0].text.as_str()),
            ("│ ", "│ ")
        );
        assert_eq!(runs[0].text, "quoted words");
    }

    #[test]
    fn inline_reads_no_list_or_quote_marker_into_the_line() {
        assert_eq!(said("- a **listed** line"), "a listed line");
        assert_eq!(said("> a quoted line"), "a quoted line");
        assert_eq!(said("3. a numbered line"), "a numbered line");
    }

    #[test]
    fn a_line_with_no_text_is_read_printable() {
        assert_eq!(said("```rust\u{1b}[2J"), "```rust");
        assert_eq!(said("---"), "---");
    }

    #[test]
    fn inline_marks_become_inks() {
        let runs = inline("a **bold** `code` *it* ~~gone~~ ~kept~ end", Ink::PROSE);
        let inks: Vec<(&str, Ink)> = runs
            .iter()
            .map(|run| (run.text.as_str(), run.ink))
            .collect();
        let struck = Ink::PROSE.with(Modifier::CROSSED_OUT);
        let italic = Ink::PROSE.with(Modifier::ITALIC);
        assert_eq!(
            inks,
            [
                ("a ", Ink::PROSE),
                ("bold", Ink::PROSE.with(Modifier::BOLD)),
                (" ", Ink::PROSE),
                ("code", Ink::of(Role::Code)),
                (" ", Ink::PROSE),
                ("it", italic),
                (" ", Ink::PROSE),
                ("gone", struck),
                (" ~kept~ end", Ink::PROSE),
            ]
        );
    }

    #[test]
    fn a_link_keeps_its_address_when_its_words_are_not_it() {
        assert_eq!(
            said(&format!("see [the page]({PAGE}) and <{PAGE}>")),
            format!("see the page ({PAGE}) and {PAGE}")
        );
    }

    #[test]
    fn a_table_keeps_its_cells() {
        let source = [
            "| Choice | Wait |",
            "|---|---|",
            "| Keep **it** | 10 min |",
            "| Drop | none |",
        ]
        .join("\n");
        let read = blocks(&source, Ink::PROSE);
        let [Block::Table { head, rows }] = read.as_slice() else {
            panic!("one table: {read:?}");
        };
        assert_eq!(head.len(), 2);
        assert_eq!(rows.len(), 2);
        assert_eq!(
            rows[0][0][1],
            Run::new("it", Ink::PROSE.with(Modifier::BOLD))
        );
        assert_eq!(rows[1][1], [Run::prose("none")]);
    }

    #[test]
    fn a_headline_is_its_first_line_with_no_block_read_into_it() {
        assert_eq!(
            said("allow `cargo nextest run`\nand more"),
            "allow cargo nextest run"
        );
        assert_eq!(said("plain words"), "plain words");
        assert_eq!(said(""), "");
    }
}
