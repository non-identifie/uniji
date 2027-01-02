//! Markdown an agent wrote, read into the blocks a page lays out: prose that
//! wraps, and the blocks that keep their own lines.

use std::ops::Range;

use pulldown_cmark::{Event, Options, Parser, Tag, TagEnd};
use ratatui::style::Modifier;

use crate::references::{self, Reference};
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

#[derive(Debug)]
struct OpenLink {
    address: String,
    /// How many runs came before its words.
    after: usize,
    /// The reference the message marks on its destination.
    reference: Option<usize>,
}

#[derive(Debug, Default)]
struct Reader<'r> {
    blocks: Vec<Block>,
    containers: Vec<Container>,
    runs: Vec<Run>,
    inks: Vec<Ink>,
    /// Whether each open strikethrough was written with a doubled tilde.
    strikes: Vec<bool>,
    links: Vec<OpenLink>,
    code: Option<String>,
    row: Vec<Vec<Run>>,
    head: Vec<Vec<Run>>,
    rows: Vec<Vec<Vec<Run>>>,
    gap_owed: bool,
    names_addresses: bool,
    references: &'r [Reference],
    /// The reference whose label was said last, which the rest of its span adds nothing to.
    labelled: Option<usize>,
    hyperlinks: bool,
}

/// Reads `source` as Markdown, in `ink` where the text asks for nothing else.
pub(crate) fn blocks(source: &str, ink: Ink) -> Vec<Block> {
    referring(source, ink, &[], false)
}

/// [`blocks`], each of `references` by its label in place of its address, which
/// follows it where `hyperlinks` are not drawn.
pub(crate) fn referring(
    source: &str,
    ink: Ink,
    references: &[Reference],
    hyperlinks: bool,
) -> Vec<Block> {
    let reader = Reader {
        references,
        hyperlinks,
        ..Reader::default()
    };
    read_blocks(source, ink, reader)
}

/// [`blocks`], a link and an image drawn with their address, whatever its scheme.
pub(crate) fn naming_addresses(source: &str, ink: Ink) -> Vec<Block> {
    let reader = Reader {
        names_addresses: true,
        ..Reader::default()
    };
    read_blocks(source, ink, reader)
}

fn read_blocks(source: &str, ink: Ink, mut reader: Reader<'_>) -> Vec<Block> {
    let options =
        Options::ENABLE_TABLES | Options::ENABLE_STRIKETHROUGH | Options::ENABLE_TASKLISTS;
    reader.inks = vec![ink];
    // Before it is parsed: a parser may part an escape from the sequence it opens.
    let source = printable(source);
    for (event, span) in Parser::new_ext(&source, options).into_offset_iter() {
        reader.read(event, &source, span);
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

impl Reader<'_> {
    /// Takes an event of `source`, drawing the references in its span.
    fn read(&mut self, event: Event<'_>, source: &str, span: Range<usize>) {
        let written = &source[span.clone()];
        match &event {
            Event::Text(text)
                if self.code.is_none() && self.links.is_empty() && **text == *written =>
            {
                self.say_referring(source, span);
            }
            Event::Start(Tag::Emphasis | Tag::Strong | Tag::Strikethrough)
            | Event::End(TagEnd::Emphasis | TagEnd::Strong | TagEnd::Strikethrough)
                if self
                    .labelled
                    .is_some_and(|at| holds(&self.references[at].span, &span)) => {}
            Event::Start(Tag::Link { .. }) | Event::End(TagEnd::Link)
                if written.starts_with('<')
                    && self
                        .references
                        .iter()
                        .any(|reference| holds(&span, &reference.span)) => {}
            Event::Start(Tag::Link { dest_url, .. }) => {
                let target = references::target(dest_url);
                let reference = self.references.iter().position(|reference| {
                    holds(&span, &reference.span) && Some(&reference.target) == target.as_ref()
                });
                self.open_link(dest_url, reference);
            }
            _ => self.take(event, written),
        }
    }

    fn say_referring(&mut self, source: &str, span: Range<usize>) {
        let references = self.references;
        let mut at = span.start;
        for (index, reference) in references.iter().enumerate() {
            let marked = &reference.span;
            if marked.start >= span.end || marked.end <= at {
                continue;
            }
            if marked.start >= at {
                self.say(&source[at..marked.start]);
                self.say_label(reference, index);
            } else if self.labelled != Some(index) {
                continue;
            }
            at = marked.end.min(span.end);
        }
        self.say(&source[at..span.end]);
    }

    fn say_label(&mut self, reference: &Reference, index: usize) {
        self.labelled = Some(index);
        let label = references::label(reference, index, self.ink());
        self.runs.push(label);
        if !self.hyperlinks {
            self.say_address(&reference.target);
        }
    }

    fn say_address(&mut self, address: &str) {
        let ghost = Ink::of(Role::Ghost);
        let address = printable(address);
        self.runs.push(Run::new(format!(" ({address})"), ghost));
    }

    fn ink(&self) -> Ink {
        self.inks.last().copied().unwrap_or_default()
    }

    fn say(&mut self, text: &str) {
        if let Some(code) = &mut self.code {
            code.push_str(text);
            return;
        }
        // An entity may spell a control character the source was cleaned of.
        let text = printable(text);
        if text.is_empty() {
            return;
        }
        let ink = self.ink();
        match self.runs.last_mut() {
            Some(run) if run.ink == ink => run.text.push_str(&text),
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
            Tag::Image { dest_url, .. } if self.names_addresses => self.open_link(&dest_url, None),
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
            _ => self.end_text(),
        }
    }

    fn open_link(&mut self, address: &str, reference: Option<usize>) {
        self.links.push(OpenLink {
            address: address.to_string(),
            after: self.runs.len(),
            reference,
        });
        let mut ink = self.ink().with(Modifier::UNDERLINED);
        ink.link = reference;
        self.inks.push(ink);
    }

    fn close_link(&mut self) {
        self.close();
        let Some(OpenLink {
            address,
            after,
            reference,
        }) = self.links.pop()
        else {
            return;
        };
        let wordless = self
            .runs
            .iter()
            .skip(after)
            .all(|run| run.text.trim().is_empty());
        if let Some(index) = reference
            && wordless
        {
            let references = self.references;
            self.say_label(&references[index], index);
            return;
        }
        let named = self
            .runs
            .last()
            .is_some_and(|run| run.text.ends_with(&address));
        let shown = match reference {
            Some(_) => !self.hyperlinks,
            None => self.names_addresses || address.starts_with("http"),
        };
        if shown && !address.is_empty() && !named {
            self.say_address(&address);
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

fn holds(outer: &Range<usize>, inner: &Range<usize>) -> bool {
    outer.start <= inner.start && inner.end <= outer.end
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

    fn referred(source: &str, named: &[(&str, &str)], hyperlinks: bool) -> String {
        let references = crate::references::tests::naming(source, named);
        referring(source, Ink::PROSE, &references, hyperlinks)
            .iter()
            .map(text)
            .collect::<Vec<_>>()
            .join("|")
    }

    #[test]
    fn an_address_markdown_reads_in_parts_is_one_label() {
        for address in [
            "https://github.com/acme/app/blob/main/__init__.py",
            "https://github.com/acme/app/issues/7?a=1&b=*2*&c=3",
        ] {
            for source in [
                address.to_string(),
                format!("a **{address}** b"),
                format!("<{address}>, *then*"),
                format!("# {address}"),
                format!("- {address}\n- next"),
            ] {
                let drawn = referred(&source, &[(address, "LABEL")], true);
                let unmarked = referred(&source.replace(address, "LABEL"), &[], true)
                    .replace("<LABEL>", "LABEL");
                assert_eq!(drawn, unmarked, "{source}");
            }
        }
    }

    #[test]
    fn an_escape_spelled_as_an_entity_is_not_drawn() {
        let source = format!("[run&#27;&#91;2J]({PAGE}) &#7;&#x9b;and");
        for hyperlinks in [true, false] {
            let drawn = referred(&source, &[(PAGE, "page")], hyperlinks);
            assert!(!drawn.contains(char::is_control), "{drawn:?}");
        }
    }

    #[test]
    fn a_marked_link_shows_its_address_whatever_the_case_of_its_scheme() {
        let address = "HTTPS://example.com/a";
        let source = format!("[the run]({address})");
        assert_eq!(
            referred(&source, &[(address, "page")], false),
            format!("the run ({address})")
        );
        assert_eq!(referred(&source, &[(address, "page")], true), "the run");
    }

    #[test]
    fn a_marked_link_with_no_words_is_its_label() {
        for source in [
            format!("[]({PAGE})"),
            format!("[![](https://example.com/b.svg)]({PAGE})"),
        ] {
            assert_eq!(referred(&source, &[(PAGE, "page")], true), "page");
            assert_eq!(
                referred(&source, &[(PAGE, "page")], false),
                format!("page ({PAGE})")
            );
        }
    }

    #[test]
    fn a_reference_in_a_table_is_its_label() {
        let source = format!("| Run |\n|---|\n| {PAGE} |");
        let references = crate::references::tests::naming(&source, &[(PAGE, "page")]);
        let read = referring(&source, Ink::PROSE, &references, true);
        let [Block::Table { rows, .. }] = read.as_slice() else {
            panic!("one table: {read:?}");
        };
        assert_eq!(
            (rows[0][0][0].text.as_str(), rows[0][0][0].ink.link),
            ("page", Some(0))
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
