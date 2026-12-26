//! Reading the candidates a message's text holds: the pieces that may name a file.

use std::ops::Range;

use pulldown_cmark::{Event, Options, Parser, Tag};

use super::{file_url, vault_link, wikilink};

const TRAILING_PUNCTUATION: &[char] = &['.', ',', ';', '!', '?', '…'];

/// How a candidate is spelled, which decides how its target is looked up.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Form {
    /// The whole content of an inline code span.
    CodeSpan,
    /// `[label](destination)`, covering its label.
    MarkdownLink {
        /// What the destination's `#fragment` names.
        heading: Option<String>,
    },
    /// `[[target]]`, a note named rather than a path.
    Wikilink {
        /// What `#heading` names.
        heading: Option<String>,
    },
    /// An `obsidian://open` URL, naming a file inside a vault by the vault's name.
    VaultUrl {
        /// The vault's name, as the URL spells it.
        vault: String,
    },
    /// A `file://` URL, naming an absolute path on the server's host.
    FileUrl,
}

/// A piece of a message's text that may name a file.
#[derive(Debug)]
pub struct Candidate {
    /// The first byte of the span the link would cover.
    pub start: usize,
    /// The byte after the span.
    pub end: usize,
    /// The path or name, with its `:line` suffixes and `#fragment` taken off.
    pub target: String,
    /// The line a `:line` suffix names.
    pub line: Option<u32>,
    /// How it is spelled.
    pub form: Form,
}

/// The candidates of `text`, in source order, offsets in bytes.
#[must_use]
pub fn candidates(text: &str) -> Vec<Candidate> {
    let mut found = path_candidates(text);
    drop_candidates_inside_links(text, &mut found);
    found.extend(
        vault_link::in_markdown(text)
            .into_iter()
            .map(|link| Candidate {
                start: link.span.start,
                end: link.span.end,
                target: link.file,
                line: None,
                form: Form::VaultUrl { vault: link.vault },
            }),
    );
    found.extend(
        file_url::in_markdown(text)
            .into_iter()
            .map(|(span, path)| Candidate {
                start: span.start,
                end: span.end,
                target: path,
                line: None,
                form: Form::FileUrl,
            }),
    );
    found.sort_by_key(|candidate| candidate.start);
    found
}

/// The line scanner cannot tell every Markdown link (a title, an escaped `]`, nested
/// parentheses); a candidate inside a link's text is part of its label, not a file link.
fn drop_candidates_inside_links(text: &str, found: &mut Vec<Candidate>) {
    let checked = |c: &Candidate| matches!(c.form, Form::CodeSpan | Form::MarkdownLink { .. });
    if !text.contains(']') || !found.iter().any(checked) {
        return;
    }
    // CommonMark links do not nest, so the ranges are disjoint and in source order.
    let links: Vec<Range<usize>> =
        Parser::new_ext(text, Options::ENABLE_TABLES | Options::ENABLE_STRIKETHROUGH)
            .into_offset_iter()
            .filter(|(event, _)| matches!(event, Event::Start(Tag::Link { .. })))
            .map(|(_, span)| span)
            .collect();
    found.retain(|candidate| {
        if !checked(candidate) {
            return true;
        }
        let at = links.partition_point(|link| link.end <= candidate.start);
        let Some(link) = links.get(at).filter(|link| link.contains(&candidate.start)) else {
            return true;
        };
        matches!(candidate.form, Form::MarkdownLink { .. })
            && labels_whole_link(text, candidate, link)
    });
}

fn labels_whole_link(text: &str, candidate: &Candidate, link: &Range<usize>) -> bool {
    let destination = text
        .get(candidate.end..link.end)
        .and_then(|rest| rest.strip_prefix("]("))
        .and_then(|rest| rest.strip_suffix(')'));
    candidate.start == link.start + 1 && destination.is_some_and(|d| !d.contains(')'))
}

fn path_candidates(text: &str) -> Vec<Candidate> {
    let mut found = Vec::new();
    let mut fence: Option<(char, usize)> = None;
    let mut offset = 0;
    for line in text.split_inclusive('\n') {
        match fence {
            Some(open) => {
                if closes_fence(line, open) {
                    fence = None;
                }
            }
            None => match opens_fence(line) {
                Some(open) => fence = Some(open),
                None => scan_line(line, offset, &mut found),
            },
        }
        offset += line.len();
    }
    found
}

fn without_quote_markers(line: &str) -> &str {
    let mut rest = line.trim_start();
    while let Some(quoted) = rest.strip_prefix('>') {
        rest = quoted.trim_start();
    }
    rest
}

fn opens_fence(line: &str) -> Option<(char, usize)> {
    let trimmed = without_quote_markers(line);
    let marker = trimmed.chars().next().filter(|c| matches!(c, '`' | '~'))?;
    let run = trimmed.chars().take_while(|c| *c == marker).count();
    let info = &trimmed[run..];
    (run >= 3 && (marker == '~' || !info.contains('`'))).then_some((marker, run))
}

fn closes_fence(line: &str, (marker, length): (char, usize)) -> bool {
    let trimmed = without_quote_markers(line).trim_end();
    let run = trimmed.chars().take_while(|c| *c == marker).count();
    run >= length && run == trimmed.chars().count()
}

fn scan_line(line: &str, base: usize, found: &mut Vec<Candidate>) {
    let bytes = line.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'`' => i = scan_code_span(line, i, base, found),
            b'[' if line[i..].starts_with("[[") => i = scan_wikilink(line, i, base, found),
            b'[' => i = scan_link(line, i, base, found),
            _ => i += 1,
        }
    }
}

fn scan_code_span(line: &str, at: usize, base: usize, found: &mut Vec<Candidate>) -> usize {
    let run = line[at..].bytes().take_while(|b| *b == b'`').count();
    let content_start = at + run;
    let mut search = content_start;
    while let Some(next) = line[search..].find('`') {
        let close = search + next;
        let closing = line[close..].bytes().take_while(|b| *b == b'`').count();
        if closing == run {
            let content = &line[content_start..close];
            let inner = content.trim_start();
            let start = content_start + (content.len() - inner.len());
            if let Some(candidate) = token_candidate(inner.trim_end(), base + start, Form::CodeSpan)
            {
                found.push(candidate);
            }
            return close + closing;
        }
        search = close + closing;
    }
    content_start
}

fn scan_link(line: &str, at: usize, base: usize, found: &mut Vec<Candidate>) -> usize {
    if is_escaped(line, at) {
        return at + 1;
    }
    let Some(label_len) = line[at + 1..].find(']') else {
        return at + 1;
    };
    let label_end = at + 1 + label_len;
    let label = &line[at + 1..label_end];
    let Some(destination) = line[label_end + 1..]
        .strip_prefix('(')
        .and_then(|after| after.split_once(')'))
        .map(|(destination, _)| destination)
    else {
        return at + 1;
    };
    let link_end = label_end + 1 + 1 + destination.len() + 1;
    let well_formed = !label.is_empty()
        && !label.contains('[')
        && !destination.contains(char::is_whitespace)
        && !destination.contains('(');
    if !well_formed {
        return at + 1;
    }
    let image = line[..at].ends_with('!');
    let (path, fragment) = destination
        .split_once('#')
        .map_or((destination, None), |(path, fragment)| {
            (path, Some(fragment))
        });
    let heading = fragment.and_then(heading_of_fragment);
    if !image && let Some(link) = token_candidate(path, 0, Form::MarkdownLink { heading }) {
        found.push(Candidate {
            start: base + at + 1,
            end: base + label_end,
            ..link
        });
    }
    link_end
}

fn is_escaped(line: &str, at: usize) -> bool {
    line[..at].bytes().rev().take_while(|b| *b == b'\\').count() % 2 == 1
}

/// The protocol specification's *File links* page, § Reading a token.
fn heading_of_fragment(fragment: &str) -> Option<String> {
    let decoded = percent_encoding::percent_decode_str(fragment)
        .decode_utf8()
        .ok()?;
    let heading = decoded.trim();
    (!heading.is_empty()).then(|| heading.to_string())
}

fn scan_wikilink(line: &str, at: usize, base: usize, found: &mut Vec<Candidate>) -> usize {
    let Some(wiki) = wikilink::parse(&line[at..]) else {
        return at + 1;
    };
    if !wiki.target.is_empty() {
        let embed = line[..at].ends_with('!');
        found.push(Candidate {
            start: base + at - usize::from(embed),
            end: base + at + wiki.len,
            target: wiki.target.to_string(),
            line: None,
            form: Form::Wikilink {
                heading: wiki.heading.map(str::to_string),
            },
        });
    }
    at + wiki.len
}

fn token_candidate(token: &str, start: usize, form: Form) -> Option<Candidate> {
    let token = token.trim_end_matches(TRAILING_PUNCTUATION);
    let (path, line) = split_suffixes(token);
    (is_path(path) || is_basename(path)).then(|| Candidate {
        start,
        end: start + token.len(),
        target: path.to_string(),
        line,
        form,
    })
}

fn split_suffixes(token: &str) -> (&str, Option<u32>) {
    let mut path = token;
    let mut numbers = Vec::new();
    while numbers.len() < 2
        && let Some((head, tail)) = path.rsplit_once(':')
        && !tail.is_empty()
        && tail.bytes().all(|b| b.is_ascii_digit())
    {
        numbers.push(tail);
        path = head;
    }
    let line = numbers
        .last()
        .and_then(|number| number.parse::<u32>().ok())
        .filter(|line| *line > 0);
    (path, line)
}

fn is_segment(part: &str) -> bool {
    !part.is_empty()
        && part
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'@' | b'+' | b'-'))
}

fn is_path(path: &str) -> bool {
    let mut parts = path.split('/');
    let prefix = parts.next().unwrap_or_default();
    let prefix_ok = prefix.is_empty() || prefix == "~" || is_segment(prefix);
    let mut segments = 0;
    let rest_ok = parts.all(|part| {
        segments += 1;
        is_segment(part)
    });
    prefix_ok && rest_ok && segments > 0
}

fn is_basename(name: &str) -> bool {
    let Some((stem, extension)) = name.rsplit_once('.') else {
        return false;
    };
    let stem_ok = stem
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        && stem
            .bytes()
            .next_back()
            .is_some_and(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'));
    let mut chars = extension.chars();
    let extension_ok = (1..=10).contains(&extension.len())
        && chars.next().is_some_and(|c| c.is_ascii_alphabetic())
        && chars.all(|c| c.is_ascii_alphanumeric());
    stem_ok && extension_ok
}

#[cfg(test)]
mod tests {
    use super::*;

    type Found = (String, String, Option<u32>);

    fn found(text: &str) -> Vec<Found> {
        candidates(text)
            .into_iter()
            .map(|c| (text[c.start..c.end].to_string(), c.target, c.line))
            .collect()
    }

    fn one(slice: &str, path: &str, line: Option<u32>) -> Vec<Found> {
        vec![(slice.to_string(), path.to_string(), line)]
    }

    #[test]
    fn a_code_span_naming_a_path_is_a_candidate() {
        assert_eq!(
            found("see `src/main.rs:12` here"),
            one("src/main.rs:12", "src/main.rs", Some(12))
        );
    }

    #[test]
    fn a_second_suffix_is_a_column_and_is_dropped() {
        assert_eq!(found("`a/b.rs:3:9`"), one("a/b.rs:3:9", "a/b.rs", Some(3)));
    }

    #[test]
    fn a_zero_line_reads_as_no_line() {
        assert_eq!(found("`a/b.rs:0`"), one("a/b.rs:0", "a/b.rs", None));
    }

    #[test]
    fn trailing_punctuation_is_stripped() {
        assert_eq!(found("`a/b.rs.`"), one("a/b.rs", "a/b.rs", None));
    }

    #[test]
    fn a_basename_with_an_extension_is_a_candidate() {
        assert_eq!(found("`Cargo.toml`"), one("Cargo.toml", "Cargo.toml", None));
        assert_eq!(found("`README`"), vec![]);
        assert_eq!(found("`v1.2.3`"), vec![]);
    }

    #[test]
    fn a_code_span_with_several_tokens_is_not() {
        assert_eq!(found("`cargo test a/b.rs`"), vec![]);
    }

    #[test]
    fn a_markdown_link_destination_is_a_candidate_and_covers_its_label() {
        assert_eq!(
            found("[the entry](crates/x/lib.rs:7)"),
            one("the entry", "crates/x/lib.rs", Some(7))
        );
    }

    #[test]
    fn a_markdown_link_fragment_is_its_heading_and_leaves_the_path() {
        let headed = |text: &str| {
            candidates(text)
                .into_iter()
                .map(|c| match c.form {
                    Form::MarkdownLink { heading } => (c.target, heading),
                    form => panic!("a Markdown link, not {form:?}"),
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(
            headed("[setup](docs/setup.md#install-steps)"),
            vec![(
                "docs/setup.md".to_string(),
                Some("install-steps".to_string())
            )]
        );
        assert_eq!(
            headed("[setup](docs/setup.md#Install%20steps)"),
            vec![(
                "docs/setup.md".to_string(),
                Some("Install steps".to_string())
            )]
        );
        assert_eq!(
            headed("[setup](docs/setup.md#)"),
            vec![("docs/setup.md".to_string(), None)]
        );
        assert_eq!(
            headed("[setup](docs/setup.md:4#h)"),
            vec![("docs/setup.md".to_string(), Some("h".to_string()))]
        );
        assert_eq!(
            found("[setup](docs/setup.md#h)"),
            one("setup", "docs/setup.md", None)
        );
    }

    #[test]
    fn a_url_or_anchor_destination_is_not() {
        assert_eq!(found("[x](https://a.b/c.rs)"), vec![]);
        assert_eq!(found("[x](#top)"), vec![]);
    }

    #[test]
    fn a_file_url_destination_is_one_candidate_on_the_url() {
        let text = "[`a.rs`](file:///w/a.rs)";
        let spans = candidates(text);
        assert_eq!(spans.len(), 1);
        assert_eq!(spans[0].form, Form::FileUrl);
        assert_eq!(spans[0].target, "/w/a.rs");
        assert_eq!(&text[spans[0].start..spans[0].end], "file:///w/a.rs");
    }

    #[test]
    fn an_image_is_not() {
        assert_eq!(found("![x](a/b.png)"), vec![]);
    }

    #[test]
    fn a_code_span_inside_a_link_label_is_not_a_second_candidate() {
        assert_eq!(found("[`a/b.rs`](a/b.rs)").len(), 1);
    }

    #[test]
    fn a_code_span_inside_a_titled_link_label_is_not_a_candidate() {
        let text = "[see `README.md`](obsidian://open?vault=notes&file=README \"title\")";
        let spans = candidates(text);
        assert_eq!(spans.len(), 1);
        assert!(matches!(spans[0].form, Form::VaultUrl { .. }));
        assert_eq!(found("[see `README.md`](a/b.rs 'title')"), vec![]);
        assert_eq!(found("[see `README.md`](a/b.rs \"a (draft)\")"), vec![]);
        assert_eq!(
            found("[see `README.md`](a/b.rs \"say \\\"hi\\\"\")"),
            vec![]
        );
        assert_eq!(found("[see `README.md`](a/b.rs (draft))"), vec![]);
        assert_eq!(found("[see \\] and `README.md`](a/b.rs \"t\")"), vec![]);
        assert_eq!(found("[see `README.md`](Plan_(draft) \"t\")"), vec![]);
        assert_eq!(found("[see `README.md`](<a b.rs> \"t\")"), vec![]);
        assert_eq!(
            found("[see `README.md`][ref]\n\n[ref]: https://a.b \"t\""),
            vec![]
        );
    }

    #[test]
    fn a_candidate_that_ends_past_the_link_holding_its_start_is_not_one() {
        assert_eq!(
            found("<https://example.com/[id> and more](notes.md)"),
            vec![]
        );
        assert_eq!(found("[a](b.md \"x [c\") d](e.md)"), vec![]);
    }

    #[test]
    fn a_link_inside_another_links_label_is_not_a_candidate() {
        assert_eq!(
            found("[see \\](a/b.rs) and `README.md`](https://example.com \"title\")"),
            vec![]
        );
        assert_eq!(found("[x](a/b.rs) [y](c/d.rs)").len(), 2);
    }

    #[test]
    fn a_code_span_after_an_unclosed_angle_destination_is_a_candidate() {
        assert_eq!(
            found("[see `a/b.rs`](<dest \"title\")"),
            one("a/b.rs", "a/b.rs", None)
        );
    }

    #[test]
    fn a_code_span_inside_a_parenthesized_title_with_a_parenthesis_is_a_candidate() {
        assert_eq!(
            found("[see `a/b.rs`](dest (a (b)))"),
            one("a/b.rs", "a/b.rs", None)
        );
    }

    #[test]
    fn an_escaped_bracket_opens_no_link() {
        assert_eq!(
            found("\\[see `a/b.rs`](dest \"draft\")"),
            one("a/b.rs", "a/b.rs", None)
        );
        assert_eq!(found("\\[x](a/b.rs)"), vec![]);
        assert_eq!(found("\\\\[x](a/b.rs)"), one("x", "a/b.rs", None));
    }

    #[test]
    fn a_code_span_inside_brackets_with_two_titles_is_a_candidate() {
        assert_eq!(
            found("[see `a/b.rs`](dest \"one\" \"two\")"),
            one("a/b.rs", "a/b.rs", None)
        );
    }

    #[test]
    fn a_code_span_inside_brackets_that_are_not_a_link_is_a_candidate() {
        assert_eq!(
            found("[see `a/b.rs`](not a link)"),
            one("a/b.rs", "a/b.rs", None)
        );
    }

    #[test]
    fn a_bare_path_in_prose_is_not() {
        assert_eq!(found("open src/main.rs now"), vec![]);
    }

    #[test]
    fn a_fenced_block_is_skipped() {
        let text = "```\n`a/b.rs`\na/b.rs\n```\nafter `c/d.rs`";
        assert_eq!(found(text), one("c/d.rs", "c/d.rs", None));
    }

    #[test]
    fn a_tilde_path_and_an_absolute_path_are_candidates() {
        assert_eq!(
            found("`~/src/x.md` and `/etc/hosts`"),
            vec![
                ("~/src/x.md".to_string(), "~/src/x.md".to_string(), None),
                ("/etc/hosts".to_string(), "/etc/hosts".to_string(), None),
            ]
        );
    }

    #[test]
    fn offsets_count_bytes() {
        let text = "é `a/b.rs`";
        let candidates = candidates(text);
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].start, 4);
        assert_eq!(
            &text.as_bytes()[candidates[0].start..candidates[0].end],
            b"a/b.rs"
        );
    }

    #[test]
    fn the_same_path_twice_is_two_candidates() {
        let twice = found("`a/b.rs` then `a/b.rs`");
        assert_eq!(twice.len(), 2);
        assert_eq!(twice[0], twice[1]);
    }

    #[test]
    fn a_fenced_block_inside_a_blockquote_is_skipped() {
        let text = "> ```\n> `a/b.rs`\n> ```\n> after `c/d.rs`";
        assert_eq!(found(text), one("c/d.rs", "c/d.rs", None));
    }
}
