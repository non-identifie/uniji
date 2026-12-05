//! Reading the `obsidian://open?vault=` URLs a Markdown text links to.

use std::ops::Range;

use percent_encoding::percent_decode_str;
use pulldown_cmark::{Event, LinkType, Options, Parser, Tag, TagEnd};

const SCHEME: &str = "obsidian";

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct VaultLink {
    /// The URL's bytes, as the text spells it.
    pub(crate) span: Range<usize>,
    pub(crate) vault: String,
    pub(crate) file: String,
}

struct OpenLink {
    vault: String,
    file: String,
    start: usize,
    label_end: usize,
}

/// In no order, offsets in bytes. Markdown is read as `session_mentions` reads it, which finds
/// no mention inside a link, so the two never mark the same bytes.
#[must_use]
pub(crate) fn in_markdown(text: &str) -> Vec<VaultLink> {
    if !names_the_scheme(text) {
        return Vec::new();
    }
    let mut events = Parser::new_ext(text, Options::ENABLE_TABLES | Options::ENABLE_STRIKETHROUGH)
        .into_offset_iter();
    let mut found = Vec::new();
    for (_, definition) in events.reference_definitions().iter() {
        if let Some((vault, file)) = parse(&definition.dest)
            && let Some(span) = defined_destination(text, definition.span.clone())
        {
            found.push(VaultLink { span, vault, file });
        }
    }
    let mut open: Option<OpenLink> = None;
    for (event, span) in &mut events {
        match event {
            Event::Start(Tag::Link {
                link_type,
                dest_url,
                ..
            }) => {
                let Some((vault, file)) = parse(&dest_url) else {
                    continue;
                };
                match link_type {
                    LinkType::Autolink => found.push(VaultLink {
                        span: span.start + 1..span.end - 1,
                        vault,
                        file,
                    }),
                    LinkType::Inline => {
                        open = Some(OpenLink {
                            vault,
                            file,
                            start: span.start,
                            label_end: span.start + 1,
                        });
                    }
                    _ => {}
                }
            }
            Event::End(TagEnd::Link) => {
                if let Some(link) = open.take_if(|link| link.start == span.start)
                    && let Some(span) = inline_destination(text, link.label_end, span.end)
                {
                    found.push(VaultLink {
                        span,
                        vault: link.vault,
                        file: link.file,
                    });
                }
            }
            _ => {
                if let Some(link) = &mut open {
                    link.label_end = link.label_end.max(span.end);
                }
            }
        }
    }
    found
}

fn names_the_scheme(text: &str) -> bool {
    first_url(text).is_some()
}

fn first_url(text: &str) -> Option<usize> {
    text.match_indices("://").find_map(|(at, _)| {
        let start = at.checked_sub(SCHEME.len())?;
        text.get(start..at)?
            .eq_ignore_ascii_case(SCHEME)
            .then_some(start)
    })
}

fn inline_destination(text: &str, label_end: usize, link_end: usize) -> Option<Range<usize>> {
    let opens = text.get(label_end..link_end)?.find("](")?;
    destination(text, label_end + opens + 2, link_end)
}

fn defined_destination(text: &str, definition: Range<usize>) -> Option<Range<usize>> {
    let opens = text.get(definition.clone())?.find("]:")?;
    destination(text, definition.start + opens + 2, definition.end)
}

/// The URL spelled after `from`: to its `>` when a `<` opens it, else to the first space or the
/// `)` that closes no parenthesis of its own.
fn destination(text: &str, from: usize, end: usize) -> Option<Range<usize>> {
    let start = from + first_url(text.get(from..end)?)?;
    let angled = text[from..start].ends_with('<');
    let mut depth = 0_usize;
    let mut escaped = false;
    for (offset, c) in text[start..end].char_indices() {
        let ends = match c {
            _ if escaped => false,
            '>' => angled,
            ')' if !angled => {
                let closes = depth == 0;
                depth = depth.saturating_sub(1);
                closes
            }
            '(' if !angled => {
                depth += 1;
                false
            }
            c => !angled && c.is_ascii_whitespace(),
        };
        if ends {
            return Some(start..start + offset);
        }
        escaped = c == '\\' && !escaped;
    }
    (start < end).then_some(start..end)
}

/// The vault and the file an `obsidian://open` URL names; `None` for one naming an absolute
/// `path`, which needs no vault.
fn parse(url: &str) -> Option<(String, String)> {
    let (scheme, rest) = url.split_once("://")?;
    let rest = rest.split_once('#').map_or(rest, |(before, _)| before);
    let (place, query) = rest.split_once('?')?;
    let host = place.split('/').next().unwrap_or_default();
    if !scheme.eq_ignore_ascii_case(SCHEME) || host != "open" {
        return None;
    }
    let item = |wanted: &str| {
        query
            .split('&')
            .filter_map(|item| item.split_once('='))
            .find(|(name, _)| *name == wanted)
            .and_then(|(_, value)| percent_decode_str(value).decode_utf8().ok())
    };
    if item("path").is_some_and(|path| path.starts_with('/')) {
        return None;
    }
    let vault = item("vault")?;
    let file = item("file")?;
    let file = file.trim_matches('/');
    (!vault.is_empty() && !file.is_empty()).then(|| (vault.into_owned(), file.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    const URL: &str = "obsidian://open?vault=notes&file=a%2Fb";

    fn spelled(text: &str) -> Vec<&str> {
        let mut found = in_markdown(text);
        found.sort_by_key(|link| link.span.start);
        found.into_iter().map(|link| &text[link.span]).collect()
    }

    fn names(url: &str) -> Option<String> {
        parse(url).map(|(vault, file)| format!("{vault}: {file}"))
    }

    #[test]
    fn a_vault_and_a_file_are_read_decoded() {
        assert_eq!(
            names("obsidian://open?vault=My%20Notes&file=a%2Fcaf%C3%A9").as_deref(),
            Some("My Notes: a/café")
        );
        assert_eq!(
            names("obsidian://open?vault=notes&file=a/b.canvas").as_deref(),
            Some("notes: a/b.canvas")
        );
        assert_eq!(
            names("OBSIDIAN://open/?file=%2Fa%2F&vault=notes#x").as_deref(),
            Some("notes: a")
        );
        assert_eq!(
            names("obsidian://open?vault=a+b&file=c+d").as_deref(),
            Some("a+b: c+d")
        );
    }

    #[test]
    fn another_action_scheme_or_shape_names_none() {
        for url in [
            "obsidian://search?vault=notes&query=x",
            "obsidian://open?vault=notes",
            "obsidian://open?file=a",
            "obsidian://open?vault=notes&file=",
            "obsidian://open?vault=notes&file=%2F",
            "obsidian://open?vault=&file=a",
            "obsidian://open",
            "obsidian:open?vault=notes&file=a",
            "https://open?vault=notes&file=a",
            "obsidian://open?vault=notes&file=%FF",
        ] {
            assert_eq!(names(url), None, "{url}");
        }
    }

    #[test]
    fn an_absolute_path_is_left_to_the_client_and_a_relative_one_is_not() {
        assert_eq!(
            names("obsidian://open?vault=notes&path=%2Fn%2Fa.md&file=b"),
            None
        );
        assert_eq!(
            names("obsidian://open?vault=notes&path=n&file=b").as_deref(),
            Some("notes: b")
        );
    }

    #[test]
    fn the_span_is_the_url_wherever_markdown_draws_a_link() {
        for text in [
            format!("[the note]({URL}) after"),
            format!("[the note]( {URL} \"a title\")"),
            format!("[the note](<{URL}>)"),
            format!("<{URL}>"),
            format!("see [the note][n]\n\n[n]: {URL}\n"),
            format!("see [the note][n]\n\n[n]: <{URL}> \"t\"\n"),
            format!("[]({URL})"),
            format!("[`a` **b [c]** ]({URL})"),
            format!("[![x](y.png)]({URL})"),
            format!("[two\nlines]({URL})"),
            format!("| é | [n]({URL}) |\n|---|---|\n"),
            format!("> - [n]({URL})"),
            format!("> [n][r]\n>\n> [r]:\n> {URL}\n"),
            format!("> [n](\n> {URL})"),
            format!("**[n]({URL})**"),
        ] {
            assert_eq!(spelled(&text), [URL], "{text}");
        }
    }

    #[test]
    fn every_link_of_a_text_is_found() {
        assert_eq!(
            spelled(&format!("[a]({URL}), [b](a.md), [c]({URL})")),
            [URL, URL]
        );
    }

    #[test]
    fn a_parenthesis_belongs_to_the_url_it_balances_in() {
        let url = "obsidian://open?vault=notes&file=a(b)";
        assert_eq!(spelled(&format!("([n]({url}))")), [url]);
    }

    #[test]
    fn an_escape_and_an_entity_are_read_as_markdown_reads_them() {
        let text = r"[n](obsidian://open?vault=notes&amp;file=a\_b)";
        let found = in_markdown(text);
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].file, "a_b");
        assert_eq!(
            &text[found[0].span.clone()],
            r"obsidian://open?vault=notes&amp;file=a\_b"
        );
    }

    #[test]
    fn a_url_markdown_does_not_link_is_left() {
        for text in [
            URL.to_string(),
            format!("`{URL}`"),
            format!("`[n]({URL})`"),
            format!("```\n[n]({URL})\n```"),
            format!("![n]({URL})"),
            format!("[n] ({URL})"),
        ] {
            assert_eq!(spelled(&text), [] as [&str; 0], "{text}");
        }
    }
}
