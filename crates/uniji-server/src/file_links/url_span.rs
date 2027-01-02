//! Finding the URLs of one scheme a Markdown text links to, as the bytes the text spells.

use std::ops::Range;

use pulldown_cmark::{Event, LinkType, Options, Parser, Tag, TagEnd};

struct OpenLink<T> {
    named: T,
    start: usize,
    label_end: usize,
}

/// Each `scheme://` URL of `text` that `parse` reads, with its bytes as the text spells it, in no
/// order. Markdown is read as a session mention is read, which finds no mention inside a link,
/// so the two never mark the same bytes.
pub(crate) fn in_markdown<T>(
    text: &str,
    scheme: &str,
    parse: impl Fn(&str) -> Option<T>,
) -> Vec<(Range<usize>, T)> {
    if first_url(text, scheme).is_none() {
        return Vec::new();
    }
    let mut events = Parser::new_ext(text, Options::ENABLE_TABLES | Options::ENABLE_STRIKETHROUGH)
        .into_offset_iter();
    let mut found = Vec::new();
    for (_, definition) in events.reference_definitions().iter() {
        if let Some(named) = parse(&definition.dest)
            && let Some(span) = defined_destination(text, scheme, definition.span.clone())
        {
            found.push((span, named));
        }
    }
    let mut open: Option<OpenLink<T>> = None;
    for (event, span) in &mut events {
        match event {
            Event::Start(Tag::Link {
                link_type,
                dest_url,
                ..
            }) => {
                let Some(named) = parse(&dest_url) else {
                    continue;
                };
                match link_type {
                    LinkType::Autolink => found.push((span.start + 1..span.end - 1, named)),
                    LinkType::Inline => {
                        open = Some(OpenLink {
                            named,
                            start: span.start,
                            label_end: span.start + 1,
                        });
                    }
                    _ => {}
                }
            }
            Event::End(TagEnd::Link) => {
                if let Some(link) = open.take_if(|link| link.start == span.start)
                    && let Some(span) = inline_destination(text, scheme, link.label_end, span.end)
                {
                    found.push((span, link.named));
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

fn first_url(text: &str, scheme: &str) -> Option<usize> {
    text.match_indices("://").find_map(|(at, _)| {
        let start = at.checked_sub(scheme.len())?;
        text.get(start..at)?
            .eq_ignore_ascii_case(scheme)
            .then_some(start)
    })
}

pub(crate) fn inline_destination(
    text: &str,
    scheme: &str,
    label_end: usize,
    link_end: usize,
) -> Option<Range<usize>> {
    let opens = text.get(label_end..link_end)?.find("](")?;
    destination(text, scheme, label_end + opens + 2, link_end)
}

fn defined_destination(text: &str, scheme: &str, definition: Range<usize>) -> Option<Range<usize>> {
    let opens = text.get(definition.clone())?.find("]:")?;
    destination(text, scheme, definition.start + opens + 2, definition.end)
}

/// The URL spelled after `from`: to its `>` when a `<` opens it, else to the first space or the
/// `)` that closes no parenthesis of its own.
fn destination(text: &str, scheme: &str, from: usize, end: usize) -> Option<Range<usize>> {
    let start = from + first_url(text.get(from..end)?, scheme)?;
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
