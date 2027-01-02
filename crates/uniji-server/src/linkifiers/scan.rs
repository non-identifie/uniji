//! Where a message's text may refer to another system: its web addresses, and its prose.

use std::ops::Range;

use pulldown_cmark::{Event, LinkType, Options, Parser, Tag, TagEnd, TextMergeWithOffset};

use crate::file_links::url_span::inline_destination;

const TRAILING_PUNCTUATION: &[char] = &['.', ',', ';', ':', '!', '?', '\'', '*', '_', '~'];

pub(super) struct Address {
    pub(super) span: Range<usize>,
    /// The address as Markdown reads it; `None` when the text escapes part of it, so that its
    /// bytes spell another one.
    pub(super) url: Option<String>,
}

#[derive(Default)]
pub(super) struct Scanned {
    pub(super) addresses: Vec<Address>,
    /// The runs of text outside code, HTML, links and images, the addresses in them included.
    pub(super) prose: Vec<Range<usize>>,
}

struct OpenLink {
    url: String,
    start: usize,
    label_end: usize,
}

/// Reads the first `within` bytes of `text`. An address that runs past them is left out.
pub(super) fn scan(text: &str, within: usize) -> Scanned {
    let mut scanned = Scanned::default();
    let mut unread = 0_usize;
    let mut open: Option<OpenLink> = None;
    let mut unended: Option<(usize, usize)> = None;
    let mut read_to = 0;
    let events = Parser::new_ext(text, Options::ENABLE_TABLES | Options::ENABLE_STRIKETHROUGH)
        .into_offset_iter();
    for (event, span) in TextMergeWithOffset::new(events) {
        if span.start >= within {
            break;
        }
        if let Some(link) = &mut open
            && span.start > link.start
        {
            link.label_end = link.label_end.max(span.end);
        }
        // `__init__.py` in an address opens an emphasis there, which is part of its spelling.
        if let Some((start, end)) = unended.take()
            && end == span.start
            && matches!(event, Event::Start(Tag::Emphasis | Tag::Strong))
        {
            scanned.addresses.pop();
            let (address, end) = address_at(text, start);
            scanned.addresses.push(address);
            read_to = end;
        }
        match event {
            Event::Start(tag) if is_not_prose(&tag) => {
                if let Tag::Link {
                    link_type,
                    dest_url,
                    ..
                } = tag
                    && unread == 0
                    && span.start >= read_to
                    && is_web(&dest_url)
                {
                    match link_type {
                        LinkType::Autolink => scanned.addresses.push(Address {
                            span: span.start + 1..span.end - 1,
                            url: Some(dest_url.to_string()),
                        }),
                        LinkType::Inline => {
                            open = Some(OpenLink {
                                url: dest_url.to_string(),
                                start: span.start,
                                label_end: span.start + 1,
                            });
                        }
                        _ => {}
                    }
                }
                unread += 1;
            }
            Event::End(tag) if ends_not_prose(tag) => {
                unread = unread.saturating_sub(1);
                if let Some(link) = open.take_if(|link| link.start == span.start)
                    && let Some((scheme, _)) = link.url.split_once("://")
                    && let Some(span) = inline_destination(text, scheme, link.label_end, span.end)
                {
                    scanned.addresses.push(Address {
                        span,
                        url: Some(link.url),
                    });
                }
            }
            Event::Text(_) if unread == 0 => {
                let unread_run = span.start.max(read_to).min(span.end)..span.end;
                unended = bare_addresses(text, unread_run, &mut scanned.addresses)
                    .map(|start| (start, span.end));
                scanned.prose.push(span);
            }
            _ => {}
        }
    }
    scanned
        .addresses
        .retain(|address| address.span.end <= within);
    scanned
}

fn is_not_prose(tag: &Tag) -> bool {
    matches!(
        tag,
        Tag::CodeBlock(_) | Tag::HtmlBlock | Tag::Link { .. } | Tag::Image { .. }
    )
}

fn ends_not_prose(tag: TagEnd) -> bool {
    matches!(
        tag,
        TagEnd::CodeBlock | TagEnd::HtmlBlock | TagEnd::Link | TagEnd::Image
    )
}

pub(super) fn is_web(url: &str) -> bool {
    url.split_once("://")
        .is_some_and(|(scheme, _)| is_scheme(scheme))
}

/// Adds the addresses of `run`, and answers where the last one starts when it reaches the run's
/// end, so that what follows may still be part of it.
fn bare_addresses(text: &str, run: Range<usize>, found: &mut Vec<Address>) -> Option<usize> {
    let prose = &text[..run.end];
    let mut at = run.start;
    let mut reaches_end = None;
    while let Some(start) = next_scheme(prose, at) {
        let (address, end) = address_at(prose, start);
        found.push(address);
        reaches_end = (end == run.end).then_some(start);
        at = end;
    }
    reaches_end
}

/// The address `text` spells from `start`, and where its spelling ends, punctuation included.
fn address_at(text: &str, start: usize) -> (Address, usize) {
    let spelled = &text[start..];
    let spelled = &spelled[..spelled.find(ends_address).unwrap_or(spelled.len())];
    let end = start + spelled.len();
    let escaped = text[end..].starts_with('\\')
        || spelled
            .split_once('&')
            .is_some_and(|(_, after)| after.contains(';'));
    let url = without_trailing_punctuation(spelled);
    let address = Address {
        span: start..start + url.len(),
        url: (!escaped).then(|| url.to_string()),
    };
    (address, end)
}

fn next_scheme(prose: &str, from: usize) -> Option<usize> {
    prose[from..].match_indices("://").find_map(|(colon, _)| {
        let before = &prose[from..from + colon];
        let start = before
            .trim_end_matches(|c: char| c.is_ascii_alphanumeric())
            .len();
        is_scheme(&before[start..]).then_some(from + start)
    })
}

fn is_scheme(scheme: &str) -> bool {
    scheme.eq_ignore_ascii_case("https") || scheme.eq_ignore_ascii_case("http")
}

fn ends_address(c: char) -> bool {
    c.is_whitespace()
        || c.is_control()
        || matches!(
            c,
            '<' | '>'
                | '"'
                | '`'
                | '{'
                | '}'
                | '|'
                | '\\'
                | '^'
                | '…'
                | '“'
                | '”'
                | '‘'
                | '’'
                | '«'
                | '»'
                | '、'
                | '。'
                | '，'
                | '）'
                | '】'
                | '」'
        )
}

/// As GitHub reads a bare address: a closing bracket stays when the address opened it.
fn without_trailing_punctuation(spelled: &str) -> &str {
    let unopened = |open: char, close: char| {
        let count = |of: char| spelled.matches(of).count();
        count(close).saturating_sub(count(open))
    };
    let (mut round, mut square) = (unopened('(', ')'), unopened('[', ']'));
    let mut url = spelled;
    while let Some(last) = url.chars().next_back() {
        let closes = match last {
            ')' => &mut round,
            ']' => &mut square,
            _ if TRAILING_PUNCTUATION.contains(&last) => {
                url = &url[..url.len() - last.len_utf8()];
                continue;
            }
            _ => break,
        };
        if *closes == 0 {
            break;
        }
        *closes -= 1;
        url = &url[..url.len() - 1];
    }
    url
}

#[cfg(test)]
mod tests {
    use super::*;

    fn addresses(text: &str) -> Vec<(&str, Option<String>)> {
        scan(text, text.len())
            .addresses
            .into_iter()
            .map(|address| (&text[address.span], address.url))
            .collect()
    }

    fn spans(text: &str) -> Vec<&str> {
        addresses(text).into_iter().map(|(span, _)| span).collect()
    }

    #[test]
    fn a_bare_address_ends_before_the_sentences_punctuation() {
        for text in [
            "see https://a.b/c.",
            "(https://a.b/c)",
            "**https://a.b/c**, then",
            "« https://a.b/c »",
            "« https://a.b/c», puis",
            "[https://a.b/c]",
            "| x |\n|---|\n| https://a.b/c |",
            "> https://a.b/c\n> next",
        ] {
            assert_eq!(spans(text), ["https://a.b/c"], "{text}");
        }
        assert_eq!(spans("https://a.b/c_(d) e"), ["https://a.b/c_(d)"]);
        assert_eq!(spans("HTTP://a.b/é/x_y"), ["HTTP://a.b/é/x_y"]);
        assert_eq!(
            spans("é https://a.b https://c.d"),
            ["https://a.b", "https://c.d"]
        );
        assert_eq!(spans("xhttps://a.b ftp://a.b ://"), [] as [&str; 0]);
    }

    #[test]
    fn an_address_goes_on_through_the_emphasis_its_underscores_open() {
        for url in [
            "https://a.b/pkg/__init__.py",
            "https://a.b/src/a-__tests__.ts",
            "https://a.b/__x__/__y__/z",
            "https://a.b/_x_/z",
        ] {
            assert_eq!(spans(url), [url]);
            assert_eq!(
                spans(&format!("see {url}, then https://c.d")),
                [url, "https://c.d"]
            );
            assert_eq!(spans(&format!("**{url}**")), [url]);
        }
        assert_eq!(spans("**https://a.b/c**—_then_"), ["https://a.b/c"]);
        assert_eq!(spans("https://a.b/c _then_"), ["https://a.b/c"]);
    }

    #[test]
    fn a_markdown_link_is_read_at_its_destination() {
        assert_eq!(spans("[c](https://a.b/c)"), ["https://a.b/c"]);
        assert_eq!(spans("[c](<https://a.b/c> \"t\")"), ["https://a.b/c"]);
        assert_eq!(spans("<https://a.b/c>"), ["https://a.b/c"]);
        assert_eq!(
            spans("[https://a.b/c](https://a.b/d)"),
            ["https://a.b/d"],
            "nothing in a label is read"
        );
    }

    #[test]
    fn a_reference_link_an_image_code_and_html_hold_no_address() {
        for text in [
            "[c][r]\n\n[r]: https://a.b/c",
            "![c](https://a.b/c)",
            "`https://a.b/c`",
            "```\nhttps://a.b/c\n```",
            "    https://a.b/c",
            "<div>\nhttps://a.b/c\n</div>",
        ] {
            assert!(spans(text).is_empty(), "{text}");
        }
    }

    #[test]
    fn an_address_markdown_spells_another_way_names_none_unless_it_is_a_link() {
        assert_eq!(addresses("https://a.b/c\\_d")[0].1, None);
        assert_eq!(addresses("https://a.b/?c=1&amp;d")[0].1, None);
        assert_eq!(
            addresses("[c](https://a.b/?c=1&amp;d)")[0].1.as_deref(),
            Some("https://a.b/?c=1&d")
        );
    }

    #[test]
    fn an_address_past_the_bytes_read_is_left_out() {
        let text = "https://a.b/c https://a.b/d";
        assert_eq!(scan(text, text.len()).addresses.len(), 2);
        assert_eq!(scan(text, text.len() - 1).addresses.len(), 1);
    }
}
