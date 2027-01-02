//! The references a message carries to other systems, as the page draws them:
//! each by its label in place of the address it stands for.

use std::ops::Range;

use ratatui::style::Modifier;
use uniji_protocol::external_link::ExternalLink;

use crate::text::{Ink, Run, one_line, printable};

/// A span of a message's text that leads to another system.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Reference {
    /// Bytes of the message's [`printable`] text.
    pub(crate) span: Range<usize>,
    pub(crate) label: String,
    /// Its web address, in ASCII a terminal acts on none of.
    pub(crate) target: String,
}

/// The references `links` marks in `text`, in its order. One whose span is no
/// run of the text or shares a byte with one before it is left out, as is one
/// with no label or no web address.
pub(crate) fn read(text: &str, links: &[ExternalLink]) -> Vec<Reference> {
    let mut links: Vec<&ExternalLink> = links.iter().collect();
    links.sort_by_key(|link| link.start);
    let whole = printable(text);
    let (mut at, mut shown) = (0, 0);
    let mut read = Vec::new();
    for link in links {
        let (Ok(start), Ok(end)) = (usize::try_from(link.start), usize::try_from(link.end)) else {
            continue;
        };
        let label = one_line(&link.label);
        let (Some(before), Some(written), Some(target)) =
            (text.get(at..start), text.get(start..end), target(&link.url))
        else {
            continue;
        };
        let (before, written) = (printable(before), printable(written));
        let from = shown + before.len();
        let span = from..from + written.len();
        // An escape open at either end takes letters of its own from the whole.
        let parted = whole.get(shown..from) != Some(before.as_str())
            || whole.get(span.clone()) != Some(written.as_str());
        if parted || written.is_empty() || label.trim().is_empty() {
            continue;
        }
        (at, shown) = (end, span.end);
        read.push(Reference {
            span,
            label,
            target,
        });
    }
    read
}

/// `url` with every byte a URI does not carry bare written as `%XX`, when it is
/// a web address.
pub(crate) fn target(url: &str) -> Option<String> {
    use std::fmt::Write as _;
    let (scheme, _) = url.split_once("://")?;
    if !["http", "https"]
        .iter()
        .any(|web| scheme.eq_ignore_ascii_case(web))
    {
        return None;
    }
    let mut target = String::with_capacity(url.len());
    for byte in url.bytes() {
        if byte.is_ascii_graphic() {
            target.push(char::from(byte));
        } else {
            let _ = write!(target, "%{byte:02X}");
        }
    }
    Some(target)
}

/// A reference's label, the `at`th of its message's.
pub(crate) fn label(reference: &Reference, at: usize, ink: Ink) -> Run {
    let ink = ink.with(Modifier::UNDERLINED).leading_to(at);
    Run::new(reference.label.clone(), ink)
}

/// `text` as written, each reference by its label, and its address after it
/// where `hyperlinks` are not drawn. A Markdown link stays as it was typed.
pub(crate) fn verbatim(
    text: &str,
    ink: Ink,
    references: &[Reference],
    hyperlinks: bool,
) -> Vec<Run> {
    let mut runs = Vec::new();
    let mut at = 0;
    for (index, reference) in references.iter().enumerate() {
        let Some(before) = text.get(at..reference.span.start) else {
            continue;
        };
        if before.ends_with("](") || before.ends_with("](<") {
            continue;
        }
        runs.push(Run::new(before, ink));
        runs.push(label(reference, index, ink));
        if !hyperlinks {
            runs.push(Run::new(format!(" ({})", reference.target), ink));
        }
        at = reference.span.end;
    }
    runs.push(Run::new(text.get(at..).unwrap_or_default(), ink));
    runs
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) const RUN: &str = "https://github.com/acme/garden/actions/runs/42";

    /// `written` in `text`, labelled `label`, leading to `url`.
    fn link(text: &str, written: &str, label: &str, url: &str) -> ExternalLink {
        let start = text.find(written).expect("the text holds it");
        ExternalLink {
            start: u32::try_from(start).expect("short"),
            end: u32::try_from(start + written.len()).expect("short"),
            url: url.to_string(),
            label: label.to_string(),
            glyph: "github".to_string(),
            rule: "github-run".to_string(),
        }
    }

    /// The references of `text` to each of `named`, an address and its label.
    pub(crate) fn naming(text: &str, named: &[(&str, &str)]) -> Vec<Reference> {
        let links: Vec<ExternalLink> = named
            .iter()
            .map(|(url, label)| link(text, url, label, url))
            .collect();
        read(text, &links)
    }

    #[test]
    fn a_span_is_found_in_the_text_as_it_is_drawn() {
        let text = format!("\u{1b}[31mred\u{1b}[0m:\té {RUN}, then ABC-7");
        let links = [
            link(&text, "ABC-7", "ABC-7", "https://tracker.example/ABC-7"),
            link(&text, RUN, "garden · run", RUN),
        ];
        let drawn = printable(&text);
        let spans: Vec<&str> = read(&text, &links)
            .into_iter()
            .map(|reference| &drawn[reference.span])
            .collect();
        assert_eq!(spans, [RUN, "ABC-7"]);
    }

    #[test]
    fn a_reference_that_cannot_be_drawn_is_left_out_alone() {
        let text = format!("é {RUN} end");
        let whole = link(&text, RUN, "garden · run", RUN);
        let moved = |start, end| ExternalLink {
            start,
            end,
            ..whole.clone()
        };
        let labelled = |label: &str| ExternalLink {
            label: label.to_string(),
            ..whole.clone()
        };
        let leading = |url: &str| ExternalLink {
            url: url.to_string(),
            ..whole.clone()
        };
        let links = [
            moved(3, 3),
            moved(5, 4),
            moved(1, 9),
            moved(3, 900),
            labelled(" "),
            leading("file:///etc/passwd"),
            leading("javascript:alert(1)"),
            whole.clone(),
            moved(8, 12),
        ];
        let read = read(&text, &links);
        assert_eq!(read.len(), 1, "{read:?}");
        assert_eq!(read[0].label, "garden · run");
    }

    #[test]
    fn nothing_in_a_reference_can_end_the_sequence_it_travels_in() {
        let text = "see ABC-7";
        let url = "https://a.b/\u{1b}\\é\u{7} x";
        let links = [link(text, "ABC-7", "A\u{1b}[2JB\u{7}\nC", url)];
        let read = read(text, &links);
        assert_eq!(read[0].target, "https://a.b/%1B\\%C3%A9%07%20x");
        assert_eq!(read[0].label, "AB C");
    }

    #[test]
    fn a_span_an_open_escape_reaches_is_left_out() {
        for text in [
            format!("\u{1b}]8;;{RUN}\u{1b}\\run\u{1b}]8;;\u{1b}\\ is red, then ABC-7"),
            format!("\u{1b}{RUN}…done, then ABC-7"),
        ] {
            let links = [
                link(&text, RUN, "garden · run", RUN),
                link(&text, "ABC-7", "ABC-7", "https://tracker.example/7"),
            ];
            let drawn = printable(&text);
            let spans: Vec<&str> = read(&text, &links)
                .into_iter()
                .map(|reference| &drawn[reference.span])
                .collect();
            assert_eq!(spans, ["ABC-7"], "{drawn}");
        }
    }

    #[test]
    fn a_prompt_keeps_a_markdown_link_as_it_was_typed() {
        let text = format!("[the run]({RUN}) and ABC-7.");
        let links = [
            link(&text, RUN, "garden · run", RUN),
            link(&text, "ABC-7", "ABC-7", "https://tracker.example/7"),
        ];
        let said = |hyperlinks| -> String {
            verbatim(&text, Ink::PROSE, &read(&text, &links), hyperlinks)
                .iter()
                .map(|run| run.text.as_str())
                .collect()
        };
        assert_eq!(said(true), text);
        assert_eq!(
            said(false),
            format!("[the run]({RUN}) and ABC-7 (https://tracker.example/7).")
        );
    }
}
