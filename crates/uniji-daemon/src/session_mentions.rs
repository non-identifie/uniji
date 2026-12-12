//! The other sessions a turn's text names, marked before the turn ends: the protocol's
//! session-links page.

use std::collections::HashMap;
use std::ops::Range;

use pulldown_cmark::{Event, Options, Parser, Tag, TagEnd, TextMergeWithOffset};
use uniji_protocol::entry::{EntryBody, EntryId};
use uniji_protocol::session_mention::SessionMention;

use crate::state::SharedState;
use uniji_server::file_links::wikilink;

pub(crate) struct Named {
    pub(crate) text: String,
    pub(crate) mentions: Vec<SessionMention>,
}

/// The open messages that name another session the daemon lists.
pub(crate) async fn named_in(
    state: &SharedState,
    own: &str,
    open: &[(EntryId, EntryBody)],
) -> Vec<(EntryId, Named)> {
    let spelled: Vec<_> = open
        .iter()
        .filter(|(_, body)| matches!(body, EntryBody::AgentMessage(_)))
        .filter_map(|(id, body)| Some((*id, body.text()?)))
        .map(|(id, text)| (id, candidates(&text), text))
        .filter(|(_, candidates, _)| !candidates.is_empty())
        .collect();
    if spelled.is_empty() {
        return Vec::new();
    }
    let listed: Vec<String> = state.sessions.lock().await.keys().cloned().collect();
    let spellings = Spellings::of(&listed);
    spelled
        .into_iter()
        .filter_map(|(id, candidates, text)| {
            let mentions = spellings.mentions(candidates, own);
            (!mentions.is_empty()).then_some((id, Named { text, mentions }))
        })
        .collect()
}

struct Candidate {
    span: Range<usize>,
    /// Lowercase, without `uniji:` and the `…`.
    spelling: String,
}

/// Source order, offsets in bytes: what Markdown reads as prose, and whole code spans.
fn candidates(text: &str) -> Vec<Candidate> {
    let mut found = Vec::new();
    let mut unread = 0_usize;
    let events = Parser::new_ext(text, Options::ENABLE_TABLES | Options::ENABLE_STRIKETHROUGH)
        .into_offset_iter();
    for (event, span) in TextMergeWithOffset::new(events) {
        match event {
            Event::Start(tag) if holds_no_mention(&tag) => unread += 1,
            Event::End(tag) if ends_no_mention(tag) => unread = unread.saturating_sub(1),
            Event::Text(_) if unread == 0 => scan_prose(text, span, &mut found),
            Event::Code(_) if unread == 0 => found.extend(in_code_span(text, span)),
            _ => {}
        }
    }
    found
}

fn holds_no_mention(tag: &Tag) -> bool {
    matches!(
        tag,
        Tag::CodeBlock(_) | Tag::HtmlBlock | Tag::Link { .. } | Tag::Image { .. }
    )
}

fn ends_no_mention(tag: TagEnd) -> bool {
    matches!(
        tag,
        TagEnd::CodeBlock | TagEnd::HtmlBlock | TagEnd::Link | TagEnd::Image
    )
}

fn scan_prose(text: &str, span: Range<usize>, found: &mut Vec<Candidate>) {
    let prose = &text[..span.end];
    let mut at = span.start;
    while let Some(next) = prose[at..].chars().next() {
        if let Some(wiki) = wikilink::parse(&prose[at..]) {
            at += wiki.len;
        } else if in_token(next) {
            let (candidate, end) = token(prose, at);
            found.extend(candidate);
            at = end;
        } else {
            at += next.len_utf8();
        }
    }
}

fn in_code_span(text: &str, span: Range<usize>) -> Option<Candidate> {
    if text[span.clone()].contains('\n') {
        return None;
    }
    let content = text[span.clone()].trim_matches('`');
    let start = span.start + text[span].find(content)?;
    let inner = content.trim();
    let at = start + content.find(inner)?;
    let (candidate, end) = token(&text[..at + inner.len()], at);
    candidate.filter(|_| end == at + inner.len())
}

/// A URL, a path and an id are each one run of these, so a URL holding an id never spells one.
fn in_token(c: char) -> bool {
    c.is_ascii_alphanumeric()
        || matches!(
            c,
            '_' | '-' | '.' | ':' | '/' | '#' | '@' | '%' | '?' | '=' | '&' | '~' | '+'
        )
}

/// What the run at `at` spells, if it reads as a session id, and where the run ends.
fn token(text: &str, at: usize) -> (Option<Candidate>, usize) {
    let run = &text[at..];
    let run = &run[..run.find(|c| !in_token(c)).unwrap_or(run.len())];
    let spelled = run.trim_end_matches(['.', ':', '?']);
    let lower = spelled.to_lowercase();
    let spelling = lower.strip_prefix("uniji:").unwrap_or(&lower);
    let truncated = text[at + spelled.len()..].strip_prefix('…');
    let cut_mid_word = truncated.is_some_and(|rest| rest.starts_with(char::is_alphanumeric));
    let reads_as_id = spelling.contains(':') || is_short(spelling) || is_uuid(spelling);
    if cut_mid_word || !reads_as_id {
        return (None, at + run.len());
    }
    let ellipsis = truncated.is_some() && is_short(last_part(spelling));
    let end = at + spelled.len() + if ellipsis { '…'.len_utf8() } else { 0 };
    let candidate = Candidate {
        span: at..end,
        spelling: spelling.to_string(),
    };
    (Some(candidate), end)
}

fn last_part(id: &str) -> &str {
    id.rsplit_once(':').map_or(id, |(_, last)| last)
}

fn is_short(text: &str) -> bool {
    text.len() == SHORT && text.bytes().all(|b| b.is_ascii_hexdigit())
}

fn is_uuid(text: &str) -> bool {
    let groups: Vec<&str> = text.split('-').collect();
    groups.iter().map(|group| group.len()).eq([8, 4, 4, 4, 12])
        && groups
            .iter()
            .all(|group| group.bytes().all(|b| b.is_ascii_hexdigit()))
}

const SHORT: usize = 8;

/// Every way the listed sessions can be spelled; `None` for a spelling two of them share.
struct Spellings<'a>(HashMap<String, Option<&'a str>>);

impl<'a> Spellings<'a> {
    fn of(listed: &'a [String]) -> Self {
        let mut spellings = HashMap::new();
        for id in listed {
            let whole = id.to_lowercase();
            let uuid = last_part(&whole);
            let mut forms = vec![whole.clone()];
            if is_uuid(uuid) {
                let qualifier = &whole[..whole.len() - uuid.len()];
                let short = &uuid[..SHORT];
                forms.extend([
                    uuid.to_string(),
                    short.to_string(),
                    format!("{qualifier}{short}"),
                ]);
                forms.sort_unstable();
                forms.dedup();
            }
            for form in forms {
                spellings
                    .entry(form)
                    .and_modify(|held| *held = None)
                    .or_insert(Some(id.as_str()));
            }
        }
        Self(spellings)
    }

    fn mentions(&self, candidates: Vec<Candidate>, own: &str) -> Vec<SessionMention> {
        candidates
            .into_iter()
            .filter_map(|candidate| {
                let session_id = self.0.get(&candidate.spelling).copied().flatten()?;
                (session_id != own).then_some(SessionMention {
                    start: u32::try_from(candidate.span.start).ok()?,
                    end: u32::try_from(candidate.span.end).ok()?,
                    session_id: session_id.to_string(),
                })
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const OWN: &str = "agent:1:d930ef17-3f76-448c-b336-86b78a748fef";
    const DONE: &str = "agent:248:6929db03-c47b-4edf-9952-186432e45a0c";
    const TWIN_A: &str = "agent:2:aaaaaaaa-0000-4000-8000-000000000001";
    const TWIN_B: &str = "agent:2:aaaaaaaa-0000-4000-8000-000000000002";

    fn listed() -> Vec<String> {
        [OWN, DONE, TWIN_A, TWIN_B].map(String::from).to_vec()
    }

    fn found(text: &str) -> Vec<(String, String)> {
        Spellings::of(&listed())
            .mentions(candidates(text), OWN)
            .into_iter()
            .map(|mention| {
                let span = mention.start as usize..mention.end as usize;
                (text[span].to_string(), mention.session_id)
            })
            .collect()
    }

    fn done(span: &str) -> Vec<(String, String)> {
        vec![(span.to_string(), DONE.to_string())]
    }

    #[test]
    fn a_short_id_in_prose() {
        assert_eq!(
            found("session 6929db03: running, (6929db03)"),
            [done("6929db03"), done("6929db03")].concat()
        );
    }

    #[test]
    fn a_short_id_in_a_code_span() {
        assert_eq!(found("see `6929db03` and `` 6929db03 ``"), {
            [done("6929db03"), done("6929db03")].concat()
        });
    }

    #[test]
    fn a_truncated_qualified_id() {
        assert_eq!(
            found("(`agent:248:6929db03…`) and 6929db03…"),
            [done("agent:248:6929db03…"), done("6929db03…")].concat()
        );
    }

    #[test]
    fn a_thread_id() {
        let spelled = format!("uniji:{DONE}");
        assert_eq!(found(&format!("· `{spelled}` ·")), done(&spelled));
    }

    #[test]
    fn a_whole_id_and_a_full_uuid_in_either_case() {
        assert_eq!(found(&format!("at {DONE}, ok")), done(DONE));
        let uuid = "6929DB03-C47B-4EDF-9952-186432E45A0C";
        assert_eq!(found(&format!("at {uuid}.")), done(uuid));
    }

    #[test]
    fn possessive_and_punctuation_end_a_mention() {
        for text in [
            "6929db03’s",
            "6929db03's",
            "6929db03.",
            "6929db03,",
            "**6929db03**",
            "6929db03?",
        ] {
            assert_eq!(found(text), done("6929db03"), "{text}");
        }
    }

    #[test]
    fn multi_byte_text_before_a_mention() {
        assert_eq!(found("• ➰ déjà — 6929db03"), done("6929db03"));
    }

    #[test]
    fn a_table_cell_and_a_quote_hold_mentions() {
        assert_eq!(found("| a | 6929db03 |"), done("6929db03"));
        assert_eq!(found("> 6929db03"), done("6929db03"));
    }

    #[test]
    fn its_own_an_unknown_and_an_ambiguous_id_are_left() {
        for text in ["d930ef17", "0badcafe", "aaaaaaaa", "agent:2:aaaaaaaa…"] {
            assert_eq!(found(text), [], "{text}");
        }
        assert_eq!(found(TWIN_B).len(), 1);
    }

    #[test]
    fn a_longer_token_is_left() {
        for text in [
            "6929db03a",
            "06929db03",
            "6929db03-c47b",
            "x-6929db03",
            "6929db03_x",
            "#6929db03",
            "v1.6929db03",
            "6929db03.output",
            "other:9:6929db03",
        ] {
            assert_eq!(found(text), [], "{text}");
        }
    }

    #[test]
    fn a_fence_holds_no_mention() {
        assert_eq!(
            found("```\n6929db03\n```\n6929db03"),
            done("6929db03"),
            "only the line after the fence"
        );
    }

    #[test]
    fn a_url_and_a_path_hold_no_mention() {
        for text in [
            "https://x.dev/6929db03",
            "https://x.dev/?s=6929db03",
            "uniji://session/6929db03",
            "/tmp/6929db03/tasks",
            "~/a/6929db03",
            "<https://x.dev/6929db03>",
            "`/tmp/6929db03`",
        ] {
            assert_eq!(found(text), [], "{text}");
        }
    }

    #[test]
    fn a_markdown_link_and_a_wikilink_hold_no_mention() {
        for text in [
            "[6929db03](https://x.dev)",
            "[see 6929db03](a.md) ",
            "[x](6929db03)",
            "![6929db03](a.png)",
            "[[6929db03]]",
            "[[a|6929db03]]",
        ] {
            assert_eq!(found(text), [], "{text}");
        }
        assert_eq!(found("[x](a.md) 6929db03"), done("6929db03"));
    }

    #[test]
    fn a_links_label_holding_brackets_holds_no_mention() {
        for text in [
            "[fix [WIP] 6929db03](https://x.dev/pr/1)",
            "[session 6929db03][ref]\n\n[ref]: https://x.dev",
            "[![6929db03](a.png)](https://x.dev)",
        ] {
            assert_eq!(found(text), [], "{text}");
        }
        assert_eq!(found("a [6929db03] note"), done("6929db03"));
    }

    #[test]
    fn code_and_html_markdown_reads_hold_no_mention() {
        for text in [
            "`foo\nbar 6929db03 baz`",
            "`\n6929db03\n`",
            "`6929db03\n`",
            "so:\n\n    6929db03\n",
            "<span title=\"6929db03\">x</span>",
            "<div>\n6929db03\n</div>",
        ] {
            assert_eq!(found(text), [], "{text}");
        }
        assert_eq!(
            found("- a\n    - 6929db03\n"),
            done("6929db03"),
            "a nested item is no code"
        );
    }

    #[test]
    fn an_ellipsis_ends_a_mention_unless_a_letter_or_digit_follows() {
        for text in ["6929db03…: running", "6929db03….", "6929db03…/x"] {
            assert_eq!(found(text), done("6929db03…"), "{text}");
        }
        for text in ["6929db03…a", "6929db03…é", "6929db03…5"] {
            assert_eq!(found(text), [], "{text}");
        }
    }

    #[test]
    fn the_thread_prefix_is_read_in_either_case() {
        assert_eq!(found("UNIJI:6929db03"), done("UNIJI:6929db03"));
    }

    #[test]
    fn emphasis_and_escapes_hold_mentions() {
        assert_eq!(found("_6929db03_ and ~~6929db03~~"), {
            [done("6929db03"), done("6929db03")].concat()
        });
        assert_eq!(found("a \\* 6929db03"), done("6929db03"));
    }

    #[test]
    fn a_code_span_holding_more_than_an_id_is_left() {
        assert_eq!(found("`git show 6929db03`"), []);
        assert_eq!(found("an unclosed ` before 6929db03"), done("6929db03"));
    }
}
