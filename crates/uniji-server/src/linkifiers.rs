//! The references a message's text holds to other systems, such as an issue or a CI run, and
//! how each is drawn: rules held as data, tried in order.
//!
//! The protocol specification's *External links* page states the rules.

mod scan;
mod template;

use std::borrow::Cow;
use std::ops::Range;
use std::sync::LazyLock;

use percent_encoding::percent_decode_str;
use regex::{Captures, Regex, RegexBuilder};
use serde::Deserialize;
use uniji_protocol::external_link::ExternalLink;

use crate::percent;
use scan::{Address, scan};
use template::Template;

/// How many bytes of a message are read for external links. The rest stays unmarked.
pub const MAX_READ_BYTES: usize = 64 * 1024;

/// How many external links one message carries, the first in its text.
pub const MAX_LINKS: usize = 256;

/// How large a pattern may compile, in bytes: a short one with counts can take megabytes.
const PATTERN_SIZE_LIMIT: usize = 1024 * 1024;

const BUILT_IN_TOML: &str = include_str!("linkifiers.toml");

/// Why a rule was refused.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum LinkifierError {
    /// It has neither `url` nor `key`.
    #[error("a rule needs a `url` or a `key` pattern")]
    NoPattern,
    /// Its `key` names no address to lead to.
    #[error("a rule with a `key` needs an `href`")]
    NoHref,
    /// Its `href` has no `key` to serve, and a rule on an address never changes where it leads.
    #[error("its `href` leads from a `key` alone, and it has none")]
    HrefAlone,
    /// Its `href` leads elsewhere than the web.
    #[error("`href` must start with http:// or https://: {0}")]
    Href(String),
    /// A pattern the `regex` crate does not read.
    #[error("`{member}` is no pattern: {}", in_a_line(.why))]
    Pattern {
        /// `url` or `key`.
        member: &'static str,
        /// What the crate says of it.
        why: regex::Error,
    },
    /// A template that is not text with `{name}` holes.
    #[error("not a template of `{{name}}` holes: {0}")]
    Template(String),
    /// A template's hole that a pattern has no group to fill.
    #[error("no group named `{0}` in the pattern")]
    Group(String),
}

/// The `regex` crate draws a pattern and points in it, over lines that end on the reason.
fn in_a_line(why: &regex::Error) -> String {
    let why = why.to_string();
    let reason = why.lines().last().unwrap_or_default();
    reason.strip_prefix("error: ").unwrap_or(reason).to_string()
}

/// One rule: what it recognises, and what a match is drawn as.
#[derive(Debug, Clone, Deserialize)]
#[serde(try_from = "Spelled")]
pub struct Linkifier {
    spelled: Spelled,
    url: Option<Regex>,
    key: Option<Key>,
    label: Template,
}

#[derive(Debug, Clone)]
struct Key {
    pattern: Regex,
    href: Template,
}

impl PartialEq for Linkifier {
    fn eq(&self, other: &Self) -> bool {
        self.spelled == other.spelled
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
struct Spelled {
    name: String,
    glyph: String,
    url: Option<String>,
    key: Option<String>,
    href: Option<String>,
    label: String,
}

impl TryFrom<Spelled> for Linkifier {
    type Error = LinkifierError;

    fn try_from(spelled: Spelled) -> Result<Self, LinkifierError> {
        if spelled.url.is_none() && spelled.key.is_none() {
            return Err(LinkifierError::NoPattern);
        }
        if spelled.key.is_none() && spelled.href.is_some() {
            return Err(LinkifierError::HrefAlone);
        }
        let label = Template::parse(&spelled.label)?;
        let url = spelled.url.as_deref().map(whole_address).transpose()?;
        let key = spelled
            .key
            .as_deref()
            .map(|pattern| {
                let href = spelled.href.as_deref().ok_or(LinkifierError::NoHref)?;
                if !scan::is_web(href) {
                    return Err(LinkifierError::Href(href.to_string()));
                }
                let key = Key {
                    pattern: compiled("key", pattern)?,
                    href: Template::parse(href)?,
                };
                fills(&key.href, &key.pattern)?;
                Ok(key)
            })
            .transpose()?;
        for pattern in url.iter().chain(key.as_ref().map(|key| &key.pattern)) {
            fills(&label, pattern)?;
        }
        Ok(Self {
            spelled,
            url,
            key,
            label,
        })
    }
}

/// `pattern` compiles by itself first, since `a)|(b` would only once it is wrapped.
fn whole_address(pattern: &str) -> Result<Regex, LinkifierError> {
    compiled("url", pattern)?;
    compiled("url", &format!("^(?:{pattern})$"))
}

fn compiled(member: &'static str, pattern: &str) -> Result<Regex, LinkifierError> {
    RegexBuilder::new(pattern)
        .size_limit(PATTERN_SIZE_LIMIT)
        .build()
        .map_err(|why| LinkifierError::Pattern { member, why })
}

fn fills(template: &Template, pattern: &Regex) -> Result<(), LinkifierError> {
    match template
        .holes()
        .find(|hole| !pattern.capture_names().flatten().any(|name| name == *hole))
    {
        Some(hole) => Err(LinkifierError::Group(hole.to_string())),
        None => Ok(()),
    }
}

impl Linkifier {
    fn matched<'a>(&self, url: &'a str) -> Option<Captures<'a>> {
        self.url.as_ref()?.captures(url)
    }

    fn address(&self, span: &Range<usize>, url: &str, matched: &Captures) -> Option<ExternalLink> {
        let label = self
            .label
            .fill(|name| decoded(group(matched, name)).into_owned());
        self.link(span, url.to_string(), label)
    }

    fn link(&self, span: &Range<usize>, url: String, label: String) -> Option<ExternalLink> {
        if span.is_empty() || label.trim().is_empty() {
            return None;
        }
        if url.contains(is_hidden) || label.contains(is_hidden) {
            return None;
        }
        Some(ExternalLink {
            start: u32::try_from(span.start).ok()?,
            end: u32::try_from(span.end).ok()?,
            url,
            label,
            glyph: self.spelled.glyph.clone(),
            rule: self.spelled.name.clone(),
        })
    }
}

fn group<'a>(matched: &Captures<'a>, name: &str) -> &'a str {
    matched.name(name).map_or("", |group| group.as_str())
}

/// A control or a change of direction, which a terminal printing a link would obey.
fn is_hidden(c: char) -> bool {
    c.is_control() || matches!(c, '\u{202A}'..='\u{202E}' | '\u{2066}'..='\u{2069}')
}

/// `text` percent-decoded, or as spelled when that would put an [`is_hidden`] character in it.
fn decoded(text: &str) -> Cow<'_, str> {
    match percent_decode_str(text).decode_utf8() {
        Ok(read) if !read.contains(is_hidden) => read,
        _ => Cow::Borrowed(text),
    }
}

/// Rules in the order they are tried: the first that matches a span has it.
#[derive(Debug, Clone, Default)]
pub struct Linkifiers(Vec<Linkifier>);

impl FromIterator<Linkifier> for Linkifiers {
    fn from_iter<I: IntoIterator<Item = Linkifier>>(rules: I) -> Self {
        Self(rules.into_iter().collect())
    }
}

/// A web address a message's text spells.
pub(crate) struct Named {
    pub(crate) start: usize,
    pub(crate) url: String,
    /// How to draw it, when a rule knows it.
    pub(crate) link: Option<ExternalLink>,
}

#[derive(Deserialize)]
struct Table {
    linkifier: Vec<Linkifier>,
}

static BUILT_IN: LazyLock<Linkifiers> =
    LazyLock::new(|| match toml::from_str::<Table>(BUILT_IN_TOML) {
        Ok(table) => table.linkifier.into_iter().collect(),
        Err(error) => {
            tracing::error!(%error, "no built-in linkifier: linkifiers.toml does not read");
            Linkifiers::default()
        }
    });

impl Linkifiers {
    /// The rules every server has.
    #[must_use]
    pub fn built_in() -> &'static Self {
        &BUILT_IN
    }

    /// These rules, then `rules`, which have only what these leave unmatched.
    #[must_use]
    pub fn followed_by(&self, rules: impl IntoIterator<Item = Linkifier>) -> Self {
        self.0.iter().cloned().chain(rules).collect()
    }

    /// The external links of `text`, a message's text blocks joined, in its order. Text in
    /// `claimed`, which a file link or a session mention already marks, is matched by no rule.
    #[must_use]
    pub fn links(&self, text: &str, claimed: &[Range<usize>]) -> Vec<ExternalLink> {
        let reads_keys = self.0.iter().any(|rule| rule.key.is_some());
        if !reads_keys && !text.contains("://") {
            return Vec::new();
        }
        let within = bytes_read(text);
        let scanned = scan(text, within);
        let mut found: Vec<ExternalLink> = scanned
            .addresses
            .iter()
            .filter(|address| overlapped(claimed, &address.span).is_none())
            .filter_map(|address| self.address(address))
            .take(MAX_LINKS)
            .collect();
        if reads_keys {
            let mut taken = claimed.to_vec();
            taken.extend(scanned.addresses.into_iter().map(|address| address.span));
            for rule in &self.0 {
                let links = rule.keys(text, &scanned.prose, within, &mut taken);
                found.extend(links);
            }
            found.sort_by_key(|link| link.start);
            found.truncate(MAX_LINKS);
        }
        found
    }

    /// Every web address of `text` outside `claimed`, a rule's or not, read as [`Self::links`]
    /// reads them.
    pub(crate) fn addresses(&self, text: &str, claimed: &[Range<usize>]) -> Vec<Named> {
        if !text.contains("://") {
            return Vec::new();
        }
        scan(text, bytes_read(text))
            .addresses
            .into_iter()
            .filter(|address| overlapped(claimed, &address.span).is_none())
            .filter_map(|address| {
                let link = self.address(&address);
                let url = address.url.filter(|url| !url.contains(is_hidden))?;
                Some(Named {
                    start: address.span.start,
                    url,
                    link,
                })
            })
            .take(MAX_LINKS)
            .collect()
    }

    fn address(&self, address: &Address) -> Option<ExternalLink> {
        let url = address.url.as_deref()?;
        let (rule, matched) = self
            .0
            .iter()
            .find_map(|rule| Some((rule, rule.matched(url)?)))?;
        rule.address(&address.span, url, &matched)
    }
}

impl Linkifier {
    /// The first [`MAX_LINKS`] keys of `runs`: any past them would come after them in the text.
    fn keys(
        &self,
        text: &str,
        runs: &[Range<usize>],
        within: usize,
        taken: &mut Vec<Range<usize>>,
    ) -> Vec<ExternalLink> {
        let mut found = Vec::new();
        let Some(key) = &self.key else {
            return found;
        };
        for run in runs {
            let prose = &text[..run.end.min(within)];
            let mut at = run.start;
            while at < prose.len()
                && found.len() < MAX_LINKS
                && let Some(matched) = key.pattern.captures_at(prose, at)
            {
                let span = matched.get_match().range();
                if let Some(end) = overlapped(taken, &span) {
                    at = end;
                    continue;
                }
                if span.is_empty() {
                    at = span.end + prose[span.end..].chars().next().map_or(1, char::len_utf8);
                    continue;
                }
                at = span.end;
                let may_go_on = span.end == prose.len() && prose.len() < run.end;
                if may_go_on {
                    break;
                }
                let href = key.href.fill(|name| percent::encode(group(&matched, name)));
                let label = self.label.fill(|name| group(&matched, name).to_string());
                found.extend(self.link(&span, href, label));
                taken.push(span);
            }
        }
        found
    }
}

/// [`MAX_READ_BYTES`] of `text`, or fewer so as not to split a character.
fn bytes_read(text: &str) -> usize {
    (0..=MAX_READ_BYTES.min(text.len()))
        .rev()
        .find(|at| text.is_char_boundary(*at))
        .unwrap_or(0)
}

/// Where the furthest range of `taken` that shares a byte with `span` ends.
fn overlapped(taken: &[Range<usize>], span: &Range<usize>) -> Option<usize> {
    taken
        .iter()
        .filter(|range| range.start < span.end && span.start < range.end)
        .map(|range| range.end)
        .max()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rules(toml: &str) -> Linkifiers {
        toml::from_str::<Table>(toml)
            .expect("parses")
            .linkifier
            .into_iter()
            .collect()
    }

    fn refusal(rule: &str) -> String {
        toml::from_str::<Linkifier>(rule)
            .expect_err("refused")
            .to_string()
    }

    fn jira() -> Linkifiers {
        rules(
            r#"
            [[linkifier]]
            name = "jira"
            glyph = "jira"
            url = '^https://acme\.atlassian\.net/browse/(?P<key>[A-Z][A-Z0-9]+-\d+)$'
            key = '\b(?P<key>(?:ABC|OPS)-\d+)\b'
            href = "https://acme.atlassian.net/browse/{key}"
            label = "{key}"

            [[linkifier]]
            name = "any"
            glyph = "any"
            key = '(?P<key>[A-Z]+-\d+)'
            href = "https://any.example/{key}"
            label = "any {key}"
            "#,
        )
    }

    fn drawn<'a>(text: &'a str, links: &'a [ExternalLink]) -> Vec<(&'a str, &'a str)> {
        links
            .iter()
            .map(|link| {
                let span = &text[link.start as usize..link.end as usize];
                (span, link.label.as_str())
            })
            .collect()
    }

    fn github(address: &str) -> Option<(String, String)> {
        let text = format!("see {address} now");
        let links = Linkifiers::built_in().links(&text, &[]);
        let link = links.first()?;
        assert_eq!(links.len(), 1);
        assert_eq!(link.url, address);
        assert_eq!(link.glyph, "github");
        assert_eq!(drawn(&text, &links)[0].0, address);
        Some((link.rule.clone(), link.label.clone()))
    }

    #[test]
    fn each_built_in_rule_labels_its_address() {
        for (path, rule, label) in [
            ("issues/12", "github-item", "app#12"),
            ("issues/12#issuecomment-3", "github-item", "app#12"),
            ("pull/7", "github-item", "app#7"),
            ("actions/runs/42", "github-run", "app · run"),
            (
                "commit/0a1b2c3d4e5f60718293a4b5c6d7e8f901234567",
                "github-commit",
                "0a1b2c3",
            ),
            ("blob/main/src/main.rs", "github-file", "app:main.rs"),
            ("blob/main/README.md#L3", "github-file", "app:README.md"),
            (
                "blob/main/pkg/__init__.py",
                "github-file",
                "app:__init__.py",
            ),
            ("blob/feature/work/a%20b.ts", "github-file", "app:a b.ts"),
            ("compare/main...feat/x", "github-compare", "main…feat/x"),
            ("compare/v1.0...v1.1", "github-compare", "v1.0…v1.1"),
            ("releases/tag/v1.2.0", "github-release", "app v1.2.0"),
            ("", "github-repository", "acme/app"),
        ] {
            let address = format!("https://github.com/acme/app/{path}");
            let address = address.trim_end_matches('/');
            assert_eq!(
                github(address),
                Some((rule.to_string(), label.to_string())),
                "{address}"
            );
        }
    }

    #[test]
    fn an_address_no_rule_knows_is_left_unmarked() {
        for address in [
            "https://github.com",
            "https://github.com/acme",
            "https://github.com/acme/app/issues",
            "https://github.com/acme/app/settings/keys",
            "https://github.com/settings/tokens",
            "https://github.com/orgs/acme",
            "https://github.com/topics/rust",
            "https://github.com/marketplace/actions",
            "https://github.com/features/actions",
            "https://github.com.evil.example/acme/app",
            "https://gitlab.com/acme/app",
            "https://evil.example/https://github.com/acme/app",
        ] {
            assert_eq!(github(address), None, "{address}");
        }
    }

    #[test]
    fn an_address_in_code_is_left_unmarked() {
        let url = "https://github.com/acme/app/pull/7";
        for text in [
            format!("`{url}`"),
            format!("run `open {url}` now"),
            format!("```\n{url}\n```"),
            format!("- a\n\n  ~~~sh\n  {url}\n  ~~~"),
        ] {
            assert_eq!(Linkifiers::built_in().links(&text, &[]), [], "{text}");
        }
    }

    #[test]
    fn a_markdown_link_is_marked_on_its_destination_alone() {
        let text = "é [the fix](https://github.com/acme/app/pull/7), done";
        let links = Linkifiers::built_in().links(text, &[]);
        assert_eq!(
            drawn(text, &links),
            [("https://github.com/acme/app/pull/7", "app#7")]
        );
    }

    #[test]
    fn a_span_a_file_link_claims_is_not_marked_again() {
        let text = "https://github.com/acme/app/pull/7 and https://github.com/acme/app/pull/8";
        let links = Linkifiers::built_in().links(text, std::slice::from_ref(&(0..34)));
        assert_eq!(
            drawn(text, &links),
            [("https://github.com/acme/app/pull/8", "app#8")]
        );
        let within = Linkifiers::built_in().links(text, &[10..12, 60..61]);
        assert_eq!(within, [], "a claim inside an address keeps it whole");
    }

    #[test]
    fn a_label_never_decodes_to_a_control_character() {
        for (file, label) in [
            ("a%1Bb", "app:a%1Bb"),
            ("a%E2%80%AEb", "app:a%E2%80%AEb"),
            ("%FF", "app:%FF"),
        ] {
            let address = format!("https://github.com/acme/app/blob/main/{file}");
            assert_eq!(github(&address).expect("marked").1, label);
        }
    }

    #[test]
    fn an_address_holding_a_control_or_a_direction_change_is_not_marked() {
        for text in [
            "https://github.com/acme/app/blob/main/a\u{202E}b",
            "https://github.com/acme/app?\u{2066}",
            "[x](https://github.com/acme/app/blob/main/a&#27;b)",
            "[x](https://github.com/acme/app#&#x1b;]8;;)",
        ] {
            assert_eq!(Linkifiers::built_in().links(text, &[]), [], "{text:?}");
        }
        let any = rules(
            r#"
            [[linkifier]]
            name = "any"
            glyph = "any"
            key = 'k:(?P<of>\S+)'
            href = "https://a.b/{of}"
            label = "{of}"
            "#,
        );
        assert_eq!(any.links("k:a\u{202E}b", &[]), []);
    }

    #[test]
    fn the_first_rule_to_match_a_key_has_it() {
        let text = "ABC-1, then XYZ-2 and `ABC-3` at https://a.b/ABC-4 \
                    or https://acme.atlassian.net/browse/OPS-5";
        let links = jira().links(text, &[]);
        assert_eq!(
            drawn(text, &links),
            [
                ("ABC-1", "ABC-1"),
                ("XYZ-2", "any XYZ-2"),
                ("https://acme.atlassian.net/browse/OPS-5", "OPS-5"),
            ]
        );
        assert_eq!(links[0].url, "https://acme.atlassian.net/browse/ABC-1");
        assert_eq!(links[1].url, "https://any.example/XYZ-2");
    }

    #[test]
    fn a_claimed_key_is_skipped_and_the_next_is_read() {
        let text = "ABC-1 ABC-2";
        assert_eq!(
            drawn(text, &jira().links(text, std::slice::from_ref(&(0..5)))),
            [("ABC-2", "ABC-2")]
        );
    }

    #[test]
    fn a_keys_captures_are_encoded_in_its_address_and_not_in_its_label() {
        let tagged = rules(
            r#"
            [[linkifier]]
            name = "topic"
            glyph = "topic"
            key = 'topic:(?P<of>[^ ]+)'
            href = "https://t.example/{of}"
            label = "{of}"
            "#,
        );
        let links = tagged.links("topic:a/é%41", &[]);
        assert_eq!(links[0].url, "https://t.example/a%2F%C3%A9%2541");
        assert_eq!(links[0].label, "a/é%41");
    }

    #[test]
    fn a_message_past_the_links_it_may_carry_keeps_the_first() {
        let numbered = |before: &str| {
            let spelled: Vec<_> = (0..=MAX_LINKS).map(|n| format!("{before}{n}")).collect();
            spelled.join(" ")
        };
        let text = numbered("https://github.com/a/b/issues/");
        let links = Linkifiers::built_in().links(&text, &[]);
        assert_eq!(links.len(), MAX_LINKS);
        assert_eq!(links[MAX_LINKS - 1].label, format!("b#{}", MAX_LINKS - 1));

        let keys = numbered("ABC-");
        let links = jira().links(&keys, &[]);
        assert_eq!(links.len(), MAX_LINKS);
        assert_eq!(links[MAX_LINKS - 1].label, format!("ABC-{}", MAX_LINKS - 1));
    }

    #[test]
    fn a_message_past_the_bytes_read_keeps_the_rest_unmarked() {
        let url = "https://github.com/a/b/issues/1";
        let padded = |before: usize| format!("{url} {} {url}22", "é".repeat(before / 2));
        let far = padded(MAX_READ_BYTES);
        assert_eq!(Linkifiers::built_in().links(&far, &[]).len(), 1);
        let across = padded(MAX_READ_BYTES - url.len() * 2 - 2);
        assert_eq!(Linkifiers::built_in().links(&across, &[]).len(), 1);

        let key = format!("{}ABC-12", " .".repeat(MAX_READ_BYTES / 2 - 2) + ". ");
        let cut = format!("{}3", &key[..]);
        assert!(cut.len() > MAX_READ_BYTES);
        assert_eq!(jira().links(&cut, &[]), []);
    }

    #[test]
    fn a_malformed_rule_is_refused() {
        let rule = |members: &str| format!("name = \"r\"\nglyph = \"g\"\n{members}");
        for (members, why) in [
            ("label = 'x'", "needs a `url` or a `key`"),
            ("key = 'a'\nlabel = 'x'", "needs an `href`"),
            (
                "key = 'a'\nhref = 'javascript:x'\nlabel = 'x'",
                "must start with http",
            ),
            (
                "url = '('\nlabel = 'x'",
                "`url` is no pattern: unclosed group",
            ),
            (
                r"url = '\w{1000}'
                label = 'x'",
                "`url` is no pattern: Compiled regex exceeds size limit",
            ),
            ("url = 'a)|(b'\nlabel = 'x'", "unopened group"),
            (
                "key = '('\nhref = 'https://a.b'\nlabel = 'x'",
                "`key` is no pattern: unclosed group",
            ),
            (
                "url = 'a'\nhref = 'https://a.b'\nlabel = 'x'",
                "`href` leads from a `key` alone",
            ),
            ("url = 'a'\nlabel = 'x'\nlink = 'y'", "unknown field `link`"),
            ("url = 'a'\nlabel = '{n}'", "no group named `n`"),
            (
                "key = 'a'\nhref = 'https://a.b/{n}'\nlabel = 'x'",
                "no group named `n`",
            ),
            ("url = 'a'\nlabel = '{+n}'", "not a template"),
        ] {
            let refused = refusal(&rule(members));
            assert!(refused.contains(why), "{refused}");
        }
        let grouped = toml::from_str::<Spelled>(&rule("url = '('\nlabel = 'x'")).expect("reads");
        let error = Linkifier::try_from(grouped).expect_err("refused");
        assert_eq!(error.to_string().lines().count(), 1, "{error}");
    }

    #[test]
    fn rules_that_follow_the_built_in_ones_leave_them_their_matches_and_the_bounds() {
        let any = r#"
            [[linkifier]]
            name = "any"
            glyph = "any"
            url = 'https://.*'
            key = '\b[A-Z]+-\d+\b'
            href = "https://any.example"
            label = "any"
            "#;
        let all = Linkifiers::built_in().followed_by(rules(any).0);
        let text = "https://github.com/a/b/issues/1 https://a.b/c ABC-1";
        assert_eq!(
            drawn(text, &all.links(text, &[])),
            [
                ("https://github.com/a/b/issues/1", "b#1"),
                ("https://a.b/c", "any"),
                ("ABC-1", "any"),
            ]
        );
        assert_eq!(all.links("https://github.com/settings/keys", &[]), []);

        let many = format!("{text} ").repeat(MAX_LINKS);
        assert_eq!(all.links(&many, &[]).len(), MAX_LINKS);
        let far = format!("{}{text}", " ".repeat(MAX_READ_BYTES));
        assert_eq!(all.links(&far, &[]), []);
    }

    #[test]
    fn rules_are_equal_when_they_are_spelled_alike() {
        let spelled = |label: &str| {
            let rule = format!("name = 'r'\nglyph = 'g'\nurl = 'a'\nlabel = '{label}'");
            toml::from_str::<Linkifier>(&rule).expect("reads")
        };
        assert_eq!(spelled("x"), spelled("x"));
        assert_ne!(spelled("x"), spelled("y"));
    }
}
