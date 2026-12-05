//! The links a turn's text carries to files, wikilinks and vaults, resolved before the
//! turn ends.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::OnceCell;
use uniji_protocol::entry::{EntryBody, v2};
use uniji_protocol::{
    entry::EntryId,
    file_link::{FileLink, location_uri, message_links, set_location_uri, set_message_links},
    prompt::file_uri,
    session_mention::{SessionMention, message_mentions, set_message_mentions},
};

use crate::media::text_type_of;
use crate::state::SharedState;
use crate::transcript::{Transcript, amend_entry};
use crate::{session_mentions, vault, vault_link, wikilink};

const TRAILING_PUNCTUATION: &[char] = &['.', ',', ';', '!', '?', '…'];

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Form {
    CodeSpan,
    MarkdownLink { heading: Option<String> },
    Wikilink { heading: Option<String> },
    VaultUrl { vault: String },
}

pub(crate) struct Candidate {
    pub(crate) start: usize,
    pub(crate) end: usize,
    pub(crate) target: String,
    pub(crate) line: Option<u32>,
    pub(crate) form: Form,
}

/// Source order, offsets in bytes.
#[must_use]
pub(crate) fn candidates(text: &str) -> Vec<Candidate> {
    let mut found = path_candidates(text);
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
    found.sort_by_key(|candidate| candidate.start);
    found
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
    label_end + 1 + 1 + destination.len() + 1
}

/// docs/protocol/file-links.md § Reading a token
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

pub(crate) const DEADLINE: Duration = Duration::from_secs(3);

/// Runs before the `_sh.uniji/turn_end` is recorded. Only the resolving is bounded by
/// `deadline`: an amendment cancelled mid-persist would change the body in
/// memory and leave the log and the broadcast without it.
pub async fn link_turn(
    state: &SharedState,
    session_id: &str,
    transcript: &Arc<Transcript>,
    deadline: Duration,
) {
    let mut resolved = Vec::new();
    let resolving = resolve_open_entries(state, session_id, transcript, &mut resolved);
    if tokio::time::timeout(deadline, resolving).await.is_err() {
        tracing::warn!(%session_id, ?deadline, "file links not resolved in time");
    }
    for (entry_id, resolved) in resolved {
        amend_entry(state, session_id, transcript, entry_id, |held| {
            resolved.applied_to(held)
        })
        .await;
    }
}

/// Mentions first: they read no file, so a filesystem that stalls costs only the links.
async fn resolve_open_entries(
    state: &SharedState,
    session_id: &str,
    transcript: &Arc<Transcript>,
    out: &mut Vec<(EntryId, Resolved)>,
) {
    let open = open_entries(transcript).await;
    if open.is_empty() {
        return;
    }
    out.extend(
        session_mentions::named_in(state, session_id, &open)
            .await
            .into_iter()
            .map(|(entry_id, named)| (entry_id, Resolved::from(named))),
    );
    let cwd = state
        .sessions
        .lock()
        .await
        .get(session_id)
        .and_then(|session| session.cwd.clone());
    let mut resolver = Resolver::new(state, cwd);
    for (entry_id, body) in open {
        let Some(entry) = resolver.resolve_entry(&body).await else {
            continue;
        };
        match out.iter_mut().find(|(held, _)| *held == entry_id) {
            Some((_, held)) => held.take_links(entry),
            None => out.push((entry_id, entry)),
        }
    }
}

enum Resolved {
    Message {
        text: String,
        links: Vec<FileLink>,
        mentions: Vec<SessionMention>,
    },
    Call {
        uris: HashMap<PathBuf, String>,
    },
}

impl From<session_mentions::Named> for Resolved {
    fn from(named: session_mentions::Named) -> Self {
        Self::Message {
            text: named.text,
            links: Vec::new(),
            mentions: named.mentions,
        }
    }
}

impl Resolved {
    fn take_links(&mut self, other: Self) {
        if let (Self::Message { links, .. }, Self::Message { links: found, .. }) = (self, other) {
            *links = found;
        }
    }

    fn applied_to(&self, held: &EntryBody) -> Option<EntryBody> {
        match (self, held) {
            (
                Self::Message {
                    text,
                    links,
                    mentions,
                },
                EntryBody::AgentMessage(_),
            ) => {
                let unchanged = held.text().as_deref() == Some(text.as_str());
                let marked = !message_links(held).is_empty() || !message_mentions(held).is_empty();
                if !unchanged || marked {
                    return None;
                }
                let mut linked = held.clone();
                set_message_links(&mut linked, links);
                set_message_mentions(&mut linked, mentions);
                Some(linked)
            }
            (Self::Call { uris }, EntryBody::ToolCallUpdate(call)) => {
                let mut locations = call.locations.value()?.clone();
                let mut changed = false;
                for location in &mut locations {
                    if location_uri(location).is_none()
                        && let Some(uri) = uris.get(&location.path.0)
                    {
                        set_location_uri(location, uri);
                        changed = true;
                    }
                }
                changed.then(|| EntryBody::ToolCallUpdate(call.clone().locations(locations)))
            }
            _ => None,
        }
    }
}

async fn open_entries(transcript: &Transcript) -> Vec<(EntryId, EntryBody)> {
    let held = transcript.lock().await;
    let first = held
        .iter()
        .rposition(|entry| matches!(entry.body, EntryBody::TurnEnd(_)))
        .map_or(0, |ended| ended + 1);
    held[first..]
        .iter()
        .filter(|entry| {
            matches!(
                entry.body,
                EntryBody::AgentMessage(_) | EntryBody::ToolCallUpdate(_)
            )
        })
        .map(|entry| (entry.id, entry.body.clone()))
        .collect()
}

struct Resolver<'a> {
    state: &'a SharedState,
    cwd: Option<PathBuf>,
    known: HashMap<String, Option<PathBuf>>,
    known_names: HashMap<String, Option<PathBuf>>,
    vault: OnceCell<Option<PathBuf>>,
    rebuilt: HashSet<PathBuf>,
    registered: OnceCell<HashMap<String, PathBuf>>,
}

impl<'a> Resolver<'a> {
    fn new(state: &'a SharedState, cwd: Option<PathBuf>) -> Self {
        Self {
            state,
            cwd,
            known: HashMap::new(),
            known_names: HashMap::new(),
            vault: OnceCell::new(),
            rebuilt: HashSet::new(),
            registered: OnceCell::new(),
        }
    }

    async fn resolve_entry(&mut self, body: &EntryBody) -> Option<Resolved> {
        match body {
            EntryBody::AgentMessage(_) => {
                let text = body.text()?;
                let links = self.links_in(&text).await;
                (!links.is_empty()).then_some(Resolved::Message {
                    text,
                    links,
                    mentions: Vec::new(),
                })
            }
            EntryBody::ToolCallUpdate(call) => {
                let uris = self.uris_of(call).await;
                (!uris.is_empty()).then_some(Resolved::Call { uris })
            }
            _ => None,
        }
    }

    async fn links_in(&mut self, text: &str) -> Vec<FileLink> {
        self.links_among(candidates(text)).await
    }

    async fn links_among(&mut self, found: Vec<Candidate>) -> Vec<FileLink> {
        let mut links = Vec::new();
        for candidate in found {
            let resolved = match &candidate.form {
                Form::Wikilink { .. } => self.resolve_wikilink(&candidate.target).await,
                Form::VaultUrl { vault } => self.resolve_in_vault(vault, &candidate.target).await,
                Form::CodeSpan | Form::MarkdownLink { .. } => self.resolve(&candidate.target).await,
            };
            let (Some(path), Ok(start), Ok(end)) = (
                resolved,
                u32::try_from(candidate.start),
                u32::try_from(candidate.end),
            ) else {
                continue;
            };
            links.push(FileLink {
                start,
                end,
                uri: file_uri(&path),
                line: candidate.line,
                heading: match candidate.form {
                    Form::Wikilink { heading } | Form::MarkdownLink { heading } => heading,
                    _ => None,
                },
            });
        }
        links
    }

    async fn uris_of(&mut self, call: &v2::ToolCallUpdate) -> HashMap<PathBuf, String> {
        let mut uris = HashMap::new();
        for location in call.locations.value().into_iter().flatten() {
            let requested = location.path.0.to_string_lossy().into_owned();
            if let Some(resolved) = self.resolve(&requested).await {
                uris.insert(location.path.0.clone(), file_uri(&resolved));
            }
        }
        uris
    }

    async fn resolve(&mut self, path: &str) -> Option<PathBuf> {
        if let Some(known) = self.known.get(path) {
            return known.clone();
        }
        let resolved = self.canonical_text_file(path).await;
        self.known.insert(path.to_string(), resolved.clone());
        resolved
    }

    async fn canonical_text_file(&self, path: &str) -> Option<PathBuf> {
        self.readable(&absolute(self.cwd.as_deref(), path)?).await
    }

    async fn readable(&self, absolute: &Path) -> Option<PathBuf> {
        let canonical = self.state.roots.file(absolute).await.ok()?;
        text_type_of(&canonical).await.map(|_| canonical)
    }

    async fn resolve_wikilink(&mut self, target: &str) -> Option<PathBuf> {
        if let Some(known) = self.known_names.get(target) {
            return known.clone();
        }
        let resolved = self.wikilink_file(target).await;
        self.known_names
            .insert(target.to_string(), resolved.clone());
        resolved
    }

    async fn wikilink_file(&mut self, target: &str) -> Option<PathBuf> {
        let vault = self.vault().await?;
        let file = with_extension(target.trim_start_matches('/'));
        if file.contains('/') {
            let inside = self.readable(&vault.join(&file)).await?;
            return inside.starts_with(&vault).then_some(inside);
        }
        self.by_name(&vault, &file).await
    }

    async fn by_name(&mut self, vault: &Path, name: &str) -> Option<PathBuf> {
        let from = tokio::fs::canonicalize(self.cwd.as_deref()?).await.ok()?;
        let (index, built) = self.state.vaults.index(vault).await;
        if built {
            self.rebuilt.insert(vault.to_path_buf());
        }
        if let Some(found) = self.nearest_readable(&from, index.named(name)).await {
            return Some(found);
        }
        if !self.rebuilt.insert(vault.to_path_buf()) {
            return None;
        }
        let fresh = self.state.vaults.rebuild(vault).await;
        self.nearest_readable(&from, fresh.named(name)).await
    }

    async fn nearest_readable(&self, from: &Path, matches: &[PathBuf]) -> Option<PathBuf> {
        for candidate in vault::by_proximity(from, matches.to_vec()) {
            if let Some(found) = self.readable(&candidate).await {
                return Some(found);
            }
        }
        None
    }

    async fn resolve_in_vault(&mut self, vault: &str, file: &str) -> Option<PathBuf> {
        let registered = self
            .registered
            .get_or_init(|| self.state.vaults.registered(&self.state.roots))
            .await;
        let file = registered.get(vault)?.join(with_extension(file));
        self.resolve(file.to_str()?).await
    }

    async fn vault(&self) -> Option<PathBuf> {
        self.vault
            .get_or_init(|| async {
                let cwd = self.cwd.as_deref()?;
                vault::vault_of(&self.state.roots, cwd).await
            })
            .await
            .clone()
    }
}

/// `.md` unless the name already ends in what reads as an extension.
fn with_extension(target: &str) -> String {
    let has_extension = target.rsplit_once('.').is_some_and(|(stem, extension)| {
        let mut chars = extension.chars();
        !stem.is_empty()
            && (1..=10).contains(&extension.len())
            && chars.next().is_some_and(|c| c.is_ascii_alphabetic())
            && chars.all(|c| c.is_ascii_alphanumeric())
    });
    if has_extension {
        target.to_string()
    } else {
        format!("{target}.md")
    }
}

/// The links of a Markdown file as `_sh.uniji/file/fetch` returns it: its Markdown link
/// destinations and wikilinks, resolved from the directory the file is in.
pub(crate) async fn links_in_markdown_file(
    state: &SharedState,
    path: &Path,
    text: &str,
    deadline: Duration,
) -> Vec<FileLink> {
    let found = candidates(text)
        .into_iter()
        .filter(|candidate| candidate.form != Form::CodeSpan)
        .collect();
    let mut resolver = Resolver::new(state, path.parent().map(Path::to_path_buf));
    if let Ok(links) = tokio::time::timeout(deadline, resolver.links_among(found)).await {
        return links;
    }
    tracing::warn!(?deadline, "file links not resolved in time");
    Vec::new()
}

fn absolute(cwd: Option<&Path>, path: &str) -> Option<PathBuf> {
    if let Some(home_relative) = path.strip_prefix("~/") {
        return Some(PathBuf::from(std::env::var_os("HOME")?).join(home_relative));
    }
    let path = Path::new(path);
    if path.is_absolute() {
        Some(path.to_path_buf())
    } else {
        Some(cwd?.join(path))
    }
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
    fn an_image_is_not() {
        assert_eq!(found("![x](a/b.png)"), vec![]);
    }

    #[test]
    fn a_code_span_inside_a_link_label_is_not_a_second_candidate() {
        assert_eq!(found("[`a/b.rs`](a/b.rs)").len(), 1);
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

    mod deadline {
        use uniji_protocol::entry::EntryBody;
        use uniji_protocol::{
            file_link::message_links,
            request::ClientRequest,
            session::{NewSessionRequest, NewSessionResponse},
        };

        use super::super::*;
        use crate::ipc::handle_request;
        use crate::restore::restore;
        use crate::testing::{PromptLog, agent_text, harness_rooted_at, prompt_stub_runner};
        use crate::transcript::record_entry;

        #[tokio::test]
        async fn a_deadline_does_not_cancel_a_link_being_persisted() {
            let dir = tempfile::tempdir().expect("temp dir");
            let base = std::fs::canonicalize(dir.path()).expect("canonical");
            std::fs::create_dir(base.join("sessions")).expect("sessions");
            std::fs::create_dir(base.join("root")).expect("root");
            std::fs::write(base.join("root/a.md"), b"# a\n").expect("file");
            let (state, _events) = harness_rooted_at(
                base.join("sessions"),
                vec![(
                    "stub".to_string(),
                    prompt_stub_runner("stub", None, PromptLog::new()),
                )],
                &[base.join("root")],
            );
            let created = handle_request(
                ClientRequest::NewSession(NewSessionRequest {
                    cwd: Some(base.join("root")),
                    ..NewSessionRequest::default()
                }),
                &state,
            )
            .await
            .expect("the adapter starts");
            let session_id = serde_json::from_value::<NewSessionResponse>(created)
                .expect("decodes")
                .session_id
                .to_string();
            let transcript = Arc::clone(
                &state
                    .sessions
                    .lock()
                    .await
                    .get(&session_id)
                    .expect("held")
                    .transcript,
            );
            let entry_id =
                record_entry(&state, &session_id, &transcript, agent_text("`a.md`")).await;

            let stall = state.stalls.transcript.arm(&session_id);
            let linking = tokio::spawn({
                let (state, session_id, transcript) = (
                    Arc::clone(&state),
                    session_id.clone(),
                    Arc::clone(&transcript),
                );
                async move {
                    link_turn(&state, &session_id, &transcript, Duration::from_secs(1)).await;
                }
            });
            stall.reached().await;
            tokio::time::sleep(Duration::from_millis(1500)).await;
            stall.release();
            linking.await.expect("linking finished");

            let restored = restore(&base.join("sessions")).await;
            let held = restored.sessions.get(&session_id).expect("restored");
            let body: EntryBody = held
                .transcript
                .lock()
                .await
                .iter()
                .find(|entry| entry.id == entry_id)
                .expect("entry")
                .body
                .clone();
            assert_eq!(message_links(&body).len(), 1);
        }
    }
}
