//! The links a message's text carries to files: which pieces of it may name one, and the
//! link each makes once a backend has looked it up.
//!
//! Finding a candidate depends only on the text ([`candidates`]). Whether it names a file
//! depends on the backend, which answers through a [`FileLookup`]; [`link`] turns a
//! candidate and that answer into a [`FileLink`], or nothing.
//!
//! The protocol specification's *File links* page states the rules.

mod file_url;
mod once;
mod scan;
pub mod sniff;
mod step;
mod turn;
pub(crate) mod url_span;
mod vault_link;
pub mod wikilink;

use std::future::Future;
use std::path::{Path, PathBuf};
use std::time::Duration;

use data_encoding::BASE64URL_NOPAD;
use once::Once;
use uniji_protocol::{
    entry::{EntryBody, TranscriptEntry, v2},
    file_link::{FileLink, message_links},
    prompt::{file_uri, media_id, media_uri},
};

pub use scan::{Candidate, Form, candidates};
pub use step::{Gains, KeptLinks, Named, link_ending, write_links};
pub use turn::{Linked, link_turn, open_turn, relinked, turn_names_files};

/// How long a server waits for its filesystem before it ends a turn with the links resolved so far.
pub const DEADLINE: Duration = Duration::from_secs(3);

/// What a backend found at a candidate's target.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Found {
    /// The file's canonical path on the backend's host, which the link addresses.
    pub path: PathBuf,
    /// The file's type, read from its bytes ([`sniff::media_type`]). A `text/` type links
    /// the file's `uniji://file/` address, any other its `uniji://media/` one.
    pub mime_type: String,
}

impl Found {
    /// `path` must already be canonical: the link addresses it as given.
    pub fn at(path: impl Into<PathBuf>, mime_type: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            mime_type: mime_type.into(),
        }
    }

    /// Whether the link opens the file reader rather than the file as media.
    pub fn is_text(&self) -> bool {
        sniff::is_text(&self.mime_type)
    }
}

/// The `uniji://media/` id of a file on the host, derived from its path alone, so every
/// backend mints the same one and a link outlives a restart.
pub fn host_media_id(path: &Path) -> String {
    BASE64URL_NOPAD.encode(path.as_os_str().as_encoded_bytes())
}

/// The absolute path a candidate's `path` names, read [`lexical`]ly, for a backend that cannot
/// resolve it on the filesystem. `None` when the base it needs is unknown.
pub fn absolute_path(path: &str, cwd: Option<&Path>, home: Option<&Path>) -> Option<PathBuf> {
    lexical(&joined_path(path, cwd, home)?)
}

/// A candidate's `path` below `home` when it starts with `~/`, below `cwd` when relative, its
/// `..` parts kept for the filesystem to resolve after any symlink before them.
pub fn joined_path(path: &str, cwd: Option<&Path>, home: Option<&Path>) -> Option<PathBuf> {
    if let Some(home_relative) = path.strip_prefix("~/") {
        Some(home?.join(home_relative))
    } else if Path::new(path).is_absolute() {
        Some(PathBuf::from(path))
    } else {
        Some(cwd?.join(path))
    }
}

/// An absolute `path` without its `.` parts, each `..` taking off the part before it. `None` for
/// a relative path or one that climbs past `/`. A backend that cannot canonicalize links this.
pub fn lexical(path: &Path) -> Option<PathBuf> {
    if !path.is_absolute() {
        return None;
    }
    let mut normal = PathBuf::new();
    for component in path.components() {
        match component {
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                normal.parent()?;
                normal.pop();
            }
            other => normal.push(other),
        }
    }
    Some(normal)
}

/// The path a [`host_media_id`] names, as written, which may be another host's.
pub fn host_media_name(id: &str) -> Option<String> {
    let bytes = BASE64URL_NOPAD.decode(id.as_bytes()).ok()?;
    String::from_utf8(bytes)
        .ok()
        .filter(|path| !path.is_empty())
}

/// The absolute path a [`host_media_id`] names on this host, `None` for an id no such path gave.
pub fn host_media_path(id: &str) -> Option<PathBuf> {
    host_media_name(id)
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
}

/// The `resource_link` block under `uri` in a message's or a tool call's content among `entries`.
pub fn content_link<'a>(entries: &'a [TranscriptEntry], uri: &str) -> Option<&'a v2::ResourceLink> {
    let named = |block: &'a v2::ContentBlock| match block {
        v2::ContentBlock::ResourceLink(link) if link.uri == uri => Some(link),
        _ => None,
    };
    entries.iter().find_map(|entry| match &entry.body {
        EntryBody::UserMessage(message) => message.content.value()?.iter().find_map(named),
        EntryBody::AgentMessage(message) => message.content.value()?.iter().find_map(named),
        EntryBody::AgentThought(thought) => thought.content.value()?.iter().find_map(named),
        EntryBody::ToolCallUpdate(call) => {
            call.content.value()?.iter().find_map(|item| match item {
                v2::ToolCallContent::Content(content) => named(&content.content),
                _ => None,
            })
        }
        _ => None,
    })
}

/// The host file a `uniji://media/` `uri` names, and its type, when an agent message among
/// `entries` links it: such an address resolves only in the session whose transcript links it.
pub fn linked_host_file(entries: &[TranscriptEntry], uri: &str) -> Option<(PathBuf, String)> {
    let link = entries
        .iter()
        .filter(|entry| matches!(entry.body, EntryBody::AgentMessage(_)))
        .flat_map(|entry| message_links(&entry.body))
        .find(|link| link.uri == uri)?;
    Some((host_media_path(media_id(uri)?)?, link.mime_type?))
}

/// How a backend answers whether a candidate names a file it would link: any regular file it
/// would serve, typed by its bytes.
///
/// Every answer is `None` when the backend holds no such file, or one it does not link.
pub trait FileLookup {
    /// The directory [`Self::file`] resolves a relative path from, so that a file named both
    /// from it and by its whole path is asked for once.
    fn base(&self) -> Option<&Path> {
        None
    }

    /// `path` as the text spells it: absolute, from `~/`, or relative to the directory the
    /// lookup resolves from.
    fn file(&mut self, path: &str) -> impl Future<Output = Option<Found>> + Send;

    /// The note a wikilink names. A backend with no vault to look a name up in answers none.
    fn wikilink(&mut self, _target: &str) -> impl Future<Output = Option<Found>> + Send {
        std::future::ready(None)
    }

    /// `file` inside the vault named `vault`. A backend that knows no vault answers none.
    fn vault_file(
        &mut self,
        _vault: &str,
        _file: &str,
    ) -> impl Future<Output = Option<Found>> + Send {
        std::future::ready(None)
    }
}

/// `None` without an answer, or for a span past what a link's `u32` offsets hold.
pub fn link(candidate: Candidate, answer: Option<Found>) -> Option<FileLink> {
    let found = answer?;
    let (uri, mime_type) = if found.is_text() {
        (file_uri(&found.path), None)
    } else {
        (
            media_uri(&host_media_id(&found.path)),
            Some(found.mime_type),
        )
    };
    Some(FileLink {
        start: u32::try_from(candidate.start).ok()?,
        end: u32::try_from(candidate.end).ok()?,
        uri,
        mime_type,
        line: candidate.line,
        heading: match candidate.form {
            Form::Wikilink { heading } | Form::MarkdownLink { heading } => heading,
            Form::CodeSpan | Form::VaultUrl { .. } | Form::FileUrl => None,
        },
    })
}

/// The links of a Markdown file fetched whole: every candidate but a code span, with `lookup`
/// resolving from the file's own directory, and only those naming a text file, since a
/// `uniji://media/` link resolves only in a transcript that holds it.
pub async fn markdown_file_links<L: FileLookup + Send>(
    text: &str,
    lookup: &mut L,
    deadline: Duration,
) -> Vec<FileLink> {
    let found = candidates(text)
        .into_iter()
        .filter(|candidate| candidate.form != Form::CodeSpan)
        .collect();
    if let Ok(links) =
        tokio::time::timeout(deadline, links_among(found, &mut Once::new(lookup))).await
    {
        return links
            .into_iter()
            .filter(|link| link.mime_type.is_none())
            .collect();
    }
    tracing::warn!(?deadline, "file links not resolved in time");
    Vec::new()
}

/// Asks the lookup one candidate at a time, never two at once, in the order given.
pub async fn links_among<L: FileLookup>(found: Vec<Candidate>, lookup: &mut L) -> Vec<FileLink> {
    let mut links = Vec::new();
    links_into(found, lookup, &mut links).await;
    links
}

/// [`links_among`] into `links`, so a caller cancelled partway keeps what resolved before.
pub async fn links_into<L: FileLookup>(
    found: Vec<Candidate>,
    lookup: &mut L,
    links: &mut Vec<FileLink>,
) {
    for candidate in found {
        let answer = match &candidate.form {
            Form::Wikilink { .. } => lookup.wikilink(&candidate.target).await,
            Form::VaultUrl { vault } => lookup.vault_file(vault, &candidate.target).await,
            Form::CodeSpan | Form::MarkdownLink { .. } | Form::FileUrl => {
                lookup.file(&candidate.target).await
            }
        };
        links.extend(link(candidate, answer));
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    #[derive(Default)]
    struct Fake {
        files: HashMap<&'static str, &'static str>,
        notes: HashMap<&'static str, &'static str>,
        asked: Vec<String>,
    }

    impl FileLookup for Fake {
        fn file(&mut self, path: &str) -> impl Future<Output = Option<Found>> + Send {
            self.asked.push(path.to_string());
            std::future::ready(self.files.get(path).map(|at| Found::at(*at, "text/plain")))
        }
    }

    struct Vaulted(Fake);

    impl FileLookup for Vaulted {
        async fn file(&mut self, path: &str) -> Option<Found> {
            self.0.file(path).await
        }

        fn wikilink(&mut self, target: &str) -> impl Future<Output = Option<Found>> + Send {
            std::future::ready(
                self.0
                    .notes
                    .get(target)
                    .map(|at| Found::at(*at, "text/markdown")),
            )
        }

        fn vault_file(
            &mut self,
            vault: &str,
            file: &str,
        ) -> impl Future<Output = Option<Found>> + Send {
            let named = format!("{vault}: {file}");
            std::future::ready(
                self.0
                    .notes
                    .get(named.as_str())
                    .map(|at| Found::at(*at, "text/markdown")),
            )
        }
    }

    fn holding(files: &[(&'static str, &'static str)]) -> Fake {
        Fake {
            files: files.iter().copied().collect(),
            ..Fake::default()
        }
    }

    async fn links_in(text: &str, lookup: &mut impl FileLookup) -> Vec<FileLink> {
        links_among(candidates(text), lookup).await
    }

    fn spans(text: &str, links: &[FileLink]) -> Vec<String> {
        links
            .iter()
            .map(|link| text[link.start as usize..link.end as usize].to_string())
            .collect()
    }

    #[tokio::test]
    async fn a_candidate_the_lookup_holds_links_its_span_line_and_file() {
        let text = "see `src/main.rs:12` here";
        let mut lookup = holding(&[("src/main.rs", "/w/src/main.rs")]);
        let links = links_in(text, &mut lookup).await;
        assert_eq!(lookup.asked, ["src/main.rs"]);
        assert_eq!(
            links,
            [FileLink {
                start: 5,
                end: 19,
                uri: file_uri(&PathBuf::from("/w/src/main.rs")),
                mime_type: None,
                line: Some(12),
                heading: None,
            }]
        );
    }

    #[tokio::test]
    async fn a_candidate_the_lookup_answers_none_for_gets_no_link() {
        let text = "`a/b.rs` and `c/d.rs`";
        let mut lookup = holding(&[("c/d.rs", "/w/c/d.rs")]);
        let links = links_in(text, &mut lookup).await;
        assert_eq!(lookup.asked, ["a/b.rs", "c/d.rs"]);
        assert_eq!(spans(text, &links), ["c/d.rs"]);
    }

    #[tokio::test]
    async fn a_markdown_links_heading_rides_on_its_link() {
        let text = "[setup](docs/setup.md#install-steps)";
        let mut lookup = holding(&[("docs/setup.md", "/w/docs/setup.md")]);
        let links = links_in(text, &mut lookup).await;
        assert_eq!(spans(text, &links), ["setup"]);
        assert_eq!(links[0].heading.as_deref(), Some("install-steps"));
    }

    #[tokio::test]
    async fn a_lookup_with_no_vault_links_no_wikilink_or_vault_url() {
        let text = "[[note]] and [n](obsidian://open?vault=notes&file=a)";
        let mut lookup = holding(&[("note", "/w/note.md"), ("a", "/w/a.md")]);
        assert_eq!(links_in(text, &mut lookup).await, []);
        assert_eq!(lookup.asked, [] as [String; 0]);
    }

    #[tokio::test]
    async fn a_lookup_with_a_vault_links_wikilinks_and_vault_urls() {
        let text = "![[note#Setup|alias]] and [n](obsidian://open?vault=notes&file=a)";
        let mut lookup = Vaulted(Fake {
            notes: [("note", "/v/note.md"), ("notes: a", "/v/a.md")].into(),
            ..Fake::default()
        });
        let links = links_in(text, &mut lookup).await;
        assert_eq!(
            spans(text, &links),
            [
                "![[note#Setup|alias]]",
                "obsidian://open?vault=notes&file=a"
            ]
        );
        assert_eq!(links[0].heading.as_deref(), Some("Setup"));
        assert_eq!(links[1].uri, file_uri(&PathBuf::from("/v/a.md")));
        assert_eq!(links[1].heading, None);
    }

    struct OnDisk(PathBuf);

    impl FileLookup for OnDisk {
        async fn file(&mut self, path: &str) -> Option<Found> {
            let at = self.0.join(path);
            let mime_type = sniff::media_type_of(&at).await.ok()?;
            Some(Found::at(at, mime_type))
        }
    }

    #[tokio::test]
    async fn a_file_that_is_not_text_links_as_media_with_the_type_its_bytes_name() {
        let dir = tempfile::tempdir().expect("temp dir");
        let files: [(&str, &[u8]); 6] = [
            ("clip.mp4", b"\0\0\0\x18ftypisom\0\0\x02\0isomiso2"),
            ("shot.png", b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR"),
            ("memo.m4a", b"\0\0\0\x1cftypM4A \0\0\0\0M4A isom"),
            ("spec.pdf", b"%PDF-1.7\n%\xe2\xe3\xcf\xd3\n"),
            ("blob.dat", b"\x01\x02\0\xfe\xff"),
            ("main.rs", b"fn main() {}\n"),
        ];
        for (name, bytes) in files {
            std::fs::write(dir.path().join(name), bytes).expect("file");
        }
        let text = files.map(|(name, _)| format!("`{name}`")).join(" ");
        let links = links_in(&text, &mut OnDisk(dir.path().to_path_buf())).await;
        let at = |name: &str| dir.path().join(name);
        let media = |name: &str| media_uri(&host_media_id(&at(name)));
        let read: Vec<_> = links
            .iter()
            .map(|link| (link.uri.clone(), link.mime_type.as_deref()))
            .collect();
        assert_eq!(
            read,
            [
                (media("clip.mp4"), Some("video/mp4")),
                (media("shot.png"), Some("image/png")),
                (media("memo.m4a"), Some("audio/mp4")),
                (media("spec.pdf"), Some("application/pdf")),
                (media("blob.dat"), Some("application/octet-stream")),
                (file_uri(&at("main.rs")), None),
            ]
        );
    }

    #[tokio::test]
    async fn a_markdown_file_links_only_text_and_reads_no_code_span() {
        let text = "[a](a.md) `b.md` [shot](shot.png)";
        let mut lookup = holding(&[("a.md", "/w/a.md"), ("b.md", "/w/b.md")]);
        lookup.files.insert("shot.png", "/w/shot.png");
        let mut typed = Typed(lookup);

        let links = markdown_file_links(text, &mut typed, Duration::from_secs(1)).await;

        assert_eq!(spans(text, &links), ["a"]);
        assert_eq!(typed.0.asked, ["a.md", "shot.png"]);
    }

    struct Typed(Fake);

    impl FileLookup for Typed {
        async fn file(&mut self, path: &str) -> Option<Found> {
            let found = self.0.file(path).await?;
            let mime_type = if path == "shot.png" {
                "image/png"
            } else {
                "text/markdown"
            };
            Some(Found::at(found.path, mime_type))
        }
    }

    #[test]
    fn a_candidates_path_is_made_absolute_and_read_lexically() {
        let (cwd, home) = (Path::new("/w/src"), Path::new("/home/u"));
        let at = |path| absolute_path(path, Some(cwd), Some(home));
        assert_eq!(at("../a.md"), Some(PathBuf::from("/w/a.md")));
        assert_eq!(at("~/n/./b.md"), Some(PathBuf::from("/home/u/n/b.md")));
        assert_eq!(at("/x/y/../z.rs"), Some(PathBuf::from("/x/z.rs")));
        assert_eq!(at("/x/../../etc"), None);
        assert_eq!(absolute_path("a.md", None, Some(home)), None);
        assert_eq!(absolute_path("~/a.md", Some(cwd), None), None);
        assert_eq!(lexical(Path::new("rel/a.md")), None);
    }

    #[test]
    fn a_host_media_id_names_its_path_back() {
        let path = PathBuf::from("/w/My Shots/é.png");
        assert_eq!(host_media_path(&host_media_id(&path)), Some(path));
        assert_eq!(host_media_path(&host_media_id(Path::new("rel.png"))), None);
        assert_eq!(host_media_path("!!"), None);
    }

    #[test]
    fn a_host_file_resolves_only_where_a_message_links_it() {
        let path = PathBuf::from("/w/shot.png");
        let uri = media_uri(&host_media_id(&path));
        let mut linked = EntryBody::AgentMessage(
            uniji_protocol::entry::v2::AgentMessage::new("m").content(vec!["`shot.png`".into()]),
        );
        let link = FileLink {
            start: 1,
            end: 9,
            uri: uri.clone(),
            mime_type: Some("image/png".into()),
            line: None,
            heading: None,
        };
        uniji_protocol::file_link::set_message_links(&mut linked, &[link]);
        let entry = |body| TranscriptEntry {
            id: 1,
            turn: 0,
            recorded_at: 0,
            updated_at: 0,
            body,
        };

        assert_eq!(
            linked_host_file(&[entry(linked)], &uri),
            Some((path, "image/png".to_string()))
        );
        let unlinked = EntryBody::AgentMessage(
            uniji_protocol::entry::v2::AgentMessage::new("m").content(vec![uri.as_str().into()]),
        );
        assert_eq!(linked_host_file(&[entry(unlinked)], &uri), None);
    }

    #[test]
    fn the_decision_without_an_answer_is_no_link() {
        let candidate = candidates("`a/b.rs`").remove(0);
        assert_eq!(link(candidate, None), None);
    }
}
