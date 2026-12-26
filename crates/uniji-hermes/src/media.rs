//! The files a reply hands over as Hermes' `MEDIA:<path>` tags, as the links Uniji carries.
//! The Hermes backend page § Media in a reply

use std::ops::Range;
use std::path::Path;

use agent_client_protocol::v1::schema::{ContentBlock, ResourceLink};
use uniji_protocol::prompt::media_uri;
use uniji_server::file_links::host_media_id;
use uniji_server::upload::mime_for;

const TAG: &str = "MEDIA:";
/// What a model may wrap a tag in.
const WRAPPERS: [char; 5] = ['"', '\'', '*', '_', '`'];

/// The other extensions Hermes ends a path at: `MEDIA_DELIVERY_EXTS`, `gateway/platforms/base.py`.
const NOT_MEDIA: [&str; 37] = [
    "svg", "docx", "doc", "odt", "rtf", "txt", "md", "epub", "xlsx", "xls", "ods", "csv", "tsv",
    "json", "xml", "yaml", "yml", "kmz", "kml", "geojson", "gpx", "pptx", "ppt", "odp", "key",
    "zip", "tar", "gz", "tgz", "bz2", "xz", "7z", "rar", "apk", "ipa", "html", "htm",
];

/// The type of an image, a sound, a video or a PDF by its name, `None` for any other file: an
/// agent writes the path, so only these may become fetchable.
fn media_type(path: &str) -> Option<&'static str> {
    let path = Path::new(path);
    let extension = path.extension()?.to_str()?.to_ascii_lowercase();
    Some(match extension.as_str() {
        "mp3" | "m2a" => "audio/mpeg",
        "wav" => "audio/wav",
        "ogg" | "opus" => "audio/ogg",
        "m4a" => "audio/mp4",
        "flac" => "audio/flac",
        "mp4" => "video/mp4",
        "mov" => "video/quicktime",
        "avi" => "video/x-msvideo",
        "mkv" => "video/x-matroska",
        "webm" => "video/webm",
        "3gp" => "video/3gpp",
        "pdf" => "application/pdf",
        _ => Some(mime_for(path)).filter(|mime_type| is_media(mime_type))?,
    })
}

fn is_media(mime_type: &str) -> bool {
    mime_type == "application/pdf"
        || ["image/", "audio/", "video/"]
            .iter()
            .any(|kind| mime_type.starts_with(kind))
}

/// The type to serve a linked file under: what its bytes name, or `linked` when no known
/// signature does. `None` for text and any other known format, whatever its name says.
pub(crate) fn served_type(sniffed: String, linked: Option<&str>) -> Option<String> {
    if sniffed == "application/octet-stream" {
        return linked.map(ToString::to_string);
    }
    is_media(&sniffed).then_some(sniffed)
}

fn link(path: &str, mime_type: &str) -> ContentBlock {
    let name = path.rsplit('/').next().unwrap_or(path);
    let uri = media_uri(&host_media_id(Path::new(path)));
    ContentBlock::ResourceLink(ResourceLink::new(name, uri).mime_type(mime_type.to_string()))
}

/// Splits a message's text at its tags as it streams. A line is held from where a tag may start
/// until it ends, so what is shown does not depend on where the chunks were cut.
#[derive(Debug, Default)]
pub(crate) struct Tags {
    fence: Option<Fence>,
    line: String,
    /// How much of `line` was given out already.
    shown: usize,
}

impl Tags {
    pub(crate) fn push(&mut self, text: &str) -> Vec<ContentBlock> {
        let mut out = Pieces::default();
        for part in text.split_inclusive('\n') {
            self.line.push_str(part);
            if part.ends_with('\n') {
                self.end_line(&mut out);
            }
        }
        let ready = match self.fence {
            Some(_) => self.line.len(),
            None => undecided_from(&self.line),
        };
        if ready > self.shown {
            out.text(&self.line[self.shown..ready]);
            self.shown = ready;
        }
        out.blocks()
    }

    /// What was held of a message that is over.
    pub(crate) fn finish(&mut self) -> Vec<ContentBlock> {
        let mut out = Pieces::default();
        self.end_line(&mut out);
        self.fence = None;
        out.blocks()
    }

    fn end_line(&mut self, out: &mut Pieces) {
        let line = std::mem::take(&mut self.line);
        let mut from = std::mem::take(&mut self.shown);
        let in_code = self.fence.is_some();
        match self.fence {
            Some(open) if open.closed_by(&line) => self.fence = None,
            Some(_) => {}
            None => self.fence = Fence::opened_by(&line),
        }
        let quoted = line.starts_with('>');
        let tags = if in_code || quoted || self.fence.is_some() {
            Vec::new()
        } else {
            tags_in(&line)
        };
        if !tags.is_empty() && nothing_beside(&tags, &line) {
            for tag in &tags {
                out.link(tag);
            }
            return;
        }
        for tag in &tags {
            out.text(&line[from..tag.span.start]);
            out.link(tag);
            from = tag.span.end;
        }
        out.text(&line[from..]);
    }
}

/// A whole message without the tags that become links.
pub(crate) fn without_tags(text: &str) -> String {
    let mut tags = Tags::default();
    let mut blocks = tags.push(text);
    blocks.extend(tags.finish());
    blocks
        .into_iter()
        .filter_map(|block| match block {
            ContentBlock::Text(text) => Some(text.text),
            _ => None,
        })
        .collect()
}

#[derive(Default)]
struct Pieces {
    blocks: Vec<ContentBlock>,
    text: String,
}

impl Pieces {
    fn text(&mut self, text: &str) {
        self.text.push_str(text);
    }

    fn link(&mut self, tag: &MediaTag<'_>) {
        self.end_text();
        self.blocks.push(link(tag.path, tag.mime_type));
    }

    fn end_text(&mut self) {
        if !self.text.is_empty() {
            self.blocks.push(std::mem::take(&mut self.text).into());
        }
    }

    fn blocks(mut self) -> Vec<ContentBlock> {
        self.end_text();
        self.blocks
    }
}

#[derive(Debug, Clone, Copy)]
struct Fence {
    mark: char,
    length: usize,
}

impl Fence {
    fn opened_by(line: &str) -> Option<Self> {
        let line = line.trim();
        let mark = line
            .chars()
            .next()
            .filter(|mark| ['`', '~'].contains(mark))?;
        let info = line.trim_start_matches(mark);
        let length = line.len() - info.len();
        (length >= 3 && !(mark == '`' && info.contains('`'))).then_some(Self { mark, length })
    }

    fn closed_by(self, line: &str) -> bool {
        let line = line.trim();
        line.len() >= self.length && line.chars().all(|char| char == self.mark)
    }
}

/// Where in an unfinished `line` a tag may have started, or its end. A blank start is held too,
/// since a line holding only tags leaves with them.
fn undecided_from(line: &str) -> usize {
    let tag = line.find(TAG).unwrap_or_else(|| {
        let begun = (1..TAG.len())
            .rev()
            .find(|length| line.ends_with(&TAG[..*length]))
            .unwrap_or(0);
        line.len() - begun
    });
    let mut before = line[..tag].trim_end_matches(WRAPPERS);
    // A code span that is one whole tag may open with blanks before it.
    if before.trim_end().ends_with('`') {
        before = before.trim_end().trim_end_matches(WRAPPERS);
    }
    if before.trim().is_empty() {
        0
    } else {
        before.len()
    }
}

struct MediaTag<'a> {
    span: Range<usize>,
    path: &'a str,
    mime_type: &'static str,
}

fn nothing_beside(tags: &[MediaTag<'_>], line: &str) -> bool {
    let mut from = 0;
    tags.iter().all(|tag| {
        let blank = line[from..tag.span.start].trim().is_empty();
        from = tag.span.end;
        blank
    }) && line[from..].trim().is_empty()
}

fn tags_in(line: &str) -> Vec<MediaTag<'_>> {
    let mut tags = Vec::new();
    let mut at = 0;
    while let Some(char) = line[at..].chars().next() {
        let rest = &line[at..];
        let after_tag = tags.last().map_or(0, |tag: &MediaTag<'_>| tag.span.end);
        if let Some((code, length)) = inline_code(rest) {
            tags.extend(only_tag(code).map(|(path, mime_type)| MediaTag {
                span: at..at + length,
                path,
                mime_type,
            }));
            at += length;
        } else if rest.starts_with(TAG) && !line[after_tag..at].ends_with(char::is_alphanumeric) {
            let Some((path, mime_type, length)) = tag_at(rest) else {
                at += TAG.len();
                continue;
            };
            let wrapped = wrapped_by(&line[after_tag..at], &rest[length..]);
            tags.push(MediaTag {
                span: at - wrapped..at + length + wrapped,
                path,
                mime_type,
            });
            at += length + wrapped;
        } else {
            at += match char {
                '`' => rest.len() - rest.trim_start_matches('`').len(),
                other => other.len_utf8(),
            };
        }
    }
    tags
}

/// The code span `text` opens with, and its length with its marks.
fn inline_code(text: &str) -> Option<(&str, usize)> {
    let inside = text.trim_start_matches('`');
    let marks = text.len() - inside.len();
    if marks == 0 {
        return None;
    }
    let mut at = 0;
    while let Some(found) = inside[at..].find('`') {
        let start = at + found;
        let after = inside[start..].trim_start_matches('`');
        let end = inside.len() - after.len();
        if end - start == marks {
            return Some((&inside[..start], marks + end));
        }
        at = end;
    }
    None
}

/// Models write a path as code, so Hermes takes a code span that is one whole tag as a tag.
fn only_tag(code: &str) -> Option<(&str, &'static str)> {
    let code = code.trim();
    let (path, mime_type, length) = tag_at(code)?;
    (length == code.len()).then_some((path, mime_type))
}

/// How many wrappers before a tag its end mirrors.
fn wrapped_by(before: &str, after: &str) -> usize {
    before
        .chars()
        .rev()
        .zip(after.chars())
        .take_while(|(open, close)| open == close && WRAPPERS.contains(open))
        .count()
}

/// The path of the tag `text` starts with, its type, and the tag's length.
fn tag_at(text: &str) -> Option<(&str, &'static str, usize)> {
    let named = text.strip_prefix(TAG)?.trim_start_matches([' ', '\t']);
    let start = text.len() - named.len();
    let quote = named
        .chars()
        .next()
        .filter(|char| ['`', '"', '\''].contains(char));
    let (path, length) = if let Some(quote) = quote {
        let inside = &named[1..];
        let path = &inside[..inside.find(quote)?];
        (path, path.len() + 2)
    } else {
        let path = &named[..bare_path_end(named)?];
        (path, path.len())
    };
    let anchored = path.starts_with('/') || path.starts_with("~/");
    let mime_type = media_type(path).filter(|_| anchored && !path.contains('\0'))?;
    Some((path, mime_type, start + length))
}

/// `text`, cut short there, without its tags nor what is left of one the cut fell inside.
pub(crate) fn without_tags_cut(text: &str) -> String {
    let mut shown = without_tags(text);
    let cut_tag = shown.rfind(TAG).filter(|at| {
        let path = shown[at + TAG.len()..].trim_start_matches([' ', '\t', '`', '"', '\'']);
        let anchored = path.is_empty() || path.starts_with('/') || path.starts_with('~');
        anchored && bare_path_end(path).is_none() && !shown[..*at].ends_with(char::is_alphanumeric)
    });
    if let Some(at) = cut_tag {
        let kept = shown[..at].trim_end_matches(WRAPPERS).trim_end().len();
        shown.truncate(kept);
    }
    shown
}

/// A bare path may hold spaces, so it ends at the first extension Hermes delivers.
fn bare_path_end(text: &str) -> Option<usize> {
    let text = &text[..text.find(TAG).unwrap_or(text.len())];
    text.match_indices('.').find_map(|(dot, _)| {
        let name = &text[dot + 1..];
        let extension = name
            .find(|char: char| !char.is_ascii_alphanumeric())
            .map_or(name, |end| &name[..end]);
        let end = dot + 1 + extension.len();
        let delivered = media_type(&text[..end]).is_some()
            || NOT_MEDIA
                .iter()
                .any(|known| known.eq_ignore_ascii_case(extension));
        (delivered && ends_a_path(&text[end..])).then_some(end)
    })
}

fn ends_a_path(after: &str) -> bool {
    let mut chars = after.trim_start_matches(['_', '*']).chars();
    match chars.next() {
        None => true,
        Some('.') => chars.next().is_none_or(char::is_whitespace),
        Some(char) => char.is_whitespace() || !char.is_ascii() || "`\"',;:!?)]}[<>|".contains(char),
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use uniji_protocol::prompt::media_id;
    use uniji_server::file_links::host_media_name;

    use super::*;

    /// Each link as `<path type>`, among the text around it.
    fn drawn(blocks: Vec<ContentBlock>) -> String {
        blocks
            .into_iter()
            .map(|block| match block {
                ContentBlock::Text(text) => text.text,
                ContentBlock::ResourceLink(link) => {
                    let path = media_id(&link.uri).and_then(host_media_name);
                    let mime_type = link.mime_type.expect("typed");
                    format!("<{} {mime_type}>", path.expect("a host path"))
                }
                other => panic!("neither text nor a link: {other:?}"),
            })
            .collect()
    }

    fn whole(text: &str) -> String {
        let mut tags = Tags::default();
        let mut blocks = tags.push(text);
        blocks.extend(tags.finish());
        drawn(blocks)
    }

    #[test]
    fn a_tag_on_its_own_line_leaves_with_the_line() {
        assert_eq!(
            whole("1. Scarf\nMEDIA:/a/1-scarf.png\n\n2. Star\nMEDIA:/a/2.png\n\nPick one"),
            "1. Scarf\n</a/1-scarf.png image/png>\n2. Star\n</a/2.png image/png>\nPick one"
        );
    }

    #[test]
    fn a_tag_ends_where_hermes_ends_it() {
        for (text, expected) in [
            ("see MEDIA:/a.pdf.", "see </a.pdf application/pdf>."),
            ("see MEDIA:/a.png, ok", "see </a.png image/png>, ok"),
            ("MEDIA:/a b/my shot.JPG", "</a b/my shot.JPG image/jpeg>"),
            ("MEDIA: ~/voice.ogg", "<~/voice.ogg audio/ogg>"),
            ("x **MEDIA:/a.mp4** y", "x </a.mp4 video/mp4> y"),
            ("x MEDIA:`/a !.png` y", "x </a !.png image/png> y"),
            ("x `MEDIA:/a.png` y", "x </a.png image/png> y"),
            (
                "MEDIA:/a.pngMEDIA:/b.png",
                "</a.png image/png></b.png image/png>",
            ),
            ("MEDIA:/a.v1.png", "</a.v1.png image/png>"),
        ] {
            assert_eq!(whole(text), expected, "{text:?}");
        }
    }

    #[test]
    fn what_is_not_a_media_file_handed_over_stays_text() {
        for text in [
            "MEDIA:/Users/demo/.ssh/id_rsa",
            "MEDIA:/a/notes.txt",
            "MEDIA:/a/notes.txt and pic.png",
            "MEDIA:/a.png_backup",
            "MEDIA:/a.png.bak",
            "MEDIA:rel/a.png",
            "MEDIA:https://example.com/a.png",
            "MULTIMEDIA:/a.png",
            "write `echo MEDIA:/a.png` in a reply",
            "> MEDIA:/a.png",
            "```\nMEDIA:/a.png\n```\n",
            "~~~~text\n```\nMEDIA:/a.png\n~~~~",
            "MEDIA:...",
            "MEDIA:\"/a.png",
        ] {
            assert_eq!(whole(text), text);
        }
    }

    #[test]
    fn a_tag_after_a_closed_fence_is_read() {
        assert_eq!(
            whole("```\ncode\n```\nMEDIA:/a.png"),
            "```\ncode\n```\n</a.png image/png>"
        );
    }

    #[test]
    fn prose_streams_while_a_tag_is_held() {
        let mut tags = Tags::default();
        assert_eq!(drawn(tags.push("Here it is: ME")), "Here it is: ");
        assert_eq!(drawn(tags.push("DIA:/a/sh")), "");
        assert_eq!(
            drawn(tags.push("ot.png\nDone")),
            "</a/shot.png image/png>\nDone"
        );
        assert_eq!(drawn(tags.finish()), "");
    }

    #[test]
    fn a_code_span_cut_before_its_tag_is_still_one_tag() {
        for (chunks, expected) in [
            (["x ` ", "MEDIA:/a.png`\n"], "x </a.png image/png>\n"),
            (["  ` ", "MEDIA:/a.png`\n"], "</a.png image/png>"),
        ] {
            let mut tags = Tags::default();
            let mut blocks = tags.push(chunks[0]);
            blocks.extend(tags.push(chunks[1]));
            blocks.extend(tags.finish());
            assert_eq!(drawn(blocks), expected);
            assert_eq!(whole(&chunks.concat()), expected);
        }
    }

    #[test]
    fn a_file_is_served_as_media_only_when_its_bytes_may_be() {
        let served = |sniffed: &str| served_type(sniffed.into(), Some("audio/mpeg"));
        assert_eq!(served("image/png").as_deref(), Some("image/png"));
        assert_eq!(
            served("application/octet-stream").as_deref(),
            Some("audio/mpeg")
        );
        assert_eq!(served("text/plain"), None);
        assert_eq!(served("application/zip"), None);
    }

    proptest! {
        #[test]
        fn a_reply_reads_the_same_however_it_was_cut(
            parts in prop::collection::vec(prop::sample::select(vec![
                "MEDIA:", "MEDIA:/a.png`", "` ", "MED", "IA:", "/a.png", "/a b.pdf", "/n.txt", " ", "\n", "`", "```",
                "**", "\"", "_", ">", "é", "word", ".", "~~~",
            ]), 0..24),
            cuts in prop::collection::vec(1usize..6, 0..60),
        ) {
            let text = parts.concat();
            let mut tags = Tags::default();
            let mut blocks = Vec::new();
            let mut chars = text.chars().peekable();
            let mut cuts = cuts.into_iter();
            while chars.peek().is_some() {
                let chunk: String = chars.by_ref().take(cuts.next().unwrap_or(3)).collect();
                blocks.extend(tags.push(&chunk));
            }
            blocks.extend(tags.finish());
            prop_assert_eq!(drawn(blocks), whole(&text));
        }
    }
}
