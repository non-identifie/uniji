//! Images an agent produced, as Paseo writes them into assistant text, and the
//! links Uniji carries for them.

use std::io::Cursor;
use std::path::{Path, PathBuf};

use data_encoding::BASE64URL_NOPAD;
use image::ImageReader;
use percent_encoding::percent_decode_str;
use serde_json::json;
use uniji_protocol::prompt::{ResourceLink, media_uri};

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Segment<'a> {
    Text(&'a str),
    Image { alt: String, path: PathBuf },
}

/// `home` is Paseo's host's, which need not be this process's.
pub(crate) fn split_images<'a>(
    text: &'a str,
    cwd: Option<&Path>,
    home: Option<&Path>,
) -> Vec<Segment<'a>> {
    let mut segments = Vec::new();
    let mut prose_from = 0;
    let mut cursor = 0;
    while let Some(found) = text[cursor..].find("![") {
        let start = cursor + found;
        let Some((alt, path, length)) = file_image_at(&text[start..], cwd, home) else {
            cursor = start + 2;
            continue;
        };
        if start > prose_from {
            segments.push(Segment::Text(&text[prose_from..start]));
        }
        segments.push(Segment::Image { alt, path });
        cursor = start + length;
        prose_from = cursor;
    }
    if prose_from < text.len() {
        segments.push(Segment::Text(&text[prose_from..]));
    }
    segments
}

/// Where an `![` that has not closed yet starts, or the end of `text`.
pub(crate) fn unfinished_image_at(text: &str) -> usize {
    const LONGEST_HELD: usize = 2048;
    if text.ends_with('!') {
        return text.len() - 1;
    }
    let Some(start) = text.rfind("![") else {
        return text.len();
    };
    let candidate = &text[start..];
    let open = candidate.len() <= LONGEST_HELD
        && !candidate.contains('\n')
        && match unescape_until(&candidate[2..], ']') {
            None => true,
            Some((_, alt_length)) => match &candidate[2 + alt_length..] {
                "" => true,
                rest => rest
                    .strip_prefix('(')
                    .is_some_and(|source| unescape_until(source, ')').is_none()),
            },
        };
    if open { start } else { text.len() }
}

fn file_image_at(
    markdown: &str,
    cwd: Option<&Path>,
    home: Option<&Path>,
) -> Option<(String, PathBuf, usize)> {
    let (alt, alt_length) = unescape_until(&markdown[2..], ']')?;
    let source_start = 2 + alt_length;
    let (source, source_length) = unescape_until(markdown[source_start..].strip_prefix('(')?, ')')?;
    let path = resolve_source(destination(&source), cwd, home)?;
    // The agent writes this text, so only an image file may become fetchable.
    (path.is_absolute() && mime_for(&path).starts_with("image/"))
        .then(|| (alt, path, source_start + 1 + source_length))
}

/// The destination of `![alt](<dest> "title")`, without its angle brackets or title.
fn destination(source: &str) -> &str {
    let source = source.trim();
    if let Some(bracketed) = source
        .strip_prefix('<')
        .and_then(|rest| rest.strip_suffix('>'))
    {
        return bracketed.trim();
    }
    let titled = source.strip_suffix(['"', '\'']).and_then(|rest| {
        let quote = source.chars().last()?;
        let open = rest.rfind(quote)?;
        rest[..open]
            .ends_with(char::is_whitespace)
            .then(|| rest[..open].trim_end())
    });
    titled.unwrap_or(source)
}

/// The sources Paseo's client reads as a host file (`assistant-image-source.ts`):
/// a `file://` URL, an absolute path, `~/…`, or a path relative to the session.
fn resolve_source(source: &str, cwd: Option<&Path>, home: Option<&Path>) -> Option<PathBuf> {
    if let Some(url_path) = source.strip_prefix("file://") {
        // Paseo escapes after percent-encoding: `provider-image-output.ts` `escapeMarkdownImageSource`
        let decoded = percent_decode_str(url_path).decode_utf8().ok()?;
        return Some(PathBuf::from(decoded.as_ref()));
    }
    if let Some(in_home) = source.strip_prefix("~/") {
        return home.map(|home| home.join(in_home));
    }
    let path = Path::new(source);
    if path.is_absolute() {
        return Some(path.to_path_buf());
    }
    if has_scheme(source) {
        return None;
    }
    cwd.map(|cwd| cwd.join(path))
}

fn has_scheme(source: &str) -> bool {
    source.split_once(':').is_some_and(|(scheme, _)| {
        scheme.starts_with(|char: char| char.is_ascii_alphabetic())
            && scheme
                .chars()
                .all(|char| char.is_ascii_alphanumeric() || "+-.".contains(char))
    })
}

fn unescape_until(text: &str, close: char) -> Option<(String, usize)> {
    let mut unescaped = String::new();
    let mut chars = text.char_indices();
    while let Some((at, char)) = chars.next() {
        match char {
            '\\' => unescaped.push(chars.next()?.1),
            '\n' => return None,
            char if char == close => return Some((unescaped, at + char.len_utf8())),
            char => unescaped.push(char),
        }
    }
    None
}

pub(crate) fn mime_for(path: &Path) -> &'static str {
    let extension = path
        .extension()
        .and_then(|extension| extension.to_str())
        .map(str::to_ascii_lowercase);
    match extension.as_deref() {
        Some("png") => "image/png",
        Some("jpg" | "jpeg") => "image/jpeg",
        Some("gif") => "image/gif",
        Some("webp") => "image/webp",
        Some("bmp") => "image/bmp",
        Some("tif" | "tiff") => "image/tiff",
        _ => "application/octet-stream",
    }
}

/// Derived from the path, not minted, so a link outlives a translator restart.
pub(crate) fn media_id_for(path: &Path) -> String {
    BASE64URL_NOPAD.encode(path.as_os_str().as_encoded_bytes())
}

pub(crate) fn dimensions(bytes: &[u8]) -> Option<(u32, u32)> {
    ImageReader::new(Cursor::new(bytes))
        .with_guessed_format()
        .ok()?
        .into_dimensions()
        .ok()
}

fn file_dimensions(path: &Path) -> Option<(u32, u32)> {
    ImageReader::open(path)
        .ok()?
        .with_guessed_format()
        .ok()?
        .into_dimensions()
        .ok()
}

pub(crate) fn link(
    name: &str,
    uri: String,
    mime_type: &str,
    size: Option<u64>,
    dimensions: Option<(u32, u32)>,
) -> ResourceLink {
    let meta = dimensions.and_then(|(width, height)| {
        json!({"sh.uniji/media": {"width": width, "height": height}})
            .as_object()
            .cloned()
    });
    ResourceLink::new(name, uri)
        .mime_type(mime_type.to_string())
        .size(size)
        .meta(meta)
}

pub(crate) fn agent_link(id: &str, alt: &str, path: &Path) -> ResourceLink {
    let name = path
        .file_name()
        .map_or_else(String::new, |name| name.to_string_lossy().into_owned());
    let size = std::fs::metadata(path).ok().map(|metadata| metadata.len());
    let dimensions = size.and_then(|_| file_dimensions(path));
    let link = link(&name, media_uri(id), mime_for(path), size, dimensions);
    if alt.is_empty() {
        link
    } else {
        link.title(alt.to_string())
    }
}

#[cfg(test)]
mod tests {
    use insta::assert_json_snapshot;

    use super::*;
    use crate::snapshot;

    fn image(alt: &str, path: &str) -> Segment<'static> {
        Segment::Image {
            alt: alt.to_string(),
            path: PathBuf::from(path),
        }
    }

    fn png(dir: &Path, name: &str, width: u32, height: u32) -> PathBuf {
        let path = dir.join(name);
        image::RgbImage::new(width, height)
            .save(&path)
            .expect("writes a png");
        path
    }

    fn png_bytes(width: u32, height: u32) -> Vec<u8> {
        let dir = tempfile::tempdir().expect("a temp dir");
        std::fs::read(png(dir.path(), "a.png", width, height)).expect("written")
    }

    #[test]
    fn dimensions_read_from_bytes() {
        assert_eq!(dimensions(&png_bytes(5, 4)), Some((5, 4)));
        assert_eq!(dimensions(b"not an image"), None);
    }

    fn split(text: &str) -> Vec<Segment<'_>> {
        split_images(text, Some(Path::new("/w")), None)
    }

    #[test]
    fn a_whole_item_is_one_image() {
        assert_eq!(
            split("![Image](file:///t/a.png)"),
            [image("Image", "/t/a.png")]
        );
    }

    #[test]
    fn an_image_inside_merged_prose_splits_three_ways() {
        assert_eq!(
            split("see ![Image](file:///t/a.png) done"),
            [
                Segment::Text("see "),
                image("Image", "/t/a.png"),
                Segment::Text(" done")
            ]
        );
    }

    #[test]
    fn percent_and_escapes_decode() {
        assert_eq!(
            split(r"![a\]b](file:///t/a%20b\).png)"),
            [image("a]b", "/t/a b).png")]
        );
    }

    #[test]
    fn an_absolute_path_is_an_image() {
        assert_eq!(
            split("before ![before](/t/before.png) and ![after](/t/after.png)"),
            [
                Segment::Text("before "),
                image("before", "/t/before.png"),
                Segment::Text(" and "),
                image("after", "/t/after.png"),
            ]
        );
    }

    #[test]
    fn a_relative_path_resolves_against_the_session() {
        assert_eq!(split("![a](shots/a.png)"), [image("a", "/w/shots/a.png")]);
        let text = "![a](shots/a.png)";
        assert_eq!(split_images(text, None, None), [Segment::Text(text)]);
    }

    #[test]
    fn a_home_path_resolves_against_home() {
        assert_eq!(
            resolve_source("~/a.png", None, Some(Path::new("/h"))),
            Some(PathBuf::from("/h/a.png"))
        );
        assert_eq!(resolve_source("~/a.png", None, None), None);
    }

    #[test]
    fn angle_brackets_and_titles_are_not_the_path() {
        assert_eq!(
            split(r#"![a](</t/a b.png>) ![b](/t/b.png "B") ![c](/t/c.png 'C')"#),
            [
                image("a", "/t/a b.png"),
                Segment::Text(" "),
                image("b", "/t/b.png"),
                Segment::Text(" "),
                image("c", "/t/c.png"),
            ]
        );
    }

    #[test]
    fn a_file_that_is_not_an_image_stays_text() {
        for text in [
            "![key](file:///Users/demo/a/.ssh/id_rsa)",
            "![key](/Users/demo/a/.ssh/id_rsa)",
            "![key](.env)",
        ] {
            assert_eq!(split(text), [Segment::Text(text)]);
        }
    }

    #[test]
    fn only_an_image_still_open_is_unfinished() {
        for (text, at) in [
            ("see ![a](/t/a.p", 4),
            ("see ![a", 4),
            ("see ![a]", 4),
            ("see !", 4),
            ("see ![a](/t/a.png) done", 23),
            ("see ![a] done", 13),
            ("see ![a\nb", 9),
            ("plain", 5),
        ] {
            assert_eq!(unfinished_image_at(text), at, "{text:?}");
        }
    }

    #[test]
    fn urls_and_plain_text_stay_text() {
        let text = "![x](https://e.com/a.png) ![d](data:image/png,x) and ![ unclosed";
        assert_eq!(split(text), [Segment::Text(text)]);
    }

    #[test]
    fn mime_follows_the_extension() {
        assert_eq!(mime_for(Path::new("/t/a.PNG")), "image/png");
        assert_eq!(mime_for(Path::new("/t/a.jpeg")), "image/jpeg");
        assert_eq!(mime_for(Path::new("/t/a")), "application/octet-stream");
    }

    #[test]
    fn a_media_id_is_the_same_for_the_same_path() {
        let id = media_id_for(Path::new("/t/a.png"));
        assert_eq!(id, "L3QvYS5wbmc");
        assert_eq!(id, media_id_for(Path::new("/t/a.png")));
        assert_ne!(id, media_id_for(Path::new("/t/b.png")));
    }

    #[test]
    fn a_present_file_gets_size_and_dimensions() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let path = png(dir.path(), "a.png", 3, 2);
        let size = std::fs::metadata(&path).expect("written").len();

        let link = agent_link("m1", "Image", &path);

        let mut body = serde_json::to_value(&link).expect("serialises");
        assert_eq!(body["size"], size);
        body["size"] = "[the file's length]".into();
        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(body);
    }

    #[test]
    fn a_missing_file_is_still_a_link() {
        let link = agent_link("m1", "", Path::new("/nonexistent/a.png"));

        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(link);
    }
}
