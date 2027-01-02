//! What a file is, read from its first bytes rather than from its name.

use std::path::Path;

use tokio::io::AsyncReadExt;

/// How much of a file is read to tell what it is.
pub const SNIFF_BYTES: u64 = 8 * 1024;

/// The type of a file whose bytes start with `bytes`, read from its first [`SNIFF_BYTES`]: a
/// `text/` type for bytes that read as UTF-8 without a NUL, else the type a known signature
/// names, else `application/octet-stream`. `path` only picks `text/markdown` over `text/plain`.
pub fn media_type(bytes: &[u8], path: &Path) -> String {
    let head = &bytes[..bytes
        .len()
        .min(usize::try_from(SNIFF_BYTES).unwrap_or(usize::MAX))];
    if !reads_as_text(head) {
        // infer takes short ASCII magics (`BM`, `ID3`, `%PDF` anywhere in 1 KiB) that text
        // also starts with, so only bytes that are not text are matched.
        return match infer::get(head).map(|kind| kind.mime_type()) {
            Some("audio/m4a") => "audio/mp4",
            Some(named) => named,
            None => "application/octet-stream",
        }
        .to_string();
    }
    let markdown = path
        .extension()
        .and_then(|extension| extension.to_str())
        .is_some_and(|extension| extension.eq_ignore_ascii_case("md"));
    if markdown {
        "text/markdown"
    } else {
        "text/plain"
    }
    .to_string()
}

/// [`media_type`] of the file at `path`, reading its first [`SNIFF_BYTES`].
///
/// # Errors
///
/// When `path` is not a regular file, or cannot be opened or read.
pub async fn media_type_of(path: &Path) -> std::io::Result<String> {
    // Opening a FIFO or a device blocks, so only a regular file is opened.
    if !tokio::fs::metadata(path).await?.is_file() {
        return Err(std::io::ErrorKind::InvalidInput.into());
    }
    let mut head = Vec::new();
    tokio::fs::File::open(path)
        .await?
        .take(SNIFF_BYTES)
        .read_to_end(&mut head)
        .await?;
    Ok(media_type(&head, path))
}

/// Whether a file of `mime_type` opens in the file reader rather than as media.
pub fn is_text(mime_type: &str) -> bool {
    mime_type.starts_with("text/")
}

/// Whether a `uniji://file/` path serves a file of `mime_type`, as [`media_type`] reads it.
/// The protocol specification's *Files* page § Reading a file in a browsable root
pub fn is_served_by_path(mime_type: &str) -> bool {
    is_text(mime_type)
        || matches!(
            mime_type,
            "image/png" | "image/jpeg" | "image/gif" | "image/webp" | "application/pdf"
        )
}

/// A head cut inside a character still reads as text.
fn reads_as_text(head: &[u8]) -> bool {
    !head.contains(&0)
        && std::str::from_utf8(head).map_or_else(|error| error.error_len().is_none(), |_| true)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn type_of(head: &[u8], name: &str) -> String {
        media_type(head, Path::new(name))
    }

    #[test]
    fn the_bytes_decide_whatever_the_extension_says() {
        assert_eq!(type_of(b"\x89PNG\r\n\x1a\n", "a.txt"), "image/png");
        assert_eq!(
            type_of(b"%PDF-1.7\n%\xe2\xe3\xcf\xd3\n", "a.png"),
            "application/pdf"
        );
        assert_eq!(type_of(b"plain words", "a.png"), "text/plain");
    }

    #[test]
    fn utf8_without_a_nul_is_text_and_a_md_is_markdown() {
        assert_eq!(type_of("# é".as_bytes(), "a.md"), "text/markdown");
        assert_eq!(type_of(b"<html><body>", "a.html"), "text/plain");
        assert_eq!(type_of(b"", "empty"), "text/plain");
        assert_eq!(type_of(&"é".as_bytes()[..1], "cut.txt"), "text/plain");
    }

    #[test]
    fn text_that_starts_with_or_holds_a_signature_is_text() {
        for head in [
            &b"Notes on the %PDF-1.7 header"[..],
            b"BM is a bitmap's magic",
            b"ID3 tags, explained",
            b"SQLite format, explained",
            b"%!TEX program = lualatex",
            b"-----BEGIN PGP SIGNED MESSAGE-----",
            b"GIF89a, a history",
        ] {
            assert_eq!(type_of(head, "notes.md"), "text/markdown", "{head:?}");
        }
    }

    #[test]
    fn only_the_first_bytes_decide() {
        let mut long = vec![b'a'; usize::try_from(SNIFF_BYTES).expect("fits")];
        long.extend_from_slice(b"\0\xff");
        assert_eq!(type_of(&long, "a.log"), "text/plain");
    }

    #[test]
    fn bytes_no_signature_names_and_no_text_reads_are_octet_stream() {
        assert_eq!(type_of(b"\x00\x01\x02", "a.rs"), "application/octet-stream");
        assert_eq!(type_of(b"\xff\xfe\xfd", "a"), "application/octet-stream");
    }

    #[test]
    fn only_a_text_type_opens_the_reader() {
        assert!(is_text("text/markdown"));
        assert!(!is_text("image/png"));
        assert!(!is_text("application/octet-stream"));
    }

    #[test]
    fn a_path_serves_text_four_image_types_and_a_pdf_told_by_their_bytes() {
        for (head, name, mime_type) in [
            (&b"plain words"[..], "a.png", "text/plain"),
            (b"\x89PNG\r\n\x1a\n", "a.txt", "image/png"),
            (b"\xff\xd8\xff\xe0\0\x10JFIF", "a", "image/jpeg"),
            (b"GIF89a\x01\0\x01\0", "a", "image/gif"),
            (b"RIFF\x04\0\0\0WEBPVP8 ", "a", "image/webp"),
            (b"%PDF-1.7\n%\xe2\xe3\xcf\xd3\n", "a.png", "application/pdf"),
        ] {
            let read = type_of(head, name);
            assert_eq!(read, mime_type);
            assert!(is_served_by_path(&read), "{read}");
        }
        for head in [&b"PK\x03\x04\x14\0\0\0"[..], b"BM\0\0\0\0", b"\x00\x01\x02"] {
            let read = type_of(head, "a.png");
            assert!(!is_served_by_path(&read), "{read}");
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_fifo_is_refused_without_being_opened() {
        let dir = tempfile::tempdir().expect("temp dir");
        let fifo = dir.path().join("pipe.png");
        let made = std::process::Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .expect("mkfifo runs");
        assert!(made.success(), "mkfifo");

        let refused = media_type_of(&fifo).await.expect_err("not a regular file");

        assert_eq!(refused.kind(), std::io::ErrorKind::InvalidInput);
    }
}
