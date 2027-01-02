//! What a server does with `_sh.uniji/file/fetch`, whatever backs it.

use crate::backend::encoded;
use crate::file_links::{DEADLINE, FileLookup, markdown_file_links};
use std::io::Cursor;

use image::{ImageFormat, ImageReader, Limits};
use uniji_protocol::envelope::{RpcError, TooLarge, TooLargeOf};
use uniji_protocol::file::PreviewSize;
use uniji_protocol::file_link::{FileLink, set_blob_links};
use uniji_protocol::prompt::BlobResourceContents;

/// The widest or tallest image a preview is drawn from.
const MAX_PREVIEW_SIDE: u32 = 16_384;

/// What decoding a preview's source may allocate: one 8192 × 8192 RGBA frame.
const MAX_PREVIEW_ALLOC: u64 = 256 * 1024 * 1024;

/// The answer to a fetch of `uri`, whose bytes the server already holds.
///
/// # Errors
///
/// For a preview: `noPreview` when the file is not an image or does not decode within the
/// limits, `invalidParams` for a zero width or height.
pub fn blob(
    uri: &str,
    bytes: Vec<u8>,
    mime_type: String,
    preview: Option<PreviewSize>,
) -> Result<BlobResourceContents, RpcError> {
    let (bytes, mime_type) = match preview {
        Some(size) => self::preview(&bytes, &mime_type, size)?,
        None => (bytes, mime_type),
    };
    Ok(BlobResourceContents::new(data_encoding::BASE64.encode(&bytes), uri).mime_type(mime_type))
}

/// [`blob`], drawn off the async runtime, carrying `links`: a text file's answer.
///
/// # Errors
///
/// What [`blob`] refuses, and an internal error when the drawing task fails.
pub async fn linked(
    uri: &str,
    bytes: Vec<u8>,
    mime_type: String,
    preview: Option<PreviewSize>,
    links: &[FileLink],
) -> Result<serde_json::Value, RpcError> {
    let owned = uri.to_string();
    let mut drawn = tokio::task::spawn_blocking(move || blob(&owned, bytes, mime_type, preview))
        .await
        .map_err(|error| RpcError::internal_error(error.to_string()))??;
    set_blob_links(&mut drawn, links);
    encoded(&drawn)
}

/// [`linked`] for a text file, with the links `lookup` resolves when it is Markdown fetched whole.
///
/// # Errors
///
/// What [`linked`] refuses.
pub async fn text<L: FileLookup + Send>(
    uri: &str,
    bytes: Vec<u8>,
    mime_type: String,
    preview: Option<PreviewSize>,
    lookup: &mut L,
) -> Result<serde_json::Value, RpcError> {
    let links = match (preview, std::str::from_utf8(&bytes)) {
        (None, Ok(text)) if mime_type == "text/markdown" => {
            markdown_file_links(text, lookup, DEADLINE).await
        }
        _ => Vec::new(),
    };
    linked(uri, bytes, mime_type, preview, &links).await
}

/// A whole fetch past the advertised `maxSize` is refused, as a preview is not.
///
/// # Errors
///
/// A `tooLarge` refusal when `size` is over `max_size`.
pub fn within(uri: &str, size: u64, max_size: u64) -> Result<(), RpcError> {
    if size > max_size {
        return Err(RpcError::too_large(
            &TooLarge {
                what: TooLargeOf::Fetch,
                limit: max_size,
                size: Some(size),
                name: None,
            },
            format!("{uri} is {size} bytes, over the {max_size} a fetch returns"),
        ));
    }
    Ok(())
}

pub(crate) fn preview(
    bytes: &[u8],
    mime_type: &str,
    size: PreviewSize,
) -> Result<(Vec<u8>, String), RpcError> {
    if !mime_type.starts_with("image/") {
        return Err(RpcError::no_preview(format!("no preview for {mime_type}")));
    }
    if size.width == 0 || size.height == 0 {
        return Err(RpcError::invalid_params(
            "a preview needs a width and a height",
        ));
    }
    let image = decode_bounded(bytes).map_err(|error| RpcError::no_preview(error.to_string()))?;
    if image.width() <= size.width && image.height() <= size.height {
        return Ok((bytes.to_vec(), mime_type.to_string()));
    }
    let mut png = Vec::new();
    image
        .thumbnail(size.width, size.height)
        .write_to(&mut Cursor::new(&mut png), ImageFormat::Png)
        .map_err(|error| RpcError::internal_error(error.to_string()))?;
    Ok((png, "image/png".into()))
}

fn decode_bounded(bytes: &[u8]) -> image::ImageResult<image::DynamicImage> {
    let mut reader = ImageReader::new(Cursor::new(bytes)).with_guessed_format()?;
    let mut limits = Limits::default();
    limits.max_image_width = Some(MAX_PREVIEW_SIDE);
    limits.max_image_height = Some(MAX_PREVIEW_SIDE);
    limits.max_alloc = Some(MAX_PREVIEW_ALLOC);
    reader.limits(limits);
    reader.decode()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn png_bytes(width: u32, height: u32) -> Vec<u8> {
        let mut bytes = Vec::new();
        image::RgbImage::new(width, height)
            .write_to(&mut Cursor::new(&mut bytes), ImageFormat::Png)
            .expect("encodes a png");
        bytes
    }

    #[test]
    fn a_preview_fits_inside_and_keeps_aspect() {
        let (still, mime) = preview(
            &png_bytes(400, 200),
            "image/png",
            PreviewSize {
                width: 100,
                height: 100,
            },
        )
        .expect("previewed");
        assert_eq!(mime, "image/png");
        let decoded = image::load_from_memory(&still).expect("a png");
        assert_eq!((decoded.width(), decoded.height()), (100, 50));
    }

    #[test]
    fn a_small_image_is_returned_as_is() {
        let original = png_bytes(4, 4);
        let size = PreviewSize {
            width: 64,
            height: 64,
        };
        let (still, mime) = preview(&original, "image/png", size).expect("previewed");
        assert_eq!(still, original);
        assert_eq!(mime, "image/png");
    }

    #[test]
    fn a_whole_fetch_past_the_max_size_is_refused() {
        assert!(within("uniji://upload/u1", 8, 8).is_ok());
        let refused = within("uniji://upload/u1", 9, 8).expect_err("over");
        assert_eq!(
            refused.code,
            uniji_protocol::envelope::error_code::INVALID_PARAMS
        );
        assert_eq!(refused.reason(), Some("tooLarge"));
    }

    /// A PNG whose header claims `width` × `height`, over an image data chunk of
    /// one pixel: decoded at its word, it would ask for the whole frame.
    fn png_claiming(width: u32, height: u32) -> Vec<u8> {
        let mut bytes = png_bytes(1, 1);
        let ihdr = 8 + 4 + 4;
        bytes[ihdr..ihdr + 4].copy_from_slice(&width.to_be_bytes());
        bytes[ihdr + 4..ihdr + 8].copy_from_slice(&height.to_be_bytes());
        let crc = crc32(&bytes[ihdr - 4..ihdr + 13]);
        bytes[ihdr + 13..ihdr + 17].copy_from_slice(&crc.to_be_bytes());
        bytes
    }

    fn crc32(bytes: &[u8]) -> u32 {
        let mut crc = !0_u32;
        for byte in bytes {
            crc ^= u32::from(*byte);
            for _ in 0..8 {
                crc = if crc & 1 == 1 {
                    (crc >> 1) ^ 0xEDB8_8320
                } else {
                    crc >> 1
                };
            }
        }
        !crc
    }

    #[test]
    fn a_decompression_bomb_gets_no_preview() {
        let size = PreviewSize {
            width: 64,
            height: 64,
        };
        for (width, height) in [
            (50_000, 50_000),
            (MAX_PREVIEW_SIDE + 1, 1),
            (12_000, 12_000),
        ] {
            let refused = preview(&png_claiming(width, height), "image/png", size)
                .expect_err("over the decode limits");
            assert_eq!(refused.reason(), Some("noPreview"), "{width} × {height}");
            assert!(
                refused.message.contains("limit"),
                "refused by the limits, not by the missing data: {}",
                refused.message
            );
        }
    }

    #[test]
    fn only_an_image_has_a_preview() {
        let size = PreviewSize {
            width: 64,
            height: 64,
        };
        let refused = preview(b"....", "video/mp4", size).expect_err("not an image");
        assert_eq!(refused.reason(), Some("noPreview"));
    }
}
