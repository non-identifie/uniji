//! What a server does with `_sh.uniji/file/upload`, whatever backs it.

use std::path::Path;

use percent_encoding::percent_decode_str;
use serde_json::{Value, json};
use uniji_protocol::envelope::{RpcError, TooLarge, TooLargeOf};
use uniji_protocol::file::UploadFileRequest;
use uniji_protocol::initialize::{
    AgentCapabilities, CapabilitiesExt, FetchCapability, UploadCapability,
};
use uniji_protocol::meta::key;
use uniji_protocol::prompt::ResourceLink;
use uniji_protocol::prompt::{ContentBlock, upload_uri};

/// A backend's Claude provider drops any other type without a word.
pub(crate) const IMAGE_TYPES: [&str; 4] = ["image/jpeg", "image/png", "image/gif", "image/webp"];

/// What `initialize` advertises as `upload.maxSize`: 32 MiB, whose base64 fits the
/// 64 MiB message limit.
pub const MAX_UPLOAD: u64 = 32 * 1024 * 1024;

/// Declares upload and fetch at [`MAX_UPLOAD`], and, on a server with a browsable root,
/// directories and fetching by path.
pub fn declare_files(capabilities: &mut AgentCapabilities, browsable: bool) {
    capabilities.declare(
        key::UPLOAD,
        json!(UploadCapability {
            max_size: MAX_UPLOAD
        }),
    );
    let fetch = FetchCapability::links(MAX_UPLOAD);
    if browsable {
        capabilities.declare(key::DIRECTORIES, json!({}));
        capabilities.declare(key::FETCH, json!(fetch.with_paths()));
    } else {
        capabilities.declare(key::FETCH, json!(fetch));
    }
}

/// Admits an image whose type the agent takes. `what` names the image to the person who sent
/// it: a file name, or "an image".
///
/// # Errors
///
/// An `unsupportedContent` refusal naming the types taken, for any other type.
pub fn check_image_type(what: &str, mime_type: &str) -> Result<(), RpcError> {
    if IMAGE_TYPES.contains(&mime_type) {
        return Ok(());
    }
    Err(RpcError::unsupported_content(
        format!("{what} is {mime_type}; this session's agent takes JPEG, PNG, GIF or WebP"),
        None,
        Some(mime_type),
        None,
    ))
}

/// A bare `type/subtype`, each an RFC 6838 restricted name, since the type an
/// upload is kept with is served back on every fetch of it.
/// <https://www.rfc-editor.org/rfc/rfc6838#section-4.2>
fn check_mime_type(mime_type: &str) -> Result<(), RpcError> {
    let restricted_name = |name: &str| {
        let mut bytes = name.bytes();
        name.len() <= 127
            && bytes
                .next()
                .is_some_and(|first| first.is_ascii_alphanumeric())
            && bytes.all(|byte| byte.is_ascii_alphanumeric() || b"!#$&-^_.+".contains(&byte))
    };
    match mime_type.split_once('/') {
        Some((kind, subtype)) if restricted_name(kind) && restricted_name(subtype) => Ok(()),
        _ => Err(RpcError::invalid_params(format!(
            "mimeType {mime_type:?} is not a type/subtype"
        ))),
    }
}

/// The file extension an image type is stored under, `bin` for any other type.
#[must_use]
pub fn extension_for(mime_type: &str) -> &'static str {
    match mime_type {
        "image/png" => "png",
        "image/jpeg" => "jpg",
        "image/gif" => "gif",
        "image/webp" => "webp",
        "audio/wav" | "audio/x-wav" => "wav",
        "audio/mpeg" => "mp3",
        "audio/ogg" => "ogg",
        "audio/webm" => "webm",
        "audio/mp4" => "m4a",
        "audio/flac" => "flac",
        _ => "bin",
    }
}

/// A file's type, from its extension; `application/octet-stream` for one not listed.
#[must_use]
pub fn mime_for(path: &Path) -> &'static str {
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
        Some("pdf") => "application/pdf",
        _ => "application/octet-stream",
    }
}

/// What `base64` decodes to, without decoding it.
#[must_use]
pub fn decoded_size(base64: &str) -> u64 {
    let length = u64::try_from(base64.len()).unwrap_or(u64::MAX);
    let padding = u64::try_from(
        base64
            .bytes()
            .rev()
            .take_while(|byte| *byte == b'=')
            .count(),
    )
    .unwrap_or(0);
    (length / 4 * 3).saturating_sub(padding)
}

/// The bytes an upload carries, at most `max_size` of them.
///
/// # Errors
///
/// `invalidParams` when the type is not a bare `type/subtype` or the data is not base64, and a
/// `tooLarge` refusal when it decodes to more than `max_size` bytes.
pub fn decode_upload(upload: &UploadFileRequest, max_size: u64) -> Result<Vec<u8>, RpcError> {
    check_mime_type(&upload.mime_type)?;
    let bytes = data_encoding::BASE64
        .decode(upload.data.as_bytes())
        .map_err(|error| RpcError::invalid_params(format!("data is not base64: {error}")))?;
    let size = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
    if size > max_size {
        return Err(RpcError::too_large(
            &TooLarge {
                what: TooLargeOf::Upload,
                limit: max_size,
                size: Some(size),
                name: Some(upload.name.clone()),
            },
            format!(
                "{} is {size} bytes, over the {max_size} an upload may be",
                upload.name
            ),
        ));
    }
    Ok(bytes)
}

/// What `_sh.uniji/file/upload` answers: a `resource_link` block naming upload `id`, which a
/// prompt carries as is.
#[must_use]
pub fn uploaded_link(name: &str, mime_type: &str, size: usize, id: &str) -> Value {
    let link = ResourceLink::new(name, upload_uri(id))
        .mime_type(mime_type.to_string())
        .size(u64::try_from(size).ok());
    serde_json::to_value(ContentBlock::ResourceLink(link)).unwrap_or(Value::Null)
}

/// The bytes an ACP `image`, `audio` or blob `resource` block carries inline, which a
/// transcript holds as a link instead (the protocol specification's *Transcript* page, § Media).
#[derive(Debug, PartialEq, Eq)]
pub struct InlineMedia {
    /// Base64, as ACP carries it.
    pub data: String,
    /// `application/octet-stream` for a blob that names no type.
    pub mime_type: String,
    /// The link's name: `image.<ext>`, `audio.<ext>`, or a blob's URI segment.
    pub name: String,
}

/// `None` for a block that carries no bytes, a text resource among them.
#[must_use]
pub fn inline_media(block: &Value) -> Option<InlineMedia> {
    let text_at = |pointer: &str| block.pointer(pointer).and_then(Value::as_str);
    match text_at("/type")? {
        kind @ ("image" | "audio") => {
            let mime_type = text_at("/mimeType")?;
            Some(InlineMedia {
                data: text_at("/data")?.to_string(),
                mime_type: mime_type.to_string(),
                name: format!("{kind}.{}", extension_for(mime_type)),
            })
        }
        "resource" => {
            let data = text_at("/resource/blob")?;
            let mime_type = text_at("/resource/mimeType").unwrap_or("application/octet-stream");
            let name = text_at("/resource/uri")
                .and_then(blob_name)
                .unwrap_or_else(|| format!("resource.{}", extension_for(mime_type)));
            Some(InlineMedia {
                data: data.to_string(),
                mime_type: mime_type.to_string(),
                name,
            })
        }
        _ => None,
    }
}

/// The media blocks of an agent's `session/update` params, in its content and a compaction's
/// summary. A block whose bytes are not base64 is left out.
pub fn update_media(params: &mut Value) -> Vec<(&mut Value, InlineMedia)> {
    let Some(update) = params.get_mut("update").and_then(Value::as_object_mut) else {
        return Vec::new();
    };
    let mut blocks: Vec<&mut Value> = Vec::new();
    for (key, value) in update.iter_mut() {
        match (key.as_str(), value) {
            ("content", Value::Array(items)) => {
                blocks.extend(items.iter_mut().filter_map(|item| item.get_mut("content")));
            }
            ("content", block) => blocks.push(block),
            ("summary", Value::Array(summary)) => blocks.extend(summary.iter_mut()),
            _ => {}
        }
    }
    blocks
        .into_iter()
        .filter_map(|block| {
            let media = inline_media(block)?;
            data_encoding::BASE64.decode(media.data.as_bytes()).ok()?;
            Some((block, media))
        })
        .collect()
}

/// A client may save under a link's name, so a segment that could leave a directory is refused.
fn blob_name(uri: &str) -> Option<String> {
    if uri
        .get(..5)
        .is_some_and(|scheme| scheme.eq_ignore_ascii_case("data:"))
    {
        return None;
    }
    let reference = uri.split(['?', '#']).next()?;
    let path = match reference.split_once("://") {
        Some((_, after_scheme)) => after_scheme.split_once('/')?.1,
        None => reference,
    };
    let decoded = percent_decode_str(path.rsplit('/').next()?)
        .decode_utf8()
        .ok()?;
    let unsafe_char = |c: char| matches!(c, '/' | '\\' | ':') || c.is_control();
    (!decoded.is_empty() && decoded != "." && decoded != ".." && !decoded.contains(unsafe_char))
        .then(|| decoded.into_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn blob(uri: &str) -> Value {
        serde_json::json!({"type": "resource", "resource": {"uri": uri, "blob": "AAAA"}})
    }

    #[test]
    fn a_blob_is_named_after_its_uri_unless_the_name_could_leave_a_directory() {
        let name = |uri: &str| inline_media(&blob(uri)).map(|media| media.name);
        assert_eq!(name("file:///t/a%20b.pdf").as_deref(), Some("a b.pdf"));
        assert_eq!(name("https://h/a.pdf?sig=x#p").as_deref(), Some("a.pdf"));
        for uri in [
            "file:///t/..%2F..%2Fetc%2Fpasswd",
            "file:///t/a%0Ab",
            "file:///t/..",
            "mem://",
            "file:///t/",
            "data:application/pdf;base64,AA/BB",
            "DATA:application/pdf;base64,AA/BB",
            "https://example.org",
            "https://example.org?f=a.pdf",
        ] {
            assert_eq!(name(uri).as_deref(), Some("resource.bin"), "{uri}");
        }
    }

    #[test]
    fn audio_and_images_carry_bytes_and_a_text_resource_does_not() {
        let audio = serde_json::json!({"type": "audio", "data": "AAAA", "mimeType": "audio/wav"});
        assert_eq!(
            inline_media(&audio),
            Some(InlineMedia {
                data: "AAAA".to_string(),
                mime_type: "audio/wav".to_string(),
                name: "audio.wav".to_string(),
            })
        );
        let text = serde_json::json!({"type": "resource", "resource": {"uri": "file:///a.rs", "text": "x"}});
        assert_eq!(inline_media(&text), None);
        assert_eq!(
            inline_media(&serde_json::json!({"type": "text", "text": "x"})),
            None
        );
    }

    #[test]
    fn a_file_at_the_limit_fits_in_one_message_once_encoded() {
        let encoded = usize::try_from(MAX_UPLOAD.div_ceil(3) * 4).expect("fits a usize");
        let room_for_the_rest = 1024 * 1024;
        assert!(encoded + room_for_the_rest <= crate::transport::MAX_MESSAGE);
    }

    #[test]
    fn a_type_is_read_from_the_extension_whatever_its_case() {
        assert_eq!(mime_for(Path::new("/t/a.PNG")), "image/png");
        assert_eq!(mime_for(Path::new("/t/a.jpeg")), "image/jpeg");
        assert_eq!(mime_for(Path::new("/t/a.pdf")), "application/pdf");
        assert_eq!(mime_for(Path::new("/t/a")), "application/octet-stream");
    }

    #[test]
    fn a_decoded_size_counts_the_padding() {
        for bytes in [0, 1, 2, 3, 4, 5] {
            let encoded = data_encoding::BASE64.encode(&vec![7; bytes]);
            assert_eq!(decoded_size(&encoded), u64::try_from(bytes).expect("small"));
        }
    }

    fn upload_of(data: &str) -> UploadFileRequest {
        UploadFileRequest {
            session_id: "a1".to_string(),
            name: "a.txt".to_string(),
            mime_type: "text/plain".to_string(),
            data: data.to_string(),
        }
    }

    #[test]
    fn an_upload_answers_a_block_a_prompt_takes_as_is() {
        let answer = uploaded_link("a.txt", "text/plain", 3, "u1");
        assert_eq!(answer["type"], "resource_link");
        let block: ContentBlock = serde_json::from_value(answer).expect("a content block");
        let ContentBlock::ResourceLink(link) = block else {
            panic!("a resource link");
        };
        assert_eq!(link.uri, upload_uri("u1"));
        assert_eq!(link.size, Some(3));
        assert_eq!(
            link.mime_type.as_ref().map(AsRef::as_ref),
            Some("text/plain")
        );
    }

    #[test]
    fn an_upload_decodes_its_base64() {
        assert_eq!(decode_upload(&upload_of("aGkh"), 3), Ok(b"hi!".to_vec()));
    }

    #[test]
    fn an_upload_over_the_limit_is_refused() {
        assert!(decode_upload(&upload_of("aGkh"), 2).is_err());
    }

    #[test]
    fn a_mime_type_is_a_bare_type_and_subtype() {
        for good in [
            "text/plain",
            "image/svg+xml",
            "application/vnd.ms-excel",
            "a/b",
        ] {
            assert_eq!(check_mime_type(good), Ok(()), "{good}");
        }
        for bad in [
            "",
            "text",
            "text/",
            "/plain",
            "text/plain; charset=utf-8",
            "text/plain/x",
            "text/html\r\nx: y",
            "-text/plain",
            "tëxt/plain",
        ] {
            assert!(check_mime_type(bad).is_err(), "{bad:?}");
        }
        assert!(check_mime_type(&format!("text/{}", "a".repeat(128))).is_err());
    }

    #[test]
    fn an_upload_with_a_malformed_type_is_refused() {
        let mut upload = upload_of("aGkh");
        upload.mime_type = "text/plain; charset=utf-8".to_string();
        assert!(decode_upload(&upload, MAX_UPLOAD).is_err());
    }

    #[test]
    fn undecodable_data_is_refused() {
        assert!(decode_upload(&upload_of("not base64!"), MAX_UPLOAD).is_err());
    }

    mod properties {
        use proptest::prelude::*;
        use uniji_protocol::envelope::error_code;

        use super::*;

        proptest! {
            #[test]
            fn a_decoded_size_is_the_byte_count_of_any_valid_base64(
                bytes in prop::collection::vec(any::<u8>(), 0..512),
            ) {
                let encoded = data_encoding::BASE64.encode(&bytes);
                prop_assert_eq!(decoded_size(&encoded), u64::try_from(bytes.len()).unwrap());
            }

            #[test]
            fn an_upload_is_refused_exactly_when_it_is_over_the_limit(
                bytes in prop::collection::vec(any::<u8>(), 0..512),
                max_size in 0_u64..600,
            ) {
                let upload = upload_of(&data_encoding::BASE64.encode(&bytes));
                let size = u64::try_from(bytes.len()).unwrap();
                match decode_upload(&upload, max_size) {
                    Ok(decoded) => {
                        prop_assert!(size <= max_size);
                        prop_assert_eq!(decoded, bytes);
                    }
                    Err(refused) => {
                        prop_assert!(size > max_size);
                        prop_assert_eq!(refused.reason(), Some("tooLarge"));
                    }
                }
            }

            #[test]
            fn arbitrary_data_only_fails_with_invalid_params(data in any::<String>()) {
                if let Err(refused) = decode_upload(&upload_of(&data), MAX_UPLOAD) {
                    prop_assert_eq!(refused.code, error_code::INVALID_PARAMS);
                }
            }
        }
    }
}
