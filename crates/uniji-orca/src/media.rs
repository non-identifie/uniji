//! The images a journal names, as links, and their bytes read back from the host.
//! The Orca backend page § Media

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use uniji_protocol::entry::v2;
use uniji_protocol::envelope::{RpcError, TooLarge, TooLargeOf};
use uniji_protocol::prompt::{media_uri, upload_id};
use uniji_server::file_links::host_media_id;
use uniji_server::held::Uploads;
use uniji_server::upload::{decoded_size, extension_for, mime_for};

use crate::link::{Link, LinkError};

/// `AGENT_SESSION_ATTACHMENTS_DIR_NAME`: a path through it is read from the attachment store.
const STORE_DIR: &str = "agent-session-attachments";
/// `MAX_FILE_RANGE_READ_BYTES`, rounded down to whole base64 groups.
const RANGE_BYTES: u64 = 256 * 1024 / 3 * 3;
/// What one `files.readChatImage` reply holds: `previewableBinaryByteLimit` of the 4 MiB frame.
const CHAT_IMAGE_BYTES: u64 = (4 * 1024 * 1024 - 4 * 1024) / 4 * 3;
/// How Orca refuses a file over one reply, as the message of a `runtime_error`.
const TOO_LARGE: &str = "file_too_large";

/// The uploads this translator holds, and the `data:` images a journal carried inline.
#[derive(Debug, Clone, Default)]
pub(crate) struct Media(Arc<Held>);

#[derive(Debug, Default)]
struct Held {
    uploads: Uploads,
    inline: Mutex<Inline>,
}

/// The link each inline image was held as, by session and digest.
type Inline = HashMap<(String, [u8; 32]), v2::ContentBlock>;

impl Media {
    pub(crate) fn uploads(&self) -> &Uploads {
        &self.0.uploads
    }

    pub(crate) fn forget_session(&self, session_id: &str) {
        self.0.uploads.forget_session(session_id);
        self.inline_links()
            .retain(|(session, _), _| session != session_id);
    }

    fn inline_links(&self) -> MutexGuard<'_, Inline> {
        self.0.inline.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// What an `image-ref` block shows: a path's link, a URL as it came, and a `data:` URL's
    /// bytes held, since a transcript carries none.
    pub(crate) fn image(&self, session_id: &str, block: &Value) -> Option<v2::ContentBlock> {
        let alt = block["alt"].as_str().filter(|alt| !alt.is_empty());
        if let Some(path) = block["path"].as_str().filter(|path| !path.is_empty()) {
            return Some(path_link(path, alt));
        }
        let url = block["url"].as_str().filter(|url| !url.is_empty())?;
        if url.starts_with("data:") {
            return self.inline(session_id, url, alt);
        }
        // `fetch` serves any `uniji:` URI a transcript holds, so only this translator may mint one.
        if url
            .get(..6)
            .is_some_and(|scheme| scheme.eq_ignore_ascii_case("uniji:"))
        {
            return None;
        }
        let path = url.split(['?', '#']).next().unwrap_or(url);
        let mut link = v2::ResourceLink::new(alt.unwrap_or_else(|| leaf(path)), url);
        let mime_type = image_type(path);
        if mime_type.starts_with("image/") {
            link = link.mime_type(mime_type.to_string());
        }
        Some(v2::ContentBlock::ResourceLink(link))
    }

    fn inline(&self, session_id: &str, url: &str, alt: Option<&str>) -> Option<v2::ContentBlock> {
        let key = (
            session_id.to_string(),
            Sha256::digest(url.as_bytes()).into(),
        );
        let mut inline = self.inline_links();
        let cached = inline.get(&key);
        if let Some(link) = cached.filter(|link| holds(self.uploads(), link)) {
            return Some(link.clone());
        }
        let (mime_type, base64) = url.strip_prefix("data:")?.split_once(";base64,")?;
        data_encoding::BASE64.decode(base64.as_bytes()).ok()?;
        let name = format!("image.{}", extension_for(mime_type));
        let name = alt.unwrap_or(&name);
        let link = self
            .uploads()
            .keep_sent(session_id, name, mime_type, base64.to_string());
        let link: v2::ContentBlock = serde_json::from_value(link).ok()?;
        inline.insert(key, link.clone());
        Some(link)
    }
}

fn holds(uploads: &Uploads, block: &v2::ContentBlock) -> bool {
    matches!(block, v2::ContentBlock::ResourceLink(link)
        if upload_id(&link.uri).is_some_and(|id| uploads.holds(id)))
}

/// Orca's `IMAGE_FILE_MIME_TYPES` also serves SVG and ICO, which `mime_for` leaves untyped.
fn image_type(path: &str) -> &'static str {
    let extension = Path::new(path).extension().and_then(|it| it.to_str());
    match extension.map(str::to_ascii_lowercase).as_deref() {
        Some("svg") => "image/svg+xml",
        Some("ico") => "image/x-icon",
        _ => mime_for(Path::new(path)),
    }
}

fn leaf(path: &str) -> &str {
    path.rsplit(['/', '\\'])
        .find(|part| !part.is_empty())
        .unwrap_or("image")
}

pub(crate) fn path_link(path: &str, title: Option<&str>) -> v2::ContentBlock {
    let mime_type = image_type(path);
    // Orca also serves an image with no extension, whose type only a read tells.
    let mime_type = if mime_type.starts_with("image/") {
        mime_type
    } else {
        "image/png"
    };
    let mut link = v2::ResourceLink::new(leaf(path), media_uri(&host_media_id(Path::new(path))))
        .mime_type(mime_type.to_string());
    if let Some(title) = title {
        link = link.title(title.to_string());
    }
    v2::ContentBlock::ResourceLink(link)
}

/// The bytes and type of the image at `path`, at most `max` of them from the attachment store.
/// Another path is read under Orca's chat-image rule, in the session's workspace.
pub(crate) async fn read(
    link: &Link,
    workspace: Option<&str>,
    path: &str,
    uri: &str,
    max: u64,
) -> Result<(Vec<u8>, String), RpcError> {
    let stored = path.split(['/', '\\']).any(|part| part == STORE_DIR);
    let read = if stored {
        link.request("agentSessionAttachment.read", &json!({"path": path}))
            .await
    } else {
        let workspace = workspace.ok_or_else(|| RpcError::resource_not_found(uri))?;
        let params = json!({"worktree": format!("id:{workspace}"), "path": path});
        link.request("files.readChatImage", &params).await
    };
    match read {
        Ok(read) => {
            let bytes = bytes(&read["content"])?;
            let mime_type = read["mimeType"]
                .as_str()
                .map_or_else(|| image_type(path).to_string(), ToString::to_string);
            Ok((bytes, mime_type))
        }
        Err(LinkError::Refused(refused))
            if refused.code == TOO_LARGE || refused.message == TOO_LARGE =>
        {
            if stored {
                let bytes = ranges(link, path, uri, max).await?;
                Ok((bytes, image_type(path).to_string()))
            } else {
                Err(too_large(uri, CHAT_IMAGE_BYTES, None))
            }
        }
        Err(error) => Err(refusal(uri, &error)),
    }
}

/// A stored file over one reply, by `agentSessionAttachment.readTextChunk`, which reads any
/// committed store file. Every range is pinned to the first one's snapshot.
async fn ranges(link: &Link, path: &str, uri: &str, max: u64) -> Result<Vec<u8>, RpcError> {
    let chunk = async |params: Value| {
        link.request("agentSessionAttachment.readTextChunk", &params)
            .await
            .map_err(|error| refusal(uri, &error))
    };
    let probe = chunk(json!({"path": path, "offset": 0, "length": 1})).await?;
    let size = probe["size"]
        .as_u64()
        .ok_or_else(|| failed("Orca sized no attachment"))?;
    if size > max {
        return Err(too_large(uri, max, Some(size)));
    }
    let mut held = Vec::new();
    loop {
        let offset = u64::try_from(held.len()).unwrap_or(u64::MAX);
        if offset >= size {
            return Ok(held);
        }
        let params = json!({"path": path, "offset": offset, "length": RANGE_BYTES,
            "expectedSnapshot": probe["snapshot"]});
        let part = bytes(&chunk(params).await?["contentBase64"])?;
        held.extend(part);
    }
}

fn bytes(base64: &Value) -> Result<Vec<u8>, RpcError> {
    base64
        .as_str()
        .filter(|base64| decoded_size(base64) > 0)
        .and_then(|base64| data_encoding::BASE64.decode(base64.as_bytes()).ok())
        .ok_or_else(|| failed("Orca answered a file with no bytes"))
}

fn failed(message: &str) -> RpcError {
    RpcError::agent_failed(message, None)
}

/// A refusal of the read itself says the file is not there to give; a lost link says nothing.
pub(crate) fn refusal(uri: &str, error: &LinkError) -> RpcError {
    match error {
        LinkError::Refused(refused) if refused.code != "closed" => {
            tracing::debug!(uri, %refused, "Orca would not read a file");
            RpcError::resource_not_found(uri)
        }
        _ => RpcError::agent_failed(error.to_string(), None),
    }
}

fn too_large(uri: &str, limit: u64, size: Option<u64>) -> RpcError {
    RpcError::too_large(
        &TooLarge {
            what: TooLargeOf::Fetch,
            limit,
            size,
            name: None,
        },
        format!("{uri} is over the {limit} bytes a fetch returns"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_data_url_whose_upload_was_dropped_is_held_again() {
        let media = Media::default();
        let block = json!({"type": "image-ref", "url": "data:image/png;base64,aGVsbG8="});
        let uri = || match media.image("s", &block) {
            Some(v2::ContentBlock::ResourceLink(link)) => link.uri.clone(),
            other => panic!("not a link: {other:?}"),
        };
        let first = uri();
        assert_eq!(uri(), first);

        media.uploads().forget_session("s");

        let link = uri();
        assert!(upload_id(&link).is_some_and(|id| media.uploads().holds(id)));
    }
}
