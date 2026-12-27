//! A prompt's uploads and images as an AHP message's attachments, and a message's attachments as
//! the links a transcript shows.

use std::sync::Arc;

use ahp_types::state::{MessageAttachment, MessageEmbeddedResourceAttachment};
use serde_json::json;
use uniji_protocol::entry::v2;
use uniji_protocol::envelope::RpcError;
use uniji_protocol::prompt::{ContentBlock, upload_id};
use uniji_server::held::Uploads;
use uniji_server::upload::{decoded_size, extension_for, uploaded_link};

pub(crate) type Store = Arc<Uploads>;

/// Names the upload an attachment carried, so its echo links the upload rather than a copy.
const UPLOAD: &str = "sh.uniji/upload";

/// What `prompt` attaches, in its order, with the ids of the uploads among them.
///
/// # Errors
///
/// `uploadGone` for an upload already carried, another session's, or no longer held.
pub(crate) fn attachments(
    uploads: &Uploads,
    session_id: &str,
    prompt: &[ContentBlock],
) -> Result<(Vec<MessageAttachment>, Vec<String>), RpcError> {
    let mut files = uploads.prompt_files(session_id, prompt)?;
    let mut attached = Vec::new();
    let mut ids = Vec::new();
    let mut images = 0;
    for block in prompt {
        match block {
            ContentBlock::ResourceLink(link) => {
                let Some(id) = upload_id(&link.uri) else {
                    continue;
                };
                let Some(file) = files.take(id) else {
                    continue;
                };
                let mut meta = serde_json::Map::new();
                meta.insert(UPLOAD.to_string(), json!(id));
                attached.push(embedded(
                    link.name.clone(),
                    file.mime_type,
                    file.base64,
                    Some(meta),
                ));
                ids.push(id.to_string());
            }
            ContentBlock::Image(image) => {
                images += 1;
                let mime_type = image.mime_type.to_string();
                let label = format!("image-{images}.{}", extension_for(&mime_type));
                attached.push(embedded(label, mime_type, image.data.clone(), None));
            }
            _ => {}
        }
    }
    Ok((attached, ids))
}

fn embedded(
    label: String,
    content_type: String,
    data: String,
    meta: Option<serde_json::Map<String, serde_json::Value>>,
) -> MessageAttachment {
    let display_kind = if content_type.starts_with("image/") {
        "image"
    } else {
        "document"
    };
    MessageAttachment::EmbeddedResource(MessageEmbeddedResourceAttachment {
        label,
        range: None,
        display_kind: Some(display_kind.to_string()),
        meta,
        data,
        content_type,
        selection: None,
        extra: serde_json::Map::new(),
    })
}

/// The links a person's message shows for `attachments`: an upload this store still holds by its
/// own link, any other bytes held anew, and a reference by the address it names.
pub(crate) fn links(
    uploads: &Uploads,
    session_id: &str,
    attachments: &[MessageAttachment],
) -> Vec<v2::ContentBlock> {
    attachments
        .iter()
        .filter_map(|attachment| match attachment {
            MessageAttachment::EmbeddedResource(embedded) => {
                let held = embedded
                    .meta
                    .as_ref()
                    .and_then(|meta| meta.get(UPLOAD)?.as_str())
                    .filter(|id| uploads.holds(id));
                let link = match held {
                    Some(id) => {
                        let size = usize::try_from(decoded_size(&embedded.data)).ok()?;
                        uploaded_link(&embedded.label, &embedded.content_type, size, id)
                    }
                    None => uploads.keep_sent(
                        session_id,
                        &embedded.label,
                        &embedded.content_type,
                        embedded.data.clone(),
                    ),
                };
                serde_json::from_value(link).ok()
            }
            MessageAttachment::Resource(resource) => Some(v2::ContentBlock::ResourceLink(
                v2::ResourceLink::new(resource.label.clone(), resource.uri.clone()),
            )),
            _ => None,
        })
        .collect()
}
