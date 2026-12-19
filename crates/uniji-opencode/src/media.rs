//! Files in a prompt, and media in what `OpenCode` stored, held as uploads the transcript links to.
//! The `OpenCode` backend page § Media

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use uniji_protocol::envelope::{RpcError, TooLarge, TooLargeOf};
use uniji_protocol::prompt::{ContentBlock, upload_id};
use uniji_server::held::Uploads;
use uniji_server::upload::{decoded_size, extension_for};

/// What `OpenCode` takes in one file (`MAX_ATTACHMENT_BYTES`, `packages/core/src/session/prompt.ts`).
pub(crate) const MAX_FILE: u64 = 20 * 1024 * 1024;

/// The uploads this translator holds, shared by every session it follows.
#[derive(Clone, Default)]
pub(crate) struct Held(Arc<Mutex<Uploads>>);

impl Held {
    pub(crate) fn lock(&self) -> MutexGuard<'_, Uploads> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// A file as a `data:` URI, which `OpenCode`'s prompt route takes for any type and sniffs the type of.
fn data_uri(mime_type: &str, base64: &str) -> String {
    format!("data:{mime_type};base64,{base64}")
}

fn parse_data_uri(uri: &str) -> Option<(&str, &str)> {
    let (mime_type, base64) = uri.strip_prefix("data:")?.split_once(";base64,")?;
    Some((mime_type, base64))
}

pub(crate) fn check_size(name: &str, base64: &str) -> Result<(), RpcError> {
    let size = decoded_size(base64);
    if size <= MAX_FILE {
        return Ok(());
    }
    Err(RpcError::too_large(
        &TooLarge {
            what: TooLargeOf::Upload,
            limit: MAX_FILE,
            size: Some(size),
            name: Some(name.to_string()),
        },
        format!("{name} is {size} bytes, over the {MAX_FILE} OpenCode takes in a file"),
    ))
}

fn block<T: DeserializeOwned>(link: Value) -> Option<T> {
    serde_json::from_value(link).ok()
}

enum Kept {
    Inline {
        name: String,
        mime_type: String,
        base64: String,
    },
    Upload {
        id: String,
        link: Box<ContentBlock>,
    },
}

/// What a prompt sends as `files`, and what its transcript entry links once `OpenCode` took it.
pub(crate) struct Outgoing {
    pub files: Vec<Value>,
    kept: Vec<Kept>,
}

impl Outgoing {
    /// Refuses a file over the limit and an upload no longer held, before anything is sent.
    pub(crate) fn of(
        held: &Held,
        session_id: &str,
        prompt: &[ContentBlock],
    ) -> Result<Self, RpcError> {
        let uploads = held.lock();
        let mut files = Vec::new();
        let mut kept: Vec<Kept> = Vec::new();
        for item in prompt {
            match item {
                ContentBlock::Image(image) => {
                    let mime_type = image.mime_type.to_string();
                    let name = format!("image-{}.{}", kept.len() + 1, extension_for(&mime_type));
                    check_size(&name, &image.data)?;
                    files.push(json!({"uri": data_uri(&mime_type, &image.data), "name": name}));
                    kept.push(Kept::Inline {
                        name,
                        mime_type,
                        base64: image.data.clone(),
                    });
                }
                ContentBlock::ResourceLink(link) => {
                    let Some(id) = upload_id(&link.uri) else {
                        continue;
                    };
                    let held = uploads
                        .unsent(session_id, id)
                        .ok_or_else(|| RpcError::upload_gone(&link.name))?;
                    files.push(json!({
                        "uri": data_uri(&held.mime_type, &held.base64),
                        "name": link.name,
                    }));
                    if !kept
                        .iter()
                        .any(|seen| matches!(seen, Kept::Upload { id: seen, .. } if seen == id))
                    {
                        kept.push(Kept::Upload {
                            id: id.to_string(),
                            link: Box::new(item.clone()),
                        });
                    }
                }
                _ => {}
            }
        }
        Ok(Self { files, kept })
    }

    /// Holds what was sent for `_sh.uniji/file/fetch`, as sent, and returns the links the transcript shows.
    pub(crate) fn recorded(self, held: &Held, session_id: &str) -> Vec<ContentBlock> {
        let mut uploads = held.lock();
        self.kept
            .into_iter()
            .filter_map(|kept| match kept {
                Kept::Upload { id, link } => {
                    uploads.sent(std::slice::from_ref(&id));
                    Some(*link)
                }
                Kept::Inline {
                    name,
                    mime_type,
                    base64,
                } => keep(&mut uploads, session_id, &name, &mime_type, base64),
            })
            .collect()
    }
}

fn keep<T: DeserializeOwned>(
    uploads: &mut Uploads,
    session_id: &str,
    name: &str,
    mime_type: &str,
    base64: String,
) -> Option<T> {
    block(uploads.keep_sent(session_id, name, mime_type, base64))
}

/// The media `OpenCode` stored, held once however often its message is read again.
#[derive(Default)]
pub(crate) struct Linked {
    held: Held,
    linked: HashMap<String, Value>,
}

impl Linked {
    pub(crate) fn new(held: Held) -> Self {
        Self {
            held,
            linked: HashMap::new(),
        }
    }

    fn link(
        &mut self,
        session_id: &str,
        key: String,
        name: Option<&str>,
        mime_type: &str,
        base64: &str,
    ) -> Option<Value> {
        if let Some(link) = self.linked.get(&key) {
            return Some(link.clone());
        }
        let name = name.filter(|name| !name.is_empty()).map_or_else(
            || format!("file.{}", extension_for(mime_type)),
            ToString::to_string,
        );
        let link: ContentBlock = keep(
            &mut self.held.lock(),
            session_id,
            &name,
            mime_type,
            base64.to_string(),
        )?;
        let link = serde_json::to_value(link).ok()?;
        self.linked.insert(key, link.clone());
        Some(link)
    }

    /// A stored or enqueued user message's `files`, as links.
    pub(crate) fn user_files(
        &mut self,
        session_id: &str,
        message_id: &str,
        files: &Value,
    ) -> Vec<ContentBlock> {
        files
            .as_array()
            .into_iter()
            .flatten()
            .enumerate()
            .filter_map(|(index, file)| {
                let link = self.link(
                    session_id,
                    format!("{message_id}:{index}"),
                    file["name"].as_str(),
                    file["mime"].as_str()?,
                    file["data"].as_str()?,
                )?;
                block(link)
            })
            .collect()
    }

    /// A tool result's `file` items, whose `uri` is a `data:` URI, as links.
    pub(crate) fn tool_files<T: DeserializeOwned>(
        &mut self,
        session_id: &str,
        call_id: &str,
        content: &Value,
    ) -> Vec<T> {
        content
            .as_array()
            .into_iter()
            .flatten()
            .enumerate()
            .filter(|(_, item)| item["type"] == "file")
            .filter_map(|(index, item)| {
                let (mime_type, base64) = parse_data_uri(item["uri"].as_str()?)?;
                let link = self.link(
                    session_id,
                    format!("{call_id}:{index}"),
                    item["name"].as_str(),
                    item["mime"].as_str().unwrap_or(mime_type),
                    base64,
                )?;
                block(link)
            })
            .collect()
    }
}
