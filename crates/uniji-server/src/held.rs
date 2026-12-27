//! The files `_sh.uniji/file/upload` was sent, held in memory until a prompt carries them to the
//! backend inline, and after, for `_sh.uniji/file/fetch`.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};

use serde_json::Value;
use uniji_protocol::envelope::RpcError;
use uniji_protocol::file::{FetchFileRequest, PreviewSize, UploadFileRequest};
use uniji_protocol::prompt::{BlobResourceContents, ContentBlock, upload_id};

use crate::backend::Reply;
use crate::fetch;
use crate::upload::{MAX_UPLOAD, decode_upload, decoded_size, uploaded_link};

/// A translator can run inside a client, where uploads would otherwise pile up.
const MAX_HELD: u64 = 4 * MAX_UPLOAD.div_ceil(3) * 4;

static INSTANCES: AtomicU64 = AtomicU64::new(0);

/// One uploaded file, held for the session it was sent to.
struct Upload {
    session_id: String,
    mime_type: String,
    base64: String,
    sent: bool,
}

/// One file a prompt carries, out of the store.
pub struct PromptFile {
    /// The type it was uploaded as.
    pub mime_type: String,
    /// Its bytes, as base64.
    pub base64: String,
}

impl fmt::Debug for PromptFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PromptFile")
            .field("mime_type", &self.mime_type)
            .finish_non_exhaustive()
    }
}

/// The uploads a prompt names, one file each however often it is named.
#[derive(Debug, Default)]
pub struct PromptFiles(HashMap<String, PromptFile>);

impl PromptFiles {
    /// The upload `id`, for a backend that sends a file at each naming.
    #[must_use]
    pub fn get(&self, id: &str) -> Option<&PromptFile> {
        self.0.get(id)
    }

    /// The upload `id`, unless an earlier block took it.
    pub fn take(&mut self, id: &str) -> Option<PromptFile> {
        self.0.remove(id)
    }

    /// The ids of the uploads not yet taken.
    #[must_use]
    pub fn ids(&self) -> Vec<String> {
        self.0.keys().cloned().collect()
    }
}

/// The uploads one translator holds, under ids no other instance mints, the oldest dropped
/// first past a cap.
pub struct Uploads {
    cap: u64,
    /// In every id, so a link minted before a restart resolves to nothing.
    prefix: String,
    held: Mutex<Held>,
}

impl fmt::Debug for Uploads {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Uploads")
            .field("cap", &self.cap)
            .finish_non_exhaustive()
    }
}

#[derive(Default)]
struct Held {
    minted: u64,
    /// By the number in the id, so the oldest goes first past `cap`.
    uploads: BTreeMap<u64, Upload>,
}

impl Default for Uploads {
    fn default() -> Self {
        Self::with_cap(MAX_HELD)
    }
}

impl Uploads {
    fn with_cap(cap: u64) -> Self {
        let started = jiff::Timestamp::now().as_nanosecond();
        let instance = INSTANCES.fetch_add(1, Ordering::Relaxed);
        Self {
            cap,
            prefix: format!("u{started:x}{instance:x}-"),
            held: Mutex::default(),
        }
    }

    /// Answers `_sh.uniji/file/upload`, holding the file until a prompt carries it. That the
    /// session is known is [`crate::serve`]'s to check.
    ///
    /// # Errors
    ///
    /// [`decode_upload`]'s.
    pub fn upload(&self, params: UploadFileRequest, max_size: u64) -> Reply {
        let size = decode_upload(&params, max_size)?.len();
        let id = self.keep(Upload {
            session_id: params.session_id,
            mime_type: params.mime_type.clone(),
            base64: params.data,
            sent: false,
        });
        Ok(uploaded_link(&params.name, &params.mime_type, size, &id))
    }

    /// The files of the uploads `prompt` links, which [`Uploads::sent`] then retires.
    ///
    /// # Errors
    ///
    /// `uploadGone` for an upload already carried, another session's, or no longer held.
    pub fn prompt_files(
        &self,
        session_id: &str,
        prompt: &[ContentBlock],
    ) -> Result<PromptFiles, RpcError> {
        let held = self.held();
        let mut files = PromptFiles::default();
        for block in prompt {
            let ContentBlock::ResourceLink(link) = block else {
                continue;
            };
            let Some(id) = upload_id(&link.uri) else {
                continue;
            };
            let upload = self
                .number(id)
                .and_then(|number| held.uploads.get(&number))
                .filter(|upload| !upload.sent && upload.session_id == session_id)
                .ok_or_else(|| RpcError::upload_gone(&link.name))?;
            files.0.insert(
                id.to_string(),
                PromptFile {
                    mime_type: upload.mime_type.clone(),
                    base64: upload.base64.clone(),
                },
            );
        }
        Ok(files)
    }

    /// Whether the upload `id` is held, sent or not, whichever session it was sent to.
    #[must_use]
    pub fn holds(&self, id: &str) -> bool {
        self.number(id)
            .is_some_and(|number| self.held().uploads.contains_key(&number))
    }

    /// Marks the uploads under `ids` as carried by a prompt, so none is carried again.
    pub fn sent(&self, ids: &[String]) {
        let mut held = self.held();
        for number in ids.iter().filter_map(|id| self.number(id)) {
            if let Some(upload) = held.uploads.get_mut(&number) {
                upload.sent = true;
            }
        }
    }

    /// Holds bytes a prompt already carried inline, so `_sh.uniji/file/fetch` serves them, and
    /// answers the `resource_link` the transcript shows in their place.
    pub fn keep_sent(
        &self,
        session_id: &str,
        name: &str,
        mime_type: &str,
        base64: String,
    ) -> Value {
        let size = usize::try_from(decoded_size(&base64)).unwrap_or(usize::MAX);
        let id = self.keep(Upload {
            session_id: session_id.to_string(),
            mime_type: mime_type.to_string(),
            base64,
            sent: true,
        });
        uploaded_link(name, mime_type, size, &id)
    }

    /// Answers `_sh.uniji/file/fetch` of an upload.
    ///
    /// # Errors
    ///
    /// `invalidParams` for a URI no store issues, `-32002` for an upload no longer held,
    /// `tooLarge` for a whole file over `max_size`, and what [`fetch::blob`] refuses a preview
    /// with.
    pub fn fetch(&self, params: &FetchFileRequest, max_size: u64) -> Reply {
        let uri = &params.uri;
        let id = upload_id(uri).ok_or_else(|| {
            RpcError::invalid_params(format!("{uri} is not a URI this server issued"))
        })?;
        let (base64, mime_type) = self
            .number(id)
            .and_then(|number| {
                let held = self.held();
                let upload = held.uploads.get(&number)?;
                Some((upload.base64.clone(), upload.mime_type.clone()))
            })
            .ok_or_else(|| RpcError::resource_not_found(uri))?;
        let blob = answer(uri, base64, mime_type, params.preview, max_size)?;
        serde_json::to_value(blob).map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// Drops every upload sent to `session_id`.
    pub fn forget_session(&self, session_id: &str) {
        self.held()
            .uploads
            .retain(|_, upload| upload.session_id != session_id);
    }

    /// Holds `upload`, dropping the oldest sent upload, then the oldest, while over the cap,
    /// and returns its id.
    fn keep(&self, upload: Upload) -> String {
        let mut held = self.held();
        while held.bytes() + upload.size() > self.cap {
            let oldest_sent = held
                .uploads
                .iter()
                .find_map(|(number, held)| held.sent.then_some(*number));
            let evicted = match oldest_sent {
                Some(number) => held.uploads.remove(&number),
                None => held.uploads.pop_first().map(|(_, upload)| upload),
            };
            if evicted.is_none() {
                break;
            }
        }
        held.minted += 1;
        let number = held.minted;
        held.uploads.insert(number, upload);
        format!("{}{number}", self.prefix)
    }

    fn held(&self) -> MutexGuard<'_, Held> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn number(&self, id: &str) -> Option<u64> {
        id.strip_prefix(&self.prefix)?.parse().ok()
    }
}

impl Held {
    fn bytes(&self) -> u64 {
        self.uploads.values().map(Upload::size).sum()
    }
}

fn answer(
    uri: &str,
    base64: String,
    mime_type: String,
    preview: Option<PreviewSize>,
    max_size: u64,
) -> Result<BlobResourceContents, RpcError> {
    if preview.is_none() {
        fetch::within(uri, decoded_size(&base64), max_size)?;
        return Ok(BlobResourceContents::new(base64, uri).mime_type(mime_type));
    }
    let bytes = data_encoding::BASE64
        .decode(base64.as_bytes())
        .map_err(|error| RpcError::internal_error(error.to_string()))?;
    fetch::blob(uri, bytes, mime_type, preview)
}

impl Upload {
    fn size(&self) -> u64 {
        u64::try_from(self.base64.len()).unwrap_or(u64::MAX)
    }
}

#[cfg(test)]
mod tests {
    use uniji_protocol::prompt::{ResourceLink, upload_uri};

    use super::*;

    fn upload(uploads: &Uploads, session_id: &str, data: &str) -> String {
        let params = UploadFileRequest {
            session_id: session_id.into(),
            name: "a.png".into(),
            mime_type: "image/png".into(),
            data: data.into(),
        };
        let link = uploads.upload(params, MAX_UPLOAD).unwrap_or_default();
        let uri = link["uri"].as_str().unwrap_or_default();
        upload_id(uri).unwrap_or_default().to_string()
    }

    fn naming(ids: &[&str]) -> Vec<ContentBlock> {
        ids.iter()
            .map(|id| ContentBlock::ResourceLink(ResourceLink::new("a.png", upload_uri(id))))
            .collect()
    }

    fn unsent(uploads: &Uploads, session_id: &str, id: &str) -> bool {
        uploads.prompt_files(session_id, &naming(&[id])).is_ok()
    }

    #[test]
    fn the_oldest_goes_first_past_the_cap() {
        let uploads = Uploads::with_cap(8);
        let first = upload(&uploads, "s", "AAAA");
        let second = upload(&uploads, "s", "BBBB");

        let third = upload(&uploads, "s", "CCCC");

        assert!(!unsent(&uploads, "s", &first));
        assert!(unsent(&uploads, "s", &second));
        assert!(unsent(&uploads, "s", &third));
    }

    #[test]
    fn a_sent_upload_goes_before_an_unsent_one_past_the_cap() {
        let uploads = Uploads::with_cap(8);
        let kept = upload(&uploads, "s", "AAAA");
        let sent = upload(&uploads, "s", "BBBB");
        uploads.sent(std::slice::from_ref(&sent));

        upload(&uploads, "s", "CCCC");

        assert!(!uploads.holds(&sent));
        assert!(unsent(&uploads, "s", &kept));
    }

    #[test]
    fn a_sent_upload_is_held_but_not_sent_again() {
        let uploads = Uploads::default();
        let id = upload(&uploads, "s", "AAAA");

        uploads.sent(std::slice::from_ref(&id));

        assert!(!unsent(&uploads, "s", &id));
        assert!(uploads.holds(&id));
    }

    #[test]
    fn a_link_from_another_translator_is_not_found() {
        let before = Uploads::default();
        let old = upload(&before, "s", "AAAA");
        let after = Uploads::default();

        upload(&after, "s", "BBBB");

        assert!(!unsent(&after, "s", &old));
    }

    #[test]
    fn an_upload_is_held_for_its_own_session_only() {
        let uploads = Uploads::default();
        let id = upload(&uploads, "a", "AAAA");

        assert!(!unsent(&uploads, "b", &id));
        assert!(unsent(&uploads, "a", &id));
    }

    #[test]
    fn a_prompt_naming_an_upload_twice_takes_it_once() {
        let uploads = Uploads::default();
        let id = upload(&uploads, "s", "AAAA");

        let mut files = uploads
            .prompt_files("s", &naming(&[&id, &id]))
            .unwrap_or_default();

        assert_eq!(
            files.take(&id).map(|file| file.base64).as_deref(),
            Some("AAAA")
        );
        assert!(files.take(&id).is_none());
    }

    #[test]
    fn a_kept_sent_upload_is_fetchable_but_carried_by_no_prompt() {
        let uploads = Uploads::default();

        let link = uploads.keep_sent("s", "image-1.png", "image/png", "AAAA".into());

        let uri = link["uri"].as_str().unwrap_or_default();
        let id = upload_id(uri).unwrap_or_default();
        assert_eq!(link["name"], "image-1.png");
        assert_eq!(link["size"], 3);
        assert!(uploads.holds(id));
        assert!(!unsent(&uploads, "s", id));
    }

    #[test]
    fn forgetting_a_session_drops_only_its_uploads() {
        let uploads = Uploads::default();
        let mine = upload(&uploads, "a", "AAAA");
        let theirs = upload(&uploads, "b", "BBBB");

        uploads.forget_session("a");

        assert!(!uploads.holds(&mine));
        assert!(unsent(&uploads, "b", &theirs));
    }
}
