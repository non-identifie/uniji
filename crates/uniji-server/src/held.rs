//! The files `_sh.uniji/file/upload` was sent, held in memory until a prompt carries them to the
//! backend inline, and after, for `_sh.uniji/file/fetch`.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};

use serde_json::Value;
use uniji_protocol::envelope::RpcError;
use uniji_protocol::file::PreviewSize;
use uniji_protocol::prompt::{BlobResourceContents, upload_id};

use crate::fetch;
use crate::upload::{MAX_UPLOAD, decoded_size, uploaded_link};

/// A translator can run inside a client, where uploads would otherwise pile up.
const MAX_HELD: u64 = 4 * MAX_UPLOAD.div_ceil(3) * 4;

static INSTANCES: AtomicU64 = AtomicU64::new(0);

/// One uploaded file, held for the session it was sent to.
pub struct Upload {
    pub(crate) session_id: String,
    /// The type it was uploaded as.
    pub mime_type: String,
    /// Its bytes, as base64.
    pub base64: String,
    sent: bool,
}

impl fmt::Debug for Upload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Upload")
            .field("session_id", &self.session_id)
            .field("mime_type", &self.mime_type)
            .field("sent", &self.sent)
            .finish_non_exhaustive()
    }
}

/// The uploads one translator holds, under ids no other instance mints, the oldest dropped
/// first past a cap.
#[derive(Debug)]
pub struct Uploads {
    cap: u64,
    /// In every id, so a link minted before a restart resolves to nothing.
    prefix: String,
    minted: u64,
    /// By the number in the id, so the oldest goes first past `cap`.
    held: BTreeMap<u64, Upload>,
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
            minted: 0,
            held: BTreeMap::new(),
        }
    }

    /// Holds `upload`, dropping the oldest sent upload, then the oldest, while over the cap,
    /// and returns its id.
    pub fn keep(&mut self, upload: Upload) -> String {
        while self.held_bytes() + upload.size() > self.cap {
            let oldest_sent = self
                .held
                .iter()
                .find_map(|(number, held)| held.sent.then_some(*number));
            let evicted = match oldest_sent {
                Some(number) => self.held.remove(&number),
                None => self.held.pop_first().map(|(_, held)| held),
            };
            if evicted.is_none() {
                break;
            }
        }
        self.minted += 1;
        self.held.insert(self.minted, upload);
        format!("{}{}", self.prefix, self.minted)
    }

    /// An upload a prompt may still carry: unsent, and its own session's.
    pub fn unsent(&self, session_id: &str, id: &str) -> Option<&Upload> {
        self.held(id)
            .filter(|upload| !upload.sent && upload.session_id == session_id)
    }

    /// The upload under `id`, sent or not, whichever session it was sent to.
    #[must_use]
    pub fn held(&self, id: &str) -> Option<&Upload> {
        self.held.get(&self.number(id)?)
    }

    /// Marks the uploads under `ids` as carried by a prompt, so none is carried again.
    pub fn sent(&mut self, ids: &[String]) {
        let numbers: Vec<u64> = ids.iter().filter_map(|id| self.number(id)).collect();
        for number in numbers {
            if let Some(upload) = self.held.get_mut(&number) {
                upload.sent = true;
            }
        }
    }

    /// Holds bytes a prompt already carried inline, so `_sh.uniji/file/fetch` serves them, and
    /// answers the `resource_link` the transcript shows in their place.
    pub fn keep_sent(
        &mut self,
        session_id: &str,
        name: &str,
        mime_type: &str,
        base64: String,
    ) -> Value {
        let size = usize::try_from(decoded_size(&base64)).unwrap_or(usize::MAX);
        let id = self.keep(Upload::new(
            session_id.to_string(),
            mime_type.to_string(),
            base64,
        ));
        self.sent(std::slice::from_ref(&id));
        uploaded_link(name, mime_type, size, &id)
    }

    /// The base64 and type of the upload `uri` names, copied out so a preview is drawn after
    /// the store's lock is let go.
    ///
    /// # Errors
    ///
    /// `invalidParams` for a URI no store issues, `-32002` for an upload no longer held.
    pub fn fetched(&self, uri: &str) -> Result<(String, String), RpcError> {
        let id = upload_id(uri).ok_or_else(|| {
            RpcError::invalid_params(format!("{uri} is not a URI this server issued"))
        })?;
        self.held(id)
            .map(|held| (held.base64.clone(), held.mime_type.clone()))
            .ok_or_else(|| RpcError::resource_not_found(uri))
    }

    /// Drops every upload sent to `session_id`.
    pub fn forget_session(&mut self, session_id: &str) {
        self.held
            .retain(|_, upload| upload.session_id != session_id);
    }

    fn number(&self, id: &str) -> Option<u64> {
        id.strip_prefix(&self.prefix)?.parse().ok()
    }

    fn held_bytes(&self) -> u64 {
        self.held.values().map(Upload::size).sum()
    }
}

/// What `_sh.uniji/file/fetch` answers for an upload [`Uploads::fetched`] copied out.
///
/// # Errors
///
/// `tooLarge` for a whole file over `max_size`, and what [`fetch::blob`] refuses a preview with.
pub fn fetch_answer(
    uri: &str,
    (base64, mime_type): (String, String),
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
    /// An upload to `session_id`, not yet carried by a prompt.
    #[must_use]
    pub fn new(session_id: String, mime_type: String, base64: String) -> Self {
        Self {
            session_id,
            mime_type,
            base64,
            sent: false,
        }
    }

    pub(crate) fn size(&self) -> u64 {
        u64::try_from(self.base64.len()).unwrap_or(u64::MAX)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn upload(session_id: &str, base64: &str) -> Upload {
        Upload::new(session_id.into(), "image/png".into(), base64.into())
    }

    #[test]
    fn the_oldest_goes_first_past_the_cap() {
        let mut uploads = Uploads::with_cap(8);
        let first = uploads.keep(upload("s", "AAAA"));
        let second = uploads.keep(upload("s", "BBBB"));

        let third = uploads.keep(upload("s", "CCCC"));

        assert!(uploads.unsent("s", &first).is_none());
        assert!(uploads.unsent("s", &second).is_some());
        assert!(uploads.unsent("s", &third).is_some());
    }

    #[test]
    fn a_sent_upload_goes_before_an_unsent_one_past_the_cap() {
        let mut uploads = Uploads::with_cap(8);
        let unsent = uploads.keep(upload("s", "AAAA"));
        let sent = uploads.keep(upload("s", "BBBB"));
        uploads.sent(std::slice::from_ref(&sent));

        uploads.keep(upload("s", "CCCC"));

        assert!(uploads.held(&sent).is_none());
        assert!(uploads.unsent("s", &unsent).is_some());
    }

    #[test]
    fn a_sent_upload_is_held_but_not_sent_again() {
        let mut uploads = Uploads::default();
        let id = uploads.keep(upload("s", "AAAA"));

        uploads.sent(std::slice::from_ref(&id));

        assert!(uploads.unsent("s", &id).is_none());
        assert_eq!(
            uploads.held(&id).map(|held| held.base64.as_str()),
            Some("AAAA")
        );
    }

    #[test]
    fn a_link_from_another_translator_is_not_found() {
        let mut before = Uploads::default();
        let old = before.keep(upload("s", "AAAA"));
        let mut after = Uploads::default();

        after.keep(upload("s", "BBBB"));

        assert!(after.unsent("s", &old).is_none());
    }

    #[test]
    fn an_upload_is_held_for_its_own_session_only() {
        let mut uploads = Uploads::default();
        let id = uploads.keep(upload("a", "AAAA"));

        assert!(uploads.unsent("b", &id).is_none());
        assert!(uploads.unsent("a", &id).is_some());
    }

    #[test]
    fn a_kept_sent_upload_is_fetchable_but_carried_by_no_prompt() {
        let mut uploads = Uploads::default();

        let link = uploads.keep_sent("s", "image-1.png", "image/png", "AAAA".into());

        let uri = link["uri"].as_str().unwrap_or_default();
        let id = uniji_protocol::prompt::upload_id(uri).unwrap_or_default();
        assert_eq!(link["name"], "image-1.png");
        assert_eq!(link["size"], 3);
        assert!(uploads.held(id).is_some());
        assert!(uploads.unsent("s", id).is_none());
    }

    #[test]
    fn forgetting_a_session_drops_only_its_uploads() {
        let mut uploads = Uploads::default();
        let mine = uploads.keep(upload("a", "AAAA"));
        let theirs = uploads.keep(upload("b", "BBBB"));

        uploads.forget_session("a");

        assert!(uploads.unsent("a", &mine).is_none());
        assert!(uploads.unsent("b", &theirs).is_some());
    }
}
