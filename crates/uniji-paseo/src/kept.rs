//! What a person attached to their prompts, which Paseo does not keep in a
//! form Uniji can give back.

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use uniji_protocol::entry::TurnIndex;
use uniji_protocol::prompt::ResourceLink;
use uniji_server::file_links::Linked;
use uniji_server::sender::Sender;
use uniji_server::sync::locked;

use crate::fold::{Echo, Echoes};

pub(crate) const MAX_PROMPTS: usize = 1000;
pub(crate) const MAX_IMAGE_BYTES: u64 = 64 * 1024 * 1024;
pub(crate) const MAX_UPLOADS: usize = 1000;
pub(crate) const MAX_LINKED_SESSIONS: usize = 200;
pub(crate) const MAX_LINKED_PER_SESSION: usize = 1000;

const PROMPTS: &str = "prompts";
const IMAGES: &str = "images";
const UPLOADS: &str = "uploads";
const LINKS: &str = "links";

pub(crate) struct SentImage {
    pub id: String,
    pub mime_type: String,
    pub bytes: Arc<[u8]>,
}

/// An image's bytes are held only when there is no directory to read them from.
struct HeldImage {
    mime_type: String,
    size: u64,
    bytes: Option<Arc<[u8]>>,
}

pub(crate) enum KeptImage {
    Held { bytes: Arc<[u8]>, mime_type: String },
    OnDisk { path: PathBuf, mime_type: String },
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PromptFile {
    kept: u64,
    text: String,
    links: Vec<ResourceLink>,
    images: Vec<ImageRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sender: Option<Sender>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ImageRecord {
    id: String,
    mime_type: String,
}

#[derive(Serialize, Deserialize)]
struct UploadFile {
    kept: u64,
    #[serde(default, rename = "sessionId", skip_serializing_if = "Option::is_none")]
    session_id: Option<String>,
    file: Value,
}

#[derive(Serialize, Deserialize)]
struct LinksFile {
    kept: u64,
    linked: Vec<Linked>,
}

struct HeldUpload {
    /// Absent for an upload kept before it was recorded.
    session_id: Option<String>,
    file: Value,
}

/// The echo index, the upload index, the images sent inline and each session's file links, each
/// bounded oldest-first; with a directory, each entry is a file read back on open.
#[derive(Default)]
pub(crate) struct Kept {
    dir: Option<PathBuf>,
    echoes: Echoes,
    /// Oldest first, each with its images' ids.
    prompts: VecDeque<(String, Vec<String>)>,
    images: HashMap<String, HeldImage>,
    image_bytes: u64,
    uploads: HashMap<String, HeldUpload>,
    upload_order: VecDeque<String>,
    links: HashMap<String, Vec<Linked>>,
    /// Sessions by when their links were last kept, oldest first.
    link_order: VecDeque<String>,
    /// Orders entries read back from disk, where files carry no order of their own.
    stamps: u64,
    images_named: u64,
}

impl Kept {
    /// Reads back what `dir` holds; a directory that cannot be used is logged
    /// and leaves nothing kept past this process.
    pub(crate) fn open(dir: PathBuf) -> Self {
        let mut kept = Self::default();
        for sub in [PROMPTS, IMAGES, UPLOADS, LINKS] {
            if let Err(error) = std::fs::create_dir_all(dir.join(sub)) {
                tracing::warn!(dir = %dir.display(), "attachments are not kept: {error}");
                return kept;
            }
        }
        kept.dir = Some(dir);
        kept.read_back();
        kept
    }

    /// `None` when nothing outlives this process.
    pub(crate) fn dir(&self) -> Option<&Path> {
        self.dir.as_deref()
    }

    pub(crate) fn echoes(&self) -> Echoes {
        Arc::clone(&self.echoes)
    }

    /// `booted_at` keeps an id from naming other bytes after a restart.
    pub(crate) fn image_id(&mut self, booted_at: u64) -> String {
        let id = format!("sent-{booted_at}-{}", self.images_named);
        self.images_named += 1;
        id
    }

    pub(crate) fn keep(&mut self, message_id: &str, echo: Echo, images: Vec<SentImage>) {
        self.stamps += 1;
        let ids: Vec<String> = images.iter().map(|image| image.id.clone()).collect();
        let records = images
            .iter()
            .map(|image| ImageRecord {
                id: image.id.clone(),
                mime_type: image.mime_type.clone(),
            })
            .collect();
        let total: u64 = images
            .iter()
            .map(|image| u64::try_from(image.bytes.len()).unwrap_or(u64::MAX))
            .sum();
        // Over the bound alone, a prompt is held until the next one evicts it.
        let written = self
            .dir
            .clone()
            .filter(|_| safe(message_id) && total <= MAX_IMAGE_BYTES)
            .is_some_and(|dir| {
                let file = PromptFile {
                    kept: self.stamps,
                    text: echo.text.clone(),
                    links: echo.links.clone(),
                    images: records,
                    sender: echo.sender.clone(),
                };
                images
                    .iter()
                    .all(|image| write(&dir.join(IMAGES).join(&image.id), &image.bytes))
                    && serde_json::to_vec(&file)
                        .is_ok_and(|json| write(&prompt_path(&dir, message_id), &json))
            });
        for image in images {
            let size = u64::try_from(image.bytes.len()).unwrap_or(u64::MAX);
            self.image_bytes += size;
            self.images.insert(
                image.id,
                HeldImage {
                    mime_type: image.mime_type,
                    size,
                    bytes: (!written).then_some(image.bytes),
                },
            );
        }
        self.echoes_mut().insert(message_id.to_string(), echo);
        self.prompts.push_back((message_id.to_string(), ids));
        self.trim_prompts();
    }

    /// Lets go of what `keep` stored for a message Paseo never accepted.
    pub(crate) fn release(&mut self, message_id: &str) {
        if let Some(at) = self.prompts.iter().position(|(id, _)| id == message_id)
            && let Some((id, images)) = self.prompts.remove(at)
        {
            self.forget_prompt(&id, &images);
        }
    }

    pub(crate) fn image(&self, id: &str) -> Option<KeptImage> {
        let image = self.images.get(id)?;
        let mime_type = image.mime_type.clone();
        Some(match (&image.bytes, &self.dir) {
            (Some(bytes), _) => KeptImage::Held {
                bytes: Arc::clone(bytes),
                mime_type,
            },
            (None, Some(dir)) => KeptImage::OnDisk {
                path: dir.join(IMAGES).join(id),
                mime_type,
            },
            (None, None) => return None,
        })
    }

    pub(crate) fn upload(&self, id: &str) -> Option<&Value> {
        self.uploads.get(id).map(|upload| &upload.file)
    }

    /// The upload a prompt or steer of `session_id` may carry.
    pub(crate) fn upload_of(&self, session_id: &str, id: &str) -> Option<&Value> {
        self.uploads
            .get(id)
            .filter(|upload| upload.session_id.as_deref() == Some(session_id))
            .map(|upload| &upload.file)
    }

    pub(crate) fn keep_upload(&mut self, session_id: &str, id: String, file: Value) {
        self.stamps += 1;
        if let Some(dir) = self.dir.as_ref().filter(|_| safe(&id)) {
            let record = UploadFile {
                kept: self.stamps,
                session_id: Some(session_id.to_string()),
                file: file.clone(),
            };
            if let Ok(json) = serde_json::to_vec(&record) {
                write(&upload_path(dir, &id), &json);
            }
        }
        self.upload_order.retain(|kept| *kept != id);
        self.upload_order.push_back(id.clone());
        let session_id = Some(session_id.to_string());
        self.uploads.insert(id, HeldUpload { session_id, file });
        while self.upload_order.len() > MAX_UPLOADS {
            if let Some(oldest) = self.upload_order.pop_front() {
                self.forget_upload(&oldest);
            }
        }
    }

    /// An upload whose record names no session stays.
    pub(crate) fn forget_uploads(&mut self, session_id: &str) {
        let order = std::mem::take(&mut self.upload_order);
        let (gone, kept): (VecDeque<_>, VecDeque<_>) = order
            .into_iter()
            .partition(|id| self.upload_of(session_id, id).is_some());
        self.upload_order = kept;
        for id in gone {
            self.forget_upload(&id);
        }
    }

    fn forget_upload(&mut self, id: &str) {
        self.uploads.remove(id);
        if let Some(dir) = self.dir.as_ref().filter(|_| safe(id)) {
            remove(&upload_path(dir, id));
        }
    }

    /// The links `session_id`'s turns gained, oldest first.
    pub(crate) fn links(&self, session_id: &str) -> &[Linked] {
        self.links.get(session_id).map_or(&[], Vec::as_slice)
    }

    pub(crate) fn keep_links(&mut self, session_id: &str, linked: &[Linked]) {
        if linked.is_empty() {
            return;
        }
        let kept = self.links.entry(session_id.to_string()).or_default();
        kept.extend_from_slice(linked);
        let over = kept.len().saturating_sub(MAX_LINKED_PER_SESSION);
        kept.drain(..over);
        self.save_links(session_id);
        self.link_order.retain(|session| session != session_id);
        self.link_order.push_back(session_id.to_string());
        self.trim_links();
    }

    /// Forgets `session_id`'s links from turn `from` on, all of them when `from` is unknown.
    pub(crate) fn forget_links_from(&mut self, session_id: &str, from: Option<TurnIndex>) {
        let Some(kept) = self.links.get_mut(session_id) else {
            return;
        };
        kept.retain(|linked| from.is_some_and(|from| linked.turn() < from));
        self.save_links(session_id);
    }

    fn save_links(&mut self, session_id: &str) {
        self.stamps += 1;
        let Some(dir) = self.dir.as_ref().filter(|_| safe(session_id)) else {
            return;
        };
        let file = LinksFile {
            kept: self.stamps,
            linked: self.links.get(session_id).cloned().unwrap_or_default(),
        };
        if let Ok(json) = serde_json::to_vec(&file) {
            write(&links_path(dir, session_id), &json);
        }
    }

    fn trim_links(&mut self) {
        while self.link_order.len() > MAX_LINKED_SESSIONS {
            let Some(oldest) = self.link_order.pop_front() else {
                return;
            };
            self.links.remove(&oldest);
            if let Some(dir) = self.dir.as_ref().filter(|_| safe(&oldest)) {
                remove(&links_path(dir, &oldest));
            }
        }
    }

    fn echoes_mut(&self) -> std::sync::MutexGuard<'_, HashMap<String, Echo>> {
        locked(&self.echoes)
    }

    fn trim_prompts(&mut self) {
        while self.prompts.len() > MAX_PROMPTS
            || (self.image_bytes > MAX_IMAGE_BYTES && self.prompts.len() > 1)
        {
            let Some((id, images)) = self.prompts.pop_front() else {
                return;
            };
            self.forget_prompt(&id, &images);
        }
    }

    fn forget_prompt(&mut self, message_id: &str, images: &[String]) {
        self.echoes_mut().remove(message_id);
        for image in images {
            if let Some(held) = self.images.remove(image) {
                self.image_bytes -= held.size;
            }
        }
        if let Some(dir) = self.dir.as_ref().filter(|_| safe(message_id)) {
            remove(&prompt_path(dir, message_id));
            for image in images {
                remove(&dir.join(IMAGES).join(image));
            }
        }
    }

    fn read_back(&mut self) {
        let Some(dir) = self.dir.clone() else { return };
        let mut prompts: Vec<(String, PromptFile)> = entries(&dir.join(PROMPTS))
            .filter_map(|(id, bytes)| Some((id, serde_json::from_slice(&bytes).ok()?)))
            .collect();
        prompts.sort_by_key(|(_, file)| file.kept);
        let mut named = HashSet::new();
        for (message_id, file) in prompts {
            self.stamps = self.stamps.max(file.kept);
            let mut ids = Vec::new();
            for image in file.images {
                let Ok(meta) = std::fs::metadata(dir.join(IMAGES).join(&image.id)) else {
                    continue;
                };
                self.image_bytes += meta.len();
                named.insert(image.id.clone());
                ids.push(image.id.clone());
                self.images.insert(
                    image.id,
                    HeldImage {
                        mime_type: image.mime_type,
                        size: meta.len(),
                        bytes: None,
                    },
                );
            }
            let echo = Echo {
                text: file.text,
                links: file.links,
                sender: file.sender,
            };
            self.echoes_mut().insert(message_id.clone(), echo);
            self.prompts.push_back((message_id, ids));
        }
        // An image written before a crash stopped its prompt being written.
        for name in names(&dir.join(IMAGES)) {
            if !named.contains(&name) {
                remove(&dir.join(IMAGES).join(name));
            }
        }
        self.trim_prompts();
        let mut uploads: Vec<(String, UploadFile)> = entries(&dir.join(UPLOADS))
            .filter_map(|(id, bytes)| Some((id, serde_json::from_slice(&bytes).ok()?)))
            .collect();
        uploads.sort_by_key(|(_, file)| file.kept);
        for (id, file) in uploads {
            self.stamps = self.stamps.max(file.kept);
            self.upload_order.push_back(id.clone());
            let UploadFile {
                session_id, file, ..
            } = file;
            self.uploads.insert(id, HeldUpload { session_id, file });
        }
        while self.upload_order.len() > MAX_UPLOADS {
            if let Some(oldest) = self.upload_order.pop_front() {
                self.uploads.remove(&oldest);
                remove(&upload_path(&dir, &oldest));
            }
        }
        let mut links: Vec<(String, LinksFile)> = entries(&dir.join(LINKS))
            .filter_map(|(id, bytes)| Some((id, serde_json::from_slice(&bytes).ok()?)))
            .collect();
        links.sort_by_key(|(_, file)| file.kept);
        for (session_id, file) in links {
            self.stamps = self.stamps.max(file.kept);
            self.link_order.push_back(session_id.clone());
            self.links.insert(session_id, file.linked);
        }
        self.trim_links();
    }
}

/// Paseo's upload ids and Uniji's message ids become file names; any other
/// id is kept in memory only.
fn safe(id: &str) -> bool {
    !id.is_empty()
        && !id.starts_with('.')
        && id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
}

fn prompt_path(dir: &Path, message_id: &str) -> PathBuf {
    dir.join(PROMPTS).join(format!("{message_id}.json"))
}

fn links_path(dir: &Path, session_id: &str) -> PathBuf {
    dir.join(LINKS).join(format!("{session_id}.json"))
}

fn upload_path(dir: &Path, id: &str) -> PathBuf {
    dir.join(UPLOADS).join(format!("{id}.json"))
}

/// Written beside and renamed over, so a crash leaves the old file or the new one.
fn write(path: &Path, bytes: &[u8]) -> bool {
    let partial = path.with_extension("partial");
    let written = std::fs::write(&partial, bytes).and_then(|()| std::fs::rename(&partial, path));
    if let Err(error) = &written {
        tracing::warn!(path = %path.display(), "not kept: {error}");
        let _ = std::fs::remove_file(&partial);
    }
    written.is_ok()
}

fn remove(path: &Path) {
    if let Err(error) = std::fs::remove_file(path)
        && error.kind() != std::io::ErrorKind::NotFound
    {
        tracing::warn!(path = %path.display(), "not removed: {error}");
    }
}

fn names(dir: &Path) -> impl Iterator<Item = String> {
    std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
}

/// Each `<id>.json` in `dir` with its bytes; a partial write is removed.
fn entries(dir: &Path) -> impl Iterator<Item = (String, Vec<u8>)> {
    names(dir).filter_map(move |name| {
        let path = dir.join(&name);
        let Some(id) = name.strip_suffix(".json") else {
            remove(&path);
            return None;
        };
        Some((id.to_string(), std::fs::read(&path).ok()?))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn echo(text: &str) -> Echo {
        Echo {
            text: text.into(),
            links: vec![ResourceLink::new(
                "a.pdf",
                uniji_protocol::prompt::upload_uri("u1"),
            )],
            sender: None,
        }
    }

    fn image(kept: &mut Kept, bytes: &[u8]) -> SentImage {
        SentImage {
            id: kept.image_id(1),
            mime_type: "image/png".into(),
            bytes: bytes.into(),
        }
    }

    fn bytes_of(kept: &Kept, id: &str) -> Vec<u8> {
        match kept.image(id).expect("kept") {
            KeptImage::Held { bytes, .. } => bytes.to_vec(),
            KeptImage::OnDisk { path, .. } => std::fs::read(path).expect("on disk"),
        }
    }

    #[test]
    fn a_reopened_store_holds_each_sessions_links() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let linked: Vec<Linked> = serde_json::from_value(serde_json::json!([
            {"entry": 3, "turn": 1, "gained": {"links": {"text": "`a.md`", "nth": 0, "links": [
                {"start": 1, "end": 5, "uri": "uniji://file/w/a.md"}]}}}
        ]))
        .expect("a link");
        let mut kept = Kept::open(dir.path().into());
        kept.keep_links("a1", &linked);

        let reopened = Kept::open(dir.path().into());

        assert_eq!(reopened.links("a1"), linked.as_slice());
        assert_eq!(reopened.links("a2"), []);
    }

    #[test]
    fn a_rewind_forgets_the_links_from_its_turn_on() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let at = |turn: u64| {
            serde_json::json!({"entry": turn, "turn": turn, "gained": {"links": {
                "text": "`a.md`", "nth": 0,
                "links": [{"start": 1, "end": 5, "uri": "uniji://file/w/a.md"}]}}})
        };
        let linked: Vec<Linked> =
            serde_json::from_value(serde_json::json!([at(1), at(3)])).expect("links");
        let mut kept = Kept::open(dir.path().into());
        kept.keep_links("a1", &linked);

        kept.forget_links_from("a1", Some(2));

        assert_eq!(Kept::open(dir.path().into()).links("a1"), &linked[..1]);
        kept.forget_links_from("a1", None);
        assert_eq!(Kept::open(dir.path().into()).links("a1"), []);
    }

    #[test]
    fn a_reopened_store_holds_the_sender_an_echo_named() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let parent = Sender {
            session_id: "b1".into(),
            title: Some("Fix login".into()),
        };
        let mut kept = Kept::open(dir.path().into());
        let mut named = echo("from b1");
        named.sender = Some(parent.clone());
        kept.keep("uniji-1-0", named, Vec::new());
        kept.keep("uniji-1-1", echo("from a person"), Vec::new());
        drop(kept);

        let kept = Kept::open(dir.path().into());

        let echoes = kept.echoes();
        let echoes = echoes.lock().expect("unpoisoned");
        assert_eq!(echoes["uniji-1-0"].sender, Some(parent));
        assert_eq!(echoes["uniji-1-1"].sender, None);
    }

    #[test]
    fn a_reopened_store_holds_the_echoes_images_and_uploads_kept_before() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let mut kept = Kept::open(dir.path().into());
        let sent = image(&mut kept, b"png");
        let id = sent.id.clone();
        kept.keep("uniji-1-0", echo("look"), vec![sent]);
        kept.keep_upload(
            "s",
            "u1".into(),
            serde_json::json!({"id": "u1", "path": "/p"}),
        );
        drop(kept);

        let kept = Kept::open(dir.path().into());

        let echoes = kept.echoes();
        let echoes = echoes.lock().expect("unpoisoned");
        assert_eq!(echoes["uniji-1-0"].text, "look");
        assert_eq!(echoes["uniji-1-0"].links, echo("look").links);
        assert_eq!(bytes_of(&kept, &id), b"png");
        assert_eq!(kept.upload("u1").expect("kept")["path"], "/p");
    }

    #[test]
    fn the_oldest_prompts_go_first_once_over_the_count() {
        let mut kept = Kept::default();
        for n in 0..=MAX_PROMPTS {
            kept.keep(&format!("m{n}"), echo("x"), Vec::new());
        }
        let echoes = kept.echoes();
        let echoes = echoes.lock().expect("unpoisoned");
        assert_eq!(echoes.len(), MAX_PROMPTS);
        assert!(!echoes.contains_key("m0"));
        assert!(echoes.contains_key(&format!("m{MAX_PROMPTS}")));
    }

    #[test]
    fn images_over_the_byte_bound_take_their_prompts_with_them() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let mut kept = Kept::open(dir.path().into());
        let half = vec![0; usize::try_from(MAX_IMAGE_BYTES / 2).expect("fits") + 1];
        let first = image(&mut kept, &half);
        let first_id = first.id.clone();
        kept.keep("m0", echo("x"), vec![first]);
        let second = image(&mut kept, &half);
        let second_id = second.id.clone();
        kept.keep("m1", echo("y"), vec![second]);

        assert!(kept.image(&first_id).is_none());
        assert!(!kept.echoes().lock().expect("unpoisoned").contains_key("m0"));
        assert!(!dir.path().join(IMAGES).join(&first_id).exists());
        assert!(!prompt_path(dir.path(), "m0").exists());
        assert_eq!(bytes_of(&kept, &second_id).len(), half.len());
    }

    #[test]
    fn a_prompt_whose_images_alone_pass_the_bound_is_never_written() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let mut kept = Kept::open(dir.path().into());
        let over = vec![0; usize::try_from(MAX_IMAGE_BYTES).expect("fits") + 1];
        let sent = image(&mut kept, &over);
        let id = sent.id.clone();

        kept.keep("m0", echo("x"), vec![sent]);

        assert_eq!(bytes_of(&kept, &id).len(), over.len());
        assert_eq!(names(&dir.path().join(IMAGES)).count(), 0);
        assert!(!prompt_path(dir.path(), "m0").exists());
        kept.keep("m1", echo("y"), Vec::new());
        assert!(kept.image(&id).is_none());
    }

    #[test]
    fn an_upload_is_only_its_own_sessions_across_a_restart() {
        let dir = tempfile::tempdir().expect("a temp dir");
        Kept::open(dir.path().into()).keep_upload("a", "u1".into(), Value::Null);
        std::fs::write(upload_path(dir.path(), "u2"), r#"{"kept":9,"file":null}"#)
            .expect("writes a record naming no session");

        let kept = Kept::open(dir.path().into());

        assert!(kept.upload_of("a", "u1").is_some());
        assert!(kept.upload_of("b", "u1").is_none());
        assert!(kept.upload_of("a", "u2").is_none());
        assert!(kept.upload("u2").is_some());
    }

    #[test]
    fn a_forgotten_sessions_uploads_stay_gone_across_a_restart() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let unnamed = upload_path(dir.path(), "u3");
        std::fs::create_dir_all(dir.path().join(UPLOADS)).expect("a directory");
        std::fs::write(unnamed, r#"{"kept":1,"file":null}"#)
            .expect("writes a record naming no session");
        let mut kept = Kept::open(dir.path().into());
        kept.keep_upload("a", "u1".into(), Value::Null);
        kept.keep_upload("b", "u2".into(), Value::Null);

        kept.forget_uploads("a");

        assert!(!upload_path(dir.path(), "u1").exists());
        for kept in [kept, Kept::open(dir.path().into())] {
            assert!(kept.upload("u1").is_none());
            assert!(kept.upload("u2").is_some());
            assert!(kept.upload("u3").is_some());
            assert_eq!(kept.upload_order, ["u3", "u2"]);
        }
    }

    #[test]
    fn an_unsafe_upload_id_never_names_a_file() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let outside = dir.path().join("victim.json");
        std::fs::write(&outside, b"{}").expect("writes");
        let mut kept = Kept::open(dir.path().join("kept"));
        kept.keep_upload("s", "../../victim".into(), Value::Null);
        for n in 0..MAX_UPLOADS {
            kept.keep_upload("s", format!("u{n}"), Value::Null);
        }
        assert!(kept.upload("../../victim").is_none());
        assert!(outside.exists());
    }

    #[test]
    fn a_released_prompt_leaves_nothing_behind() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let mut kept = Kept::open(dir.path().into());
        let sent = image(&mut kept, b"png");
        let id = sent.id.clone();
        kept.keep("m0", echo("x"), vec![sent]);

        kept.release("m0");

        assert!(kept.image(&id).is_none());
        assert!(kept.echoes().lock().expect("unpoisoned").is_empty());
        assert_eq!(names(&dir.path().join(IMAGES)).count(), 0);
        assert_eq!(names(&dir.path().join(PROMPTS)).count(), 0);
    }

    #[test]
    fn the_oldest_uploads_go_first_once_over_the_count() {
        let mut kept = Kept::default();
        for n in 0..=MAX_UPLOADS {
            kept.keep_upload("s", format!("u{n}"), Value::Null);
        }
        assert!(kept.upload("u0").is_none());
        assert!(kept.upload(&format!("u{MAX_UPLOADS}")).is_some());
    }

    #[test]
    fn an_image_whose_prompt_was_never_written_is_removed_on_open() {
        let dir = tempfile::tempdir().expect("a temp dir");
        drop(Kept::open(dir.path().into()));
        std::fs::write(dir.path().join(IMAGES).join("sent-1-0"), b"png").expect("writes");

        drop(Kept::open(dir.path().into()));

        assert_eq!(names(&dir.path().join(IMAGES)).count(), 0);
    }
}
