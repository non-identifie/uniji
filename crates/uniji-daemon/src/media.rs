//! The bytes behind the daemon's `uniji://` links, and `_sh.uniji/file/upload` and
//! `_sh.uniji/file/fetch` over them.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime};

use agent_client_protocol::schema::MaybeUndefined;
use agent_client_protocol::v1::schema::{
    CompactionSummaryChunk, CompactionUpdate, ContentBlock, ContentChunk, ResourceLink,
    SessionNotification, SessionUpdate, ToolCallContent,
};
use data_encoding::{BASE64, BASE64URL_NOPAD, HEXLOWER};
use percent_encoding::{AsciiSet, CONTROLS, percent_decode_str, utf8_percent_encode};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use uniji_protocol::entry::{EntryBody, TranscriptEntry, v2};
use uniji_protocol::{
    RpcError,
    file::{FetchFileRequest, UploadFileRequest},
    file_link::{FileLink, message_links, set_blob_links},
    prompt::{BlobResourceContents, file_path, media_id, media_uri, upload_id, upload_uri},
};
use uniji_server::file_links::{host_media_id, sniff, sniff::media_type_of};
use uniji_server::{fetch, upload};

use crate::file_links::{DEADLINE, links_in_markdown_file};
use crate::state::SharedState;

/// The largest file a whole `_sh.uniji/file/fetch` returns, advertised as `fetch.maxSize`.
pub const MAX_FETCH: u64 = upload::MAX_UPLOAD;

/// A preview is not bounded by `maxSize`, but the file it is drawn from is read whole.
const MAX_PREVIEW_SOURCE: u64 = 4 * MAX_FETCH;

/// What the daemon holds of uploads at once, across every session.
pub(crate) const MAX_UPLOADS_HELD: u64 = 32 * upload::MAX_UPLOAD;

/// An unreferenced upload younger than this may still be on its way into a prompt.
const UPLOAD_GRACE: Duration = Duration::from_secs(60 * 60);

static NEXT_WRITER: AtomicU64 = AtomicU64::new(0);

/// Held from an upload's room check to its rename, since each request builds its own `Store`.
static UPLOAD_ADMISSION: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Files the daemon wrote, keyed by the hash of their type and bytes, so a
/// replayed image is linked to the copy already kept and each copy's `.mime`
/// names what its links say.
#[derive(Debug)]
pub struct Store {
    dir: PathBuf,
    bound: Option<Bound>,
}

#[derive(Debug)]
struct Bound {
    quota: u64,
    grace: Duration,
    sessions_dir: PathBuf,
}

/// `keep` past an upload store's quota, once everything it may release is gone.
#[derive(Debug, thiserror::Error)]
#[error("the upload store has {room} bytes of room")]
pub(crate) struct StoreFull {
    pub(crate) room: u64,
}

impl Store {
    /// Agent media, beside the `sessions/` directory the daemon persists to.
    pub fn media(sessions_dir: &Path) -> Self {
        Self {
            dir: sessions_dir.with_file_name("media"),
            bound: None,
        }
    }

    /// What `_sh.uniji/file/upload` stores, kept for as long as a transcript may link it.
    pub fn uploads(sessions_dir: &Path) -> Self {
        Self {
            dir: sessions_dir.with_file_name("uploads"),
            bound: Some(Bound {
                quota: MAX_UPLOADS_HELD,
                grace: UPLOAD_GRACE,
                sessions_dir: sessions_dir.to_path_buf(),
            }),
        }
    }

    /// Bound the store to `quota` bytes, with `grace` before an unreferenced file may be
    /// released. A store without a bound is unchanged.
    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn with_limits(mut self, quota: u64, grace: Duration) -> Self {
        if let Some(bound) = self.bound.as_mut() {
            bound.quota = quota;
            bound.grace = grace;
        }
        self
    }

    /// Write `bytes` under the hash of their type and content, and return that hash.
    ///
    /// # Errors
    ///
    /// The I/O error of the write, or a store-full error when a bounded store has no room left.
    pub async fn keep(&self, bytes: &[u8], mime_type: &str) -> std::io::Result<String> {
        let id = HEXLOWER.encode(
            &Sha256::new()
                .chain_update(mime_type)
                .chain_update([0])
                .chain_update(bytes)
                .finalize(),
        );
        let path = self.dir.join(&id);
        let _admitted = match self.bound {
            Some(_) => Some(UPLOAD_ADMISSION.lock().await),
            None => None,
        };
        if tokio::fs::try_exists(&path).await? {
            if self.bound.is_some() {
                renew(&path).await?;
            }
            return Ok(id);
        }
        if let Some(bound) = &self.bound {
            self.make_room(bound, u64::try_from(bytes.len()).unwrap_or(u64::MAX))
                .await?;
        }
        tokio::fs::create_dir_all(&self.dir).await?;
        tokio::fs::write(self.dir.join(format!("{id}.mime")), mime_type).await?;
        let writer = NEXT_WRITER.fetch_add(1, Ordering::Relaxed);
        let partial = self
            .dir
            .join(format!("{id}.{}.{writer}.partial", std::process::id()));
        tokio::fs::write(&partial, bytes).await?;
        tokio::fs::rename(&partial, &path).await?;
        Ok(id)
    }

    async fn make_room(&self, bound: &Bound, size: u64) -> std::io::Result<()> {
        if self.held_bytes().await?.saturating_add(size) <= bound.quota {
            return Ok(());
        }
        self.sweep(&bound.sessions_dir, bound.grace).await?;
        let held = self.held_bytes().await?;
        if held.saturating_add(size) <= bound.quota {
            return Ok(());
        }
        Err(std::io::Error::new(
            std::io::ErrorKind::StorageFull,
            StoreFull {
                room: bound.quota.saturating_sub(held),
            },
        ))
    }

    async fn held_bytes(&self) -> std::io::Result<u64> {
        let mut entries = match tokio::fs::read_dir(&self.dir).await {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(0),
            Err(error) => return Err(error),
        };
        let mut held = 0_u64;
        while let Some(entry) = entries.next_entry().await? {
            if is_hash(&entry.file_name().to_string_lossy()) {
                held = held.saturating_add(entry.metadata().await?.len());
            }
        }
        Ok(held)
    }

    /// Releases every upload older than `grace` that no transcript under
    /// `sessions_dir` links, and every abandoned partial write.
    pub(crate) async fn sweep(&self, sessions_dir: &Path, grace: Duration) -> std::io::Result<()> {
        let mut entries = match tokio::fs::read_dir(&self.dir).await {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error),
        };
        let linked = linked_uploads(sessions_dir).await?;
        while let Some(entry) = entries.next_entry().await? {
            let name = entry.file_name().to_string_lossy().into_owned();
            let releasable = if is_hash(&name) {
                !linked.contains(&name)
            } else {
                name.ends_with(".partial")
            };
            if !releasable || !older_than(&entry, grace).await {
                continue;
            }
            remove_if_present(&entry.path()).await?;
            if is_hash(&name) {
                remove_if_present(&self.dir.join(format!("{name}.mime"))).await?;
                remove_if_present(&self.owners_of(&name)).await?;
            }
        }
        Ok(())
    }

    /// One JSON string per line, since two sessions may share an id and a session id may
    /// hold a newline.
    async fn own(&self, id: &str, session_id: &str) -> std::io::Result<()> {
        if self.is_owned_by(id, session_id).await {
            return Ok(());
        }
        let mut owners = tokio::fs::File::options()
            .append(true)
            .create(true)
            .open(self.owners_of(id))
            .await?;
        owners
            .write_all(format!("{}\n", owner_line(session_id)).as_bytes())
            .await?;
        owners.flush().await
    }

    async fn is_owned_by(&self, id: &str, session_id: &str) -> bool {
        tokio::fs::read_to_string(self.owners_of(id))
            .await
            .is_ok_and(|owners| {
                let line = owner_line(session_id);
                owners.lines().any(|owner| owner == line)
            })
    }

    fn owners_of(&self, id: &str) -> PathBuf {
        self.dir.join(format!("{id}.owners"))
    }

    fn path_of(&self, id: &str) -> PathBuf {
        self.dir.join(id)
    }

    /// `None` when the store holds no such id, which also covers an id that
    /// is not one this store mints.
    async fn held(&self, id: &str) -> Option<(PathBuf, String)> {
        if !is_hash(id) {
            return None;
        }
        let path = self.dir.join(id);
        if !tokio::fs::try_exists(&path).await.unwrap_or(false) {
            return None;
        }
        let mime_type = tokio::fs::read_to_string(self.dir.join(format!("{id}.mime")))
            .await
            .unwrap_or_else(|_| "application/octet-stream".to_string());
        Some((path, mime_type))
    }
}

fn owner_line(session_id: &str) -> String {
    serde_json::Value::from(session_id).to_string()
}

/// An upload sent again starts its grace period over.
async fn renew(path: &Path) -> std::io::Result<()> {
    let file = tokio::fs::File::options().write(true).open(path).await?;
    file.into_std().await.set_modified(SystemTime::now())
}

async fn older_than(entry: &tokio::fs::DirEntry, grace: Duration) -> bool {
    let Ok(modified) = entry
        .metadata()
        .await
        .and_then(|metadata| metadata.modified())
    else {
        return false;
    };
    SystemTime::now()
        .duration_since(modified)
        .is_ok_and(|age| age >= grace)
}

async fn remove_if_present(path: &Path) -> std::io::Result<()> {
    match tokio::fs::remove_file(path).await {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(error),
        _ => Ok(()),
    }
}

/// The upload ids any persisted transcript links.
async fn linked_uploads(sessions_dir: &Path) -> std::io::Result<HashSet<String>> {
    let prefix = upload_uri("");
    let mut linked = HashSet::new();
    let mut entries = match tokio::fs::read_dir(sessions_dir).await {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(linked),
        Err(error) => return Err(error),
    };
    while let Some(entry) = entries.next_entry().await? {
        if !entry.file_type().await?.is_file() {
            continue;
        }
        let text = String::from_utf8_lossy(&tokio::fs::read(entry.path()).await?).into_owned();
        for (start, _) in text.match_indices(&prefix) {
            if let Some(id) = text.get(start + prefix.len()..start + prefix.len() + 64)
                && is_hash(id)
            {
                linked.insert(id.to_string());
            }
        }
    }
    Ok(linked)
}

fn is_hash(id: &str) -> bool {
    id.len() == 64
        && id
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

/// Derived from the path, as a translator derives it, so a link outlives
/// a restart.
pub fn path_media_id(path: &Path) -> String {
    host_media_id(path)
}

fn linked_path(uri: &str) -> Option<PathBuf> {
    let path = match uri.strip_prefix("file://") {
        Some(url_path) => PathBuf::from(percent_decode_str(url_path).decode_utf8().ok()?.as_ref()),
        None => PathBuf::from(uri),
    };
    path.is_absolute().then_some(path)
}

/// Every block the fold would drop or pass through unfetchable becomes a link
/// `_sh.uniji/file/fetch` resolves: an `image`, an `audio` and a blob `resource` are
/// stored, a link to a host file is renamed into the `uniji://media/` scheme.
pub async fn link_agent_media(
    mut notification: SessionNotification,
    sessions_dir: &Path,
) -> SessionNotification {
    let store = Store::media(sessions_dir);
    match &mut notification.update {
        SessionUpdate::UserMessageChunk(ContentChunk { content, .. })
        | SessionUpdate::AgentMessageChunk(ContentChunk { content, .. })
        | SessionUpdate::AgentThoughtChunk(ContentChunk { content, .. })
        | SessionUpdate::CompactionSummaryChunk(CompactionSummaryChunk { content, .. }) => {
            link_block(content, &store, sessions_dir).await;
        }
        SessionUpdate::CompactionUpdate(CompactionUpdate {
            summary: MaybeUndefined::Value(summary),
            ..
        }) => {
            for block in summary {
                link_block(block, &store, sessions_dir).await;
            }
        }
        SessionUpdate::ToolCall(call) => {
            link_content(&mut call.content, &store, sessions_dir).await;
        }
        SessionUpdate::ToolCallUpdate(update) => {
            if let Some(content) = update.fields.content.as_mut() {
                link_content(content, &store, sessions_dir).await;
            }
        }
        _ => {}
    }
    notification
}

async fn link_content(content: &mut [ToolCallContent], store: &Store, sessions_dir: &Path) {
    for item in content {
        if let ToolCallContent::Content(content) = item {
            link_block(&mut content.content, store, sessions_dir).await;
        }
    }
}

async fn link_block(block: &mut ContentBlock, store: &Store, sessions_dir: &Path) {
    match block {
        ContentBlock::Image(_) | ContentBlock::Audio(_) | ContentBlock::Resource(_) => {
            if let Some(kept) = keep_media(block, store).await {
                *block = ContentBlock::ResourceLink(kept.into_v1_link());
            }
        }
        ContentBlock::ResourceLink(link) => {
            if let Some(path) = linked_path(&link.uri) {
                link.uri = media_uri(&path_media_id(&path));
                if link.mime_type.is_none() {
                    link.mime_type = Some(type_of_path(&path, sessions_dir).await);
                }
            }
        }
        _ => {}
    }
}

/// The blocks a prompt's `user_message` records: each inline image, audio and blob
/// resource stored and linked, every other block as the person sent it.
pub(crate) async fn link_prompt_media(
    prompt: &[v2::ContentBlock],
    sessions_dir: &Path,
) -> Vec<v2::ContentBlock> {
    let store = Store::media(sessions_dir);
    let mut linked = Vec::with_capacity(prompt.len());
    for block in prompt {
        let kept = match block {
            v2::ContentBlock::Image(_)
            | v2::ContentBlock::Audio(_)
            | v2::ContentBlock::Resource(_) => keep_media(block, &store).await,
            _ => None,
        };
        linked.push(kept.map_or_else(|| block.clone(), Kept::into_v2_link));
    }
    linked
}

struct Kept {
    name: String,
    uri: String,
    mime_type: String,
    size: u64,
}

impl Kept {
    fn into_v1_link(self) -> ResourceLink {
        ResourceLink::new(self.name, self.uri)
            .mime_type(self.mime_type)
            .size(i64::try_from(self.size).ok())
    }

    fn into_v2_link(self) -> v2::ContentBlock {
        v2::ContentBlock::ResourceLink(
            v2::ResourceLink::new(self.name, self.uri)
                .mime_type(self.mime_type)
                .size(self.size),
        )
    }
}

async fn keep_media(block: &impl serde::Serialize, store: &Store) -> Option<Kept> {
    let media = upload::inline_media(&serde_json::to_value(block).ok()?)?;
    let bytes = BASE64.decode(media.data.as_bytes()).ok()?;
    let mime_type = media.mime_type.as_str();
    let name = media.name;
    let id = match store.keep(&bytes, mime_type).await {
        Ok(id) => id,
        Err(error) => {
            tracing::warn!(%error, "media could not be kept");
            return None;
        }
    };
    Some(Kept {
        name,
        uri: media_uri(&id),
        mime_type: mime_type.to_string(),
        size: bytes.len() as u64,
    })
}

/// Serve `_sh.uniji/file/upload`.
pub(crate) async fn upload(
    params: UploadFileRequest,
    state: &SharedState,
) -> Result<serde_json::Value, RpcError> {
    if !state.sessions.lock().await.contains_key(&params.session_id) {
        return Err(RpcError::unknown_session(&params.session_id));
    }
    let bytes = upload::decode_upload(&params, upload::MAX_UPLOAD)?;
    let store = Store::uploads(&state.sessions_dir);
    let id = store
        .keep(&bytes, &params.mime_type)
        .await
        .map_err(|error| refused_keep(&error, &params.name, bytes.len()))?;
    store
        .own(&id, &params.session_id)
        .await
        .map_err(|error| RpcError::internal_error(error.to_string()))?;
    Ok(upload::uploaded_link(
        &params.name,
        &params.mime_type,
        bytes.len(),
        &id,
    ))
}

fn refused_keep(error: &std::io::Error, name: &str, size: usize) -> RpcError {
    let Some(full) = error
        .get_ref()
        .and_then(|inner| inner.downcast_ref::<StoreFull>())
    else {
        return RpcError::internal_error(error.to_string());
    };
    RpcError::too_large(
        &uniji_protocol::TooLarge {
            what: uniji_protocol::TooLargeOf::Upload,
            limit: full.room,
            size: u64::try_from(size).ok(),
            name: Some(name.to_string()),
        },
        format!(
            "{name} is {size} bytes, over the {} the daemon has room for",
            full.room
        ),
    )
}

/// The type an upload was kept with, `None` when this daemon does not hold it for
/// `session_id`.
pub(crate) async fn held_upload_type(
    sessions_dir: &Path,
    session_id: &str,
    uri: &str,
) -> Option<String> {
    let store = Store::uploads(sessions_dir);
    let id = upload_id(uri)?;
    let (_, mime_type) = store.held(id).await?;
    store.is_owned_by(id, session_id).await.then_some(mime_type)
}

/// A prompt naming an upload this daemon does not hold for `uploader` is refused whole.
pub(crate) async fn refuse_unheld(
    prompt: &[uniji_protocol::prompt::ContentBlock],
    uploader: &str,
    sessions_dir: &Path,
) -> Result<(), RpcError> {
    let store = Store::uploads(sessions_dir);
    for block in prompt {
        if let uniji_protocol::prompt::ContentBlock::ResourceLink(link) = block
            && let Some(id) = upload_id(&link.uri)
            && (store.held(id).await.is_none() || !store.is_owned_by(id, uploader).await)
        {
            return Err(RpcError::upload_gone(&link.name));
        }
    }
    Ok(())
}

/// Everything but `/` and unreserved characters, so a stored path survives as a URI path.
const PATH_SEGMENT: &AsciiSet = &CONTROLS
    .add(b' ')
    .add(b'"')
    .add(b'#')
    .add(b'%')
    .add(b'<')
    .add(b'>')
    .add(b'?')
    .add(b'`')
    .add(b'{')
    .add(b'}');

/// An agent is never handed a `uniji://upload/` link: it gets the stored file's
/// `file://` path on the host it runs on.
#[must_use]
pub(crate) fn hand_uploads_over(
    prompt: &[uniji_protocol::prompt::ContentBlock],
    sessions_dir: &Path,
) -> Vec<uniji_protocol::prompt::ContentBlock> {
    let store = Store::uploads(sessions_dir);
    prompt
        .iter()
        .map(|block| match block {
            uniji_protocol::prompt::ContentBlock::ResourceLink(link) => {
                match upload_id(&link.uri) {
                    Some(id) => {
                        let path = store.path_of(id);
                        let mut link = link.clone();
                        link.uri = format!(
                            "file://{}",
                            utf8_percent_encode(&path.to_string_lossy(), PATH_SEGMENT)
                        );
                        uniji_protocol::prompt::ContentBlock::ResourceLink(link)
                    }
                    None => block.clone(),
                }
            }
            _ => block.clone(),
        })
        .collect()
}

/// Serve `_sh.uniji/file/fetch`.
pub(crate) async fn fetch(
    params: FetchFileRequest,
    state: &SharedState,
) -> Result<serde_json::Value, RpcError> {
    let uri = params.uri.as_str();
    let (path, mime_type) = resolve(uri, params.session_id.as_deref(), state).await?;
    let not_found = |error: std::io::Error| {
        if error.kind() == std::io::ErrorKind::NotFound {
            RpcError::resource_not_found(uri)
        } else {
            RpcError::internal_error(error.to_string())
        }
    };
    // Opening a FIFO or a device blocks, so only a regular file is opened.
    if !tokio::fs::metadata(&path)
        .await
        .map_err(not_found)?
        .is_file()
    {
        return Err(RpcError::resource_not_found(uri));
    }
    let file = tokio::fs::File::open(&path).await.map_err(not_found)?;
    let size = file.metadata().await.map_err(not_found)?.len();
    if params.preview.is_none() {
        fetch::within(uri, size, MAX_FETCH)?;
    }
    let mut bytes = Vec::new();
    file.take(MAX_FETCH.max(MAX_PREVIEW_SOURCE) + 1)
        .read_to_end(&mut bytes)
        .await
        .map_err(not_found)?;
    let read = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
    if params.preview.is_none() {
        fetch::within(uri, read, MAX_FETCH)?;
    } else if read > MAX_PREVIEW_SOURCE {
        return Err(RpcError::too_large(
            &uniji_protocol::TooLarge {
                what: uniji_protocol::TooLargeOf::Preview,
                limit: MAX_PREVIEW_SOURCE,
                size: None,
                name: None,
            },
            format!("{uri} is over the {MAX_PREVIEW_SOURCE} bytes a preview is drawn from"),
        ));
    }
    let links = match (&params.preview, file_path(uri)) {
        (None, Some(_)) if mime_type == "text/markdown" => {
            markdown_links(state, &path, &bytes).await
        }
        _ => Vec::new(),
    };
    let uri = params.uri.clone();
    let mut blob: BlobResourceContents =
        tokio::task::spawn_blocking(move || fetch::blob(&uri, bytes, mime_type, params.preview))
            .await
            .map_err(|error| RpcError::internal_error(error.to_string()))??;
    set_blob_links(&mut blob, &links);
    serde_json::to_value(blob).map_err(|error| RpcError::internal_error(error.to_string()))
}

async fn markdown_links(state: &SharedState, path: &Path, bytes: &[u8]) -> Vec<FileLink> {
    let Ok(text) = std::str::from_utf8(bytes) else {
        return Vec::new();
    };
    links_in_markdown_file(state, path, text, DEADLINE).await
}

async fn resolve(
    uri: &str,
    session_id: Option<&str>,
    state: &SharedState,
) -> Result<(PathBuf, String), RpcError> {
    if let Some(id) = upload_id(uri) {
        let store = Store::uploads(&state.sessions_dir);
        let readable = match session_id {
            Some(session_id) => {
                store.is_owned_by(id, session_id).await
                    || in_transcript(session_id, state, |entry| prompted(entry, uri)).await
            }
            None => false,
        };
        return if readable { store.held(id).await } else { None }
            .ok_or_else(|| RpcError::resource_not_found(uri));
    }
    if let Some(path) = file_path(uri) {
        return resolve_in_roots(uri, &path, state).await;
    }
    let Some(id) = media_id(uri) else {
        return Err(RpcError::invalid_params(format!(
            "{uri} is not a URI this daemon issued"
        )));
    };
    if let Some(held) = Store::media(&state.sessions_dir).held(id).await {
        return Ok(held);
    }
    let path = BASE64URL_NOPAD
        .decode(id.as_bytes())
        .ok()
        .and_then(|bytes| String::from_utf8(bytes).ok())
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .ok_or_else(|| RpcError::resource_not_found(uri))?;
    // A path link resolves only once the agent's side of the fetching session's
    // transcript holds it: a client can put any link in its own prompt.
    let Some(session_id) = session_id else {
        return Err(RpcError::resource_not_found(uri));
    };
    if !in_transcript(session_id, state, |entry| links(entry, uri)).await {
        return Err(RpcError::resource_not_found(uri));
    }
    let mime_type = type_of_path(&path, &state.sessions_dir).await;
    Ok((path, mime_type))
}

/// A `uniji://file/` path is read only inside a browsable root, whoever sent it.
async fn resolve_in_roots(
    uri: &str,
    path: &Path,
    state: &SharedState,
) -> Result<(PathBuf, String), RpcError> {
    let Ok(path) = state.roots.file(path).await else {
        return Err(RpcError::resource_not_found(uri));
    };
    let mime_type = served_type_of(&path)
        .await
        .ok_or_else(|| RpcError::resource_not_found(uri))?;
    Ok((path, mime_type))
}

/// `None` for a file no path serves, read from its bytes.
async fn served_type_of(path: &Path) -> Option<String> {
    media_type_of(path)
        .await
        .ok()
        .filter(|mime_type| sniff::is_served_by_path(mime_type))
}

/// A file the daemon stored is named by its hash alone, so its type is its
/// `.mime` sidecar's, not its extension's.
async fn type_of_path(path: &Path, sessions_dir: &Path) -> String {
    for store in [Store::uploads(sessions_dir), Store::media(sessions_dir)] {
        let stored = path.parent() == Some(store.dir.as_path());
        if let Some(id) = path.file_name().and_then(|name| name.to_str())
            && stored
            && let Some((_, mime_type)) = store.held(id).await
        {
            return mime_type;
        }
    }
    media_type_of(path)
        .await
        .unwrap_or_else(|_| mime_for(path).to_string())
}

async fn in_transcript(
    session_id: &str,
    state: &SharedState,
    holds: impl Fn(&TranscriptEntry) -> bool,
) -> bool {
    let Some(transcript) = state
        .sessions
        .lock()
        .await
        .get(session_id)
        .map(|session| std::sync::Arc::clone(&session.transcript))
    else {
        return false;
    };
    transcript.any(holds).await
}

/// A fork's prompts carry uploads its parent owns, admitted when they were sent.
fn prompted(entry: &TranscriptEntry, uri: &str) -> bool {
    let content = match &entry.body {
        EntryBody::UserMessage(message) => message.content.value(),
        EntryBody::SessionMessage(message) => message.content.value(),
        _ => return false,
    };
    content
        .into_iter()
        .flatten()
        .any(|block| matches!(block, v2::ContentBlock::ResourceLink(link) if link.uri == uri))
}

/// Only a typed `resource_link` the agent said or a tool returned links, or a file link the
/// daemon set on an agent message: a `uri` in raw tool input, a form or a user message is
/// not one.
fn links(entry: &TranscriptEntry, uri: &str) -> bool {
    let is_link = |block: &v2::ContentBlock| matches!(block, v2::ContentBlock::ResourceLink(link) if link.uri == uri);
    match &entry.body {
        EntryBody::AgentMessage(message) => {
            message.content.value().into_iter().flatten().any(is_link)
                || message_links(&entry.body).iter().any(|link| link.uri == uri)
        }
        EntryBody::AgentThought(thought) => thought.content.value().into_iter().flatten().any(is_link),
        EntryBody::ToolCallUpdate(call) => call.content.value().into_iter().flatten().any(|item| {
            matches!(item, v2::ToolCallContent::Content(content) if is_link(&content.content))
        }),
        _ => false,
    }
}

fn extension_of(path: &Path) -> Option<String> {
    path.extension()
        .and_then(|extension| extension.to_str())
        .map(str::to_ascii_lowercase)
}

fn mime_for(path: &Path) -> &'static str {
    match extension_of(path).as_deref() {
        Some("png") => "image/png",
        Some("jpg" | "jpeg") => "image/jpeg",
        Some("gif") => "image/gif",
        Some("webp") => "image/webp",
        Some("pdf") => "application/pdf",
        Some("txt" | "log" | "md") => "text/plain",
        _ => "application/octet-stream",
    }
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn a_session_id_with_a_newline_owns_as_one_session() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let store = Store::uploads(&dir.path().join("sessions"));
        let id = store.keep(b"x", "text/plain").await.expect("kept");

        store.own(&id, "a\nb").await.expect("owned");

        assert!(store.is_owned_by(&id, "a\nb").await);
        assert!(!store.is_owned_by(&id, "a").await);
        assert!(!store.is_owned_by(&id, "b").await);
    }

    use super::*;

    #[test]
    fn a_path_link_is_renamed_into_the_media_scheme() {
        assert_eq!(
            linked_path("file:///t/a%20b.png"),
            Some(PathBuf::from("/t/a b.png"))
        );
        assert_eq!(linked_path("/t/a.png"), Some(PathBuf::from("/t/a.png")));
        assert_eq!(linked_path("https://e.com/a.png"), None);
        assert_eq!(linked_path("a.png"), None);
        assert_eq!(path_media_id(Path::new("/t/a.png")), "L3QvYS5wbmc");
    }

    fn entry(body: &serde_json::Value) -> TranscriptEntry {
        serde_json::from_value(serde_json::json!({ "id": 1, "body": body })).expect("an entry")
    }

    const URI: &str = "uniji://media/L3QvYS5wbmc";

    #[test]
    fn a_typed_link_the_agent_said_or_a_tool_returned_links() {
        let link = serde_json::json!({ "type": "resource_link", "name": "a.png", "uri": URI });
        for body in [
            serde_json::json!({ "sessionUpdate": "agent_message", "messageId": "m", "content": [link] }),
            serde_json::json!({ "sessionUpdate": "agent_thought", "messageId": "m", "content": [link] }),
            serde_json::json!({
                "sessionUpdate": "tool_call_update",
                "toolCallId": "t",
                "content": [{ "type": "content", "content": link }],
            }),
        ] {
            assert!(links(&entry(&body), URI), "{body}");
        }
    }

    #[test]
    fn a_uri_in_raw_input_or_an_elicitation_answer_does_not_link() {
        let raw_input = entry(&serde_json::json!({
            "sessionUpdate": "tool_call_update",
            "toolCallId": "t",
            "rawInput": { "uri": URI },
        }));
        let answer = entry(&serde_json::json!({
            "sessionUpdate": "_sh.uniji/elicitation",
            "elicitationId": "e",
            "message": "where?",
            "response": { "action": "accept", "content": { "uri": URI } },
        }));
        let EntryBody::Elicitation(body) = &answer.body else {
            panic!("an elicitation, not {:?}", answer.body);
        };
        assert!(body.response.is_some(), "the answer was read");

        assert!(!links(&raw_input, URI));
        assert!(!links(&answer, URI));
    }

    #[tokio::test]
    async fn an_agent_link_to_a_stored_file_carries_the_stored_type() {
        let dir = tempfile::tempdir().expect("tempdir");
        let sessions_dir = dir.path().join("sessions");
        let uploads = Store::uploads(&sessions_dir);
        let id = uploads.keep(b"png bytes", "image/png").await.expect("kept");
        let read = ContentBlock::ResourceLink(ResourceLink::new(
            "read",
            format!("file://{}", uploads.path_of(&id).display()),
        ));
        let mut content = vec![ToolCallContent::from(read)];

        link_content(&mut content, &Store::media(&sessions_dir), &sessions_dir).await;

        let ToolCallContent::Content(content) = &content[0] else {
            panic!("content, not {content:?}");
        };
        let ContentBlock::ResourceLink(link) = &content.content else {
            panic!("a link, not {content:?}");
        };
        assert_eq!(link.mime_type.as_deref(), Some("image/png"));
    }

    #[test]
    fn an_upload_is_handed_over_as_the_path_it_is_stored_at() {
        let sessions_dir = Path::new("/state dir/sessions");
        let id = "a".repeat(64);
        let link = uniji_protocol::prompt::ResourceLink::new(
            "a b.txt",
            uniji_protocol::prompt::upload_uri(&id),
        )
        .mime_type("text/plain".to_string());
        let other = uniji_protocol::prompt::ResourceLink::new("c.rs", "file:///t/c.rs");
        let handed = hand_uploads_over(
            &[
                uniji_protocol::prompt::ContentBlock::ResourceLink(link),
                uniji_protocol::prompt::ContentBlock::ResourceLink(other.clone()),
            ],
            sessions_dir,
        );
        let uniji_protocol::prompt::ContentBlock::ResourceLink(link) = &handed[0] else {
            panic!("a link");
        };
        assert_eq!(link.uri, format!("file:///state%20dir/uploads/{id}"));
        assert_eq!(link.name, "a b.txt");
        assert_eq!(
            linked_path(&link.uri),
            Some(PathBuf::from(format!("/state dir/uploads/{id}")))
        );
        assert_eq!(
            handed[1],
            uniji_protocol::prompt::ContentBlock::ResourceLink(other)
        );
    }

    #[test]
    fn a_full_store_refuses_with_the_room_left() {
        let full = std::io::Error::new(std::io::ErrorKind::StorageFull, StoreFull { room: 5 });
        let refused = refused_keep(&full, "a.txt", 9);
        assert_eq!(refused.reason(), Some("tooLarge"));
        assert_eq!(
            refused.data.as_ref().map(|data| &data["limit"]),
            Some(&5.into())
        );
        assert_eq!(
            refused.data.as_ref().map(|data| &data["what"]),
            Some(&"upload".into())
        );

        let other = refused_keep(&std::io::Error::other("disk"), "a.txt", 9);
        assert_eq!(other.reason(), None);
    }

    async fn linked(block: ContentBlock, sessions_dir: &Path) -> ContentBlock {
        let mut block = block;
        link_block(&mut block, &Store::media(sessions_dir), sessions_dir).await;
        block
    }

    async fn assert_stored_link(
        block: &serde_json::Value,
        name: &str,
        mime_type: &str,
        bytes: &[u8],
        sessions_dir: &Path,
    ) {
        assert_eq!(block["type"], "resource_link", "{block}");
        assert_eq!(block["name"], name, "{block}");
        assert_eq!(block["mimeType"], mime_type, "{block}");
        assert_eq!(block["size"], bytes.len(), "{block}");
        let uri = block["uri"].as_str().expect("a uri");
        let id = media_id(uri).expect("a media uri");
        let (path, kept_type) = Store::media(sessions_dir).held(id).await.expect("held");
        assert_eq!(std::fs::read(path).expect("read"), bytes);
        assert_eq!(kept_type, mime_type);
    }

    #[tokio::test]
    async fn a_replayed_prompt_and_a_compaction_summary_link_their_media() {
        let dir = tempfile::tempdir().expect("temp dir");
        let sessions_dir = dir.path().join("sessions");
        let audio =
            serde_json::json!({ "type": "audio", "data": "UklGRg==", "mimeType": "audio/wav" });
        let updates = [
            serde_json::json!({ "sessionUpdate": "user_message_chunk", "content": audio }),
            serde_json::json!({
                "sessionUpdate": "compaction_summary_chunk",
                "compactionId": "c1",
                "content": audio,
            }),
            serde_json::json!({
                "sessionUpdate": "compaction_update",
                "compactionId": "c1",
                "status": "completed",
                "summary": [audio],
            }),
        ];

        for update in updates {
            let notification: SessionNotification =
                serde_json::from_value(serde_json::json!({ "sessionId": "s", "update": update }))
                    .expect("a notification");
            let linked = serde_json::to_value(link_agent_media(notification, &sessions_dir).await)
                .expect("json");
            let block = linked["update"]
                .get("content")
                .unwrap_or(&linked["update"]["summary"][0]);

            assert_stored_link(block, "audio.wav", "audio/wav", b"RIFF", &sessions_dir).await;
        }
    }

    #[tokio::test]
    async fn an_agent_audio_block_is_stored_and_linked() {
        let dir = tempfile::tempdir().expect("temp dir");
        let sessions_dir = dir.path().join("sessions");
        let audio: ContentBlock = serde_json::from_value(
            serde_json::json!({ "type": "audio", "data": "UklGRg==", "mimeType": "audio/wav" }),
        )
        .expect("an audio block");

        let block = serde_json::to_value(linked(audio, &sessions_dir).await).expect("json");

        assert_stored_link(&block, "audio.wav", "audio/wav", b"RIFF", &sessions_dir).await;
    }

    #[tokio::test]
    async fn an_agent_blob_resource_is_stored_and_linked_under_its_name() {
        let dir = tempfile::tempdir().expect("temp dir");
        let sessions_dir = dir.path().join("sessions");
        let resource = |uri: &str, mime: serde_json::Value| -> ContentBlock {
            serde_json::from_value(serde_json::json!({
                "type": "resource",
                "resource": { "uri": uri, "blob": "JVBERg==", "mimeType": mime },
            }))
            .expect("a resource block")
        };

        let named = linked(
            resource("file:///t/report.pdf", "application/pdf".into()),
            &sessions_dir,
        )
        .await;
        let unnamed = linked(resource("mem://", serde_json::Value::Null), &sessions_dir).await;

        let named = serde_json::to_value(named).expect("json");
        assert_stored_link(
            &named,
            "report.pdf",
            "application/pdf",
            b"%PDF",
            &sessions_dir,
        )
        .await;
        let unnamed = serde_json::to_value(unnamed).expect("json");
        assert_stored_link(
            &unnamed,
            "resource.bin",
            "application/octet-stream",
            b"%PDF",
            &sessions_dir,
        )
        .await;
    }

    #[tokio::test]
    async fn an_agent_text_resource_is_left_as_acp_sent_it() {
        let dir = tempfile::tempdir().expect("temp dir");
        let sessions_dir = dir.path().join("sessions");
        let text: ContentBlock = serde_json::from_value(serde_json::json!({
            "type": "resource",
            "resource": { "uri": "file:///t/a.rs", "text": "fn main() {}", "mimeType": "text/x-rust" },
        }))
        .expect("a resource block");

        assert_eq!(linked(text.clone(), &sessions_dir).await, text);
    }

    #[tokio::test]
    async fn a_prompt_audio_and_blob_resource_are_stored_and_linked_and_its_text_resource_kept() {
        let dir = tempfile::tempdir().expect("temp dir");
        let sessions_dir = dir.path().join("sessions");
        let prompt: Vec<v2::ContentBlock> = serde_json::from_value(serde_json::json!([
            { "type": "audio", "data": "UklGRg==", "mimeType": "audio/wav" },
            { "type": "resource", "resource": { "uri": "file:///t/r.pdf", "blob": "JVBERg==", "mimeType": "application/pdf" } },
            { "type": "resource", "resource": { "uri": "file:///t/a.rs", "text": "fn main() {}" } },
        ]))
        .expect("a prompt");

        let linked =
            serde_json::to_value(link_prompt_media(&prompt, &sessions_dir).await).expect("json");

        assert_stored_link(&linked[0], "audio.wav", "audio/wav", b"RIFF", &sessions_dir).await;
        assert_stored_link(
            &linked[1],
            "r.pdf",
            "application/pdf",
            b"%PDF",
            &sessions_dir,
        )
        .await;
        assert_eq!(linked[2], serde_json::to_value(&prompt[2]).expect("json"));
    }

    #[tokio::test]
    async fn the_same_bytes_are_kept_once() {
        let dir = tempfile::tempdir().expect("temp dir");
        let store = Store::media(&dir.path().join("sessions"));
        let first = store.keep(b"png", "image/png").await.expect("kept");
        let again = store.keep(b"png", "image/png").await.expect("kept");
        assert_eq!(first, again);
        let (path, mime_type) = store.held(&first).await.expect("held");
        assert_eq!(std::fs::read(path).expect("read"), b"png");
        assert_eq!(mime_type, "image/png");
        assert!(store.held("../sessions").await.is_none());
    }

    #[tokio::test]
    async fn the_same_bytes_kept_as_two_types_read_as_each() {
        let dir = tempfile::tempdir().expect("temp dir");
        let store = Store::uploads(&dir.path().join("sessions"));
        let opaque = store
            .keep(b"png", "application/octet-stream")
            .await
            .expect("kept");
        let image = store.keep(b"png", "image/png").await.expect("kept");
        assert_ne!(opaque, image);
        assert_eq!(store.held(&image).await.expect("held").1, "image/png");
        assert_eq!(
            store.held(&opaque).await.expect("held").1,
            "application/octet-stream"
        );
    }
}
