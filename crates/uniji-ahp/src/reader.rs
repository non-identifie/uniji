//! Files on the host inside the one browsable root, read with `resourceRead`.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use ahp::{Client, ClientError};
use ahp_types::ROOT_RESOURCE_URI;
use ahp_types::commands::{
    ContentEncoding, ResourceReadParams, ResourceReadResult, ResourceResolveParams,
    ResourceResolveResult, ResourceType,
};
use uniji_protocol::envelope::RpcError;
use uniji_server::file_links::{self, FileLookup, Found, sniff};

use crate::{connect, list};

/// Why [`Reader::content`] read nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NoContent {
    /// The connection closed before the host answered.
    CutOff,
    /// The host serves no text there, or did not answer in time.
    Unread,
}

/// Reads through whichever connection the hub holds now, so a redial reaches it too.
#[derive(Clone)]
pub(crate) struct Reader {
    client: Arc<Mutex<Client>>,
    root: Option<PathBuf>,
    /// The root as the host resolves it, read once.
    canonical_root: Arc<tokio::sync::OnceCell<Option<PathBuf>>>,
}

/// A path the host resolved inside the root: where its symbolic links lead, and what is there.
pub(crate) struct Resolved {
    pub path: PathBuf,
    pub kind: ResourceType,
    pub size: Option<u64>,
}

impl Reader {
    pub(crate) fn new(client: Arc<Mutex<Client>>, root: Option<PathBuf>) -> Self {
        Self {
            client,
            root,
            canonical_root: Arc::default(),
        }
    }

    fn client(&self) -> Client {
        self.client
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Where `path` leads on the host, symbolic links followed, and what is there; none when
    /// nothing is, or the host cannot say.
    async fn resolve(&self, path: &Path) -> Result<Option<Resolved>, RpcError> {
        let resolved: Result<ResourceResolveResult, _> = self
            .client()
            .request(
                "resourceResolve",
                ResourceResolveParams {
                    channel: ROOT_RESOURCE_URI.to_string(),
                    meta: None,
                    uri: list::file_uri(path),
                    follow_symlinks: Some(true),
                },
            )
            .await;
        match resolved {
            Ok(resolved) => Ok(list::path(&resolved.uri).map(|path| Resolved {
                path,
                kind: resolved.r#type,
                size: resolved.size.and_then(|size| u64::try_from(size).ok()),
            })),
            Err(ClientError::Rpc(_)) => Ok(None),
            Err(error) => Err(RpcError::unreachable(error.to_string())),
        }
    }

    /// `path` as the host resolves it, when that is inside the root as the host resolves it too.
    pub(crate) async fn resolved_inside(&self, path: &Path) -> Result<Option<Resolved>, RpcError> {
        let Some(path) = self.inside(path) else {
            return Ok(None);
        };
        let Some(root) = self
            .canonical_root
            .get_or_try_init(|| async {
                let root = self.root().map(Path::to_path_buf);
                match root {
                    Some(root) => Ok(self.resolve(&root).await?.map(|resolved| resolved.path)),
                    None => Ok::<_, RpcError>(None),
                }
            })
            .await?
            .clone()
        else {
            return Ok(None);
        };
        Ok(self
            .resolve(&path)
            .await?
            .filter(|resolved| resolved.path.starts_with(&root)))
    }

    /// The directory the host starts a session in by default.
    pub(crate) fn root(&self) -> Option<&Path> {
        self.root.as_deref()
    }

    /// `path`, read lexically, when it sits inside the root as written or as the host resolves it.
    pub(crate) fn inside(&self, path: &Path) -> Option<PathBuf> {
        let root = self.root()?;
        let canonical = self.canonical_root.get().cloned().flatten();
        file_links::lexical(path).filter(|path| {
            path.starts_with(root)
                || canonical
                    .as_ref()
                    .is_some_and(|root| path.starts_with(root))
        })
    }

    /// The bytes of the file at `path`, or none when the host serves none there.
    pub(crate) async fn read(&self, path: &Path) -> Result<Option<Vec<u8>>, RpcError> {
        self.read_range(path, None).await
    }

    /// At least the first `length` bytes, or the whole file from a host that ignores a range.
    async fn read_range(
        &self,
        path: &Path,
        length: Option<i64>,
    ) -> Result<Option<Vec<u8>>, RpcError> {
        let uri = list::file_uri(path);
        match self.resource_read(ROOT_RESOURCE_URI, uri, length).await {
            Ok(read) => Ok(decoded(read)),
            Err(ClientError::Rpc(_)) => Ok(None),
            Err(error) => Err(RpcError::unreachable(error.to_string())),
        }
    }

    async fn resource_read(
        &self,
        channel: &str,
        uri: String,
        length: Option<i64>,
    ) -> Result<ResourceReadResult, ClientError> {
        let params = ResourceReadParams {
            channel: channel.to_string(),
            meta: None,
            uri,
            encoding: None,
            position: None,
            length,
        };
        self.client().request("resourceRead", params).await
    }

    /// The text of the resource `uri` names, which `channel` publishes, read by `until`.
    pub(crate) async fn content(
        &self,
        channel: &str,
        uri: &str,
        until: tokio::time::Instant,
    ) -> Result<String, NoContent> {
        let read = self.resource_read(channel, uri.to_string(), None);
        let read = tokio::time::timeout_at(until, read)
            .await
            .map_err(|_| NoContent::Unread)?;
        let read = read.map_err(|error| {
            if connect::cut_off(&error) {
                NoContent::CutOff
            } else {
                NoContent::Unread
            }
        })?;
        decoded(read)
            .and_then(|bytes| String::from_utf8(bytes).ok())
            .ok_or(NoContent::Unread)
    }

    /// The file at `path` inside the root, typed by its first bytes.
    async fn found(&self, path: &Path) -> Option<Found> {
        let resolved = self.resolved_inside(path).await.ok()??;
        if resolved.kind != ResourceType::File {
            return None;
        }
        let path = resolved.path;
        let length = i64::try_from(sniff::SNIFF_BYTES).ok();
        let head = self.read_range(&path, length).await.ok()??;
        let head = &head[..head.len().min(usize::try_from(sniff::SNIFF_BYTES).ok()?)];
        let mime_type = sniff::media_type(head, &path);
        Some(Found::at(path, mime_type))
    }
}

/// The bytes a read answered, or none when its base64 does not decode.
fn decoded(read: ResourceReadResult) -> Option<Vec<u8>> {
    match read.encoding {
        ContentEncoding::Utf8 => Some(read.data.into_bytes()),
        ContentEncoding::Base64 => data_encoding::BASE64.decode(read.data.as_bytes()).ok(),
    }
}

/// Resolves a candidate from `base`, inside the root. AHP names no home, so `~/` resolves to
/// nothing.
pub(crate) struct Lookup<'a> {
    pub reader: &'a Reader,
    pub base: Option<PathBuf>,
}

impl FileLookup for Lookup<'_> {
    fn base(&self) -> Option<&Path> {
        self.base.as_deref()
    }

    async fn file(&mut self, path: &str) -> Option<Found> {
        let joined = file_links::joined_path(path, self.base.as_deref(), None)?;
        self.reader.found(&joined).await
    }
}
