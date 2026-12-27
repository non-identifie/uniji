//! The host's default directory as the one browsable root, listed with `resourceList` and read
//! with `resourceRead`.

use std::path::{Path, PathBuf};

use ahp::ClientError;
use ahp_types::ROOT_RESOURCE_URI;
use ahp_types::commands::{ResourceListParams, ResourceListResult, ResourceType};
use uniji_protocol::directory::{DirectoryEntry, DirectoryListing, ListDirectoryRequest};
use uniji_protocol::envelope::RpcError;
use uniji_protocol::file::FetchFileRequest;
use uniji_server::backend::Reply;
use uniji_server::file_links::{self, sniff};
use uniji_server::upload::MAX_UPLOAD;

use super::Hub;
use crate::list;
use crate::reader::Lookup;

impl Hub {
    /// The one browsable root: the directory the host starts a session in by default.
    pub(crate) fn root(&self) -> Option<PathBuf> {
        self.reader.root().map(Path::to_path_buf)
    }

    fn inside(&self, path: &Path) -> Option<PathBuf> {
        self.reader.inside(path)
    }

    /// Serves `_sh.uniji/directory/list` inside the host's default directory.
    ///
    /// # Errors
    ///
    /// `notAbsolute` for a relative path, `PATH_NOT_BROWSABLE` for one that is not a directory
    /// the host serves inside its default one, and `unreachable` when the host cannot be asked.
    pub async fn list_directory(&self, params: ListDirectoryRequest) -> Reply {
        if let Some(path) = params.path.as_deref() {
            uniji_server::directory::admit(path)?;
        }
        let asked = params.path.clone().or_else(|| self.root());
        let refused = || {
            RpcError::path_not_browsable(
                asked
                    .as_deref()
                    .map_or_else(String::new, |path| path.display().to_string()),
            )
        };
        let resolved = match asked.as_deref() {
            Some(path) => self.reader.resolved_inside(path).await?,
            None => None,
        };
        let directory = resolved
            .filter(|resolved| resolved.kind == ResourceType::Directory)
            .map(|resolved| resolved.path)
            .ok_or_else(refused)?;
        let listed: ResourceListResult = self
            .client()
            .request(
                "resourceList",
                ResourceListParams {
                    channel: ROOT_RESOURCE_URI.to_string(),
                    meta: None,
                    uri: list::file_uri(&directory),
                },
            )
            .await
            .map_err(|error| match error {
                ClientError::Rpc(_) => refused(),
                error => RpcError::unreachable(error.to_string()),
            })?;
        let mut entries: Vec<DirectoryEntry> = listed
            .entries
            .into_iter()
            .filter(|entry| !entry.name.is_empty() && !entry.name.contains('/'))
            .map(|entry| DirectoryEntry {
                path: directory.join(&entry.name),
                browsable: entry.r#type == "directory",
                name: entry.name,
                is_repo_root: None,
            })
            .collect();
        entries.sort_by(|a, b| {
            b.browsable
                .cmp(&a.browsable)
                .then_with(|| a.name.cmp(&b.name))
        });
        let parent = directory
            .parent()
            .filter(|parent| self.inside(parent).is_some())
            .map(Path::to_path_buf);
        serde_json::to_value(DirectoryListing {
            path: Some(directory),
            parent,
            entries,
            is_git: None,
            truncated: None,
        })
        .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// A file inside the host's default directory, read as a browsable root's file.
    // docs/protocol/files.md § Reading a file in a browsable root
    pub(crate) async fn fetch_path(&self, params: &FetchFileRequest, path: &Path) -> Reply {
        let uri = params.uri.as_str();
        if self.root().is_none() {
            return Err(RpcError::invalid_params(format!(
                "{uri} is not a URI this server issued"
            )));
        }
        let not_found = || RpcError::resource_not_found(uri);
        let resolved = self
            .reader
            .resolved_inside(path)
            .await?
            .filter(|resolved| resolved.kind == ResourceType::File)
            .ok_or_else(not_found)?;
        if params.preview.is_none()
            && let Some(size) = resolved.size
        {
            uniji_server::fetch::within(uri, size, MAX_UPLOAD)?;
        }
        let path = resolved.path;
        let bytes = self.reader.read(&path).await?.ok_or_else(not_found)?;
        if params.preview.is_none() {
            uniji_server::fetch::within(
                uri,
                u64::try_from(bytes.len()).unwrap_or(u64::MAX),
                MAX_UPLOAD,
            )?;
        }
        let mime_type = sniff::media_type(&bytes, &path);
        if !sniff::is_served_by_path(&mime_type) {
            return Err(not_found());
        }
        let links = match (&params.preview, std::str::from_utf8(&bytes)) {
            (None, Ok(text)) if mime_type == "text/markdown" => {
                let mut lookup = Lookup {
                    reader: &self.reader,
                    base: path.parent().map(Path::to_path_buf),
                };
                file_links::markdown_file_links(text, &mut lookup, file_links::DEADLINE).await
            }
            _ => Vec::new(),
        };
        uniji_server::fetch::linked(uri, bytes, mime_type, params.preview, &links).await
    }

    /// A message's link to a host file, which resolves only in the session whose transcript
    /// holds it.
    // docs/protocol/files.md § Fetching a file
    pub(crate) async fn fetch_linked(&self, params: &FetchFileRequest) -> Reply {
        let uri = params.uri.as_str();
        let not_found = || RpcError::resource_not_found(uri);
        let live = params
            .session_id
            .as_deref()
            .and_then(|id| self.open.get(id))
            .ok_or_else(not_found)?;
        let linked = file_links::linked_host_file(live.transcript.lock().await.entries(), uri);
        let (path, mime_type) = linked.ok_or_else(not_found)?;
        let bytes = self.reader.read(&path).await?.ok_or_else(not_found)?;
        if params.preview.is_none() {
            uniji_server::fetch::within(
                uri,
                u64::try_from(bytes.len()).unwrap_or(u64::MAX),
                MAX_UPLOAD,
            )?;
        }
        let owned = uri.to_string();
        let preview = params.preview;
        let blob = tokio::task::spawn_blocking(move || {
            uniji_server::fetch::blob(&owned, bytes, mime_type, preview)
        })
        .await
        .map_err(|error| RpcError::internal_error(error.to_string()))??;
        serde_json::to_value(blob).map_err(|error| RpcError::internal_error(error.to_string()))
    }
}
