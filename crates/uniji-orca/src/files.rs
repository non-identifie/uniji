//! The host's folders, the files inside a known workspace, and the paths a message names.
//! The Orca backend page § Directories, § Files

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use uniji_protocol::directory::{DirectoryEntry, DirectoryListing, ListDirectoryRequest};
use uniji_protocol::envelope::RpcError;
use uniji_protocol::file::{FetchFileRequest, PreviewSize};
use uniji_server::backend::Reply;
use uniji_server::file_links::sniff::{self, SNIFF_BYTES, media_type};
use uniji_server::file_links::{self, FileLookup, Found, absolute_path, lexical};
use uniji_server::list_feed::ListFeed;
use uniji_server::upload::MAX_UPLOAD;

use crate::hub::{Hub, encoded, failure, read_workspaces};
use crate::link::{Link, LinkError};
use crate::list::Sessions;
use crate::media;

/// The connect waits on the home, which is not worth failing it.
const HOME_WAIT: Duration = Duration::from_secs(5);
/// Under `files.readChunk`'s 512 KiB ceiling.
const RANGE_BYTES: u64 = 256 * 1024;

pub(crate) async fn browse(link: &Link, path: &str, mark_git: bool) -> Result<Value, LinkError> {
    let mut params = json!({"path": path});
    if mark_git {
        params["markGitRepos"] = true.into();
    }
    link.request("files.browseServerDir", &params).await
}

/// The host's home, where an empty browse lands.
pub(crate) async fn home(link: &Link) -> Option<String> {
    let answer = tokio::time::timeout(HOME_WAIT, browse(link, "", false))
        .await
        .ok()?
        .inspect_err(|error| tracing::debug!(%error, "reading Orca's home"))
        .ok()?;
    answer["resolvedPath"].as_str().map(ToString::to_string)
}

/// Orca bounds no browsing, so the root is the whole host and every listing but `/` has a parent.
fn listing(answer: &Value) -> Option<DirectoryListing> {
    let directory = PathBuf::from(answer["resolvedPath"].as_str()?);
    // Absent from a host that marks no repositories.
    let marked = answer["isGitRepo"].as_bool();
    let mut entries: Vec<DirectoryEntry> = answer["entries"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|row| {
            let name = row["name"].as_str()?;
            let browsable = row["isDirectory"] == true;
            Some(DirectoryEntry {
                name: name.to_string(),
                path: directory.join(name),
                browsable,
                is_repo_root: (browsable && marked.is_some()).then(|| row["isGitRepo"] == true),
            })
        })
        .collect();
    entries.sort_by(|a, b| {
        b.browsable
            .cmp(&a.browsable)
            .then_with(|| a.name.cmp(&b.name))
    });
    Some(DirectoryListing {
        parent: directory.parent().map(Path::to_path_buf),
        path: Some(directory),
        entries,
        is_git: (marked == Some(true)).then_some(true),
        truncated: None,
    })
}

/// The workspaces Orca knows: each id, and where it is on the host.
#[derive(Debug, Default)]
pub(crate) struct Workspaces(Vec<(String, PathBuf)>);

impl Workspaces {
    fn of(listed: &Value) -> Self {
        Self(
            listed["worktrees"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|row| {
                    let id = row["worktreeId"].as_str()?.to_string();
                    Some((id, PathBuf::from(row["path"].as_str()?)))
                })
                .collect(),
        )
    }

    pub(crate) async fn read(link: &Link) -> Option<Self> {
        read_workspaces(link).await.map(|listed| Self::of(&listed))
    }

    pub(crate) fn is_root(&self, path: &Path) -> bool {
        self.0.iter().any(|(_, root)| root == path)
    }

    /// The innermost workspace holding `path`, which must be [`lexical`], and `path` below it.
    fn innermost<'p>(&self, path: &'p Path) -> Option<(&str, &'p Path)> {
        self.0
            .iter()
            .filter_map(|(id, root)| Some((id.as_str(), path.strip_prefix(root).ok()?)))
            .min_by_key(|(_, below)| below.components().count())
    }

    /// The innermost workspace holding `path`, and how many folders below its root that is.
    pub(crate) fn holding(&self, path: &Path) -> Option<(&str, usize)> {
        self.innermost(path)
            .map(|(id, below)| (id, below.components().count()))
    }

    /// The `worktreeId` of the folder workspace at `path`.
    pub(crate) fn folder_at(&self, path: &Path) -> Option<&str> {
        self.0
            .iter()
            .find(|(id, root)| root == path && id.starts_with("folder:"))
            .map(|(id, _)| id.as_str())
    }

    fn root(&self, id: &str) -> Option<&Path> {
        let (_, root) = self.0.iter().find(|(known, _)| known == id)?;
        Some(root)
    }

    /// The file at `path`, addressed in the innermost workspace holding it. `path` must be
    /// [`lexical`], as the text's own `..` would otherwise climb out of the root it starts with.
    fn file<'a>(&self, link: &'a Link, path: &Path) -> Option<HostFile<'a>> {
        let (id, below) = self.innermost(path)?;
        let parts: Vec<&str> = below
            .components()
            .map(|part| part.as_os_str().to_str())
            .collect::<Option<_>>()?;
        (!parts.is_empty()).then(|| HostFile {
            link,
            worktree: format!("id:{id}"),
            relative: parts.join("/"),
        })
    }
}

/// A file in a workspace. Orca authorizes each read, and follows a symlink that sits inside a
/// workspace wherever it points (`runtime-read-authorized-path.ts`).
struct HostFile<'a> {
    link: &'a Link,
    worktree: String,
    relative: String,
}

impl HostFile<'_> {
    /// Its size, `None` for a directory.
    async fn size(&self) -> Result<Option<u64>, LinkError> {
        let params = json!({"worktree": self.worktree, "relativePath": self.relative});
        let stat = self.link.request("files.stat", &params).await?;
        Ok((stat["isDirectory"] != true)
            .then(|| stat["size"].as_u64())
            .flatten())
    }

    /// Up to `length` bytes at `offset`, and whether they end the file. `None` for an answer that
    /// would pass a part of the file off as the whole.
    async fn range(&self, offset: u64, length: u64) -> Result<Option<(Vec<u8>, bool)>, LinkError> {
        let params = json!({"worktree": self.worktree, "relativePath": self.relative,
            "offset": offset, "length": length});
        let read = self.link.request("files.readChunk", &params).await?;
        let bytes = read["contentBase64"]
            .as_str()
            .and_then(|base64| data_encoding::BASE64.decode(base64.as_bytes()).ok());
        Ok(bytes
            .zip(read["eof"].as_bool())
            .filter(|(bytes, ended)| *ended || !bytes.is_empty()))
    }
}

/// What a read by path or by a message's link may answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Wanted {
    ServedByPath,
    Any,
}

/// The whole of `file`, and its type read from its bytes. Past [`MAX_UPLOAD`] it is refused.
async fn read_file(
    file: &HostFile<'_>,
    path: &Path,
    uri: &str,
    preview: Option<PreviewSize>,
    wanted: Wanted,
) -> Result<(Vec<u8>, String), RpcError> {
    let not_found = || RpcError::resource_not_found(uri);
    let refused = |error: LinkError| media::refusal(uri, &error);
    let size = file.size().await.map_err(refused)?.ok_or_else(not_found)?;
    let head = file.range(0, SNIFF_BYTES).await.map_err(refused)?;
    let (mut bytes, mut ended) = head.ok_or_else(not_found)?;
    let mime_type = media_type(&bytes, path);
    if wanted == Wanted::ServedByPath && !sniff::is_served_by_path(&mime_type) {
        return Err(not_found());
    }
    let over = |size: u64| match preview {
        Some(_) => Err(RpcError::no_preview(format!(
            "{uri} is over the {MAX_UPLOAD} bytes a preview is drawn from"
        ))),
        None => uniji_server::fetch::within(uri, size, MAX_UPLOAD),
    };
    over_limit(size, &over)?;
    while !ended {
        let offset = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
        let next = file.range(offset, RANGE_BYTES).await.map_err(refused)?;
        let (part, last) = next.ok_or_else(not_found)?;
        bytes.extend(part);
        ended = last;
        // The file may grow while it is read.
        over_limit(u64::try_from(bytes.len()).unwrap_or(u64::MAX), &over)?;
    }
    Ok((bytes, mime_type))
}

fn over_limit(size: u64, over: &impl Fn(u64) -> Result<(), RpcError>) -> Result<(), RpcError> {
    if size > MAX_UPLOAD {
        over(size)
    } else {
        Ok(())
    }
}

/// Which paths a text names that a link can be made to.
struct Lookup<'a> {
    link: &'a Link,
    workspaces: Workspaces,
    cwd: Option<PathBuf>,
    home: Option<&'a Path>,
}

impl FileLookup for Lookup<'_> {
    fn base(&self) -> Option<&Path> {
        self.cwd.as_deref()
    }

    async fn file(&mut self, path: &str) -> Option<Found> {
        let absolute = absolute_path(path, self.cwd.as_deref(), self.home)?;
        let file = self.workspaces.file(self.link, &absolute)?;
        file.size().await.ok()??;
        let (head, _) = file.range(0, SNIFF_BYTES).await.ok()??;
        Some(Found::at(&absolute, media_type(&head, &absolute)))
    }
}

/// What a turn's end needs to link the files its messages name.
#[derive(Debug, Clone)]
pub(crate) struct Linking {
    pub(crate) link: Arc<Link>,
    pub(crate) sessions: Arc<ListFeed<Sessions>>,
    pub(crate) home: Option<PathBuf>,
}

impl Linking {
    pub(crate) async fn lookup(&self, session_id: &str) -> Option<impl FileLookup + Send> {
        let Some(workspaces) = Workspaces::read(&self.link).await else {
            tracing::warn!(session_id, "no workspace list to link files under");
            return None;
        };
        let cwd = {
            let sessions = self.sessions.lock();
            sessions.launch_directory(session_id).or_else(|| {
                let workspace = sessions.workspace(session_id)?;
                workspaces.root(&workspace).map(Path::to_path_buf)
            })
        };
        Some(Lookup {
            link: &self.link,
            workspaces,
            cwd,
            home: self.home.as_deref(),
        })
    }
}

impl Hub {
    pub(crate) async fn list_directory(&self, params: ListDirectoryRequest) -> Reply {
        let asked = match params.path.as_deref() {
            Some(path) => {
                uniji_server::directory::admit(path)?;
                Some(path)
            }
            None => None,
        };
        let text = asked.and_then(Path::to_str).unwrap_or_default();
        let answer = browse(&self.link, text, true).await;
        let listed = match (answer, asked) {
            (Ok(answer), _) => listing(&answer),
            (Err(LinkError::Refused(refused)), Some(path)) if refused.code != "closed" => {
                tracing::debug!(%refused, "Orca would not list a folder");
                return Err(RpcError::path_not_browsable(path.display()));
            }
            (Err(error), Some(_)) => return Err(failure(error)),
            // The entry screen never fails.
            (Err(error), None) => {
                tracing::warn!(%error, "listing Orca's home");
                None
            }
        };
        encoded(&listed.unwrap_or_default())
    }

    /// The protocol specification's *Files* page § Reading a file in a browsable root, the roots
    /// being the workspaces Orca knows.
    pub(crate) async fn fetch_path(&self, params: &FetchFileRequest, path: &Path) -> Reply {
        let uri = params.uri.as_str();
        let not_found = || RpcError::resource_not_found(uri);
        let path = lexical(path).ok_or_else(not_found)?;
        let workspaces = self.workspaces().await?;
        let file = workspaces.file(&self.link, &path).ok_or_else(not_found)?;
        let (bytes, mime_type) =
            read_file(&file, &path, uri, params.preview, Wanted::ServedByPath).await?;
        let links = match (&params.preview, std::str::from_utf8(&bytes)) {
            (None, Ok(text)) if mime_type == "text/markdown" => {
                let mut lookup = Lookup {
                    link: &self.link,
                    workspaces,
                    cwd: path.parent().map(Path::to_path_buf),
                    home: self.home.as_deref().map(Path::new),
                };
                file_links::markdown_file_links(text, &mut lookup, file_links::DEADLINE).await
            }
            _ => Vec::new(),
        };
        uniji_server::fetch::linked(uri, bytes, mime_type, params.preview, &links).await
    }

    /// A file a message of the session links, read in the workspace holding it.
    pub(crate) async fn fetch_named(
        &self,
        params: &FetchFileRequest,
        path: &Path,
        mime_type: String,
    ) -> Reply {
        let uri = params.uri.as_str();
        let workspaces = self.workspaces().await?;
        let file = workspaces
            .file(&self.link, path)
            .ok_or_else(|| RpcError::resource_not_found(uri))?;
        let (bytes, _) = read_file(&file, path, uri, params.preview, Wanted::Any).await?;
        uniji_server::fetch::linked(uri, bytes, mime_type, params.preview, &[]).await
    }

    pub(crate) async fn workspaces(&self) -> Result<Workspaces, RpcError> {
        Workspaces::read(&self.link)
            .await
            .ok_or_else(|| failure("Orca did not list its workspaces"))
    }
}
