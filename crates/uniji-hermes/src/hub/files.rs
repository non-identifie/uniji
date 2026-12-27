//! The dashboard's `/api/fs` routes, with its default directory as the one browsable root:

use std::path::{Path, PathBuf};

use futures::stream::{self, StreamExt};
use hyper::{Method, StatusCode};
use serde_json::json;
use uniji_protocol::directory::{DirectoryEntry, DirectoryListing, ListDirectoryRequest};
use uniji_protocol::entry::EntryBody;
use uniji_protocol::envelope::{RpcError, error_code};
use uniji_protocol::file::FetchFileRequest;
use uniji_protocol::prompt::{BlobResourceContents, file_path, media_id};
use uniji_server::backend::Reply;
use uniji_server::file_links::{self, FileLookup, Found, host_media_name, sniff};
use uniji_server::transcript::Sink;
use uniji_server::upload::{MAX_UPLOAD, mime_for};

use super::{Hub, gateway_failure, locked, query_escaped};
use crate::bots;
use crate::login::RouteAnswer;
use crate::media;

/// The largest file `GET /api/fs/read-data-url` returns.
/// Hermes `hermes_constants.py`, `WEBAPP_ATTACHMENT_MAX_BYTES`
pub(super) const READ_BYTES_MAX: u64 = 16 * 1024 * 1024;

/// `GET /api/fs/git-root` answers one path at a time.
const GIT_ROOT_READS: usize = 8;

/// What `GET /api/fs/read-text` answers of a file: its head, decoded with replacement.
struct TextFile {
    /// Symlinks resolved.
    path: PathBuf,
    text: String,
    byte_size: u64,
    binary: bool,
}

impl TextFile {
    /// A text file's type, `None` for any other. A head Hermes had to repair decoded no
    /// UTF-8, so its replacement characters say nothing of the bytes.
    fn text_type(&self) -> Option<String> {
        if self.binary || self.text.contains(char::REPLACEMENT_CHARACTER) {
            return None;
        }
        let mime_type = sniff::media_type(self.text.as_bytes(), &self.path);
        sniff::is_text(&mime_type).then_some(mime_type)
    }
}

fn to_value(listing: DirectoryListing) -> Reply {
    serde_json::to_value(listing).map_err(|error| RpcError::internal_error(error.to_string()))
}

fn with_path(route: &str, path: &Path) -> String {
    format!("{route}?path={}", query_escaped(&path.to_string_lossy()))
}

impl Hub {
    /// Hermes before 0.21.6 has no `/api/fs` routes, and answers this one 404.
    pub(super) async fn read_default_cwd(&self) {
        let found = match self
            .signed_in(Method::GET, "/api/fs/default-cwd", None)
            .await
        {
            Ok(RouteAnswer::Done(body)) => body["cwd"]
                .as_str()
                .map(PathBuf::from)
                .filter(|cwd| cwd.is_absolute()),
            Ok(RouteAnswer::Failed(StatusCode::NOT_FOUND, _)) => None,
            Ok(answer) => {
                tracing::warn!("reading the dashboard's default directory: {answer:?}");
                return;
            }
            Err(error) => {
                tracing::warn!(
                    "reading the dashboard's default directory: {}",
                    error.message
                );
                return;
            }
        };
        *locked(&self.root) = found;
    }

    /// The one browsable root: the directory the dashboard starts a session in by default.
    pub fn root(&self) -> Option<PathBuf> {
        locked(&self.root).clone()
    }

    fn inside(&self, path: &Path) -> bool {
        self.root().is_some_and(|root| path.starts_with(root))
    }

    /// The protocol specification's *Directories* page, inside the dashboard's default directory.
    pub(crate) async fn list_directory(&self, params: ListDirectoryRequest) -> Reply {
        if let Some(path) = params.path.as_deref() {
            uniji_server::directory::admit(path)?;
        }
        let Some(asked) = params.path.clone() else {
            return match self.root() {
                Some(root) => match self.list_inside(&root).await {
                    Err(error) if error.code == error_code::PATH_NOT_BROWSABLE => {
                        to_value(DirectoryListing::default())
                    }
                    listed => listed,
                },
                None => to_value(DirectoryListing::default()),
            };
        };
        self.list_inside(&asked).await
    }

    async fn list_inside(&self, asked: &Path) -> Reply {
        let refused = || RpcError::path_not_browsable(asked.display());
        let directory = file_links::lexical(asked)
            .filter(|path| self.inside(path))
            .ok_or_else(refused)?;
        let (listed, reached) = tokio::join!(
            self.entries(&directory),
            self.reached_without_links(&directory)
        );
        let rows = listed?.ok_or_else(refused)?;
        if !reached? {
            return Err(refused());
        }
        let (is_git, mut entries) = tokio::join!(
            self.git_root(&directory),
            stream::iter(rows)
                .map(|(name, browsable)| {
                    let path = directory.join(&name);
                    async move {
                        let is_repo_root = if browsable {
                            self.git_root(&path)
                                .await
                                .map(|root| root.as_deref() == Some(path.as_path()))
                        } else {
                            None
                        };
                        DirectoryEntry {
                            name,
                            path,
                            browsable,
                            is_repo_root,
                        }
                    }
                })
                .buffered(GIT_ROOT_READS)
                .collect::<Vec<_>>()
        );
        entries.sort_by(|a, b| {
            b.browsable
                .cmp(&a.browsable)
                .then_with(|| a.name.cmp(&b.name))
        });
        let parent = directory
            .parent()
            .filter(|parent| self.inside(parent))
            .map(Path::to_path_buf);
        to_value(DirectoryListing {
            path: Some(directory),
            parent,
            entries,
            is_git: is_git.map(|root| root.is_some()),
            truncated: None,
        })
    }

    /// `GET /api/fs/list` of `directory`: each row's name and whether it opens, `None` when
    /// Hermes cannot list it.
    async fn entries(&self, directory: &Path) -> Result<Option<Vec<(String, bool)>>, RpcError> {
        let RouteAnswer::Done(listed) = self
            .signed_in(Method::GET, &with_path("/api/fs/list", directory), None)
            .await?
        else {
            return Ok(None);
        };
        if listed.get("error").is_some_and(|error| !error.is_null()) {
            return Ok(None);
        }
        Ok(Some(
            listed["entries"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|entry| {
                    let name = entry["name"].as_str()?;
                    (!name.is_empty() && !name.contains('/'))
                        .then(|| (name.to_string(), entry["isDirectory"] == true))
                })
                .collect(),
        ))
    }

    /// Whether each directory from the root down to `directory` is listed by its parent as one.
    /// Hermes lists through a symbolic link and names no canonical path, and its rows read a
    /// link as what it is, so a directory reached through one is not.
    async fn reached_without_links(&self, directory: &Path) -> Result<bool, RpcError> {
        let Some(root) = self.root() else {
            return Ok(false);
        };
        let Ok(below) = directory.strip_prefix(&root) else {
            return Ok(false);
        };
        let steps: Vec<(PathBuf, String)> = below
            .components()
            .scan(root, |parent, part| {
                let name = part.as_os_str().to_string_lossy().into_owned();
                let step = (parent.clone(), name);
                parent.push(part);
                Some(step)
            })
            .collect();
        let listings =
            futures::future::join_all(steps.iter().map(|(parent, _)| self.entries(parent))).await;
        for ((_, name), listed) in steps.iter().zip(listings) {
            let opens =
                listed?.is_some_and(|rows| rows.iter().any(|row| row == &(name.clone(), true)));
            if !opens {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// The repository holding `path`, `Some(None)` for none, and `None` when Hermes does not say.
    async fn git_root(&self, path: &Path) -> Option<Option<PathBuf>> {
        match self
            .signed_in(Method::GET, &with_path("/api/fs/git-root", path), None)
            .await
        {
            Ok(RouteAnswer::Done(body)) => Some(body["root"].as_str().map(PathBuf::from)),
            _ => None,
        }
    }

    /// What `GET /api/fs/read-text` answers of `path`, `None` when Hermes reads nothing there.
    /// A file over what the route reads at all answers 413 with no resolved path, so it is
    /// `None` too: whether it sits inside the root cannot be told.
    async fn read_text(&self, path: &Path) -> Result<Option<TextFile>, RpcError> {
        match self
            .signed_in(Method::GET, &with_path("/api/fs/read-text", path), None)
            .await?
        {
            RouteAnswer::Done(body) => {
                let Some(resolved) = body["path"].as_str().map(PathBuf::from) else {
                    return Ok(None);
                };
                let text = body["text"].as_str().unwrap_or_default().to_string();
                Ok(Some(TextFile {
                    path: resolved,
                    byte_size: body["byteSize"]
                        .as_u64()
                        .unwrap_or_else(|| u64::try_from(text.len()).unwrap_or(u64::MAX)),
                    binary: body["binary"] == true,
                    text,
                }))
            }
            // A credential store answers 403, which reads as a lapsed cookie twice.
            RouteAnswer::Unauthorized => Ok(None),
            RouteAnswer::Failed(status, _) if status.is_client_error() => Ok(None),
            RouteAnswer::Failed(status, _) => Err(RpcError::agent_failed(
                format!("the dashboard answered {status} to a file read"),
                None,
            )),
        }
    }

    /// The bytes of `path` by `GET /api/fs/read-data-url`, which follows links: whether it may
    /// be read is the caller's to settle first.
    async fn read_bytes(
        &self,
        path: &Path,
        profile: Option<&str>,
        uri: &str,
    ) -> Result<Vec<u8>, RpcError> {
        let not_found = || RpcError::resource_not_found(uri);
        let mut route = with_path("/api/fs/read-data-url", path);
        if let Some(profile) = profile {
            route = format!("{route}&profile={}", query_escaped(profile));
        }
        match self.signed_in(Method::GET, &route, None).await? {
            RouteAnswer::Done(body) => body["dataUrl"]
                .as_str()
                .and_then(crate::bots::data_url)
                .and_then(|(_, encoded)| data_encoding::BASE64.decode(encoded.as_bytes()).ok())
                .ok_or_else(|| {
                    RpcError::agent_failed("the dashboard answered no data URL for a file", None)
                }),
            RouteAnswer::Failed(StatusCode::PAYLOAD_TOO_LARGE, _) => Err(
                uniji_server::fetch::within(uri, READ_BYTES_MAX + 1, READ_BYTES_MAX)
                    .err()
                    .unwrap_or_else(not_found),
            ),
            RouteAnswer::Unauthorized => Err(not_found()),
            RouteAnswer::Failed(status, _) if status.is_client_error() => Err(not_found()),
            RouteAnswer::Failed(status, _) => Err(RpcError::agent_failed(
                format!("the dashboard answered {status} to a file read"),
                None,
            )),
        }
    }

    /// The protocol specification's *Files* page, § Fetching a file: a bot's avatar, an image a prompt carried,
    /// a file a reply handed over, or a file under the dashboard's default directory.
    ///
    /// # Errors
    ///
    /// The request's refusal, as an [`RpcError`].
    pub async fn fetch(&self, params: FetchFileRequest) -> Reply {
        if let Some(path) = file_path(&params.uri) {
            return self.fetch_path(&params, &path).await;
        }
        let Some(profile) = uniji_server::bot::avatar_bot(&params.uri) else {
            if let Some(path) = media_id(&params.uri).and_then(host_media_name) {
                return self.fetch_handed_over(&params, Path::new(&path)).await;
            }
            return self.uploads.fetch(&params, MAX_UPLOAD);
        };
        let gateway = self.gateway().await?;
        let asset = gateway
            .call(
                "profiles.get_asset",
                json!({"name": profile, "asset": "avatar"}),
            )
            .await
            .map_err(|error| gateway_failure(&error))?;
        let (mime, blob) = asset["data"]
            .as_str()
            .and_then(bots::data_url)
            .ok_or_else(|| RpcError::invalid_params(format!("{profile} has no avatar")))?;
        serde_json::to_value(BlobResourceContents::new(blob, &params.uri).mime_type(mime))
            .map_err(|error| RpcError::internal_error(error.to_string()))
    }

    /// The protocol specification's *Files* page, § Reading a file in a browsable root
    pub(super) async fn fetch_path(&self, params: &FetchFileRequest, path: &Path) -> Reply {
        let uri = params.uri.as_str();
        if self.root().is_none() {
            return Err(RpcError::invalid_params(format!(
                "{uri} is not a URI this server issued"
            )));
        }
        let not_found = || RpcError::resource_not_found(uri);
        let path = file_links::lexical(path)
            .filter(|path| self.inside(path))
            .ok_or_else(not_found)?;
        let file = self
            .read_text(&path)
            .await?
            .filter(|file| self.inside(&file.path))
            .ok_or_else(not_found)?;
        let within =
            uniji_server::fetch::within(uri, file.byte_size, READ_BYTES_MAX.min(MAX_UPLOAD));
        // Hermes gives no bytes of a file this large, so a binary one is typed by its name.
        if within.is_err() && file.binary && !sniff::is_served_by_path(mime_for(&file.path)) {
            return Err(not_found());
        }
        if within.is_err() && params.preview.is_some() {
            return Err(RpcError::no_preview(format!(
                "{uri} is over the {READ_BYTES_MAX} bytes a preview is drawn from"
            )));
        }
        within?;
        let bytes = self.read_bytes(&file.path, None, uri).await?;
        let mime_type = sniff::media_type(&bytes, &file.path);
        if !sniff::is_served_by_path(&mime_type) {
            return Err(not_found());
        }
        let links = match (params.preview, std::str::from_utf8(&bytes)) {
            (None, Ok(text)) if mime_type == "text/markdown" => {
                let mut lookup = Lookup {
                    hub: self,
                    cwd: file.path.parent().map(Path::to_path_buf),
                };
                file_links::markdown_file_links(text, &mut lookup, file_links::DEADLINE).await
            }
            _ => Vec::new(),
        };
        uniji_server::fetch::linked(uri, bytes, mime_type, params.preview, &links).await
    }

    /// The bytes of a file one of the session's replies handed over, inside the root or not.
    /// The Hermes backend page § Media in a reply
    pub(super) async fn fetch_handed_over(&self, params: &FetchFileRequest, path: &Path) -> Reply {
        let uri = params.uri.as_str();
        let not_found = || RpcError::resource_not_found(uri);
        let session = params.session_id.as_deref().ok_or_else(not_found)?;
        let live = self.live(session).await?;
        let linked = {
            let transcript = live.transcript.lock().await;
            // A prompt's links are the client's own, so only a reply's may open a host file.
            transcript
                .entries()
                .iter()
                .filter(|entry| matches!(entry.body, EntryBody::AgentMessage(_)))
                .find_map(|entry| file_links::content_link(std::slice::from_ref(entry), uri))
                .ok_or_else(not_found)?
                .mime_type
                .as_ref()
                .map(ToString::to_string)
        };
        let profile = self.profile_of(session);
        let bytes = self.read_bytes(path, profile.as_deref(), uri).await?;
        let mime_type = media::served_type(sniff::media_type(&bytes, path), linked.as_deref())
            .ok_or_else(not_found)?;
        uniji_server::fetch::linked(uri, bytes, mime_type, params.preview, &[]).await
    }

    /// Links the open turn before it ends. the protocol specification's *File links* page, § When links are written
    pub(super) async fn link_open_turn(&self, sink: &Sink<'_, ()>) {
        if self.root().is_none() {
            return;
        }
        let cwd = self
            .list
            .lock()
            .get(sink.session_id)
            .and_then(|row| row["cwd"].as_str())
            .map(PathBuf::from);
        let lookup = Lookup { hub: self, cwd };
        let kept = locked(&self.kept_links)
            .entry(sink.session_id.to_string())
            .or_default()
            .clone();
        kept.link(sink, std::future::ready(Some(lookup))).await;
    }

    /// Gives a transcript folded again from Hermes' rows the links its turns were given live.
    pub(super) async fn relink(&self, sink: &Sink<'_, ()>) {
        let kept = locked(&self.kept_links).get(sink.session_id).cloned();
        if let Some(kept) = kept {
            kept.restore(sink).await;
        }
    }
}

/// Hermes names no home, so a path from `~/` resolves to nothing.
struct Lookup<'h> {
    hub: &'h Hub,
    cwd: Option<PathBuf>,
}

impl FileLookup for Lookup<'_> {
    fn base(&self) -> Option<&Path> {
        self.cwd.as_deref()
    }

    async fn file(&mut self, path: &str) -> Option<Found> {
        let absolute = file_links::absolute_path(path, self.cwd.as_deref(), None)?;
        if !self.hub.inside(&absolute) {
            return None;
        }
        let file = self.hub.read_text(&absolute).await.ok()??;
        if !self.hub.inside(&file.path) {
            return None;
        }
        let mime_type = file.text_type()?;
        Some(Found::at(file.path, mime_type))
    }
}
