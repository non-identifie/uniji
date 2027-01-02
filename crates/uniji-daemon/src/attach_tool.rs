//! An agent handing the person a file, as a link in its turn.
//! Specified in the agent-session protocol page, § `_sh.uniji/self/attach`.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde_json::Value;
use tokio::io::AsyncReadExt;
use uniji_protocol::entry::{EntryBody, MediaMeta, v2};
use uniji_protocol::meta::{self, key};
use uniji_protocol::prompt::media_uri;
use uniji_protocol::{RpcError, TooLarge, TooLargeOf, error_code};
use uniji_server::file_links::sniff::media_type_of;
use uniji_server::fold::minted_message_id;

use crate::archive_tool::{session_gone, token_session};
use crate::ipc::encode_result;
use crate::media::{MAX_FETCH, Store};
use crate::session_file::{hold_open_turn, record_held};
use crate::state::{SharedState, TurnControl};
use uniji_protocol::daemon::{AttachSelfRequest, AttachSelfResponse};

pub(crate) async fn attach(
    params: AttachSelfRequest,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let session_id = token_session(state, &params.token)?;
    let (cwd, transcript) = {
        let sessions = state.sessions.lock().await;
        let entry = sessions.get(&session_id).ok_or_else(session_gone)?;
        (entry.cwd.clone(), Arc::clone(&entry.transcript))
    };
    let path = requested(cwd.as_deref(), &params.path)?;
    let file = readable(state, &path).await?;
    refuse_outside_a_turn(state, &session_id).await?;
    let (turn, held) = hold_open_turn(&transcript, None)
        .await
        .ok_or_else(no_turn_running)?;
    drop(held);
    let (bytes, mime_type) = read(&file).await?;
    refuse_outside_a_turn(state, &session_id).await?;
    let (_, held) = hold_open_turn(&transcript, Some(turn))
        .await
        .ok_or_else(no_turn_running)?;
    let link = stored_link(state, &file.path, &bytes, mime_type).await?;
    let recorded = link.clone();
    record_held(state, &session_id, held, None, |id| {
        let mut body = EntryBody::AgentMessage(
            v2::AgentMessage::new(minted_message_id(id))
                .content(vec![v2::ContentBlock::ResourceLink(recorded)]),
        );
        state.extensions.annotate(&session_id, &mut body);
        body
    })
    .await;
    encode_result(&AttachSelfResponse { link })
}

fn requested(cwd: Option<&Path>, path: &str) -> Result<PathBuf, RpcError> {
    if path.trim().is_empty() {
        return Err(RpcError::invalid_params("the path is empty"));
    }
    if let Some(home_relative) = path.strip_prefix("~/") {
        return std::env::var_os("HOME")
            .map(|home| PathBuf::from(home).join(home_relative))
            .ok_or_else(|| RpcError::invalid_params(format!("{path}: HOME is not set")));
    }
    let path = Path::new(path);
    if path.is_absolute() {
        return Ok(path.to_path_buf());
    }
    cwd.map(|cwd| cwd.join(path)).ok_or_else(|| {
        RpcError::invalid_params(format!(
            "{} is relative and this session has no directory; give an absolute path",
            path.display()
        ))
    })
}

struct Readable {
    path: PathBuf,
    size: u64,
}

/// Unlike the file browser's, each refusal names its cause: the caller runs on this host
/// and can already tell a missing file from one outside the roots.
async fn readable(state: &SharedState, path: &Path) -> Result<Readable, RpcError> {
    let shown = path.display();
    let metadata = match tokio::fs::metadata(path).await {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Err(RpcError::new(
                error_code::RESOURCE_NOT_FOUND,
                format!("there is no file at {shown}"),
            ));
        }
        Err(error) => {
            return Err(RpcError::invalid_params(format!(
                "{shown} cannot be read: {error}"
            )));
        }
    };
    if !metadata.is_file() {
        return Err(RpcError::invalid_params(format!(
            "{shown} is not a regular file"
        )));
    }
    let canonical = state.roots.attachable(path).await.map_err(|_| {
        let roots: Vec<String> = state
            .roots
            .attachable_dirs()
            .map(|dir| dir.display().to_string())
            .collect();
        RpcError::invalid_params(format!(
            "{shown} is outside the directories this daemon reads ({}); move or copy it into one",
            roots.join(", ")
        ))
    })?;
    if metadata.len() > MAX_FETCH {
        return Err(too_large(path, metadata.len()));
    }
    Ok(Readable {
        path: canonical,
        size: metadata.len(),
    })
}

fn too_large(path: &Path, size: u64) -> RpcError {
    RpcError::too_large(
        &TooLarge {
            what: TooLargeOf::Fetch,
            limit: MAX_FETCH,
            size: Some(size),
            name: Some(name_of(path)),
        },
        format!(
            "{} is {size} bytes, over the {MAX_FETCH} a client can open",
            path.display()
        ),
    )
}

fn name_of(path: &Path) -> String {
    path.file_name().map_or_else(
        || path.display().to_string(),
        |name| name.to_string_lossy().into_owned(),
    )
}

fn no_turn_running() -> RpcError {
    RpcError::new(
        error_code::NO_TURN_RUNNING,
        "no turn is running on this session; attach a file during the turn it belongs to",
    )
}

async fn refuse_outside_a_turn(state: &SharedState, session_id: &str) -> Result<(), RpcError> {
    let sessions = state.sessions.lock().await;
    let entry = sessions.get(session_id).ok_or_else(session_gone)?;
    if entry.turn.as_ref().is_some_and(TurnControl::is_running) {
        Ok(())
    } else {
        Err(no_turn_running())
    }
}

async fn read(file: &Readable) -> Result<(Vec<u8>, String), RpcError> {
    let unreadable = |error: std::io::Error| {
        RpcError::invalid_params(format!("{}: {error}", file.path.display()))
    };
    let mime_type = media_type_of(&file.path).await.map_err(unreadable)?;
    let mut bytes = Vec::with_capacity(usize::try_from(file.size).unwrap_or(0));
    tokio::fs::File::open(&file.path)
        .await
        .map_err(unreadable)?
        .take(MAX_FETCH + 1)
        .read_to_end(&mut bytes)
        .await
        .map_err(unreadable)?;
    let size = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
    if size > MAX_FETCH {
        return Err(too_large(&file.path, size));
    }
    Ok((bytes, mime_type))
}

async fn stored_link(
    state: &SharedState,
    path: &Path,
    bytes: &[u8],
    mime_type: String,
) -> Result<v2::ResourceLink, RpcError> {
    let id = Store::media(&state.sessions_dir)
        .keep(bytes, &mime_type)
        .await
        .map_err(|error| RpcError::internal_error(error.to_string()))?;
    let mut meta = None;
    let media = MediaMeta {
        path: Some(path.to_path_buf()),
        ..MediaMeta::default()
    };
    meta::put(&mut meta, key::MEDIA, &media);
    Ok(v2::ResourceLink::new(name_of(path), media_uri(&id))
        .mime_type(mime_type)
        .size(u64::try_from(bytes.len()).unwrap_or(u64::MAX))
        .meta(meta))
}
