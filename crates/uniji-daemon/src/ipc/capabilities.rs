//! What `initialize` declares of the daemon's own.

use std::sync::Arc;
use uniji_protocol::initialize::{CapabilitiesExt, SessionCapabilitiesExt};

use uniji_protocol::daemon::{self};
use uniji_protocol::meta::key;

use crate::state::SharedState;

fn session_capabilities(
    state: &Arc<SharedState>,
) -> uniji_protocol::initialize::SessionCapabilities {
    let declared = uniji_protocol::initialize::SessionCapabilities::new()
        .prompt(uniji_protocol::prompt::PromptCapabilities::default())
        .delete(uniji_protocol::initialize::SessionDeleteCapabilities::new())
        .archive(uniji_protocol::initialize::SessionArchiveCapabilities::new())
        .title(uniji_protocol::initialize::SessionTitleCapabilities::new())
        .options(uniji_protocol::initialize::SessionOptionsCapabilities::new())
        .fork(uniji_protocol::initialize::SessionForkCapabilities::new())
        .system_prompt(crate::system_prompt::relayed())
        .mcp(crate::client_setup::relayed_mcp())
        .additional_directories(crate::client_setup::relayed_directories());
    let declared = if state.fixtures.serves_worktree() {
        declared.with(key::WORKTREE)
    } else {
        declared
    };
    declared
        .with(key::SESSION_OPTIONS)
        .with(key::START_KEY)
        .with(key::PAGE)
        .with(key::ARCHIVE_FORCE)
        .with(key::GENERATE_TITLE)
        .with(key::PARENT)
        .with(key::ATTENTION)
        .with(key::PENDING_ARCHIVE)
        .with(key::DIFF)
        .with(key::REFERENCES)
        .with_marks(&[
            uniji_protocol::initialize::MarkKind::Pinned,
            uniji_protocol::initialize::MarkKind::SetAside,
        ])
}

/// What `initialize` declares of the daemon's own, beside what every server declares.
pub(crate) fn capabilities(
    state: &Arc<SharedState>,
) -> uniji_protocol::initialize::AgentCapabilities {
    let mut capabilities = uniji_protocol::initialize::AgentCapabilities::new();
    // Adapters spawn on their first session, so none has declared its prompt
    // capabilities yet; `{}` is the baseline every adapter accepts.
    capabilities.session = Some(session_capabilities(state));
    capabilities.declare(key::DIRECTORIES, serde_json::json!({}));
    if state.fixtures.serves_upload()
        && let Ok(value) = serde_json::to_value(uniji_protocol::initialize::UploadCapability {
            max_size: uniji_server::upload::MAX_UPLOAD,
        })
    {
        capabilities.declare(key::UPLOAD, value);
    }
    let fetch = uniji_protocol::initialize::FetchCapability::links(crate::media::MAX_FETCH);
    if let Ok(value) = serde_json::to_value(fetch.with_paths()) {
        capabilities.declare(key::FETCH, value);
    }
    capabilities.declare(key::AUTH, serde_json::json!({}));
    capabilities.declare(daemon::key::SHUTDOWN, serde_json::json!({}));
    capabilities.declare(daemon::key::RELOAD_AGENTS, serde_json::json!({}));
    if state.relays.discoverer().is_some() {
        capabilities.declare(daemon::key::DISCOVER_SERVERS, serde_json::json!({}));
    }
    if state.extensions.offers(crate::extension::SESSION_SERVER) {
        capabilities.declare(daemon::key::SESSION_TOOLS, serde_json::json!({}));
    }
    for (name, value) in state.extensions.capabilities() {
        capabilities.declare(name, value);
    }
    capabilities
}
