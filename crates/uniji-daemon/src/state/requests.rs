//! What a [`DaemonCommand`](super::DaemonCommand) asks an adapter connection to open or rebind.

use std::path::PathBuf;
use std::sync::Arc;

use uniji_protocol::entry::TranscriptEntry;
use uniji_protocol::{session::SessionId, session_options::InitialSessionConfigOption};

use super::InheritedTurn;
use crate::session_file::Transcript;

/// The session a [`DaemonCommand::OpenSession`](super::DaemonCommand::OpenSession) asks for.
#[derive(Debug)]
pub struct OpenAsk {
    /// Where to run the session, already validated by the caller. `None`
    /// means the daemon's own directory — what every session got before a
    /// client could say otherwise.
    pub cwd: Option<PathBuf>,
    /// Made for this session; `cwd` is its path.
    pub worktree: Option<crate::worktree::ManagedWorktree>,
    /// Whether it is a new session or a fork of one.
    pub origin: OpenOrigin,
    /// Set as a person sets it, before the session is first published.
    pub title: Option<String>,
    /// Refused unless the adapter takes it.
    pub system_prompt: Option<Box<uniji_protocol::session::SystemPrompt>>,
    /// Refused unless the adapter takes it.
    pub setup: crate::client_setup::ClientSetup,
    /// A hook's side chat: the session is hidden from the list, the bus and the hooks.
    pub side_chat: bool,
    /// Handed no MCP server and none of its agent's own tools, or not started at all.
    pub toolless: bool,
}

/// What a [`DaemonCommand::OpenSession`](super::DaemonCommand::OpenSession) opens its session from.
#[derive(Debug)]
#[non_exhaustive]
pub enum OpenOrigin {
    /// ACP `session/new`.
    New {
        /// `NewSessionRequest::notify`, with its default applied.
        notify: bool,
        /// `NewSessionRequest::scripted`, with its default applied.
        scripted: bool,
        /// `NewSessionRequest::unattended`, with its default applied.
        unattended: bool,
        /// Where the session comes from, as its hooks are told: a fork with nothing before
        /// its cut is opened as a new one.
        source: uniji_config::StartSource,
        /// The session this one comes from.
        from: Option<crate::fork::Ancestry>,
        /// `NewSessionRequest::config`, sent as `config_options` to an adapter
        /// that advertises `session/options`.
        config: Vec<InitialSessionConfigOption>,
    },
    /// ACP `session/fork` of `acp_session_id`, cut after the agent message
    /// `cut` names, the new session starting from `seed`.
    Fork {
        /// The session forked, and how.
        from: crate::fork::Ancestry,
        /// The agent's id for the session forked.
        acp_session_id: String,
        /// The id of the agent message the fork is cut after.
        cut: String,
        /// The entries the fork's transcript starts with.
        seed: Vec<TranscriptEntry>,
    },
}

/// What a rewind rebinds: the daemon session, the ACP session it forks and where,
/// and the first entry it drops.
#[derive(Debug)]
pub struct RewoundTarget {
    /// The session rewound.
    pub session_id: SessionId,
    /// The agent's id for the session rewound.
    pub acp_session_id: String,
    /// Where the session runs.
    pub cwd: PathBuf,
    /// Where the fork is cut.
    pub cut: Option<crate::fork::AgentCut>,
    /// The first entry dropped.
    pub from: uniji_protocol::entry::EntryId,
    /// For a `both` rewind, restored once the fork is open.
    pub files: Option<crate::checkpoint::Restore>,
}

/// The daemon session a resume is binding, and everything persisted about it that
/// the bind needs. Grouped because they always travel together — they are one
/// record read out of the session list, not independent parameters.
#[derive(Debug)]
pub struct ResumeTarget {
    /// The session to bind.
    pub session_id: SessionId,
    /// The agent's id for this session, if it was persisted. Carried on the
    /// command rather than looked up on the adapter side, which holds no
    /// session list of its own.
    pub acp_session_id: Option<String>,
    /// The directory the session was created in, for the same reason.
    pub cwd: Option<PathBuf>,
    /// The worktree the daemon made for the session.
    pub worktree: Option<crate::worktree::ManagedWorktree>,
    /// The session's entries.
    pub transcript: Arc<Transcript>,
    /// A turn the previous daemon left running, which the bind takes over.
    pub inherited_turn: Option<InheritedTurn>,
    /// A starting daemon takes the session back from its adapter host, rather than waking it.
    pub taken_back: bool,
    /// Refused unless the adapter takes it.
    pub system_prompt: Option<Box<uniji_protocol::session::SystemPrompt>>,
    /// Refused unless the adapter takes it.
    pub setup: crate::client_setup::ClientSetup,
}
