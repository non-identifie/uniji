//! What happens to a session the daemon runs, for whatever is linked into it.
//!
//! Its own channel rather than members of [`Event`](uniji_protocol::event::Event): an event
//! is sent to every client, and nothing here reaches the wire on its own.

use uniji_config::SessionStartInput;
use uniji_protocol::session::{SessionId, SessionInfo};

/// Why a session stopped being live.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum CloseReason {
    /// The adapter process behind the session exited under it.
    AdapterExited,
    /// A client closed it.
    ClientRequested,
}

/// One thing that happened to a session.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Lifecycle {
    /// A session was created, or its agent started again, as a `SessionStart` hook reads it.
    SessionStarted(Box<SessionStartInput<SessionInfo>>),
    /// A session stopped being live. It stays in the session list.
    SessionClosed {
        /// The session that closed.
        session_id: SessionId,
        /// Why it closed.
        reason: CloseReason,
    },
    /// A turn ended, as a `Stop` hook reads it.
    TurnEnded(Box<uniji_config::StopInput>),
    /// A session was archived and its tree's removal settled, as a `PostArchive` hook reads it.
    SessionArchived(Box<uniji_config::PostArchiveInput>),
}
