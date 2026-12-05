//! What happens to a session the daemon runs, for whatever is linked into it.
//!
//! Its own channel rather than members of [`Event`](uniji_protocol::event::Event): an event
//! is sent to every client, and nothing here reaches the wire on its own.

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
    /// A session was created.
    SessionCreated {
        /// The session as the session list shows it.
        session: Box<SessionInfo>,
    },
    /// A session stopped being live. It stays in the session list.
    SessionClosed {
        /// The session that closed.
        session_id: SessionId,
        /// Why it closed.
        reason: CloseReason,
    },
    /// A turn ended.
    TurnEnded {
        /// The session the turn ran in.
        session_id: SessionId,
        /// How the turn ended, as the agent reported it.
        stop_reason: String,
    },
}
