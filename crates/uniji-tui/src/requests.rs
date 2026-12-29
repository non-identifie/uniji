//! What the shell asks a session's backend to do.

use std::path::PathBuf;

use uniji_client::merge::{BackendId, SessionKey};
use uniji_protocol::session::RewindMode;

use crate::asks::Reply;

/// What the shell asks a session's backend to do. The row moves when the
/// backend's push says it changed, not when this is asked.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Request {
    /// Give the session this title.
    Rename {
        /// Which session.
        session: SessionKey,
        /// Its new title, trimmed and never blank.
        title: String,
    },
    /// File the session in the archive.
    Archive(SessionKey),
    /// Bring the archived session back to the list.
    Restore(SessionKey),
    /// Remove the archived session from every list.
    Delete(SessionKey),
    /// Send the session a prompt of this text.
    Prompt {
        /// Which session.
        session: SessionKey,
        /// The prompt, never blank.
        text: String,
    },
    /// Put this text into the session's running turn.
    Steer {
        /// Which session.
        session: SessionKey,
        /// The message, never blank.
        text: String,
    },
    /// Stop the session's running turn.
    Cancel(SessionKey),
    /// Put aside the request the session's agent raised.
    DismissRequest {
        /// Which session.
        session: SessionKey,
        /// The `needsUser` dismissed.
        reason: String,
    },
    /// List a directory an `@` path completes from.
    List {
        /// The backend whose host holds the directory.
        backend: BackendId,
        /// The agent the prompt is for, whose server's directory it is.
        agent: Option<String>,
        /// The directory, as an absolute path on that host.
        path: PathBuf,
        /// Names the completion its answer belongs to.
        token: u64,
    },
    /// Answer a permission with one of its options.
    AnswerPermission {
        /// The session it holds.
        session: SessionKey,
        /// The server's id for it.
        permission: String,
        /// The option picked.
        option: String,
    },
    /// Answer a question.
    AnswerQuestion {
        /// The session it holds.
        session: SessionKey,
        /// The server's id for it.
        question: String,
        /// How it is answered.
        reply: Reply,
    },
    /// Set one of the session's options to one of its choices.
    SetOption {
        /// Which session.
        session: SessionKey,
        /// The option's `configId`.
        option: String,
        /// The choice's value.
        value: String,
        /// What the refusal this pick confirms sent.
        confirm: Option<String>,
    },
    /// Return the session to before one of its prompts.
    Rewind {
        /// Which session.
        session: SessionKey,
        /// The prompt's `messageId`.
        message: String,
        /// What is taken back.
        mode: RewindMode,
    },
    /// Make a new session from this one, up to before one of its prompts.
    Fork {
        /// The session forked.
        session: SessionKey,
        /// The prompt's `messageId`.
        message: String,
        /// The fork's first prompt, where its history rides on one.
        prompt: Option<String>,
    },
}
