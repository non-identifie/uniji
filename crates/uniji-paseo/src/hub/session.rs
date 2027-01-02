//! What the hub holds of one session, dropped in one step when it is deleted.

use std::collections::HashMap;

use tokio::time::Instant;
use uniji_protocol::entry::v2;
use uniji_protocol::sequence::Seq;
use uniji_protocol::session::{SessionInfo, SessionUsage};
use uniji_protocol::session_options::SessionConfigOption;

use crate::fold::Transcript;
use crate::wire::{AgentSnapshot, AgentStream, SubagentStatus};

#[derive(Default)]
pub(super) struct Session {
    /// `None` while only a sub-agent or a recalled headline has named the session.
    pub(super) agent: Option<AgentSnapshot>,
    /// When a message Paseo accepted was sent, until a turn end folds or a
    /// newer snapshot reads idle: the snapshot's status can lag the reply.
    pub(super) turn_sent: Option<u64>,
    pub(super) summary: Option<SessionInfo>,
    pub(super) config: Vec<SessionConfigOption>,
    /// The last list, with the ticket of the listing that read it.
    pub(super) commands: (u64, Vec<v2::AvailableCommand>),
    pub(super) fold: Fold,
    pub(super) headline: Headline,
    pub(super) usage: Option<SessionUsage>,
    /// The account's id, once an `agentId`-scoped read named one.
    pub(super) account: Option<String>,
    /// When the account was last asked for, while unresolved.
    pub(super) account_asked: Option<Instant>,
    /// Why Paseo kept the worktree handed back when the agent was archived.
    pub(super) handback_kept: Option<String>,
    /// By sub-agent id; kept for an agent not yet listed, until the start-up
    /// seed drops what the listing never named.
    pub(super) subagents: HashMap<String, SubagentStatus>,
}

/// A session's transcript, folded from Paseo's timeline.
pub(super) enum Fold {
    /// `after` is a dropped fold's last `seq`, which its rebuild numbers above.
    Unread {
        after: Seq,
    },
    Reading {
        after: Seq,
        /// What was pushed since the read began.
        buffered: Vec<AgentStream>,
        /// The history being fetched predates a replacement.
        stale: bool,
    },
    Held(Box<Transcript>),
}

impl Default for Fold {
    fn default() -> Self {
        Self::Unread { after: 0 }
    }
}

impl Session {
    pub(super) fn transcript(&self) -> Option<&Transcript> {
        match &self.fold {
            Fold::Held(transcript) => Some(transcript),
            Fold::Unread { .. } | Fold::Reading { .. } => None,
        }
    }

    pub(super) fn transcript_mut(&mut self) -> Option<&mut Transcript> {
        match &mut self.fold {
            Fold::Held(transcript) => Some(transcript),
            Fold::Unread { .. } | Fold::Reading { .. } => None,
        }
    }

    pub(super) fn begin_reading(&mut self) {
        if let Fold::Unread { after } | Fold::Reading { after, .. } = self.fold {
            self.fold = Fold::Reading {
                after,
                buffered: Vec::new(),
                stale: false,
            };
        }
    }

    /// What was pushed during the read, or `None` when its history is not the session's:
    /// the timeline was replaced since, or the session deleted and listed again.
    pub(super) fn end_reading(&mut self) -> Option<Vec<AgentStream>> {
        let Fold::Reading {
            after,
            buffered,
            stale,
        } = &mut self.fold
        else {
            return None;
        };
        let current = (!*stale).then(|| std::mem::take(buffered));
        self.fold = Fold::Unread { after: *after };
        current
    }

    /// Drops the transcript, keeping its headline, or has the read in flight start over.
    pub(super) fn drop_fold(&mut self) {
        let phrase = self.current_headline();
        match &mut self.fold {
            Fold::Unread { .. } => {}
            Fold::Reading { stale, .. } => *stale = true,
            Fold::Held(transcript) => {
                let after = transcript.seq();
                self.headline.phrase = phrase;
                self.fold = Fold::Unread { after };
            }
        }
    }

    /// The `seq` a rebuilt transcript numbers above, given once.
    pub(super) fn take_floor(&mut self) -> Seq {
        match &mut self.fold {
            Fold::Unread { after } => std::mem::take(after),
            Fold::Reading { .. } | Fold::Held(_) => 0,
        }
    }

    pub(super) fn current_headline(&self) -> Option<String> {
        match self.transcript() {
            Some(transcript) => uniji_server::headline::headline(transcript.entries()),
            None => self.headline.phrase.clone(),
        }
    }

    pub(super) fn background(&self) -> Option<u32> {
        let running = self
            .subagents
            .values()
            .filter(|status| **status == SubagentStatus::Running)
            .count();
        u32::try_from(running).ok().filter(|count| *count > 0)
    }
}

/// An unopened session's headline, read off a tail of Paseo's timeline.
/// Both instants are the agent's `updatedAt`, in milliseconds.
#[derive(Default)]
pub(super) struct Headline {
    pub(super) requested: u64,
    pub(super) as_of: u64,
    pub(super) phrase: Option<String>,
    pub(super) fetching: bool,
}

/// Borrows the sessions alone, so a caller can read the rest of [`super::Inner`] beside it.
pub(super) fn transcript_mut<'s>(
    sessions: &'s mut HashMap<String, Session>,
    id: &str,
) -> Option<&'s mut Transcript> {
    sessions.get_mut(id)?.transcript_mut()
}
