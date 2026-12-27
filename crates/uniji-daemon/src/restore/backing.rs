use uniji_protocol::entry::{EntryBody, EntryId, TranscriptEntry};

use crate::session_file::{Entries, SessionHeader};

/// What the replayed records say backs the session now. Later rebinds win.
#[derive(Default)]
pub(super) struct Backing {
    acp_session_id: Option<String>,
    /// Cleared by the `context_lost` entry that reports it.
    pub(super) context_lost: Option<String>,
    /// A fresh agent session took over, holding none of what the header says it inherits.
    started_afresh: bool,
}

impl Backing {
    pub(super) fn rebound(&mut self, acp_session_id: String, context_lost: Option<String>) {
        self.acp_session_id = Some(acp_session_id);
        self.started_afresh = true;
        if context_lost.is_some() {
            self.context_lost = context_lost;
        }
    }

    pub(super) fn stand_behind(&mut self, header: &mut SessionHeader) {
        if let Some(acp_session_id) = self.acp_session_id.take() {
            header.acp_session_id = Some(acp_session_id);
        }
        if self.started_afresh {
            header.inherits_through = None;
        }
    }

    pub(super) fn rewound(&mut self, entries: &mut Entries, acp_session_id: String, from: EntryId) {
        if let Some(at) = entries.iter().position(|entry| entry.id == from) {
            entries.truncate(at);
        }
        self.acp_session_id = Some(acp_session_id);
    }

    pub(super) fn saw(&mut self, entry: &TranscriptEntry) {
        if matches!(&entry.body, EntryBody::Error(error)
            if error.code.as_deref() == Some(uniji_protocol::entry::CONTEXT_LOST))
        {
            self.context_lost = None;
        }
    }
}
