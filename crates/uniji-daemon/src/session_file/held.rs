//! A session's transcript, held in memory only while something reads it.
//!
//! Restored sessions start on disk: the session list needs their header, not
//! their entries, and a daemon holding every past transcript grows with history
//! rather than with live work.

use std::collections::HashMap;
use std::ops::{Deref, DerefMut};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::{MappedMutexGuard, Mutex, MutexGuard};
use uniji_protocol::entry::{EntryId, TranscriptEntry, v2};
use uniji_protocol::prompt::IdempotencyKey;

use crate::state::SharedState;

/// A session's entries, and which of them a prompt sent with an `idempotencyKey`
/// recorded. No wire type holds a key.
#[derive(Debug, Default)]
pub struct Entries {
    list: Vec<TranscriptEntry>,
    keyed: HashMap<String, EntryId>,
    cuts: u64,
}

impl Entries {
    pub(crate) fn push_keyed(&mut self, entry: TranscriptEntry, key: Option<String>) {
        if let Some(key) = key {
            self.keyed.insert(key, entry.id);
        }
        self.list.push(entry);
    }

    /// The id of the message `key` recorded.
    pub(crate) fn recorded(&self, key: &IdempotencyKey) -> Option<v2::MessageId> {
        let id = self.keyed.get(key.as_str())?;
        self.list
            .iter()
            .rev()
            .find(|entry| entry.id == *id)
            .and_then(|entry| entry.body.prompt_message_id().cloned())
    }

    /// Drops the entries from `at` on, whose ids are minted again, with their keys.
    pub(crate) fn truncate(&mut self, at: usize) {
        if let Some(first) = self.list.get(at).map(|entry| entry.id) {
            self.keyed.retain(|_, id| *id < first);
        }
        self.list.truncate(at);
        self.cuts += 1;
    }

    /// Moves when entries are dropped, after which an id may name another entry.
    pub(crate) fn cuts(&self) -> u64 {
        self.cuts
    }
}

impl From<Vec<TranscriptEntry>> for Entries {
    fn from(list: Vec<TranscriptEntry>) -> Self {
        Self {
            list,
            keyed: HashMap::new(),
            cuts: 0,
        }
    }
}

impl Deref for Entries {
    type Target = Vec<TranscriptEntry>;

    fn deref(&self) -> &Self::Target {
        &self.list
    }
}

impl DerefMut for Entries {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.list
    }
}

/// A session's entries, read back from its file on demand once released.
pub struct Transcript {
    file: Option<PathBuf>,
    held: Mutex<Held>,
}

impl std::fmt::Debug for Transcript {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Transcript")
            .field("file", &self.file)
            .finish_non_exhaustive()
    }
}

impl Default for Transcript {
    fn default() -> Self {
        Self::held(Vec::new())
    }
}

struct Held {
    entries: Option<Entries>,
    /// What a lock hands out while the file cannot be read: empty, and never kept.
    unread: Entries,
    released_headline: Option<String>,
    touched: Instant,
}

impl Transcript {
    /// Never released, because nothing says where to read it back from.
    #[must_use]
    pub fn held(entries: Vec<TranscriptEntry>) -> Self {
        Self::with(None, Some(entries), None)
    }

    #[must_use]
    pub(crate) fn persisted(file: PathBuf, entries: Vec<TranscriptEntry>) -> Self {
        Self::with(Some(file), Some(entries), None)
    }

    #[must_use]
    pub(crate) fn on_disk(file: PathBuf, headline: Option<String>) -> Self {
        Self::with(Some(file), None, headline)
    }

    fn with(
        file: Option<PathBuf>,
        entries: Option<Vec<TranscriptEntry>>,
        released_headline: Option<String>,
    ) -> Self {
        Self {
            file,
            held: Mutex::new(Held {
                entries: entries.map(Entries::from),
                unread: Entries::default(),
                released_headline,
                touched: Instant::now(),
            }),
        }
    }

    /// Reads the file back first when the entries were released. A file that
    /// cannot be read gives an empty transcript this once, and is read again by
    /// the next lock.
    pub async fn lock(&self) -> MappedMutexGuard<'_, Entries> {
        MutexGuard::map(
            self.lock_read_back().await,
            |Held {
                 entries, unread, ..
             }| {
                if let Some(entries) = entries {
                    entries
                } else {
                    *unread = Entries::default();
                    unread
                }
            },
        )
    }

    /// [`Self::lock`], with `None` for a file that cannot be read.
    pub(crate) async fn try_lock_read(&self) -> Option<MappedMutexGuard<'_, Entries>> {
        MutexGuard::try_map(self.lock_read_back().await, |held| held.entries.as_mut()).ok()
    }

    async fn lock_read_back(&self) -> MutexGuard<'_, Held> {
        let mut held = self.held.lock().await;
        if held.entries.is_none()
            && let Some(entries) = self.read_back().await
        {
            held.entries = Some(entries);
            held.released_headline = None;
        }
        held.touched = Instant::now();
        held
    }

    /// The session list's headline, without reading a released transcript back.
    pub(crate) async fn headline(&self) -> Option<String> {
        let held = self.held.lock().await;
        match &held.entries {
            Some(entries) => uniji_server::headline::headline(entries),
            None => held.released_headline.clone(),
        }
    }

    pub(crate) async fn is_held(&self) -> bool {
        self.held.lock().await.entries.is_some()
    }

    /// Whether any entry matches, reading a released transcript without
    /// keeping it.
    pub(crate) async fn any(&self, matches: impl Fn(&TranscriptEntry) -> bool) -> bool {
        let held = self.held.lock().await;
        match &held.entries {
            Some(entries) => entries.iter().any(matches),
            None => self
                .read_back()
                .await
                .is_some_and(|entries| entries.iter().any(matches)),
        }
    }

    /// Releases the entries when nothing has read them for `idle`, and returns
    /// whether it did. Skips a transcript someone holds rather than waiting.
    ///
    /// The caller guarantees the file holds everything the memory does: no
    /// agent is bound to the session, so nothing unpersisted is in flight.
    pub(crate) fn release_if_idle(&self, idle: Duration) -> bool {
        if self.file.is_none() {
            return false;
        }
        let Ok(mut held) = self.held.try_lock() else {
            return false;
        };
        if held.touched.elapsed() < idle {
            return false;
        }
        let Some(entries) = held.entries.take() else {
            return false;
        };
        held.released_headline = uniji_server::headline::headline(&entries);
        true
    }

    /// Drops the entries held, so the next read takes what was since written
    /// to the file behind them. The caller guarantees as for [`Self::release_if_idle`].
    pub(crate) async fn reread(&self) {
        if self.file.is_none() {
            return;
        }
        let mut held = self.held.lock().await;
        if let Some(entries) = held.entries.take() {
            held.released_headline = uniji_server::headline::headline(&entries);
        }
    }

    async fn read_back(&self) -> Option<Entries> {
        match &self.file {
            Some(file) => crate::restore::read_entries(file).await,
            None => Some(Entries::default()),
        }
    }
}

/// How long an unbound session's transcript stays in memory after its last read.
pub(crate) const IDLE: Duration = Duration::from_secs(10 * 60);
const SWEEP: Duration = Duration::from_secs(60);

/// Releases idle transcripts every `SWEEP`, for as long as `state` lives.
pub(crate) fn watch(state: &Arc<SharedState>) {
    let state = Arc::downgrade(state);
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(SWEEP).await;
            let Some(state) = state.upgrade() else {
                return;
            };
            let released = release_idle(&state, IDLE).await;
            let held = held_count(&state).await;
            let connections = state.numbered.tx.receiver_count();
            let (lists, rows) = state.lists_answered.take();
            tracing::info!(
                held,
                released,
                connections,
                lists,
                rows,
                "transcripts held in memory"
            );
        }
    });
}

/// Held under the session list, so no prompt can bind a session between the
/// check and the release.
pub(crate) async fn release_idle(state: &SharedState, idle: Duration) -> usize {
    let sessions = state.sessions.lock().await;
    let released = sessions
        .values()
        .filter(|entry| entry.prompt_tx.is_none() && entry.turn.is_none())
        .filter(|entry| entry.transcript.release_if_idle(idle))
        .count();
    released + state.subagents.release_idle(idle)
}

/// Sessions whose transcript is in memory: read back since the last release,
/// or created in this run and not yet released.
pub(crate) async fn held_count(state: &SharedState) -> usize {
    let sessions = state.sessions.lock().await;
    let mut held = 0;
    for entry in sessions.values() {
        if entry.transcript.is_held().await {
            held += 1;
        }
    }
    held
}
