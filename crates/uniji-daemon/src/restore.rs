//! Rebuilding the session list from the transcripts on disk.
//!
//! The daemon persists every transcript entry as it happens, so a restart has
//! everything it needs to present the same session list again — it just never
//! read the files back. This module is that read.
//!
//! A restored session is a real session-list entry with a real transcript and
//! no ACP session behind it; the first prompt binds one (see
//! [`DaemonCommand::ResumeSession`](crate::state::DaemonCommand::ResumeSession)).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use futures::StreamExt;
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex;
use uniji_protocol::entry::{EntryBody, TranscriptEntry, v2};
use uniji_protocol::{
    entry::EntryId,
    sequence::Seq,
    session::{SessionId, SessionMark},
};
use uniji_server::repo::RestoredRepos;

use crate::config::SessionConfig;
#[cfg(test)]
use crate::sequence::SequencedEvent;
use crate::sequence::SessionLog;
use crate::state::{LabelOrigin, RESTORED_GENERATION, SessionEntry};
use crate::stored::FORMAT_VERSION;
use crate::transcript::read::{Change, Read, ReadRecord, records};
use crate::transcript::{Entries, Record, SessionHeader, Transcript, append_chunk, count_records};

mod cut_off;
mod subagent;

pub use cut_off::{CutOff, Unsettled};
pub(crate) use cut_off::{Left, settle_restored};
use cut_off::{close_cut_off, cut_off_in};

/// What a restart recovers: the session list, and the counters to resume from.
pub struct Restored {
    /// Each restored session, keyed by its id.
    pub sessions: HashMap<SessionId, SessionEntry>,
    /// Each sub-agent's session, which the session list never holds.
    pub(crate) subagents: Vec<crate::subagent_sessions::RestoredChild>,
    /// One past the highest restored label ordinal, so a post-restart
    /// `new_session` cannot mint a second "Session 1".
    pub next_label: u64,
    /// Per adapter, the highest connection generation any restored session was
    /// minted on. Feeds [`AdapterRegistry::seed_generations`], without which a
    /// fresh connection would reuse generation 1 and could mint an id a
    /// restored session already holds.
    ///
    /// [`AdapterRegistry::seed_generations`]: crate::adapter::AdapterRegistry::seed_generations
    pub(crate) generations: HashMap<String, u64>,
    /// Per restored session, how many records its file already holds — the
    /// sequence number its counter resumes from, so the next record written is
    /// max + 1 rather than a second 1.
    ///
    /// Returned alongside the session list rather than written into a counter
    /// here: restore runs before the daemon state exists, and a second place that
    /// knows how to seed a counter is a second place that can forget to.
    pub sequences: HashMap<SessionId, Seq>,
    /// Per adapter, what its most recently created restored session declared
    /// at creation: the record `session/options` answers before any session
    /// after the restart fills one.
    pub(crate) declarations: HashMap<String, SessionConfig>,
}

impl std::fmt::Debug for Restored {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Restored")
            .field("sessions", &self.sessions.len())
            .field("next_label", &self.next_label)
            .finish_non_exhaustive()
    }
}

impl Restored {
    fn nothing() -> Self {
        Self {
            sessions: HashMap::new(),
            subagents: Vec::new(),
            next_label: 1,
            generations: HashMap::new(),
            sequences: HashMap::new(),
            declarations: HashMap::new(),
        }
    }
}

/// [`restore_unsettled`], with every cut-off turn closed as cancelled.
pub async fn restore(sessions_dir: &Path) -> Restored {
    let (mut restored, unsettled) = restore_unsettled(sessions_dir).await;
    for (session_id, cut) in unsettled {
        if let Some(seq) = restored.sequences.get_mut(&session_id) {
            let log = SessionLog::at(*seq);
            close_cut_off(&log, &cut.path, || true).await;
            *seq = log.current().await;
        }
        if let Some(entry) = restored.sessions.get_mut(&session_id) {
            entry.archive_armed = false;
        }
    }
    restored
}

/// Best-effort, matching the write path: an unreadable directory yields an empty session list
/// rather than a daemon that will not boot.
///
/// Leaves a turn a restart cut off open, returned for `settle_restored` once
/// the adapter hosts have said which they still run.
pub async fn restore_unsettled(sessions_dir: &Path) -> (Restored, Unsettled) {
    restore_at(sessions_dir, REPLAYS_AT_ONCE, &mut RestoredRepos::default()).await
}

/// How many transcripts are held in memory and replayed at once.
const REPLAYS_AT_ONCE: usize = 16;

async fn restore_at(
    sessions_dir: &Path,
    replays_at_once: usize,
    repos: &mut RestoredRepos,
) -> (Restored, Unsettled) {
    let Some(paths) = transcript_paths(sessions_dir).await else {
        return (Restored::nothing(), Unsettled::new());
    };
    let mut sessions = HashMap::new();
    let mut subagents = Vec::new();
    let mut generations: HashMap<String, u64> = HashMap::new();
    let mut sequences: HashMap<SessionId, Seq> = HashMap::new();
    let mut declarations = NewestDeclarations::default();
    let mut highest_label = 0;
    let mut unsettled = Unsettled::new();

    let replayed = at_once(replays_at_once, paths, replay_file).await;
    for mut file in replayed.into_iter().flatten().flatten() {
        let header = &file.header;
        if header.subagent {
            sequences.insert(header.session_id.clone(), file.records);
            subagents.push(file.into_child());
            continue;
        }
        if let Some(cut) = file.cut_off.take() {
            unsettled.insert(header.session_id.clone(), cut);
        }
        sequences.insert(header.session_id.clone(), file.records);

        highest_label = highest_label.max(header.label_n);
        raise_generation(&mut generations, header);
        declarations.offer(header, file.standing.declared.take());
        let repo = match &header.repo {
            Some(repo) => Some(repo.clone()),
            None => repos.resolve(header.cwd.as_deref()).await,
        };
        sessions.insert(header.session_id.clone(), file.into_entry(repo));
    }

    tracing::info!(
        count = sessions.len(),
        repo_lookups = repos.lookups(),
        "restored sessions from disk"
    );
    let restored = Restored {
        sessions,
        subagents,
        next_label: highest_label + 1,
        generations,
        sequences,
        declarations: declarations.into_map(),
    };
    (restored, unsettled)
}

/// Runs `task` on every item, at most `bound` at a time, and returns the
/// results in the items' order: `None` where the task panicked.
async fn at_once<I, T, F>(
    bound: usize,
    items: impl IntoIterator<Item = I>,
    task: impl Fn(I) -> F,
) -> Vec<Option<T>>
where
    F: Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    let mut results: Vec<(usize, Option<T>)> = futures::stream::iter(items)
        .enumerate()
        .map(|(index, item)| {
            let running = tokio::spawn(task(item));
            async move {
                let result = running.await.inspect_err(|err| {
                    tracing::error!(%err, "skipping a transcript whose replay failed");
                });
                (index, result.ok())
            }
        })
        .buffer_unordered(bound)
        .collect()
        .await;
    results.sort_unstable_by_key(|(index, _)| *index);
    results.into_iter().map(|(_, result)| result).collect()
}

/// What one transcript restores to, its entries already dropped.
struct ReplayedFile {
    path: PathBuf,
    header: SessionHeader,
    records: Seq,
    label_origin: LabelOrigin,
    standing: Standing,
    pending_context_lost: Option<String>,
    cut_off: Option<CutOff>,
    last_prompt_at: Option<u64>,
    last_activity_at: Option<u64>,
    headline: Option<String>,
}

async fn replay_file(path: PathBuf) -> Option<ReplayedFile> {
    let contents = read_sealed(&path).await?;
    // Counted apart from the replay: the counter tracks the file, so a skipped line keeps its
    // ordinal.
    let records = count_records(&contents);
    let Replay {
        header,
        entries: mut transcript,
        label_origin,
        standing,
        pending_context_lost,
    } = replay(&contents, &path.display().to_string())?;
    cancel_unanswered_asks(&mut transcript);
    Some(ReplayedFile {
        cut_off: cut_off_in(&standing, &transcript, &path),
        last_prompt_at: last_prompt_at(&transcript),
        last_activity_at: restored_last_activity(&transcript),
        headline: uniji_server::headline::headline(&transcript),
        path,
        header,
        records,
        label_origin,
        standing,
        pending_context_lost,
    })
}

impl ReplayedFile {
    fn into_entry(self, repo: Option<String>) -> SessionEntry {
        let Self {
            path,
            header,
            standing,
            ..
        } = self;
        SessionEntry {
            last_prompt_at: self.last_prompt_at,
            label: header.label,
            label_origin: self.label_origin,
            label_n: header.label_n,
            adapter: header.adapter,
            notify: header.notify,
            scripted: header.scripted,
            unattended: header.unattended,
            parent: header.parent,
            generation: RESTORED_GENERATION,
            created_at: header.created_at,
            acp_session_id: header.acp_session_id,
            worktree: header.worktree.map(|made| standing.worktree.onto(made)),
            source_worktree: standing.source_worktree,
            repo,
            cwd: header.cwd,
            // A restored session is not errored: its adapter did not die
            // under it, the daemon simply is not connected to one yet.
            errored: false,
            prompt_tx: None,
            binding: Arc::new(Mutex::new(())),
            admission: Arc::default(),
            // Nothing to stop: a restored session has no ACP session behind
            // it until the next prompt binds one.
            turn: None,
            last_activity_at: self.last_activity_at,
            // Not persisted (see `SessionEntry::last_error`).
            last_error: None,
            transcript: Arc::new(Transcript::on_disk(path, self.headline)),
            config: standing.config,
            config_handle: None,
            steer_handle: None,
            prompt_capabilities: None,
            forks: false,
            system_prompt: None,
            system_prompt_offer: None,
            client_setup: crate::client_setup::ClientSetup::default(),
            setup_offer: uniji_protocol::session::SetupOffer::default(),
            started_with_config: false,
            archived_at: standing.archived_at,
            usage: None,
            available_commands: Vec::new(),
            async_tasks: crate::air_tasks::AsyncTasks::from_kept(standing.background),
            prompt_suggestions: crate::air_suggestions::Predicted::default(),
            message_hops: 0,
            unread_since: standing.unread_since,
            mark: standing.mark,
            archive_armed: standing.archive_armed,
            needs_user: standing.needs_user,
            needs_user_after: None,
            pending_context_lost: self.pending_context_lost,
            pending_worktree_recut: None,
        }
    }
}

/// The directory's transcripts, in the order it lists them. `None` when it
/// cannot be read.
async fn transcript_paths(sessions_dir: &Path) -> Option<Vec<PathBuf>> {
    let mut dir = sessions_dir_entries(sessions_dir).await?;
    let mut paths = Vec::new();
    while let Ok(Some(item)) = dir.next_entry().await {
        let path = item.path();
        if path.extension().is_some_and(|ext| ext == "jsonl") {
            paths.push(path);
        }
    }
    Some(paths)
}

async fn sessions_dir_entries(sessions_dir: &Path) -> Option<tokio::fs::ReadDir> {
    tokio::fs::read_dir(sessions_dir)
        .await
        .inspect_err(|err| {
            tracing::info!(dir = %sessions_dir.display(), %err, "no sessions to restore");
        })
        .ok()
}

/// Per adapter, the declaration of its most recently created session.
#[derive(Default)]
struct NewestDeclarations(HashMap<String, (u64, SessionConfig)>);

impl NewestDeclarations {
    fn offer(&mut self, header: &SessionHeader, declared: Option<SessionConfig>) {
        let Some(declared) = declared.filter(|_| !header.scripted) else {
            return;
        };
        let newer = self
            .0
            .get(&header.adapter)
            .is_none_or(|(created_at, _)| header.created_at > *created_at);
        if newer {
            self.0
                .insert(header.adapter.clone(), (header.created_at, declared));
        }
    }

    fn into_map(self) -> HashMap<String, SessionConfig> {
        self.0
            .into_iter()
            .map(|(adapter, (_, declared))| (adapter, declared))
            .collect()
    }
}

async fn read_sealed(path: &Path) -> Option<String> {
    match tokio::fs::read_to_string(path).await {
        Ok(contents) => {
            seal_torn_tail(path, &contents).await;
            Some(contents)
        }
        Err(err) => {
            tracing::warn!(path = %path.display(), %err, "skipping unreadable transcript");
            None
        }
    }
}

/// A released transcript read back as restore left it in memory. The turn a
/// restart cut off was closed on disk at boot, so only the permissions remain.
pub(crate) async fn read_entries(path: &Path) -> Entries {
    let contents = match tokio::fs::read_to_string(path).await {
        Ok(contents) => contents,
        Err(err) => {
            tracing::error!(path = %path.display(), %err, "cannot read a released transcript back");
            return Entries::default();
        }
    };
    let Some(Replay { mut entries, .. }) = replay(&contents, &path.display().to_string()) else {
        return Entries::default();
    };
    cancel_unanswered_asks(&mut entries);
    entries
}

/// An ask's responder dies with the daemon, so one still pending on disk ended
/// unanswered, and reads as cancelled.
fn cancel_unanswered_asks(transcript: &mut [TranscriptEntry]) {
    for entry in transcript {
        match &mut entry.body {
            EntryBody::Permission(body) if body.outcome.is_none() => {
                body.outcome = Some(v2::RequestPermissionOutcome::Cancelled(
                    v2::CancelledPermissionOutcome::new(),
                ));
            }
            EntryBody::Elicitation(body) if body.response.is_none() => {
                body.response = Some(uniji_server::elicitation::cancelled());
            }
            _ => {}
        }
    }
}

/// Terminates a transcript whose last line was cut short by a crash.
///
/// Every record is written as one line ending in `\n`, so a file that does not
/// end in one was torn mid-write. Left alone, the next append would land on the
/// *same* line and concatenate onto the fragment, destroying a record that was
/// written correctly. Closing the line costs nothing and keeps the damage to
/// the fragment already lost — truncating instead would risk discarding a
/// record whose bytes all landed and whose newline did not.
async fn seal_torn_tail(path: &Path, contents: &str) {
    if contents.is_empty() || contents.ends_with('\n') {
        return;
    }
    let Ok(mut file) = tokio::fs::OpenOptions::new().append(true).open(path).await else {
        return;
    };
    if file.write_all(b"\n").await.is_ok() && file.flush().await.is_ok() {
        tracing::warn!(path = %path.display(), "sealed a transcript torn mid-write");
    }
}

/// Folds one continuation onto the entry it names, reporting whether it
/// landed.
///
/// The stamp moves with the text and only with it, as the live `append_entry` moves it, so a
/// restored transcript holds the same times. A zero `entry_id` means the entry last recorded.
fn fold_append(
    entries: &mut [TranscriptEntry],
    entry_id: EntryId,
    text: Option<&str>,
    content: Option<serde_json::Value>,
    at: u64,
) -> bool {
    let target = if entry_id == 0 {
        entries.last_mut()
    } else {
        entries.iter_mut().rev().find(|entry| entry.id == entry_id)
    };
    let Some(entry) = target else { return false };
    if content.is_none() && entry.body.text().is_none() {
        return false;
    }
    let Some(chunk) = append_chunk(text, content) else {
        return false;
    };
    if entry.body.grow(&chunk).is_err() {
        return false;
    }
    entry.updated_at = at;
    true
}

/// Applies one `update` record. A pre-ACP body replaces the entry's whole; a
/// patch the body refuses moves nothing.
fn apply_update(
    entries: &mut [TranscriptEntry],
    entry_id: EntryId,
    change: Change,
    at: u64,
    version: u32,
) -> Result<(), String> {
    let entry = entries
        .iter_mut()
        .rev()
        .find(|entry| entry.id == entry_id)
        .ok_or("no entry")?;
    match change {
        Change::Patch(patch) => {
            patch
                .apply(&mut entry.body, version)
                .map_err(|refused| refused.to_string())?;
        }
        Change::Whole(body) => entry.body = *body,
        Change::Missing => return Err("no body and no patch".to_string()),
    }
    entry.updated_at = at;
    Ok(())
}

/// Replays one transcript file into its header and coalesced entries.
///
/// Returns `None` for a file carrying no header — it predates the header line
/// and has no label or creation time to restore, and regenerating them would
/// hand back a session list holding sessions the operator never named.
///
/// A line that does not parse is skipped rather than fatal: a transcript
/// truncated mid-write by a crash is the ordinary case here, and losing the
/// daemon over it would make the crash worse than it was.
fn replay(contents: &str, path: &str) -> Option<Replay> {
    let mut header: Option<SessionHeader> = None;
    let mut entries = Entries::default();
    let mut backing = Backing::default();
    let mut label_origin = LabelOrigin::Ordinal;
    let mut standing = Standing::default();

    for Read {
        line,
        version,
        record,
        ..
    } in records(contents)
    {
        match record {
            ReadRecord::Unparsed(err) => {
                tracing::warn!(%path, line, %err, "skipping unparseable transcript line");
            }
            ReadRecord::Header(found) => adopt_header(&mut header, found, path, line),
            ReadRecord::Entry {
                entry,
                key,
                current,
            } => {
                // An older shape is lifted, not skipped, or the session lists as an empty shell.
                standing.tail_is_current = current;
                if matches!(entry.body, EntryBody::TurnEnd(_)) {
                    standing.archive_armed = false;
                }
                backing.saw(&entry);
                entries.push_keyed(entry, key);
            }
            ReadRecord::Append {
                entry_id,
                text,
                content,
                at,
            } => {
                if !fold_append(&mut entries, entry_id, text.as_deref(), content, at) {
                    tracing::warn!(%path, line, "dropping a continuation with no entry to grow");
                }
            }
            ReadRecord::Update {
                entry_id,
                change,
                at,
            } => {
                if let Err(reason) = apply_update(&mut entries, entry_id, change, at, version) {
                    tracing::warn!(%path, line, %reason, "dropping an update");
                }
            }
            ReadRecord::Other(record) => match record {
                // Applied to the header, so a label and the rename replacing it never coexist.
                record @ (Record::Renamed { .. }
                | Record::Generated { .. }
                | Record::Titled { .. }) => {
                    relabel(&mut label_origin, record, header.as_mut(), path, line);
                }
                Record::Rebound {
                    acp_session_id,
                    context_lost,
                } => backing.rebound(acp_session_id, context_lost),
                Record::Rewound {
                    acp_session_id,
                    from,
                } => backing.rewound(&mut entries, acp_session_id, from),
                record @ (Record::Configured(_)
                | Record::Archived { .. }
                | Record::Unarchived
                | Record::Marked { .. }
                | Record::NeedsUser { .. }
                | Record::Unread { .. }
                | Record::WorktreeReleased
                | Record::WorktreeBranch { .. }
                | Record::WorktreeKept { .. }
                | Record::WorktreeSource(_)
                | Record::Background { .. }
                | Record::ChildReport(_)
                | Record::ArchiveArmed { .. }) => {
                    standing.apply(record);
                }
                // Either a newer daemon's kind or a known kind that failed to decode (corruption).
                Record::Unrecognized(value) => log_unrecognized(&value, path, line),
                // The reader yields these normalised, never as `Other`.
                Record::Header(_)
                | Record::Entry(_)
                | Record::Append { .. }
                | Record::Update { .. } => {}
            },
        }
    }

    let Some(mut header) = header else {
        tracing::warn!(%path, "skipping a transcript with no header line");
        return None;
    };
    header.acp_session_id = backing.acp_session_id.or(header.acp_session_id.take());
    Some(Replay {
        header,
        entries,
        label_origin,
        standing,
        pending_context_lost: backing.context_lost,
    })
}

fn adopt_header(held: &mut Option<SessionHeader>, found: SessionHeader, path: &str, line: usize) {
    if held.is_some() {
        tracing::warn!(%path, line, "ignoring a second header line");
        return;
    }
    if found.version > FORMAT_VERSION {
        tracing::info!(%path, version = found.version, "reading a newer daemon's file");
    }
    *held = Some(found);
}

fn last_prompt_at(transcript: &[TranscriptEntry]) -> Option<u64> {
    transcript.iter().rev().find_map(|entry| match &entry.body {
        EntryBody::UserMessage(_) => Some(entry.recorded_at),
        _ => None,
    })
}

fn log_unrecognized(value: &serde_json::Value, path: &str, line: usize) {
    let kind = value.get("kind").and_then(serde_json::Value::as_str);
    if kind.is_some_and(|kind| Record::KINDS.contains(&kind)) {
        tracing::warn!(%path, line, ?kind, "a known record kind failed to decode");
    } else {
        tracing::debug!(%path, line, ?kind, "keeping a record this build does not know");
    }
}

/// What a session's records leave it standing at, where the last record of
/// each kind wins.
#[derive(Default)]
struct Standing {
    /// Empty for a transcript written before configuration was persisted.
    config: SessionConfig,
    /// The first non-empty set recorded: what the session declared when it was created.
    declared: Option<SessionConfig>,
    archived_at: Option<u64>,
    mark: SessionMark,
    needs_user: Option<String>,
    unread_since: Option<u64>,
    worktree: WorktreeStanding,
    source_worktree: Option<crate::worktree::SourceWorktree>,
    /// Counted only once a host that still holds the session is attached.
    background: Vec<crate::air_tasks::KeptTask>,
    /// Kept across a restart because an adapter host keeps the turn it waits on.
    archive_armed: bool,
    /// The last entry was written in the current shape, not lifted from an older one.
    tail_is_current: bool,
}

impl Standing {
    fn apply(&mut self, record: Record) {
        match record {
            Record::Configured(stored) => {
                let config = match SessionConfig::from_stored(&stored) {
                    Ok(config) => config,
                    Err(error) => {
                        tracing::warn!(%error, "skipping a configuration that does not read");
                        return;
                    }
                };
                if self.declared.is_none() && !config.options().is_empty() {
                    self.declared = Some(config.clone());
                }
                self.config = config;
            }
            Record::Archived { archived_at } => {
                self.archived_at = Some(archived_at);
                self.mark = SessionMark::Unmarked;
                self.needs_user = None;
                self.unread_since = None;
                self.background.clear();
                self.archive_armed = false;
            }
            Record::Unarchived => self.archived_at = None,
            Record::Marked { mark } => self.mark = mark.read(),
            Record::NeedsUser { reason } => self.needs_user = reason,
            Record::Unread { since } => self.unread_since = since,
            Record::WorktreeReleased => self.worktree.released = true,
            Record::WorktreeBranch { branch } => self.worktree.last_seen_branch = Some(branch),
            Record::WorktreeKept { reason } => self.worktree.kept = reason,
            Record::WorktreeSource(source) => self.source_worktree = Some(source),
            Record::Background { tasks } => self.background = tasks,
            Record::ChildReport(chunk) => chunk.add_to(&mut self.background),
            Record::ArchiveArmed { armed } => self.archive_armed = armed,
            _ => {}
        }
    }
}

/// What the worktree records say about the tree the header names.
#[derive(Default)]
struct WorktreeStanding {
    released: bool,
    last_seen_branch: Option<String>,
    kept: Option<String>,
}

impl WorktreeStanding {
    fn onto(self, made: crate::worktree::ManagedWorktree) -> crate::worktree::ManagedWorktree {
        made.released_if(self.released)
            .last_seen_as(self.last_seen_branch)
            .kept_as(self.kept)
    }
}

fn raise_generation(generations: &mut HashMap<String, u64>, header: &SessionHeader) {
    generations
        .entry(header.adapter.clone())
        .and_modify(|highest| *highest = (*highest).max(header.generation))
        .or_insert(header.generation);
}

/// What the replayed records say backs the session now. Later rebinds win.
#[derive(Default)]
struct Backing {
    acp_session_id: Option<String>,
    /// Cleared by the `context_lost` entry that reports it.
    context_lost: Option<String>,
}

impl Backing {
    fn rebound(&mut self, acp_session_id: String, context_lost: Option<String>) {
        self.acp_session_id = Some(acp_session_id);
        if context_lost.is_some() {
            self.context_lost = context_lost;
        }
    }

    fn rewound(&mut self, entries: &mut Entries, acp_session_id: String, from: EntryId) {
        if let Some(at) = entries.iter().position(|entry| entry.id == from) {
            entries.truncate(at);
        }
        self.acp_session_id = Some(acp_session_id);
    }

    fn saw(&mut self, entry: &TranscriptEntry) {
        if matches!(&entry.body, EntryBody::Error(error)
            if error.code.as_deref() == Some(uniji_protocol::entry::CONTEXT_LOST))
        {
            self.context_lost = None;
        }
    }
}

/// One replayed transcript.
///
/// `label_origin` is derived from the record stream rather than read off the
/// header: it is a consequence of which records the file holds, so persisting
/// it would create a second source of truth free to contradict them.
struct Replay {
    header: SessionHeader,
    entries: Entries,
    label_origin: LabelOrigin,
    standing: Standing,
    pending_context_lost: Option<String>,
}

/// Applies a [`Record::Renamed`] line to the header being replayed.
///
/// Split out of [`replay`]'s match so that function stays under the line
/// budget clippy enforces — the logic itself is unchanged from what the
/// match arm held.
fn relabel(
    held: &mut LabelOrigin,
    record: Record,
    header: Option<&mut SessionHeader>,
    path: &str,
    line: usize,
) {
    let (origin, label) = match record {
        Record::Renamed { label } => (LabelOrigin::Renamed, label),
        Record::Generated { title } => (LabelOrigin::Generated, title),
        Record::Titled { title } => (LabelOrigin::Titled, title),
        _ => return,
    };
    if held.yields_to(origin) {
        *held = origin;
        apply_rename(header, label, path, line);
    }
}

fn apply_rename(header: Option<&mut SessionHeader>, label: String, path: &str, line: usize) {
    match header {
        Some(header) => header.label = label,
        None => {
            tracing::warn!(
                %path,
                line,
                "dropping a rename with no header to apply it to"
            );
        }
    }
}

/// `0` is the pre-timestamp transcript's "unknown", and must not become 1970.
fn restored_last_activity(transcript: &[TranscriptEntry]) -> Option<u64> {
    transcript
        .last()
        .map(|entry| entry.recorded_at)
        .filter(|recorded| *recorded != 0)
}

#[cfg(test)]
mod tests;

/// The other half: what a *daemon* built from a restored session list does — serve
/// it, open it, and bind an ACP session to it on the first prompt.
#[cfg(test)]
mod daemon_tests {
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use tempfile::{TempDir, tempdir};
    use tokio::sync::broadcast;
    use uniji_protocol::entry::EntryBody;
    use uniji_protocol::session_options::{SessionConfigKind, SessionConfigOption};
    use uniji_protocol::{
        event::Event,
        prompt::{PromptRequest, PromptRequestExt},
        request::ClientRequest,
        session::{
            ListSessionsResponse, NewSessionRequest, NewSessionResponse, OpenSessionRequest,
            OpenSessionResponse, SessionInfo, SessionState,
        },
        session_options::{SetSessionConfigOptionRequest, SetSessionConfigOptionResponse},
    };

    use super::*;
    use crate::adapter::AdapterRunner;
    use crate::config::MODE_CONFIG_ID;
    use crate::ipc::handle_request;
    use crate::proxy::{Direction, TraceLog};
    use crate::state::SharedState;
    use crate::testing::{
        CHUNKS, Gate, LifecycleLog, LoadLog, MODES, ModeLog, NewSessionLog, Speaker, agent_text,
        dies_once_runner, harness_at, lifecycle_stub_runner, loadable_modes_stub_runner,
        loadable_stub_runner, logging_stub_runner, modes_stub_runner, said, stub_runner, user_text,
    };
    use crate::transcript::{Record, transcript_file_name};

    const RESTORED_ID: &str = "claude:1:acp-7";
    /// The agent's own id inside [`RESTORED_ID`] — what `session/load` names.
    const RESTORED_ACP_ID: &str = "acp-7";
    /// The directory the restored session was created in. Deliberately not the
    /// test process's cwd: a daemon restarted elsewhere must still quote the
    /// session's *original* directory back to the agent.
    const RESTORED_CWD: &str = "/tmp/uniji-original-session-cwd";

    fn line(record: &Record) -> String {
        serde_json::to_string(record).expect("serializes")
    }

    /// Every fixture in this module speaks in messages, but a replayed
    /// transcript also carries turn boundaries and other non-message bodies.
    /// Pulls the role and text back out of a message body, and `None` for
    /// anything else, so callers can `filter_map` down to the conversation
    /// the tests are actually asserting about without losing a message that
    /// should be there.
    fn as_message(entry: &TranscriptEntry) -> Option<(Speaker, String)> {
        let role = match &entry.body {
            EntryBody::UserMessage(_) => Speaker::User,
            EntryBody::AgentMessage(_) => Speaker::Agent,
            _ => return None,
        };
        Some((role, entry.body.text()?))
    }

    /// A sessions directory holding one session: a header, a user prompt, and
    /// one agent message persisted as an entry plus two continuations.
    async fn seeded_dir() -> TempDir {
        seeded_dir_with_acp(Some(RESTORED_ACP_ID)).await
    }

    /// [`seeded_dir`], with control over the agent's own session id in the
    /// header — `None` standing in for a transcript written before it was
    /// persisted.
    async fn seeded_dir_with_acp(acp_session_id: Option<&str>) -> TempDir {
        seeded_dir_in(acp_session_id, PathBuf::from(RESTORED_CWD), None).await
    }

    async fn seeded_dir_in(
        acp_session_id: Option<&str>,
        cwd: PathBuf,
        worktree: Option<crate::worktree::ManagedWorktree>,
    ) -> TempDir {
        let dir = tempdir().expect("temp dir");
        let file = [
            line(&Record::Header(SessionHeader {
                version: crate::stored::FORMAT_VERSION,
                session_id: RESTORED_ID.to_string(),
                label: "Session 7".to_string(),
                label_n: 7,
                adapter: "claude".to_string(),
                generation: 1,
                created_at: 1_700_000_000,
                acp_session_id: acp_session_id.map(ToString::to_string),
                cwd: Some(cwd),
                worktree,
                repo: None,
                notify: true,
                scripted: false,
                unattended: false,
                parent: None,
                subagent: false,
            })),
            line(
                &Record::entry(&TranscriptEntry {
                    id: 1,
                    turn: 0,
                    recorded_at: 0,
                    updated_at: 0,
                    body: user_text("first prompt")(1),
                })
                .expect("stores"),
            ),
            line(
                &Record::entry(&TranscriptEntry {
                    id: 2,
                    turn: 0,
                    recorded_at: 0,
                    updated_at: 0,
                    body: agent_text("old")(2),
                })
                .expect("stores"),
            ),
            line(&Record::Append {
                entry_id: 2,
                text: None,
                content: Some(crate::stored::StoredChunk::of(&crate::pre_acp::text_chunk(
                    " reply",
                ))),
                at: 0,
            }),
        ]
        .join("\n");
        tokio::fs::write(
            dir.path().join(transcript_file_name(RESTORED_ID)),
            format!("{file}\n"),
        )
        .await
        .expect("writes the fixture");
        dir
    }

    /// The property that makes a `seq` mean the same thing either side
    /// of a restart: the counter continues the file's numbering rather than
    /// starting a second run of it.
    ///
    /// Driven through `boot`, which is the startup sequence `serve` runs — a
    /// test that seeded the counter by hand would be asserting about a daemon
    /// nobody starts.
    #[tokio::test]
    async fn a_restart_resumes_the_sequence_the_file_already_holds() {
        let dir = seeded_dir().await;
        let (state, _events) = daemon_over(&dir).await;

        // The fixture is a header, two entries and an append, and its open turn
        // is closed as cut off: five records.
        assert_eq!(
            state.sequences.session(RESTORED_ID).await.current().await,
            5,
            "the counter resumes at what the file holds"
        );

        // And what a client is told on opening it agrees with that.
        let opened = handle_request(
            ClientRequest::OpenSession(OpenSessionRequest {
                session_id: RESTORED_ID.to_string(),
                limit: None,
            }),
            &state,
        )
        .await
        .expect("the restored session opens");
        let opened: OpenSessionResponse = serde_json::from_value(opened).expect("decodes");
        assert_eq!(opened.seq, 5);

        // The next record continues the file rather than colliding with a
        // number a client already holds.
        let transcript = {
            let sessions = state.sessions.lock().await;
            Arc::clone(&sessions.get(RESTORED_ID).expect("restored").transcript)
        };
        crate::transcript::record_entry(
            &state,
            RESTORED_ID,
            &transcript,
            user_text("after the restart"),
        )
        .await;
        assert_eq!(
            state.sequences.session(RESTORED_ID).await.current().await,
            6,
            "max + 1, not a second 1"
        );
    }

    /// A daemon booted over `dir`, with one `claude` adapter backed by a stub.
    async fn daemon_over(dir: &TempDir) -> (Arc<SharedState>, broadcast::Receiver<SequencedEvent>) {
        boot(
            dir,
            "claude",
            stub_runner(
                "stub-session",
                None,
                TraceLog::new(),
                Arc::new(AtomicUsize::new(0)),
            ),
        )
        .await
    }

    /// The startup sequence `main` runs: restore the session list, then seed the
    /// counters from it before anything can mint a new session.
    async fn boot(
        dir: &TempDir,
        adapter: &str,
        runner: AdapterRunner,
    ) -> (Arc<SharedState>, broadcast::Receiver<SequencedEvent>) {
        let restored = restore(dir.path()).await;
        let (state, events) = harness_at(
            PathBuf::from(dir.path()),
            vec![(adapter.to_string(), runner)],
        );
        state.adapters.seed_generations(&restored.generations);
        *state.sessions.lock().await = restored.sessions;
        state
            .next_label
            .store(restored.next_label, Ordering::SeqCst);
        // Mirrors `serve`, or every session's numbering would restart at 1.
        state.sequences.seed(restored.sequences).await;
        (state, events)
    }

    async fn session_list(state: &Arc<SharedState>) -> Vec<SessionInfo> {
        let result = handle_request(
            ClientRequest::ListSessions(uniji_protocol::session::ListSessionsRequest::default()),
            state,
        )
        .await
        .expect("a session list");
        serde_json::from_value::<ListSessionsResponse>(result)
            .expect("decodes")
            .sessions
    }

    /// A reader that walks every session must not read each transcript back:
    /// that is how the daemon's heap came to grow with session history.
    #[tokio::test]
    async fn reading_every_session_reads_no_transcript_back() {
        let dir = tempdir().expect("temp dir");
        for n in 1..=20_u64 {
            let session_id = format!("claude:1:acp-{n}");
            let mut lines = vec![
                line(&Record::Header(SessionHeader {
                    version: crate::stored::FORMAT_VERSION,
                    session_id: session_id.clone(),
                    label: format!("Session {n}"),
                    label_n: n,
                    adapter: "claude".to_string(),
                    generation: 1,
                    created_at: 1_700_000_000 + n,
                    acp_session_id: Some(format!("acp-{n}")),
                    cwd: Some(PathBuf::from(RESTORED_CWD)),
                    worktree: None,
                    repo: None,
                    notify: true,
                    scripted: false,
                    unattended: false,
                    parent: None,
                    subagent: false,
                })),
                line(
                    &Record::entry(&TranscriptEntry {
                        id: 1,
                        turn: 0,
                        recorded_at: 0,
                        updated_at: 0,
                        body: agent_text(&format!("reply {n}"))(1),
                    })
                    .expect("stores"),
                ),
            ];
            if n % 2 == 0 {
                lines.push(line(&Record::NeedsUser {
                    reason: Some("a choice".to_string()),
                }));
            }
            tokio::fs::write(
                dir.path().join(transcript_file_name(&session_id)),
                lines.join("\n") + "\n",
            )
            .await
            .expect("writes");
        }
        let (state, _events) = daemon_over(&dir).await;

        crate::ipc::seed_push_with_restored(&state).await;
        let listed = session_list(&state).await;
        let unlinked = uniji_protocol::prompt::media_uri(&crate::media::path_media_id(Path::new(
            "/tmp/linked-by-nobody",
        )));
        let fetched = handle_request(
            ClientRequest::FetchFile(uniji_protocol::file::FetchFileRequest {
                uri: unlinked,
                session_id: Some("claude:1:acp-1".into()),
                preview: None,
            }),
            &state,
        )
        .await;

        assert_eq!(listed.len(), 20);
        assert!(
            listed
                .iter()
                .all(|session| session.uniji.headline.is_some())
        );
        assert!(fetched.is_err(), "a path no agent linked is refused");
        for (id, entry) in state.sessions.lock().await.iter() {
            assert!(!entry.transcript.is_held().await, "{id} was read back");
        }
        assert_eq!(crate::transcript::held::held_count(&state).await, 0);

        {
            let sessions = state.sessions.lock().await;
            let entry = sessions.values().next().expect("a session");
            drop(entry.transcript.lock().await);
        }
        assert_eq!(crate::transcript::held::held_count(&state).await, 1);
    }

    async fn turn_end(events: &mut broadcast::Receiver<SequencedEvent>, session_id: &str) -> bool {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                match events.recv().await {
                    Ok(SequencedEvent { event, .. })
                        if event
                            .turn_end()
                            .is_some_and(|ended| ended.session_id == session_id) =>
                    {
                        return true;
                    }
                    Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => {}
                    Err(broadcast::error::RecvError::Closed) => return false,
                }
            }
        })
        .await
        .unwrap_or(false)
    }

    #[tokio::test]
    async fn list_sessions_serves_the_restored_session_list() {
        let dir = seeded_dir().await;
        let (state, _events) = daemon_over(&dir).await;

        let sessions = session_list(&state).await;

        assert_eq!(sessions.len(), 1);
        assert_eq!(sessions[0].id, RESTORED_ID);
        assert_eq!(sessions[0].title, "Session 7");
        assert_eq!(sessions[0].uniji.adapter, "claude");
        assert_eq!(sessions[0].uniji.created_at, 1_700_000_000);
        // Not the test process's directory, so a row quoting the daemon's own cwd fails.
        assert_eq!(sessions[0].cwd.as_deref(), Some(Path::new(RESTORED_CWD)));
        // Restored, not bound: nothing has prompted it, so no agent stands
        // behind it yet — the next prompt is what binds one.
        assert_eq!(*sessions[0].status(), SessionState::Asleep);
    }

    #[tokio::test]
    async fn opening_a_restored_session_returns_its_full_transcript() {
        let dir = seeded_dir().await;
        let (state, _events) = daemon_over(&dir).await;

        let result = handle_request(
            ClientRequest::OpenSession(OpenSessionRequest {
                session_id: RESTORED_ID.to_string(),
                limit: None,
            }),
            &state,
        )
        .await
        .expect("the session opens");
        let opened: OpenSessionResponse = serde_json::from_value(result).expect("decodes");

        let transcript: Vec<(Speaker, String)> =
            opened.transcript.iter().filter_map(as_message).collect();
        assert_eq!(
            transcript,
            [
                (Speaker::User, "first prompt".to_string()),
                (Speaker::Agent, "old reply".to_string())
            ],
            "the persisted continuation is folded back into its message"
        );
        assert_eq!(opened.state, SessionState::Asleep);
    }

    /// The headline resume criterion: a restored session takes a prompt with
    /// no ceremony, and everything new lands in the file it already had.
    #[tokio::test]
    async fn prompting_a_restored_session_binds_an_agent_and_keeps_its_file() {
        let dir = seeded_dir().await;
        let (state, mut events) = daemon_over(&dir).await;

        handle_request(
            ClientRequest::Prompt(PromptRequest::text(
                RESTORED_ID.to_string(),
                "second prompt".to_string(),
            )),
            &state,
        )
        .await
        .expect("a restored session accepts a prompt");
        assert!(
            turn_end(&mut events, RESTORED_ID).await,
            "the bound agent should complete the turn"
        );

        // Still one session, still one file: the resume continued the
        // transcript rather than opening a second one under a new id.
        let mut files = Vec::new();
        let mut read = tokio::fs::read_dir(dir.path()).await.expect("reads");
        while let Ok(Some(item)) = read.next_entry().await {
            files.push(item.file_name().to_string_lossy().into_owned());
        }
        assert_eq!(
            files,
            [transcript_file_name(RESTORED_ID)],
            "a resumed session must not start a second transcript file"
        );

        // What the running daemon holds for this session, pre-restart.
        let live: Vec<(Speaker, String)> = {
            let sessions = state.sessions.lock().await;
            let entry = sessions
                .get(RESTORED_ID)
                .expect("still in the session list");
            let transcript = entry.transcript.lock().await;
            transcript.iter().filter_map(as_message).collect()
        };
        assert!(
            live.starts_with(&[
                (Speaker::User, "first prompt".to_string()),
                (Speaker::Agent, "old reply".to_string()),
                (Speaker::User, "second prompt".to_string()),
            ]),
            "the resumed turn continues the restored history; got {live:?}"
        );
        let agent_reply: String = live
            .iter()
            .skip(3)
            .filter(|(role, _)| *role == Speaker::Agent)
            .map(|(_, text)| text.as_str())
            .collect();
        assert_eq!(
            agent_reply,
            CHUNKS.concat(),
            "the bound agent's reply landed in the restored session's transcript"
        );

        // And a second restart reproduces exactly that — which is the whole
        // claim: what the daemon holds in memory is what the disk gives back.
        let again = restore(dir.path()).await;
        let entry = again.sessions.get(RESTORED_ID).expect("still restorable");
        let restored_again: Vec<(Speaker, String)> = entry
            .transcript
            .lock()
            .await
            .iter()
            .filter_map(as_message)
            .collect();
        assert_eq!(
            restored_again, live,
            "a restart must reproduce the transcript the daemon had in memory"
        );
        assert_eq!(
            entry.label, "second prompt",
            "the label the prompt gave the untitled session survives the restart"
        );
    }

    /// Boots `dir` against an adapter that can resume its own sessions, and
    /// prompts the restored session — the sequence every test below shares.
    ///
    /// Returns what the agent was asked to load and every method it saw, which
    /// between them say whether the session was resumed or silently replaced.
    #[tokio::test]
    async fn a_delete_while_the_adapter_is_down_reaches_the_agent() {
        let dir = seeded_dir().await;
        let log = LifecycleLog::new();
        let (state, _events) = boot(
            &dir,
            "claude",
            lifecycle_stub_runner("acp", log.clone(), true),
        )
        .await;

        handle_request(
            ClientRequest::Delete(uniji_protocol::session::DeleteSessionRequest::new(
                RESTORED_ID.to_string(),
            )),
            &state,
        )
        .await
        .expect("deleted");

        tokio::time::timeout(Duration::from_secs(5), async {
            while log.deleted().is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the agent is sent session/delete");
        assert_eq!(log.deleted(), [RESTORED_ACP_ID]);
    }

    #[tokio::test]
    async fn a_delete_whose_adapter_cannot_start_still_deletes() {
        let dir = seeded_dir().await;
        let (state, _events) = boot(
            &dir,
            "elsewhere",
            stub_runner(
                "acp",
                None,
                TraceLog::new(),
                Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            ),
        )
        .await;

        let answer = handle_request(
            ClientRequest::Delete(uniji_protocol::session::DeleteSessionRequest::new(
                RESTORED_ID.to_string(),
            )),
            &state,
        )
        .await;

        assert_eq!(answer.expect("deleted"), serde_json::json!({}));
        assert!(!state.sessions.lock().await.contains_key(RESTORED_ID));
    }

    async fn prompt_restored_on_loadable(
        dir: &TempDir,
        forget: Option<&str>,
    ) -> (LoadLog, TraceLog) {
        let loads = LoadLog::new();
        if let Some(session_id) = forget {
            loads.forget(session_id);
        }
        prompt_restored_with(dir, loads).await
    }

    /// [`prompt_restored_on_loadable`] against a stub whose advertised rebind
    /// verbs the caller chose.
    async fn prompt_restored_with(dir: &TempDir, loads: LoadLog) -> (LoadLog, TraceLog) {
        let trace = TraceLog::new();
        let (state, mut events) = boot(
            dir,
            "claude",
            loadable_stub_runner("stub-session", loads.clone(), trace.clone()),
        )
        .await;

        handle_request(
            ClientRequest::Prompt(PromptRequest::text(
                RESTORED_ID.to_string(),
                "second prompt".to_string(),
            )),
            &state,
        )
        .await
        .expect("a restored session accepts a prompt");
        assert!(
            turn_end(&mut events, RESTORED_ID).await,
            "the resumed session should complete the turn"
        );

        (loads, trace)
    }

    /// The headline: an adapter that can resume its own sessions is asked to,
    /// so the agent gets the conversation back instead of an empty context.
    ///
    /// `session/new` is the assertion that matters. Without it this would pass
    /// against an implementation that loaded the session *and* minted a fresh
    /// one, which is the failure the transcript cannot show — it reads
    /// continuous either way.
    #[tokio::test]
    async fn a_restored_session_resumes_the_agents_own_session() {
        let dir = seeded_dir().await;

        let (loads, trace) = prompt_restored_on_loadable(&dir, None).await;

        assert_eq!(
            loads.ids(),
            [RESTORED_ACP_ID],
            "the agent should have been asked to load its own session"
        );
        let methods = trace.methods(Direction::Downstream);
        assert!(
            methods.iter().any(|method| method == "session/load"),
            "expected a session/load; got {methods:?}"
        );
        assert!(
            !methods.iter().any(|method| method == "session/new"),
            "a resumed session must not also mint a fresh one; got {methods:?}"
        );
    }

    /// The id `session/load` names comes out of the stored header, not out of
    /// Uniji's own id.
    ///
    /// The fixture is the point: Uniji's id is `claude:1:acp-7`, but the header
    /// records a *different* agent id. An implementation that split Uniji's id
    /// on the separator would load `acp-7` and pass every other test here.
    #[tokio::test]
    async fn the_loaded_id_comes_from_stored_state_not_from_unijis_own_id() {
        let stored = "agent-side-id-nothing-like-unijis";
        let dir = seeded_dir_with_acp(Some(stored)).await;

        let (loads, _trace) = prompt_restored_on_loadable(&dir, None).await;

        assert_eq!(
            loads.ids(),
            [stored],
            "the load must use the persisted agent id, not one re-derived from `{RESTORED_ID}`"
        );
    }

    /// An adapter that never advertised `loadSession` keeps the old behaviour:
    /// a fresh ACP session, and a prompt that works. Exercised rather than
    /// assumed — this is the path every other adapter is on today.
    #[tokio::test]
    async fn an_adapter_without_load_session_starts_a_fresh_one() {
        let dir = seeded_dir().await;
        let trace = TraceLog::new();
        let (state, mut events) = boot(
            &dir,
            "claude",
            stub_runner(
                "stub-session",
                None,
                trace.clone(),
                Arc::new(AtomicUsize::new(0)),
            ),
        )
        .await;

        handle_request(
            ClientRequest::Prompt(PromptRequest::text(
                RESTORED_ID.to_string(),
                "second prompt".to_string(),
            )),
            &state,
        )
        .await
        .expect("a restored session still accepts a prompt");
        assert!(
            turn_end(&mut events, RESTORED_ID).await,
            "the freshly bound session should complete the turn"
        );

        let methods = trace.methods(Direction::Downstream);
        assert!(
            !methods.iter().any(|method| method == "session/load"),
            "an adapter that disclaims loadSession must not be asked; got {methods:?}"
        );
        assert!(
            methods.iter().any(|method| method == "session/new"),
            "expected the fresh-session fallback; got {methods:?}"
        );
    }

    /// A transcript written before the agent id was persisted has nothing to
    /// load, so it falls back rather than guessing at an id.
    #[tokio::test]
    async fn a_header_without_an_agent_id_falls_back_to_a_fresh_session() {
        let dir = seeded_dir_with_acp(None).await;

        let (loads, trace) = prompt_restored_on_loadable(&dir, None).await;

        assert!(
            loads.ids().is_empty(),
            "nothing was persisted to load; got {:?}",
            loads.ids()
        );
        assert!(
            trace
                .methods(Direction::Downstream)
                .iter()
                .any(|method| method == "session/new"),
            "the prompt must still be served by a fresh session"
        );
    }

    /// The agent forgot a session it once had. Refusing the prompt would make
    /// the resume strictly worse than not having tried, so the load failure
    /// degrades to a fresh session and the turn still completes.
    #[tokio::test]
    async fn a_refused_load_degrades_to_a_fresh_session() {
        let dir = seeded_dir().await;

        let (loads, trace) = prompt_restored_on_loadable(&dir, Some(RESTORED_ACP_ID)).await;

        assert_eq!(
            loads.ids(),
            [RESTORED_ACP_ID],
            "the load should have been attempted"
        );
        let methods = trace.methods(Direction::Downstream);
        assert!(
            methods.iter().any(|method| method == "session/load"),
            "expected the attempt; got {methods:?}"
        );
        assert!(
            methods.iter().any(|method| method == "session/new"),
            "a refused load must fall back to a fresh session; got {methods:?}"
        );
    }

    /// An adapter that advertises `session/resume` and not `loadSession` still
    /// gets the agent's context back, and keeps the ACP session it had.
    ///
    /// `session/new` and the bound id are the assertions that matter: an
    /// implementation that fell back to a fresh session would complete the turn
    /// all the same, on an id the agent has never seen the conversation under.
    #[tokio::test]
    async fn an_adapter_with_only_resume_is_asked_to_resume_its_own_session() {
        let dir = seeded_dir().await;
        let loads = LoadLog::resume_only();
        let trace = TraceLog::new();
        let (state, mut events) = boot(
            &dir,
            "claude",
            loadable_stub_runner("stub-session", loads.clone(), trace.clone()),
        )
        .await;

        handle_request(
            ClientRequest::Prompt(PromptRequest::text(
                RESTORED_ID.to_string(),
                "second prompt".to_string(),
            )),
            &state,
        )
        .await
        .expect("a restored session accepts a prompt");
        assert!(
            turn_end(&mut events, RESTORED_ID).await,
            "the resumed session should complete the turn"
        );

        assert_eq!(
            loads.ids(),
            [RESTORED_ACP_ID],
            "the agent should have been asked to resume its own session"
        );
        let methods = trace.methods(Direction::Downstream);
        assert!(
            methods.iter().any(|method| method == "session/resume"),
            "expected a session/resume; got {methods:?}"
        );
        for refused in ["session/load", "session/new"] {
            assert!(
                !methods.iter().any(|method| method == refused),
                "a resume-only adapter must not be sent {refused}; got {methods:?}"
            );
        }
        let sessions = state.sessions.lock().await;
        let entry = sessions
            .get(RESTORED_ID)
            .expect("still in the session list");
        assert_eq!(
            entry.acp_session_id.as_deref(),
            Some(RESTORED_ACP_ID),
            "the same ACP session should still back the Uniji session"
        );
    }

    /// One rule, for an adapter that advertises both: `session/load` first.
    #[tokio::test]
    async fn an_adapter_with_both_verbs_is_asked_to_load_not_resume() {
        let dir = seeded_dir().await;

        let (loads, trace) = prompt_restored_with(&dir, LoadLog::load_and_resume()).await;

        assert_eq!(loads.ids(), [RESTORED_ACP_ID]);
        let methods = trace.methods(Direction::Downstream);
        assert!(
            methods.iter().any(|method| method == "session/load"),
            "expected a session/load; got {methods:?}"
        );
        assert!(
            !methods.iter().any(|method| method == "session/resume"),
            "load answered, so resume must not be tried; got {methods:?}"
        );
    }

    /// The same degradation as a refused load: a resume the agent refuses
    /// falls back to a fresh session rather than failing the prompt.
    #[tokio::test]
    async fn a_refused_resume_degrades_to_a_fresh_session() {
        let dir = seeded_dir().await;
        let loads = LoadLog::resume_only();
        loads.forget(RESTORED_ACP_ID);

        let (loads, trace) = prompt_restored_with(&dir, loads).await;

        assert_eq!(loads.ids(), [RESTORED_ACP_ID]);
        let methods = trace.methods(Direction::Downstream);
        assert!(
            methods.iter().any(|method| method == "session/resume"),
            "expected the attempt; got {methods:?}"
        );
        assert!(
            methods.iter().any(|method| method == "session/new"),
            "a refused resume must fall back to a fresh session; got {methods:?}"
        );
    }

    /// `session/load` replays the conversation before it answers. Those updates
    /// are history, not the next turn's output — folded into the turn, they
    /// would append the whole conversation to the transcript a second time,
    /// after the new user message.
    ///
    /// The load replays two chunks the agent would never say again, so anything
    /// leaking through shows up as text rather than as a count.
    #[tokio::test]
    async fn a_loaded_sessions_replayed_history_is_not_read_as_the_next_turn() {
        let dir = seeded_dir().await;
        let loads = LoadLog::new();
        loads.replays(&["REPLAYED-OLD-", "HISTORY"]);
        let trace = TraceLog::new();
        let (state, mut events) = boot(
            &dir,
            "claude",
            loadable_stub_runner("stub-session", loads, trace),
        )
        .await;

        handle_request(
            ClientRequest::Prompt(PromptRequest::text(
                RESTORED_ID.to_string(),
                "second prompt".to_string(),
            )),
            &state,
        )
        .await
        .expect("a restored session accepts a prompt");
        assert!(
            turn_end(&mut events, RESTORED_ID).await,
            "the resumed session should complete the turn"
        );

        let live: Vec<(Speaker, String)> = {
            let sessions = state.sessions.lock().await;
            let entry = sessions
                .get(RESTORED_ID)
                .expect("still in the session list");
            let transcript = entry.transcript.lock().await;
            transcript.iter().filter_map(as_message).collect()
        };

        assert!(
            !live.iter().any(|(_, text)| text.contains("REPLAYED")),
            "the load's replayed history leaked into the transcript; got {live:?}"
        );
        assert!(
            live.starts_with(&[
                (Speaker::User, "first prompt".to_string()),
                (Speaker::Agent, "old reply".to_string()),
                (Speaker::User, "second prompt".to_string()),
            ]),
            "the resumed turn must continue the restored history; got {live:?}"
        );
        // Concatenated, so this reads the reply's text however the fold groups its chunks.
        let after_prompt: String = live
            .iter()
            .skip(3)
            .filter(|(role, _)| *role == Speaker::Agent)
            .map(|(_, text)| text.as_str())
            .collect();
        assert_eq!(
            after_prompt,
            CHUNKS.concat(),
            "the turn must add the new reply and nothing else; got {live:?}"
        );
    }

    /// ACP requires the load to quote the session's *own* working directory,
    /// and a daemon can be restarted from anywhere. Substituting the current
    /// process's cwd would have the agent refuse perfectly valid sessions.
    #[tokio::test]
    async fn the_load_quotes_the_directory_the_session_was_created_in() {
        let dir = seeded_dir().await;
        let loads = LoadLog::new();
        let (state, mut events) = boot(
            &dir,
            "claude",
            loadable_stub_runner("stub-session", loads.clone(), TraceLog::new()),
        )
        .await;

        handle_request(
            ClientRequest::Prompt(PromptRequest::text(
                RESTORED_ID.to_string(),
                "second prompt".to_string(),
            )),
            &state,
        )
        .await
        .expect("a restored session accepts a prompt");
        assert!(turn_end(&mut events, RESTORED_ID).await, "turn completes");

        assert_eq!(
            loads.cwds(),
            [PathBuf::from(RESTORED_CWD)],
            "the load must carry the session's original cwd, not the daemon's"
        );
    }

    /// The same invariant, over a directory a *client* chose rather than one a
    /// fixture seeded: a session created with an explicit `cwd` has to survive
    /// the restart and still be quoted back to the agent.
    ///
    /// The two halves are what make it a restart rather than a round trip: the
    /// session is minted on one daemon, and the load is asserted on a second
    /// one booted over the same directory, holding none of the first's state.
    #[tokio::test]
    async fn a_chosen_directory_survives_a_restart() {
        let dir = tempdir().expect("temp dir");
        let chosen = tempdir().expect("temp dir");
        let chosen = chosen.path().to_path_buf();

        let news = NewSessionLog::new();
        let (first, _events) = boot(
            &dir,
            "claude",
            logging_stub_runner("stub-session", None, news),
        )
        .await;
        let created = handle_request(
            ClientRequest::NewSession(NewSessionRequest {
                cwd: Some(chosen.clone()),
                config_options: Vec::new(),
                ..NewSessionRequest::default()
            }),
            &first,
        )
        .await
        .expect("a new session");
        let session_id = serde_json::from_value::<NewSessionResponse>(created)
            .expect("decodes")
            .session_id
            .to_string();
        drop(first);

        let loads = LoadLog::new();
        let (restarted, mut events) = boot(
            &dir,
            "claude",
            loadable_stub_runner("stub-session", loads.clone(), TraceLog::new()),
        )
        .await;
        handle_request(
            ClientRequest::Prompt(PromptRequest::text(
                session_id.clone(),
                "after the restart".to_string(),
            )),
            &restarted,
        )
        .await
        .expect("a restored session accepts a prompt");
        assert!(turn_end(&mut events, &session_id).await, "turn completes");

        assert_eq!(
            loads.cwds(),
            [chosen],
            "the load must quote the directory the client chose, not the restarted daemon's"
        );
    }

    /// A fallback starts a *fresh* ACP session, and it has to start in the
    /// session's own directory rather than the daemon's.
    ///
    /// Otherwise the header and the session disagree: the header keeps naming
    /// the original directory while the agent was handed the daemon's. And
    /// because a fallback persists the id it actually bound (see below), the
    /// next restart loads that id quoting a directory it was never created in
    /// — which a conforming agent refuses, permanently.
    ///
    /// Asserted for both fallbacks, since they reach the same line by different
    /// routes: an adapter that cannot load at all, and one that refused this
    /// session.
    #[tokio::test]
    async fn a_fallback_starts_the_fresh_session_in_the_sessions_own_directory() {
        let dir = seeded_dir().await;
        let news = NewSessionLog::new();
        let (state, mut events) = boot(
            &dir,
            "claude",
            logging_stub_runner("stub-session", None, news.clone()),
        )
        .await;

        handle_request(
            ClientRequest::Prompt(PromptRequest::text(
                RESTORED_ID.to_string(),
                "second prompt".to_string(),
            )),
            &state,
        )
        .await
        .expect("a restored session accepts a prompt");
        assert!(turn_end(&mut events, RESTORED_ID).await, "turn completes");

        assert_eq!(
            news.cwds(),
            [PathBuf::from(RESTORED_CWD)],
            "an adapter that cannot load still has to be given the session's own directory"
        );
    }

    #[tokio::test]
    async fn a_refused_load_falls_back_into_the_sessions_own_directory() {
        let dir = seeded_dir().await;
        let loads = LoadLog::new();
        loads.forget(RESTORED_ACP_ID);
        let news = NewSessionLog::new();
        let (state, mut events) = boot(
            &dir,
            "claude",
            logging_stub_runner("stub-session", Some(loads.clone()), news.clone()),
        )
        .await;

        handle_request(
            ClientRequest::Prompt(PromptRequest::text(
                RESTORED_ID.to_string(),
                "second prompt".to_string(),
            )),
            &state,
        )
        .await
        .expect("a restored session accepts a prompt");
        assert!(turn_end(&mut events, RESTORED_ID).await, "turn completes");

        assert_eq!(
            loads.ids(),
            [RESTORED_ACP_ID],
            "the load has to have been attempted, or the fallback is untested"
        );
        assert_eq!(
            news.cwds(),
            [PathBuf::from(RESTORED_CWD)],
            "a refused load must not drop the session into the daemon's directory"
        );
    }

    /// A daemon-managed worktree whose directory was deleted while its branch
    /// survived, as a prune that missed a live session leaves it.
    async fn removed_worktree() -> (TempDir, crate::worktree::ManagedWorktree) {
        let tmp = tempdir().expect("temp dir");
        let root = tmp.path().join("repo");
        std::fs::create_dir(&root).expect("the repo dir");
        for args in [
            &["init", "-q"][..],
            &[
                "-c",
                "user.email=t@example.com",
                "-c",
                "user.name=t",
                "commit",
                "-q",
                "--allow-empty",
                "-m",
                "c",
            ],
        ] {
            let status = uniji_server::repo::detached_git()
                .arg("-C")
                .arg(&root)
                .args(args)
                .status()
                .await
                .expect("git runs");
            assert!(status.success(), "git {args:?}");
        }
        let worktree = crate::worktree::create(&root, &tmp.path().join("worktrees"), false)
            .await
            .expect("a worktree");
        std::fs::remove_dir_all(&worktree.path).expect("removes the worktree directory");
        (tmp, worktree)
    }

    async fn git_in(dir: &Path, args: &[&str]) -> String {
        let output = uniji_server::repo::detached_git()
            .arg("-C")
            .arg(dir)
            .args(["-c", "user.email=t@example.com", "-c", "user.name=t"])
            .args(args)
            .output()
            .await
            .expect("git runs");
        assert!(output.status.success(), "git {args:?}");
        String::from_utf8_lossy(&output.stdout).trim().to_owned()
    }

    async fn prompt_restored(
        state: &Arc<SharedState>,
        events: &mut broadcast::Receiver<SequencedEvent>,
    ) {
        handle_request(
            ClientRequest::Prompt(PromptRequest::text(
                RESTORED_ID.to_string(),
                "a prompt".to_string(),
            )),
            state,
        )
        .await
        .expect("a restored session accepts a prompt");
        assert!(turn_end(events, RESTORED_ID).await, "turn completes");
    }

    #[tokio::test]
    async fn a_missing_worktree_comes_back_on_the_branch_the_session_renamed_it_to() {
        let (_repo, worktree) = removed_worktree().await;
        let path = worktree.path.to_str().expect("utf-8").to_owned();
        crate::worktree::unlock(&worktree, "session").await;
        git_in(&worktree.main_checkout, &["worktree", "prune"]).await;
        git_in(
            &worktree.main_checkout,
            &["worktree", "add", "-q", &path, &worktree.branch],
        )
        .await;
        let dir = seeded_dir_in(
            Some(RESTORED_ACP_ID),
            worktree.path.clone(),
            Some(worktree.clone()),
        )
        .await;
        git_in(
            &worktree.path,
            &["commit", "-q", "--allow-empty", "-m", "session work"],
        )
        .await;
        git_in(&worktree.path, &["branch", "-m", "feat/x"]).await;
        let (state, mut events) = boot(
            &dir,
            "claude",
            loadable_stub_runner("stub-session", LoadLog::new(), TraceLog::new()),
        )
        .await;

        prompt_restored(&state, &mut events).await;
        tokio::time::timeout(Duration::from_secs(10), async {
            while state.sessions.lock().await[RESTORED_ID]
                .worktree
                .as_ref()
                .and_then(|worktree| worktree.last_seen_branch.clone())
                .is_none()
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the turn end records the renamed branch");
        git_in(&worktree.main_checkout, &["worktree", "remove", &path]).await;
        let (state, mut events) = boot(
            &dir,
            "claude",
            loadable_stub_runner("stub-session", LoadLog::new(), TraceLog::new()),
        )
        .await;
        prompt_restored(&state, &mut events).await;

        assert_eq!(
            git_in(&worktree.path, &["branch", "--show-current"]).await,
            "feat/x"
        );
        assert_eq!(
            git_in(&worktree.path, &["log", "-1", "--format=%s"]).await,
            "session work",
            "the session resumes with its own commits"
        );
    }

    fn context_lost_at(transcript: &[TranscriptEntry]) -> Option<usize> {
        transcript.iter().position(|entry| {
            matches!(&entry.body, EntryBody::Error(error)
                if error.code.as_deref() == Some(uniji_protocol::entry::CONTEXT_LOST))
        })
    }

    #[tokio::test]
    async fn a_missing_worktree_is_recreated_before_the_load() {
        let (_repo, worktree) = removed_worktree().await;
        let dir = seeded_dir_in(
            Some(RESTORED_ACP_ID),
            worktree.path.clone(),
            Some(worktree.clone()),
        )
        .await;
        let loads = LoadLog::new();
        loads.requires_existing_cwd();
        let trace = TraceLog::new();
        let (state, mut events) = boot(
            &dir,
            "claude",
            loadable_stub_runner("stub-session", loads.clone(), trace.clone()),
        )
        .await;

        handle_request(
            ClientRequest::Prompt(PromptRequest::text(
                RESTORED_ID.to_string(),
                "second prompt".to_string(),
            )),
            &state,
        )
        .await
        .expect("a restored session accepts a prompt");
        assert!(turn_end(&mut events, RESTORED_ID).await, "turn completes");

        assert!(
            worktree.path.is_dir(),
            "the worktree is back at its own path"
        );
        assert_eq!(loads.ids(), [RESTORED_ACP_ID]);
        let methods = trace.methods(Direction::Downstream);
        assert!(
            !methods.iter().any(|method| method == "session/new"),
            "the load must succeed against the recreated worktree; got {methods:?}"
        );
        let transcript = state.sessions.lock().await[RESTORED_ID].transcript.clone();
        assert_eq!(context_lost_at(&transcript.lock().await), None);
    }

    #[tokio::test]
    async fn a_missing_worktree_whose_branch_is_gone_is_recut_before_the_load() {
        let (_repo, worktree) = removed_worktree().await;
        crate::worktree::unlock(&worktree, "session").await;
        let status = uniji_server::repo::detached_git()
            .arg("-C")
            .arg(&worktree.main_checkout)
            .args(["worktree", "prune"])
            .status()
            .await
            .expect("git runs");
        assert!(status.success());
        let status = uniji_server::repo::detached_git()
            .arg("-C")
            .arg(&worktree.main_checkout)
            .args(["branch", "-D", "-q", &worktree.branch])
            .status()
            .await
            .expect("git runs");
        assert!(status.success(), "deletes the branch");
        let dir = seeded_dir_in(
            Some(RESTORED_ACP_ID),
            worktree.path.clone(),
            Some(worktree.clone()),
        )
        .await;
        let loads = LoadLog::new();
        loads.requires_existing_cwd();
        let trace = TraceLog::new();
        let (state, mut events) = boot(
            &dir,
            "claude",
            loadable_stub_runner("stub-session", loads.clone(), trace.clone()),
        )
        .await;

        handle_request(
            ClientRequest::Prompt(PromptRequest::text(
                RESTORED_ID.to_string(),
                "second prompt".to_string(),
            )),
            &state,
        )
        .await
        .expect("a restored session accepts a prompt");
        assert!(turn_end(&mut events, RESTORED_ID).await, "turn completes");

        let branch = uniji_server::repo::detached_git()
            .arg("-C")
            .arg(&worktree.path)
            .args(["branch", "--show-current"])
            .output()
            .await
            .expect("git runs");
        assert_eq!(
            String::from_utf8_lossy(&branch.stdout).trim(),
            worktree.branch,
            "the worktree is back, on a branch of its old name"
        );
        assert_eq!(loads.ids(), [RESTORED_ACP_ID]);
        let methods = trace.methods(Direction::Downstream);
        assert!(
            !methods.iter().any(|method| method == "session/new"),
            "the load must succeed against the recut worktree; got {methods:?}"
        );
        let transcript = state.sessions.lock().await[RESTORED_ID].transcript.clone();
        let transcript = transcript.lock().await;
        let notice = transcript
            .iter()
            .position(|entry| {
                matches!(&entry.body, EntryBody::Error(error)
                    if error.code.as_deref() == Some(uniji_protocol::entry::WORKTREE_RECUT))
            })
            .expect("the recut is reported");
        let prompt = transcript
            .iter()
            .position(|entry| entry.body.text().as_deref() == Some("second prompt"))
            .expect("the prompt is recorded");
        assert_eq!(
            notice,
            prompt + 1,
            "reported inside the turn, ahead of the reply"
        );
    }

    #[tokio::test]
    async fn a_refused_load_marks_the_fallback_in_the_transcript() {
        let dir = seeded_dir().await;
        let loads = LoadLog::new();
        loads.forget(RESTORED_ACP_ID);
        let (state, mut events) = boot(
            &dir,
            "claude",
            loadable_stub_runner("stub-session", loads, TraceLog::new()),
        )
        .await;

        handle_request(
            ClientRequest::Prompt(PromptRequest::text(
                RESTORED_ID.to_string(),
                "second prompt".to_string(),
            )),
            &state,
        )
        .await
        .expect("a refused load still serves the prompt");
        assert!(turn_end(&mut events, RESTORED_ID).await, "turn completes");

        let transcript = state.sessions.lock().await[RESTORED_ID].transcript.clone();
        let transcript = transcript.lock().await;
        let marker = context_lost_at(&transcript).expect("the fallback is marked");
        let prompt = transcript
            .iter()
            .position(|entry| entry.body.text().as_deref() == Some("second prompt"))
            .expect("the prompt is recorded");
        assert_eq!(
            marker,
            prompt + 1,
            "marked inside the turn, ahead of the reply"
        );
        drop(transcript);

        let reread = restore(dir.path()).await;
        let persisted = reread.sessions[RESTORED_ID].transcript.lock().await.clone();
        assert!(
            context_lost_at(&persisted).is_some(),
            "the marker survives a restart"
        );
    }

    /// A set binds a session as a prompt does, so a refusal can land with no
    /// turn to report it; a restart before the next prompt must not drop it.
    #[tokio::test]
    async fn a_refusal_no_turn_reported_yet_survives_a_restart() {
        let dir = tempdir().expect("temp dir");
        let (state, _events) = boot(
            &dir,
            "claude",
            loadable_modes_stub_runner("acp", LoadLog::new(), ModeLog::new()),
        )
        .await;
        let created = handle_request(
            ClientRequest::NewSession(NewSessionRequest::default()),
            &state,
        )
        .await
        .expect("a new session");
        let session_id = serde_json::from_value::<NewSessionResponse>(created)
            .expect("decodes")
            .session_id
            .to_string();
        let agent_id = state.sessions.lock().await[&session_id]
            .acp_session_id
            .clone()
            .expect("bound");
        drop(state);

        let refusing = LoadLog::new();
        refusing.forget(&agent_id);
        let (state, _events) = boot(
            &dir,
            "claude",
            loadable_modes_stub_runner("acp", refusing.clone(), ModeLog::new()),
        )
        .await;
        handle_request(
            ClientRequest::SetConfigOption(SetSessionConfigOptionRequest::new(
                session_id.clone(),
                MODE_CONFIG_ID,
                MODES[1].0,
            )),
            &state,
        )
        .await
        .expect("a set binds the session");
        assert_eq!(refusing.ids(), [agent_id], "the load was refused");
        drop(state);

        let (state, mut events) = boot(
            &dir,
            "claude",
            loadable_modes_stub_runner("acp", LoadLog::new(), ModeLog::new()),
        )
        .await;
        handle_request(
            ClientRequest::Prompt(PromptRequest::text(
                session_id.clone(),
                "after the restart".to_string(),
            )),
            &state,
        )
        .await
        .expect("the prompt binds the session");
        assert!(turn_end(&mut events, &session_id).await, "turn completes");

        let transcript = state.sessions.lock().await[&session_id].transcript.clone();
        assert!(
            context_lost_at(&transcript.lock().await).is_some(),
            "the first turn after the restart reports the refusal"
        );
        drop(transcript);
        let reread = restore(dir.path()).await;
        assert_eq!(
            reread.sessions[&session_id].pending_context_lost, None,
            "reported once, then never again"
        );
    }

    /// When the load is refused, the session runs on a *different* ACP session
    /// from the one the header names — so the header no longer describes what
    /// backs it.
    ///
    /// Left unrecorded, the next restart resumes the id the agent already
    /// refused: either failing the same way forever, or (worse) succeeding
    /// against a stale session and silently dropping every turn taken since the
    /// fallback.
    #[tokio::test]
    async fn a_fallback_records_the_session_it_actually_bound() {
        let dir = seeded_dir().await;

        let _ = prompt_restored_on_loadable(&dir, Some(RESTORED_ACP_ID)).await;

        let bound = state_acp_id(&dir).await;
        assert_ne!(
            bound.as_deref(),
            Some(RESTORED_ACP_ID),
            "a restart would resume the very session the agent just refused"
        );
        assert!(
            bound.is_some(),
            "the fallback's own session id must be recoverable"
        );
    }

    /// Re-reads `dir` from disk and returns what a restart would resume the
    /// restored session on.
    async fn state_acp_id(dir: &TempDir) -> Option<String> {
        restore(dir.path())
            .await
            .sessions
            .get(RESTORED_ID)
            .expect("still restorable")
            .acp_session_id
            .clone()
    }

    /// A resumed session is still the *same* Uniji session: its transcript
    /// continues in the file it already had, exactly as the fresh-bind path
    /// guarantees.
    #[tokio::test]
    async fn a_resumed_session_keeps_its_transcript_file() {
        let dir = seeded_dir().await;

        let _ = prompt_restored_on_loadable(&dir, None).await;

        let mut files = Vec::new();
        let mut read = tokio::fs::read_dir(dir.path()).await.expect("reads");
        while let Ok(Some(item)) = read.next_entry().await {
            files.push(item.file_name().to_string_lossy().into_owned());
        }
        assert_eq!(
            files,
            [transcript_file_name(RESTORED_ID)],
            "a resumed session must not start a second transcript file"
        );
    }

    /// The label counter has to resume past what was restored, or the session list
    /// grows a second "Session 7".
    #[tokio::test]
    async fn a_new_session_after_a_restore_does_not_reuse_a_label() {
        let dir = seeded_dir().await;
        let (state, _events) = daemon_over(&dir).await;

        handle_request(
            ClientRequest::NewSession(NewSessionRequest {
                cwd: None,
                config_options: Vec::new(),
                ..NewSessionRequest::default()
            }),
            &state,
        )
        .await
        .expect("a new session");

        let mut labels: Vec<String> = session_list(&state)
            .await
            .into_iter()
            .map(|session| session.title)
            .collect();
        labels.sort();
        assert_eq!(labels, ["Session 7", "Session 8"]);
    }

    /// A restored session naming an adapter this daemon was not started with
    /// is refused rather than quietly continued on another vendor's agent.
    #[tokio::test]
    async fn a_restored_session_whose_adapter_is_gone_is_refused() {
        let dir = seeded_dir().await;
        let restored = restore(dir.path()).await;
        let (state, _events) = harness_at(
            PathBuf::from(dir.path()),
            vec![(
                "codex".to_string(),
                stub_runner(
                    "stub-session",
                    None,
                    TraceLog::new(),
                    Arc::new(AtomicUsize::new(0)),
                ),
            )],
        );
        *state.sessions.lock().await = restored.sessions;

        let response = handle_request(
            ClientRequest::Prompt(PromptRequest::text(
                RESTORED_ID.to_string(),
                "hello".to_string(),
            )),
            &state,
        )
        .await;

        let Err(error) = response else {
            panic!("expected a refusal, got {response:?}");
        };
        assert_eq!(error.reason(), Some("notConfigured"), "{error:?}");
        assert!(error.message.contains("`uniji config check`"), "{error:?}");
    }

    /// Uniji session ids were unique *within one daemon lifetime*: the
    /// generation counter restarted at 1 every boot, and ACP ids are
    /// connection-local. Now that ids outlive the process, the first session
    /// after a restart would otherwise reproduce a restored id exactly —
    /// evicting it from the session list and appending a second header to its file.
    ///
    /// The stub deliberately mints the same ACP id the fixture holds, so the
    /// collision is forced rather than hoped for.
    #[tokio::test]
    async fn a_session_minted_after_a_restore_cannot_collide_with_a_restored_id() {
        let dir = tempdir().expect("temp dir");
        let colliding = "claude:1:stub-session-1";
        tokio::fs::write(
            dir.path().join(transcript_file_name(colliding)),
            format!(
                "{}\n",
                line(&Record::Header(SessionHeader {
                    version: crate::stored::FORMAT_VERSION,
                    session_id: colliding.to_string(),
                    label: "Session 1".to_string(),
                    label_n: 1,
                    adapter: "claude".to_string(),
                    generation: 1,
                    created_at: 1,
                    acp_session_id: Some("stub-session-1".to_string()),
                    cwd: None,
                    worktree: None,
                    repo: None,
                    notify: true,
                    scripted: false,
                    unattended: false,
                    parent: None,
                    subagent: false,
                }))
            ),
        )
        .await
        .expect("writes");

        let (state, _events) = daemon_over(&dir).await;
        handle_request(
            ClientRequest::NewSession(NewSessionRequest {
                cwd: None,
                config_options: Vec::new(),
                ..NewSessionRequest::default()
            }),
            &state,
        )
        .await
        .expect("a new session");

        let ids: Vec<String> = session_list(&state)
            .await
            .into_iter()
            .map(|session| session.id)
            .collect();
        assert_eq!(
            ids.len(),
            2,
            "the restored session was evicted; got {ids:?}"
        );
        assert!(
            ids.contains(&colliding.to_string()),
            "the restored session must survive; got {ids:?}"
        );
    }

    /// Two clients prompting an unbound session both see `prompt_tx == None`.
    /// Without a bind guard each would start its own ACP session and leave two
    /// agents streaming into one transcript.
    #[tokio::test]
    async fn concurrent_first_prompts_bind_exactly_one_agent() {
        let dir = seeded_dir().await;
        let trace = TraceLog::new();
        let (state, _events) = boot(
            &dir,
            "claude",
            stub_runner(
                "stub-session",
                None,
                trace.clone(),
                Arc::new(AtomicUsize::new(0)),
            ),
        )
        .await;

        let prompts = (0..2).map(|n| {
            let state = state.clone();
            async move {
                handle_request(
                    ClientRequest::Prompt(PromptRequest::text(
                        RESTORED_ID.to_string(),
                        format!("prompt {n}"),
                    )),
                    &state,
                )
                .await
            }
        });
        let results = futures::future::join_all(prompts).await;
        assert!(
            results.iter().all(Result::is_ok),
            "both prompts should be accepted; got {results:?}"
        );

        let new_sessions = trace
            .methods(Direction::Downstream)
            .iter()
            .filter(|method| *method == "session/new")
            .count();
        assert_eq!(
            new_sessions, 1,
            "a racing pair of first prompts must bind one agent, not two"
        );
    }

    /// An adapter exit marks its sessions errored but their turn task keeps
    /// looping, so the sender stays open. Left bound, every later prompt would
    /// be routed into the dead ACP session forever — the resume path exists
    /// precisely for this case.
    #[tokio::test]
    async fn a_session_whose_adapter_died_rebinds_on_the_next_prompt() {
        let dir = tempdir().expect("temp dir");
        let stop = Gate::closed();
        let (state, _events) = boot(
            &dir,
            "claude",
            dies_once_runner("stub-session", stop.clone()),
        )
        .await;

        let created = handle_request(
            ClientRequest::NewSession(NewSessionRequest {
                cwd: None,
                config_options: Vec::new(),
                ..NewSessionRequest::default()
            }),
            &state,
        )
        .await
        .expect("a new session");
        let session_id =
            serde_json::from_value::<uniji_protocol::session::NewSessionResponse>(created)
                .expect("decodes")
                .session_id
                .to_string();

        let mut events = state.events_tx.subscribe();
        stop.open();
        assert!(
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    match events.recv().await {
                        Ok(SequencedEvent {
                            event: Event::SessionChanged(changed),
                            ..
                        }) if changed.session.id == session_id
                            && *changed.session.status()
                                == uniji_protocol::session::SessionState::Lost =>
                        {
                            return true;
                        }
                        Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => {}
                        Err(broadcast::error::RecvError::Closed) => return false,
                    }
                }
            })
            .await
            .unwrap_or(false),
            "the adapter's exit should be reported"
        );

        let mut events = state.events_tx.subscribe();
        handle_request(
            ClientRequest::Prompt(PromptRequest::text(
                session_id.clone(),
                "still there?".to_string(),
            )),
            &state,
        )
        .await
        .expect("the session rebinds rather than routing into a dead agent");
        assert!(
            turn_end(&mut events, &session_id).await,
            "the rebound session should complete a turn"
        );

        let sessions = state.sessions.lock().await;
        assert!(
            !sessions
                .get(&session_id)
                .expect("in the session list")
                .errored,
            "a rebound session is no longer errored"
        );
    }

    /// A crash can leave a transcript's last line unterminated. The next append
    /// would land on that same line and concatenate onto the fragment,
    /// destroying a record that was itself written correctly.
    #[tokio::test]
    async fn a_torn_final_line_cannot_swallow_the_next_record() {
        let dir = tempdir().expect("temp dir");
        let id = "claude:1:acp-1";
        let path = dir.path().join(transcript_file_name(id));
        tokio::fs::write(
            &path,
            format!(
                "{}\n{}\n{{\"kind\":\"ent",
                line(&Record::Header(SessionHeader {
                    version: crate::stored::FORMAT_VERSION,
                    session_id: id.to_string(),
                    label: "Session 1".to_string(),
                    label_n: 1,
                    adapter: "claude".to_string(),
                    generation: 1,
                    created_at: 1,
                    acp_session_id: Some("acp-1".to_string()),
                    cwd: None,
                    worktree: None,
                    repo: None,
                    notify: true,
                    scripted: false,
                    unattended: false,
                    parent: None,
                    subagent: false,
                })),
                line(
                    &Record::entry(&TranscriptEntry {
                        id: 1,
                        turn: 0,
                        recorded_at: 0,
                        updated_at: 0,
                        body: user_text("before the crash")(1),
                    })
                    .expect("stores")
                )
            ),
        )
        .await
        .expect("writes");

        let (state, _events) = daemon_over(&dir).await;

        // The lock is dropped before the call: `record_entry` takes it to stamp `last_activity_at`.
        let transcript = state
            .sessions
            .lock()
            .await
            .get(id)
            .expect("restored")
            .transcript
            .clone();

        // A record written after the restore, exactly as the daemon writes one.
        crate::transcript::record_entry(&state, id, &transcript, agent_text("after the crash"))
            .await;

        let again = restore(dir.path()).await;
        let entry = again.sessions.get(id).expect("still restorable");
        let texts: Vec<String> = entry
            .transcript
            .lock()
            .await
            .iter()
            .filter_map(as_message)
            .map(|(_, text)| text)
            .collect();
        assert_eq!(
            texts,
            ["before the crash", "after the crash"],
            "the record written after a torn tail must survive the next restart"
        );
    }

    #[tokio::test]
    async fn an_unknown_update_survives_a_restart_with_its_payload() {
        let dir = tempdir().expect("temp dir");
        let id = "claude:1:acp-1";
        let earlier = serde_json::json!({"sessionUpdate": "hologram", "x": 1});
        let newer_build = serde_json::json!({"sessionUpdate": "hologram_v3", "rays": 4});
        let later = serde_json::json!({"sessionUpdate": "mirage", "depth": [2, 3]});
        tokio::fs::write(
            dir.path().join(transcript_file_name(id)),
            format!(
                "{}\n{}\n{}\n",
                line(&Record::Header(SessionHeader {
                    version: crate::stored::FORMAT_VERSION,
                    session_id: id.to_string(),
                    label: "Session 1".to_string(),
                    label_n: 1,
                    adapter: "claude".to_string(),
                    generation: 1,
                    created_at: 1,
                    acp_session_id: Some("acp-1".to_string()),
                    cwd: None,
                    worktree: None,
                    repo: None,
                    notify: true,
                    scripted: false,
                    unattended: false,
                    parent: None,
                    subagent: false,
                })),
                serde_json::json!({
                    "kind": "entry", "id": 1, "turn": 0, "recorded_at": 5, "updated_at": 0,
                    "body": {"sessionUpdate": "_sh.uniji/unknown", "update": earlier}
                }),
                serde_json::json!({
                    "kind": "entry", "id": 2, "turn": 0, "recorded_at": 6, "updated_at": 0,
                    "body": newer_build
                })
            ),
        )
        .await
        .expect("writes");

        let (state, _events) = daemon_over(&dir).await;
        let transcript = state
            .sessions
            .lock()
            .await
            .get(id)
            .expect("restored")
            .transcript
            .clone();
        let body = uniji_protocol::entry::EntryBody::Unknown(
            uniji_protocol::entry::UnknownBody::relayed(later.clone()),
        );
        crate::transcript::record_entry(&state, id, &transcript, move |_| body).await;

        let again = restore(dir.path()).await;
        let updates: Vec<serde_json::Value> = again
            .sessions
            .get(id)
            .expect("still restorable")
            .transcript
            .lock()
            .await
            .iter()
            .filter_map(|entry| match &entry.body {
                uniji_protocol::entry::EntryBody::Unknown(unknown) => Some(unknown.update.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(updates, [earlier, newer_build, later]);
    }

    /// The header is written before the session id reaches any client, so a
    /// transcript's first line is always its header.
    #[tokio::test]
    async fn a_header_precedes_the_first_entry_on_disk() {
        let dir = tempdir().expect("temp dir");
        let (state, _events) = daemon_over(&dir).await;
        let created = handle_request(
            ClientRequest::NewSession(NewSessionRequest {
                cwd: None,
                config_options: Vec::new(),
                ..NewSessionRequest::default()
            }),
            &state,
        )
        .await
        .expect("a new session");
        let session_id =
            serde_json::from_value::<uniji_protocol::session::NewSessionResponse>(created)
                .expect("decodes")
                .session_id
                .to_string();

        let contents =
            tokio::fs::read_to_string(dir.path().join(transcript_file_name(&session_id)))
                .await
                .expect("the session has a transcript file");
        let first = contents.lines().next().expect("a first line");
        assert!(
            matches!(
                serde_json::from_str::<Record>(first).expect("parses"),
                Record::Header(_)
            ),
            "the first line must be the header; got {first}"
        );

        let header: Record = serde_json::from_str(first).expect("parses");
        let Record::Header(header) = header else {
            unreachable!("asserted above")
        };
        assert_eq!(header.session_id, session_id);
        assert!(
            header.generation >= 1,
            "a live session is never the restored sentinel generation"
        );
    }

    async fn options_of(state: &Arc<SharedState>, session_id: &str) -> Vec<SessionConfigOption> {
        let opened = handle_request(
            ClientRequest::OpenSession(OpenSessionRequest {
                session_id: session_id.to_string(),
                limit: None,
            }),
            state,
        )
        .await
        .expect("the session opens");
        serde_json::from_value::<OpenSessionResponse>(opened)
            .expect("decodes")
            .config_options
    }

    fn ids(options: &[SessionConfigOption]) -> Vec<&str> {
        options.iter().map(|option| &*option.config_id.0).collect()
    }

    fn current_value(option: &SessionConfigOption) -> &str {
        let SessionConfigKind::Select(select) = &option.kind else {
            panic!("expected a select, got {option:?}");
        };
        &select.current_value.0
    }

    /// A set no stub declares, so a rebind that replaced it is visible by id.
    fn stale_config() -> SessionConfig {
        let mut config = SessionConfig::default();
        config.replace(vec![SessionConfigOption::boolean("fast", "Fast", true)]);
        config
    }

    /// [`seeded_dir`], its session last configured as [`stale_config`].
    async fn configured_dir() -> TempDir {
        let dir = seeded_dir().await;
        let path = dir.path().join(transcript_file_name(RESTORED_ID));
        let mut file = tokio::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .await
            .expect("opens the fixture");
        let record = format!(
            "{}\n",
            line(&Record::configured(&stale_config()).expect("stores"))
        );
        file.write_all(record.as_bytes())
            .await
            .expect("appends the configuration");
        file.flush().await.expect("flushes the configuration");
        dir
    }

    async fn prompt_and_finish(
        state: &Arc<SharedState>,
        events: &mut broadcast::Receiver<SequencedEvent>,
    ) {
        handle_request(
            ClientRequest::Prompt(PromptRequest::text(
                RESTORED_ID.to_string(),
                "after the restart".to_string(),
            )),
            state,
        )
        .await
        .expect("a restored session accepts a prompt");
        assert!(turn_end(events, RESTORED_ID).await, "the turn completes");
    }

    /// The acceptance case: options a live session declared, and the value a
    /// client moved one to, are what the session offers after a restart —
    /// before any prompt has bound an agent to it.
    #[tokio::test]
    async fn a_restart_keeps_the_declared_options_and_their_values() {
        let dir = tempdir().expect("temp dir");
        let (state, _events) = harness_at(
            dir.path().to_path_buf(),
            vec![(
                "claude".to_string(),
                modes_stub_runner("acp", ModeLog::new()),
            )],
        );
        let created = handle_request(
            ClientRequest::NewSession(NewSessionRequest::default()),
            &state,
        )
        .await
        .expect("a new session");
        let session_id = serde_json::from_value::<NewSessionResponse>(created)
            .expect("decodes")
            .session_id
            .to_string();
        handle_request(
            ClientRequest::SetConfigOption(SetSessionConfigOptionRequest::new(
                session_id.clone(),
                MODE_CONFIG_ID,
                MODES[1].0,
            )),
            &state,
        )
        .await
        .expect("the mode can be set");
        let before = options_of(&state, &session_id).await;
        assert_eq!(
            current_value(&before[0]),
            MODES[1].0,
            "the set landed before the restart"
        );
        drop(state);

        let (state, _events) = boot(&dir, "claude", modes_stub_runner("acp", ModeLog::new())).await;

        assert_eq!(options_of(&state, &session_id).await, before);
    }

    /// The replayed options draw chips before any prompt, so a set there must
    /// reach an agent rather than refuse for want of one bound.
    #[tokio::test]
    async fn a_set_before_the_first_prompt_binds_an_agent_and_applies() {
        let dir = tempdir().expect("temp dir");
        let (state, _events) = harness_at(
            dir.path().to_path_buf(),
            vec![(
                "claude".to_string(),
                modes_stub_runner("acp", ModeLog::new()),
            )],
        );
        let created = handle_request(
            ClientRequest::NewSession(NewSessionRequest::default()),
            &state,
        )
        .await
        .expect("a new session");
        let session_id = serde_json::from_value::<NewSessionResponse>(created)
            .expect("decodes")
            .session_id
            .to_string();
        drop(state);

        let modes = ModeLog::new();
        let (state, _events) = boot(&dir, "claude", modes_stub_runner("acp", modes.clone())).await;
        assert!(
            !options_of(&state, &session_id).await.is_empty(),
            "the restored session offers its options before any prompt"
        );

        let set = handle_request(
            ClientRequest::SetConfigOption(SetSessionConfigOptionRequest::new(
                session_id.clone(),
                MODE_CONFIG_ID,
                MODES[1].0,
            )),
            &state,
        )
        .await
        .expect("a set on a restored session binds an agent rather than refusing");

        assert_eq!(modes.selected(), [MODES[1].0], "the agent was asked");
        let options = serde_json::from_value::<SetSessionConfigOptionResponse>(set)
            .expect("decodes")
            .config_options;
        assert_eq!(current_value(&options[0]), MODES[1].0);
        assert_eq!(options_of(&state, &session_id).await, options);
    }

    /// The persisted set stands only until an agent speaks again: a rebind
    /// through a fresh `session/new` replaces it, and a further restart
    /// replays the replacement rather than the stale set.
    #[tokio::test]
    async fn a_fresh_rebind_replaces_the_persisted_options() {
        let dir = configured_dir().await;
        let (state, mut events) = boot(
            &dir,
            "claude",
            modes_stub_runner("stub-session", ModeLog::new()),
        )
        .await;
        assert_eq!(ids(&options_of(&state, RESTORED_ID).await), ["fast"]);

        prompt_and_finish(&state, &mut events).await;
        assert_eq!(
            ids(&options_of(&state, RESTORED_ID).await),
            [MODE_CONFIG_ID]
        );
        drop(state);

        let (state, _events) = daemon_over(&dir).await;
        assert_eq!(
            ids(&options_of(&state, RESTORED_ID).await),
            [MODE_CONFIG_ID],
            "the next restart replays the rebind's set, not the stale one"
        );
    }

    /// The same through `session/load`, whose reply the daemon reads for exactly
    /// this: without it, a resumable adapter would leave a restored session on
    /// its pre-restart options until the agent happened to announce a change.
    #[tokio::test]
    async fn a_loaded_rebind_replaces_the_persisted_options() {
        let dir = configured_dir().await;
        let loads = LoadLog::new();
        let (state, mut events) = boot(
            &dir,
            "claude",
            loadable_modes_stub_runner("stub-session", loads.clone(), ModeLog::new()),
        )
        .await;

        prompt_and_finish(&state, &mut events).await;

        assert_eq!(loads.ids(), [RESTORED_ACP_ID], "the session was loaded");
        assert_eq!(
            ids(&options_of(&state, RESTORED_ID).await),
            [MODE_CONFIG_ID]
        );
    }

    /// An agent reloading a session declares its own defaults, as the Claude
    /// adapter declares its settings' model; the value the session had chosen
    /// is set back on it and is what the session offers.
    #[tokio::test]
    async fn a_rebind_sets_back_the_values_the_session_had_chosen() {
        let dir = tempdir().expect("temp dir");
        let (state, _events) = boot(
            &dir,
            "claude",
            loadable_modes_stub_runner("acp", LoadLog::new(), ModeLog::new()),
        )
        .await;
        let created = handle_request(
            ClientRequest::NewSession(NewSessionRequest::default()),
            &state,
        )
        .await
        .expect("a new session");
        let session_id = serde_json::from_value::<NewSessionResponse>(created)
            .expect("decodes")
            .session_id
            .to_string();
        handle_request(
            ClientRequest::SetConfigOption(SetSessionConfigOptionRequest::new(
                session_id.clone(),
                MODE_CONFIG_ID,
                MODES[1].0,
            )),
            &state,
        )
        .await
        .expect("the mode can be set");
        drop(state);

        let loads = LoadLog::new();
        let modes = ModeLog::new();
        let (state, _events) = boot(
            &dir,
            "claude",
            loadable_modes_stub_runner("acp", loads.clone(), modes.clone()),
        )
        .await;
        resume_and_prompt(&state, &session_id).await;

        assert_eq!(loads.ids().len(), 1, "the session was loaded");
        assert_eq!(modes.selected(), [MODES[1].0], "the kept mode was set back");
        assert_eq!(
            current_value(&options_of(&state, &session_id).await[0]),
            MODES[1].0
        );
    }

    /// Every configuration change on the stream for `session_id` before the prompt that bound
    /// it, with the seq each landed under: the turn after it is the agent's own.
    fn config_changes_at_the_bind(
        events: &mut broadcast::Receiver<SequencedEvent>,
        session_id: &str,
    ) -> Vec<(
        Vec<SessionConfigOption>,
        Option<uniji_protocol::sequence::Seq>,
    )> {
        let mut changes = Vec::new();
        while let Ok(SequencedEvent { event, seq, .. }) = events.try_recv() {
            match event {
                Event::SessionConfigChanged(params) if params.session_id == session_id => {
                    changes.push((params.config_options, seq));
                }
                Event::TranscriptEntry(params)
                    if params.session_id == session_id
                        && matches!(said(&params.entry), Some(("user_message", _))) =>
                {
                    return changes;
                }
                _ => {}
            }
        }
        panic!("the prompt was not recorded: {changes:?}");
    }

    async fn resume_and_prompt(state: &Arc<SharedState>, session_id: &str) {
        handle_request(
            ClientRequest::Resume(uniji_protocol::session::ResumeSessionRequest {
                system_prompt: None,
                mcp_servers: None,
                additional_directories: None,
                session_id: session_id.to_string(),
                replay_from: None,
                config_options: Vec::new(),
            }),
            state,
        )
        .await
        .expect("the session resumes");
        handle_request(
            ClientRequest::Prompt(PromptRequest::text(session_id.to_string(), "go")),
            state,
        )
        .await
        .expect("the prompt binds the session");
    }

    /// A client watching the bind sees the kept choice once, not the agent's
    /// default first and the kept choice one round-trip later.
    #[tokio::test]
    async fn a_rebind_restoring_a_kept_choice_announces_once() {
        rebind_restoring_a_kept_mode_announces_once(ModeLog::new()).await;
    }

    /// The same when the agent also notifies each mode it is set to: a bind
    /// restores with no turn open, and an idle mode update is not announced.
    #[tokio::test]
    async fn a_rebind_announces_once_over_the_agents_own_updates() {
        rebind_restoring_a_kept_mode_announces_once(ModeLog::announcing_sets()).await;
    }

    async fn rebind_restoring_a_kept_mode_announces_once(modes: ModeLog) {
        let dir = tempdir().expect("temp dir");
        let (state, _events) = boot(
            &dir,
            "claude",
            loadable_modes_stub_runner("acp", LoadLog::new(), ModeLog::new()),
        )
        .await;
        let created = handle_request(
            ClientRequest::NewSession(NewSessionRequest::default()),
            &state,
        )
        .await
        .expect("a new session");
        let session_id = serde_json::from_value::<NewSessionResponse>(created)
            .expect("decodes")
            .session_id
            .to_string();
        handle_request(
            ClientRequest::SetConfigOption(SetSessionConfigOptionRequest::new(
                session_id.clone(),
                MODE_CONFIG_ID,
                MODES[1].0,
            )),
            &state,
        )
        .await
        .expect("the mode can be set");
        drop(state);

        let (state, mut events) = boot(
            &dir,
            "claude",
            loadable_modes_stub_runner("acp", LoadLog::new(), modes.clone()),
        )
        .await;
        resume_and_prompt(&state, &session_id).await;
        // A notification the agent sent mid-restore may still be in flight.
        tokio::time::sleep(Duration::from_millis(200)).await;

        assert_eq!(modes.selected(), [MODES[1].0], "the kept mode was set back");
        let changes = config_changes_at_the_bind(&mut events, &session_id);
        let [(options, seq)] = changes.as_slice() else {
            panic!("expected exactly one announcement, got {changes:?}");
        };
        assert_eq!(current_value(&options[0]), MODES[1].0);
        assert!(seq.is_some(), "the announcement carries its record's seq");
    }

    /// Options read back from the file appear out of nowhere at the bind, and
    /// are announced live: there is no new record for them to carry the seq of.
    #[tokio::test]
    async fn a_rebind_declaring_nothing_announces_the_persisted_options_once() {
        let dir = configured_dir().await;
        let (state, mut events) = boot(
            &dir,
            "claude",
            loadable_stub_runner("stub-session", LoadLog::new(), TraceLog::new()),
        )
        .await;

        resume_and_prompt(&state, RESTORED_ID).await;

        let changes = config_changes_at_the_bind(&mut events, RESTORED_ID);
        let [(options, seq)] = changes.as_slice() else {
            panic!("expected exactly one announcement, got {changes:?}");
        };
        assert_eq!(ids(options), ["fast"]);
        assert_eq!(*seq, None, "nothing was recorded to number it");
    }

    /// A load reply that declares nothing has not said the session has no
    /// options, so the persisted set stands.
    #[tokio::test]
    async fn a_load_that_declares_nothing_keeps_the_persisted_options() {
        let dir = configured_dir().await;
        let loads = LoadLog::new();
        let (state, mut events) = boot(
            &dir,
            "claude",
            loadable_stub_runner("stub-session", loads.clone(), TraceLog::new()),
        )
        .await;

        prompt_and_finish(&state, &mut events).await;

        assert_eq!(loads.ids(), [RESTORED_ACP_ID], "the session was loaded");
        assert_eq!(ids(&options_of(&state, RESTORED_ID).await), ["fast"]);
    }

    /// A transcript written before configuration was persisted still restores,
    /// with nothing declared.
    #[tokio::test]
    async fn a_transcript_without_a_configuration_restores_empty() {
        let dir = seeded_dir().await;
        let (state, _events) = daemon_over(&dir).await;
        assert_eq!(
            options_of(&state, RESTORED_ID).await,
            [] as [uniji_protocol::session_options::SessionConfigOption; 0]
        );
    }
}
