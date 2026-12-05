//! A session's transcript file: one header line, then one record per line,
//! appended and never rewritten, and the replay that reads it back.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::io::AsyncWriteExt;

use uniji_protocol::entry::{
    BodyPatch, ChunkTarget, EntryBody, TranscriptAppendNotification, TranscriptEntry,
    TranscriptEntryNotification, TranscriptUpdateNotification,
};
use uniji_protocol::{
    entry::{EntryId, TranscriptReplacedNotification, TurnIndex},
    event::Event,
    prompt::IdempotencyKey,
    sequence::Seq,
    session::SessionMark,
    session_options::SessionConfigChangedNotification,
};

#[cfg(test)]
pub(crate) mod bytes;
pub mod held;

pub use held::{Entries, Transcript};

use crate::config::SessionConfig;
use crate::pre_acp;
use crate::state::SharedState;
use crate::stored::{StoredChunk, StoredConfig, StoredEntry, StoredMark, StoredPatch};

/// The first line of a session's transcript file: everything about a session
/// that is not a transcript entry.
///
/// It lives in the same file rather than a sidecar so a session stays one
/// artifact written by one append-only path — two files would have to be kept
/// in step, and a half-written pair is a state the restore would have to
/// invent a rule for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct SessionHeader {
    /// The format version the file was created in. Zero in a file written
    /// before the header carried one.
    #[serde(default)]
    pub version: u32,
    /// Carried explicitly because the file *name* is a percent-escaped
    /// encoding of it. Reading the id back from the header keeps that encoding
    /// a one-way routing detail instead of requiring an inverse decoder.
    pub session_id: String,
    /// The title the session was minted with.
    #[serde(rename = "title")]
    pub label: String,
    /// The ordinal `label` was minted from. `next_label` needs the number and
    /// the session list needs the string; deriving one from the other would couple
    /// the restore to the exact minting format.
    #[serde(rename = "titleN")]
    pub label_n: u64,
    /// The adapter the session lives on.
    pub adapter: String,
    /// The adapter connection that minted this session. Carried so a restart
    /// can resume the generation counter above it — an id is
    /// `<adapter>:<generation>:<acp id>`, and a counter that restarted at 1
    /// would mint ids colliding with the restored ones.
    pub generation: u64,
    /// When the session was minted, in Unix epoch milliseconds.
    pub created_at: u64,
    /// The agent's *own* id for this session, as `session/load` needs it.
    ///
    /// Stored rather than split back out of [`Self::session_id`]: Uniji's id is
    /// an encoding Uniji owns, and re-deriving the ACP half at the call site
    /// would make every future change to that format a silent break in the
    /// resume path.
    ///
    /// `None` for a transcript written before this field existed. Defaulted
    /// rather than required because a header that fails to parse takes its whole
    /// session out of the session list — an older transcript must still restore, it
    /// simply cannot be loaded and falls back to a fresh session.
    #[serde(default)]
    pub acp_session_id: Option<String>,
    /// The working directory the session was created in.
    ///
    /// `session/load` requires the request's `cwd` to match the session's own,
    /// and the daemon can be restarted from anywhere — so substituting the new
    /// process's current directory would have the agent refuse perfectly valid
    /// sessions. Defaulted for the same reason as [`Self::acp_session_id`].
    #[serde(default)]
    pub cwd: Option<PathBuf>,
    /// The worktree the daemon made for this session, whose path is `cwd`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree: Option<crate::worktree::ManagedWorktree>,
    /// The repo `cwd` resolved to at spawn: git cannot answer once a removed
    /// worktree has taken `cwd` with it.
    #[serde(default)]
    pub repo: Option<String>,
    /// Whether this session may reach a phone. Written only when false, and a
    /// transcript from before the field reads true.
    #[serde(default = "may_notify", skip_serializing_if = "is_true")]
    pub notify: bool,
    /// A program started the session. Written only when true.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub scripted: bool,
    /// Started unattended. Written only when true.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub unattended: bool,
    /// The session whose agent started this one. Written only when there is one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<String>,
}

const fn may_notify() -> bool {
    true
}

#[allow(clippy::trivially_copy_pass_by_ref)]
const fn is_true(value: &bool) -> bool {
    *value
}

/// An entry line, in any shape it has ever been written in.
///
/// Untagged because every shape is spelled `"kind":"entry"` on disk and the
/// past cannot be renamed. Tried in order and unambiguous: the current body
/// requires `sessionUpdate`, the pre-ACP one `kind`, and the legacy shape has
/// no body but a `role`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(untagged)]
#[allow(
    clippy::large_enum_variant,
    reason = "The variants are lopsided because a legacy entry is three fields and a current one is the whole body union — which grows with every kind the wire learns. Boxing the large variant, as the lint suggests, would buy nothing: an `EntryRecord` is never held in a collection. Replay decodes one per line and immediately unwraps it (`restore.rs`, `count_records`), so the size is a stack temporary that dies on the next line, and the box would be a heap allocation per replayed entry to avoid it."
)]
#[non_exhaustive]
pub enum EntryRecord {
    /// An entry in today's shape.
    Current(StoredEntry),
    /// An entry in the vocabulary before ACP v2 items, read and never written.
    #[serde(skip_serializing)]
    PreAcp(pre_acp::old::TranscriptEntry),
    /// An entry from before entries carried a body union.
    Legacy(LegacyEntry),
}

impl EntryRecord {
    pub(crate) fn idempotency_key(&self) -> Option<String> {
        match self {
            Self::Current(entry) => entry.idempotency_key.clone(),
            Self::PreAcp(_) | Self::Legacy(_) => None,
        }
    }
}

/// Roles as they were spelled before reasoning became its own entry kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub(crate) enum LegacyRole {
    User,
    Agent,
    Thought,
}

/// A transcript entry as written before entries carried a body union.
///
/// **Deserialize-only in practice** — nothing constructs one. Replay lifts it
/// into a `message` (or a `thought`) body with a minted id and `turn: 0`,
/// honouring the same commitment `SessionHeader`'s defaults make: an older
/// transcript must still restore.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
pub struct LegacyEntry {
    #[serde(default)]
    pub(crate) id: u64,
    pub(crate) role: LegacyRole,
    pub(crate) text: String,
}

/// One line of a transcript file.
///
/// The tag is what makes the log replayable. `append_entry` deliberately
/// writes one line per streamed chunk while coalescing in memory, so without a
/// marker distinguishing a continuation from a fresh message, a replay turns
/// one agent message into dozens of one-token entries.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(
    tag = "kind",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
#[non_exhaustive]
pub enum Record {
    /// The file's first line.
    Header(SessionHeader),
    /// An entry, whole as it was first recorded.
    Entry(EntryRecord),
    /// A streamed chunk grown onto an entry already recorded.
    Append {
        /// Zero in a transcript written before appends named their target.
        /// Replay folds those onto the last entry, which is what the record
        /// meant when it was written.
        #[serde(default)]
        entry_id: u64,
        /// A pre-ACP chunk, which only ever grew a message or a thought.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        text: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        /// The chunk, as an ACP content block.
        content: Option<StoredChunk>,
        /// Zero in a transcript written before appends were stamped.
        ///
        /// The fold collapses a message's chunks, so the cadence it arrived at
        /// exists here or nowhere.
        #[serde(default)]
        at: u64,
    },
    /// An entry's body changing — a tool call progressing.
    ///
    /// An appended record rather than a rewritten line, for the reason
    /// [`Record::Rebound`] is one: the file is append-only. Replay applies
    /// these in order, so the restored entry is the entry the daemon held.
    Update {
        /// The entry whose body changed.
        entry_id: u64,
        /// A pre-ACP body, which replaced the entry's whole.
        #[serde(default, skip_serializing)]
        body: Option<pre_acp::old::EntryBody>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        /// The change, applied to the body as replay holds it.
        patch: Option<StoredPatch>,
        /// Zero in a transcript written before updates were stamped.
        #[serde(default)]
        at: u64,
    },
    /// The session is now backed by a *different* ACP session than the one the
    /// header names — written whenever a resume could not load the old one and
    /// started a fresh one instead.
    ///
    /// An appended record rather than a rewritten header because the file is
    /// append-only: the header is line 1 and has already been written. Without
    /// this, a fallback would leave the header pointing at the session the agent
    /// just refused, and the *next* restart would either fail the same way
    /// forever or — worse — succeed against a stale session, silently dropping
    /// every turn taken since the fallback.
    Rebound {
        /// The ACP session now backing this one.
        acp_session_id: String,
        /// Why the agent refused the load this rebind replaced.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        context_lost: Option<String>,
    },
    /// A conversation rewind: the session now runs on `acp_session_id`, and
    /// entry `from` and every entry recorded before this line after it are
    /// dropped. One record so a torn line leaves neither half.
    Rewound {
        /// The ACP session the rewound conversation runs on.
        acp_session_id: String,
        /// The first entry dropped.
        from: u64,
    },
    /// The session's label was changed by a `rename`.
    ///
    /// An appended record rather than a rewritten header, for the reason
    /// [`Record::Rebound`] is one: the file is append-only, and the header is
    /// line 1 and has already been written. Replay applies these in order, so
    /// the last one wins and the restored label is the label the daemon held.
    ///
    /// Carries the label alone. `label_n` stays what the header minted: it is
    /// the ordinal `next_label` counts from, and a rename that freed it would
    /// let a later `new_session` mint a second session with the label this one
    /// still shows.
    Renamed {
        /// The label the rename set.
        #[serde(rename = "title")]
        label: String,
    },
    /// A title the *agent* volunteered, adopted as the session's label.
    ///
    /// Cannot be flattened into [`Record::Renamed`]: a `rename` outranks any
    /// agent title arriving after it, and replay reconstructs that precedence
    /// from which record it is reading. Recorded as the same kind, a session
    /// renamed by hand would come back carrying its agent's later title.
    Titled {
        /// The title the agent volunteered.
        title: String,
    },
    /// A title the session generated for itself, between a rename and an agent's title.
    Generated {
        /// The title the session gave itself.
        title: String,
    },
    /// The session's declared configuration, whole, as it stood after a change.
    ///
    /// Whole rather than a delta because every source of a change — a bind, a
    /// set, the agent's own update — produces a whole set. Replay keeps the last
    /// one, so a restored session offers the options its clients were last
    /// shown until the next bind replaces them with what the agent declares
    /// then.
    Configured(StoredConfig),
    /// The session was archived; replay keeps the last of these and `Unarchived`.
    Archived {
        /// When it was archived, in Unix epoch milliseconds.
        archived_at: u64,
    },
    /// The session was brought back from the archive.
    Unarchived,
    /// The session's mark was set. Replay keeps the last, and a later
    /// `archived` unmarks it.
    Marked {
        /// The mark set.
        mark: StoredMark,
    },
    /// What a person is awaited for, or `None` once that is over. Replay keeps
    /// the last, and a later `archived` clears it.
    NeedsUser {
        /// What the agent says a person has to do.
        reason: Option<String>,
    },
    /// The earliest turn end no client has read, or `None` once one has.
    /// Replay keeps the last, and a later `archived` clears it.
    Unread {
        /// When that turn ended, in Unix epoch milliseconds.
        since: Option<u64>,
    },
    /// A person removed the lock on the session's worktree, so the tree is theirs.
    WorktreeReleased,
    /// The branch the session's worktree had checked out at a turn end, when it
    /// changed. Replay keeps the last.
    WorktreeBranch {
        /// The branch checked out.
        branch: String,
    },
    /// Why archiving left the session's worktree on disk, or `None` once nothing
    /// holds it. Replay keeps the last.
    WorktreeKept {
        /// Why the worktree stays.
        reason: Option<String>,
    },
    /// The managed worktree a fork was made in, which its source owns.
    WorktreeSource(crate::worktree::SourceWorktree),
    /// The session's live background tasks, whole, after a change. Replay keeps
    /// the last, and a later `archived` clears it.
    Background {
        /// The tasks still live.
        #[serde(deserialize_with = "readable_tasks")]
        tasks: Vec<crate::air_tasks::KeptTask>,
    },
    /// Whether the session archives when its turn ends. Replay keeps the last,
    /// and a later turn end or `archived` clears it.
    ArchiveArmed {
        /// Whether the archive is armed.
        armed: bool,
    },
    /// A line written by a newer daemon than the one reading it.
    ///
    /// Not held anywhere — it never enters `entries` and is never re-emitted.
    /// It survives only because the file is append-only, so this arm's whole
    /// job is to keep replay from treating the line as unparseable and
    /// skipping it, which is the one thing that would erase what a newer
    /// daemon recorded. The catch-all costs one arm. Must stay **last** — an
    /// untagged catch-all matches anything the arms above it did not.
    #[serde(untagged)]
    #[cfg_attr(test, schemars(skip))]
    Unrecognized(serde_json::Value),
}

fn readable_tasks<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<crate::air_tasks::KeptTask>, D::Error> {
    Ok(Vec::<Value>::deserialize(deserializer)?
        .into_iter()
        .filter_map(|task| serde_json::from_value(task).ok())
        .collect())
}

impl Record {
    /// An entry line as the daemon writes it.
    ///
    /// # Errors
    ///
    /// When the entry does not serialize.
    pub fn entry(entry: &TranscriptEntry) -> serde_json::Result<Self> {
        StoredEntry::of(entry).map(|stored| Self::Entry(EntryRecord::Current(stored)))
    }

    pub(crate) fn prompt(
        entry: &TranscriptEntry,
        key: Option<&IdempotencyKey>,
    ) -> serde_json::Result<Self> {
        StoredEntry::of(entry).map(|stored| {
            Self::Entry(EntryRecord::Current(StoredEntry {
                idempotency_key: key.map(ToString::to_string),
                ..stored
            }))
        })
    }

    /// An `append` line as the daemon writes it.
    #[must_use]
    pub fn append(entry_id: EntryId, chunk: &Value, at: u64) -> Self {
        Self::Append {
            entry_id,
            text: None,
            content: Some(StoredChunk::of(chunk)),
            at,
        }
    }

    /// An `update` line as the daemon writes it.
    #[must_use]
    pub fn update(entry_id: EntryId, patch: &BodyPatch, at: u64) -> Self {
        Self::Update {
            entry_id,
            body: None,
            patch: Some(StoredPatch::of(patch)),
            at,
        }
    }

    pub(crate) fn configured(config: &SessionConfig) -> serde_json::Result<Self> {
        config.to_stored().map(Self::Configured)
    }

    /// The `kind` tag of every variant but [`Record::Unrecognized`].
    ///
    /// serde exposes no list of an internally tagged enum's tags, so this is
    /// written by hand; `known_kinds_name_every_tagged_variant` is what keeps
    /// it from drifting when a variant is added.
    pub(crate) const KINDS: &[&str] = &[
        "header",
        "entry",
        "append",
        "update",
        "rebound",
        "rewound",
        "renamed",
        "titled",
        "configured",
        "archived",
        "unarchived",
        "marked",
        "needs_user",
        "unread",
        "worktree_released",
        "worktree_branch",
        "worktree_kept",
        "worktree_source",
        "background",
        "archive_armed",
        "generated",
    ];
}

/// Lifts an [`EntryRecord`] in whatever shape it was found in, minting a zero
/// id past `highest_id` first: a lifted body's ACP ids derive from its entry's.
#[must_use]
pub(crate) fn lift_entry(
    record: EntryRecord,
    highest_id: EntryId,
    cwd: Option<&Path>,
    version: u32,
) -> TranscriptEntry {
    let mint = |id: EntryId| if id == 0 { highest_id + 1 } else { id };
    let mut entry = match record {
        EntryRecord::Current(entry) => entry.read(version),
        EntryRecord::PreAcp(mut old) => {
            old.id = mint(old.id);
            pre_acp::lift_entry(old, cwd)
        }
        EntryRecord::Legacy(legacy) => {
            let mut old = pre_acp::lift_legacy(&legacy);
            old.id = mint(old.id);
            pre_acp::lift_entry(old, cwd)
        }
    };
    if let EntryBody::TurnEnd(end) = &mut entry.body
        && let Some(spelled) = acp_spelling_of_debug_stop_reason(&end.stop_reason)
    {
        end.stop_reason = spelled.to_string();
    }
    entry
}

/// Older transcripts recorded a turn end's stop reason in its Rust `Debug`
/// spelling; replay reads it back in ACP's.
fn acp_spelling_of_debug_stop_reason(recorded: &str) -> Option<&'static str> {
    match recorded {
        "EndTurn" => Some("end_turn"),
        "MaxTokens" => Some("max_tokens"),
        "MaxTurnRequests" => Some("max_turn_requests"),
        "Refusal" => Some("refusal"),
        "Cancelled" => Some("cancelled"),
        _ => None,
    }
}

/// What an `append` record grows its entry by.
#[must_use]
pub(crate) fn append_chunk(text: Option<&str>, content: Option<Value>) -> Option<Value> {
    content.or_else(|| text.map(pre_acp::text_chunk))
}

/// One replayed record: the event it becomes, and where it sat in the file.
#[derive(Debug, Clone, PartialEq)]
pub struct Replayed {
    /// The event a client is sent for the record.
    pub event: Event,
    pub(crate) seq: Seq,
}

/// How many non-empty lines a session's file holds — the sequence number a
/// restored session continues from.
///
/// Counts lines, not parsed records: one unparsable line must not renumber every seq a client
/// already holds.
#[must_use]
pub(crate) fn count_records(contents: &str) -> Seq {
    contents
        .lines()
        .filter(|line| !line.trim().is_empty())
        .count() as Seq
}

/// Reads a session's file back as the events its records produce, in order.
///
/// Records that are not transcript events — the header, a rebind, a rename, a
/// line from a newer daemon — consume their ordinal and produce nothing. That
/// keeps the numbering identical to the writer's while replaying only what a
/// session topic carries. A rename is deliberately among them: it is a
/// *session-list* event, sequenced there, and replaying it here would deliver it under
/// a number that belongs to another topic's coordinate system.
///
/// Legacy entries are lifted exactly as `restore` lifts them, so a replay of
/// an old session shows what opening it would have shown.
#[must_use]
#[allow(
    clippy::too_many_lines,
    reason = "One exhaustive match over every record kind, so a new kind is a compile error here; splitting it would scatter that list."
)]
pub fn replay_file(session_id: &str, contents: &str) -> Vec<Replayed> {
    let mut replayed = Vec::new();
    let mut seq: Seq = 0;
    // `restore`'s normalisation, from the start of the file: a zero id or append target resolves
    // against what came before, which a suffix cannot know.
    let mut highest_id: EntryId = 0;
    let mut last_id: EntryId = 0;
    let mut header: Option<SessionHeader> = None;
    // Restore folds a pre-ACP text chunk only into a message or a thought.
    let mut texts: HashSet<EntryId> = HashSet::new();
    let mut targets: HashMap<EntryId, ChunkTarget> = HashMap::new();
    let mut held: HashMap<EntryId, EntryBody> = HashMap::new();
    for line in contents.lines() {
        if line.trim().is_empty() {
            continue;
        }
        seq += 1;
        let Ok(record) = serde_json::from_str::<Record>(line) else {
            continue;
        };
        let cwd = header.as_ref().and_then(|header| header.cwd.as_deref());
        let version = header.as_ref().map_or(0, |header| header.version);
        let event = match record {
            Record::Header(found) => {
                header.get_or_insert(found);
                continue;
            }
            Record::Entry(entry) => {
                let entry = lift_entry(entry, highest_id, cwd, version);
                highest_id = highest_id.max(entry.id);
                last_id = entry.id;
                if entry.body.text().is_some() {
                    texts.insert(entry.id);
                }
                targets.extend(entry.body.chunk_target().map(|target| (entry.id, target)));
                held.insert(entry.id, entry.body.clone());
                Event::TranscriptEntry(TranscriptEntryNotification {
                    session_id: session_id.to_string(),
                    entry,
                })
            }
            Record::Append {
                entry_id,
                text,
                content,
                at,
            } => {
                let entry_id = if entry_id == 0 { last_id } else { entry_id };
                if content.is_none() && !texts.contains(&entry_id) {
                    continue;
                }
                let content = content.map(StoredChunk::read);
                let Some(content) = append_chunk(text.as_deref(), content) else {
                    continue;
                };
                let Some(target) = targets.get(&entry_id).cloned() else {
                    continue;
                };
                Event::TranscriptAppend(TranscriptAppendNotification {
                    session_id: session_id.to_string(),
                    entry_id,
                    target,
                    content,
                    at,
                })
            }
            Record::Update {
                entry_id,
                body,
                patch,
                at,
            } => {
                let patch = match (patch, body, held.get_mut(&entry_id)) {
                    (Some(patch), _, Some(target)) => match patch.apply(target, version) {
                        Ok(patch) => patch,
                        Err(_) => continue,
                    },
                    (Some(patch), _, None) => patch.read(version),
                    (None, Some(old), _) => {
                        let lifted = pre_acp::lift_body(&old, entry_id, cwd);
                        held.insert(entry_id, lifted.clone());
                        BodyPatch::whole(&lifted)
                    }
                    (None, None, _) => continue,
                };
                Event::TranscriptUpdate(TranscriptUpdateNotification {
                    session_id: session_id.to_string(),
                    entry_id,
                    body: patch,
                    at,
                })
            }
            Record::Rewound { .. } => Event::TranscriptReplaced(TranscriptReplacedNotification {
                session_id: session_id.to_string(),
            }),
            Record::Configured(config) => {
                let Ok(config) = SessionConfig::from_stored(&config) else {
                    continue;
                };
                Event::SessionConfigChanged(SessionConfigChangedNotification {
                    session_id: session_id.to_string(),
                    config_options: config.presented(),
                })
            }
            Record::Rebound { .. }
            | Record::Renamed { .. }
            | Record::Titled { .. }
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
            | Record::ArchiveArmed { .. }
            | Record::Generated { .. }
            | Record::Unrecognized(_) => continue,
        };
        replayed.push(Replayed { event, seq });
    }
    replayed
}

pub(crate) use uniji_server::time::now_ms;

/// The turn the next entry recorded into `entries` belongs to.
///
/// Derived from the entries, under the lock that mints ids, so it survives a restart and
/// cannot disagree with the turn boundaries they carry.
#[must_use]
pub(crate) fn next_turn(entries: &[TranscriptEntry]) -> TurnIndex {
    match entries.last() {
        None => 0,
        Some(entry) if matches!(entry.body, EntryBody::TurnEnd(_)) => entry.turn + 1,
        Some(entry) => entry.turn,
    }
}

/// Records an entry in the session's on-disk transcript, the in-memory
/// snapshot new `open_session` calls read from, the broadcast to connected
/// clients, and the session list's own
/// [`last_activity_at`](crate::state::SessionEntry::last_activity_at) —
/// the four places a transcript entry needs to land — and returns the id it
/// minted, which [`append_entry`] and [`update_entry`] take to reach it
/// again.
///
/// Builds the body from the id rather than taking a [`TranscriptEntry`] so neither the id nor
/// the turn can be supplied from outside: both are read off the vector this
/// call is pushing to, under the lock it already holds.
///
/// The transcript lock is held across the memory write, the persist and the
/// publish — not just the memory write. Releasing it in between would let two
/// concurrent recordings on one session interleave — A pushes, B pushes, B
/// persists, A persists — leaving the file in the opposite order to memory.
/// Since a restart replays the file, that is the restore design's own claim
/// broken: what the daemon holds is no longer what the disk gives back.
///
/// Holding it across `persist_record` specifically is deadlock-free,
/// because that function touches no transcript mutex. The cost is that a
/// session's file I/O serialises behind its own transcript lock — see
/// [`append_entry`] for why that back-pressure is the right trade.
///
/// **Global lock order: the session list ([`SharedState::sessions`]) before
/// any one session's transcript, never the reverse.** `open_session` takes
/// both, in that order, inside one critical section, so this function must
/// never hold them the other way round. The transcript guard (`held`, below)
/// is dropped *before* `state.sessions` is locked to stamp
/// `last_activity_at` — the two are never held at once. **Callers must not
/// hold `state.sessions` when calling this function**, including as an
/// unbound temporary whose drop is deferred to the end of the call
/// statement — that shape self-deadlocks, awaiting the very lock the caller
/// already holds. This is not hypothetical: it is what broke
/// `a_torn_final_line_cannot_swallow_the_next_record` in `restore.rs` the
/// first time this function grew a `state.sessions` lock. See `prompt` in
/// `ipc.rs` for the pattern every other caller follows — read what is
/// needed out of the session list, clone it, and drop the lock before
/// reaching in here.
pub async fn record_entry(
    state: &SharedState,
    session_id: &str,
    transcript: &Arc<Transcript>,
    body: impl FnOnce(EntryId) -> EntryBody,
) -> EntryId {
    record_prompt(state, session_id, transcript, None, body).await
}

/// [`record_entry`] for a prompt's message, keeping the key it was sent with.
pub(crate) async fn record_prompt(
    state: &SharedState,
    session_id: &str,
    transcript: &Arc<Transcript>,
    key: Option<&IdempotencyKey>,
    body: impl FnOnce(EntryId) -> EntryBody,
) -> EntryId {
    let mut held = transcript.lock().await;
    // Ids only ascend, so the last entry holds the highest, after a restore as during a run.
    let id = held.last().map_or(0, |last| last.id) + 1;
    let entry = TranscriptEntry {
        id,
        turn: next_turn(&held),
        // Stamped here, under the lock, so it cannot run out of order against the ids beside it.
        recorded_at: now_ms(),
        updated_at: 0,
        body: body(id),
    };
    let recorded_at = entry.recorded_at;
    held.push_keyed(entry.clone(), key.map(ToString::to_string));
    persist_and_publish(
        state,
        session_id,
        Record::prompt(&entry, key),
        Event::TranscriptEntry(TranscriptEntryNotification {
            session_id: session_id.to_string(),
            entry,
        }),
    )
    .await;
    // Dropped before the session-list lock: `open_session` takes the session list first and the
    // transcript second, so holding both here in reverse would deadlock.
    drop(held);
    if let Some(entry) = state.sessions.lock().await.get_mut(session_id) {
        entry.last_activity_at = Some(recorded_at);
    }
    id
}

/// Persists entries copied from another session, before any client can see
/// the session they seed.
pub(crate) async fn persist_entries(
    state: &SharedState,
    session_id: &str,
    entries: &[TranscriptEntry],
) {
    for entry in entries {
        let _ = write_record(state, session_id, Record::entry(entry), None).await;
    }
}

/// Persists a rename.
///
/// The in-memory half is the caller's: the label lives on the session entry, not
/// in the transcript vector, so there is no transcript lock to take here. The
/// caller holds the session-list lock across this call — see the `rename` verb for
/// why that ordering is the point rather than an accident.
pub(crate) async fn record_rename(state: &SharedState, session_id: &str, label: &str) {
    let _ = persist_record(
        state,
        session_id,
        Record::Renamed {
            label: label.to_string(),
        },
    )
    .await;
}

/// Persists a configuration no client hears of: one written before the session
/// is visible, or a bind step short of its last. Lock as [`record_config`].
pub(crate) async fn persist_config(state: &SharedState, session_id: &str, config: &SessionConfig) {
    let _ = write_record(state, session_id, Record::configured(config), None).await;
}

/// Persists a session's configuration after a change, and announces it at the
/// record's sequence number.
///
/// The caller holds the session-list lock across this call, so two changes cannot reach memory
/// and the file in different orders.
pub(crate) async fn record_config(
    state: &SharedState,
    session_id: &str,
    config: &SessionConfig,
) -> Option<Seq> {
    persist_and_publish(
        state,
        session_id,
        Record::configured(config),
        Event::SessionConfigChanged(SessionConfigChangedNotification {
            session_id: session_id.to_string(),
            config_options: config.presented(),
        }),
    )
    .await
}

/// Persists a close or a resume. The caller holds the session-list lock, for
/// [`record_rename`]'s reason.
pub(crate) async fn record_closed(state: &SharedState, session_id: &str, archived_at: Option<u64>) {
    let record = match archived_at {
        Some(archived_at) => Record::Archived { archived_at },
        None => Record::Unarchived,
    };
    let _ = persist_record(state, session_id, record).await;
}

/// Persists a mark change. The caller holds the session-list lock, for
/// [`record_rename`]'s reason.
pub(crate) async fn record_mark(state: &SharedState, session_id: &str, mark: &SessionMark) {
    let record = StoredMark::of(mark).map(|mark| Record::Marked { mark });
    let _ = write_record(state, session_id, record, None).await;
}

/// Persists what a person is awaited for. The caller holds the session-list
/// lock, for [`record_rename`]'s reason.
pub(crate) async fn record_needs_user(
    state: &SharedState,
    session_id: &str,
    reason: Option<String>,
) {
    let _ = persist_record(state, session_id, Record::NeedsUser { reason }).await;
}

/// Persists whether the session archives when its turn ends. The caller holds
/// the session-list lock, for [`record_rename`]'s reason.
pub(crate) async fn record_archive_armed(state: &SharedState, session_id: &str, armed: bool) {
    let _ = persist_record(state, session_id, Record::ArchiveArmed { armed }).await;
}

/// Persists the earliest unread turn end. The caller holds the session-list
/// lock, for [`record_rename`]'s reason.
pub(crate) async fn record_unread(state: &SharedState, session_id: &str, since: Option<u64>) {
    let _ = persist_record(state, session_id, Record::Unread { since }).await;
}

/// Persists a person's takeover of the session's worktree. The caller holds the
/// session-list lock, for [`record_rename`]'s reason.
pub(crate) async fn record_worktree_released(state: &SharedState, session_id: &str) {
    let _ = persist_record(state, session_id, Record::WorktreeReleased).await;
}

/// Persists the branch the session's worktree has checked out. The caller holds the
/// session-list lock, for [`record_rename`]'s reason.
pub(crate) async fn record_worktree_branch(state: &SharedState, session_id: &str, branch: String) {
    let _ = persist_record(state, session_id, Record::WorktreeBranch { branch }).await;
}

/// Persists why the session's worktree was kept, or that nothing holds it now.
pub(crate) async fn record_worktree_kept(
    state: &SharedState,
    session_id: &str,
    reason: Option<String>,
) {
    let _ = persist_record(state, session_id, Record::WorktreeKept { reason }).await;
}

/// Persists the worktree a fork was made in. The caller holds the session-list
/// lock, for [`record_rename`]'s reason.
pub(crate) async fn record_worktree_source(
    state: &SharedState,
    session_id: &str,
    source: crate::worktree::SourceWorktree,
) {
    let _ = persist_record(state, session_id, Record::WorktreeSource(source)).await;
}

/// Persists the session's live background tasks. The caller holds the
/// session-list lock, for [`record_rename`]'s reason.
pub(crate) async fn record_background(
    state: &SharedState,
    session_id: &str,
    tasks: Vec<crate::air_tasks::KeptTask>,
) {
    let _ = persist_record(state, session_id, Record::Background { tasks }).await;
}

/// Unlinks a deleted session's file, after which no record for it is written.
/// Already gone is not an error.
pub(crate) async fn remove_session_file(state: &SharedState, session_id: &str) {
    let path = state.sessions_dir.join(transcript_file_name(session_id));
    let log = state.sequences.session(session_id).await;
    log.read_at(|_| async {
        state.mark_deleted(session_id);
        if let Err(err) = tokio::fs::remove_file(&path).await
            && err.kind() != std::io::ErrorKind::NotFound
        {
            tracing::warn!(path = %path.display(), %err, "could not remove a deleted session's file");
        }
    })
    .await;
}

pub(crate) async fn record_generated(state: &SharedState, session_id: &str, title: &str) {
    let _ = persist_record(
        state,
        session_id,
        Record::Generated {
            title: title.to_string(),
        },
    )
    .await;
}

pub(crate) async fn record_title(state: &SharedState, session_id: &str, title: &str) {
    let _ = persist_record(
        state,
        session_id,
        Record::Titled {
            title: title.to_string(),
        },
    )
    .await;
}

/// Moves the entry `entry_id` names to `next` — for a tool call progressing,
/// where the *shape* of the entry changes rather than its text growing.
///
/// Sends the members that changed, and nothing at all when none did or the
/// entry is not held. Holds
/// the transcript lock across the persist for the reason [`record_entry`]
/// does.
pub async fn update_entry(
    state: &SharedState,
    session_id: &str,
    transcript: &Arc<Transcript>,
    entry_id: EntryId,
    next: EntryBody,
) {
    amend_entry(state, session_id, transcript, entry_id, |_| Some(next)).await;
}

/// [`update_entry`] for a change that depends on the body held, built under
/// the lock from the body held then, so a patch landing since the caller last
/// read the entry is kept. `None` leaves the entry as it is.
pub async fn amend_entry(
    state: &SharedState,
    session_id: &str,
    transcript: &Arc<Transcript>,
    entry_id: EntryId,
    amend: impl FnOnce(&EntryBody) -> Option<EntryBody>,
) {
    let mut held = transcript.lock().await;
    // Read once for memory, disk and wire, so the file write's latency cannot land inside it.
    let at = now_ms();
    let Some(target) = held.iter_mut().rev().find(|entry| entry.id == entry_id) else {
        tracing::warn!(
            %session_id,
            entry_id,
            "dropping an update naming an entry that is not in the transcript"
        );
        return;
    };
    let Some(next) = amend(&target.body) else {
        return;
    };
    let Some(patch) = BodyPatch::between(&target.body, &next) else {
        return;
    };
    let stored = StoredPatch::of_update(&patch, &next);
    target.body = next;
    target.updated_at = at;
    persist_and_publish(
        state,
        session_id,
        Ok(Record::Update {
            entry_id,
            body: None,
            patch: Some(stored),
            at,
        }),
        Event::TranscriptUpdate(TranscriptUpdateNotification {
            session_id: session_id.to_string(),
            entry_id,
            body: patch,
            at,
        }),
    )
    .await;
}

/// Appends `chunk` to the transcript entry `entry_id` names — for streaming
/// continuation chunks of a message already started by [`record_entry`], which
/// returns the id to use here. The on-disk log still gets one line per chunk (a
/// simple append-only audit trail), marked as a continuation carrying its
/// target so a replay can fold it back onto the entry it belongs to; only the
/// in-memory snapshot and the live broadcast coalesce eagerly.
///
/// Naming the entry rather than meaning "the last one" is what keeps this
/// correct once a transcript can carry something between an entry and its
/// continuation. A chunk that does not land — no such entry, or a kind that
/// does not grow — is neither written nor sent.
///
/// Holds the transcript lock across the persist for the reason
/// [`record_entry`] does, and this is the path where it bit: the chunks of one
/// streamed message would coalesce in memory in one order and replay from disk
/// in another.
///
/// A per-session writer task was the alternative — it would shorten the
/// critical section from a file write to a channel send. It is not obviously
/// better: the enqueue would still have to happen under this lock to keep the
/// two orders equal, so the structure is unchanged and only the held duration
/// shrinks, at the cost of a task and a queue per session whose depth is a new
/// way to lose a transcript on shutdown. The lock stays until that duration is
/// measured to matter.
pub async fn append_entry(
    state: &SharedState,
    session_id: &str,
    transcript: &Arc<Transcript>,
    entry_id: EntryId,
    chunk: Value,
) {
    let mut held = transcript.lock().await;
    // Searched from the back: the entry being streamed is almost always the
    // most recent one, and this runs once per chunk.
    let at = now_ms();
    // The stamp moves only where the chunk landed: a dropped continuation reports no growth.
    let grew = match held.iter_mut().rev().find(|entry| entry.id == entry_id) {
        Some(target) => match target.body.grow(&chunk) {
            Ok(chunk_target) => {
                target.updated_at = at;
                Ok(chunk_target)
            }
            Err(refused) => Err(refused.to_string()),
        },
        None => Err("no such entry".to_string()),
    };
    let chunk_target = match grew {
        Ok(chunk_target) => chunk_target,
        Err(reason) => {
            tracing::warn!(%session_id, entry_id, %reason, "dropping a continuation");
            return;
        }
    };
    persist_and_publish(
        state,
        session_id,
        Ok(Record::append(entry_id, &chunk, at)),
        Event::TranscriptAppend(TranscriptAppendNotification {
            session_id: session_id.to_string(),
            entry_id,
            target: chunk_target,
            content: chunk,
            at,
        }),
    )
    .await;
}

/// A session id is adapter-namespaced and ultimately adapter-supplied, so it
/// is not automatically a safe filename.
///
/// The encoding is percent-escaping rather than replacement, and therefore
/// **injective**: two distinct sessions can never be routed to the same
/// transcript file. Folding every unsafe character to `_` would have merged
/// `a:x/y` and `a:x_y` into one file and interleaved two agents' transcripts.
pub fn transcript_file_name(session_id: &str) -> String {
    use std::fmt::Write as _;

    let mut safe = String::with_capacity(session_id.len() + ".jsonl".len());
    for c in session_id.chars() {
        match c {
            // `%` must escape too, or the encoding stops being injective.
            '%' | '/' | '\\' | ':' => {
                let _ = write!(safe, "%{:02X}", u32::from(c));
            }
            _ => safe.push(c),
        }
    }
    safe.push_str(".jsonl");
    safe
}

/// Writes the session's header line. Called once, at session creation, before
/// any entry can be recorded — a file whose first line is not a header is not
/// restorable, so the write has to precede the id reaching any client.
/// `false` when the line did not land.
pub(crate) async fn persist_header(state: &SharedState, header: &SessionHeader) -> bool {
    persist_record(
        state,
        &header.session_id.clone(),
        Record::Header(header.clone()),
    )
    .await
    .is_some()
}

/// Records a conversation rewind, see [`Record::Rewound`], and publishes
/// `_sh.uniji/session/transcript_replaced` at its sequence number.
pub(crate) async fn persist_rewound(
    state: &SharedState,
    session_id: &str,
    acp_session_id: &str,
    from: EntryId,
) {
    persist_and_publish(
        state,
        session_id,
        Ok(Record::Rewound {
            acp_session_id: acp_session_id.to_string(),
            from,
        }),
        Event::TranscriptReplaced(TranscriptReplacedNotification {
            session_id: session_id.to_string(),
        }),
    )
    .await;
}

/// Records that `session_id` is now backed by `acp_session_id`.
///
/// Called on the fallback path, so the next restart resumes what the session is
/// actually running on rather than what it started on.
pub(crate) async fn persist_rebound(
    state: &SharedState,
    session_id: &str,
    acp_session_id: &str,
    context_lost: Option<&str>,
) {
    persist_record(
        state,
        session_id,
        Record::Rebound {
            acp_session_id: acp_session_id.to_string(),
            context_lost: context_lost.map(ToString::to_string),
        },
    )
    .await;
}

/// Appends one record to the session's file, announcing nothing, and returns
/// the sequence number it was written under — its ordinal in that file.
///
/// The number is taken inside the append, under the log's own lock (see [`crate::sequence`]),
/// so the seq and the line's position cannot disagree.
///
/// `None` when nothing was written — an unserializable record, or a file that
/// would not open.
async fn persist_record(state: &SharedState, session_id: &str, record: Record) -> Option<Seq> {
    write_record(state, session_id, Ok(record), None).await
}

/// [`persist_record`], broadcasting `event` at the record's sequence number
/// before the log's lock is released, so a topic's events go out in `seq`
/// order. Unsequenced when nothing was written.
async fn persist_and_publish(
    state: &SharedState,
    session_id: &str,
    record: serde_json::Result<Record>,
    event: Event,
) -> Option<Seq> {
    write_record(state, session_id, record, Some(event)).await
}

async fn write_record(
    state: &SharedState,
    session_id: &str,
    record: serde_json::Result<Record>,
    publish: Option<Event>,
) -> Option<Seq> {
    // Test-only, and a no-op unless a test has armed it for this id — see
    // `crate::stall::Stalls::transcript`.
    #[cfg(test)]
    state.stalls.transcript.wait(session_id).await;

    let path = state.sessions_dir.join(transcript_file_name(session_id));
    let Ok(mut line) = record.and_then(|record| serde_json::to_string(&record)) else {
        if let Some(event) = publish {
            state.publish(event);
        }
        return None;
    };
    line.push('\n');

    state
        .sequences
        .session(session_id)
        .await
        .append(|seq| async move {
            let written = append_line(state, session_id, &path, &line).await;
            match publish {
                Some(event) if written => state.publish_at(event, seq),
                Some(event) => state.publish(event),
                None => {}
            }
            written
        })
        .await
}

async fn append_line(state: &SharedState, session_id: &str, path: &Path, line: &str) -> bool {
    // Read under the log's lock, which `remove_session_file` unlinks under.
    if state.is_deleted(session_id) {
        return false;
    }
    let Ok(mut file) = tokio::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .await
    else {
        return false;
    };
    // tokio's `File` writes on a blocking thread: unflushed, `restore()` may not see the bytes.
    // https://docs.rs/tokio/latest/tokio/fs/struct.File.html#method.flush
    file.write_all(line.as_bytes()).await.is_ok() && file.flush().await.is_ok()
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::Arc;
    use std::time::Duration;

    use serde_json::json;
    use tempfile::tempdir;
    use tokio::time::{Instant, sleep};
    use uniji_protocol::entry::{BodyPatch, EntryBody, TranscriptEntry, TurnEndBody, v2};

    use crate::pre_acp::text_chunk;
    use crate::testing::{agent_text, user_text};

    use super::{
        EntryRecord, LegacyEntry, LegacyRole, Record, SessionHeader, Transcript, append_entry,
        count_records, persist_header, persist_rebound, record_closed, record_config, record_entry,
        replay_file, transcript_file_name, update_entry,
    };

    #[tokio::test]
    async fn a_record_never_recreates_a_deleted_sessions_file() {
        let dir = tempdir().expect("temp dir");
        let (state, _events) = harness_at(
            dir.path().to_path_buf(),
            vec![("stub".to_string(), failing_runner())],
        );
        let session_id = "stub:deleted";
        persist_header(&state, &header(session_id)).await;
        super::remove_session_file(&state, session_id).await;

        record_closed(&state, session_id, Some(1)).await;
        persist_rebound(&state, session_id, "acp-2", None).await;

        assert!(
            !dir.path().join(transcript_file_name(session_id)).exists(),
            "a late write after a delete left a headerless file behind"
        );
    }
    use crate::restore::restore;
    use crate::testing::{failing_runner, harness_at};

    /// How long the second writer is given to overtake the stalled one.
    ///
    /// A deadline, not a delay: only the passing path, where the writer cannot land, spends it.
    const OVERTAKE_BUDGET: Duration = Duration::from_secs(2);

    fn header(session_id: &str) -> SessionHeader {
        SessionHeader {
            version: crate::stored::FORMAT_VERSION,
            session_id: session_id.to_string(),
            label: "Session 1".to_string(),
            label_n: 1,
            adapter: "stub".to_string(),
            generation: 1,
            created_at: 0,
            acp_session_id: Some("acp-1".to_string()),
            cwd: None,
            worktree: None,
            repo: None,
            notify: true,
            scripted: false,
            unattended: false,
            parent: None,
        }
    }

    /// Whether `marker` reaches the transcript file within [`OVERTAKE_BUDGET`].
    async fn lands_on_disk(path: &Path, marker: &str) -> bool {
        let deadline = Instant::now() + OVERTAKE_BUDGET;
        loop {
            if tokio::fs::read_to_string(path)
                .await
                .is_ok_and(|contents| contents.contains(marker))
            {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            sleep(Duration::from_millis(5)).await;
        }
    }

    /// What memory holds is what the disk gives back only if one recording's push and persist
    /// cannot interleave with another's. The first writer is held inside its persist, not raced.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_stalled_recording_cannot_be_overtaken_on_disk() {
        let dir = tempdir().expect("a temp sessions dir");
        let (state, _events) = harness_at(
            dir.path().to_path_buf(),
            vec![("stub".to_string(), failing_runner())],
        );
        let session_id = "stub:recordings";
        let path = dir.path().join(transcript_file_name(session_id));
        persist_header(&state, &header(session_id)).await;

        let transcript = Arc::new(Transcript::held(Vec::new()));
        // Armed after the header, whose own persist would otherwise consume it.
        let stall = state.stalls.transcript.arm(session_id);

        let first = tokio::spawn({
            let state = state.clone();
            let transcript = transcript.clone();
            async move { record_entry(&state, session_id, &transcript, agent_text("first")).await }
        });
        // `first` now holds — or, with the bug, has already released — the lock,
        // sitting between its memory write and its file write.
        stall.reached().await;

        let second = tokio::spawn({
            let state = state.clone();
            let transcript = transcript.clone();
            async move { record_entry(&state, session_id, &transcript, agent_text("second")).await }
        });
        let overtook = lands_on_disk(&path, "second").await;

        stall.release();
        first.await.expect("the stalled writer");
        second.await.expect("the second writer");
        record_entry(&state, session_id, &transcript, |_| {
            EntryBody::TurnEnd(TurnEndBody {
                stop_reason: "end_turn".to_string(),
            })
        })
        .await;

        let in_memory = transcript.lock().await.clone();
        let restored = restore(dir.path()).await;
        let session = restored
            .sessions
            .get(session_id)
            .expect("the session restores");
        let replayed = session.transcript.lock().await.clone();

        assert!(
            !overtook,
            "the second recording persisted while the first was still mid-persist"
        );
        assert_eq!(
            replayed, in_memory,
            "a restart must reproduce the transcript the daemon had in memory"
        );
    }

    /// `append_entry` has the same two-step shape as `record_entry`, and the
    /// streaming path is where it actually bit: the chunks of one message
    /// coalesce in memory in lock order and replay from disk in write order.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_stalled_append_cannot_be_overtaken_on_disk() {
        let dir = tempdir().expect("a temp sessions dir");
        let (state, _events) = harness_at(
            dir.path().to_path_buf(),
            vec![("stub".to_string(), failing_runner())],
        );
        let session_id = "stub:appends";
        let path = dir.path().join(transcript_file_name(session_id));
        persist_header(&state, &header(session_id)).await;

        let transcript = Arc::new(Transcript::held(Vec::new()));
        // The message the chunks below stream into.
        let streamed_into = record_entry(&state, session_id, &transcript, agent_text("")).await;
        let stall = state.stalls.transcript.arm(session_id);

        let first = tokio::spawn({
            let state = state.clone();
            let transcript = transcript.clone();
            async move {
                append_entry(
                    &state,
                    session_id,
                    &transcript,
                    streamed_into,
                    text_chunk("first-"),
                )
                .await;
            }
        });
        stall.reached().await;

        let second = tokio::spawn({
            let state = state.clone();
            let transcript = transcript.clone();
            async move {
                append_entry(
                    &state,
                    session_id,
                    &transcript,
                    streamed_into,
                    text_chunk("second"),
                )
                .await;
            }
        });
        let overtook = lands_on_disk(&path, "second").await;

        stall.release();
        first.await.expect("the stalled writer");
        second.await.expect("the second writer");
        record_entry(&state, session_id, &transcript, |_| {
            EntryBody::TurnEnd(TurnEndBody {
                stop_reason: "end_turn".to_string(),
            })
        })
        .await;

        let in_memory = transcript.lock().await.clone();
        let restored = restore(dir.path()).await;
        let session = restored
            .sessions
            .get(session_id)
            .expect("the session restores");
        let replayed = session.transcript.lock().await.clone();

        assert!(
            !overtook,
            "the second chunk persisted while the first was still mid-persist"
        );
        assert_eq!(
            replayed, in_memory,
            "the replayed message must read as memory coalesced it"
        );
    }

    #[test]
    fn a_namespaced_session_id_stays_one_file_in_the_sessions_dir() {
        assert_eq!(
            transcript_file_name("claude:sess-1"),
            "claude%3Asess-1.jsonl",
            "the adapter separator must not turn into a path component"
        );
    }

    #[test]
    fn path_separators_from_an_adapter_supplied_id_are_escaped() {
        let name = transcript_file_name("claude:../../etc/passwd");
        assert_eq!(name, "claude%3A..%2F..%2Fetc%2Fpasswd.jsonl");
        assert!(!name.contains('/'), "must stay a single path component");
    }

    /// The encoding has to be injective: a lossy fold would have merged these
    /// two sessions' transcripts into one file.
    #[test]
    fn distinct_session_ids_never_share_a_transcript_file() {
        let ids = ["a:x/y", "a:x_y", "a:x%2Fy", "a:x\\y", "a:x:y", "a%3Ax:y"];
        let mut names: Vec<String> = ids.iter().map(|id| transcript_file_name(id)).collect();
        names.sort();
        let before = names.len();
        names.dedup();
        assert_eq!(before, names.len(), "two ids collapsed onto one file");
    }

    /// The turn index is *derived* from the transcript, under the same lock
    /// that mints ids — so the boundary and the index read the same predicate
    /// and cannot disagree, and the counter survives a restore for free.
    #[test]
    fn a_turn_end_closes_its_own_turn_and_opens_the_next() {
        use super::next_turn;

        assert_eq!(next_turn(&[]), 0, "an empty transcript is turn zero");

        let mid = vec![TranscriptEntry {
            id: 1,
            turn: 0,
            recorded_at: 0,
            updated_at: 0,
            body: user_text("hi")(1),
        }];
        assert_eq!(next_turn(&mid), 0, "an open turn keeps its index");

        let mut ended = mid.clone();
        ended.push(TranscriptEntry {
            id: 2,
            turn: 0,
            recorded_at: 0,
            updated_at: 0,
            body: EntryBody::TurnEnd(TurnEndBody {
                stop_reason: "end_turn".to_string(),
            }),
        });
        assert_eq!(next_turn(&ended), 1, "the next entry opens a new turn");
    }

    /// The two real transcripts in the wild carry `{"kind":"entry","role":…}`
    /// lines with no id and no body. Letting them fall through to the
    /// skip-unparseable path is the worst outcome available: the header still
    /// parses, so the session stays in the session list as an empty shell.
    #[test]
    fn a_pre_union_entry_line_still_decodes() {
        use super::{EntryRecord, LegacyRole, Record};

        let record: Record =
            serde_json::from_str(r#"{"kind":"entry","role":"agent","text":"Hi! 👋 "}"#)
                .expect("a legacy entry parses");

        let Record::Entry(EntryRecord::Legacy(legacy)) = record else {
            panic!("decodes down the legacy arm");
        };
        assert_eq!(legacy.role, LegacyRole::Agent);
        assert_eq!(legacy.text, "Hi! 👋 ");
        assert_eq!(legacy.id, 0, "written before ids existed");
    }

    #[test]
    fn a_current_entry_line_decodes_down_the_current_arm() {
        let record: Record = serde_json::from_str(
            r#"{"kind":"entry","id":3,"turn":1,"body":{"sessionUpdate":"agent_thought","messageId":"t","content":[{"type":"text","text":"hmm"}]}}"#,
        )
        .expect("a current entry parses");

        let Record::Entry(EntryRecord::Current(entry)) = record else {
            panic!("decodes down the current arm");
        };
        assert_eq!((entry.id, entry.turn), (3, 1));
        let entry = entry.read(crate::stored::FORMAT_VERSION);
        assert_eq!(entry.body.text().as_deref(), Some("hmm"));
    }

    #[test]
    fn a_pre_acp_entry_line_decodes_down_its_own_arm() {
        let record: Record = serde_json::from_str(
            r#"{"kind":"entry","id":3,"turn":1,"recorded_at":5,"body":{"kind":"thought","text":"hmm"}}"#,
        )
        .expect("a pre-ACP entry parses");

        let Record::Entry(EntryRecord::PreAcp(entry)) = record else {
            panic!("decodes down the pre-ACP arm");
        };
        assert_eq!((entry.id, entry.turn, entry.recorded_at), (3, 1, 5));
        assert_eq!(
            entry.body,
            crate::pre_acp::old::EntryBody::Thought {
                text: "hmm".to_string()
            }
        );
    }

    #[test]
    fn a_pre_acp_elicitation_that_does_not_read_is_skipped_as_corrupt() {
        let record: Record = serde_json::from_str(
            r#"{"kind":"update","entryId":4,"body":{"kind":"elicitation","elicitationId":"e","message":"m","response":{"action":3}}}"#,
        )
        .expect("parses");
        assert!(matches!(record, Record::Unrecognized(_)), "{record:?}");
    }

    #[test]
    fn a_pre_acp_unknown_body_is_not_read_as_a_current_one() {
        let record: Record =
            serde_json::from_str(r#"{"kind":"entry","id":4,"body":{"kind":"hologram"}}"#)
                .expect("parses");
        assert!(matches!(record, Record::Entry(EntryRecord::PreAcp(_))));
    }

    /// A line written by a *newer* daemon must be preserved rather than
    /// dropped, so replaying an old build over a new file does not silently
    /// erase what it could not read.
    #[test]
    fn a_record_kind_this_build_does_not_know_round_trips() {
        use super::Record;

        let line = r#"{"kind":"usage","input_tokens":12,"output_tokens":40}"#;
        let record: Record = serde_json::from_str(line).expect("an unknown kind is kept");

        let Record::Unrecognized(value) = &record else {
            panic!("lands in the catch-all");
        };
        assert_eq!(value["kind"], serde_json::json!("usage"));
        assert_eq!(
            serde_json::to_value(&record).expect("re-serialises"),
            serde_json::from_str::<serde_json::Value>(line).expect("as written"),
            "what came in comes back out"
        );
    }

    #[test]
    fn a_background_task_this_build_cannot_read_leaves_the_others() {
        let record: Record = serde_json::from_str(
            r#"{"kind":"background","tasks":[{"id":"a","state":"running"},{"id":"b","state":"queued"}]}"#,
        )
        .expect("decodes");
        let Record::Background { tasks } = record else {
            panic!("a background record");
        };
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].id, "a");
    }

    /// A record type is only proven correct once a value whose fields are all
    /// non-default survives a full `to_string` / `from_str` round trip — a
    /// round trip over defaults would pass even if a field were dropped.
    #[test]
    fn a_current_entry_with_a_non_zero_turn_and_a_tool_call_body_round_trips() {
        let record = Record::entry(&TranscriptEntry {
            id: 7,
            turn: 3,
            recorded_at: 11,
            updated_at: 12,
            body: EntryBody::ToolCallUpdate(
                v2::ToolCallUpdate::new("call_42")
                    .title("Edit src/lib.rs")
                    .kind(v2::ToolKind::Edit)
                    .status(v2::ToolCallStatus::InProgress)
                    .content(vec![v2::ToolCallContent::from("running")])
                    .locations(vec![v2::ToolCallLocation::new("/repo/src/lib.rs")]),
            ),
        })
        .expect("stores");

        let line = serde_json::to_string(&record).expect("serialises");
        let round_tripped: Record = serde_json::from_str(&line).expect("deserialises");
        assert_eq!(round_tripped, record, "every field must survive the trip");
    }

    /// Replay warns on a line whose `kind` is in [`Record::KINDS`] but fails to
    /// decode, and only debug-logs any other kind — so a variant missing from
    /// the list has its corrupt lines logged as a newer daemon's records.
    fn source_worktree() -> crate::worktree::SourceWorktree {
        crate::worktree::SourceWorktree {
            owner: "claude:1:acp-1".to_string(),
            worktree: crate::worktree::ManagedWorktree {
                path: "/tmp/worktrees/x".into(),
                branch: "uniji/x".to_string(),
                main_checkout: "/tmp/project".into(),
                released: false,
                last_seen_branch: None,
                kept: None,
            },
            last_seen_branch: Some("feat/x".to_string()),
        }
    }

    #[test]
    fn known_kinds_name_every_tagged_variant() {
        use crate::config::SessionConfig;

        // A new variant fails to compile here; give it a sample below.
        fn slot(record: &Record) -> usize {
            match record {
                Record::Header(_) => 0,
                Record::Entry(_) => 1,
                Record::Append { .. } => 2,
                Record::Update { .. } => 3,
                Record::Rebound { .. } => 4,
                Record::Rewound { .. } => 5,
                Record::Renamed { .. } => 6,
                Record::Titled { .. } => 7,
                Record::Configured(_) => 8,
                Record::Archived { .. } => 9,
                Record::Unarchived => 10,
                Record::Marked { .. } => 11,
                Record::NeedsUser { .. } => 12,
                Record::Unread { .. } => 13,
                Record::WorktreeReleased => 14,
                Record::WorktreeBranch { .. } => 15,
                Record::WorktreeKept { .. } => 16,
                Record::WorktreeSource(_) => 17,
                Record::Background { .. } => 18,
                Record::ArchiveArmed { .. } => 19,
                Record::Generated { .. } => 20,
                Record::Unrecognized(_) => unreachable!("not a tagged variant"),
            }
        }

        let samples = [
            Record::Header(header("claude:1:acp-1")),
            Record::Entry(EntryRecord::Legacy(LegacyEntry {
                id: 1,
                role: LegacyRole::User,
                text: "ask".to_string(),
            })),
            Record::append(1, &text_chunk("more"), 0),
            Record::update(1, &BodyPatch::whole(&agent_text("answer")(1)), 0),
            Record::Rebound {
                acp_session_id: "acp-2".to_string(),
                context_lost: Some("refused".to_string()),
            },
            Record::Rewound {
                acp_session_id: "acp-3".to_string(),
                from: 1,
            },
            Record::Renamed {
                label: "auth work".to_string(),
            },
            Record::Titled {
                title: "Capital of Portugal".to_string(),
            },
            Record::configured(&SessionConfig::default()).expect("stores"),
            Record::Archived { archived_at: 1 },
            Record::Unarchived,
            Record::Marked {
                mark: crate::stored::StoredMark::Pinned,
            },
            Record::NeedsUser {
                reason: Some("a merge".to_string()),
            },
            Record::Unread { since: Some(1) },
            Record::WorktreeReleased,
            Record::WorktreeBranch {
                branch: "feat/x".to_string(),
            },
            Record::WorktreeKept {
                reason: Some("a process works in it".to_string()),
            },
            Record::WorktreeSource(source_worktree()),
            Record::Background { tasks: Vec::new() },
            Record::ArchiveArmed { armed: true },
            Record::Generated {
                title: "Fix the parser".to_string(),
            },
        ];

        let mut kinds: Vec<String> = samples
            .iter()
            .map(|record| {
                let value = serde_json::to_value(record).expect("serialises");
                value["kind"].as_str().expect("tagged").to_string()
            })
            .collect();
        let mut slots: Vec<usize> = samples.iter().map(slot).collect();
        slots.sort_unstable();
        assert_eq!(
            slots,
            (0..samples.len()).collect::<Vec<_>>(),
            "one sample per variant"
        );

        let mut expected: Vec<String> = Record::KINDS.iter().map(ToString::to_string).collect();
        kinds.sort();
        expected.sort();
        assert_eq!(kinds, expected);
    }

    #[test]
    fn a_record_update_carrying_a_patch_round_trips() {
        let record = Record::update(
            11,
            &BodyPatch(
                json!({
                    "sessionUpdate": "tool_call_update", "toolCallId": "call_99",
                    "status": "completed", "title": null,
                    "content": [{"type": "content", "content": {"type": "text", "text": "ok"}}]
                })
                .as_object()
                .cloned()
                .expect("an object"),
            ),
            1_700_000_000_123,
        );

        let line = serde_json::to_string(&record).expect("serialises");
        assert!(!line.contains(r#""body""#), "{line}");
        let round_tripped: Record = serde_json::from_str(&line).expect("deserialises");
        assert_eq!(round_tripped, record, "every field must survive the trip");
    }

    #[test]
    fn a_pre_acp_update_carrying_a_whole_body_still_decodes() {
        let record: Record = serde_json::from_str(
            r#"{"kind":"update","entryId":4,"body":{"kind":"tool_call","tool_call_id":"c","title":"t","tool_kind":"read","status":"completed","output":[],"locations":[]},"at":9}"#,
        )
        .expect("an old update parses");
        let Record::Update {
            entry_id: 4,
            body: Some(crate::pre_acp::old::EntryBody::ToolCall(_)),
            patch: None,
            at: 9,
        } = record
        else {
            panic!("decodes with its old body: {record:?}");
        };
    }

    async fn persisted(dir: &Path, session_id: &str) -> Vec<serde_json::Value> {
        tokio::fs::read_to_string(dir.join(transcript_file_name(session_id)))
            .await
            .expect("the file exists")
            .lines()
            .map(|line| serde_json::from_str(line).expect("a line is JSON"))
            .collect()
    }

    fn assert_no_mutation_sent(
        events: &mut tokio::sync::broadcast::Receiver<crate::sequence::SequencedEvent>,
    ) {
        while let Ok(sent) = events.try_recv() {
            assert!(
                !matches!(
                    sent.event,
                    uniji_protocol::event::Event::TranscriptAppend(_)
                        | uniji_protocol::event::Event::TranscriptUpdate(_)
                ),
                "{sent:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_chunk_aimed_at_a_kind_that_does_not_grow_moves_nothing() {
        let dir = tempdir().expect("a temp sessions dir");
        let (state, mut events) = harness_at(
            dir.path().to_path_buf(),
            vec![("stub".to_string(), failing_runner())],
        );
        let session_id = "stub:refuses";
        persist_header(&state, &header(session_id)).await;

        let transcript = Arc::new(Transcript::held(Vec::new()));
        let plan = EntryBody::PlanUpdate(v2::PlanUpdate::new(v2::PlanUpdateContent::Items(
            v2::PlanItems::new("plan-1", vec![]),
        )));
        let held = plan.clone();
        let entry_id = record_entry(&state, session_id, &transcript, |_| held).await;

        append_entry(
            &state,
            session_id,
            &transcript,
            entry_id,
            text_chunk("stray"),
        )
        .await;

        let entries = transcript.lock().await;
        assert_eq!(entries[0].body, plan, "the plan is untouched");
        assert_eq!(entries[0].updated_at, 0, "nothing grew, so nothing moved");
        assert_eq!(
            persisted(dir.path(), session_id).await.len(),
            2,
            "the header and the entry, and no append"
        );
        assert_no_mutation_sent(&mut events);
    }

    #[tokio::test]
    async fn an_append_to_an_entry_not_held_writes_and_sends_nothing() {
        let dir = tempdir().expect("a temp sessions dir");
        let (state, mut events) = harness_at(
            dir.path().to_path_buf(),
            vec![("stub".to_string(), failing_runner())],
        );
        let session_id = "stub:unheld-append";
        persist_header(&state, &header(session_id)).await;
        let transcript = Arc::new(Transcript::held(Vec::new()));

        append_entry(&state, session_id, &transcript, 9, text_chunk("orphan")).await;

        assert_eq!(persisted(dir.path(), session_id).await.len(), 1);
        assert_no_mutation_sent(&mut events);
        assert!(transcript.lock().await.is_empty());
    }

    #[tokio::test]
    async fn an_append_is_written_with_its_content() {
        let dir = tempdir().expect("a temp sessions dir");
        let (state, _events) = harness_at(
            dir.path().to_path_buf(),
            vec![("stub".to_string(), failing_runner())],
        );
        let session_id = "stub:append";
        persist_header(&state, &header(session_id)).await;
        let transcript = Arc::new(Transcript::held(Vec::new()));
        let entry_id = record_entry(&state, session_id, &transcript, agent_text("a")).await;

        append_entry(&state, session_id, &transcript, entry_id, text_chunk("b")).await;

        let lines = persisted(dir.path(), session_id).await;
        assert_eq!(lines[2]["kind"], "append");
        assert_eq!(lines[2]["content"], json!({"type": "text", "text": "b"}));
        assert!(lines[2].get("text").is_none(), "{}", lines[2]);
        assert_eq!(
            transcript.lock().await[0].body.text().as_deref(),
            Some("ab")
        );
    }

    #[tokio::test]
    async fn an_unchanged_update_writes_and_sends_nothing() {
        let dir = tempdir().expect("a temp sessions dir");
        let (state, mut events) = harness_at(
            dir.path().to_path_buf(),
            vec![("stub".to_string(), failing_runner())],
        );
        let session_id = "stub:unchanged";
        persist_header(&state, &header(session_id)).await;
        let transcript = Arc::new(Transcript::held(Vec::new()));
        let entry_id = record_entry(&state, session_id, &transcript, agent_text("same")).await;
        let held = transcript.lock().await[0].body.clone();

        update_entry(&state, session_id, &transcript, entry_id, held).await;

        assert_eq!(persisted(dir.path(), session_id).await.len(), 2);
        assert_eq!(transcript.lock().await[0].updated_at, 0);
        while let Ok(sent) = events.try_recv() {
            assert!(
                !matches!(
                    sent.event,
                    uniji_protocol::event::Event::TranscriptUpdate(_)
                ),
                "{sent:?}"
            );
        }
    }

    #[tokio::test]
    async fn an_update_sends_only_what_changed() {
        let dir = tempdir().expect("a temp sessions dir");
        let (state, mut events) = harness_at(
            dir.path().to_path_buf(),
            vec![("stub".to_string(), failing_runner())],
        );
        let session_id = "stub:changed";
        persist_header(&state, &header(session_id)).await;
        let transcript = Arc::new(Transcript::held(Vec::new()));
        let call = |status| {
            EntryBody::ToolCallUpdate(
                v2::ToolCallUpdate::new("call_1")
                    .title("Read")
                    .status(status),
            )
        };
        let pending = call(v2::ToolCallStatus::Pending);
        let entry_id = record_entry(&state, session_id, &transcript, |_| pending).await;

        update_entry(
            &state,
            session_id,
            &transcript,
            entry_id,
            call(v2::ToolCallStatus::Completed),
        )
        .await;

        let expected = json!({
            "sessionUpdate": "tool_call_update", "toolCallId": "call_1", "status": "completed"
        });
        let lines = persisted(dir.path(), session_id).await;
        assert_eq!(lines[2]["patch"], expected);
        assert!(lines[2].get("body").is_none(), "{}", lines[2]);
        let sent = std::iter::from_fn(|| events.try_recv().ok())
            .find_map(|sent| match sent.event {
                uniji_protocol::event::Event::TranscriptUpdate(params) => Some(params),
                _ => None,
            })
            .expect("the update is broadcast");
        assert_eq!(
            serde_json::to_value(&sent.body).expect("serialises"),
            expected
        );
        assert_eq!(
            transcript.lock().await[0].body,
            call(v2::ToolCallStatus::Completed)
        );
    }

    #[tokio::test]
    async fn a_replayed_transcript_ends_with_the_meta_the_live_stream_did() {
        let dir = tempdir().expect("a temp sessions dir");
        let (state, mut events) = harness_at(
            dir.path().to_path_buf(),
            vec![("stub".to_string(), failing_runner())],
        );
        let session_id = "stub:meta";
        persist_header(&state, &header(session_id)).await;
        let transcript = Arc::new(Transcript::held(Vec::new()));
        let message = |meta: serde_json::Value| {
            serde_json::from_value::<EntryBody>(json!({
                "sessionUpdate": "agent_message", "messageId": "m",
                "content": [{"type": "text", "text": "see"}], "_meta": meta
            }))
            .expect("decodes")
        };
        let first = message(json!({"sh.uniji/message": {"progressUpdate": true}, "vendor": 1}));
        let entry_id = record_entry(&state, session_id, &transcript, |_| first).await;
        for meta in [
            json!({"vendor": 1, "other": {"k": "v"}}),
            json!({"vendor": 2, "other": {"k": "v"}}),
        ] {
            update_entry(&state, session_id, &transcript, entry_id, message(meta)).await;
        }

        let fold = |events: Vec<uniji_protocol::event::Event>| {
            let mut held = None;
            for event in events {
                match event {
                    uniji_protocol::event::Event::TranscriptEntry(params) => {
                        held = Some(params.entry.body);
                    }
                    uniji_protocol::event::Event::TranscriptUpdate(params) => {
                        let body: &mut EntryBody = held.as_mut().expect("the entry came first");
                        body.patch(&params.body).expect("a client applies it");
                    }
                    _ => {}
                }
            }
            serde_json::to_value(held.expect("an entry")).expect("serialises")["_meta"].clone()
        };
        let live = fold(
            std::iter::from_fn(|| events.try_recv().ok())
                .map(|sent| sent.event)
                .collect(),
        );
        let file = tokio::fs::read_to_string(dir.path().join(transcript_file_name(session_id)))
            .await
            .expect("the file exists");
        let replayed = fold(
            replay_file(session_id, &file)
                .into_iter()
                .map(|item| item.event)
                .collect(),
        );
        let expected = json!({"vendor": 2, "other": {"k": "v"}});
        assert_eq!(live, expected);
        assert_eq!(replayed, expected);
    }

    #[tokio::test]
    async fn an_update_to_an_entry_not_held_writes_and_sends_nothing() {
        let dir = tempdir().expect("a temp sessions dir");
        let (state, mut events) = harness_at(
            dir.path().to_path_buf(),
            vec![("stub".to_string(), failing_runner())],
        );
        let session_id = "stub:unheld";
        persist_header(&state, &header(session_id)).await;
        let transcript = Arc::new(Transcript::held(Vec::new()));

        update_entry(&state, session_id, &transcript, 9, agent_text("orphan")(9)).await;

        assert_eq!(persisted(dir.path(), session_id).await.len(), 1);
        assert_no_mutation_sent(&mut events);
        assert!(transcript.lock().await.is_empty());
    }

    /// A legacy file replays into the same entries a restore builds from it.
    ///
    /// The two must agree or a resumed legacy session diverges from the one
    /// `open_session` serves: legacy entries carry id 0, and restore mints ids
    /// for them while an append naming 0 means "the entry most recently
    /// recorded". Replaying the raw values would collide every entry on id 0
    /// and attach continuations to whichever of them a client happened to hold.
    #[tokio::test]
    async fn a_legacy_file_replays_into_the_entries_a_restore_builds() {
        let file = [
            serde_json::to_string(&Record::Header(SessionHeader {
                version: crate::stored::FORMAT_VERSION,
                session_id: "legacy".to_string(),
                label: "Session 1".to_string(),
                label_n: 1,
                adapter: "claude".to_string(),
                generation: 1,
                created_at: 1,
                acp_session_id: None,
                cwd: None,
                worktree: None,
                repo: None,
                notify: true,
                scripted: false,
                unattended: false,
                parent: None,
            }))
            .expect("serializes"),
            serde_json::to_string(&Record::Entry(EntryRecord::Legacy(LegacyEntry {
                id: 0,
                role: LegacyRole::User,
                text: "ask".to_string(),
            })))
            .expect("serializes"),
            serde_json::to_string(&Record::Entry(EntryRecord::Legacy(LegacyEntry {
                id: 0,
                role: LegacyRole::Agent,
                text: "answer".to_string(),
            })))
            .expect("serializes"),
            serde_json::to_string(&Record::Append {
                entry_id: 0,
                text: Some(" more".to_string()),
                content: None,
                at: 0,
            })
            .expect("serializes"),
        ]
        .join("\n");

        assert_eq!(count_records(&file), 4);
        let replayed = replay_file("legacy", &file);

        // Two entries and one continuation; the header is not an event.
        assert_eq!(replayed.len(), 3);

        let ids: Vec<_> = replayed
            .iter()
            .filter_map(|item| match &item.event {
                uniji_protocol::event::Event::TranscriptEntry(params) => Some(params.entry.id),
                _ => None,
            })
            .collect();
        assert_eq!(ids, vec![1, 2], "minted rather than left colliding on 0");

        // The continuation names the entry it was written after, not zero.
        let appended = replayed
            .iter()
            .find_map(|item| match &item.event {
                uniji_protocol::event::Event::TranscriptAppend(params) => {
                    Some((params.entry_id, params.content.clone()))
                }
                _ => None,
            })
            .expect("the append replays");
        assert_eq!(
            appended,
            (2, text_chunk(" more")),
            "the entry most recently recorded"
        );

        // The seqs are the file's own ordinals, header included.
        let seqs: Vec<_> = replayed.iter().map(|item| item.seq).collect();
        assert_eq!(seqs, vec![2, 3, 4]);
    }

    fn configured(fast: bool) -> crate::config::SessionConfig {
        let mut config = crate::config::SessionConfig::default();
        config.replace(vec![
            uniji_protocol::session_options::SessionConfigOption::boolean("fast", "Fast", fast),
        ]);
        config
    }

    #[test]
    fn a_configured_record_replays_as_its_option_set() {
        let file = [
            serde_json::to_string(&Record::Header(header("s"))).expect("serializes"),
            serde_json::to_string(&Record::configured(&configured(true)).expect("stores"))
                .expect("serializes"),
        ]
        .join("\n");

        let replayed = replay_file("s", &file);
        let [only] = replayed.as_slice() else {
            panic!("expected the configuration alone, got {replayed:?}");
        };
        assert_eq!(only.seq, 2);
        match &only.event {
            uniji_protocol::event::Event::SessionConfigChanged(params) => {
                assert_eq!(params.config_options, configured(true).presented());
            }
            other => panic!("expected a configuration change, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_recorded_config_change_is_published_at_its_seq() {
        let dir = tempdir().expect("temp dir");
        let (state, mut events) = harness_at(
            dir.path().to_path_buf(),
            vec![("stub".to_string(), failing_runner())],
        );
        persist_header(&state, &header("s")).await;

        let seq = record_config(&state, "s", &configured(false)).await;

        assert_eq!(seq, Some(2));
        let published = events.try_recv().expect("the change is published");
        assert_eq!(published.seq, Some(2));
        assert!(matches!(
            published.event,
            uniji_protocol::event::Event::SessionConfigChanged(_)
        ));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_session_topic_is_broadcast_in_seq_order() {
        const EACH: usize = 100;
        let dir = tempdir().expect("temp dir");
        let (state, mut events) = harness_at(
            dir.path().to_path_buf(),
            vec![("stub".to_string(), failing_runner())],
        );
        persist_header(&state, &header("s")).await;
        let _ = events.try_recv();
        let transcript = Arc::new(Transcript::held(Vec::new()));

        let configs = {
            let state = Arc::clone(&state);
            tokio::spawn(async move {
                for n in 0..EACH {
                    record_config(&state, "s", &configured(n % 2 == 0)).await;
                }
            })
        };
        let entries = {
            let state = Arc::clone(&state);
            tokio::spawn(async move {
                for n in 0..EACH {
                    record_entry(&state, "s", &transcript, user_text(&n.to_string())).await;
                }
            })
        };
        configs.await.expect("configs land");
        entries.await.expect("entries land");

        let mut seqs = Vec::new();
        while let Ok(published) = events.try_recv() {
            if let Some(seq) = published.seq {
                seqs.push(seq);
            }
        }
        assert_eq!(seqs.len(), 2 * EACH, "every record is published at its seq");
        assert!(
            seqs.windows(2).all(|pair| pair[0] < pair[1]),
            "published out of order: {seqs:?}"
        );
    }

    /// A header round-trips through the record enum it is wrapped in.
    #[test]
    fn a_header_writes_and_reads_its_stamp() {
        let header = SessionHeader {
            version: crate::stored::FORMAT_VERSION,
            session_id: "s".to_string(),
            label: "Session 1".to_string(),
            label_n: 1,
            adapter: "stub".to_string(),
            generation: 1,
            created_at: 1_700_000_000_123,
            acp_session_id: None,
            cwd: None,
            worktree: None,
            repo: None,
            notify: true,
            scripted: false,
            unattended: false,
            parent: None,
        };

        let line = serde_json::to_string(&Record::Header(header.clone())).expect("serialises");
        assert!(
            line.contains(r#""createdAt":1700000000123"#),
            "the current key is what is written: {line}"
        );

        let Record::Header(read_back) = serde_json::from_str::<Record>(&line).expect("parses")
        else {
            panic!("a header line is a header record");
        };
        assert_eq!(read_back, header);
    }

    /// An unstamped append still parses, and says "unknown" rather than 1970.
    #[test]
    fn an_unstamped_append_replays_as_unknown() {
        let line = r#"{"kind":"append","entryId":2,"text":" more"}"#;

        let record = serde_json::from_str::<Record>(line).expect("parses");
        assert_eq!(
            record,
            Record::Append {
                entry_id: 2,
                text: Some(" more".to_string()),
                content: None,
                at: 0,
            }
        );
    }

    /// Two appends a second apart come back a second apart, rather than
    /// collapsing into the one time their entry carries.
    #[test]
    fn appends_replay_carrying_the_time_each_chunk_landed() {
        let file = [
            r#"{"kind":"entry","id":1,"turn":0,"recorded_at":1700000000000,"updated_at":0,"body":{"kind":"message","role":"agent","text":"a"}}"#,
            r#"{"kind":"append","entryId":1,"text":"b","at":1700000000400}"#,
            r#"{"kind":"append","entryId":1,"text":"c","at":1700000001400}"#,
        ]
        .join("\n");

        let stamps: Vec<u64> = replay_file("s", &file)
            .iter()
            .filter_map(|item| match &item.event {
                uniji_protocol::event::Event::TranscriptAppend(params) => Some(params.at),
                _ => None,
            })
            .collect();
        assert_eq!(stamps, vec![1_700_000_000_400, 1_700_000_001_400]);
    }

    #[test]
    fn a_pre_acp_text_chunk_aimed_at_a_tool_call_is_not_replayed() {
        let file = [
            r#"{"kind":"entry","id":1,"body":{"kind":"tool_call","tool_call_id":"c","title":"t","tool_kind":"read","status":"pending","output":[],"locations":[]}}"#,
            r#"{"kind":"append","entryId":1,"text":"stray","at":5}"#,
        ]
        .join("\n");

        let replayed = replay_file("s", &file);
        assert_eq!(replayed.len(), 1, "{replayed:?}");
        assert_eq!(replayed[0].seq, 1);
    }

    #[test]
    fn a_plan_patch_stored_without_its_plan_replays_with_the_one_held() {
        let refused = r#"{"kind":"update","entryId":1,"patch":{"sessionUpdate":"plan_update","plan":{"type":"items","planId":"plan-2","entries":[]}},"at":5}"#;
        let file = [
            r#"{"kind":"header","sessionId":"s","title":"Session 1","titleN":1,"adapter":"stub","generation":1,"createdAt":0,"version":1}"#,
            r#"{"kind":"entry","id":1,"body":{"sessionUpdate":"plan_update","plan":{"type":"items","planId":"plan-1","entries":[]}}}"#,
            r##"{"kind":"update","entryId":1,"patch":{"sessionUpdate":"plan_update","plan":{"type":"markdown","planId":"plan-1","content":"# Plan"}},"at":5}"##,
            refused,
            r#"{"kind":"update","entryId":1,"patch":{"sessionUpdate":"plan_update","_meta":{"agent.example/k":1}},"at":6}"#,
        ]
        .join("\n");

        let mut held = None;
        let mut sent = Vec::new();
        for item in replay_file("s", &file) {
            match item.event {
                uniji_protocol::event::Event::TranscriptEntry(params) => {
                    held = Some(params.entry.body);
                }
                uniji_protocol::event::Event::TranscriptUpdate(params) => {
                    let body = held.as_mut().expect("the entry came first");
                    body.patch(&params.body).expect("a client applies it");
                    sent.push(serde_json::to_value(params.body).expect("serialises"));
                }
                other => panic!("{other:?}"),
            }
        }
        assert_eq!(sent.len(), 2, "the other plan's is not replayed: {sent:?}");
        assert_eq!(
            sent[1],
            json!({
                "sessionUpdate": "plan_update", "_meta": {"agent.example/k": 1},
                "plan": {"type": "markdown", "planId": "plan-1", "content": "# Plan"}
            })
        );
    }

    #[test]
    fn a_meta_patch_is_stored_whole_and_reaches_clients_as_the_keys_that_changed() {
        let message = |meta: serde_json::Value| -> EntryBody {
            serde_json::from_value(
                json!({"sessionUpdate": "agent_message", "messageId": "m", "_meta": meta}),
            )
            .expect("decodes")
        };
        let held = message(json!({"a": 1, "b": 2, "c": 3}));
        let next = message(json!({"a": 4, "b": 2}));
        let patch = BodyPatch::between(&held, &next).expect("the bodies differ");
        let stored = crate::stored::StoredPatch::of_update(&patch, &next);
        assert_eq!(
            serde_json::to_value(&stored).expect("serialises")["_meta"],
            json!({"a": 4, "b": 2})
        );
        for version in 0..=crate::stored::FORMAT_VERSION {
            let mut body = held.clone();
            let wire = stored.clone().apply(&mut body, version).expect("applies");
            assert_eq!(body, next, "version {version}");
            assert_eq!(
                wire.0["_meta"],
                json!({"a": 4, "c": null}),
                "version {version}"
            );
        }
    }

    #[test]
    fn a_stored_meta_patch_replays_as_replacing_it_whole() {
        let file = [
            r#"{"kind":"header","sessionId":"s","title":"Session 1","titleN":1,"adapter":"stub","generation":1,"createdAt":0,"version":1}"#,
            r#"{"kind":"entry","id":1,"body":{"sessionUpdate":"agent_message","messageId":"m","_meta":{"a":1,"b":2}}}"#,
            r#"{"kind":"update","entryId":1,"patch":{"sessionUpdate":"agent_message","messageId":"m","_meta":{"a":3}},"at":5}"#,
        ]
        .join("\n");

        let mut held = None;
        for item in replay_file("s", &file) {
            match item.event {
                uniji_protocol::event::Event::TranscriptEntry(params) => {
                    held = Some(params.entry.body);
                }
                uniji_protocol::event::Event::TranscriptUpdate(params) => {
                    let body = held.as_mut().expect("the entry came first");
                    body.patch(&params.body).expect("a client applies it");
                }
                other => panic!("{other:?}"),
            }
        }
        let held = serde_json::to_value(held.expect("an entry")).expect("serialises");
        assert_eq!(held["_meta"], json!({"a": 3}));
    }

    #[test]
    fn a_pre_acp_body_update_replays_as_a_whole_patch_and_a_new_one_as_written() {
        let file = [
            r#"{"kind":"header","sessionId":"s","title":"Session 1","titleN":1,"adapter":"stub","generation":1,"createdAt":0,"cwd":"/repo"}"#,
            r#"{"kind":"entry","id":1,"body":{"kind":"tool_call","tool_call_id":"c","title":"Read","tool_kind":"read","status":"pending","output":[],"locations":["src/a.rs"]}}"#,
            r#"{"kind":"update","entryId":1,"body":{"kind":"tool_call","tool_call_id":"c","title":"Read","tool_kind":"read","status":"completed","output":[],"locations":["src/a.rs"]},"at":5}"#,
            r#"{"kind":"update","entryId":1,"patch":{"sessionUpdate":"tool_call_update","toolCallId":"c","title":"Read again"},"at":6}"#,
        ]
        .join("\n");

        let patches: Vec<serde_json::Value> = replay_file("s", &file)
            .into_iter()
            .filter_map(|item| match item.event {
                uniji_protocol::event::Event::TranscriptUpdate(params) => {
                    Some(serde_json::to_value(params.body).expect("serialises"))
                }
                _ => None,
            })
            .collect();
        assert_eq!(
            patches,
            [
                json!({
                    "sessionUpdate": "tool_call_update", "toolCallId": "c", "title": "Read",
                    "kind": "read", "status": "completed", "content": [],
                    "locations": [{"path": "/repo/src/a.rs"}]
                }),
                json!({"sessionUpdate": "tool_call_update", "toolCallId": "c", "title": "Read again"}),
            ]
        );
    }
}
