//! Reading a session file back: the one parser of its records.
//!
//! Restore folds what this yields into entries, and a replay into events; the
//! normalisation they share — which header counts, how an older shape is
//! lifted, where a minted id starts — lives here, so the two cannot drift.

use std::path::PathBuf;

use serde::Deserialize as _;
use serde_json::Value;
use uniji_protocol::entry::{EntryBody, EntryId, TranscriptEntry};
use uniji_protocol::sequence::Seq;

use super::{Record, SessionHeader, lift_entry};
use crate::pre_acp;
use crate::stored::{StoredChunk, StoredPatch};

/// A session's kept tasks, without those this build cannot read.
pub(super) fn readable_tasks<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<crate::air_tasks::KeptTask>, D::Error> {
    Ok(Vec::<Value>::deserialize(deserializer)?
        .into_iter()
        .filter_map(|task| serde_json::from_value(task).ok())
        .collect())
}

/// The lines of a session file that hold a record, each one ordinal.
///
/// Blank lines hold none; every other line takes its ordinal whether or not it
/// parses, or one unparsable line would renumber every seq a client holds.
pub(crate) fn record_lines(contents: &str) -> impl Iterator<Item = (usize, &str)> {
    RecordLines(contents.lines().enumerate())
}

struct RecordLines<'a>(std::iter::Enumerate<std::str::Lines<'a>>);

impl<'a> Iterator for RecordLines<'a> {
    type Item = (usize, &'a str);

    fn next(&mut self) -> Option<Self::Item> {
        self.0
            .find(|(_, line)| !line.trim().is_empty())
            .map(|(index, line)| (index + 1, line))
    }
}

/// Reads `contents` record by record, in file order.
pub(crate) fn records(contents: &str) -> Records<'_> {
    Records {
        lines: RecordLines(contents.lines().enumerate()),
        seq: 0,
        header: None,
        highest_id: 0,
    }
}

/// One line of a session file, read.
pub(crate) struct Read {
    /// The line's ordinal among the file's records: the seq it was written under.
    pub(crate) seq: Seq,
    /// The line's 1-based number in the file, for a warning to name.
    pub(crate) line: usize,
    /// The format version the file's header declares, zero before headers carried one.
    pub(crate) version: u32,
    pub(crate) record: ReadRecord,
}

/// A record, with what every reader normalises already applied.
pub(crate) enum ReadRecord {
    /// A line that is not a record: torn by a crash, or corrupt.
    Unparsed(serde_json::Error),
    /// A header line. Only the first sets the version and cwd that follow.
    Header(SessionHeader),
    /// An entry in today's shape, an older one lifted into it.
    Entry {
        entry: TranscriptEntry,
        key: Option<String>,
        /// Written in the current shape, not lifted from an older one.
        current: bool,
    },
    /// A chunk grown onto an entry. A zero `entry_id` names the entry last
    /// recorded, which only the reader's own fold can resolve.
    Append {
        entry_id: EntryId,
        text: Option<String>,
        content: Option<Value>,
        at: u64,
    },
    /// An entry's body changing.
    Update {
        entry_id: EntryId,
        change: Change,
        at: u64,
    },
    /// Every other kind, as decoded.
    Other(Record),
}

/// What an `update` record does to its entry's body.
pub(crate) enum Change {
    /// A patch onto the body as the reader holds it.
    Patch(StoredPatch),
    /// A pre-ACP body, lifted, which replaces the whole.
    Whole(Box<EntryBody>),
    /// Neither: the record carries no change.
    Missing,
}

/// The iterator [`records`] returns.
pub(crate) struct Records<'a> {
    lines: RecordLines<'a>,
    seq: Seq,
    header: Option<(Option<PathBuf>, u32)>,
    highest_id: EntryId,
}

impl Iterator for Records<'_> {
    type Item = Read;

    fn next(&mut self) -> Option<Read> {
        let (line, text) = self.lines.next()?;
        self.seq += 1;
        let (cwd, version) = self
            .header
            .as_ref()
            .map_or((None, 0), |(cwd, version)| (cwd.as_deref(), *version));
        let record = match serde_json::from_str::<Record>(text) {
            Err(err) => ReadRecord::Unparsed(err),
            Ok(Record::Header(found)) => {
                if self.header.is_none() {
                    self.header = Some((found.cwd.clone(), found.version));
                }
                ReadRecord::Header(found)
            }
            Ok(Record::Entry(entry)) => {
                let current = matches!(entry, super::EntryRecord::Current(_));
                let key = entry.idempotency_key();
                // The maximum, not a count, keeps a minted id clear of one already on disk.
                let entry = lift_entry(entry, self.highest_id, cwd, version);
                self.highest_id = self.highest_id.max(entry.id);
                ReadRecord::Entry {
                    entry,
                    key,
                    current,
                }
            }
            Ok(Record::Append {
                entry_id,
                text,
                content,
                at,
            }) => ReadRecord::Append {
                entry_id,
                text,
                content: content.map(StoredChunk::read),
                at,
            },
            Ok(Record::Update {
                entry_id,
                body,
                patch,
                at,
            }) => {
                let change = match (patch, body) {
                    (Some(patch), _) => Change::Patch(patch),
                    (None, Some(old)) => {
                        Change::Whole(Box::new(pre_acp::lift_body(&old, entry_id, cwd)))
                    }
                    (None, None) => Change::Missing,
                };
                ReadRecord::Update {
                    entry_id,
                    change,
                    at,
                }
            }
            Ok(record) => ReadRecord::Other(record),
        };
        Some(Read {
            seq: self.seq,
            line,
            version,
            record,
        })
    }
}
