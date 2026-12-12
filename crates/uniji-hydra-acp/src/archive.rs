//! Which hydra sessions Uniji has recorded, and when Uniji closed them: hydra
//! keeps no archive.

use std::collections::{BTreeMap, HashSet};

use anyhow::Context;
use serde::{Deserialize, Serialize};

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Archive {
    sessions: BTreeMap<String, Entry>,
    #[serde(skip)]
    moved: bool,
    #[serde(skip)]
    sealed: bool,
}

/// `at` is when the entry last changed, so that two devices' records merge by
/// the later word for each session; a closed entry's `at` is its close time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    at: u64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    closed: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Standing {
    Unrecorded,
    Open,
    ClosedAt(u64),
}

impl Archive {
    pub(crate) fn parse(record: &str) -> anyhow::Result<Self> {
        serde_json::from_str(record).context("an archive record that is not one")
    }

    /// Stands in for a stored record this build cannot read: it reports no change, so the embedder
    /// never overwrites that record, until a readable one arrives and is merged.
    pub(crate) fn unreadable() -> Self {
        Self {
            sealed: true,
            ..Self::default()
        }
    }

    pub(crate) fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }

    /// Activity after a recorded close clears it, so the close cannot go stale.
    /// Stamped just after the close, not when noticed: a signal in the turn that
    /// cleared it must still post-date the record (`open_before`), however late
    /// Uniji saw that turn.
    pub(crate) fn standing(&mut self, id: &str, activity: Option<u64>) -> Standing {
        match self.sessions.get(id).copied() {
            None => Standing::Unrecorded,
            Some(Entry { closed: false, .. }) => Standing::Open,
            Some(Entry { at, .. }) if activity.is_some_and(|active| active > at) => {
                self.set(
                    id,
                    Entry {
                        at: at + 1,
                        closed: false,
                    },
                );
                Standing::Open
            }
            Some(Entry { at, .. }) => Standing::ClosedAt(at),
        }
    }

    /// Whether the record stands open and has not changed since `at`.
    pub(crate) fn open_before(&self, id: &str, at: u64) -> bool {
        self.sessions
            .get(id)
            .is_some_and(|entry| !entry.closed && entry.at < at)
    }

    pub(crate) fn holds(&self, id: &str) -> bool {
        self.sessions.contains_key(id)
    }

    pub(crate) fn record(&mut self, id: &str, now: u64) {
        if !self.sessions.contains_key(id) {
            self.set(
                id,
                Entry {
                    at: now,
                    closed: false,
                },
            );
        }
    }

    pub(crate) fn close(&mut self, id: &str, at: u64) {
        let at = at.max(self.after(id));
        self.set(id, Entry { at, closed: true });
    }

    pub(crate) fn reopen(&mut self, id: &str, now: u64) {
        let at = now.max(self.after(id));
        self.set(id, Entry { at, closed: false });
    }

    /// The earliest stamp that wins a merge against the held entry, whatever
    /// clock stamped it.
    fn after(&self, id: &str) -> u64 {
        self.sessions.get(id).map_or(0, |held| held.at + 1)
    }

    pub(crate) fn forget(&mut self, id: &str) {
        self.moved |= self.sessions.remove(id).is_some();
    }

    pub(crate) fn retain(&mut self, listed: &HashSet<&str>) {
        let before = self.sessions.len();
        self.sessions.retain(|id, _| listed.contains(id.as_str()));
        self.moved |= self.sessions.len() != before;
    }

    /// The later word wins for each session, whichever side said it.
    pub(crate) fn merge(&mut self, arrived: Archive) {
        let mut merged = arrived.sessions;
        for (id, held) in std::mem::take(&mut self.sessions) {
            match merged.get(&id) {
                Some(theirs) if theirs.at >= held.at => {}
                _ => {
                    merged.insert(id, held);
                    self.moved = true;
                }
            }
        }
        self.sessions = merged;
        if std::mem::take(&mut self.sealed) {
            self.moved = true;
        }
    }

    pub(crate) fn take_change(&mut self) -> Option<String> {
        if self.sealed {
            return None;
        }
        std::mem::take(&mut self.moved).then(|| self.to_json())
    }

    fn set(&mut self, id: &str, entry: Entry) {
        let before = self.sessions.insert(id.to_string(), entry);
        self.moved |= before != Some(entry);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_malformed_record_is_an_error() {
        for record in [
            "[]",
            "{",
            r#"{"sessions": 3}"#,
            r#"{"sessions": {"s": "x"}}"#,
            r#"{"sessions": {"s": null}}"#,
        ] {
            assert!(Archive::parse(record).is_err(), "{record}");
        }
    }

    #[test]
    fn an_unreadable_record_is_never_reported_over_until_a_readable_one_merges() {
        let mut held = Archive::unreadable();
        held.close("x", 20);
        assert_eq!(held.take_change(), None);

        held.merge(Archive::parse(r#"{"sessions":{"y":{"at":30}}}"#).expect("parses"));

        let record: serde_json::Value =
            serde_json::from_str(&held.take_change().expect("moved")).expect("json");
        assert_eq!(
            record["sessions"]["x"],
            serde_json::json!({"at": 20, "closed": true})
        );
        assert_eq!(record["sessions"]["y"], serde_json::json!({"at": 30}));
    }

    #[test]
    fn a_record_round_trips() {
        let record =
            r#"{"sessions":{"closed":{"at":1792173683000,"closed":true},"open":{"at":5}}}"#;

        let archive = Archive::parse(record).expect("parses");

        assert_eq!(archive.to_json(), record);
    }

    #[test]
    fn the_later_stamp_wins_a_merge() {
        let mut held = Archive::default();
        held.close("x", 20);
        held.close("y", 5);

        held.merge(
            Archive::parse(r#"{"sessions":{"x":{"at":10},"y":{"at":30}}}"#).expect("parses"),
        );

        let merged: serde_json::Value =
            serde_json::from_str(&held.take_change().expect("moved")).expect("json");
        assert_eq!(
            merged["sessions"]["x"],
            serde_json::json!({"at": 20, "closed": true})
        );
        assert_eq!(merged["sessions"]["y"], serde_json::json!({"at": 30}));
    }

    #[test]
    fn a_change_is_stamped_after_the_entry_it_replaces() {
        let mut held = Archive::default();
        held.close("x", 200);

        held.reopen("x", 100);
        held.close("x", 150);

        let mut other = Archive::default();
        other.close("x", 200);
        other.merge(held);
        let record: serde_json::Value =
            serde_json::from_str(&other.take_change().expect("moved")).expect("json");
        assert_eq!(
            record["sessions"]["x"],
            serde_json::json!({"at": 202, "closed": true})
        );
    }
}
