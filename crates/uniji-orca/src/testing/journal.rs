//! The journal the fake host keeps for a session.

use serde_json::{Value, json};

/// One session's journal: every item's current state, the write that last touched it, and the
/// head a cursor names.
#[derive(Debug)]
pub(super) struct Journal {
    pub(super) epoch: String,
    pub(super) head: u64,
    pub(super) items: Vec<(Value, u64)>,
    /// Each removed item's id, and the write that removed it.
    pub(super) removed: Vec<(Value, u64)>,
    pub(super) compacted_through: u64,
}

impl Journal {
    pub(super) fn new(epoch: &str) -> Self {
        Self {
            epoch: epoch.to_string(),
            head: 0,
            items: Vec::new(),
            removed: Vec::new(),
            compacted_through: 0,
        }
    }

    pub(super) fn cursor(&self, sequence: u64) -> Value {
        json!({"epoch": self.epoch, "sequence": sequence})
    }

    /// Writes `items` as one row: a new item takes the row's sequence, a known one keeps its own.
    pub(super) fn write(&mut self, items: Vec<Value>) -> Vec<Value> {
        self.head += 1;
        let mut written = Vec::new();
        for (index, mut item) in items.into_iter().enumerate() {
            let id = item["itemId"].clone();
            if let Some((held, at)) = self.items.iter_mut().find(|(held, _)| held["itemId"] == id) {
                item["sequence"] = held["sequence"].clone();
                item["sequenceIndex"] = held["sequenceIndex"].clone();
                item["revision"] = (held["revision"].as_u64().unwrap_or(1) + 1).into();
                *held = item.clone();
                *at = self.head;
            } else {
                item["sequence"] = self.head.into();
                item["sequenceIndex"] = index.into();
                item["revision"] = 1.into();
                item["observedAt"] = (1_797_505_000_000_u64 + self.head).into();
                self.items.push((item.clone(), self.head));
            }
            written.push(item);
        }
        written
    }

    pub(super) fn remove(&mut self, item_ids: &[&str]) {
        self.head += 1;
        self.items
            .retain(|(item, _)| !item_ids.iter().any(|removed| item["itemId"] == *removed));
        let head = self.head;
        self.removed
            .extend(item_ids.iter().map(|id| ((*id).into(), head)));
    }

    pub(super) fn removed_after(&self, sequence: u64) -> Vec<Value> {
        self.removed
            .iter()
            .filter(|(_, at)| *at > sequence)
            .map(|(id, _)| id.clone())
            .collect()
    }

    pub(super) fn page(&self, session_id: &str, items: &[Value], has_older: bool) -> Value {
        let oldest = items.first().map_or(Value::Null, |item| {
            self.cursor(item["sequence"].as_u64().unwrap_or(0))
        });
        json!({
            "sessionId": session_id, "epoch": self.epoch, "fence": 1, "direction": "tail",
            "items": items, "removedItemIds": [], "submissions": [],
            "window": {"oldest": oldest, "newest": self.cursor(self.head), "nextCursor": oldest},
            "liveCursor": self.cursor(self.head),
            "hasOlder": has_older, "hasNewer": false,
        })
    }

    pub(super) fn tail(&self, session_id: &str, size: Option<usize>) -> Value {
        let size = size.unwrap_or(self.items.len());
        let skip = self.items.len().saturating_sub(size);
        let items: Vec<Value> = self.items[skip..]
            .iter()
            .map(|(item, _)| item.clone())
            .collect();
        self.page(session_id, &items, skip > 0)
    }

    pub(super) fn before(&self, session_id: &str, sequence: u64, limit: usize) -> Value {
        let older: Vec<Value> = self
            .items
            .iter()
            .filter(|(item, _)| item["sequence"].as_u64().unwrap_or(0) < sequence)
            .map(|(item, _)| item.clone())
            .collect();
        let skip = older.len().saturating_sub(limit);
        self.page(session_id, &older[skip..], skip > 0)
    }

    pub(super) fn held(&self, item_id: &Value) -> Option<&Value> {
        self.items
            .iter()
            .map(|(item, _)| item)
            .find(|item| item["itemId"] == *item_id)
    }

    pub(super) fn written_after(&self, sequence: u64) -> Vec<Value> {
        self.items
            .iter()
            .filter(|(_, at)| *at > sequence)
            .map(|(item, _)| item.clone())
            .collect()
    }
}
