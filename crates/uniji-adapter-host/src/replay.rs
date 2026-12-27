//! What an adapter host keeps of the notifications it relays until the daemon
//! acknowledges them as in the transcript, so a re-attaching daemon gets back
//! everything its predecessor never persisted.

use std::collections::VecDeque;

use serde_json::Value;

use crate::attach::{HOST_SEQ_META, TURN_ENDED_METHOD};

pub(crate) const REPLAY_CAP_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Pushed {
    Kept(Vec<u8>),
    /// The buffer held too much and now keeps nothing; the line is still relayed.
    Overflowed(Vec<u8>),
    /// Its `params` or `_meta` is no object to stamp, so it is relayed as is and not kept.
    Unstamped(Vec<u8>),
}

struct Held {
    seq: u64,
    line: Vec<u8>,
    turn_ended: Option<String>,
    unprompted_ended: Option<String>,
    /// The daemon sent a cancel for the turn `unprompted_ended` ends.
    cancelled: bool,
}

pub(crate) struct ReplayBuffer {
    next_seq: u64,
    acked: u64,
    held: VecDeque<Held>,
    bytes: usize,
    cap: usize,
    overflowed: bool,
}

impl Default for ReplayBuffer {
    fn default() -> Self {
        Self::with_cap(REPLAY_CAP_BYTES)
    }
}

impl ReplayBuffer {
    #[must_use]
    pub(crate) fn with_cap(cap: usize) -> Self {
        Self {
            next_seq: 0,
            acked: 0,
            held: VecDeque::new(),
            bytes: 0,
            cap,
            overflowed: false,
        }
    }

    /// The last sequence number stamped, `0` before any.
    #[must_use]
    pub(crate) fn last_seq(&self) -> u64 {
        self.next_seq
    }

    /// Stamps `frame` with the next sequence number and keeps it.
    pub(crate) fn push(&mut self, frame: serde_json::Map<String, Value>) -> Pushed {
        self.push_ending(frame, None, false)
    }

    /// As [`Self::push`], `frame` ending the turn the agent started on its own
    /// in `session`, which the daemon sent a cancel for when `cancelled`.
    pub(crate) fn push_unprompted_end(
        &mut self,
        frame: serde_json::Map<String, Value>,
        session: String,
        cancelled: bool,
    ) -> Pushed {
        self.push_ending(frame, Some(session), cancelled)
    }

    fn push_ending(
        &mut self,
        mut frame: serde_json::Map<String, Value>,
        unprompted_ended: Option<String>,
        cancelled: bool,
    ) -> Pushed {
        let turn_ended = (frame.get("method").and_then(Value::as_str) == Some(TURN_ENDED_METHOD))
            .then(|| session_of(&frame))
            .flatten();
        let params = frame
            .entry("params")
            .or_insert_with(|| Value::Object(serde_json::Map::new()));
        if !stampable(params) {
            return Pushed::Unstamped(line_of(frame));
        }
        self.next_seq += 1;
        let seq = self.next_seq;
        stamp(params, seq);
        let line = line_of(frame);
        if self.overflowed {
            return Pushed::Overflowed(line);
        }
        if self.bytes + line.len() > self.cap {
            self.overflowed = true;
            self.held.clear();
            self.bytes = 0;
            return Pushed::Overflowed(line);
        }
        self.bytes += line.len();
        self.held.push_back(Held {
            seq,
            line: line.clone(),
            turn_ended,
            unprompted_ended,
            cancelled,
        });
        Pushed::Kept(line)
    }

    /// Keeps `frame` without relaying it, and returns the sequence number the
    /// daemon must acknowledge to drop it.
    pub(crate) fn hold(&mut self, frame: serde_json::Map<String, Value>) -> u64 {
        self.push(frame);
        self.next_seq
    }

    pub(crate) fn ack(&mut self, seq: u64) {
        self.acked = self.acked.max(seq);
        while let Some(front) = self.held.front()
            && front.seq <= seq
        {
            self.bytes -= front.line.len();
            self.held.pop_front();
        }
    }

    pub(crate) fn after(&self, acked: u64) -> impl Iterator<Item = &[u8]> {
        self.held
            .iter()
            .filter(move |held| held.seq > acked)
            .map(|held| held.line.as_slice())
    }

    /// The highest sequence acknowledged.
    #[must_use]
    pub(crate) fn acked(&self) -> u64 {
        self.acked
    }

    #[must_use]
    pub(crate) fn overflowed(&self) -> bool {
        self.overflowed
    }

    pub(crate) fn unacked_turn_ends(&self) -> impl Iterator<Item = &str> {
        self.held
            .iter()
            .filter_map(|held| held.turn_ended.as_deref())
    }

    /// The sessions of [`Self::unacked_unprompted_ends`] whose turn the daemon cancelled.
    pub(crate) fn unacked_cancelled_ends(&self) -> impl Iterator<Item = &str> {
        self.held
            .iter()
            .filter(|held| held.cancelled)
            .filter_map(|held| held.unprompted_ended.as_deref())
    }

    pub(crate) fn unacked_unprompted_ends(&self) -> impl Iterator<Item = &str> {
        self.held
            .iter()
            .filter_map(|held| held.unprompted_ended.as_deref())
    }
}

pub(crate) fn session_of(frame: &serde_json::Map<String, Value>) -> Option<String> {
    frame
        .get("params")?
        .get("sessionId")?
        .as_str()
        .map(str::to_owned)
}

fn line_of(frame: serde_json::Map<String, Value>) -> Vec<u8> {
    let mut line = Value::Object(frame).to_string().into_bytes();
    line.push(b'\n');
    line
}

/// A holder `stamp` would skip leaves a kept frame the daemon can never acknowledge.
pub(crate) fn stampable(holder: &Value) -> bool {
    holder
        .as_object()
        .is_some_and(|fields| fields.get("_meta").is_none_or(Value::is_object))
}

pub(crate) fn stamp(holder: &mut Value, seq: u64) {
    let Some(holder) = holder.as_object_mut() else {
        return;
    };
    let meta = holder
        .entry("_meta")
        .or_insert_with(|| Value::Object(serde_json::Map::new()));
    if let Some(meta) = meta.as_object_mut() {
        meta.insert(HOST_SEQ_META.to_owned(), Value::from(seq));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn update(session: &str) -> serde_json::Map<String, Value> {
        match json!({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": session, "update": {}}})
        {
            Value::Object(frame) => frame,
            _ => serde_json::Map::new(),
        }
    }

    fn seq_of(line: &[u8]) -> u64 {
        serde_json::from_slice::<Value>(line).unwrap_or_default()["params"]["_meta"]
            ["sh.uniji/hostSeq"]
            .as_u64()
            .unwrap_or_default()
    }

    fn kept(pushed: Pushed) -> Vec<u8> {
        match pushed {
            Pushed::Kept(line) => line,
            Pushed::Overflowed(_) => panic!("overflowed"),
            Pushed::Unstamped(_) => panic!("unstamped"),
        }
    }

    #[test]
    fn a_frame_with_nothing_to_stamp_takes_no_sequence_number() {
        let mut buffer = ReplayBuffer::default();
        for params in [json!(["a"]), json!({"sessionId": "a", "_meta": 1})] {
            let mut frame = update("a");
            frame.insert("params".to_owned(), params);
            assert!(matches!(buffer.push(frame), Pushed::Unstamped(_)));
        }
        assert_eq!(seq_of(&kept(buffer.push(update("a")))), 1);
        assert_eq!(buffer.after(0).count(), 1);
    }

    #[test]
    fn notifications_are_stamped_from_one_and_dropped_once_acked() {
        let mut buffer = ReplayBuffer::default();
        assert_eq!(seq_of(&kept(buffer.push(update("a")))), 1);
        assert_eq!(seq_of(&kept(buffer.push(update("a")))), 2);
        buffer.ack(1);
        let left: Vec<u64> = buffer.after(0).map(seq_of).collect();
        assert_eq!(left, vec![2]);
        buffer.ack(0);
        assert_eq!(buffer.acked(), 1);
    }

    #[test]
    fn after_replays_only_what_follows_the_ack() {
        let mut buffer = ReplayBuffer::default();
        for _ in 0..3 {
            buffer.push(update("a"));
        }
        let replayed: Vec<u64> = buffer.after(1).map(seq_of).collect();
        assert_eq!(replayed, vec![2, 3]);
    }

    #[test]
    fn a_push_past_the_cap_overflows_and_keeps_nothing() {
        let mut buffer = ReplayBuffer::with_cap(200);
        kept(buffer.push(update("a")));
        let mut overflowed = false;
        for _ in 0..5 {
            if let Pushed::Overflowed(line) = buffer.push(update("a")) {
                assert!(seq_of(&line) > 1);
                overflowed = true;
            }
        }
        assert!(overflowed);
        assert!(buffer.overflowed());
        assert_eq!(buffer.after(0).count(), 0);
    }

    #[test]
    fn an_unacked_turn_end_names_its_session_until_acked() {
        let mut buffer = ReplayBuffer::default();
        let mut ended = update("a");
        ended.insert("method".to_owned(), json!(TURN_ENDED_METHOD));
        buffer.push(ended);
        assert_eq!(buffer.unacked_turn_ends().collect::<Vec<_>>(), vec!["a"]);
        buffer.ack(1);
        assert_eq!(buffer.unacked_turn_ends().count(), 0);
    }
}
