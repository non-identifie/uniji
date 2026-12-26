//! Where sequence numbers come from.
//!
//! One counter per topic. A session's counts the records in its transcript
//! file; the session list's counts events since boot.
//!
//! The session counter is **assigned inside the write**, not beside it: the
//! same lock that hands out the number is held across the file append, so a
//! record's seq and its ordinal in the file are the same fact rather than two
//! facts that agree while nothing races. Two counters that merely agree is how
//! a snapshot ends up naming the wrong record under load — which is the one
//! failure a sequence number exists to make impossible.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use tokio::sync::Mutex;

use uniji_protocol::{event::Event, sequence::Seq, session::SessionId};

/// An event and the place on its topic it was assigned.
///
/// What the broadcast channel carries, rather than a bare [`Event`]: the number
/// is minted where the record is written, and a connection cannot recover it
/// downstream. `None` for an event that is not sequenced — one on no topic, or
/// one describing a moment rather than a record.
#[derive(Debug, Clone, PartialEq)]
pub struct SequencedEvent {
    /// The event itself.
    pub event: Event,
    /// Its place on its topic, when it has one.
    pub seq: Option<Seq>,
    /// For a sub-agent's event, its root session: the topic reaches every connection the
    /// root is active on.
    pub via: Option<SessionId>,
}

impl SequencedEvent {
    /// An event carrying no sequence number.
    #[must_use]
    pub(crate) fn unsequenced(event: Event) -> Self {
        Self {
            event,
            seq: None,
            via: None,
        }
    }

    /// An event at a known place on its topic.
    #[must_use]
    pub(crate) fn at(event: Event, seq: Seq) -> Self {
        Self {
            event,
            seq: Some(seq),
            via: None,
        }
    }

    #[must_use]
    pub(crate) fn via(mut self, root: Option<SessionId>) -> Self {
        self.via = root;
        self
    }
}

/// One session's place in its own record stream.
///
/// The mutex guards the counter *and* the append it belongs to. Holding it
/// across file I/O is deliberate — see the module docs — and is the same trade
/// `session_file::record_entry` already makes with the transcript lock, for the
/// same reason: the file must end up in the order the daemon handed out.
#[derive(Debug, Default)]
pub(crate) struct SessionLog {
    seq: Arc<Mutex<Seq>>,
}

impl SessionLog {
    /// Takes the next `count` sequence numbers for records written as one, and
    /// hands the last to `write`, which runs while the counter is still held.
    ///
    /// The closure shape is what makes the invariant unstateable-wrongly: a
    /// caller cannot take a number and write later, because the number never
    /// leaves the lock.
    ///
    /// `open` is asked first, under the lock. `write` blocks, so it runs on a
    /// blocking thread that owns the lock until it returns: a caller cancelled
    /// meanwhile cannot release the counter under a write still landing.
    /// `landed` runs under the lock afterwards, with the seq or `None`.
    ///
    /// `write` reports whether the record landed. A write that failed does not
    /// advance the counter and yields `None` — and the decision is made *under*
    /// the lock rather than rolled back after it, because a rollback outside
    /// would hand the same number to a writer that had already taken the next
    /// one. An ordinal consumed by a line that was never written is worse than
    /// it sounds: every later seq then names the line before the one it means,
    /// so a snapshot's `seq` is silently off by one from that point on.
    pub(crate) async fn append(
        &self,
        count: Seq,
        open: impl FnOnce() -> bool,
        write: impl FnOnce(Seq) -> bool + Send + 'static,
        landed: impl FnOnce(Option<Seq>),
    ) -> Option<Seq> {
        let mut held = Arc::clone(&self.seq).lock_owned().await;
        let seq = *held + count;
        if !open() {
            landed(None);
            return None;
        }
        let writing = tokio::task::spawn_blocking(move || {
            let written = write(seq);
            if written {
                *held = seq;
            }
            (held, written)
        });
        let Ok((_held, written)) = writing.await else {
            landed(None);
            return None;
        };
        let seq = written.then_some(seq);
        landed(seq);
        seq
    }

    /// The last sequence number assigned — what a snapshot taken now reflects.
    pub(crate) async fn current(&self) -> Seq {
        *self.seq.lock().await
    }

    /// Runs `read` with the counter held, handing it the current sequence
    /// number.
    ///
    /// For a reader that must see the file *as of* a sequence number rather
    /// than near one. A snapshot that sampled the counter and then read the
    /// file would hold a record written in between while reporting a `seq` from
    /// before it — so the client is told it is up to date at N while holding
    /// N+1, and the live broadcast of N+1 arrives on top of the snapshot's copy.
    ///
    /// The lock is the same one `append` holds across its write, so nothing can
    /// land between the number and the read.
    pub(crate) async fn read_at<F, Fut, T>(&self, read: F) -> (Seq, T)
    where
        F: FnOnce(Seq) -> Fut,
        Fut: Future<Output = T>,
    {
        let held = self.seq.lock().await;
        let seq = *held;
        (seq, read(seq).await)
    }

    /// A log whose file already holds `seq` records.
    #[must_use]
    pub(crate) fn at(seq: Seq) -> Self {
        Self {
            seq: Arc::new(Mutex::new(seq)),
        }
    }
}

/// Every topic's counter.
///
/// Sessions are looked up by id and created on demand: a session that has
/// never been written to has no log, and minting one at session creation would
/// mean a second place that has to learn about restore.
#[derive(Debug, Default)]
pub struct Sequences {
    sessions: Mutex<HashMap<SessionId, Arc<SessionLog>>>,
    /// The session list's counter, in memory and reset by a restart.
    ///
    /// An atomic rather than a `SessionLog`: there is no session-list file to
    /// keep in step with, so there is no write to hold a lock across — which is
    /// exactly why the session list is not resumable. `list_sessions` is its
    /// snapshot, and it is complete and cheap, so such a log has not been worth
    /// minting.
    session_list: AtomicU64,
    /// Counts agents' sign-in readings since boot.
    auth: AtomicU64,
}

impl Sequences {
    /// The log for `session_id`, created if this is its first record.
    pub(crate) async fn session(&self, session_id: &str) -> Arc<SessionLog> {
        let mut held = self.sessions.lock().await;
        Arc::clone(
            held.entry(session_id.to_string())
                .or_insert_with(|| Arc::new(SessionLog::default())),
        )
    }

    /// The last sequence number assigned in `session_id`.
    pub(crate) async fn current_of(&self, session_id: &str) -> Seq {
        self.session(session_id).await.current().await
    }

    /// Seeds each session's counter with what its file already holds, so the
    /// next record written is `max + 1`.
    ///
    /// Called once, before the listener opens: a client that connects and
    /// opens a session must not be answered off a counter that has not caught
    /// up with the disk yet — its snapshot would name a `seq` below the records
    /// it holds, and the next record would take a number already in the file.
    pub async fn seed(&self, restored: impl IntoIterator<Item = (SessionId, Seq)>) {
        let mut held = self.sessions.lock().await;
        for (session_id, seq) in restored {
            held.insert(session_id, Arc::new(SessionLog::at(seq)));
        }
    }

    /// Takes the session list's next sequence number.
    pub(crate) fn next_session_list(&self) -> Seq {
        self.session_list.fetch_add(1, Ordering::SeqCst) + 1
    }

    /// The session list's current sequence number.
    pub(crate) fn session_list(&self) -> Seq {
        self.session_list.load(Ordering::SeqCst)
    }

    pub(crate) fn next_auth(&self) -> Seq {
        self.auth.fetch_add(1, Ordering::SeqCst) + 1
    }

    pub(crate) fn auth(&self) -> Seq {
        self.auth.load(Ordering::SeqCst)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::{Sequences, SessionLog};

    async fn append(log: &SessionLog, written: bool) -> Option<u64> {
        log.append(1, || true, move |_| written, |_| {}).await
    }

    #[tokio::test]
    async fn a_session_log_hands_out_ascending_numbers_from_one() {
        let sequences = Sequences::default();
        let log = sequences.session("abc").await;

        assert_eq!(log.current().await, 0, "nothing written is before record 1");
        assert_eq!(append(&log, true).await, Some(1));
        assert_eq!(append(&log, true).await, Some(2));
        assert_eq!(log.current().await, 2);
    }

    /// The number a concurrent writer sees must be the one its own write lands
    /// under — the property the closure shape exists to enforce.
    #[tokio::test]
    async fn concurrent_appends_land_in_the_order_they_were_numbered() {
        let sequences = Arc::new(Sequences::default());
        let log = sequences.session("abc").await;
        let landed = Arc::new(std::sync::Mutex::new(Vec::new()));

        let mut writers = Vec::new();
        for _ in 0..32 {
            let log = Arc::clone(&log);
            let landed = Arc::clone(&landed);
            writers.push(tokio::spawn(async move {
                let write = move |seq| {
                    landed.lock().expect("unpoisoned").push(seq);
                    true
                };
                log.append(1, || true, write, |_| {}).await
            }));
        }
        for writer in writers {
            writer.await.expect("the writer completes");
        }

        let landed = landed.lock().expect("unpoisoned").clone();
        assert_eq!(landed, (1..=32).collect::<Vec<_>>());
    }

    /// A seeded session continues its file's numbering rather than starting a
    /// second run of it — the property that keeps a `seq` naming one record
    /// across a restart.
    #[tokio::test]
    async fn a_seeded_session_continues_past_what_its_file_held() {
        let sequences = Sequences::default();
        sequences.seed([("abc".to_string(), 9)]).await;
        let log = sequences.session("abc").await;

        assert_eq!(log.current().await, 9);
        assert_eq!(append(&log, true).await, Some(10));
    }

    /// A write that failed leaves the counter where it was, so no ordinal is
    /// spent on a line the file does not hold.
    #[tokio::test]
    async fn a_failed_write_consumes_no_ordinal() {
        let sequences = Sequences::default();
        let log = sequences.session("abc").await;

        assert_eq!(append(&log, true).await, Some(1));
        assert_eq!(append(&log, false).await, None);
        assert_eq!(log.current().await, 1);
        assert_eq!(append(&log, true).await, Some(2));
    }

    #[tokio::test]
    async fn sessions_have_their_own_counters_and_the_session_list_has_its_own() {
        let sequences = Sequences::default();
        let one = sequences.session("one").await;
        let two = sequences.session("two").await;

        assert_eq!(append(&one, true).await, Some(1));
        assert_eq!(append(&one, true).await, Some(2));
        assert_eq!(append(&two, true).await, Some(1));

        assert_eq!(sequences.session_list(), 0);
        assert_eq!(sequences.next_session_list(), 1);
        assert_eq!(sequences.next_session_list(), 2);
        assert_eq!(sequences.session_list(), 2);
    }

    /// Asking twice hands back the same log, not a second counter that would
    /// restart the session's numbering.
    #[tokio::test]
    async fn a_session_log_is_looked_up_not_re_minted() {
        let sequences = Sequences::default();
        assert_eq!(
            append(&*sequences.session("abc").await, true).await,
            Some(1)
        );
        assert_eq!(
            append(&*sequences.session("abc").await, true).await,
            Some(2)
        );
    }
}
