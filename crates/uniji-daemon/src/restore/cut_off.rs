//! Closing what a restart cut off: a turn left open, or background work a
//! cleanly ended turn left running.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use uniji_protocol::entry::{BodyPatch, EntryBody, TranscriptEntry, TurnEndBody};
use uniji_protocol::{prompt::STOP_CANCELLED, session::SessionId};

use super::{Replay, Standing, replay};
use crate::sequence::SessionLog;
use crate::state::SharedState;
use crate::transcript::{Record, write_record};

/// What a restart may have cut off in a session's transcript.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Left {
    /// The last turn has no end.
    OpenTurn,
    /// The last turn ended cleanly with calls still running.
    BackgroundWork,
}

/// A transcript a restart may have cut off, and what it left.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CutOff {
    pub(crate) path: PathBuf,
    pub(crate) left: Left,
}

/// The sessions whose last turn may have been cut off.
pub type Unsettled = HashMap<SessionId, CutOff>;

/// Closes the cut-off turns of `unsettled` as cancelled, each record numbered
/// by its session's counter like any other write.
pub(crate) async fn settle_restored(state: &SharedState, unsettled: Unsettled) {
    for (session_id, cut) in unsettled {
        crate::archive_tool::disarm(state, &session_id).await;
        let log = state.sequences.session(&session_id).await;
        close_cut_off(&log, &cut.path, || !state.is_deleted(&session_id)).await;
    }
}

/// Reads without sealing: `write_record` repairs a torn tail under the log's lock.
pub(super) async fn close_cut_off(log: &SessionLog, path: &Path, open: impl Fn() -> bool) {
    let contents = match tokio::fs::read_to_string(path).await {
        Ok(contents) => contents,
        Err(err) => {
            tracing::warn!(path = %path.display(), %err, "left a cut-off turn open");
            return;
        }
    };
    let Some(Replay { entries, .. }) = replay(&contents, &path.display().to_string()) else {
        return;
    };
    let records = closing_records(&entries);
    if records.as_ref().is_ok_and(Vec::is_empty) {
        return;
    }
    // One batch: a settlement cut short after its patches would leave a clean end
    // with nothing live, which no later boot reads as cut off.
    if write_record(log, path, records, open, |_| {})
        .await
        .is_none()
    {
        tracing::warn!(path = %path.display(), "left a cut-off turn open");
    }
}

const CLEAN_STOP: &str = "end_turn";

pub(super) fn cut_off_in(
    standing: &Standing,
    transcript: &[TranscriptEntry],
    path: &Path,
) -> Option<CutOff> {
    // A close released the agent on purpose, and an older shape may predate turn ends.
    if standing.archived_at.is_some() || !standing.tail_is_current {
        return None;
    }
    cut_off(transcript).map(|left| CutOff {
        path: path.to_path_buf(),
        left,
    })
}

/// What [`closing_records`] would close, if anything.
pub(super) fn cut_off(transcript: &[TranscriptEntry]) -> Option<Left> {
    match transcript.last().map(|last| &last.body) {
        Some(EntryBody::TurnEnd(end)) if end.stop_reason == CLEAN_STOP => {
            let live = !uniji_server::turn::cancel_live_calls(transcript).is_empty();
            live.then_some(Left::BackgroundWork)
        }
        None | Some(EntryBody::TurnEnd(_)) => None,
        Some(_) => Some(Left::OpenTurn),
    }
}

/// A turn's task dies with the daemon, so a turn still open on disk was cut off,
/// and so was the background work a cleanly ended turn left running. Empty when
/// nothing was.
fn closing_records(transcript: &[TranscriptEntry]) -> serde_json::Result<Vec<Record>> {
    let Some(last) = transcript.last() else {
        return Ok(Vec::new());
    };
    let (settled, turn) = match &last.body {
        EntryBody::TurnEnd(end) if end.stop_reason == CLEAN_STOP => {
            let live = uniji_server::turn::cancel_live_calls(transcript);
            if live.is_empty() {
                return Ok(Vec::new());
            }
            (live, last.turn + 1)
        }
        EntryBody::TurnEnd(_) => return Ok(Vec::new()),
        _ => (uniji_server::turn::cancel_open_calls(transcript), last.turn),
    };
    // Dated by the last activity, so a restart neither lengthens the turn nor lifts its row.
    let at = settled
        .iter()
        .filter_map(|(entry_id, _)| transcript.iter().find(|entry| entry.id == *entry_id))
        .fold(last.recorded_at.max(last.updated_at), |at, entry| {
            at.max(entry.recorded_at).max(entry.updated_at)
        });
    let end = TranscriptEntry {
        id: last.id + 1,
        turn,
        recorded_at: at,
        updated_at: 0,
        body: EntryBody::TurnEnd(TurnEndBody {
            stop_reason: STOP_CANCELLED.to_string(),
        }),
    };
    let updates = settled.iter().filter_map(|(entry_id, next)| {
        let held = transcript.iter().find(|entry| entry.id == *entry_id)?;
        let change = BodyPatch::between(&held.body, next)?;
        Some(Record::update(*entry_id, &change, at))
    });
    Ok(updates.chain([Record::entry(&end)?]).collect())
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;
    use uniji_protocol::entry::{EntryBody, v2};
    use uniji_protocol::prompt::STOP_CANCELLED;
    use uniji_protocol::sequence::Seq;

    use super::super::tests::{header_line, running_call};
    use super::super::{replay, restore_unsettled};
    use super::settle_restored;
    use crate::transcript::read::{ReadRecord, records};
    use crate::transcript::{Record, count_records, persist_record, transcript_file_name};

    #[tokio::test]
    async fn settling_a_cut_off_turn_beside_a_concurrent_write_keeps_every_seq_on_its_line() {
        const WRITES: usize = 40;
        let id = "claude:1:acp-race";
        let dir = tempdir().expect("temp dir");
        let path = dir.path().join(transcript_file_name(id));
        let lines = [header_line(id, 1), running_call(1, 1_700_000_000)];
        tokio::fs::write(&path, lines.join("\n") + "\n")
            .await
            .expect("writes");
        let (restored, unsettled) = restore_unsettled(dir.path()).await;
        let (state, _events) =
            crate::testing::harness_keeping_tokens(dir.path().to_path_buf(), Vec::new());
        state.sequences.seed(restored.sequences.clone()).await;

        let writes = async {
            let mut assigned = Vec::new();
            for n in 0..WRITES {
                let rebound = Record::Rebound {
                    acp_session_id: format!("acp-{n}"),
                    context_lost: None,
                };
                let seq = persist_record(&state, id, rebound).await.expect("written");
                assigned.push((seq, format!("acp-{n}")));
            }
            assigned
        };
        let ((), assigned) = tokio::join!(settle_restored(&state, unsettled), writes);
        let on_disk = tokio::fs::read_to_string(&path).await.expect("reads");

        let mut ended = false;
        let mut found: Vec<(Seq, String)> = Vec::new();
        for read in records(&on_disk) {
            match read.record {
                ReadRecord::Other(Record::Rebound { acp_session_id, .. }) => {
                    found.push((read.seq, acp_session_id));
                }
                ReadRecord::Entry { entry, .. } => {
                    ended |= matches!(&entry.body, EntryBody::TurnEnd(end) if end.stop_reason == STOP_CANCELLED);
                }
                _ => {}
            }
        }
        assert!(ended, "the cut-off turn ended cancelled:\n{on_disk}");
        let replayed = replay(&on_disk, "fixture").expect("has a header");
        let call = replayed.entries.iter().find(|entry| entry.id == 1);
        assert!(
            matches!(
                call.map(|entry| &entry.body),
                Some(EntryBody::ToolCallUpdate(call))
                    if call.status.value() == Some(&v2::ToolCallStatus::Cancelled)
            ),
            "the running call was cancelled: {call:?}"
        );
        assert_eq!(
            found, assigned,
            "each write's seq names the line holding it"
        );
        let counter = state.sequences.session(id).await.current().await;
        assert_eq!(counter, count_records(&on_disk));
    }
}
