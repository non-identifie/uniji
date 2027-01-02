//! Writing a session file: the one append of its records.

use std::io::{Read as _, Seek as _, SeekFrom, Write as _};
use std::path::Path;

use uniji_protocol::sequence::Seq;

use super::Record;
use crate::sequence::SessionLog;

/// The one append to a session file: `records` as one line each, numbered by
/// `log` and written together under its lock, so a seq and its line's ordinal
/// cannot disagree and a batch lands whole or not at all.
///
/// `open` is asked under the lock whether the file may still be written;
/// `landed` runs under it too, with the last record's seq when the lines were
/// written and `None` when not.
pub(crate) async fn write_record(
    log: &SessionLog,
    path: &Path,
    records: serde_json::Result<Vec<Record>>,
    open: impl FnOnce() -> bool,
    landed: impl FnOnce(Option<Seq>),
) -> Option<Seq> {
    let Ok((count, lines)) = records.and_then(|records| lines_of(&records)) else {
        landed(None);
        return None;
    };
    let path = path.to_path_buf();
    let write = move |_| append_or_log(&path, &lines);
    log.append(count, open, write, landed).await
}

fn lines_of(records: &[Record]) -> serde_json::Result<(Seq, String)> {
    let mut lines = String::new();
    for record in records {
        lines.push_str(&serde_json::to_string(record)?);
        lines.push('\n');
    }
    Ok((records.len() as Seq, lines))
}

fn append_or_log(path: &Path, lines: &str) -> bool {
    append_sealed(path, lines)
        .inspect_err(|err| {
            tracing::error!(path = %path.display(), %err, "a transcript record was not written");
        })
        .is_ok()
}

/// Terminates a line a crash tore before appending, as `restore` does at boot:
/// that seal is best effort, and a record written onto the fragment is lost with it.
fn append_sealed(path: &Path, lines: &str) -> std::io::Result<()> {
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .read(true)
        .append(true)
        .open(path)?;
    let mut len = file.metadata()?.len();
    if len > 0 {
        let mut last = [0u8; 1];
        file.seek(SeekFrom::End(-1))?;
        file.read_exact(&mut last)?;
        if last[0] != b'\n' {
            file.write_all(b"\n")?;
            len += 1;
        }
    }
    // A batch lands whole: a failed write may still have left a prefix of it.
    file.write_all(lines.as_bytes()).inspect_err(|_| {
        let _ = file.set_len(len);
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tempfile::tempdir;
    use uniji_protocol::event::Event;

    use super::write_record;
    use crate::sequence::SessionLog;
    use crate::session_file::read::{ReadRecord, records};
    use crate::session_file::{Record, Transcript, record_entry, transcript_file_name};
    use crate::testing::{failing_runner, harness_at, user_text};

    #[test]
    fn an_append_that_fails_is_logged() {
        let (log, _guard) = crate::log_capture::Captured::start();
        let dir = tempdir().expect("temp dir");

        assert!(!super::append_or_log(dir.path(), "{}\n"));
        assert!(log.text().contains("was not written"), "{}", log.text());
    }

    #[tokio::test]
    async fn a_write_onto_a_torn_line_seals_it_first() {
        let dir = tempdir().expect("temp dir");
        let path = dir.path().join("torn.jsonl");
        tokio::fs::write(&path, r#"{"kind":"rebound","acpSess"#)
            .await
            .expect("writes");
        let log = SessionLog::at(1);
        let rebound = Record::Rebound {
            acp_session_id: "acp-2".to_string(),
            context_lost: None,
        };

        let seq = write_record(&log, &path, Ok(vec![rebound]), || true, |_| {}).await;

        assert_eq!(seq, Some(2));
        let on_disk = tokio::fs::read_to_string(&path).await.expect("reads");
        let last = records(&on_disk).last().expect("a record");
        assert_eq!(last.line, 2);
        assert!(matches!(
            last.record,
            ReadRecord::Other(Record::Rebound { acp_session_id, .. }) if acp_session_id == "acp-2"
        ));
    }

    #[tokio::test]
    async fn an_entry_whose_append_failed_is_published_without_a_seq() {
        let dir = tempdir().expect("a temp sessions dir");
        let (state, mut events) = harness_at(
            dir.path().to_path_buf(),
            vec![("stub".to_string(), failing_runner())],
        );
        let session_id = "stub:unopenable";
        let path = dir.path().join(transcript_file_name(session_id));
        // A directory, not a read-only file: root appends to a 0444 file regardless.
        std::fs::create_dir(&path).expect("a directory takes the file's place");
        let transcript = Arc::new(Transcript::held(Vec::new()));

        record_entry(&state, session_id, &transcript, user_text("lost")).await;

        let published = std::iter::from_fn(|| events.try_recv().ok())
            .find(|sent| matches!(sent.event, Event::TranscriptEntry(_)))
            .expect("the entry is still published");
        assert_eq!(published.seq, None, "no line holds it, so no seq names it");
        assert!(path.is_dir(), "nothing replaced the directory");
    }
}
