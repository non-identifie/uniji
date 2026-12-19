//! Finding the transcripts to restore, and reading each with a torn tail sealed.

use std::path::{Path, PathBuf};

use tokio::io::AsyncWriteExt;

/// The directory's transcripts, in the order it lists them. `None` when it
/// cannot be read.
pub(super) async fn transcript_paths(sessions_dir: &Path) -> Option<Vec<PathBuf>> {
    let mut dir = sessions_dir_entries(sessions_dir).await?;
    let mut paths = Vec::new();
    loop {
        let next = dir
            .next_entry()
            .await
            .map(|item| item.map(|item| item.path()));
        if !gather(&mut paths, next, sessions_dir) {
            return Some(paths);
        }
    }
}

/// Keeps `next` when it is a transcript, and whether the listing goes on.
fn gather(paths: &mut Vec<PathBuf>, next: std::io::Result<Option<PathBuf>>, dir: &Path) -> bool {
    match next {
        Ok(Some(path)) => {
            if path.extension().is_some_and(|ext| ext == "jsonl") {
                paths.push(path);
            }
            true
        }
        Ok(None) => false,
        Err(err) => {
            tracing::error!(dir = %dir.display(), %err, found = paths.len(), "the sessions directory could not be listed to the end; the sessions after this point are not restored");
            false
        }
    }
}

async fn sessions_dir_entries(sessions_dir: &Path) -> Option<tokio::fs::ReadDir> {
    tokio::fs::read_dir(sessions_dir)
        .await
        .inspect_err(|err| {
            tracing::info!(dir = %sessions_dir.display(), %err, "no sessions to restore");
        })
        .ok()
}

pub(super) async fn read_sealed(path: &Path) -> Option<String> {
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
    let sealed = async {
        let mut file = tokio::fs::OpenOptions::new()
            .append(true)
            .open(path)
            .await?;
        file.write_all(b"\n").await?;
        file.flush().await
    };
    match sealed.await {
        Ok(()) => tracing::warn!(path = %path.display(), "sealed a transcript torn mid-write"),
        Err(err) => {
            tracing::warn!(path = %path.display(), %err, "could not seal a transcript torn mid-write; its next append seals it");
        }
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt as _;
    use std::path::{Path, PathBuf};

    use crate::log_capture::Captured;

    #[test]
    fn a_listing_that_fails_part_way_is_logged_as_incomplete() {
        let (log, _guard) = Captured::start();
        let mut paths = vec![PathBuf::from("/s/a.jsonl")];

        let goes_on = super::gather(
            &mut paths,
            Err(std::io::Error::other("EIO")),
            Path::new("/s"),
        );

        assert!(!goes_on);
        assert_eq!(paths, [PathBuf::from("/s/a.jsonl")]);
        assert!(
            log.text().contains("could not be listed to the end"),
            "{}",
            log.text()
        );
    }

    #[tokio::test]
    async fn a_torn_tail_that_cannot_be_sealed_is_logged() {
        let (log, _guard) = Captured::start();
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("torn.jsonl");
        std::fs::write(&path, "{\"kind\":\"reb").expect("writes");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o400)).expect("chmod");

        let read = super::read_sealed(&path).await;

        assert!(read.is_some(), "the contents are still read");
        assert!(log.text().contains("could not seal"), "{}", log.text());
    }
}
