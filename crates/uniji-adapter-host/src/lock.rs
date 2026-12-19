//! The lock a host holds on its socket path from before it binds until its
//! files are gone, so a successor cannot bind while a predecessor cleans up.

use std::fs::{File, OpenOptions, TryLockError};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Result, bail};

const POLL: Duration = Duration::from_millis(20);

/// Where the lock on a host's socket path lives.
pub(crate) fn lock_path(socket: &Path) -> PathBuf {
    super::suffixed(socket, ".lock")
}

/// An exclusive `flock` on [`lock_path`]. Dropping it removes the file, then
/// releases the lock; a killed holder leaves the file behind, unlocked.
pub(crate) struct PathLock {
    path: PathBuf,
    _file: File,
}

impl PathLock {
    /// Takes the lock on `socket`'s path, waiting up to `wait` for a holder to
    /// release it.
    pub(crate) async fn acquire(socket: &Path, wait: Duration) -> Result<Self> {
        let path = lock_path(socket);
        let deadline = tokio::time::Instant::now() + wait;
        loop {
            if let Some(lock) = Self::try_take(&path)? {
                return Ok(lock);
            }
            if tokio::time::Instant::now() >= deadline {
                bail!("another agent host holds {}", socket.display());
            }
            tokio::time::sleep(POLL).await;
        }
    }

    fn try_take(path: &Path) -> std::io::Result<Option<Self>> {
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(path)?;
        Self::lock_if_named(path, file)
    }

    fn lock_if_named(path: &Path, file: File) -> std::io::Result<Option<Self>> {
        match file.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => return Ok(None),
            Err(TryLockError::Error(err)) => return Err(err),
        }
        // A holder unlinks the file before releasing it, so a lock won on an
        // inode the path no longer names is no lock on the path.
        if !names(path, &file) {
            return Ok(None);
        }
        Ok(Some(Self {
            path: path.to_path_buf(),
            _file: file,
        }))
    }
}

impl Drop for PathLock {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

fn names(path: &Path, file: &File) -> bool {
    match (std::fs::metadata(path), file.metadata()) {
        (Ok(at_path), Ok(held)) => at_path.dev() == held.dev() && at_path.ino() == held.ino(),
        _ => false,
    }
}

/// Removes the lock file a killed host left at `socket`, unless a live host holds it.
pub(crate) fn remove_stale(socket: &Path) {
    drop(PathLock::try_take(&lock_path(socket)));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_held_lock_refuses_a_second_taker_until_dropped() {
        let dir = tempfile::tempdir().expect("tempdir");
        let socket = dir.path().join("h.sock");
        let held = PathLock::acquire(&socket, Duration::ZERO)
            .await
            .expect("the first taker");

        let refused = PathLock::acquire(&socket, POLL * 3).await;
        assert!(refused.is_err(), "a second taker is refused");
        remove_stale(&socket);
        assert!(lock_path(&socket).exists(), "a held lock is not stale");

        drop(held);
        assert!(!lock_path(&socket).exists(), "the holder removes its file");
        PathLock::acquire(&socket, Duration::ZERO)
            .await
            .expect("the path is free again");
    }

    #[tokio::test]
    async fn a_lock_file_nobody_holds_is_taken_and_removed() {
        let dir = tempfile::tempdir().expect("tempdir");
        let socket = dir.path().join("h.sock");
        std::fs::write(lock_path(&socket), "").expect("a stale lock file");

        remove_stale(&socket);

        assert!(!lock_path(&socket).exists());
    }

    #[tokio::test]
    async fn a_lock_won_on_an_unlinked_file_is_refused() {
        let dir = tempfile::tempdir().expect("tempdir");
        let socket = dir.path().join("h.sock");
        let path = lock_path(&socket);
        let stale = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&path)
            .expect("open");
        std::fs::remove_file(&path).expect("unlink");
        std::fs::write(&path, "").expect("a fresh file at the path");

        assert!(
            PathLock::lock_if_named(&path, stale)
                .expect("the lock call")
                .is_none(),
            "a lock on the unlinked inode is refused"
        );
        let lock = PathLock::acquire(&socket, Duration::ZERO)
            .await
            .expect("the path's own file");
        drop(lock);
        assert!(!path.exists());
    }
}
