use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError, Weak};

/// Lets one caller at a time work on each path; those of other paths do not wait.
pub(crate) struct PathTurns(Mutex<Option<HashMap<PathBuf, Weak<tokio::sync::Mutex<()>>>>>);

impl PathTurns {
    pub(crate) const fn new() -> Self {
        Self(Mutex::new(None))
    }

    pub(crate) async fn take(&self, path: &Path) -> tokio::sync::OwnedMutexGuard<()> {
        let turn = {
            let mut held = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            let held = held.get_or_insert_default();
            held.retain(|_, turn| turn.strong_count() > 0);
            let standing = held.get(path).and_then(Weak::upgrade);
            standing.unwrap_or_else(|| {
                let turn = Arc::default();
                held.insert(path.to_path_buf(), Arc::downgrade(&turn));
                turn
            })
        };
        turn.lock_owned().await
    }
}
