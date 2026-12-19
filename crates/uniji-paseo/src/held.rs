//! Whole files read through Paseo, kept so a later read of the same path does
//! not cross the relay again.

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub(crate) struct HeldFiles {
    budget: usize,
    used: usize,
    /// Least recently read first.
    files: VecDeque<(PathBuf, Arc<[u8]>)>,
}

impl HeldFiles {
    pub(crate) const fn new(budget: usize) -> Self {
        Self {
            budget,
            used: 0,
            files: VecDeque::new(),
        }
    }

    pub(crate) fn get(&mut self, path: &Path) -> Option<Arc<[u8]>> {
        let at = self.files.iter().position(|(held, _)| held == path)?;
        let file = self.files.remove(at)?;
        let bytes = Arc::clone(&file.1);
        self.files.push_back(file);
        Some(bytes)
    }

    pub(crate) fn hold(&mut self, path: &Path, bytes: Arc<[u8]>) {
        self.release(path);
        if bytes.len() > self.budget {
            return;
        }
        while self.used + bytes.len() > self.budget {
            self.forget(0);
        }
        self.used += bytes.len();
        self.files.push_back((path.to_path_buf(), bytes));
    }

    pub(crate) fn release(&mut self, path: &Path) {
        if let Some(at) = self.files.iter().position(|(held, _)| held == path) {
            self.forget(at);
        }
    }

    fn forget(&mut self, at: usize) {
        if let Some((_, bytes)) = self.files.remove(at) {
            self.used -= bytes.len();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bytes(length: usize) -> Arc<[u8]> {
        vec![0; length].into()
    }

    fn held(files: &mut HeldFiles, path: &str) -> bool {
        files.get(Path::new(path)).is_some()
    }

    #[test]
    fn a_held_file_is_returned_whole() {
        let mut files = HeldFiles::new(10);
        files.hold(Path::new("/a"), b"abc".as_slice().into());
        assert_eq!(files.get(Path::new("/a")).as_deref(), Some(&b"abc"[..]));
        assert!(!held(&mut files, "/b"));
    }

    #[test]
    fn the_least_recently_read_file_goes_first() {
        let mut files = HeldFiles::new(10);
        files.hold(Path::new("/a"), bytes(4));
        files.hold(Path::new("/b"), bytes(4));
        assert!(held(&mut files, "/a"));

        files.hold(Path::new("/c"), bytes(4));

        assert!(held(&mut files, "/a"));
        assert!(!held(&mut files, "/b"));
        assert!(held(&mut files, "/c"));
    }

    #[test]
    fn a_file_over_the_budget_is_not_held_and_evicts_nothing() {
        let mut files = HeldFiles::new(10);
        files.hold(Path::new("/a"), bytes(4));

        files.hold(Path::new("/big"), bytes(11));

        assert!(!held(&mut files, "/big"));
        assert!(held(&mut files, "/a"));
    }

    #[test]
    fn holding_a_path_again_replaces_it_within_the_budget() {
        let mut files = HeldFiles::new(10);
        files.hold(Path::new("/a"), bytes(6));
        files.hold(Path::new("/a"), bytes(8));
        files.hold(Path::new("/b"), bytes(2));

        assert_eq!(files.get(Path::new("/a")).map(|bytes| bytes.len()), Some(8));
        assert!(held(&mut files, "/b"));
    }
}
