//! What `session/options` answers for `availableCommands`: the latest list each
//! adapter's sessions announced.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use uniji_protocol::entry::v2;

/// Each worktree is a directory of its own, so the record would otherwise grow with every one.
pub(crate) const DIRECTORIES_KEPT: usize = 32;

/// The commands each adapter's sessions announced, kept on disk beside the daemon's state.
#[derive(Debug, Default)]
pub struct CommandRecord {
    lists: Lists,
    path: Option<PathBuf>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Lists {
    /// By adapter, then by `cwd` as written (empty for none), oldest first.
    by_cwd: HashMap<String, Vec<(String, Vec<v2::AvailableCommand>)>>,
    latest: HashMap<String, Vec<v2::AvailableCommand>>,
}

impl CommandRecord {
    /// Reads back what `path` holds; a file that is missing or cannot be read
    /// starts the record empty, and later records still write to it.
    #[must_use]
    pub fn open(path: PathBuf) -> Self {
        let lists = match std::fs::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes).unwrap_or_else(|error| {
                tracing::warn!(path = %path.display(), "commands record unreadable: {error}");
                Lists::default()
            }),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Lists::default(),
            Err(error) => {
                tracing::warn!(path = %path.display(), "commands record unreadable: {error}");
                Lists::default()
            }
        };
        Self {
            lists,
            path: Some(path),
        }
    }

    /// An empty list is ignored: it more often means "not announced yet" than "none".
    pub fn record(&mut self, adapter: &str, cwd: Option<&Path>, commands: &[v2::AvailableCommand]) {
        if commands.is_empty() {
            return;
        }
        let key = cwd_key(cwd);
        let by_cwd = self.lists.by_cwd.entry(adapter.to_string()).or_default();
        if by_cwd
            .last()
            .is_some_and(|(kept_at, kept)| *kept_at == key && kept == commands)
        {
            return;
        }
        by_cwd.retain(|(kept_at, _)| *kept_at != key);
        by_cwd.push((key, commands.to_vec()));
        let excess = by_cwd.len().saturating_sub(DIRECTORIES_KEPT);
        by_cwd.drain(..excess);
        self.lists
            .latest
            .insert(adapter.to_string(), commands.to_vec());
        self.write();
    }

    /// The list announced for `cwd`, else the latest the adapter announced anywhere, else none.
    #[must_use]
    pub fn answer(&self, adapter: &str, cwd: Option<&Path>) -> Vec<v2::AvailableCommand> {
        self.lists
            .by_cwd
            .get(adapter)
            .and_then(|by_cwd| {
                let key = cwd_key(cwd);
                by_cwd
                    .iter()
                    .find_map(|(kept_at, kept)| (*kept_at == key).then_some(kept))
            })
            .or_else(|| self.lists.latest.get(adapter))
            .cloned()
            .unwrap_or_default()
    }

    fn write(&self) {
        let Some(path) = &self.path else { return };
        let written = serde_json::to_vec(&self.lists)
            .map_err(std::io::Error::other)
            .and_then(|bytes| {
                let staged = path.with_extension("json.tmp");
                std::fs::write(&staged, bytes)?;
                std::fs::rename(&staged, path)
            });
        if let Err(error) = written {
            tracing::warn!(path = %path.display(), "commands record not kept: {error}");
        }
    }
}

fn cwd_key(cwd: Option<&Path>) -> String {
    cwd.map(|cwd| cwd.to_string_lossy().into_owned())
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn listed(names: &[&str]) -> Vec<v2::AvailableCommand> {
        names
            .iter()
            .map(|name| v2::AvailableCommand::Command(v2::Command::new(*name, "does it")))
            .collect()
    }

    #[test]
    fn a_record_answers_its_directory() {
        let mut record = CommandRecord::default();
        record.record("claude", Some(Path::new("/a")), &listed(&["compact"]));
        record.record("claude", Some(Path::new("/b")), &listed(&["review"]));
        assert_eq!(
            record.answer("claude", Some(Path::new("/a"))),
            listed(&["compact"])
        );
    }

    #[test]
    fn another_directory_answers_the_adapters_latest() {
        let mut record = CommandRecord::default();
        record.record("claude", Some(Path::new("/a")), &listed(&["compact"]));
        record.record("claude", Some(Path::new("/b")), &listed(&["review"]));
        assert_eq!(
            record.answer("claude", Some(Path::new("/c"))),
            listed(&["review"])
        );
        assert_eq!(record.answer("claude", None), listed(&["review"]));
    }

    #[test]
    fn an_empty_list_never_replaces_a_record() {
        let mut record = CommandRecord::default();
        record.record("claude", Some(Path::new("/a")), &listed(&["compact"]));
        record.record("claude", Some(Path::new("/a")), &[]);
        assert_eq!(
            record.answer("claude", Some(Path::new("/a"))),
            listed(&["compact"])
        );
    }

    #[test]
    fn a_newer_list_replaces_the_older() {
        let mut record = CommandRecord::default();
        record.record("claude", Some(Path::new("/a")), &listed(&["compact"]));
        record.record(
            "claude",
            Some(Path::new("/a")),
            &listed(&["compact", "init"]),
        );
        assert_eq!(
            record.answer("claude", Some(Path::new("/a"))),
            listed(&["compact", "init"])
        );
    }

    #[test]
    fn an_adapter_never_recorded_answers_empty() {
        let mut record = CommandRecord::default();
        record.record("claude", Some(Path::new("/a")), &listed(&["compact"]));
        assert_eq!(record.answer("codex", Some(Path::new("/a"))), Vec::new());
    }

    #[test]
    fn a_record_keeps_only_the_most_recent_directories_per_adapter() {
        let mut record = CommandRecord::default();
        record.record("claude", Some(Path::new("/first")), &listed(&["first"]));
        for n in 0..DIRECTORIES_KEPT {
            record.record(
                "claude",
                Some(Path::new(&format!("/d{n}"))),
                &listed(&["later"]),
            );
        }
        assert_eq!(
            record.answer("claude", Some(Path::new("/first"))),
            listed(&["later"])
        );
        assert_eq!(
            record.answer("claude", Some(Path::new("/d0"))),
            listed(&["later"])
        );
    }

    #[test]
    fn a_reopened_file_answers_what_was_recorded() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("commands.json");
        CommandRecord::open(path.clone()).record(
            "claude",
            Some(Path::new("/a")),
            &listed(&["compact"]),
        );
        let reopened = CommandRecord::open(path);
        assert_eq!(
            reopened.answer("claude", Some(Path::new("/a"))),
            listed(&["compact"])
        );
        assert_eq!(
            reopened.answer("claude", Some(Path::new("/z"))),
            listed(&["compact"])
        );
    }

    #[test]
    fn a_corrupt_file_opens_empty() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("commands.json");
        std::fs::write(&path, "not json").expect("written");
        let mut record = CommandRecord::open(path.clone());
        assert_eq!(record.answer("claude", None), Vec::new());
        record.record("claude", None, &listed(&["compact"]));
        let written = std::fs::read_to_string(&path).expect("read");
        assert!(serde_json::from_str::<serde_json::Value>(&written).is_ok());
    }
}
