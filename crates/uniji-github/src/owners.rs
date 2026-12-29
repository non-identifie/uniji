//! Which session owns each pull request, in the plugin's own file.

use std::collections::BTreeMap;
use std::path::Path;

use uniji_config::{Store, StoreError};

use crate::pull_request::PullRequest;

/// Each owned pull request, with its session's id.
pub(crate) type Held = BTreeMap<PullRequest, String>;

/// The record: at most one session, by its id, for each pull request.
#[derive(Debug, Clone)]
pub struct Owners {
    store: Store<Held>,
}

impl Owners {
    /// The record of the plugin that keeps its files in `dir`.
    #[must_use]
    pub fn at(dir: &Path) -> Self {
        Self {
            store: Store::at(
                dir.join("pull-requests.json"),
                "pull-requests.lock",
                "pull request",
            ),
        }
    }

    /// Every owned pull request, with its session.
    ///
    /// # Errors
    ///
    /// When the file cannot be read.
    pub fn all(&self) -> Result<BTreeMap<PullRequest, String>, StoreError> {
        self.store.all()
    }

    /// Records the pull requests `session` was seen opening. One that has an owner keeps it: a
    /// pull request just opened has none, so what was seen was another's.
    ///
    /// # Errors
    ///
    /// When the file cannot be read or written.
    pub fn found(&self, session: &str, opened: Vec<PullRequest>) -> Result<(), StoreError> {
        self.store.update(|held| {
            let before = held.len();
            for pull_request in opened {
                held.entry(pull_request)
                    .or_insert_with(|| session.to_string());
            }
            held.len() > before
        })?;
        Ok(())
    }

    /// Gives `pull_request` to `session`, and returns the session that had it.
    ///
    /// # Errors
    ///
    /// When the file cannot be read or written.
    pub fn claim(
        &self,
        session: &str,
        pull_request: PullRequest,
    ) -> Result<Option<String>, StoreError> {
        let mut had = None;
        self.store.update(|held| {
            had = held.insert(pull_request, session.to_string());
            had.as_deref() != Some(session)
        })?;
        Ok(had)
    }

    /// Ends the ownership of `pull_request`, and returns the session that had it.
    ///
    /// # Errors
    ///
    /// When the file cannot be read or written.
    pub fn release(&self, pull_request: &PullRequest) -> Result<Option<String>, StoreError> {
        let mut had = None;
        self.store.update(|held| {
            had = held.remove(pull_request);
            had.is_some()
        })?;
        Ok(had)
    }

    /// Ends the ownership of `pull_request` if it is still `session`'s, and says whether it was.
    pub(crate) fn release_from(
        &self,
        session: &str,
        pull_request: &PullRequest,
    ) -> Result<bool, StoreError> {
        self.store.update(|held| {
            let is_owner = held.get(pull_request).is_some_and(|owner| owner == session);
            if is_owner {
                held.remove(pull_request);
            }
            is_owner
        })
    }

    /// Ends every ownership of the sessions `ended` names.
    ///
    /// # Errors
    ///
    /// When the file cannot be read or written.
    pub fn release_sessions(&self, ended: &[&str]) -> Result<(), StoreError> {
        let owns = |session: &String| ended.contains(&session.as_str());
        if !self.all()?.values().any(owns) {
            return Ok(());
        }
        self.store.update(|held| {
            let before = held.len();
            held.retain(|_, session| !owns(session));
            held.len() < before
        })?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pull(number: u64) -> PullRequest {
        format!("https://github.com/o/r/pull/{number}")
            .parse()
            .expect("a pull request")
    }

    fn owners() -> (tempfile::TempDir, Owners) {
        let dir = tempfile::tempdir().expect("a directory");
        let owners = Owners::at(&dir.path().join("github"));
        (dir, owners)
    }

    #[test]
    fn one_session_owns_several() {
        let (_dir, owners) = owners();
        owners.found("a", vec![pull(1), pull(2)]).expect("records");
        let held = owners.all().expect("reads");
        assert_eq!(
            held,
            Held::from([(pull(1), "a".into()), (pull(2), "a".into())])
        );
    }

    #[test]
    fn a_claim_moves_the_pull_request_and_says_who_had_it() {
        let (_dir, owners) = owners();
        assert_eq!(owners.claim("a", pull(1)).expect("claims"), None);
        let had = owners.claim("b", pull(1)).expect("claims");
        assert_eq!(had.as_deref(), Some("a"));
        let held = owners.all().expect("reads");
        assert_eq!(held, Held::from([(pull(1), "b".into())]));
    }

    #[test]
    fn a_sighting_never_takes_an_owned_pull_request() {
        let (_dir, owners) = owners();
        owners.claim("a", pull(1)).expect("claims");
        owners.found("b", vec![pull(1), pull(2)]).expect("records");
        let held = owners.all().expect("reads");
        assert_eq!(
            held,
            Held::from([(pull(1), "a".into()), (pull(2), "b".into())])
        );
    }

    #[test]
    fn an_ended_session_owns_nothing_and_the_others_keep_theirs() {
        let (_dir, owners) = owners();
        owners.found("a", vec![pull(1), pull(2)]).expect("records");
        owners.found("b", vec![pull(3)]).expect("records");
        owners.release_sessions(&["a", "c"]).expect("releases");
        let held = owners.all().expect("reads");
        assert_eq!(held, Held::from([(pull(3), "b".into())]));
    }

    #[test]
    fn a_release_says_who_had_it() {
        let (_dir, owners) = owners();
        owners.claim("a", pull(1)).expect("claims");
        let had = owners.release(&pull(1)).expect("releases");
        assert_eq!(had.as_deref(), Some("a"));
        assert_eq!(owners.release(&pull(1)).expect("reads"), None);
    }
}
