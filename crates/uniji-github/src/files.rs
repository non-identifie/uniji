//! The plugin's files, and what is worked out from several of them.

use std::collections::BTreeMap;
use std::path::Path;

use uniji_config::StoreError;
use uniji_plugins::wire::{ControlInvokedRequest, PublishedItem};
use uniji_protocol::time::now_ms;

use crate::item;
use crate::owners::Owners;
use crate::pull_request::PullRequest;
use crate::sent::Ledger;
use crate::states::{Kept, Readings, Standing};
use crate::switches::{Settings, Switches};

#[derive(Debug, Clone)]
pub(crate) struct Files {
    pub(crate) owners: Owners,
    pub(crate) switches: Switches,
    pub(crate) ledger: Ledger,
    pub(crate) readings: Readings,
}

impl Files {
    pub(crate) fn at(dir: &Path) -> Self {
        Self {
            owners: Owners::at(dir),
            switches: Switches::at(dir),
            ledger: Ledger::at(dir),
            readings: Readings::at(dir),
        }
    }

    pub(crate) fn items(&self) -> Result<Vec<PublishedItem>, StoreError> {
        let settings = self.switches.settings()?;
        Ok(item::published(
            &self.owners.all()?,
            &self.readings.all()?,
            &settings,
        ))
    }

    /// Releases each merged or closed pull request whose session owns another: one that is open,
    /// or one that ended later. One whose merge is still to be sent stays until it is. Drops the
    /// readings of those no session owns.
    pub(crate) fn release_replaced(&self) -> Result<(), StoreError> {
        let settings = self.switches.settings()?;
        let owned = self.owners.all()?;
        self.readings
            .keep(|pull_request| owned.contains_key(pull_request))?;
        let states = self.readings.all()?;
        let mut by_session: BTreeMap<&str, Vec<(&PullRequest, Option<&Kept>)>> = BTreeMap::new();
        for (pull_request, session) in &owned {
            let kept = states.get(pull_request);
            let kept = kept.filter(|kept| kept.standing.is_ended());
            by_session
                .entry(session)
                .or_default()
                .push((pull_request, kept));
        }
        for (session, mut theirs) in by_session {
            theirs.sort_by_key(|(_, ended)| ended.map_or(u64::MAX, |kept| kept.changed_at));
            theirs.pop();
            for (pull_request, ended) in theirs {
                let Some(ended) = ended else { continue };
                if ended.standing == Standing::Merged
                    && self.owes_the_merge(&settings, pull_request, session)?
                {
                    continue;
                }
                if self.owners.release_from(session, pull_request)? {
                    self.ledger.forget(pull_request)?;
                    self.switches.forget(pull_request)?;
                }
            }
        }
        Ok(())
    }

    /// Whether `session` asked to be woken by the merge of `pull_request`, and was not yet.
    pub(crate) fn owes_the_merge(
        &self,
        settings: &Settings,
        pull_request: &PullRequest,
        session: &str,
    ) -> Result<bool, StoreError> {
        Ok(settings.on(pull_request).merge.is_some()
            && self.ledger.owes_the_merge(pull_request, session)?)
    }

    /// Does what a person used a control for, or says why not in a sentence for them. What it
    /// writes is all that is done here: the watch sends.
    pub(crate) fn used(&self, control: &ControlInvokedRequest) -> Result<(), String> {
        let unsaved = |error: StoreError| {
            eprintln!("uniji-github: {error}");
            "The plugin could not save the change.".to_string()
        };
        let session = &control.session_id;
        let owned = self.owners.all().map_err(unsaved)?;
        let pull_request = owned
            .iter()
            .find(|(pull_request, owner)| {
                *owner == session && item::id(pull_request) == control.item
            })
            .map(|(pull_request, _)| pull_request)
            .ok_or("This session no longer owns the pull request.")?;
        let states = self.readings.all().map_err(unsaved)?;
        let kept = states.get(pull_request);
        if kept.is_some_and(|kept| kept.standing.is_ended()) {
            return Err("The pull request is merged or closed.".to_string());
        }
        if control.control == item::SEND {
            if !kept.is_some_and(|kept| kept.is_failing) {
                return Err("No check fails any more.".to_string());
            }
            let ledger = &self.ledger;
            return ledger.ask(pull_request, session, now_ms()).map_err(unsaved);
        }
        let on = control.value.as_ref().and_then(serde_json::Value::as_bool);
        let (Some(kind), Some(on)) = (item::kind(&control.control), on) else {
            return Err("The plugin has no such control.".to_string());
        };
        self.switches
            .set(pull_request, kind, on, now_ms())
            .map_err(unsaved)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reading::{Checks, Glance, Merge, Reading, State};

    const SESSION: &str = "claude:1";

    fn pull(number: u64) -> PullRequest {
        format!("https://github.com/o/r/pull/{number}")
            .parse()
            .expect("a pull request")
    }

    /// The files of a session that owns the pull requests numbered in `owned`, each with a failing
    /// check and, unless it is open, when it was merged.
    fn owning(owned: &[(u64, Option<u64>)]) -> (tempfile::TempDir, Files) {
        let dir = tempfile::tempdir().expect("a directory");
        let files = Files::at(dir.path());
        for (number, ended_at) in owned {
            files.owners.claim(SESSION, pull(*number)).expect("claims");
            let reading = Reading {
                reader: "ann".to_string(),
                state: ended_at.map_or(State::Open, |_| State::Merged),
                merge: Merge::Mergeable,
                base: "main".to_string(),
                head: "h".to_string(),
                from_fork: false,
                failing: Vec::new(),
                comments: Vec::new(),
            };
            let glance = Glance {
                ended_at: *ended_at,
                checks: Checks {
                    failed: vec!["test".to_string()],
                    ..Checks::default()
                },
                ..Glance::default()
            };
            files
                .readings
                .record(&pull(*number), &reading, &glance, 100)
                .expect("records");
        }
        (dir, files)
    }

    #[test]
    fn an_ended_pull_request_stays_until_its_session_owns_an_open_one_or_a_later_end() {
        for (owned, stay) in [
            (vec![(1, Some(5))], vec![1]),
            (vec![(1, Some(5)), (2, Some(7)), (3, Some(6))], vec![2]),
            (vec![(1, Some(7)), (2, Some(5))], vec![1]),
            (vec![(1, Some(7)), (2, None), (3, None)], vec![2, 3]),
        ] {
            let (_dir, files) = owning(&owned);
            files.release_replaced().expect("releases");
            let held: Vec<PullRequest> = files.owners.all().expect("reads").into_keys().collect();
            let stay: Vec<PullRequest> = stay.into_iter().map(pull).collect();
            assert_eq!(held, stay, "{owned:?}");
        }
    }

    #[test]
    fn a_merge_still_to_be_sent_keeps_its_pull_request() {
        let (_dir, files) = owning(&[(1, Some(5)), (2, None)]);
        files.switches.set_merge(&pull(1), true, 1).expect("on");
        files.release_replaced().expect("releases");
        assert_eq!(files.owners.all().expect("reads").len(), 2);
        let sent = files.ledger.of(&pull(1), SESSION).expect("reads");
        let mut told = sent.clone();
        told.merged = true;
        assert!(files.ledger.replace(&pull(1), &sent, &told).expect("tells"));
        files.release_replaced().expect("releases");
        let held: Vec<PullRequest> = files.owners.all().expect("reads").into_keys().collect();
        assert_eq!(held, [pull(2)]);
    }

    #[test]
    fn a_control_used_as_the_pull_request_ends_is_refused() {
        let (_dir, files) = owning(&[(1, Some(5))]);
        for (control, value) in [(item::SEND, None), (item::COMMENTS, Some(false))] {
            let used = files.used(&ControlInvokedRequest {
                session_id: SESSION.to_string(),
                item: item::id(&pull(1)),
                control: control.to_string(),
                value: value.map(Into::into),
            });
            let said = "The pull request is merged or closed.".to_string();
            assert_eq!(used, Err(said), "{control}");
        }
        assert!(files.ledger.asked().expect("reads").is_empty());
    }
}
