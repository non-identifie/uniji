//! Where each owned pull request stood at its last good reading, kept across restarts.

use std::collections::BTreeMap;
use std::path::Path;

use serde::{Deserialize, Serialize};
use uniji_config::{Store, StoreError};

use crate::pull_request::PullRequest;
use crate::reading::{Checks, Glance, Merge, Reading, Review, State};

/// Where a pull request stands, in the order one is told before another when several hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Standing {
    Merged,
    Closed,
    Conflict,
    ChecksFailing,
    ChangesRequested,
    ChecksRunning,
    Draft,
    Ready,
    Open,
}

/// What GitHub says of merging it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Merging {
    Free,
    HeldBack,
    Conflicting,
    Unknown,
}

impl Merging {
    fn of(reading: &Reading, glance: &Glance) -> Self {
        match reading.merge {
            Merge::Conflicting => Self::Conflicting,
            Merge::Unknown => Self::Unknown,
            Merge::Mergeable if glance.held_back => Self::HeldBack,
            Merge::Mergeable => Self::Free,
        }
    }
}

impl Standing {
    fn of(state: State, merging: Merging, glance: &Glance) -> Self {
        let checks = &glance.checks;
        match state {
            State::Merged => return Self::Merged,
            State::Closed => return Self::Closed,
            State::Open => {}
        }
        if merging == Merging::Conflicting {
            Self::Conflict
        } else if !checks.failed.is_empty() {
            Self::ChecksFailing
        } else if glance.review == Review::ChangesRequested {
            Self::ChangesRequested
        } else if checks.running > 0 {
            Self::ChecksRunning
        } else if glance.draft {
            Self::Draft
        } else if merging == Merging::Free
            && checks.stopped == 0
            && checks.passed + checks.skipped > 0
        {
            Self::Ready
        } else {
            Self::Open
        }
    }

    pub(crate) fn is_ended(self) -> bool {
        matches!(self, Self::Merged | Self::Closed)
    }
}

/// The last good reading of one pull request, as a person is shown it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Kept {
    pub(crate) standing: Standing,
    /// In Unix epoch milliseconds, as `read_at` is.
    pub(crate) changed_at: u64,
    pub(crate) read_at: u64,
    pub(crate) title: String,
    pub(crate) checks: Option<String>,
    pub(crate) review: String,
    pub(crate) is_failing: bool,
    head: String,
    merging: Merging,
}

impl Kept {
    /// GitHub forgets whether a pull request conflicts each time its base moves, and works it out
    /// again within seconds. Until then the last answer on the same commit stands.
    fn after(before: Option<&Self>, reading: &Reading, glance: &Glance, read_at: u64) -> Self {
        let merging = match (Merging::of(reading, glance), before) {
            (Merging::Unknown, Some(before)) if before.head == reading.head => before.merging,
            (merging, _) => merging,
        };
        let standing = Standing::of(reading.state, merging, glance);
        let changed_at = match before {
            Some(before) if before.standing == standing => before.changed_at,
            _ => glance
                .ended_at
                .filter(|_| standing.is_ended())
                .unwrap_or(read_at),
        };
        Self {
            standing,
            changed_at,
            read_at,
            title: glance.title.clone(),
            checks: in_words(&glance.checks),
            review: match glance.review {
                Review::ChangesRequested => "Changes requested",
                Review::Required => "Required",
                Review::Approved => "Approved",
                Review::NoneYet => "None yet",
            }
            .to_string(),
            is_failing: !glance.checks.failed.is_empty(),
            head: reading.head.clone(),
            merging,
        }
    }
}

/// Such as *1 failed, 6 passed: ci / check*. `None` with no checks.
fn in_words(checks: &Checks) -> Option<String> {
    let counts = [
        (checks.failed.len(), "failed"),
        (checks.running, "running"),
        (checks.passed, "passed"),
        (checks.skipped, "skipped"),
        (checks.stopped, "stopped"),
    ];
    let counts: Vec<String> = counts
        .into_iter()
        .filter(|(count, _)| *count > 0)
        .map(|(count, word)| format!("{count} {word}"))
        .collect();
    let counts = counts.join(", ");
    match &checks.failed[..] {
        _ if counts.is_empty() => None,
        [] => Some(counts),
        failed => Some(format!("{counts}: {}", failed.join(", "))),
    }
}

pub(crate) type States = BTreeMap<PullRequest, Kept>;

/// The file the readings are kept in.
#[derive(Debug, Clone)]
pub(crate) struct Readings {
    store: Store<States>,
}

impl Readings {
    pub(crate) fn at(dir: &Path) -> Self {
        Self {
            store: Store::at(dir.join("states.json"), "states.lock", "states"),
        }
    }

    pub(crate) fn all(&self) -> Result<States, StoreError> {
        self.store.all()
    }

    pub(crate) fn record(
        &self,
        pull_request: &PullRequest,
        reading: &Reading,
        glance: &Glance,
        read_at: u64,
    ) -> Result<(), StoreError> {
        self.store.update(|states| {
            let kept = Kept::after(states.get(pull_request), reading, glance, read_at);
            states.insert(pull_request.clone(), kept);
            true
        })?;
        Ok(())
    }

    /// Drops the readings of the pull requests `is_owned` is false for.
    pub(crate) fn keep(&self, is_owned: impl Fn(&PullRequest) -> bool) -> Result<(), StoreError> {
        if self.all()?.keys().all(&is_owned) {
            return Ok(());
        }
        self.store.update(|states| {
            states.retain(|pull_request, _| is_owned(pull_request));
            true
        })?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reading(merge: Merge, state: State) -> Reading {
        Reading {
            reader: "ann".to_string(),
            state,
            merge,
            base: "main".to_string(),
            head: "h".to_string(),
            from_fork: false,
            failing: Vec::new(),
            comments: Vec::new(),
        }
    }

    fn passed() -> Glance {
        Glance {
            checks: Checks {
                passed: 2,
                ..Checks::default()
            },
            ..Glance::default()
        }
    }

    /// Everything that can be said of an open pull request at once.
    fn everything() -> Glance {
        Glance {
            draft: true,
            review: Review::ChangesRequested,
            checks: Checks {
                failed: vec!["ci / test".to_string()],
                running: 1,
                passed: 1,
                ..Checks::default()
            },
            ..Glance::default()
        }
    }

    #[test]
    fn the_highest_state_that_holds_wins() {
        let no_failure = || {
            let mut glance = everything();
            glance.checks.failed.clear();
            glance
        };
        let no_review = || Glance {
            review: Review::NoneYet,
            ..no_failure()
        };
        let none_running = || {
            let mut glance = no_review();
            glance.checks.running = 0;
            glance
        };
        let held_back = Glance {
            held_back: true,
            ..passed()
        };
        let mut stopped = passed();
        stopped.checks.stopped = 1;
        for (state, merge, glance, expected) in [
            (
                State::Merged,
                Merge::Conflicting,
                everything(),
                Standing::Merged,
            ),
            (
                State::Closed,
                Merge::Conflicting,
                everything(),
                Standing::Closed,
            ),
            (
                State::Open,
                Merge::Conflicting,
                everything(),
                Standing::Conflict,
            ),
            (
                State::Open,
                Merge::Mergeable,
                everything(),
                Standing::ChecksFailing,
            ),
            (
                State::Open,
                Merge::Mergeable,
                no_failure(),
                Standing::ChangesRequested,
            ),
            (
                State::Open,
                Merge::Mergeable,
                no_review(),
                Standing::ChecksRunning,
            ),
            (
                State::Open,
                Merge::Mergeable,
                none_running(),
                Standing::Draft,
            ),
            (State::Open, Merge::Mergeable, passed(), Standing::Ready),
            (
                State::Open,
                Merge::Mergeable,
                Glance::default(),
                Standing::Open,
            ),
            (State::Open, Merge::Mergeable, held_back, Standing::Open),
            (State::Open, Merge::Mergeable, stopped, Standing::Open),
            (State::Open, Merge::Unknown, passed(), Standing::Open),
        ] {
            let kept = Kept::after(None, &reading(merge, state), &glance, 1);
            assert_eq!(kept.standing, expected, "{state:?} {merge:?} {glance:?}");
        }
    }

    #[test]
    fn while_github_works_a_conflict_out_the_last_answer_stands() {
        let of = |merge| reading(merge, State::Open);
        for (merge, expected) in [
            (Merge::Conflicting, Standing::Conflict),
            (Merge::Mergeable, Standing::Ready),
        ] {
            let before = Kept::after(None, &of(merge), &passed(), 1);
            let after = Kept::after(Some(&before), &of(Merge::Unknown), &passed(), 2);
            assert_eq!(after.standing, expected);
            assert_eq!((after.changed_at, after.read_at), (1, 2));
            let pushed = Reading {
                head: "i".to_string(),
                ..of(Merge::Unknown)
            };
            let after = Kept::after(Some(&before), &pushed, &passed(), 2);
            assert_eq!(after.standing, Standing::Open);
        }
    }

    #[test]
    fn a_state_dates_from_when_it_changed_and_an_end_from_github() {
        let open = Kept::after(None, &reading(Merge::Mergeable, State::Open), &passed(), 5);
        let again = reading(Merge::Mergeable, State::Open);
        let open = Kept::after(Some(&open), &again, &passed(), 9);
        assert_eq!((open.changed_at, open.read_at), (5, 9));
        let ended = Glance {
            ended_at: Some(7),
            ..passed()
        };
        let merged = reading(Merge::Unknown, State::Merged);
        let merged = Kept::after(Some(&open), &merged, &ended, 12);
        assert_eq!((merged.changed_at, merged.read_at), (7, 12));
    }

    #[test]
    fn checks_are_counted_and_those_that_failed_are_named() {
        assert_eq!(in_words(&Checks::default()), None);
        assert_eq!(in_words(&passed().checks).as_deref(), Some("2 passed"));
        assert_eq!(
            in_words(&everything().checks).as_deref(),
            Some("1 failed, 1 running, 1 passed: ci / test")
        );
    }
}
