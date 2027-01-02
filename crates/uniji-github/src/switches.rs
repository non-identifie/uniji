//! What the watch is turned on for: everything, but for what is kept here.

use std::collections::BTreeMap;
use std::path::Path;

use serde::{Deserialize, Serialize};
use uniji_config::{Store, StoreError};
use uniji_protocol::time::now_ms;

use crate::pull_request::PullRequest;

/// What wakes a session, each with a switch of its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, clap::ValueEnum)]
#[non_exhaustive]
pub enum Kind {
    /// Failing checks, and conflicts with the base branch.
    Checks,
    /// Comments and reviews.
    Comments,
}

impl Kind {
    pub(crate) const ALL: [Self; 2] = [Self::Checks, Self::Comments];

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Checks => "checks",
            Self::Comments => "comments",
        }
    }
}

/// When what is on by default was turned on: at the watch's first start, which may be yet to come.
const BY_DEFAULT: u64 = 0;

/// One setting, and when it was made, in Unix epoch milliseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct Turned {
    on: bool,
    at: u64,
}

/// What a kind with no setting reads as.
const ON_BY_DEFAULT: Turned = Turned {
    on: true,
    at: BY_DEFAULT,
};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
struct Switch {
    #[serde(skip_serializing_if = "Option::is_none")]
    checks: Option<Turned>,
    #[serde(skip_serializing_if = "Option::is_none")]
    comments: Option<Turned>,
    /// Off unless a pull request's own setting turns it on.
    #[serde(skip_serializing_if = "Option::is_none")]
    merge: Option<Turned>,
}

impl Switch {
    fn of(&mut self, kind: Kind) -> &mut Option<Turned> {
        match kind {
            Kind::Checks => &mut self.checks,
            Kind::Comments => &mut self.comments,
        }
    }
}

/// The settings: one for every pull request, and those that differ from it. A kind with no setting
/// is on.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub(crate) struct Settings {
    all: Switch,
    pull_requests: BTreeMap<PullRequest, Switch>,
}

/// What is on for one pull request: since when, for each kind.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct On {
    pub(crate) checks: Option<u64>,
    pub(crate) comments: Option<u64>,
    pub(crate) merge: Option<u64>,
}

impl On {
    pub(crate) fn nothing(self) -> bool {
        self == Self::default()
    }

    pub(crate) fn kinds(self) -> Vec<&'static str> {
        [
            (self.checks, Kind::Checks.as_str()),
            (self.comments, Kind::Comments.as_str()),
            (self.merge, "merge"),
        ]
        .into_iter()
        .filter_map(|(on, kind)| on.map(|_| kind))
        .collect()
    }
}

impl Settings {
    /// Fills in what is on by default, for `date` to date.
    fn complete(&mut self) {
        for kind in Kind::ALL {
            self.all.of(kind).get_or_insert(ON_BY_DEFAULT);
        }
    }

    /// Dates what is on by default from `since`.
    fn date(&mut self, since: u64) {
        let own = self.pull_requests.values_mut();
        for switch in own.chain([&mut self.all]) {
            for turned in [&mut switch.checks, &mut switch.comments] {
                if let Some(turned) = turned.as_mut().filter(|held| held.at == BY_DEFAULT) {
                    turned.at = since;
                }
            }
        }
    }

    /// What is on for a pull request with no setting of its own.
    pub(crate) fn by_default(&self) -> On {
        self.with(Switch::default())
    }

    pub(crate) fn on(&self, pull_request: &PullRequest) -> On {
        let own = self
            .pull_requests
            .get(pull_request)
            .copied()
            .unwrap_or_default();
        self.with(own)
    }

    fn with(&self, own: Switch) -> On {
        let since = |own: Option<Turned>, all: Option<Turned>| {
            own.or(all)
                .filter(|turned| turned.on)
                .map(|turned| turned.at)
        };
        let all = |held: Option<Turned>| Some(held.unwrap_or(ON_BY_DEFAULT));
        On {
            checks: since(own.checks, all(self.all.checks)),
            comments: since(own.comments, all(self.all.comments)),
            merge: since(own.merge, None),
        }
    }

    /// Turning `kinds` on turns the others off. Turning every kind off turns the merge off too.
    fn turn(&mut self, which: Option<&PullRequest>, kinds: &[Kind], on: bool, now: u64) {
        if !on && Kind::ALL.iter().all(|kind| kinds.contains(kind)) {
            for (pull_request, own) in &mut self.pull_requests {
                if which.is_none_or(|which| which == pull_request) {
                    own.merge = None;
                }
            }
        }
        for kind in &Kind::ALL {
            let named = kinds.contains(kind);
            if !named && !on {
                continue;
            }
            let on = on && named;
            let Some(pull_request) = which else {
                let all = self.all.of(*kind);
                if all.unwrap_or(ON_BY_DEFAULT).on != on {
                    *all = Some(Turned { on, at: now });
                }
                if named && !on {
                    for own in self.pull_requests.values_mut() {
                        *own.of(*kind) = None;
                    }
                }
                continue;
            };
            let already = match kind {
                Kind::Checks => self.on(pull_request).checks,
                Kind::Comments => self.on(pull_request).comments,
            };
            let at = already.filter(|_| on).unwrap_or(now);
            let own = self.pull_requests.entry(pull_request.clone()).or_default();
            *own.of(*kind) = Some(Turned { on, at });
        }
        self.pull_requests
            .retain(|_, own| *own != Switch::default());
    }
}

impl Settings {
    /// Turns `kind` on or off for one pull request, and leaves its other kind as it is.
    fn set(&mut self, pull_request: &PullRequest, kind: Kind, on: bool, now: u64) {
        let mut all = self.all;
        let own = self.pull_requests.entry(pull_request.clone()).or_default();
        let held = own.of(kind).or(*all.of(kind)).unwrap_or(ON_BY_DEFAULT);
        if held.on != on {
            *own.of(kind) = Some(Turned { on, at: now });
        }
        self.pull_requests
            .retain(|_, own| *own != Switch::default());
    }
}

/// When the watch first ran with everything on by default, in Unix epoch milliseconds.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
#[serde(default)]
struct ByDefault {
    since: Option<u64>,
}

/// The files the settings are kept in.
#[derive(Debug, Clone)]
pub(crate) struct Switches {
    store: Store<Settings>,
    by_default: Store<ByDefault>,
}

impl Switches {
    pub(crate) fn at(dir: &Path) -> Self {
        Self {
            store: Store::at(dir.join("watch.json"), "watch.lock", "watch"),
            by_default: Store::at(dir.join("default.json"), "default.lock", "default"),
        }
    }

    /// Notes that the watch runs. The first time is what the default counts from.
    pub(crate) fn start(&self, now: u64) -> Result<(), StoreError> {
        self.by_default.update(|held| {
            let first = held.since.is_none();
            held.since.get_or_insert(now);
            first
        })?;
        Ok(())
    }

    pub(crate) fn settings(&self) -> Result<Settings, StoreError> {
        let mut settings = self.store.all()?;
        settings.complete();
        settings.date(self.by_default.all()?.since.unwrap_or_else(now_ms));
        Ok(settings)
    }

    /// Turns `kinds` on, and the others off, for `which` or for every pull request; or turns
    /// `kinds` off. Turning one on for all leaves those turned off by themselves; turning it off
    /// for all turns off every one.
    pub(crate) fn turn(
        &self,
        which: Option<&PullRequest>,
        kinds: &[Kind],
        on: bool,
        now: u64,
    ) -> Result<(), StoreError> {
        self.store.update(|held| {
            let written = held.clone();
            held.turn(which, kinds, on, now);
            *held != written
        })?;
        Ok(())
    }

    /// Turns `kind` on or off for one pull request, and leaves its other kind as it is.
    pub(crate) fn set(
        &self,
        pull_request: &PullRequest,
        kind: Kind,
        on: bool,
        now: u64,
    ) -> Result<(), StoreError> {
        self.store.update(|held| {
            let written = held.clone();
            held.set(pull_request, kind, on, now);
            *held != written
        })?;
        Ok(())
    }

    /// Turns the wake for the merge on or off for one pull request, and leaves its kinds as they are.
    pub(crate) fn set_merge(
        &self,
        pull_request: &PullRequest,
        on: bool,
        now: u64,
    ) -> Result<(), StoreError> {
        self.store.update(|held| {
            let written = held.clone();
            let own = held.pull_requests.entry(pull_request.clone()).or_default();
            own.merge = on.then(|| own.merge.unwrap_or(Turned { on, at: now }));
            held.pull_requests
                .retain(|_, own| *own != Switch::default());
            *held != written
        })?;
        Ok(())
    }

    pub(crate) fn forget(&self, pull_request: &PullRequest) -> Result<(), StoreError> {
        self.store
            .update(|held| held.pull_requests.remove(pull_request).is_some())?;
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

    /// Both off for every pull request.
    fn off() -> Settings {
        let mut held = Settings::default();
        held.turn(None, &Kind::ALL, false, 1);
        held
    }

    fn switches() -> (tempfile::TempDir, Switches) {
        let dir = tempfile::tempdir().expect("a directory");
        let switches = Switches::at(dir.path());
        (dir, switches)
    }

    #[test]
    fn everything_is_on_since_the_first_start() {
        let (dir, switches) = switches();
        switches.start(5).expect("writes");
        switches.start(9).expect("writes");
        let on = switches.settings().expect("reads").on(&pull(1));
        assert_eq!((on.checks, on.comments), (Some(5), Some(5)));
        assert!(!dir.path().join("watch.json").exists());
    }

    #[test]
    fn turning_on_what_the_default_has_on_writes_nothing() {
        let (dir, switches) = switches();
        switches.start(5).expect("writes");
        switches.turn(None, &Kind::ALL, true, 9).expect("turns");
        assert!(!dir.path().join("watch.json").exists());
    }

    #[test]
    fn a_kind_with_no_setting_is_on_whatever_else_the_file_holds() {
        let (dir, switches) = switches();
        let held = r#"{"all":{"checks":{"on":false,"at":3}},"pull_requests":
            {"https://github.com/o/r/pull/1":{"checks":{"on":true,"at":4}}}}"#;
        std::fs::write(dir.path().join("watch.json"), held).expect("writes");
        switches.start(5).expect("writes");
        let on = |of: u64| switches.settings().expect("reads").on(&pull(of));
        assert_eq!((on(1).checks, on(1).comments), (Some(4), Some(5)));
        assert_eq!((on(2).checks, on(2).comments), (None, Some(5)));
    }

    #[test]
    fn both_on_for_all_reads_as_written() {
        let (dir, switches) = switches();
        let held = r#"{"all":{"checks":{"on":true,"at":3},"comments":{"on":true,"at":4}},
            "pull_requests":{}}"#;
        std::fs::write(dir.path().join("watch.json"), held).expect("writes");
        switches.start(5).expect("writes");
        let on = switches.settings().expect("reads").on(&pull(1));
        assert_eq!((on.checks, on.comments, on.merge), (Some(3), Some(4), None));
    }

    #[test]
    fn what_a_switch_leaves_on_counts_from_a_first_start_still_to_come() {
        let (_dir, switches) = switches();
        switches
            .turn(None, &[Kind::Checks], false, 5)
            .expect("turns");
        switches.start(9).expect("writes");
        let on = switches.settings().expect("reads").on(&pull(1));
        assert_eq!((on.checks, on.comments), (None, Some(9)));
    }

    #[test]
    fn turning_one_kind_off_for_all_leaves_the_other_on() {
        let (_dir, switches) = switches();
        switches.start(5).expect("writes");
        let kinds = || switches.settings().expect("reads").on(&pull(1)).kinds();
        let turn = |kind: Kind| switches.turn(None, &[kind], false, 9).expect("turns");
        turn(Kind::Comments);
        assert_eq!(kinds(), ["checks"]);
        turn(Kind::Checks);
        assert_eq!(kinds(), [] as [&str; 0]);
    }

    #[test]
    fn watching_only_one_kind_turns_the_other_off() {
        let mut held = Settings::default();
        held.turn(None, &Kind::ALL, true, 5);
        held.turn(Some(&pull(1)), &[Kind::Comments], true, 6);
        held.turn(None, &[Kind::Checks], true, 7);
        assert_eq!(held.on(&pull(1)).kinds(), ["comments"]);
        assert_eq!(held.on(&pull(2)).kinds(), ["checks"]);
    }

    #[test]
    fn one_pull_request_is_turned_on_alone() {
        let mut held = off();
        held.turn(Some(&pull(1)), &Kind::ALL, true, 5);
        assert_eq!(held.on(&pull(1)).kinds(), ["checks", "comments"]);
        assert!(held.on(&pull(2)).nothing());
    }

    #[test]
    fn setting_one_kind_leaves_the_other_whatever_was_set_before() {
        let settings = [
            "{}",
            r#"{"all":{"checks":{"on":true,"at":3}}}"#,
            r#"{"all":{"checks":{"on":false,"at":3},"comments":{"on":false,"at":3}}}"#,
            r#"{"pull_requests":{"https://github.com/o/r/pull/1":{"checks":{"on":true,"at":3}}}}"#,
        ];
        for before in settings {
            for kind in Kind::ALL {
                let (dir, switches) = switches();
                switches.start(5).expect("writes");
                std::fs::write(dir.path().join("watch.json"), before).expect("writes");
                let on = |of: u64| switches.settings().expect("reads").on(&pull(of));
                let (first, other) = (on(1), on(2));
                for (at, turned) in [(10, true), (11, false), (12, true), (13, true)] {
                    switches.set(&pull(1), kind, turned, at).expect("sets");
                    let (now, kept, was) = match kind {
                        Kind::Checks => (on(1).checks, on(1).comments, first.comments),
                        Kind::Comments => (on(1).comments, on(1).checks, first.checks),
                    };
                    assert_eq!(now.is_some(), turned, "{before} {kind:?} at {at}");
                    assert_eq!(kept, was, "{before} {kind:?} at {at}");
                    assert_eq!(on(2), other, "{before} {kind:?} at {at}");
                }
                let since = match kind {
                    Kind::Checks => on(1).checks,
                    Kind::Comments => on(1).comments,
                };
                assert_eq!(since, Some(12), "{before} {kind:?}");
            }
        }
    }

    #[test]
    fn a_pull_requests_own_setting_beats_the_one_for_all() {
        let mut held = Settings::default();
        held.turn(Some(&pull(1)), &[Kind::Comments], false, 5);
        held.turn(None, &Kind::ALL, true, 6);
        assert_eq!(held.on(&pull(1)).kinds(), ["checks"]);
        assert_eq!(held.on(&pull(2)).kinds(), ["checks", "comments"]);
    }

    #[test]
    fn turning_all_off_leaves_none_on() {
        let mut held = Settings::default();
        held.turn(Some(&pull(1)), &Kind::ALL, true, 5);
        held.turn(None, &Kind::ALL, true, 6);
        held.turn(None, &Kind::ALL, false, 7);
        assert!(held.on(&pull(1)).nothing());
        assert!(held.on(&pull(2)).nothing());
    }

    #[test]
    fn turning_on_what_is_on_keeps_since_when() {
        let mut held = off();
        held.turn(None, &Kind::ALL, true, 5);
        held.turn(None, &Kind::ALL, true, 9);
        held.turn(Some(&pull(1)), &Kind::ALL, true, 10);
        assert_eq!(held.on(&pull(1)).comments, Some(5));
        assert_eq!(held.on(&pull(2)).comments, Some(5));
    }

    #[test]
    fn the_merge_is_off_until_asked_for_and_leaves_the_other_kinds_alone() {
        let dir = tempfile::tempdir().expect("a directory");
        let switches = Switches::at(dir.path());
        let pull: PullRequest = "https://github.com/o/r/pull/7".parse().expect("reads");
        let kinds = || switches.settings().expect("reads").on(&pull).kinds();
        assert_eq!(kinds(), ["checks", "comments"]);
        switches.set_merge(&pull, true, 5).expect("turns on");
        assert_eq!(kinds(), ["checks", "comments", "merge"]);
        switches
            .turn(Some(&pull), &[Kind::Checks], true, 6)
            .expect("checks alone");
        assert_eq!(kinds(), ["checks", "merge"]);
        switches
            .turn(Some(&pull), &[Kind::Checks], false, 7)
            .expect("no checks");
        assert_eq!(kinds(), ["merge"]);
        switches.set_merge(&pull, false, 8).expect("turns off");
        assert_eq!(kinds(), [] as [&str; 0]);
        for which in [Some(&pull), None] {
            switches.set_merge(&pull, true, 9).expect("turns on");
            switches
                .turn(which, &Kind::ALL, false, 10)
                .expect("turns all off");
            assert_eq!(kinds(), [] as [&str; 0], "{which:?}");
        }
    }
}
