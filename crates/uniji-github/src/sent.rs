//! What each pull request's session was already told, kept across restarts.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use serde::{Deserialize, Serialize};
use uniji_config::{Store, StoreError};
use uniji_protocol::prompt::PromptRequest;

use crate::posted::Posted;
use crate::pull_request::PullRequest;
use crate::reading::{Comment, FailedCheck, Merge, Reading, State};
use crate::switches::On;

/// How many wakes for failing checks a pull request gets with no message from the person.
pub(crate) const MOST_WAKES: u32 = 3;
/// A prompt this close to the watch's own is that one: a daemon that restarts dates a prompt
/// from its transcript, some seconds after the send.
const OWN_PROMPT_MS: u64 = 30_000;

/// What one session was told of one pull request. Another session's is no record for this one.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub(crate) struct Sent {
    pub(crate) session: String,
    /// When the session became its owner, in Unix epoch milliseconds, or 0 when not known.
    pub(crate) since: u64,
    /// The failed runs, by their ids.
    failing: BTreeSet<String>,
    /// The conflicts, each by the base branch and the head commit.
    conflicts: BTreeSet<(String, String)>,
    comments: BTreeSet<String>,
    pub(crate) merged: bool,
    /// What the session itself posted on GitHub.
    posted: Posted,
    wakes: u32,
    /// When the watch last wrote to the session.
    prompted_at: u64,
    /// What the person is still to be told.
    pub(crate) notice: Option<String>,
    /// The message recorded here as sent, until the daemon has taken it. It carries a key, so
    /// sending it again after a crash is the same message.
    pub(crate) pending: Option<PromptRequest>,
    /// When the person asked for the failing checks to be sent, until they are.
    pub(crate) asked: Option<u64>,
    /// When the person asked for `pending`, which then goes whatever the switches say.
    pub(crate) pending_asked: Option<u64>,
}

impl Sent {
    fn of(session: &str, since: u64) -> Self {
        Self {
            session: session.to_string(),
            since,
            ..Self::default()
        }
    }

    /// Whether a person wrote to the session since the watch did.
    fn person_wrote(&self, last_prompt_at: Option<u64>) -> bool {
        last_prompt_at.is_some_and(|at| at > self.prompted_at.saturating_add(OWN_PROMPT_MS))
    }

    /// Whether the wakes for failing checks are used up.
    pub(crate) fn capped(&self, last_prompt_at: Option<u64>) -> bool {
        self.wakes >= MOST_WAKES && !self.person_wrote(last_prompt_at)
    }

    /// When the person asked for what is still to be sent.
    pub(crate) fn owed_since(&self) -> Option<u64> {
        self.asked.or(self.pending_asked)
    }

    /// This record once what the person asked for is what is pending. Asking counts as a message
    /// from them, so the wakes start again.
    pub(crate) fn asked_for(self) -> Self {
        Self {
            asked: None,
            pending_asked: self.asked,
            wakes: 0,
            notice: None,
            ..self
        }
    }

    /// This record once `news`, which `reading` holds, is sent. The checks count as a wake
    /// unless `notice` tells the person of them instead.
    pub(crate) fn with(
        &self,
        news: &News,
        reading: &Reading,
        last_prompt_at: Option<u64>,
        notice: Option<String>,
        now: u64,
    ) -> Self {
        let mut next = self.clone();
        if self.person_wrote(last_prompt_at) {
            next.wakes = 0;
        }
        if !news.failing.is_empty() {
            next.failing
                .extend(news.failing.iter().map(|check| check.id.clone()));
            if notice.is_none() {
                next.wakes += 1;
            }
        }
        if news.conflict {
            next.conflicts.insert(reading.sides());
        }
        next.merged |= news.merged;
        next.comments
            .extend(news.comments.iter().map(|comment| comment.id.clone()));
        if notice.is_some() {
            next.notice = notice;
        }
        next.prompted_at = now;
        next
    }
}

/// What a reading holds that the session was not told.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct News {
    pub(crate) failing: Vec<FailedCheck>,
    pub(crate) conflict: bool,
    pub(crate) comments: Vec<Comment>,
    pub(crate) merged: bool,
}

impl News {
    pub(crate) fn is_empty(&self) -> bool {
        *self == Self::default()
    }

    /// The comments are those of people; whether each may wake a session is GitHub's to say.
    pub(crate) fn of(reading: &Reading, sent: &Sent, on: On) -> Self {
        let mut news = Self::default();
        if reading.state == State::Merged {
            news.merged = on.merge.is_some() && !sent.merged;
            return news;
        }
        if on.checks.is_some() {
            news.failing = reading
                .failing
                .iter()
                .filter(|check| !sent.failing.contains(&check.id))
                .cloned()
                .collect();
            news.conflict =
                reading.merge == Merge::Conflicting && !sent.conflicts.contains(&reading.sides());
        }
        if let Some(on_since) = on.comments {
            // GitHub's times are whole seconds, so one in the same second may be from before.
            let since = on_since.max(sent.since) / 1000;
            let own = sent.posted.among(reading);
            news.comments = reading
                .comments
                .iter()
                .filter(|comment| {
                    comment.at / 1000 > since
                        && !comment.by_bot
                        && !comment.by_agent
                        && !sent.comments.contains(&comment.id)
                        && !own.contains(comment.id.as_str())
                })
                .cloned()
                .collect();
        }
        news
    }
}

/// The records, by pull request.
type Records = BTreeMap<PullRequest, Sent>;

/// `session`'s record. Another session's holds only when the last claim was: two claims at once
/// can leave the record of the one that lost.
fn of(held: Option<&Sent>, session: &str) -> Sent {
    match held {
        Some(sent) if sent.session == session => sent.clone(),
        other => Sent::of(session, other.map_or(0, |sent| sent.since)),
    }
}

/// The file the records are kept in.
#[derive(Debug, Clone)]
pub(crate) struct Ledger {
    store: Store<Records>,
}

impl Ledger {
    pub(crate) fn at(dir: &Path) -> Self {
        Self {
            store: Store::at(dir.join("sent.json"), "sent.lock", "sent"),
        }
    }

    /// What `session` was told of `pull_request`.
    pub(crate) fn of(&self, pull_request: &PullRequest, session: &str) -> Result<Sent, StoreError> {
        Ok(of(self.store.all()?.get(pull_request), session))
    }

    /// Whether `session` is still to be told that `pull_request` is merged.
    pub(crate) fn owes_the_merge(
        &self,
        pull_request: &PullRequest,
        session: &str,
    ) -> Result<bool, StoreError> {
        let sent = self.of(pull_request, session)?;
        Ok(!sent.merged || sent.pending.is_some())
    }

    /// The pull requests with something a person asked for still to be sent, with
    /// the session it goes to and when they asked.
    pub(crate) fn asked(&self) -> Result<BTreeMap<PullRequest, (String, u64)>, StoreError> {
        let records = self.store.all()?.into_iter();
        Ok(records
            .filter_map(|(pull_request, sent)| {
                let since = sent.owed_since()?;
                Some((pull_request, (sent.session, since)))
            })
            .collect())
    }

    /// Notes that a person asked at `now` for the failing checks to be sent to `session`, unless
    /// what they asked for before is still to go.
    pub(crate) fn ask(
        &self,
        pull_request: &PullRequest,
        session: &str,
        now: u64,
    ) -> Result<(), StoreError> {
        self.store.update(|records| {
            let mut sent = of(records.get(pull_request), session);
            if sent.owed_since().is_some() {
                return false;
            }
            sent.asked = Some(now);
            records.insert(pull_request.clone(), sent);
            true
        })?;
        Ok(())
    }

    /// Starts a new record for `session`, which owns `pull_requests` from `now` on.
    pub(crate) fn begin(
        &self,
        pull_requests: &[PullRequest],
        session: &str,
        now: u64,
    ) -> Result<(), StoreError> {
        self.store.update(|records| {
            for pull_request in pull_requests {
                records.insert(pull_request.clone(), Sent::of(session, now));
            }
            !pull_requests.is_empty()
        })?;
        Ok(())
    }

    /// Replaces `before` with `after`, and says whether it did: not when another process, or a
    /// claim, has changed the record since `before` was read.
    pub(crate) fn replace(
        &self,
        pull_request: &PullRequest,
        before: &Sent,
        after: &Sent,
    ) -> Result<bool, StoreError> {
        let mut replaced = false;
        self.store.update(|records| {
            if of(records.get(pull_request), &before.session) == *before {
                records.insert(pull_request.clone(), after.clone());
                replaced = true;
            }
            replaced
        })?;
        Ok(replaced)
    }

    /// Notes that `session` was sent the `message` pending for `pull_request`. Its other pull requests
    /// note the time too: what one of them sent is no message from the person for another.
    pub(crate) fn delivered(
        &self,
        pull_request: &PullRequest,
        message: &PromptRequest,
        last_prompt_at: Option<u64>,
        now: u64,
    ) -> Result<(), StoreError> {
        let session = &*message.session_id.0;
        self.store.update(|records| {
            for sent in records.values_mut().filter(|sent| sent.session == session) {
                if sent.person_wrote(last_prompt_at) {
                    sent.wakes = 0;
                }
                sent.prompted_at = now;
            }
            if let Some(sent) = records.get_mut(pull_request)
                && sent.pending.as_ref() == Some(message)
            {
                sent.pending = None;
                sent.pending_asked = None;
            }
            true
        })?;
        Ok(())
    }

    /// Notes what `session` posted, for each pull request of `owned` that is its own. A claim since
    /// `owned` was read has begun another session's record, which stays as it is.
    pub(crate) fn posted(
        &self,
        owned: &BTreeMap<PullRequest, String>,
        session: &str,
        posted: &Posted,
    ) -> Result<(), StoreError> {
        self.store.update(|records| {
            let mut noted = false;
            for (pull_request, _) in owned.iter().filter(|(_, owner)| *owner == session) {
                let own = posted.on(pull_request);
                if own.is_empty() {
                    continue;
                }
                let sent = records
                    .entry(pull_request.clone())
                    .or_insert_with(|| Sent::of(session, 0));
                if sent.session == session {
                    sent.posted.extend(own);
                    noted = true;
                }
            }
            noted
        })?;
        Ok(())
    }

    /// Notes comments that will never wake the session.
    pub(crate) fn skip(
        &self,
        pull_request: &PullRequest,
        before: &Sent,
        comments: &[String],
    ) -> Result<Sent, StoreError> {
        let mut after = before.clone();
        after.comments.extend(comments.iter().cloned());
        self.replace(pull_request, before, &after)?;
        Ok(after)
    }

    pub(crate) fn forget(&self, pull_request: &PullRequest) -> Result<(), StoreError> {
        self.store
            .update(|records| records.remove(pull_request).is_some())?;
        Ok(())
    }

    /// Drops the records of pull requests `owned` lacks, but for one begun since `before`, whose
    /// owner may be written next.
    pub(crate) fn prune(
        &self,
        owned: &BTreeMap<PullRequest, String>,
        before: u64,
    ) -> Result<(), StoreError> {
        self.store.update(|records| {
            let held = records.len();
            records.retain(|pull_request, sent| {
                owned.contains_key(pull_request) || sent.since >= before
            });
            records.len() < held
        })?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn failing(id: &str) -> News {
        News {
            failing: vec![FailedCheck {
                id: id.to_string(),
                name: "test".to_string(),
                url: None,
                job: None,
            }],
            ..News::default()
        }
    }

    fn reading() -> Reading {
        Reading {
            reader: "ann".to_string(),
            from_fork: false,
            state: crate::reading::State::Open,
            merge: Merge::Mergeable,
            base: "main".to_string(),
            head: "h".to_string(),
            failing: Vec::new(),
            comments: Vec::new(),
        }
    }

    #[test]
    fn a_post_leaves_the_record_of_a_session_that_claimed_meanwhile() {
        let dir = tempfile::tempdir().expect("a directory");
        let ledger = Ledger::at(dir.path());
        let pull: PullRequest = "https://github.com/o/r/pull/7".parse().expect("reads");
        let owned = BTreeMap::from([(pull.clone(), "a".to_string())]);
        let url = "https://github.com/o/r/pull/7#issuecomment-1";
        let posted = Posted::by("gh pr comment 7 -b x", url, false, 5);
        ledger
            .begin(std::slice::from_ref(&pull), "b", 5)
            .expect("begins");
        ledger.posted(&owned, "a", &posted).expect("notes");
        assert_eq!(ledger.of(&pull, "b").expect("reads"), Sent::of("b", 5));
    }

    #[test]
    fn a_message_from_the_person_starts_the_count_again() {
        let mut sent = Sent::of("a", 0);
        for run in ["1", "2", "3"] {
            assert!(!sent.capped(Some(1_000_000)));
            sent = sent.with(&failing(run), &reading(), Some(1_000_000), None, 1_000_000);
        }
        let own = Some(1_000_000 + OWN_PROMPT_MS);
        assert!(sent.capped(own), "the watch's own prompt, dated late");
        let person = Some(1_000_001 + OWN_PROMPT_MS);
        assert!(!sent.capped(person));
        assert_eq!(
            sent.with(&failing("4"), &reading(), person, None, 2_000_000)
                .wakes,
            1
        );
    }

    #[test]
    fn what_the_watch_sent_for_one_pull_request_is_no_message_for_another() {
        let dir = tempfile::tempdir().expect("a directory");
        let ledger = Ledger::at(dir.path());
        let pull: PullRequest = "https://github.com/o/r/pull/1".parse().expect("reads");
        let other: PullRequest = "https://github.com/o/r/pull/2".parse().expect("reads");
        let before = Sent::of("a", 0);
        let mut sent = before.clone();
        for run in ["1", "2", "3"] {
            sent = sent.with(&failing(run), &reading(), None, None, 1_000);
        }
        assert!(ledger.replace(&pull, &before, &sent).expect("writes"));
        ledger
            .delivered(&other, &PromptRequest::new("a", Vec::new()), None, 900_000)
            .expect("writes");
        let held = ledger.of(&pull, "a").expect("reads");
        assert!(held.capped(Some(900_000)));
    }

    #[test]
    fn a_record_another_process_changed_is_not_replaced() {
        let dir = tempfile::tempdir().expect("a directory");
        let ledger = Ledger::at(dir.path());
        let pull: PullRequest = "https://github.com/o/r/pull/1".parse().expect("reads");
        let before = Sent::of("a", 0);
        let sent = before.with(&failing("1"), &reading(), None, None, 1);
        assert!(ledger.replace(&pull, &before, &sent).expect("writes"));
        assert!(!ledger.replace(&pull, &before, &sent).expect("reads"));
    }

    #[test]
    fn a_conflict_with_another_base_is_another_conflict() {
        let conflict = |base: &str| Reading {
            merge: Merge::Conflicting,
            base: base.to_string(),
            ..reading()
        };
        let on = On {
            checks: Some(0),
            comments: None,
            merge: None,
        };
        let sent = Sent::of("a", 0);
        let news = News::of(&conflict("main"), &sent, on);
        assert!(news.conflict);
        let sent = sent.with(&news, &conflict("main"), None, None, 1);
        assert!(!News::of(&conflict("main"), &sent, on).conflict);
        assert!(News::of(&conflict("next"), &sent, on).conflict);
    }

    #[test]
    fn a_session_that_won_a_claim_keeps_the_time_of_the_one_that_lost() {
        let dir = tempfile::tempdir().expect("a directory");
        let ledger = Ledger::at(dir.path());
        let pull: PullRequest = "https://github.com/o/r/pull/1".parse().expect("reads");
        let claimed = std::slice::from_ref(&pull);
        ledger.begin(claimed, "a", 5_000).expect("writes");
        ledger.begin(claimed, "b", 5_001).expect("writes");
        let sent = ledger.of(&pull, "a").expect("reads");
        assert_eq!(sent, Sent::of("a", 5_001));
        assert!(ledger.replace(&pull, &sent, &sent).expect("writes"));
    }

    #[test]
    fn a_comment_of_the_second_the_watch_began_in_counts_as_before_it() {
        let comment = |at: u64| Comment {
            id: at.to_string(),
            author: "ann".to_string(),
            by_bot: false,
            by_agent: false,
            verdict: None,
            review: None,
            text: "Look.".to_string(),
            at,
            url: String::new(),
            place: None,
        };
        let reading = Reading {
            comments: vec![comment(7_000), comment(8_000)],
            ..reading()
        };
        let on = On {
            checks: None,
            comments: Some(7_400),
            merge: None,
        };
        let news = News::of(&reading, &Sent::of("a", 0), on);
        assert_eq!(news.comments, [comment(8_000)]);
    }
}
