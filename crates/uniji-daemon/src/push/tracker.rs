//! Which event a session's status transitions owe a phone, and when.

use std::collections::HashMap;
use std::time::Duration;

use tokio::time::Instant;
use uniji_protocol::{
    push::PushEvent,
    session::{SessionId, SessionState},
};

use crate::asks::Arrival;

use super::detail::{Detail, Said};

/// The waits that decide when a push fires and how long it may take.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Timings {
    /// Lets a trusted connection's or `--dangerously-allow-all`'s answer cancel the push.
    pub hold: Duration,
    /// How long a session must stay idle before a push says it finished.
    pub debounce: Duration,
    /// How long one request to the push service may take.
    pub request_timeout: Duration,
}

impl Default for Timings {
    fn default() -> Self {
        Self {
            hold: Duration::from_secs(3),
            debounce: Duration::from_secs(3),
            request_timeout: Duration::from_secs(10),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(clippy::struct_excessive_bools)] // Independent readings of one summary, not a state.
pub(crate) struct Observation {
    pub(crate) session_id: SessionId,
    pub(crate) status: SessionState,
    /// The running turn is a compaction the agent started alone, which owes no push.
    pub(crate) upkeep: bool,
    pub(crate) background_open: bool,
    pub(crate) failed: bool,
    pub(crate) set_aside: bool,
    pub(crate) notify: bool,
    /// Owes a phone what needs a person, never a turn that only finished.
    pub(crate) unattended: bool,
    pub(crate) needs_user: Option<String>,
    /// The turn's last word was a request the person had put aside, which owes no push.
    pub(crate) silenced: bool,
    pub(crate) last_prompt_at: Option<u64>,
    /// `None` also where the server does not say which ask the session waits on.
    pub(crate) oldest_ask: Option<Arrival>,
    pub(crate) said: Said,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Waiting {
    pub(crate) needs_user: Option<String>,
    pub(crate) asking: bool,
}

#[derive(Debug)]
struct Tracked {
    latest: Observation,
    working: bool,
    /// A wake clears `needs_user` and the agent says it again, which tells a phone
    /// nothing new. Forgotten when a person prompts.
    told_needs_user: Option<String>,
    /// Every background ask reads as the same `needs_user`, so the ask told is kept beside it.
    told_ask: Option<Arrival>,
    /// `lastError` outlives the turn it reports, so what a phone was already
    /// told is remembered until the next turn runs.
    failure_told: bool,
    /// A re-attached host raises its held request again; forgotten once answered or prompted.
    held_ask: bool,
    needs_you_at: Option<Instant>,
    settled_at: Option<Instant>,
    lost_at: Option<Instant>,
}

#[derive(Debug)]
pub(super) struct Tracker {
    timings: Timings,
    sessions: HashMap<SessionId, Tracked>,
    waiting: HashMap<SessionId, Waiting>,
}

impl Tracked {
    /// Also cancels a hold the same wait already armed: a host's replay can reach
    /// the tracker before the restored list does.
    fn absorb(&mut self, waiting: Waiting) {
        if waiting.needs_user.is_some() {
            self.told_needs_user = waiting.needs_user;
        }
        self.held_ask |= waiting.asking;
        let already_told = match self.latest.status {
            SessionState::RequiresAction => {
                if self.held_ask {
                    self.told_ask = self.latest.oldest_ask;
                }
                self.held_ask
            }
            SessionState::Idle if self.latest.needs_user.is_some() => {
                let latest = self.latest.clone();
                self.tell_held_ask(&latest);
                !self.owes(&latest)
            }
            _ => false,
        };
        if already_told {
            self.needs_you_at = None;
        }
    }

    /// A held ask on an idle session reads as a `needs_user` reason rather than `RequiresAction`.
    fn tell_held_ask(&mut self, observation: &Observation) {
        if self.held_ask && self.owes(observation) {
            self.tell(observation);
            self.held_ask = false;
        }
    }

    fn tell(&mut self, observation: &Observation) {
        if observation.needs_user.is_some() {
            self.told_needs_user.clone_from(&observation.needs_user);
        }
        if observation.oldest_ask.is_some() {
            self.told_ask = observation.oldest_ask;
        }
    }

    /// Whether an idle session waits on what no phone was told.
    fn owes(&self, observation: &Observation) -> bool {
        self.told_needs_user != observation.needs_user || self.untold_ask(observation)
    }

    fn untold_ask(&self, observation: &Observation) -> bool {
        observation.oldest_ask > self.told_ask
    }

    /// Whether the session went on to wait for another ask, which starts a hold of its own.
    fn goes_on_to_another_ask(&self, observation: &Observation) -> bool {
        self.untold_ask(observation) && observation.oldest_ask > self.latest.oldest_ask
    }
}

impl Tracker {
    pub(super) fn new(timings: Timings) -> Self {
        Self {
            timings,
            sessions: HashMap::new(),
            waiting: HashMap::new(),
        }
    }

    /// Makes what a restored session already waits on a baseline rather than news.
    pub(super) fn restored(&mut self, session_id: SessionId, waiting: Waiting) {
        if let Some(tracked) = self.sessions.get_mut(&session_id) {
            tracked.absorb(waiting);
        } else {
            let pending = self.waiting.entry(session_id).or_default();
            if waiting.needs_user.is_some() {
                pending.needs_user = waiting.needs_user;
            }
            pending.asking |= waiting.asking;
        }
    }

    pub(super) fn observe(&mut self, observation: Observation, now: Instant) {
        let hold = self.timings.hold;
        let debounce = self.timings.debounce;
        let waiting = self.waiting.remove(&observation.session_id);
        let tracked = self
            .sessions
            .entry(observation.session_id.clone())
            .or_insert_with(|| Tracked {
                latest: Observation {
                    status: SessionState::Asleep,
                    ..observation.clone()
                },
                working: false,
                told_needs_user: None,
                told_ask: None,
                failure_told: false,
                held_ask: false,
                needs_you_at: None,
                settled_at: None,
                lost_at: None,
            });
        if let Some(waiting) = waiting {
            tracked.absorb(waiting);
        }
        let entered = tracked.latest.status != observation.status;
        if tracked.latest.last_prompt_at != observation.last_prompt_at {
            tracked.told_needs_user = None;
            tracked.held_ask = false;
        }
        if tracked.latest.status == SessionState::RequiresAction
            && observation.status != SessionState::RequiresAction
        {
            tracked.held_ask = false;
        }
        // An ask can be registered behind a later one, which then was not the one told.
        if observation.oldest_ask.is_some() && observation.oldest_ask < tracked.told_ask {
            tracked.told_ask = observation.oldest_ask;
        }
        let another_ask = tracked.goes_on_to_another_ask(&observation);

        match observation.status {
            SessionState::Running if observation.upkeep => {}
            SessionState::RequiresAction => {
                if entered && tracked.held_ask {
                    tracked.told_ask = observation.oldest_ask;
                } else if entered || another_ask {
                    tracked.needs_you_at = Some(now + hold);
                }
                tracked.working = true;
                tracked.settled_at = None;
            }
            SessionState::Running => {
                tracked.failure_told = false;
                tracked.needs_you_at = None;
                tracked.working = true;
                tracked.settled_at = None;
            }
            SessionState::Idle if observation.needs_user.is_some() => {
                tracked.tell_held_ask(&observation);
                tracked.working = false;
                tracked.settled_at = None;
                if observation.set_aside {
                    tracked.needs_you_at = None;
                    tracked.tell(&observation);
                } else if tracked.owes(&observation)
                    && (another_ask || tracked.needs_you_at.is_none())
                {
                    tracked.needs_you_at = Some(now + hold);
                }
            }
            SessionState::Idle if observation.silenced => {
                tracked.needs_you_at = None;
                tracked.working = false;
                tracked.settled_at = None;
            }
            SessionState::Idle => {
                tracked.needs_you_at = None;
                if observation.background_open {
                    tracked.working = true;
                    tracked.settled_at = None;
                } else if tracked.working {
                    tracked.working = false;
                    tracked.settled_at = Some(now + debounce);
                }
            }
            SessionState::Lost => {
                tracked.needs_you_at = None;
                tracked.working = false;
                tracked.settled_at = None;
                if entered {
                    tracked.lost_at = Some(now);
                }
            }
            _ => {
                tracked.needs_you_at = None;
                tracked.working = false;
                tracked.settled_at = None;
                if observation.needs_user.is_some() {
                    tracked.told_needs_user.clone_from(&observation.needs_user);
                }
            }
        }
        tracked.latest = observation;
    }

    pub(super) fn forget(&mut self, session_id: &str) {
        self.sessions.remove(session_id);
        self.waiting.remove(session_id);
    }

    pub(super) fn next_due(&self) -> Option<Instant> {
        self.sessions
            .values()
            .flat_map(|tracked| [tracked.needs_you_at, tracked.settled_at, tracked.lost_at])
            .flatten()
            .min()
    }

    pub(super) fn take_due(&mut self, now: Instant) -> Vec<(PushEvent, Detail)> {
        let mut due = Vec::new();
        for tracked in self.sessions.values_mut() {
            if take_if_due(&mut tracked.needs_you_at, now) {
                let told = tracked.latest.clone();
                tracked.tell(&told);
                if told.notify {
                    due.push((
                        PushEvent::NeedsUser,
                        Detail::of(&PushEvent::NeedsUser, &told),
                    ));
                }
            }
            let latest = &tracked.latest;
            let audible = latest.notify && !latest.set_aside;
            if take_if_due(&mut tracked.settled_at, now) && audible {
                let event = if latest.failed && !tracked.failure_told {
                    tracked.failure_told = true;
                    Some(PushEvent::Failed)
                } else {
                    (!latest.unattended).then_some(PushEvent::Finished)
                };
                if let Some(event) = event {
                    let detail = Detail::of(&event, latest);
                    due.push((event, detail));
                }
            }
            if take_if_due(&mut tracked.lost_at, now) && audible {
                due.push((PushEvent::Lost, Detail::of(&PushEvent::Lost, latest)));
            }
        }
        due
    }
}

fn take_if_due(deadline: &mut Option<Instant>, now: Instant) -> bool {
    if deadline.is_some_and(|at| at <= now) {
        *deadline = None;
        return true;
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    const STEP: Duration = Duration::from_secs(4);

    fn observed(status: SessionState) -> Observation {
        Observation {
            session_id: "s".to_string(),
            status,
            upkeep: false,
            background_open: false,
            failed: false,
            set_aside: false,
            notify: true,
            unattended: false,
            needs_user: None,
            silenced: false,
            last_prompt_at: None,
            oldest_ask: None,
            said: Said::default(),
        }
    }

    fn needs_user(status: SessionState, reason: &str) -> Observation {
        Observation {
            needs_user: Some(reason.to_string()),
            ..observed(status)
        }
    }

    fn waiting_on(ask: u64) -> Observation {
        Observation {
            oldest_ask: Some(Arrival(ask)),
            ..observed(SessionState::RequiresAction)
        }
    }

    fn idle_on(ask: u64) -> Observation {
        Observation {
            oldest_ask: Some(Arrival(ask)),
            ..needs_user(SessionState::Idle, "background ask")
        }
    }

    struct Run {
        tracker: Tracker,
        now: Instant,
    }

    impl Run {
        fn new() -> Self {
            Self {
                tracker: Tracker::new(Timings::default()),
                now: Instant::now(),
            }
        }

        fn see(&mut self, observation: Observation) {
            self.tracker.observe(observation, self.now);
        }

        fn elapse(&mut self) -> Vec<PushEvent> {
            self.now += STEP;
            self.tracker
                .take_due(self.now)
                .into_iter()
                .map(|(event, _)| event)
                .collect()
        }
    }

    #[test]
    fn an_upkeep_turn_finishes_nothing() {
        let mut run = Run::new();
        run.see(Observation {
            upkeep: true,
            ..observed(SessionState::Running)
        });
        run.see(observed(SessionState::Idle));
        assert_eq!(run.elapse(), []);
        assert_eq!(run.elapse(), []);
    }

    #[test]
    fn an_upkeep_turn_the_agent_works_in_finishes() {
        let mut run = Run::new();
        run.see(Observation {
            upkeep: true,
            ..observed(SessionState::Running)
        });
        run.see(observed(SessionState::Running));
        run.see(observed(SessionState::Idle));
        assert_eq!(run.elapse(), [PushEvent::Finished]);
    }

    #[test]
    fn needs_you_waits_out_the_hold() {
        let mut run = Run::new();
        run.see(observed(SessionState::Running));
        run.see(observed(SessionState::RequiresAction));
        assert_eq!(run.tracker.take_due(run.now), []);
        assert_eq!(run.elapse(), [PushEvent::NeedsUser]);
        assert_eq!(run.elapse(), []);
    }

    #[test]
    fn needs_user_waits_out_the_hold_then_needs_you() {
        let mut run = Run::new();
        run.see(observed(SessionState::Running));
        run.see(Observation {
            background_open: true,
            ..needs_user(SessionState::Idle, "merge")
        });
        assert_eq!(run.tracker.take_due(run.now), []);
        assert_eq!(run.elapse(), [PushEvent::NeedsUser]);
        assert_eq!(run.elapse(), []);
    }

    #[test]
    fn needs_user_during_the_calling_turn_tells_nothing() {
        let mut run = Run::new();
        run.see(needs_user(SessionState::Running, "merge"));
        assert_eq!(run.elapse(), []);
    }

    #[test]
    fn a_turn_inside_the_hold_cancels_it() {
        let mut run = Run::new();
        run.see(needs_user(SessionState::Idle, "merge"));
        run.see(observed(SessionState::Running));
        assert_eq!(run.elapse(), []);
    }

    #[test]
    fn another_observation_inside_the_hold_keeps_it_running() {
        let mut run = Run::new();
        run.see(needs_user(SessionState::Idle, "merge"));
        run.see(needs_user(SessionState::Idle, "merge"));
        assert_eq!(run.elapse(), [PushEvent::NeedsUser]);
    }

    #[test]
    fn needs_user_replaces_finished() {
        let mut run = Run::new();
        run.see(observed(SessionState::Running));
        run.see(needs_user(SessionState::Idle, "merge"));
        assert_eq!(run.elapse(), [PushEvent::NeedsUser]);
        assert_eq!(run.elapse(), []);
    }

    #[test]
    fn the_same_reason_is_told_once_across_a_wake() {
        let mut run = Run::new();
        run.see(needs_user(SessionState::Idle, "merge"));
        assert_eq!(run.elapse(), [PushEvent::NeedsUser]);
        run.see(observed(SessionState::Running));
        run.see(needs_user(SessionState::Idle, "merge"));
        assert_eq!(run.elapse(), []);
        run.see(observed(SessionState::Running));
        run.see(needs_user(SessionState::Idle, "rebase"));
        assert_eq!(run.elapse(), [PushEvent::NeedsUser]);
    }

    #[test]
    fn a_turn_that_ends_on_a_dismissed_reason_tells_nothing() {
        let mut run = Run::new();
        run.see(observed(SessionState::Running));
        run.see(Observation {
            silenced: true,
            background_open: true,
            ..observed(SessionState::Idle)
        });
        assert_eq!(run.elapse(), []);
        run.see(Observation {
            silenced: true,
            ..observed(SessionState::Idle)
        });
        assert_eq!(run.elapse(), []);
    }

    #[test]
    fn a_prompt_lets_the_same_reason_be_told_again() {
        let mut run = Run::new();
        run.see(needs_user(SessionState::Idle, "merge"));
        assert_eq!(run.elapse(), [PushEvent::NeedsUser]);
        run.see(Observation {
            last_prompt_at: Some(1),
            ..observed(SessionState::Running)
        });
        run.see(Observation {
            last_prompt_at: Some(1),
            ..needs_user(SessionState::Idle, "merge")
        });
        assert_eq!(run.elapse(), [PushEvent::NeedsUser]);
    }

    #[test]
    fn silent_while_set_aside_and_on_bringing_back() {
        let mut run = Run::new();
        run.see(Observation {
            set_aside: true,
            ..needs_user(SessionState::Idle, "merge")
        });
        assert_eq!(run.elapse(), []);
        run.see(needs_user(SessionState::Idle, "merge"));
        assert_eq!(run.elapse(), []);
    }

    #[test]
    fn setting_aside_inside_the_hold_cancels_it() {
        let mut run = Run::new();
        run.see(needs_user(SessionState::Idle, "merge"));
        run.see(Observation {
            set_aside: true,
            ..needs_user(SessionState::Idle, "merge")
        });
        assert_eq!(run.elapse(), []);
    }

    #[test]
    fn a_restored_session_pushes_nothing() {
        let mut run = Run::new();
        run.see(needs_user(SessionState::Asleep, "merge"));
        assert_eq!(run.elapse(), []);
        run.see(needs_user(SessionState::Idle, "merge"));
        assert_eq!(run.elapse(), []);
    }

    fn restored(run: &mut Run, needs_user: Option<&str>, asking: bool) {
        run.tracker.restored(
            "s".to_string(),
            Waiting {
                needs_user: needs_user.map(str::to_string),
                asking,
            },
        );
    }

    #[test]
    fn a_reattached_session_still_needing_a_user_pushes_nothing() {
        let mut run = Run::new();
        restored(&mut run, Some("merge"), false);
        run.see(needs_user(SessionState::Idle, "merge"));
        assert_eq!(run.elapse(), []);
        run.see(observed(SessionState::Running));
        run.see(needs_user(SessionState::Idle, "rebase"));
        assert_eq!(run.elapse(), [PushEvent::NeedsUser]);
    }

    #[test]
    fn a_reattach_seen_before_the_restored_list_pushes_nothing() {
        let mut run = Run::new();
        run.see(needs_user(SessionState::Idle, "merge"));
        restored(&mut run, Some("merge"), false);
        assert_eq!(run.elapse(), []);
    }

    #[test]
    fn the_next_ask_waits_out_a_hold_of_its_own() {
        let mut run = Run::new();
        run.see(waiting_on(1));
        assert_eq!(run.elapse(), [PushEvent::NeedsUser]);
        run.see(waiting_on(2));
        assert_eq!(run.tracker.take_due(run.now), []);
        assert_eq!(run.elapse(), [PushEvent::NeedsUser]);
        run.see(waiting_on(2));
        assert_eq!(run.elapse(), []);
    }

    #[test]
    fn an_answer_inside_the_hold_restarts_it_for_the_next_ask() {
        let mut run = Run::new();
        run.see(waiting_on(1));
        run.now += Duration::from_secs(2);
        run.see(waiting_on(2));
        run.now += Duration::from_secs(2);
        assert_eq!(run.tracker.take_due(run.now), []);
        run.see(observed(SessionState::Running));
        assert_eq!(run.elapse(), []);
    }

    #[test]
    fn an_idle_sessions_next_background_ask_pushes() {
        let mut run = Run::new();
        run.see(idle_on(1));
        assert_eq!(run.elapse(), [PushEvent::NeedsUser]);
        run.see(idle_on(1));
        assert_eq!(run.elapse(), []);
        run.see(idle_on(2));
        assert_eq!(run.elapse(), [PushEvent::NeedsUser]);
    }

    #[test]
    fn a_background_ask_raised_once_the_last_is_answered_pushes() {
        let mut run = Run::new();
        run.see(idle_on(1));
        assert_eq!(run.elapse(), [PushEvent::NeedsUser]);
        run.see(observed(SessionState::Idle));
        run.see(idle_on(2));
        assert_eq!(run.elapse(), [PushEvent::NeedsUser]);
    }

    #[test]
    fn a_background_ask_that_became_the_oldest_in_a_turn_pushes_once_idle() {
        let mut run = Run::new();
        run.see(idle_on(1));
        assert_eq!(run.elapse(), [PushEvent::NeedsUser]);
        run.see(Observation {
            status: SessionState::Running,
            ..idle_on(2)
        });
        assert_eq!(run.elapse(), []);
        run.see(idle_on(2));
        assert_eq!(run.elapse(), [PushEvent::NeedsUser]);
    }

    #[test]
    fn a_set_aside_idle_session_tells_no_next_ask_even_once_brought_back() {
        let mut run = Run::new();
        run.see(idle_on(1));
        assert_eq!(run.elapse(), [PushEvent::NeedsUser]);
        run.see(Observation {
            set_aside: true,
            ..idle_on(2)
        });
        assert_eq!(run.elapse(), []);
        run.see(idle_on(2));
        assert_eq!(run.elapse(), []);
    }

    #[test]
    fn entering_requires_action_pushes_though_the_oldest_ask_was_told() {
        let mut run = Run::new();
        run.see(idle_on(1));
        assert_eq!(run.elapse(), [PushEvent::NeedsUser]);
        run.see(observed(SessionState::Running));
        run.see(waiting_on(1));
        assert_eq!(run.elapse(), [PushEvent::NeedsUser]);
    }

    #[test]
    fn a_reheld_ask_pushes_nothing_and_the_one_behind_it_does() {
        for late in [false, true] {
            for ask in [waiting_on, idle_on] {
                let mut run = Run::new();
                if !late {
                    restored(&mut run, None, true);
                }
                run.see(ask(1));
                if late {
                    restored(&mut run, None, true);
                }
                run.see(ask(1));
                assert_eq!(run.elapse(), []);
                run.see(ask(2));
                assert_eq!(run.elapse(), [PushEvent::NeedsUser]);
            }
        }
    }

    #[test]
    fn a_reheld_background_ask_on_a_session_already_seen_idle_pushes_nothing() {
        let mut run = Run::new();
        restored(&mut run, None, true);
        run.see(observed(SessionState::Idle));
        run.see(idle_on(1));
        assert_eq!(run.elapse(), []);
        run.see(idle_on(2));
        assert_eq!(run.elapse(), [PushEvent::NeedsUser]);
    }

    #[test]
    fn an_ask_registered_behind_a_later_one_is_the_one_told() {
        let mut run = Run::new();
        restored(&mut run, None, true);
        run.see(waiting_on(2));
        run.see(waiting_on(1));
        assert_eq!(run.elapse(), []);
        run.see(waiting_on(2));
        assert_eq!(run.elapse(), [PushEvent::NeedsUser]);
    }

    #[test]
    fn a_reheld_ask_pushes_nothing_and_the_next_ask_does() {
        let mut run = Run::new();
        restored(&mut run, None, true);
        run.see(observed(SessionState::Running));
        run.see(observed(SessionState::RequiresAction));
        assert_eq!(run.elapse(), []);
        run.see(observed(SessionState::Running));
        run.see(observed(SessionState::RequiresAction));
        assert_eq!(run.elapse(), [PushEvent::NeedsUser]);
    }

    #[test]
    fn a_reheld_ask_seen_before_the_restored_list_pushes_nothing() {
        let mut run = Run::new();
        run.see(observed(SessionState::RequiresAction));
        restored(&mut run, None, true);
        assert_eq!(run.elapse(), []);
    }

    #[test]
    fn a_reheld_background_ask_on_an_idle_session_pushes_nothing() {
        let mut run = Run::new();
        restored(&mut run, None, true);
        run.see(needs_user(SessionState::Idle, "background ask"));
        assert_eq!(run.elapse(), []);
        run.see(observed(SessionState::Idle));
        run.see(needs_user(SessionState::Idle, "merge"));
        assert_eq!(run.elapse(), [PushEvent::NeedsUser]);
    }

    #[test]
    fn a_reheld_background_ask_seen_before_the_restored_list_pushes_nothing() {
        let mut run = Run::new();
        run.see(needs_user(SessionState::Idle, "background ask"));
        restored(&mut run, None, true);
        assert_eq!(run.elapse(), []);
    }

    #[test]
    fn a_held_ask_and_a_restored_reason_both_count() {
        let mut run = Run::new();
        restored(&mut run, Some("merge"), false);
        restored(&mut run, None, true);
        run.see(needs_user(SessionState::Idle, "merge"));
        run.see(observed(SessionState::RequiresAction));
        assert_eq!(run.elapse(), []);
    }

    #[test]
    fn a_new_ask_on_a_restored_session_that_held_none_pushes() {
        let mut run = Run::new();
        restored(&mut run, Some("merge"), false);
        run.see(observed(SessionState::RequiresAction));
        assert_eq!(run.elapse(), [PushEvent::NeedsUser]);
    }

    #[test]
    fn a_prompt_forgets_a_reheld_ask_never_raised() {
        let mut run = Run::new();
        restored(&mut run, None, true);
        run.see(observed(SessionState::Idle));
        run.see(Observation {
            last_prompt_at: Some(1),
            ..observed(SessionState::Running)
        });
        run.see(Observation {
            last_prompt_at: Some(1),
            ..observed(SessionState::RequiresAction)
        });
        assert_eq!(run.elapse(), [PushEvent::NeedsUser]);
    }

    #[test]
    fn a_new_sessions_first_observation_needing_a_user_pushes() {
        let mut run = Run::new();
        run.see(needs_user(SessionState::Idle, "merge"));
        assert_eq!(run.elapse(), [PushEvent::NeedsUser]);
    }

    #[test]
    fn notify_false_silences_needs_user() {
        let mut run = Run::new();
        run.see(Observation {
            notify: false,
            ..needs_user(SessionState::Idle, "merge")
        });
        assert_eq!(run.elapse(), []);
    }

    #[test]
    fn leaving_requires_action_cancels_the_hold() {
        let mut run = Run::new();
        run.see(observed(SessionState::RequiresAction));
        run.see(observed(SessionState::Running));
        assert_eq!(run.elapse(), []);
    }

    #[test]
    fn background_open_stays_silent_until_it_closes() {
        let mut run = Run::new();
        run.see(observed(SessionState::Running));
        run.see(Observation {
            background_open: true,
            ..observed(SessionState::Idle)
        });
        assert_eq!(run.elapse(), []);
        run.see(observed(SessionState::Idle));
        assert_eq!(run.elapse(), [PushEvent::Finished]);
    }

    #[test]
    fn background_work_opened_on_an_idle_session_finishes_when_it_closes() {
        let mut run = Run::new();
        run.see(observed(SessionState::Idle));
        run.see(Observation {
            background_open: true,
            ..observed(SessionState::Idle)
        });
        run.see(observed(SessionState::Idle));
        assert_eq!(run.elapse(), [PushEvent::Finished]);
    }

    #[test]
    fn a_failed_turn_sends_failed_and_not_finished() {
        let mut run = Run::new();
        run.see(observed(SessionState::Running));
        run.see(observed(SessionState::Idle));
        run.see(Observation {
            failed: true,
            ..observed(SessionState::Idle)
        });
        assert_eq!(run.elapse(), [PushEvent::Failed]);
    }

    #[test]
    fn a_failure_already_told_does_not_fail_again_without_a_new_turn() {
        let failed = |status| Observation {
            failed: true,
            ..observed(status)
        };
        let mut run = Run::new();
        run.see(failed(SessionState::Running));
        run.see(failed(SessionState::Idle));
        assert_eq!(run.elapse(), [PushEvent::Failed]);

        run.see(Observation {
            background_open: true,
            ..failed(SessionState::Idle)
        });
        run.see(failed(SessionState::Idle));
        assert_eq!(run.elapse(), [PushEvent::Finished]);

        run.see(failed(SessionState::Running));
        run.see(failed(SessionState::Idle));
        assert_eq!(run.elapse(), [PushEvent::Failed]);
    }

    #[test]
    fn a_failed_turn_whose_background_work_outlives_it_fails_when_that_work_ends() {
        let failed = |status| Observation {
            failed: true,
            ..observed(status)
        };
        let mut run = Run::new();
        run.see(failed(SessionState::Running));
        run.see(Observation {
            background_open: true,
            ..failed(SessionState::Idle)
        });
        assert_eq!(run.elapse(), []);
        run.see(failed(SessionState::Idle));
        assert_eq!(run.elapse(), [PushEvent::Failed]);
    }

    #[test]
    fn going_to_sleep_during_the_hold_sends_nothing() {
        let mut run = Run::new();
        run.see(observed(SessionState::RequiresAction));
        run.see(observed(SessionState::Asleep));
        assert_eq!(run.elapse(), []);
    }

    #[test]
    fn a_wake_up_inside_the_debounce_fires_once() {
        let mut run = Run::new();
        run.see(observed(SessionState::Running));
        run.see(observed(SessionState::Idle));
        run.see(observed(SessionState::Running));
        run.see(observed(SessionState::Idle));
        assert_eq!(run.elapse(), [PushEvent::Finished]);
        run.see(observed(SessionState::Idle));
        assert_eq!(run.elapse(), []);
    }

    #[test]
    fn set_aside_sends_only_needs_you() {
        let set_aside = |status| Observation {
            set_aside: true,
            ..observed(status)
        };
        let mut run = Run::new();
        run.see(set_aside(SessionState::RequiresAction));
        assert_eq!(run.elapse(), [PushEvent::NeedsUser]);
        run.see(set_aside(SessionState::Idle));
        assert_eq!(run.elapse(), []);
        run.see(set_aside(SessionState::Lost));
        assert_eq!(run.elapse(), []);
    }

    #[test]
    fn unattended_sends_needs_you_failed_and_lost_but_never_finished() {
        let unattended = |status| Observation {
            unattended: true,
            ..observed(status)
        };
        let mut run = Run::new();
        run.see(unattended(SessionState::Running));
        run.see(unattended(SessionState::Idle));
        assert_eq!(run.elapse(), []);
        run.see(unattended(SessionState::RequiresAction));
        assert_eq!(run.elapse(), [PushEvent::NeedsUser]);
        run.see(unattended(SessionState::Running));
        run.see(Observation {
            failed: true,
            ..unattended(SessionState::Idle)
        });
        assert_eq!(run.elapse(), [PushEvent::Failed]);
        run.see(unattended(SessionState::Lost));
        assert_eq!(run.elapse(), [PushEvent::Lost]);
    }

    #[test]
    fn lost_fires_at_once() {
        let mut run = Run::new();
        run.see(observed(SessionState::Running));
        run.see(observed(SessionState::Lost));
        let due = run.tracker.take_due(run.now);
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].0, PushEvent::Lost);
        assert_eq!(due[0].1.session_id, "s");
    }

    #[test]
    fn notify_false_sends_nothing() {
        let silent = |status| Observation {
            notify: false,
            ..observed(status)
        };
        let mut run = Run::new();
        run.see(silent(SessionState::RequiresAction));
        assert_eq!(run.elapse(), []);
        run.see(silent(SessionState::Idle));
        assert_eq!(run.elapse(), []);
        run.see(silent(SessionState::Lost));
        assert_eq!(run.elapse(), []);
    }

    #[test]
    fn an_asleep_first_observation_sends_nothing() {
        let mut run = Run::new();
        run.see(observed(SessionState::Asleep));
        assert_eq!(run.tracker.next_due(), None);
        run.see(observed(SessionState::Idle));
        assert_eq!(run.elapse(), []);
    }

    #[test]
    fn going_to_sleep_inside_the_debounce_sends_nothing() {
        let mut run = Run::new();
        run.see(observed(SessionState::Running));
        run.see(observed(SessionState::Idle));
        run.see(observed(SessionState::Asleep));
        assert_eq!(run.elapse(), []);
    }

    #[test]
    fn forgetting_a_session_drops_what_was_due() {
        let mut run = Run::new();
        run.see(observed(SessionState::RequiresAction));
        run.tracker.forget("s");
        assert_eq!(run.tracker.next_due(), None);
        assert_eq!(run.elapse(), []);
    }
}
