//! Which events reach one promoted connection, the `accounts` topic aside: the protocol
//! specification's *Subscriptions* page, § What a connection receives.

use std::collections::HashMap;

use serde_json::Value;
use uniji_protocol::active::{self, ActiveSessions};
use uniji_protocol::archive::ends_activity;
use uniji_protocol::event::Event;
use uniji_protocol::method;
use uniji_protocol::sequence::{Seq, Topic};

use crate::serve::EVENT_BACKLOG;

/// What one connection receives, read by every server's delivery loop.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Delivery {
    acp: bool,
    /// Each topic other than a session's held, with the `seq` it was caught up through; `None`
    /// is every one.
    topics: Option<HashMap<Topic, Seq>>,
    /// The sessions whose events reach the connection, which its session-scoped requests may name.
    active: ActiveSessions,
    setting_up: Option<SettingUp>,
    /// Per session, the last event number its set-up's result already reflects.
    settled_config: HashMap<String, u64>,
    /// Whether the client declared `session.promptSuggestions`.
    suggestions: bool,
    /// Whether the client declared `session.rewind`.
    rewinds: bool,
    /// The `seq` the `auth` topic was caught up through. Only a connection that named it
    /// receives it, whatever `topics` holds.
    auth: Option<Seq>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum SettingUp {
    Named(String),
    Unnamed,
}

/// What a delivery loop does with one event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Verdict {
    /// Sent now.
    Deliver,
    /// Never sent.
    Drop,
    /// Kept in arrival order, and judged again before any later event.
    Hold,
}

impl Delivery {
    /// What a connection receives once `initialize` promotes it: the sessions it sets up, and
    /// the session list and every event on no topic when it declared `sh.uniji/initialize`.
    #[must_use]
    pub fn promoted(declares_uniji: bool) -> Self {
        Self {
            acp: !declares_uniji,
            topics: (!declares_uniji).then(HashMap::new),
            active: ActiveSessions::default(),
            setting_up: None,
            settled_config: HashMap::new(),
            suggestions: false,
            rewinds: false,
            auth: None,
        }
    }

    /// Whether the connection hears `prompt_suggestions_update`, which only a client declaring
    /// `session.promptSuggestions` does.
    #[must_use]
    pub fn hearing_suggestions(mut self, heard: bool) -> Self {
        self.suggestions = heard;
        self
    }

    /// Whether the connection hears `session_rewound`, and which cursors a rewind takes, which
    /// only a client declaring `session.rewind` does.
    #[must_use]
    pub fn hearing_rewinds(mut self, heard: bool) -> Self {
        self.rewinds = heard;
        self
    }

    /// `event` as the connection is sent it: a cursor offers a rewind only where one is heard.
    #[must_use]
    pub fn shaped(&self, mut event: Event) -> Event {
        if !self.rewinds
            && let Event::CursorUpdate(update) = &mut event
        {
            crate::rewind::withhold(&mut update.cursor);
        }
        event
    }

    /// Whether an event on `topic`, numbered `seq`, reaches the connection.
    #[must_use]
    pub fn wants(&self, topic: Option<&Topic>, seq: Option<Seq>) -> bool {
        if let Some(session_id) = topic.and_then(Topic::session_id) {
            return self.active.holds(session_id);
        }
        let follows = |through: Seq| seq.is_none_or(|seq| seq > through);
        if topic == Some(&Topic::Auth) {
            return self.auth.is_some_and(follows);
        }
        let Some(topics) = &self.topics else {
            return true;
        };
        let Some(topic) = topic else {
            return !self.acp;
        };
        topics.get(topic).is_some_and(|&through| follows(through))
    }

    /// [`Delivery::wants`], except that an event a set-up in flight may yet claim is held.
    #[must_use]
    pub fn verdict(&self, topic: Option<&Topic>, seq: Option<Seq>) -> Verdict {
        if self.wants(topic, seq) {
            return Verdict::Deliver;
        }
        let claimable = match (&self.setting_up, topic.and_then(Topic::session_id)) {
            (Some(SettingUp::Named(named)), Some(session_id)) => named == session_id,
            (Some(SettingUp::Unnamed), Some(_)) => true,
            _ => false,
        };
        if claimable {
            Verdict::Hold
        } else {
            Verdict::Drop
        }
    }

    /// [`Delivery::verdict`] for `event`, numbered `number` in send order, except that the
    /// connection hears no `config_option_update` its own set-up raised, since the result carries
    /// the set, no suggestion or rewind it did not declare, and no `elicitation/complete`, which
    /// [`crate::questions::Asked`] sends only where it asked. A sub-agent's event, `via` its root
    /// session, reaches the connection while that root is active on it.
    #[must_use]
    pub fn judge(
        &self,
        event: &Event,
        seq: Option<Seq>,
        number: u64,
        via: Option<&str>,
    ) -> Verdict {
        if matches!(event, Event::SessionPromptSuggestionsUpdate(_)) && !self.suggestions {
            return Verdict::Drop;
        }
        if matches!(event, Event::SessionRewound(_)) && !self.rewinds {
            return Verdict::Drop;
        }
        if matches!(event, Event::ElicitationComplete(_)) {
            return Verdict::Drop;
        }
        let verdict = self.judge_on_topic(event, seq, number);
        if verdict != Verdict::Deliver && via.is_some_and(|root| self.active.holds(root)) {
            return Verdict::Deliver;
        }
        verdict
    }

    fn judge_on_topic(&self, event: &Event, seq: Option<Seq>, number: u64) -> Verdict {
        let topic = event.topic();
        if let (Event::SessionConfigChanged(_), Some(session_id)) =
            (event, topic.as_ref().and_then(Topic::session_id))
            && (self.setting_up_quiets(session_id)
                || self
                    .settled_config
                    .get(session_id)
                    .is_some_and(|&through| number <= through))
        {
            return Verdict::Drop;
        }
        self.verdict(topic.as_ref(), seq)
    }

    /// Marks every `config_option_update` of `session_id` numbered up to `through` as one the
    /// set-up's result already carried, for a delivery loop that judges an event after the set-up
    /// settled.
    pub fn settle_config(&mut self, session_id: &str, through: u64) {
        self.settled_config.insert(session_id.to_owned(), through);
    }

    /// The session `verb` set up, once `result` answered it.
    #[must_use]
    pub fn set_up_session(verb: &SetUpVerb, result: &Value) -> Option<String> {
        match verb {
            SetUpVerb::Created => active::named(result).map(str::to_owned),
            SetUpVerb::Resumed(session_id) => Some(session_id.clone()),
            SetUpVerb::Ended(_) => None,
        }
    }

    fn setting_up_quiets(&self, session_id: &str) -> bool {
        match &self.setting_up {
            Some(SettingUp::Named(named)) => named == session_id,
            Some(SettingUp::Unnamed) => !self.active.holds(session_id),
            None => false,
        }
    }

    /// The topics other than a session's the connection named; `None` while it receives every one.
    #[must_use]
    pub fn topics(&self) -> Option<&HashMap<Topic, Seq>> {
        self.topics.as_ref()
    }

    /// The sessions active on the connection, whose events it receives.
    #[must_use]
    pub fn active(&self) -> &ActiveSessions {
        &self.active
    }

    /// Adds `topic`, caught up through `through`. A session's topic is not named: its events
    /// follow the session's activity on the connection. The `auth` topic adds itself alone, and
    /// narrows nothing.
    pub fn subscribe(&mut self, topic: Topic, through: Seq) {
        if topic.session_id().is_some() {
            return;
        }
        if topic == Topic::Auth {
            self.auth = Some(through);
            return;
        }
        self.topics
            .get_or_insert_with(HashMap::new)
            .insert(topic, through);
    }

    /// Called before `verb` runs, so the events it may set up are held until [`Delivery::answered`].
    pub fn setting_up(&mut self, verb: &SetUpVerb) {
        self.setting_up = match verb {
            SetUpVerb::Created => Some(SettingUp::Unnamed),
            SetUpVerb::Resumed(session_id) => Some(SettingUp::Named(session_id.clone())),
            SetUpVerb::Ended(_) => None,
        };
    }

    /// Settles `verb`, applying what it set up or ended when `result` answered it. A refused
    /// request changes nothing.
    pub fn answered(&mut self, verb: &SetUpVerb, result: Option<&Value>) {
        self.setting_up = None;
        let Some(result) = result else {
            return;
        };
        match verb {
            SetUpVerb::Created => {
                if let Some(session_id) = active::named(result) {
                    self.active.activate(session_id);
                }
            }
            SetUpVerb::Resumed(session_id) => self.active.activate(session_id),
            SetUpVerb::Ended(session_id) if ends_activity(result) => self.active.end(session_id),
            SetUpVerb::Ended(_) => {}
        }
    }

    /// Whether the connection's `initialize` declared no `sh.uniji/initialize`.
    #[must_use]
    pub fn is_acp(&self) -> bool {
        self.acp
    }
}

/// A request that sets up a session on the connection, or ends its activity there.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum SetUpVerb {
    /// `session/new`, or `session/fork`, which creates the session it answers with.
    Created,
    /// `session/resume`.
    Resumed(String),
    /// `session/close`, `session/archive` or `session/delete`.
    Ended(String),
}

impl SetUpVerb {
    /// The verb `method` is, read before `params` are handed on.
    #[must_use]
    pub fn of(method: &str, params: &Value) -> Option<Self> {
        let named = || active::named(params).map(str::to_owned);
        match method {
            method::NEW_SESSION | method::FORK => Some(Self::Created),
            method::RESUME => named().map(Self::Resumed),
            method::CLOSE | method::ARCHIVE | method::DELETE => named().map(Self::Ended),
            _ => None,
        }
    }
}

/// Events held while a set-up is in flight, in arrival order.
#[derive(Debug)]
pub struct Held<T>(Vec<T>);

impl<T> Default for Held<T> {
    fn default() -> Self {
        Self(Vec::new())
    }
}

/// More events held than a connection may fall behind by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Overflow;

impl<T> Held<T> {
    /// Keeps `event` until a later judgement sends or drops it.
    ///
    /// # Errors
    ///
    /// [`Overflow`]: the connection is closed, as one that falls behind is.
    pub fn hold(&mut self, event: T) -> Result<(), Overflow> {
        if self.0.len() >= EVENT_BACKLOG {
            return Err(Overflow);
        }
        self.0.push(event);
        Ok(())
    }

    /// Whether nothing is held.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The held events `judge` now delivers, oldest first. Those it drops go, and those it
    /// still holds stay, in order.
    pub fn release(&mut self, mut judge: impl FnMut(&T) -> Verdict) -> Vec<T> {
        let mut delivered = Vec::new();
        let mut kept = Vec::new();
        for event in self.0.drain(..) {
            match judge(&event) {
                Verdict::Deliver => delivered.push(event),
                Verdict::Hold => kept.push(event),
                Verdict::Drop => {}
            }
        }
        self.0 = kept;
        delivered
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used)]

    use serde_json::json;

    use super::*;

    fn session(id: &str) -> Topic {
        Topic::Session(id.to_owned())
    }

    fn judged(delivery: &Delivery) -> impl FnMut(&Topic) -> Verdict + '_ {
        |topic| delivery.verdict(Some(topic), None)
    }

    #[test]
    fn the_auth_topic_is_received_once_named_and_narrows_nothing() {
        for declares_uniji in [true, false] {
            let mut delivery = Delivery::promoted(declares_uniji);
            let listed = delivery.wants(Some(&Topic::Sessions), Some(1));
            assert!(!delivery.wants(Some(&Topic::Auth), Some(4)));

            delivery.subscribe(Topic::Auth, 3);

            assert!(!delivery.wants(Some(&Topic::Auth), Some(3)), "read already");
            assert!(delivery.wants(Some(&Topic::Auth), Some(4)));
            assert_eq!(delivery.wants(Some(&Topic::Sessions), Some(1)), listed);
        }
    }

    #[test]
    fn a_uniji_client_receives_the_session_list_and_the_sessions_active_on_it() {
        let mut delivery = Delivery::promoted(true);
        assert!(!delivery.wants(Some(&session("s1")), Some(3)));
        assert!(delivery.wants(Some(&Topic::Sessions), Some(1)));
        assert!(delivery.wants(None, None));

        let resumed = SetUpVerb::Resumed("s1".into());
        delivery.setting_up(&resumed);
        delivery.answered(&resumed, Some(&json!({})));
        assert!(delivery.wants(Some(&session("s1")), Some(3)));
        assert!(!delivery.wants(Some(&session("s2")), None));

        delivery.subscribe(session("s2"), 0);
        assert!(
            !delivery.wants(Some(&session("s2")), None),
            "a session is not named"
        );
        delivery.subscribe(Topic::Sessions, 5);
        assert!(!delivery.wants(Some(&Topic::Sessions), Some(5)));
        assert!(delivery.wants(Some(&Topic::Sessions), Some(6)));
        assert!(delivery.wants(None, None));
    }

    #[test]
    fn an_acp_client_receives_the_sessions_it_set_up_and_nothing_else() {
        let mut delivery = Delivery::promoted(false);
        assert!(!delivery.wants(Some(&session("s1")), Some(1)));
        assert!(!delivery.wants(Some(&Topic::Sessions), Some(1)));
        assert!(!delivery.wants(None, None));

        let created = SetUpVerb::of(method::FORK, &json!({"sessionId": "s0"})).expect("a set-up");
        assert_eq!(created, SetUpVerb::Created);
        delivery.setting_up(&created);
        delivery.answered(&created, Some(&json!({"sessionId": "s1"})));
        assert!(delivery.wants(Some(&session("s1")), Some(1)));
        assert!(!delivery.wants(Some(&session("s0")), Some(1)));
        assert!(!delivery.wants(None, None));
        assert!(delivery.active().holds("s1"));

        let close = SetUpVerb::of(method::CLOSE, &json!({"sessionId": "s1"})).expect("a close");
        delivery.answered(&close, Some(&json!({})));
        assert!(!delivery.wants(Some(&session("s1")), Some(2)));
    }

    #[test]
    fn archiving_or_deleting_a_session_ends_its_delivery() {
        for verb in [method::ARCHIVE, method::DELETE] {
            let mut delivery = Delivery::promoted(true);
            delivery.answered(&SetUpVerb::Resumed("s1".into()), Some(&json!({})));
            let ended = SetUpVerb::of(verb, &json!({"sessionId": "s1"})).expect("an end");
            assert_eq!(ended, SetUpVerb::Ended("s1".into()));
            delivery.answered(&ended, Some(&json!({})));
            assert!(!delivery.wants(Some(&session("s1")), None), "{verb}");
        }
    }

    #[test]
    fn a_refused_set_up_sets_nothing_up() {
        for declares_uniji in [true, false] {
            let mut delivery = Delivery::promoted(declares_uniji);
            let verb = SetUpVerb::Resumed("s1".into());
            delivery.setting_up(&verb);
            delivery.answered(&verb, None);
            assert_eq!(delivery.verdict(Some(&session("s1")), None), Verdict::Drop);
        }
    }

    #[test]
    fn an_archive_answered_checking_keeps_its_delivery() {
        let mut delivery = Delivery::promoted(true);
        delivery.answered(&SetUpVerb::Resumed("s1".into()), Some(&json!({})));
        let checking =
            serde_json::to_value(uniji_protocol::archive::archive_checking()).expect("encodes");

        delivery.answered(&SetUpVerb::Ended("s1".into()), Some(&checking));

        assert!(delivery.wants(Some(&session("s1")), Some(1)));
    }

    #[test]
    fn a_session_resumed_twice_ends_with_one_close() {
        let mut delivery = Delivery::promoted(false);
        let verb = SetUpVerb::Resumed("s1".into());
        delivery.answered(&verb, Some(&json!({})));
        delivery.answered(&verb, Some(&json!({})));
        delivery.answered(&SetUpVerb::Ended("s1".into()), Some(&json!({})));
        assert!(!delivery.wants(Some(&session("s1")), None));
    }

    fn config_changed(session_id: &str) -> Event {
        Event::SessionConfigChanged(
            uniji_protocol::session_options::SessionConfigChangedNotification {
                session_id: session_id.to_owned(),
                config_options: Vec::new(),
            },
        )
    }

    #[test]
    fn a_connection_hears_no_config_change_its_own_set_up_raises() {
        let mut delivery = Delivery::promoted(true);
        let resumed = SetUpVerb::Resumed("s1".into());
        delivery.answered(&resumed, Some(&json!({})));
        delivery.setting_up(&resumed);
        assert_eq!(
            delivery.judge(&config_changed("s1"), Some(4), 1, None),
            Verdict::Drop
        );
        delivery.answered(&resumed, Some(&json!({})));
        assert_eq!(
            delivery.judge(&config_changed("s1"), Some(5), 2, None),
            Verdict::Deliver
        );

        delivery.setting_up(&SetUpVerb::Created);
        assert_eq!(
            delivery.judge(&config_changed("s2"), Some(1), 3, None),
            Verdict::Drop
        );
        assert_eq!(
            delivery.judge(&config_changed("s1"), Some(6), 4, None),
            Verdict::Deliver
        );
    }

    #[test]
    fn a_config_change_judged_after_its_set_up_settled_is_still_quiet() {
        let mut delivery = Delivery::promoted(false);
        delivery.setting_up(&SetUpVerb::Created);
        let created = SetUpVerb::Created;
        let result = json!({"sessionId": "s1"});
        delivery.answered(&created, Some(&result));
        let session_id = Delivery::set_up_session(&created, &result).expect("a session");
        delivery.settle_config(&session_id, 7);
        assert_eq!(
            delivery.judge(&config_changed("s1"), Some(2), 7, None),
            Verdict::Drop
        );
        assert_eq!(
            delivery.judge(&config_changed("s1"), Some(3), 8, None),
            Verdict::Deliver
        );
    }

    #[test]
    fn a_set_up_in_flight_holds_what_it_may_claim() {
        let mut delivery = Delivery::promoted(true);
        delivery.setting_up(&SetUpVerb::Resumed("s1".into()));
        assert_eq!(
            delivery.verdict(Some(&session("s1")), Some(1)),
            Verdict::Hold
        );
        assert_eq!(
            delivery.verdict(Some(&session("s2")), Some(1)),
            Verdict::Drop
        );
        assert_eq!(
            delivery.verdict(Some(&Topic::Sessions), Some(1)),
            Verdict::Deliver
        );

        delivery.setting_up(&SetUpVerb::Created);
        assert_eq!(delivery.verdict(Some(&session("s2")), None), Verdict::Hold);
        assert_eq!(delivery.verdict(None, None), Verdict::Deliver);

        let mut held = Held::default();
        let topics = ["s1", "s2", "s3"].map(session);
        for topic in &topics {
            held.hold(topic.clone()).expect("room");
        }
        assert_eq!(held.release(judged(&delivery)), Vec::<Topic>::new());
        delivery.answered(&SetUpVerb::Created, Some(&json!({"sessionId": "s2"})));
        delivery.setting_up(&SetUpVerb::Resumed("s3".into()));
        assert_eq!(
            held.release(judged(&delivery)),
            vec![session("s2")],
            "a settled set-up releases while another is in flight"
        );
        delivery.answered(&SetUpVerb::Resumed("s3".into()), Some(&json!({})));
        assert_eq!(held.release(judged(&delivery)), vec![session("s3")]);
    }

    #[test]
    fn holding_past_the_backlog_overflows() {
        let mut held = Held::default();
        for event in 0..EVENT_BACKLOG {
            held.hold(event).expect("room");
        }
        assert_eq!(held.hold(EVENT_BACKLOG), Err(Overflow));
    }

    fn suggestions(session_id: &str) -> Event {
        Event::SessionPromptSuggestionsUpdate(
            uniji_protocol::prompt::SessionPromptSuggestionsUpdateNotification {
                session_id: session_id.to_owned(),
                suggestions: Vec::new(),
            },
        )
    }

    fn following(session_id: &str) -> Delivery {
        let mut delivery = Delivery::promoted(true);
        delivery.answered(&SetUpVerb::Resumed(session_id.into()), Some(&json!({})));
        delivery
    }

    #[test]
    fn a_suggestion_is_dropped_for_a_client_that_did_not_declare_them() {
        let delivery = following("s1");
        assert_eq!(
            delivery.judge(&suggestions("s1"), None, 1, None),
            Verdict::Drop
        );
    }

    #[test]
    fn a_client_not_declaring_rewind_hears_no_rewound_and_no_rewind_capability() {
        use uniji_protocol::entry::v2;
        use uniji_protocol::session::{
            CursorUpdateNotification, RewindMode, SessionRewoundNotification, prompt_cursor,
        };
        let cursor = |modes: &[RewindMode]| {
            Event::CursorUpdate(CursorUpdateNotification {
                session_id: "s1".to_owned(),
                cursor: prompt_cursor("m1", true, modes),
            })
        };
        let rewound = Event::SessionRewound(SessionRewoundNotification {
            session_id: "s1".to_owned(),
            rewound: v2::SessionRewound::new("before:m1"),
        });
        let offered = cursor(&[RewindMode::Conversation]);

        let plain = following("s1");
        assert_eq!(plain.judge(&rewound, None, 1, None), Verdict::Drop);
        assert_eq!(plain.judge(&offered, None, 1, None), Verdict::Deliver);
        assert_eq!(plain.shaped(offered.clone()), cursor(&[]));

        let declaring = following("s1").hearing_rewinds(true);
        assert_eq!(declaring.judge(&rewound, None, 1, None), Verdict::Deliver);
        assert_eq!(declaring.shaped(offered.clone()), offered);
    }

    #[test]
    fn a_suggestion_is_delivered_to_a_client_that_declared_them() {
        let delivery = following("s1").hearing_suggestions(true);
        assert_eq!(
            delivery.judge(&suggestions("s1"), None, 1, None),
            Verdict::Deliver
        );
    }

    #[test]
    fn a_sub_agent_event_follows_its_root_session() {
        let mut delivery = following("root");
        assert_eq!(
            delivery.judge(&config_changed("child"), Some(1), 1, Some("root")),
            Verdict::Deliver
        );
        delivery.answered(&SetUpVerb::Ended("root".into()), Some(&json!({})));
        assert_eq!(
            delivery.judge(&config_changed("child"), Some(2), 2, Some("root")),
            Verdict::Drop
        );
    }
}
