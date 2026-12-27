//! The editor's prompts not yet answered: which one the daemon's word on a session ends, and how.
//! A v1 prompt is answered when its turn ends, which the daemon says apart from its answer.

use std::collections::{HashMap, VecDeque};

use agent_client_protocol::v1::schema::{PromptResponse, StopReason};
use serde_json::{Value, json};
use uniji_protocol::envelope::RpcError;
use uniji_protocol::event::Event;
use uniji_protocol::prompt::{STOP_CANCELLED, STOP_ERROR, StateUpdateNotification, TurnState};

use super::{INTERNAL_ERROR, editor_error};

/// How a prompt's turn ended.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum End {
    Stopped(String),
    Failed(Option<RpcError>),
    /// The server no longer sees the turn, which the agent may still be running.
    Lost,
}

impl End {
    fn of(stop_reason: &str, error: Option<RpcError>) -> Self {
        if stop_reason == STOP_ERROR {
            Self::Failed(error)
        } else {
            Self::Stopped(stop_reason.to_owned())
        }
    }

    /// The editor's answer: `end_turn` for a stop reason v1 does not name.
    pub(super) fn answer(self) -> Result<PromptResponse, agent_client_protocol::Error> {
        match self {
            Self::Stopped(reason) => Ok(PromptResponse::new(
                serde_json::from_value(reason.into()).unwrap_or(StopReason::EndTurn),
            )),
            Self::Failed(Some(error)) => Err(editor_error(&error)),
            Self::Failed(None) => Err(agent_client_protocol::Error::internal_error()),
            Self::Lost => Err(editor_error(&RpcError::unanswered(
                "The server was lost during this turn, and the agent may still be working. \
                 Load the session again to see where it is.",
            ))),
        }
    }
}

/// A prompt that ended, and where its answer goes.
#[derive(Debug, PartialEq)]
pub(super) struct Ended<A> {
    pub(super) answer: A,
    pub(super) end: End,
}

/// One session's unanswered prompts, each with where its answer goes.
#[derive(Debug)]
pub(super) struct Prompts<A> {
    waiting: HashMap<u64, Waiting<A>>,
    /// Those of `waiting` the daemon inserted, in the order it did: a turn's end is the first
    /// one's.
    inserted: VecDeque<Inserted>,
    load: Option<Load>,
    /// The ends the last load read, for a prompt whose insertion is heard after it.
    read_ends: HashMap<String, End>,
}

#[derive(Debug)]
struct Waiting<A> {
    answer: A,
    /// The editor shows the prompt, as it does not once it loads the session over it.
    shown: bool,
}

#[derive(Debug)]
struct Inserted {
    prompt: u64,
    /// The `user_message` it was recorded as.
    message: Option<String>,
    /// Inserted before the load now running, whose transcript therefore holds it.
    before_load: bool,
}

/// What a load reads of the turns its session's prompts wait on. A turn's `idle` alone does not
/// say which turn it ends here, since the daemon leaves out one its replay covers.
#[derive(Debug, Default)]
struct Load {
    open: Vec<String>,
    /// What ended each `user_message`'s turn.
    ends: HashMap<String, End>,
    error: Option<RpcError>,
    /// What each state raised meanwhile ends, none for one that is not `idle`.
    states: Vec<Option<End>>,
}

impl Load {
    fn read(&mut self, entry: &Value) {
        match entry["sessionUpdate"].as_str() {
            // One raised just before the replay is read again in its place there.
            Some("user_message") => {
                if let Some(message) = entry["messageId"].as_str() {
                    self.ends.remove(message);
                    self.open.retain(|open| open != message);
                    self.open.push(message.to_owned());
                }
            }
            Some("_sh.uniji/error") => self.error = Some(turn_error(entry)),
            Some("_sh.uniji/turn_end") => {
                let reason = entry["stopReason"].as_str().unwrap_or_default();
                let end = End::of(reason, self.error.take());
                let closed = self.open.drain(..).map(|message| (message, end.clone()));
                self.ends.extend(closed);
            }
            _ => {}
        }
    }

    /// The session rests with no stop reason, so each turn the transcript leaves open is lost: a
    /// prompt's entry follows its `running`.
    fn lose_open(&mut self) {
        if self.states.last() == Some(&Some(End::Lost)) {
            let lost = self.open.drain(..).map(|message| (message, End::Lost));
            self.ends.extend(lost);
        }
    }

    fn holds_open(&self, prompt: &Inserted) -> bool {
        let message = prompt.message.as_ref();
        message.is_some_and(|id| self.open.contains(id))
    }

    /// What ended `prompt`, by the transcript, else by the state the session rests in.
    fn end_of(&mut self, prompt: &Inserted) -> Option<End> {
        let message = prompt.message.as_ref();
        if let Some(end) = message.and_then(|id| self.ends.remove(id)) {
            return Some(end);
        }
        let resting = self.states.last()?.as_ref()?;
        // One inserted since may yet run: its answer can overtake the `running` before it.
        if !prompt.before_load || self.holds_open(prompt) {
            return None;
        }
        // A rewind took it off the transcript, so only the session's own states end it.
        let mut ends = self.states.iter().rev().flatten();
        ends.find(|end| **end != End::Lost)
            .or(Some(resting))
            .cloned()
    }
}

/// A turn's error as its `idle` carries it, from the entry that recorded it.
fn turn_error(entry: &Value) -> RpcError {
    let message = entry["message"].as_str().unwrap_or_default();
    let internal = |data| RpcError::new(INTERNAL_ERROR.into(), message).with_data(data);
    if entry["failure"].is_object() {
        return internal(json!({"sessionFailure": entry["failure"]}));
    }
    let code = entry["code"].as_str();
    match code.and_then(|code| code.parse::<i32>().ok()) {
        Some(code) => RpcError::new(code.into(), message),
        None => internal(json!({"code": code})),
    }
}

/// What `event` ends of the turn it is about: none while the turn goes on.
fn end_by(event: &Event) -> Option<End> {
    if let Some(StateUpdateNotification {
        stop_reason: Some(reason),
        error,
        ..
    }) = event.turn_end()
    {
        return Some(End::of(reason, error.clone()));
    }
    matches!(event, Event::StateUpdate(update) if update.state == TurnState::Idle)
        .then_some(End::Lost)
}

impl<A> Default for Prompts<A> {
    fn default() -> Self {
        Self {
            waiting: HashMap::new(),
            inserted: VecDeque::new(),
            load: None,
            read_ends: HashMap::new(),
        }
    }
}

impl<A> Prompts<A> {
    /// The editor sent `prompt`, and shows it.
    pub(super) fn sent(&mut self, prompt: u64, answer: A) {
        let shown = true;
        self.waiting.insert(prompt, Waiting { answer, shown });
    }

    /// The daemon refused `prompt`, which no turn ends.
    pub(super) fn refused(&mut self, prompt: u64) {
        self.waiting.remove(&prompt);
    }

    /// The daemon inserted `prompt`, recorded as `message`, whose turn a load may have read the
    /// end of before this was heard.
    pub(super) fn inserted(&mut self, prompt: u64, message: Option<&str>) -> Option<Ended<A>> {
        if !self.waiting.contains_key(&prompt) {
            return None;
        }
        if self.load.is_none()
            && let Some(end) = message.and_then(|id| self.read_ends.remove(id))
        {
            return self.end(prompt, end);
        }
        self.inserted.push_back(Inserted {
            prompt,
            message: message.map(str::to_owned),
            before_load: false,
        });
        None
    }

    /// The editor starts over on the session, whose prompts still wait on their turns.
    pub(super) fn load(&mut self) {
        for waiting in self.waiting.values_mut() {
            waiting.shown = false;
        }
        for prompt in &mut self.inserted {
            prompt.before_load = true;
        }
        self.load = Some(Load::default());
        self.read_ends.clear();
    }

    /// An entry of the transcript, which only a load reads.
    pub(super) fn read(&mut self, entry: &Value) {
        if let Some(load) = &mut self.load {
            load.read(entry);
        }
    }

    /// The session's state moved. During a load this waits for [`Self::loaded`].
    pub(super) fn moved(&mut self, event: &Event) -> Option<Ended<A>> {
        let end = end_by(event);
        if let Some(load) = &mut self.load {
            load.states.push(end);
            return None;
        }
        self.end_first(end?)
    }

    /// The load is over: each prompt whose turn ended during it, from the transcript when it was
    /// `read` whole, else from each state in turn.
    pub(super) fn loaded(&mut self, read: bool) -> Vec<Ended<A>> {
        let Some(mut load) = self.load.take() else {
            return Vec::new();
        };
        if !read {
            let ends = std::mem::take(&mut load.states).into_iter().flatten();
            return ends
                .filter_map(|end| self.end_after_failure(end, &load))
                .collect();
        }
        load.lose_open();
        let mut ended = Vec::new();
        for prompt in std::mem::take(&mut self.inserted) {
            match load.end_of(&prompt) {
                Some(end) => ended.extend(self.end(prompt.prompt, end)),
                None => self.inserted.push_back(prompt),
            }
        }
        if self.waiting.len() > self.inserted.len() {
            self.read_ends = load.ends;
        }
        ended
    }

    /// The editor no longer holds the session: every prompt, cancelled, since the daemon may drop
    /// the `idle` that would end it.
    pub(super) fn released(self) -> impl Iterator<Item = Ended<A>> {
        self.waiting.into_values().map(|waiting| Ended {
            answer: waiting.answer,
            end: End::Stopped(STOP_CANCELLED.to_owned()),
        })
    }

    /// Whether the editor shows `prompt`, true of one already answered.
    pub(super) fn is_shown(&self, prompt: u64) -> bool {
        self.waiting
            .get(&prompt)
            .is_none_or(|waiting| waiting.shown)
    }

    /// A prompt the editor shows is not yet inserted, so a user message may be its own.
    pub(super) fn inserting(&self) -> bool {
        self.waiting.iter().any(|(id, waiting)| {
            waiting.shown && self.inserted.iter().all(|inserted| inserted.prompt != *id)
        })
    }

    /// A state read before a prompt was inserted loses no turn of it.
    fn end_after_failure(&mut self, end: End, load: &Load) -> Option<Ended<A>> {
        let first = self.inserted.front()?;
        if end == End::Lost && !first.before_load && !load.holds_open(first) {
            return None;
        }
        self.end_first(end)
    }

    fn end_first(&mut self, end: End) -> Option<Ended<A>> {
        let first = self.inserted.pop_front()?;
        self.end(first.prompt, end)
    }

    fn end(&mut self, prompt: u64, end: End) -> Option<Ended<A>> {
        let Waiting { answer, .. } = self.waiting.remove(&prompt)?;
        Some(Ended { answer, end })
    }
}

/// A session's state as its snapshot has it, with the stop reason its transcript ends on.
pub(super) fn ended_as(snapshot: &Value) -> Value {
    let last = snapshot["transcript"].as_array().and_then(|all| all.last());
    let mut state = json!({"state": snapshot["state"]});
    if let Some(entry) = last.filter(|_| snapshot["state"] == "idle")
        && entry["body"]["sessionUpdate"] == "_sh.uniji/turn_end"
    {
        state["stopReason"] = entry["body"]["stopReason"].clone();
    }
    state
}

#[cfg(test)]
mod tests {
    use super::*;

    fn state(state: TurnState, stop_reason: Option<&str>) -> Event {
        Event::StateUpdate(StateUpdateNotification {
            session_id: "s".into(),
            state,
            stop_reason: stop_reason.map(str::to_owned),
            error: None,
        })
    }

    fn idle(reason: &str) -> Event {
        state(TurnState::Idle, Some(reason))
    }

    fn at_rest() -> Event {
        state(TurnState::Idle, None)
    }

    fn running() -> Event {
        state(TurnState::Running, None)
    }

    fn asked(message: &str) -> Value {
        json!({"sessionUpdate": "user_message", "messageId": message})
    }

    fn turn_end(reason: &str) -> Value {
        json!({"sessionUpdate": "_sh.uniji/turn_end", "stopReason": reason})
    }

    fn stopped(answer: &'static str, reason: &str) -> Ended<&'static str> {
        Ended {
            answer,
            end: End::Stopped(reason.to_owned()),
        }
    }

    fn lost(answer: &'static str) -> Ended<&'static str> {
        Ended {
            answer,
            end: End::Lost,
        }
    }

    /// Two prompts sent, the first inserted as `m1`.
    fn two_sent() -> Prompts<&'static str> {
        let mut prompts = Prompts::default();
        prompts.sent(1, "one");
        prompts.sent(2, "two");
        assert_eq!(prompts.inserted(1, Some("m1")), None);
        prompts
    }

    /// A load running over both, the second inserted as `m2` during it.
    fn loading() -> Prompts<&'static str> {
        let mut prompts = two_sent();
        prompts.load();
        assert_eq!(prompts.inserted(2, Some("m2")), None);
        prompts
    }

    #[test]
    fn each_idle_with_a_stop_reason_ends_the_prompt_inserted_first() {
        let mut prompts = two_sent();
        prompts.inserted(2, Some("m2"));
        assert_eq!(prompts.moved(&running()), None);
        assert_eq!(
            prompts.moved(&idle("max_tokens")),
            Some(stopped("one", "max_tokens"))
        );
        assert_eq!(
            prompts.moved(&idle("end_turn")),
            Some(stopped("two", "end_turn"))
        );
        assert_eq!(prompts.moved(&idle("end_turn")), None);
    }

    #[test]
    fn an_idle_with_no_stop_reason_loses_the_prompt_inserted_and_not_one_queued() {
        let mut prompts = two_sent();
        assert_eq!(prompts.moved(&at_rest()), Some(lost("one")));
        assert_eq!(
            prompts.moved(&at_rest()),
            None,
            "the second is not inserted"
        );
        prompts.inserted(2, Some("m2"));
        assert_eq!(
            prompts.moved(&idle("end_turn")),
            Some(stopped("two", "end_turn"))
        );
    }

    #[test]
    fn a_turn_lost_during_a_load_loses_its_prompt_whether_or_not_the_load_succeeds() {
        for read in [true, false] {
            let mut prompts = loading();
            prompts.read(&asked("m1"));
            assert_eq!(prompts.moved(&at_rest()), None, "the load is not over");
            assert_eq!(prompts.loaded(read), [lost("one")], "read: {read}");
            assert_eq!(
                prompts.moved(&idle("end_turn")),
                Some(stopped("two", "end_turn")),
                "inserted since, it may yet run"
            );
        }
    }

    #[test]
    fn a_turn_begun_and_lost_during_a_load_loses_its_prompt() {
        for read in [true, false] {
            let mut prompts = loading();
            for entry in [asked("m1"), turn_end("end_turn"), asked("m2")] {
                prompts.read(&entry);
            }
            prompts.moved(&idle("end_turn"));
            prompts.moved(&running());
            prompts.moved(&at_rest());
            assert_eq!(
                prompts.loaded(read),
                [stopped("one", "end_turn"), lost("two")],
                "read: {read}"
            );
        }
    }

    #[test]
    fn a_prompt_whose_insertion_is_heard_after_the_load_that_lost_it_is_lost() {
        let mut prompts = two_sent();
        prompts.load();
        for entry in [asked("m1"), turn_end("end_turn"), asked("m2")] {
            prompts.read(&entry);
        }
        prompts.moved(&at_rest());
        assert_eq!(prompts.loaded(true), [stopped("one", "end_turn")]);
        assert_eq!(prompts.inserted(2, Some("m2")), Some(lost("two")));
    }

    #[test]
    fn a_turn_the_load_finds_running_again_keeps_its_prompt() {
        let mut prompts = loading();
        prompts.read(&asked("m1"));
        prompts.moved(&at_rest());
        prompts.moved(&running());
        assert_eq!(prompts.loaded(true), []);
        assert_eq!(
            prompts.moved(&idle("end_turn")),
            Some(stopped("one", "end_turn"))
        );
    }

    #[test]
    fn a_loads_transcript_says_which_turn_ended_whatever_idle_arrives() {
        let mut prompts = loading();
        prompts.moved(&idle("end_turn"));
        let raised = asked("m2");
        for entry in [&raised, &asked("m1"), &turn_end("cancelled"), &raised] {
            prompts.read(entry);
        }
        assert_eq!(prompts.loaded(true), [stopped("one", "cancelled")]);
        assert_eq!(
            prompts.moved(&idle("end_turn")),
            Some(stopped("two", "end_turn"))
        );
    }

    #[test]
    fn a_prompt_whose_insertion_is_heard_after_the_load_ends_as_the_transcript_said() {
        let mut prompts = two_sent();
        prompts.load();
        for entry in [asked("m2"), turn_end("cancelled")] {
            prompts.read(&entry);
        }
        assert_eq!(prompts.loaded(true), []);
        assert_eq!(
            prompts.inserted(2, Some("m2")),
            Some(stopped("two", "cancelled"))
        );
    }

    #[test]
    fn a_failed_load_ends_its_prompts_by_each_idle_in_turn() {
        let mut prompts = loading();
        prompts.moved(&idle("cancelled"));
        prompts.moved(&running());
        assert_eq!(prompts.loaded(false), [stopped("one", "cancelled")]);
        assert_eq!(
            prompts.moved(&idle("end_turn")),
            Some(stopped("two", "end_turn"))
        );
    }

    #[test]
    fn a_prompt_rewound_off_the_transcript_ends_with_the_session_at_rest() {
        let mut prompts = loading();
        prompts.moved(&idle("cancelled"));
        prompts.moved(&at_rest());
        assert_eq!(prompts.loaded(true), [stopped("one", "cancelled")]);
    }

    #[test]
    fn a_turn_that_failed_during_a_load_keeps_its_error() {
        let failure = json!({"category": "limit"});
        for (recorded, error) in [
            (json!({"code": "-32004"}), RpcError::new(-32004, "busy")),
            (
                json!({"code": "rate_limit"}),
                RpcError::new(-32603, "busy").with_data(json!({"code": "rate_limit"})),
            ),
            (
                json!({"code": "session_failure", "failure": failure}),
                RpcError::new(-32603, "busy").with_data(json!({"sessionFailure": failure})),
            ),
        ] {
            let mut entry = recorded;
            entry["sessionUpdate"] = "_sh.uniji/error".into();
            entry["message"] = "busy".into();
            let mut prompts = loading();
            for entry in [asked("m1"), entry, turn_end("error")] {
                prompts.read(&entry);
            }
            let end = End::Failed(Some(error));
            assert_eq!(prompts.loaded(true), [Ended { answer: "one", end }]);
        }
    }

    #[test]
    fn a_released_session_cancels_each_prompt() {
        let mut ended: Vec<_> = two_sent().released().collect();
        ended.sort_by_key(|ended| ended.answer);
        assert_eq!(
            ended,
            [stopped("one", "cancelled"), stopped("two", "cancelled")]
        );
    }

    #[test]
    fn a_stop_reason_v1_does_not_name_answers_end_turn() {
        let answer = End::Stopped("paused".into()).answer().expect("an answer");
        assert_eq!(answer.stop_reason, StopReason::EndTurn);
    }
}
