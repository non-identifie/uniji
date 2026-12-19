//! What an adapter host reads from the JSON-RPC lines it relays: the daemon's
//! requests still waiting on the adapter, the sessions the adapter holds, and
//! the adapter's first `initialize` reply.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::Instant;

use agent_client_protocol::v1::schema::{
    AGENT_METHOD_NAMES as METHODS, CLIENT_METHOD_NAMES as CLIENT_METHODS, SessionUpdate,
};
use serde_json::Value;
use uniji_server::air::AirName;
use uniji_server::fold::FoldUpdate;
use uniji_server::own_turn::{OwnTurns, StateSignal, UNPROMPTED_QUIET, ends_unprompted_turn};

use crate::attach::{
    ACK_METHOD, ATTACH_METHOD, Attached, HOST_WIRE_VERSION, HOST_WRAPPED_DATA, HostIdentity,
    RESUME_METHOD, TURN_ENDED_METHOD,
};
use crate::replay::{Pushed, ReplayBuffer, session_of, stamp};

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum FromDaemon {
    /// The line to write to the adapter.
    Forward(Vec<u8>),
    AnswerAttach(Value),
    AnswerInitialize(Value),
    /// A frame for the host alone.
    Consumed,
    Resume {
        acked: u64,
    },
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum FromAdapter {
    /// The line to send the daemon once it has resumed.
    Forward(Vec<u8>),
    /// The answer to a request of the attached daemon, sent whether or not it resumed.
    Reply(Vec<u8>),
    /// The replay buffer filled; the line is still the daemon's.
    Overflowed(Vec<u8>),
    Drop,
}

struct Pending {
    original_id: Value,
    method: String,
    session_id: Option<String>,
}

/// A request from the agent that no daemon has answered.
struct Asked {
    session_id: Option<String>,
    line: Vec<u8>,
}

const CANCEL_REQUEST: &str = "$/cancel_request";

#[derive(Default)]
pub(crate) struct Ledger {
    next_id: u64,
    pending: HashMap<u64, Pending>,
    detached: HashMap<u64, Pending>,
    sessions: BTreeSet<String>,
    initialize: Option<Value>,
    replay: ReplayBuffer,
    asking: BTreeMap<String, Asked>,
    /// The sessions running a turn the agent started on its own, by when the
    /// agent last sent anything in it.
    unprompted: HashMap<String, Instant>,
    /// The sessions of `unprompted` the daemon sent a `session/cancel` for.
    cancelled: BTreeSet<String>,
    own_turns: HashMap<String, OwnTurns>,
    /// Each session's standing state the agent announces once and does not
    /// repeat, as the update to resend unstamped to every resuming daemon,
    /// since an ack drops the stamped original from the replay.
    standing: BTreeMap<(String, StandingKind), Value>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum StandingKind {
    State,
    Usage,
    Commands,
    Suggestions,
}

impl Ledger {
    #[must_use]
    pub(crate) fn with_replay_cap(cap: usize) -> Self {
        Self {
            replay: ReplayBuffer::with_cap(cap),
            ..Self::default()
        }
    }

    pub(crate) fn take_daemon_line(&mut self, line: &[u8]) -> FromDaemon {
        let Some(mut frame) = parse(line) else {
            return FromDaemon::Forward(line.to_vec());
        };
        let Some(method) = frame
            .get("method")
            .and_then(Value::as_str)
            .map(str::to_owned)
        else {
            if let Some(id) = frame.get("id")
                && let Some(answered) = self.asking.remove(&id.to_string())
                && let Some(at) = answered
                    .session_id
                    .and_then(|session_id| self.unprompted.get_mut(&session_id))
            {
                *at = Instant::now();
            }
            return FromDaemon::Forward(line.to_vec());
        };
        let Some(id) = frame.get("id").cloned() else {
            if method == ACK_METHOD {
                self.replay.ack(param_u64(&frame, "seq"));
                return FromDaemon::Consumed;
            }
            if method == RESUME_METHOD {
                let acked = param_u64(&frame, "acked");
                self.replay.ack(acked);
                return FromDaemon::Resume { acked };
            }
            if method == METHODS.session_cancel {
                self.record_cancel(&frame);
                return FromDaemon::Forward(line.to_vec());
            }
            if method == CANCEL_REQUEST {
                return if self.rename_cancelled(&mut frame) {
                    FromDaemon::Forward(encode(frame))
                } else {
                    FromDaemon::Consumed
                };
            }
            return FromDaemon::Forward(line.to_vec());
        };
        if method == ATTACH_METHOD {
            return FromDaemon::AnswerAttach(id);
        }
        if method == METHODS.initialize && self.initialize.is_some() {
            return FromDaemon::AnswerInitialize(id);
        }
        let session_id = frame
            .get("params")
            .and_then(|params| params.get("sessionId"))
            .and_then(Value::as_str)
            .map(str::to_owned);
        if method == METHODS.session_prompt
            && let Some(session_id) = &session_id
        {
            self.unprompted.remove(session_id);
            self.cancelled.remove(session_id);
            self.standing
                .remove(&(session_id.clone(), StandingKind::Suggestions));
        }
        self.next_id += 1;
        let host_id = self.next_id;
        frame.insert("id".to_owned(), Value::from(host_id));
        self.pending.insert(
            host_id,
            Pending {
                original_id: id,
                method,
                session_id,
            },
        );
        FromDaemon::Forward(encode(frame))
    }

    /// False when the cancel names no request of the attached daemon: under its
    /// raw id it could name an unrelated request on the adapter.
    fn rename_cancelled(&self, frame: &mut serde_json::Map<String, Value>) -> bool {
        let Some(request_id) = frame
            .get_mut("params")
            .and_then(|params| params.get_mut("requestId"))
        else {
            return false;
        };
        let Some((host_id, _)) = self
            .pending
            .iter()
            .find(|(_, pending)| pending.original_id == *request_id)
        else {
            return false;
        };
        *request_id = Value::from(*host_id);
        true
    }

    pub(crate) fn take_adapter_line(&mut self, line: &[u8]) -> FromAdapter {
        let Some(mut frame) = parse(line) else {
            return FromAdapter::Forward(line.to_vec());
        };
        match (frame.get("method"), frame.get("id")) {
            (Some(method), None) if method == CLIENT_METHODS.session_update => {
                return self.relayed_update(frame);
            }
            (Some(_), None) => return FromAdapter::Forward(line.to_vec()),
            (Some(_), Some(id)) => {
                self.asking.insert(
                    id.to_string(),
                    Asked {
                        session_id: session_of(&frame),
                        line: line.to_vec(),
                    },
                );
                return FromAdapter::Forward(line.to_vec());
            }
            _ => {}
        }
        let Some(host_id) = frame
            .get("id")
            .filter(|_| frame.get("method").is_none())
            .and_then(Value::as_u64)
        else {
            return FromAdapter::Forward(line.to_vec());
        };
        if let Some(orphan) = self.detached.remove(&host_id) {
            return match turn_ended(&orphan, &frame) {
                Some(ended) => self.buffered(ended),
                None => FromAdapter::Drop,
            };
        }
        let Some(pending) = self.pending.remove(&host_id) else {
            return FromAdapter::Forward(line.to_vec());
        };
        if let Some(result) = frame.get("result") {
            self.answered(&pending, result);
        }
        if let Some(ended) = turn_ended(&pending, &frame)
            && let Some(holder) = seq_holder(&mut frame)
        {
            stamp(holder, self.replay.hold(ended));
        }
        frame.insert("id".to_owned(), pending.original_id);
        FromAdapter::Reply(encode(frame))
    }

    fn answered(&mut self, pending: &Pending, result: &Value) {
        let method = pending.method.as_str();
        let created = result.get("sessionId").and_then(Value::as_str);
        if method == METHODS.initialize {
            self.initialize.get_or_insert_with(|| result.clone());
        } else if method == METHODS.session_new || method == METHODS.session_fork {
            self.sessions.extend(created.map(str::to_owned));
        } else if method == METHODS.session_load || method == METHODS.session_resume {
            self.sessions.extend(pending.session_id.clone());
        } else if (method == METHODS.session_close || method == METHODS.session_delete)
            && let Some(session_id) = &pending.session_id
        {
            self.sessions.remove(session_id);
            self.own_turns.remove(session_id);
            self.cancelled.remove(session_id);
            self.standing.retain(|(held, _), _| held != session_id);
        }
    }

    fn buffered(&mut self, frame: serde_json::Map<String, Value>) -> FromAdapter {
        relayed(self.replay.push(frame))
    }

    /// Follows a turn the agent runs on its own by the rules the daemon opens
    /// and ends one with, since no request of the daemon's stands for it.
    fn relayed_update(&mut self, frame: serde_json::Map<String, Value>) -> FromAdapter {
        self.keep_standing(&frame);
        let Some(session_id) = session_of(&frame) else {
            return self.buffered(frame);
        };
        let raw = frame.get("params").and_then(|params| params.get("update"));
        let mut own_turns = self.own_turns_of(&session_id);
        let signal = raw.and_then(|update| own_turns.state(update));
        self.own_turns.insert(session_id.clone(), own_turns);
        if self.prompting(&session_id) {
            return self.buffered(frame);
        }
        let open = self.unprompted_open(&session_id, Instant::now());
        match signal {
            Some(StateSignal::Running) => {
                self.open_unprompted(session_id, open);
                return self.buffered(frame);
            }
            Some(StateSignal::Idle { .. }) if open => {
                return self.unprompted_ended(frame, session_id);
            }
            Some(_) => return self.buffered(frame),
            None => {}
        }
        let update =
            raw.and_then(|update| serde_json::from_value::<SessionUpdate>(update.clone()).ok());
        if open && own_turns.infers_end() && update.as_ref().is_some_and(ends_unprompted_turn) {
            return self.unprompted_ended(frame, session_id);
        }
        let opens = update.is_some_and(|update| own_turns.opens_on(&FoldUpdate::from(update)));
        if open || opens {
            self.open_unprompted(session_id, open);
        }
        self.buffered(frame)
    }

    /// Marks the agent's own turn in `session_id` as alive now; a turn that
    /// was not `open` is a new one, which no cancel has reached yet.
    fn open_unprompted(&mut self, session_id: String, open: bool) {
        if !open {
            self.cancelled.remove(&session_id);
        }
        self.unprompted.insert(session_id, Instant::now());
    }

    /// Keeps the end of the agent's own turn, with the cancel sent for it, until acknowledged.
    fn unprompted_ended(
        &mut self,
        frame: serde_json::Map<String, Value>,
        session_id: String,
    ) -> FromAdapter {
        self.unprompted.remove(&session_id);
        let cancelled = self.cancelled.remove(&session_id);
        relayed(
            self.replay
                .push_unprompted_end(frame, session_id, cancelled),
        )
    }

    fn record_cancel(&mut self, frame: &serde_json::Map<String, Value>) {
        if let Some(session_id) = session_of(frame)
            && self.unprompted_open(&session_id, Instant::now())
        {
            self.cancelled.insert(session_id);
        }
    }

    fn prompting(&self, session_id: &str) -> bool {
        self.pending
            .values()
            .chain(self.detached.values())
            .any(|pending| {
                pending.method == METHODS.session_prompt
                    && pending.session_id.as_deref() == Some(session_id)
            })
    }

    /// The daemon closes an agent's own turn after this long without a word,
    /// unless the agent waits on a person.
    fn unprompted_open(&self, session_id: &str, now: Instant) -> bool {
        self.unprompted.get(session_id).is_some_and(|at| {
            now.saturating_duration_since(*at) < UNPROMPTED_QUIET
                || self.asks(session_id)
                || !self.own_turns_of(session_id).infers_end()
        })
    }

    fn own_turns_of(&self, session_id: &str) -> OwnTurns {
        self.own_turns.get(session_id).copied().unwrap_or_else(|| {
            OwnTurns::for_protocol(
                self.initialize
                    .as_ref()
                    .and_then(|reply| reply.get("protocolVersion"))
                    .and_then(Value::as_u64)
                    .unwrap_or(1),
            )
        })
    }

    fn asks(&self, session_id: &str) -> bool {
        self.asking
            .values()
            .any(|asked| asked.session_id.as_deref() == Some(session_id))
    }

    /// The sessions whose turn the previous daemon did not see end.
    #[must_use]
    pub(crate) fn turns(&self) -> Vec<String> {
        let prompts = self
            .pending
            .values()
            .chain(self.detached.values())
            .filter(|pending| pending.method == METHODS.session_prompt)
            .filter_map(|pending| pending.session_id.clone());
        let ended = self.replay.unacked_turn_ends().map(str::to_owned);
        prompts
            .chain(ended)
            .chain(self.unprompted_turns())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    /// The sessions of [`Self::turns`] whose turn the agent started on its own.
    #[must_use]
    pub(crate) fn unprompted_turns(&self) -> Vec<String> {
        self.unprompted_turns_at(Instant::now())
    }

    fn unprompted_turns_at(&self, now: Instant) -> Vec<String> {
        let running = self
            .unprompted
            .keys()
            .filter(|session_id| self.unprompted_open(session_id, now))
            .map(String::as_str);
        running
            .chain(self.replay.unacked_unprompted_ends())
            .filter(|session_id| !self.prompting(session_id))
            .map(str::to_owned)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    /// The sessions of [`Self::unprompted_turns`] the daemon sent a cancel for.
    #[must_use]
    pub(crate) fn cancelled_turns(&self) -> Vec<String> {
        let ended: BTreeSet<&str> = self.replay.unacked_cancelled_ends().collect();
        self.unprompted_turns()
            .into_iter()
            .filter(|session_id| {
                ended.contains(session_id.as_str()) || self.cancelled.contains(session_id)
            })
            .collect()
    }

    /// The daemon left: what it was still waiting on can no longer reach it.
    pub(crate) fn detach(&mut self) {
        self.detached.extend(self.pending.drain());
    }

    #[must_use]
    pub(crate) fn unanswered(&self) -> usize {
        self.detached.len()
    }

    #[must_use]
    pub(crate) fn sessions(&self) -> Vec<String> {
        self.sessions.iter().cloned().collect()
    }

    #[must_use]
    pub(crate) fn initialize_result(&self) -> Option<&Value> {
        self.initialize.as_ref()
    }

    #[must_use]
    pub(crate) fn attached(&self, identity: &HostIdentity) -> Attached {
        Attached {
            wire_version: HOST_WIRE_VERSION,
            adapter: identity.adapter.clone(),
            generation: identity.generation,
            command: identity.command.clone(),
            sessions: self.sessions(),
            turns: self.turns(),
            unprompted: self.unprompted_turns(),
            cancelled: self.cancelled_turns(),
            asking: self.asking_sessions(),
            overflowed: self.replay.overflowed(),
        }
    }

    #[must_use]
    pub(crate) fn asking_sessions(&self) -> Vec<String> {
        self.asking
            .values()
            .filter_map(|asked| asked.session_id.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    #[must_use]
    pub(crate) fn last_seq(&self) -> u64 {
        self.replay.last_seq()
    }

    #[must_use]
    pub(crate) fn overflowed(&self) -> bool {
        self.replay.overflowed()
    }

    #[must_use]
    pub(crate) fn is_asking(&self) -> bool {
        !self.asking.is_empty()
    }

    /// What a resuming daemon is sent, in order: each held session's standing
    /// state, the notifications after `acked`, then every request from the
    /// agent still waiting on an answer.
    #[must_use]
    pub(crate) fn resumed_from(&self, acked: u64) -> Vec<Vec<u8>> {
        self.standing
            .iter()
            .map(|((session_id, _), update)| standing_line(session_id, update))
            .chain(self.replay.after(acked).map(<[u8]>::to_vec))
            .chain(self.asking.values().map(|asked| asked.line.clone()))
            .collect()
    }

    fn keep_standing(&mut self, frame: &serde_json::Map<String, Value>) {
        let Some(session_id) = session_of(frame) else {
            return;
        };
        let Some(update) = frame.get("params").and_then(|params| params.get("update")) else {
            return;
        };
        if update.get("sessionUpdate").and_then(Value::as_str) == Some("state_update") {
            // A state named would replay a transition already acked; none teaches the mode alone.
            self.standing.insert(
                (session_id, StandingKind::State),
                serde_json::json!({"sessionUpdate": "state_update"}),
            );
            return;
        }
        let kind = match serde_json::from_value::<SessionUpdate>(update.clone()) {
            Ok(SessionUpdate::UsageUpdate(usage)) if usage.size == 0 => return,
            Ok(SessionUpdate::UsageUpdate(_)) => StandingKind::Usage,
            Ok(SessionUpdate::AvailableCommandsUpdate(_)) => StandingKind::Commands,
            Ok(SessionUpdate::SessionInfoUpdate(_)) => {
                if let Some(suggestions) = update
                    .get("_meta")
                    .and_then(|meta| meta.get(AirName::PromptSuggestions.as_str()))
                    .filter(|suggestions| {
                        uniji_server::air::prompt_suggestions(suggestions).is_some()
                    })
                {
                    self.standing.insert(
                        (session_id, StandingKind::Suggestions),
                        suggestions_only(suggestions),
                    );
                }
                return;
            }
            _ => return,
        };
        let mut update = update.clone();
        let key = (session_id, kind);
        if let Some(fields) = update.as_object_mut() {
            // A `_claude/origin` stamp ends an unprompted turn (`ends_unprompted_turn`),
            // and a replayed reading must not end one.
            fields.remove("_meta");
            if kind == StandingKind::Usage
                && fields.get("cost").is_none_or(Value::is_null)
                && let Some(cost) = self.standing.get(&key).and_then(|kept| kept.get("cost"))
            {
                fields.insert("cost".to_owned(), cost.clone());
            }
        }
        self.standing.insert(key, update);
    }

    #[must_use]
    pub(crate) fn reply(id: &Value, result: &Value) -> Vec<u8> {
        format!("{{\"jsonrpc\":\"2.0\",\"id\":{id},\"result\":{result}}}\n").into_bytes()
    }
}

/// The prediction alone, so a resent one renames no session.
fn suggestions_only(suggestions: &Value) -> Value {
    serde_json::json!({
        "sessionUpdate": "session_info_update",
        "_meta": {AirName::PromptSuggestions.as_str(): suggestions},
    })
}

fn standing_line(session_id: &str, update: &Value) -> Vec<u8> {
    let mut line = serde_json::json!({
        "jsonrpc": "2.0",
        "method": CLIENT_METHODS.session_update,
        "params": {"sessionId": session_id, "update": update},
    })
    .to_string()
    .into_bytes();
    line.push(b'\n');
    line
}

fn relayed(pushed: Pushed) -> FromAdapter {
    match pushed {
        Pushed::Kept(line) => FromAdapter::Forward(line),
        Pushed::Overflowed(line) => FromAdapter::Overflowed(line),
    }
}

fn param_u64(frame: &serde_json::Map<String, Value>, name: &str) -> u64 {
    frame
        .get("params")
        .and_then(|params| params.get(name))
        .and_then(Value::as_u64)
        .unwrap_or(0)
}

/// What a reply to a prompt the previous daemon sent becomes: a notification
/// the next daemon reads as that turn's end.
fn turn_ended(
    orphan: &Pending,
    reply: &serde_json::Map<String, Value>,
) -> Option<serde_json::Map<String, Value>> {
    if orphan.method != METHODS.session_prompt {
        return None;
    }
    let mut params = serde_json::Map::new();
    params.insert(
        "sessionId".to_owned(),
        Value::from(orphan.session_id.clone()?),
    );
    if let Some(error) = reply.get("error") {
        params.insert("error".to_owned(), error.clone());
    } else {
        let result = reply.get("result");
        let stop = result.and_then(|result| result.get("stopReason"));
        params.insert(
            "stopReason".to_owned(),
            stop.cloned().unwrap_or(Value::Null),
        );
        if let Some(meta) = result.and_then(|result| result.get("_meta")) {
            params.insert("_meta".to_owned(), meta.clone());
        }
    }
    let mut frame = serde_json::Map::new();
    frame.insert("jsonrpc".to_owned(), Value::from("2.0"));
    frame.insert("method".to_owned(), Value::from(TURN_ENDED_METHOD));
    frame.insert("params".to_owned(), Value::Object(params));
    Some(frame)
}

/// Where a prompt reply carries the sequence number of the turn end kept for it:
/// a result's `_meta`, or an error's `data._meta`, `data` made an object if it is not.
fn seq_holder(reply: &mut serde_json::Map<String, Value>) -> Option<&mut Value> {
    if reply.contains_key("result") {
        return reply.get_mut("result").filter(|result| stampable(result));
    }
    let error = reply.get_mut("error")?.as_object_mut()?;
    let data = error
        .entry("data")
        .or_insert_with(|| Value::Object(serde_json::Map::new()));
    if !stampable(data) {
        let own = data.take();
        *data = Value::Object(serde_json::Map::from_iter([(
            HOST_WRAPPED_DATA.to_owned(),
            own,
        )]));
    }
    Some(data)
}

/// A holder `stamp` would skip leaves a kept frame the daemon can never acknowledge.
fn stampable(holder: &Value) -> bool {
    holder
        .as_object()
        .is_some_and(|fields| fields.get("_meta").is_none_or(Value::is_object))
}

fn encode(frame: serde_json::Map<String, Value>) -> Vec<u8> {
    let mut line = Value::Object(frame).to_string().into_bytes();
    line.push(b'\n');
    line
}

fn parse(line: &[u8]) -> Option<serde_json::Map<String, Value>> {
    match serde_json::from_slice(line) {
        Ok(Value::Object(frame)) => Some(frame),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::attach::{Attached, HostIdentity, attach_request};
    use serde_json::{Value, json};

    fn line(value: &Value) -> Vec<u8> {
        let mut bytes = serde_json::to_vec(value).unwrap_or_default();
        bytes.push(b'\n');
        bytes
    }

    fn initialize(id: u64) -> Vec<u8> {
        line(&json!({"jsonrpc": "2.0", "id": id, "method": "initialize", "params": {}}))
    }

    fn frame(line: &[u8]) -> Value {
        serde_json::from_slice(line).unwrap_or_default()
    }

    fn forwarded_to_adapter(outcome: FromDaemon) -> Value {
        match outcome {
            FromDaemon::Forward(line) => frame(&line),
            other => panic!("not forwarded: {other:?}"),
        }
    }

    fn forwarded_to_daemon(outcome: FromAdapter) -> Value {
        match outcome {
            FromAdapter::Forward(line) | FromAdapter::Reply(line) => frame(&line),
            FromAdapter::Overflowed(_) => panic!("overflowed"),
            FromAdapter::Drop => panic!("dropped"),
        }
    }

    fn agent_update(session: &str, update: &Value) -> Vec<u8> {
        line(&json!({"jsonrpc": "2.0", "method": "session/update",
            "params": {"sessionId": session, "update": update}}))
    }

    fn agent_says(session: &str) -> Vec<u8> {
        agent_update(
            session,
            &json!({"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "hi"}}),
        )
    }

    fn agent_cycle_ends(session: &str) -> Vec<u8> {
        agent_update(
            session,
            &json!({"sessionUpdate": "usage_update", "used": 1, "size": 10,
                "_meta": {"_claude/origin": {"kind": "task-notification"}}}),
        )
    }

    fn daemon_cancels(session: &str) -> Vec<u8> {
        line(&json!({"jsonrpc": "2.0", "method": "session/cancel",
            "params": {"sessionId": session}}))
    }

    #[test]
    fn a_cancel_for_an_agents_own_turn_is_reported_until_the_next_turn_opens() {
        let mut ledger = Ledger::default();
        forwarded_to_adapter(ledger.take_daemon_line(&daemon_cancels("a")));
        forwarded_to_daemon(ledger.take_adapter_line(&agent_says("a")));
        assert_eq!(
            ledger.cancelled_turns(),
            Vec::<String>::new(),
            "a cancel before the turn opened stops nothing"
        );

        let cancel = forwarded_to_adapter(ledger.take_daemon_line(&daemon_cancels("a")));
        assert_eq!(cancel["method"], "session/cancel", "relayed as sent");
        forwarded_to_daemon(ledger.take_adapter_line(&agent_says("a")));
        assert_eq!(ledger.cancelled_turns(), vec!["a".to_string()]);

        forwarded_to_daemon(ledger.take_adapter_line(&agent_cycle_ends("a")));
        assert_eq!(
            ledger.cancelled_turns(),
            vec!["a".to_string()],
            "the end is unacked"
        );
        ledger.take_daemon_line(&line(&json!({"jsonrpc": "2.0", "method": ACK_METHOD,
            "params": {"seq": ledger.replay.last_seq()}})));
        assert_eq!(ledger.cancelled_turns(), Vec::<String>::new());

        forwarded_to_daemon(ledger.take_adapter_line(&agent_says("a")));
        assert_eq!(
            ledger.cancelled_turns(),
            Vec::<String>::new(),
            "the next turn of its own is not cancelled"
        );
    }

    #[test]
    fn a_cancelled_end_stays_reported_behind_the_next_turn_until_acked() {
        let mut ledger = Ledger::default();
        forwarded_to_daemon(ledger.take_adapter_line(&agent_says("a")));
        ledger.take_daemon_line(&daemon_cancels("a"));
        forwarded_to_daemon(ledger.take_adapter_line(&agent_cycle_ends("a")));
        forwarded_to_daemon(ledger.take_adapter_line(&agent_says("a")));
        assert_eq!(ledger.cancelled_turns(), vec!["a".to_string()]);

        ledger.take_daemon_line(&line(&json!({"jsonrpc": "2.0", "method": ACK_METHOD,
            "params": {"seq": ledger.replay.last_seq()}})));
        assert_eq!(ledger.cancelled_turns(), Vec::<String>::new());
    }

    #[test]
    fn a_prompt_forgets_the_cancel_of_the_turn_before_it() {
        let mut ledger = Ledger::default();
        forwarded_to_daemon(ledger.take_adapter_line(&agent_says("a")));
        ledger.take_daemon_line(&daemon_cancels("a"));
        ledger.take_daemon_line(&line(&json!({"jsonrpc": "2.0", "id": 7,
            "method": "session/prompt", "params": {"sessionId": "a", "prompt": []}})));
        assert!(!ledger.cancelled.contains("a"));
    }

    #[test]
    fn an_agents_own_turn_is_reported_running_until_its_end_is_acked() {
        let mut ledger = Ledger::default();
        ledger.take_adapter_line(&agent_cycle_ends("a"));
        assert_eq!(ledger.turns(), Vec::<String>::new(), "no turn was open");

        forwarded_to_daemon(ledger.take_adapter_line(&agent_says("a")));
        assert_eq!(ledger.turns(), vec!["a".to_string()]);
        assert_eq!(ledger.unprompted_turns(), vec!["a".to_string()]);

        let ended = forwarded_to_daemon(ledger.take_adapter_line(&agent_cycle_ends("a")));
        assert_eq!(
            ledger.unprompted_turns(),
            vec!["a".to_string()],
            "the end is unacked"
        );
        ledger.take_daemon_line(&line(&json!({"jsonrpc": "2.0", "method": ACK_METHOD,
            "params": {"seq": ended["params"]["_meta"]["sh.uniji/hostSeq"]}})));
        assert_eq!(ledger.turns(), Vec::<String>::new());
        assert_eq!(ledger.unprompted_turns(), Vec::<String>::new());
    }

    fn agent_state(session: &str, state: &str) -> Vec<u8> {
        agent_update(
            session,
            &json!({"sessionUpdate": "state_update", "state": state}),
        )
    }

    #[test]
    fn an_agent_that_reports_its_state_runs_its_own_turn_from_running_to_idle() {
        let mut ledger = Ledger::default();
        ledger.take_adapter_line(&agent_state("a", "idle"));
        forwarded_to_daemon(ledger.take_adapter_line(&agent_says("a")));
        assert_eq!(
            ledger.unprompted_turns(),
            Vec::<String>::new(),
            "output while the agent reads idle is background work"
        );

        ledger.take_adapter_line(&agent_state("a", "running"));
        let later = Instant::now() + UNPROMPTED_QUIET;
        assert_eq!(
            ledger.unprompted_turns_at(later),
            vec!["a".to_string()],
            "a turn the agent reports running does not lapse on silence"
        );

        let ended = forwarded_to_daemon(ledger.take_adapter_line(&agent_state("a", "idle")));
        ledger.take_daemon_line(&line(&json!({"jsonrpc": "2.0", "method": ACK_METHOD,
            "params": {"seq": ended["params"]["_meta"]["sh.uniji/hostSeq"]}})));
        assert_eq!(ledger.unprompted_turns(), Vec::<String>::new());
    }

    #[test]
    fn an_agents_own_turn_lapses_once_quiet() {
        let mut ledger = Ledger::default();
        ledger.take_adapter_line(&agent_says("a"));
        let later = Instant::now() + UNPROMPTED_QUIET;
        assert_eq!(ledger.unprompted_turns_at(later), Vec::<String>::new());
    }

    #[test]
    fn an_agents_own_turn_waiting_on_a_person_outlasts_the_quiet_window() {
        let mut ledger = Ledger::default();
        ledger.take_adapter_line(&agent_says("a"));
        ledger.take_adapter_line(&line(&json!({"jsonrpc": "2.0", "id": 9,
            "method": "session/request_permission", "params": {"sessionId": "a"}})));
        let later = Instant::now() + UNPROMPTED_QUIET;
        assert_eq!(ledger.unprompted_turns_at(later), vec!["a".to_string()]);

        ledger.take_daemon_line(&line(&json!({"jsonrpc": "2.0", "id": 9,
            "result": {"outcome": {"outcome": "cancelled"}}})));
        assert_eq!(
            ledger.unprompted_turns(),
            vec!["a".to_string()],
            "the answer restarts the window"
        );
        assert_eq!(
            ledger.unprompted_turns_at(Instant::now() + UNPROMPTED_QUIET),
            Vec::<String>::new()
        );
    }

    #[test]
    fn output_under_a_prompt_is_the_prompts_turn() {
        let mut ledger = Ledger::default();
        ledger.take_daemon_line(&line(&json!({"jsonrpc": "2.0", "id": 4,
            "method": "session/prompt", "params": {"sessionId": "a"}})));
        ledger.take_adapter_line(&agent_says("a"));
        assert_eq!(ledger.turns(), vec!["a".to_string()]);
        assert_eq!(ledger.unprompted_turns(), Vec::<String>::new());
    }

    #[test]
    fn a_prompt_takes_over_from_an_agents_own_turn() {
        let mut ledger = Ledger::default();
        ledger.take_adapter_line(&agent_says("a"));
        ledger.take_daemon_line(&line(&json!({"jsonrpc": "2.0", "id": 4,
            "method": "session/prompt", "params": {"sessionId": "a"}})));
        assert_eq!(ledger.unprompted_turns(), Vec::<String>::new());
        ledger.take_adapter_line(&line(&json!({"jsonrpc": "2.0", "id": 1,
            "result": {"stopReason": "end_turn"}})));
        assert_eq!(ledger.unprompted_turns(), Vec::<String>::new());
    }

    #[test]
    fn a_request_reaches_the_adapter_under_a_host_id_and_its_reply_under_the_daemons() {
        let mut ledger = Ledger::default();
        let sent = forwarded_to_adapter(ledger.take_daemon_line(&line(
            &json!({"jsonrpc": "2.0", "id": "a", "method": "session/new", "params": {}}),
        )));
        assert_eq!(sent["id"], json!(1));
        assert_eq!(sent["method"], json!("session/new"));
        let reply = forwarded_to_daemon(ledger.take_adapter_line(&line(
            &json!({"jsonrpc": "2.0", "id": 1, "result": {"sessionId": "s"}}),
        )));
        assert_eq!(reply["id"], json!("a"));
        assert_eq!(ledger.sessions(), vec!["s".to_string()]);
    }

    #[test]
    fn a_new_daemon_reusing_a_detached_id_gets_its_own_reply() {
        let mut ledger = Ledger::default();
        let prompt = forwarded_to_adapter(ledger.take_daemon_line(&line(
            &json!({"id": 2, "method": "session/prompt", "params": {"sessionId": "a"}}),
        )));
        ledger.detach();
        let fresh = forwarded_to_adapter(ledger.take_daemon_line(&line(
            &json!({"id": 2, "method": "session/new", "params": {}}),
        )));
        assert_ne!(prompt["id"], fresh["id"]);
        let reply = forwarded_to_daemon(ledger.take_adapter_line(&line(
            &json!({"id": fresh["id"], "result": {"sessionId": "b"}}),
        )));
        assert_eq!(reply["id"], json!(2));
        assert_eq!(ledger.sessions(), vec!["b".to_string()]);
    }

    #[test]
    fn a_cancel_request_names_the_host_id() {
        let mut ledger = Ledger::default();
        let prompt = forwarded_to_adapter(ledger.take_daemon_line(&line(
            &json!({"id": 7, "method": "session/prompt", "params": {"sessionId": "a"}}),
        )));
        let cancel = forwarded_to_adapter(ledger.take_daemon_line(&line(
            &json!({"method": "$/cancel_request", "params": {"requestId": 7}}),
        )));
        assert_eq!(cancel["params"]["requestId"], prompt["id"]);
    }

    fn prompt(ledger: &mut Ledger, id: u64, session: &str) -> Value {
        forwarded_to_adapter(ledger.take_daemon_line(&line(
            &json!({"id": id, "method": "session/prompt", "params": {"sessionId": session}}),
        )))
    }

    #[test]
    fn a_detached_prompt_reply_becomes_turn_ended_for_its_session() {
        let mut ledger = Ledger::default();
        let sent = prompt(&mut ledger, 4, "a");
        ledger.detach();
        let ended = forwarded_to_daemon(ledger.take_adapter_line(&line(
            &json!({"id": sent["id"], "result": {"stopReason": "max_tokens"}}),
        )));
        assert_eq!(ended["method"], json!("_sh.uniji/turn_ended"));
        assert_eq!(ended["params"]["sessionId"], json!("a"));
        assert_eq!(ended["params"]["stopReason"], json!("max_tokens"));
        assert_eq!(ended["params"]["_meta"]["sh.uniji/hostSeq"], json!(1));
        assert!(ended.get("id").is_none());
    }

    #[test]
    fn a_detached_prompt_error_becomes_turn_ended_with_the_error() {
        let mut ledger = Ledger::default();
        let sent = prompt(&mut ledger, 4, "a");
        ledger.detach();
        let error = json!({"code": -32603, "message": "boom"});
        let ended = forwarded_to_daemon(
            ledger.take_adapter_line(&line(&json!({"id": sent["id"], "error": error}))),
        );
        assert_eq!(ended["params"]["error"], error);
        assert!(ended["params"].get("stopReason").is_none());
    }

    #[test]
    fn an_attached_prompt_reply_carries_a_host_seq_and_is_kept_until_acked() {
        let mut ledger = Ledger::default();
        let sent = prompt(&mut ledger, 4, "a");
        let reply = forwarded_to_daemon(ledger.take_adapter_line(&line(
            &json!({"id": sent["id"], "result": {"stopReason": "max_tokens"}}),
        )));
        assert_eq!(reply["id"], json!(4));
        assert_eq!(reply["result"]["stopReason"], json!("max_tokens"));
        assert_eq!(reply["result"]["_meta"]["sh.uniji/hostSeq"], json!(1));
        assert_eq!(ledger.turns(), vec!["a".to_string()]);
        let handed: Vec<Value> = ledger.resumed_from(0).iter().map(|l| frame(l)).collect();
        assert_eq!(handed.len(), 1);
        assert_eq!(handed[0]["method"], json!("_sh.uniji/turn_ended"));
        assert_eq!(handed[0]["params"]["stopReason"], json!("max_tokens"));
        ledger.take_daemon_line(&line(
            &json!({"method": "_sh.uniji/ack", "params": {"seq": 1}}),
        ));
        assert_eq!(ledger.turns(), Vec::<String>::new());
        assert_eq!(ledger.resumed_from(0), Vec::<Vec<u8>>::new());
    }

    #[test]
    fn a_kept_prompt_reply_keeps_the_results_meta() {
        let mut ledger = Ledger::default();
        let sent = prompt(&mut ledger, 4, "a");
        let air = json!({"air": {"sessionFailure": {"severity": "error"}}});
        ledger.take_adapter_line(&line(&json!({
            "id": sent["id"],
            "result": {"stopReason": "end_turn", "_meta": {"jetbrains": air}},
        })));
        let handed = frame(&ledger.resumed_from(0)[0]);
        assert_eq!(handed["params"]["_meta"]["jetbrains"], air);
        assert_eq!(handed["params"]["_meta"]["sh.uniji/hostSeq"], json!(1));
    }

    #[test]
    fn an_attached_prompt_error_carries_a_host_seq_in_its_data_and_is_kept_until_acked() {
        let mut ledger = Ledger::default();
        let sent = prompt(&mut ledger, 4, "a");
        let error = json!({"code": -32603, "message": "boom", "data": {"why": "quota"}});
        let reply = forwarded_to_daemon(
            ledger.take_adapter_line(&line(&json!({"id": sent["id"], "error": error}))),
        );
        assert_eq!(reply["error"]["message"], json!("boom"));
        assert_eq!(reply["error"]["data"]["why"], json!("quota"));
        assert_eq!(
            reply["error"]["data"]["_meta"]["sh.uniji/hostSeq"],
            json!(1)
        );
        assert_eq!(ledger.turns(), vec!["a".to_string()]);
        let handed = frame(&ledger.resumed_from(0)[0]);
        assert_eq!(handed["method"], json!("_sh.uniji/turn_ended"));
        assert_eq!(handed["params"]["error"], error);
        ledger.take_daemon_line(&line(
            &json!({"method": "_sh.uniji/ack", "params": {"seq": 1}}),
        ));
        assert_eq!(ledger.turns(), Vec::<String>::new());
    }

    #[test]
    fn an_attached_prompt_error_whose_data_meta_is_not_an_object_wraps_its_data() {
        let mut ledger = Ledger::default();
        let sent = prompt(&mut ledger, 4, "a");
        let data = json!({"_meta": null, "why": "quota"});
        let reply = forwarded_to_daemon(ledger.take_adapter_line(&line(&json!({
            "id": sent["id"],
            "error": {"code": -32603, "message": "boom", "data": data},
        }))));
        assert_eq!(reply["error"]["data"]["sh.uniji/data"], data);
        assert_eq!(
            reply["error"]["data"]["_meta"]["sh.uniji/hostSeq"],
            json!(1)
        );
    }

    #[test]
    fn an_attached_prompt_result_whose_meta_is_not_an_object_is_not_kept() {
        let mut ledger = Ledger::default();
        let sent = prompt(&mut ledger, 4, "a");
        let result = json!({"stopReason": "end_turn", "_meta": "odd"});
        let reply = forwarded_to_daemon(
            ledger.take_adapter_line(&line(&json!({"id": sent["id"], "result": result}))),
        );
        assert_eq!(reply["result"], result);
        assert_eq!(ledger.resumed_from(0), Vec::<Vec<u8>>::new());
    }

    #[test]
    fn an_attached_prompt_error_without_data_gets_data_for_its_host_seq() {
        let mut ledger = Ledger::default();
        let sent = prompt(&mut ledger, 4, "a");
        let reply = forwarded_to_daemon(ledger.take_adapter_line(&line(
            &json!({"id": sent["id"], "error": {"code": -32603, "message": "boom"}}),
        )));
        assert_eq!(
            reply["error"]["data"]["_meta"]["sh.uniji/hostSeq"],
            json!(1)
        );
    }

    #[test]
    fn an_attached_prompt_error_with_scalar_data_wraps_it_beside_its_host_seq() {
        let mut ledger = Ledger::default();
        let sent = prompt(&mut ledger, 4, "a");
        let error = json!({"code": -32603, "message": "boom", "data": "quota"});
        let reply = forwarded_to_daemon(
            ledger.take_adapter_line(&line(&json!({"id": sent["id"], "error": error}))),
        );
        assert_eq!(reply["error"]["data"]["sh.uniji/data"], json!("quota"));
        assert_eq!(
            reply["error"]["data"]["_meta"]["sh.uniji/hostSeq"],
            json!(1)
        );
        let handed = frame(&ledger.resumed_from(0)[0]);
        assert_eq!(handed["params"]["error"], error);
    }

    #[test]
    fn attached_reports_turns_for_a_prompt_in_flight_and_an_unacked_turn_end() {
        let mut ledger = Ledger::default();
        let ended = prompt(&mut ledger, 1, "a");
        prompt(&mut ledger, 2, "b");
        ledger.detach();
        ledger.take_adapter_line(&line(
            &json!({"id": ended["id"], "result": {"stopReason": "end_turn"}}),
        ));
        assert_eq!(ledger.turns(), vec!["a".to_string(), "b".to_string()]);
        ledger.take_daemon_line(&line(
            &json!({"method": "_sh.uniji/ack", "params": {"seq": 1}}),
        ));
        assert_eq!(ledger.turns(), vec!["b".to_string()]);
    }

    #[test]
    fn a_cancel_for_no_pending_request_never_reaches_the_adapter() {
        let mut ledger = Ledger::default();
        prompt(&mut ledger, 5, "a");
        assert_eq!(
            ledger.take_daemon_line(&line(
                &json!({"method": "$/cancel_request", "params": {"requestId": 1}}),
            )),
            FromDaemon::Consumed
        );
    }

    #[test]
    fn resume_drops_what_the_daemon_already_kept() {
        let mut ledger = Ledger::default();
        let sent = prompt(&mut ledger, 1, "a");
        ledger.detach();
        ledger.take_adapter_line(&line(
            &json!({"id": sent["id"], "result": {"stopReason": "end_turn"}}),
        ));
        assert_eq!(ledger.turns(), vec!["a".to_string()]);
        ledger.take_daemon_line(&line(
            &json!({"method": "_sh.uniji/resume", "params": {"acked": 1}}),
        ));
        assert_eq!(ledger.turns(), Vec::<String>::new());
    }

    #[test]
    fn ack_and_resume_are_the_hosts_own() {
        let mut ledger = Ledger::default();
        assert_eq!(
            ledger.take_daemon_line(&line(
                &json!({"method": "_sh.uniji/ack", "params": {"seq": 3}})
            )),
            FromDaemon::Consumed
        );
        assert_eq!(
            ledger.take_daemon_line(&line(
                &json!({"method": "_sh.uniji/resume", "params": {"acked": 2}})
            )),
            FromDaemon::Resume { acked: 2 }
        );
    }

    #[test]
    fn a_notification_other_than_an_update_is_relayed_unstamped() {
        let mut ledger = Ledger::default();
        let status = line(&json!({"method": "auth/status_update", "params": {"state": "x"}}));
        assert_eq!(
            ledger.take_adapter_line(&status),
            FromAdapter::Forward(status)
        );
        let update = forwarded_to_daemon(ledger.take_adapter_line(&line(
            &json!({"method": "session/update", "params": {"sessionId": "a", "update": {}}}),
        )));
        assert_eq!(update["params"]["_meta"]["sh.uniji/hostSeq"], json!(1));
    }

    #[test]
    fn an_adapter_notification_is_stamped() {
        let mut ledger = Ledger::default();
        let update = forwarded_to_daemon(ledger.take_adapter_line(&line(
            &json!({"method": "session/update", "params": {"sessionId": "a", "update": {}}}),
        )));
        assert_eq!(update["params"]["_meta"]["sh.uniji/hostSeq"], json!(1));
    }

    #[test]
    fn a_line_that_is_not_json_is_forwarded() {
        let mut ledger = Ledger::default();
        assert_eq!(
            ledger.take_daemon_line(b"ping\n"),
            FromDaemon::Forward(b"ping\n".to_vec())
        );
        assert_eq!(
            ledger.take_adapter_line(b"x\n"),
            FromAdapter::Forward(b"x\n".to_vec())
        );
    }

    #[test]
    fn attach_is_answered_by_the_host() {
        let mut ledger = Ledger::default();
        assert_eq!(
            ledger.take_daemon_line(&attach_request()),
            FromDaemon::AnswerAttach(json!("uniji-attach"))
        );
    }

    #[test]
    fn the_first_initialize_is_forwarded_and_a_later_one_answered_from_its_reply() {
        let mut ledger = Ledger::default();
        let sent = forwarded_to_adapter(ledger.take_daemon_line(&initialize(0)));
        let reply = json!({"jsonrpc": "2.0", "id": sent["id"], "result": {"protocolVersion": 1}});
        assert_eq!(
            forwarded_to_daemon(ledger.take_adapter_line(&line(&reply)))["id"],
            json!(0)
        );
        assert_eq!(
            ledger.take_daemon_line(&initialize(7)),
            FromDaemon::AnswerInitialize(json!(7))
        );
        let cached = ledger.initialize_result().cloned().unwrap_or_default();
        assert_eq!(
            Ledger::reply(&json!(7), &cached),
            b"{\"jsonrpc\":\"2.0\",\"id\":7,\"result\":{\"protocolVersion\":1}}\n".to_vec()
        );
    }

    #[test]
    fn sessions_follow_new_load_and_close() {
        let mut ledger = Ledger::default();
        ledger.take_daemon_line(&line(
            &json!({"id": 1, "method": "session/new", "params": {"cwd": "/"}}),
        ));
        ledger.take_adapter_line(&line(&json!({"id": 1, "result": {"sessionId": "a"}})));
        ledger.take_daemon_line(&line(
            &json!({"id": 2, "method": "session/load", "params": {"sessionId": "b"}}),
        ));
        ledger.take_adapter_line(&line(&json!({"id": 2, "result": {}})));
        ledger.take_daemon_line(&line(
            &json!({"id": 3, "method": "session/close", "params": {"sessionId": "a"}}),
        ));
        ledger.take_adapter_line(&line(&json!({"id": 3, "result": {}})));
        assert_eq!(ledger.sessions(), vec!["b".to_string()]);
    }

    #[test]
    fn a_resume_resends_the_last_usage_and_commands_past_the_ack() {
        let mut ledger = Ledger::default();
        ledger.take_adapter_line(&agent_update(
            "a",
            &json!({"sessionUpdate": "usage_update", "used": 5, "size": 10}),
        ));
        ledger.take_adapter_line(&agent_cycle_ends("a"));
        ledger.take_adapter_line(&agent_update(
            "a",
            &json!({"sessionUpdate": "available_commands_update",
                "availableCommands": [{"name": "review", "description": "run review"}]}),
        ));
        ledger.take_adapter_line(&agent_says("a"));
        ledger.take_daemon_line(&line(
            &json!({"method": "_sh.uniji/ack", "params": {"seq": 99}}),
        ));

        let updates: Vec<Value> = ledger
            .resumed_from(99)
            .iter()
            .map(|line| frame(line)["params"]["update"].clone())
            .collect();
        assert_eq!(
            updates,
            vec![
                json!({"sessionUpdate": "usage_update", "used": 1, "size": 10}),
                json!({"sessionUpdate": "available_commands_update",
                    "availableCommands": [{"name": "review", "description": "run review"}]}),
            ],
            "the latest of each, unstamped, its origin dropped"
        );
    }

    #[test]
    fn the_resent_usage_keeps_its_cost_and_ignores_a_sizeless_reading() {
        let mut ledger = Ledger::default();
        for update in [
            json!({"sessionUpdate": "usage_update", "used": 1, "size": 10,
                "cost": {"amount": 0.5, "currency": "USD"}}),
            json!({"sessionUpdate": "usage_update", "used": 2, "size": 10}),
            json!({"sessionUpdate": "usage_update", "used": 0, "size": 0}),
        ] {
            ledger.take_adapter_line(&agent_update("a", &update));
        }
        ledger.take_daemon_line(&line(
            &json!({"method": "_sh.uniji/ack", "params": {"seq": 99}}),
        ));

        let updates: Vec<Value> = ledger
            .resumed_from(99)
            .iter()
            .map(|line| frame(line)["params"]["update"].clone())
            .collect();
        assert_eq!(
            updates,
            vec![
                json!({"sessionUpdate": "usage_update", "used": 2, "size": 10,
                "cost": {"amount": 0.5, "currency": "USD"}})
            ]
        );
    }

    fn suggesting(text: &str) -> Value {
        json!({"sessionUpdate": "session_info_update", "title": "Renamed",
            "_meta": {"promptSuggestions": {"suggestions": [{"text": text}]},
                "_claude/origin": {"kind": "task-notification"}}})
    }

    fn resent_updates(ledger: &Ledger) -> Vec<Value> {
        ledger
            .resumed_from(99)
            .iter()
            .map(|line| frame(line)["params"]["update"].clone())
            .collect()
    }

    #[test]
    fn a_resume_resends_the_last_suggestions_without_the_title() {
        let mut ledger = Ledger::default();
        ledger.take_adapter_line(&agent_update("a", &suggesting("first")));
        ledger.take_adapter_line(&agent_update("a", &suggesting("next")));
        ledger.take_adapter_line(&agent_update(
            "a",
            &json!({"sessionUpdate": "session_info_update", "title": "Only a title"}),
        ));
        ledger.take_daemon_line(&line(
            &json!({"method": "_sh.uniji/ack", "params": {"seq": 99}}),
        ));
        assert_eq!(
            resent_updates(&ledger),
            vec![json!({"sessionUpdate": "session_info_update",
                "_meta": {"promptSuggestions": {"suggestions": [{"text": "next"}]}}})]
        );
    }

    #[test]
    fn an_unreadable_prediction_leaves_the_kept_one() {
        let mut ledger = Ledger::default();
        ledger.take_adapter_line(&agent_update("a", &suggesting("next")));
        ledger.take_adapter_line(&agent_update(
            "a",
            &json!({"sessionUpdate": "session_info_update",
                "_meta": {"promptSuggestions": null}}),
        ));
        ledger.take_daemon_line(&line(
            &json!({"method": "_sh.uniji/ack", "params": {"seq": 99}}),
        ));
        assert_eq!(
            resent_updates(&ledger),
            vec![json!({"sessionUpdate": "session_info_update",
                "_meta": {"promptSuggestions": {"suggestions": [{"text": "next"}]}}})]
        );
    }

    #[test]
    fn a_prompt_drops_the_kept_suggestions() {
        let mut ledger = Ledger::default();
        ledger.take_adapter_line(&agent_update("a", &suggesting("next")));
        ledger.take_daemon_line(&line(
            &json!({"id": 1, "method": "session/prompt", "params": {"sessionId": "a"}}),
        ));
        ledger.take_daemon_line(&line(
            &json!({"method": "_sh.uniji/ack", "params": {"seq": 99}}),
        ));
        assert_eq!(resent_updates(&ledger), Vec::<Value>::new());
    }

    #[test]
    fn a_resume_resends_that_the_agent_reports_its_state_but_no_transition() {
        let mut ledger = Ledger::default();
        ledger.take_adapter_line(&agent_state("a", "running"));
        ledger.take_adapter_line(&agent_state("a", "idle"));
        ledger.take_daemon_line(&line(
            &json!({"method": "_sh.uniji/ack", "params": {"seq": 99}}),
        ));
        assert_eq!(
            resent_updates(&ledger),
            vec![json!({"sessionUpdate": "state_update"})]
        );
    }

    #[test]
    fn a_closed_session_s_standing_state_is_not_resent() {
        let mut ledger = Ledger::default();
        ledger.take_adapter_line(&agent_cycle_ends("a"));
        ledger.take_daemon_line(&line(
            &json!({"id": 1, "method": "session/close", "params": {"sessionId": "a"}}),
        ));
        ledger.take_adapter_line(&line(&json!({"id": 1, "result": {}})));
        ledger.take_daemon_line(&line(
            &json!({"method": "_sh.uniji/ack", "params": {"seq": 99}}),
        ));
        assert_eq!(ledger.resumed_from(99), Vec::<Vec<u8>>::new());
    }

    #[test]
    fn a_refused_load_holds_no_session() {
        let mut ledger = Ledger::default();
        ledger.take_daemon_line(&line(
            &json!({"id": 1, "method": "session/load", "params": {"sessionId": "b"}}),
        ));
        ledger.take_adapter_line(&line(
            &json!({"id": 1, "error": {"code": -32603, "message": "no"}}),
        ));
        assert_eq!(ledger.sessions(), Vec::<String>::new());
    }

    #[test]
    fn a_reply_to_a_detached_request_is_dropped() {
        let mut ledger = Ledger::default();
        let sent = forwarded_to_adapter(ledger.take_daemon_line(&line(
            &json!({"id": 4, "method": "session/new", "params": {}}),
        )));
        ledger.detach();
        assert_eq!(ledger.unanswered(), 1);
        let reply = json!({"id": sent["id"], "result": {"sessionId": "a"}});
        assert_eq!(ledger.take_adapter_line(&line(&reply)), FromAdapter::Drop);
        assert_eq!(ledger.unanswered(), 0);
    }

    #[test]
    fn attached_reports_identity_and_sessions() {
        let mut ledger = Ledger::default();
        ledger.take_daemon_line(&line(
            &json!({"id": 1, "method": "session/new", "params": {}}),
        ));
        ledger.take_adapter_line(&line(&json!({"id": 1, "result": {"sessionId": "a"}})));
        let identity = HostIdentity {
            adapter: "claude".to_string(),
            generation: 3,
            command: vec!["npx".to_string()],
        };
        assert_eq!(
            ledger.attached(&identity),
            Attached {
                wire_version: 3,
                adapter: "claude".to_string(),
                generation: 3,
                command: vec!["npx".to_string()],
                sessions: vec!["a".to_string()],
                turns: Vec::new(),
                unprompted: Vec::new(),
                cancelled: Vec::new(),
                asking: Vec::new(),
                overflowed: false,
            }
        );
    }
}
