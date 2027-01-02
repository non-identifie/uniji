//! What a translator holds of one session: the folded transcript, and the
//! dense `seq` Uniji mints over its backend's own.

use std::collections::BTreeMap;

use tokio::sync::{Mutex, broadcast};
use uniji_protocol::entry::{
    BodyPatch, EntryBody, PlanRemovedNotification, TranscriptAppendNotification, TranscriptEntry,
    TranscriptEntryNotification, TranscriptReplacedNotification, TranscriptUpdateNotification,
    TurnEndBody, v2,
};
use uniji_protocol::entry::{EntryId, TurnIndex};
use uniji_protocol::envelope::RpcError;
use uniji_protocol::event::Event;
use uniji_protocol::prompt::{
    STOP_ERROR, SessionNoticeNotification, StateUpdateNotification, TurnState,
};
use uniji_protocol::sequence::Seq;
use uniji_protocol::session::{
    OpenSessionResponse, PageResponse, SessionCommandsChangedNotification, SessionUsage,
    SessionUsageChangedNotification,
};
use uniji_protocol::session_options::SessionConfigChangedNotification;
use uniji_protocol::session_options::SessionConfigOption;

use crate::backend::Emitted;
use crate::config;
use crate::questions::Pending;
use crate::sink::{SessionChange, TranscriptSink};
use crate::state::bound_status;
use crate::time::now_ms;
use crate::{model_config, page, replay};

/// What a translator holds of one session, with `X` for whatever else its backend makes it keep.
#[derive(Debug, Default)]
pub struct Transcript<X = ()> {
    entries: Vec<TranscriptEntry>,
    /// Cuts never lower it, so no entry id is reused. [`Transcript::restart`] resets it on a
    /// dated transcript, so a turn read again keeps its numbers.
    last_id: EntryId,
    /// Whether a turn is numbered by when it opened: see [`Transcript::read_from_the_end`].
    dated: bool,
    first_turn: TurnIndex,
    seq: Seq,
    /// The upstream `seq` of the frame each minted `seq` came from.
    minted: BTreeMap<Seq, u64>,
    folded_through: Option<u64>,
    /// Whether a turn is running.
    pub running: bool,
    /// The commands the agent last offered.
    pub commands: Vec<v2::AvailableCommand>,
    /// The options the agent last declared, before presentation.
    pub config_options: Vec<SessionConfigOption>,
    pub(crate) usage: Option<SessionUsage>,
    pub(crate) title: Option<String>,
    /// What the backend makes the translator keep beside the transcript.
    pub own: X,
}

/// The entry ids a turn opened in one millisecond has before the next one's.
const IDS_PER_MS: EntryId = 1_000;
/// The numbers left below a transcript for a part whose dates would not fit under it.
const UNDATED_ROOM: u64 = 1 << 20;

impl<X: Default> Transcript<X> {
    /// A transcript whose head may not be read yet. What a turn is numbered comes from when it
    /// opened, so older turns fit below these, and a turn read again keeps its numbers.
    #[must_use]
    pub fn read_from_the_end() -> Self {
        Self {
            dated: true,
            ..Self::default()
        }
    }

    /// An empty transcript whose undated entries all come before this one's.
    #[must_use]
    pub fn undated_before(&self) -> Self {
        let (id, turn) = self
            .entries
            .first()
            .map_or((self.last_id, self.first_turn), |entry| {
                (entry.id, entry.turn)
            });
        Self {
            last_id: id.saturating_sub(UNDATED_ROOM),
            first_turn: turn.saturating_sub(UNDATED_ROOM),
            ..Self::default()
        }
    }
}

impl<X> Transcript<X> {
    /// Puts the older turns of `older` ahead of this transcript's, and answers how many entries.
    ///
    /// # Errors
    ///
    /// `older`, unchanged, when its numbers do not all come before those held here.
    pub fn prepend(&mut self, older: Self) -> Result<usize, Box<Self>> {
        if let (Some(last), Some(first)) = (older.entries.last(), self.entries.first())
            && (last.id >= first.id || last.turn >= first.turn)
        {
            return Err(Box::new(older));
        }
        let count = older.entries.len();
        self.entries.splice(0..0, older.entries);
        Ok(count)
    }

    /// Takes `options` as the agent's declared ones and tells subscribers, saying whether they
    /// differ from those held.
    pub fn offer(
        &mut self,
        session_id: &str,
        options: Vec<SessionConfigOption>,
        events: &broadcast::Sender<Emitted>,
    ) -> bool {
        if self.config_options == options {
            return false;
        }
        self.config_options = options;
        let event = config_changed(session_id.to_string(), &self.config_options);
        let _ = events.send((event, None));
        true
    }

    /// Drops every entry to read the session again: a dated turn takes the numbers it had.
    pub fn restart(&mut self) {
        self.entries.clear();
        if self.dated {
            self.last_id = 0;
        }
    }

    /// Every entry folded so far, oldest first.
    #[must_use]
    pub fn entries(&self) -> &[TranscriptEntry] {
        &self.entries
    }

    /// Whether a turn is open. A terminal never opens a turn: a background shell's output is
    /// recorded after its turn ended.
    #[must_use]
    pub fn turn_open(&self) -> bool {
        self.entries
            .iter()
            .rev()
            .find(|entry| !matches!(entry.body, EntryBody::TerminalUpdate(_)))
            .is_some_and(|entry| !matches!(entry.body, EntryBody::TurnEnd(_)))
    }

    /// The newest `seq` minted.
    #[must_use]
    pub fn seq(&self) -> Seq {
        self.seq
    }

    /// What `_sh.uniji/session/open` answers from this transcript: the newest `limit` entries,
    /// or all of them, what is `pending`, and whether a turn is `blocked` on one of those.
    #[must_use]
    pub fn opened(
        &self,
        session_id: String,
        limit: Option<u32>,
        pending: Pending,
        blocked: bool,
    ) -> OpenSessionResponse {
        let page = page::newest(&self.entries, limit);
        OpenSessionResponse {
            session_id,
            transcript: page.entries,
            pending_permissions: pending.permissions,
            pending_elicitations: pending.elicitations,
            state: bound_status(blocked, self.running),
            seq: self.seq,
            config_options: model_config::present(&self.config_options),
            available_commands: self.commands.clone(),
            prompt_suggestions: Vec::new(),
            cursors: Vec::new(),
            earlier: page.earlier,
        }
    }

    /// What `_sh.uniji/session/page` answers from this transcript.
    #[must_use]
    pub fn paged(&self, session_id: String, before: EntryId, limit: u32) -> PageResponse {
        let page = page::before(&self.entries, before, limit);
        PageResponse {
            session_id,
            transcript: page.entries,
            earlier: page.earlier,
            cursors: Vec::new(),
            seq: self.seq,
        }
    }

    /// The state a resume sends before it answers, then the reading: `row_usage` for a
    /// translator that keeps it beside the session's row, else the one folded here.
    #[must_use]
    pub fn current_state(
        &self,
        session_id: &str,
        blocked: bool,
        row_usage: Option<&SessionUsage>,
    ) -> Vec<Event> {
        replay::state(
            &session_id.to_string(),
            &bound_status(blocked, self.running),
            row_usage.or(self.usage.as_ref()),
        )
    }

    /// The upstream frame `seq` was minted from, or the newest one minted below it.
    #[must_use]
    pub fn upstream_seq_at(&self, seq: Seq) -> Option<u64> {
        self.minted
            .range(..=seq)
            .next_back()
            .map(|(_, upstream)| *upstream)
    }

    /// The upstream `seq` ascends within a session, so a frame at or below the
    /// newest one folded is one this transcript already holds.
    #[must_use]
    pub fn holds(&self, upstream_seq: u64) -> bool {
        self.folded_through
            .is_some_and(|through| upstream_seq <= through)
    }

    /// Records that the frame at `upstream_seq` is folded.
    pub fn folded(&mut self, upstream_seq: u64) {
        self.folded_through = Some(
            self.folded_through
                .map_or(upstream_seq, |through| through.max(upstream_seq)),
        );
    }

    /// Cuts the transcript to its first `len` entries.
    pub fn truncate(&mut self, len: usize) {
        self.entries.truncate(len);
    }

    /// Drops the entry `id`, and says whether it was held. The others keep their ids.
    pub fn remove(&mut self, id: EntryId) -> bool {
        let held = self.entries.len();
        self.entries.retain(|entry| entry.id != id);
        self.entries.len() < held
    }

    /// Every entry and resume point goes, so the next attach replays the
    /// whole upstream history; entry ids and `seq` still only rise.
    pub fn forget_history(&mut self) {
        self.entries.clear();
        self.minted.clear();
        self.folded_through = None;
    }

    fn entry_mut(&mut self, id: EntryId) -> Option<&mut TranscriptEntry> {
        self.entries.iter_mut().rev().find(|entry| entry.id == id)
    }

    fn mint(&mut self, origin: Origin) -> Seq {
        self.seq += 1;
        if let Some(upstream_seq) = origin.seq {
            self.minted.insert(self.seq, upstream_seq);
        }
        self.seq
    }

    /// The id and turn of an entry recorded `at`.
    fn number(&mut self, at: u64) -> (EntryId, TurnIndex) {
        let next = match self.entries.last() {
            None => Some(self.first_turn),
            Some(entry) if matches!(entry.body, EntryBody::TurnEnd(_)) => Some(entry.turn + 1),
            Some(_) => None,
        };
        self.last_id += 1;
        if self.dated && next.is_some() {
            self.last_id = self.last_id.max(at.saturating_mul(IDS_PER_MS));
        }
        let turn = match (next, self.entries.last()) {
            (Some(next), _) if self.dated => next.max(at),
            (Some(next), _) => next,
            (None, last) => last.map_or(0, |entry| entry.turn),
        };
        (self.last_id, turn)
    }
}

/// Where a folded frame came from.
#[derive(Debug, Clone, Copy, Default)]
pub struct Origin {
    /// The upstream `seq` of the frame, when the backend numbers its frames.
    pub seq: Option<u64>,
    /// When the frame was recorded upstream, in milliseconds; the clock reads now when `None`.
    pub recorded_at: Option<u64>,
}

/// The event that tells subscribers the session's options changed, as a client reads them.
#[must_use]
pub fn config_changed(session_id: String, config_options: &[SessionConfigOption]) -> Event {
    Event::SessionConfigChanged(SessionConfigChangedNotification {
        session_id,
        config_options: crate::model_config::present(config_options),
    })
}

/// The event that tells subscribers to read the session's transcript again.
#[must_use]
pub fn transcript_replaced(session_id: &str) -> Event {
    Event::TranscriptReplaced(TranscriptReplacedNotification {
        session_id: session_id.to_string(),
    })
}

/// A [`TranscriptSink`] over a translator's transcript, publishing each change to subscribers.
#[derive(Debug)]
pub struct Sink<'a, X> {
    /// The session folded into.
    pub session_id: &'a str,
    /// The session's transcript.
    pub transcript: &'a Mutex<Transcript<X>>,
    /// Where each change is published.
    pub events: &'a broadcast::Sender<Emitted>,
    /// Where the frame being folded came from.
    pub origin: Origin,
}

impl<'a, X> Sink<'a, X> {
    /// A sink for a change recorded now, that no upstream frame carried.
    #[must_use]
    pub fn now(
        session_id: &'a str,
        transcript: &'a Mutex<Transcript<X>>,
        events: &'a broadcast::Sender<Emitted>,
    ) -> Self {
        Self {
            session_id,
            transcript,
            events,
            origin: Origin::default(),
        }
    }

    /// When the frame being folded was recorded, in milliseconds.
    #[must_use]
    pub fn at(&self) -> u64 {
        self.origin.recorded_at.unwrap_or_else(now_ms)
    }

    fn emit(&self, event: Event, seq: Option<Seq>) {
        let _ = self.events.send((event, seq));
    }
}

impl<X: Send> TranscriptSink for Sink<'_, X> {
    fn session_id(&self) -> &str {
        self.session_id
    }

    async fn find_held<T: Send>(
        &self,
        pick: impl FnMut(&TranscriptEntry) -> Option<T> + Send,
    ) -> Option<T> {
        self.transcript
            .lock()
            .await
            .entries
            .iter()
            .rev()
            .find_map(pick)
    }

    async fn record(&self, body: impl FnOnce(EntryId) -> EntryBody + Send) -> EntryId {
        let mut held = self.transcript.lock().await;
        let at = self.at();
        let (id, turn) = held.number(at);
        let entry = TranscriptEntry {
            id,
            turn,
            recorded_at: at,
            updated_at: 0,
            body: body(id),
        };
        held.entries.push(entry.clone());
        let seq = held.mint(self.origin);
        self.emit(
            Event::TranscriptEntry(TranscriptEntryNotification {
                session_id: self.session_id.to_string(),
                entry,
            }),
            Some(seq),
        );
        id
    }

    async fn append(&self, entry_id: EntryId, chunk: serde_json::Value) {
        let mut held = self.transcript.lock().await;
        let at = self.at();
        let Some(target) = held.entry_mut(entry_id) else {
            tracing::warn!(session_id = %self.session_id, entry_id, "dropping a continuation of no held entry");
            return;
        };
        let chunk_target = match target.body.grow(&chunk) {
            Ok(chunk_target) => chunk_target,
            Err(refused) => {
                tracing::warn!(session_id = %self.session_id, entry_id, %refused, "dropping a continuation");
                return;
            }
        };
        target.updated_at = at;
        let seq = held.mint(self.origin);
        self.emit(
            Event::TranscriptAppend(TranscriptAppendNotification {
                session_id: self.session_id.to_string(),
                entry_id,
                target: chunk_target,
                content: chunk,
                at,
            }),
            Some(seq),
        );
    }

    async fn update(&self, entry_id: EntryId, body: EntryBody) {
        let mut held = self.transcript.lock().await;
        let at = self.at();
        let Some(target) = held.entry_mut(entry_id) else {
            tracing::warn!(session_id = %self.session_id, entry_id, "dropping an update of no held entry");
            return;
        };
        let Some(patch) = BodyPatch::between(&target.body, &body) else {
            return;
        };
        target.body = body;
        target.updated_at = at;
        let seq = held.mint(self.origin);
        self.emit(
            Event::TranscriptUpdate(TranscriptUpdateNotification {
                session_id: self.session_id.to_string(),
                entry_id,
                body: patch,
                at,
            }),
            Some(seq),
        );
    }

    async fn change_session(&self, change: SessionChange) {
        let session_id = self.session_id.to_string();
        match change {
            SessionChange::Usage { used, size, cost } => {
                let usage = {
                    let mut held = self.transcript.lock().await;
                    let Some(usage) =
                        crate::usage::changed(held.usage.as_ref(), used, size, cost, self.at())
                    else {
                        return;
                    };
                    held.usage = Some(usage.clone());
                    usage
                };
                self.emit(
                    Event::SessionUsageChanged(SessionUsageChangedNotification {
                        session_id,
                        usage,
                    }),
                    None,
                );
            }
            SessionChange::Commands(update) => {
                self.transcript.lock().await.commands = update.available_commands.clone();
                self.emit(
                    Event::SessionCommandsChanged(SessionCommandsChangedNotification {
                        session_id,
                        update,
                    }),
                    None,
                );
            }
            SessionChange::AgentTitle(title) => {
                self.transcript.lock().await.title = Some(title);
            }
            SessionChange::Notice(notice) => {
                self.emit(
                    Event::SessionNotice(SessionNoticeNotification { session_id, notice }),
                    None,
                );
            }
            SessionChange::PlanRemoved(plan_id) => {
                self.emit(
                    Event::PlanRemoved(PlanRemovedNotification {
                        session_id,
                        removed: v2::PlanRemoved::new(plan_id),
                    }),
                    None,
                );
            }
            SessionChange::Mode(mode_id) => {
                let config_options = {
                    let mut held = self.transcript.lock().await;
                    config::set_current_mode(&mut held.config_options, &mode_id);
                    held.config_options.clone()
                };
                self.emit(config_changed(session_id, &config_options), None);
            }
            SessionChange::ConfigOptions(options) => {
                let config_options = {
                    let mut held = self.transcript.lock().await;
                    config::merge_keeping_unknown_shapes(
                        &mut held.config_options,
                        config::options_from_acp(&options),
                    );
                    held.config_options.clone()
                };
                self.emit(config_changed(session_id, &config_options), None);
            }
        }
    }
}

/// The stop reason of a turn the agent finished on its own: ACP's `end_turn`.
pub const END_TURN: &str = "end_turn";

/// Settles calls still running, records the turn's end and, when `live`, tells
/// subscribers. A replayed turn is `live: false`: it ended before this attach.
pub async fn end_turn<X: Send>(sink: &Sink<'_, X>, stop_reason: String, live: bool) {
    close_turn(sink, stop_reason, None, live).await;
}

/// Stops following a turn the server can no longer see, without recording an end: the agent
/// may still be running it, and the session read again says how it went.
pub async fn let_go_of_turn<X: Send>(sink: &Sink<'_, X>) {
    sink.transcript.lock().await.running = false;
    sink.emit(
        Event::StateUpdate(StateUpdateNotification {
            session_id: sink.session_id.to_string(),
            state: TurnState::Idle,
            stop_reason: None,
            error: None,
        }),
        None,
    );
}

/// Records the failure, then ends the turn with ACP's `error` stop reason.
pub async fn fail_turn<X: Send>(sink: &Sink<'_, X>, error: RpcError, live: bool) {
    let recorded = crate::turn::failure(&error);
    sink.record(move |_| recorded).await;
    close_turn(sink, STOP_ERROR.to_string(), Some(error), live).await;
}

async fn close_turn<X: Send>(
    sink: &Sink<'_, X>,
    stop_reason: String,
    error: Option<RpcError>,
    live: bool,
) {
    let open = crate::turn::cancel_open_calls(sink.transcript.lock().await.entries());
    for (id, settled) in open {
        sink.update(id, settled).await;
    }
    let body = EntryBody::TurnEnd(TurnEndBody {
        stop_reason: stop_reason.clone(),
    });
    sink.record(move |_| body).await;
    sink.transcript.lock().await.running = false;
    if live {
        sink.emit(
            Event::StateUpdate(StateUpdateNotification::turn_ended(
                sink.session_id.to_string(),
                stop_reason,
                error,
            )),
            None,
        );
    }
}

#[cfg(test)]
mod tests {
    use tokio::sync::{Mutex, broadcast};
    use uniji_protocol::entry::{EntryBody, v2};
    use uniji_protocol::event::Event;

    use super::*;
    use crate::sink::TranscriptSink;

    const EARLIER: u64 = 1_794_000_000_000;
    const LATER: u64 = EARLIER + 4_000;

    async fn turn_at(transcript: &Mutex<Transcript>, at: u64) {
        let (events, _) = broadcast::channel(8);
        let sink = Sink {
            session_id: "s1",
            transcript,
            events: &events,
            origin: Origin {
                seq: None,
                recorded_at: Some(at),
            },
        };
        for body in [
            EntryBody::UserMessage(v2::UserMessage::new("m")),
            EntryBody::AgentMessage(v2::AgentMessage::new("a")),
        ] {
            sink.record(move |_| body).await;
        }
        end_turn(&sink, END_TURN.into(), false).await;
    }

    fn numbers(transcript: &Transcript) -> Vec<(EntryId, TurnIndex)> {
        transcript
            .entries()
            .iter()
            .map(|entry| (entry.id, entry.turn))
            .collect()
    }

    #[tokio::test]
    async fn a_turn_keeps_its_numbers_wherever_the_read_starts() {
        let long = Mutex::new(Transcript::read_from_the_end());
        turn_at(&long, EARLIER).await;
        turn_at(&long, LATER).await;
        let short = Mutex::new(Transcript::read_from_the_end());
        turn_at(&short, LATER).await;
        let older = Mutex::new(Transcript::read_from_the_end());
        turn_at(&older, EARLIER).await;

        let long = numbers(&*long.lock().await);
        let mut short = short.into_inner();
        assert_eq!(numbers(&short), long[3..]);
        assert_eq!(short.prepend(older.into_inner()).ok(), Some(3));
        assert_eq!(numbers(&short), long);
    }

    #[tokio::test]
    async fn older_turns_dated_after_the_held_ones_are_given_back_and_fit_undated() {
        let held = Mutex::new(Transcript::read_from_the_end());
        turn_at(&held, EARLIER).await;
        let misdated = Mutex::new(Transcript::read_from_the_end());
        turn_at(&misdated, LATER).await;
        let mut held = held.into_inner();
        assert!(held.prepend(misdated.into_inner()).is_err());

        for _ in 0..2 {
            let undated = Mutex::new(held.undated_before());
            turn_at(&undated, LATER).await;
            assert_eq!(held.prepend(undated.into_inner()).ok(), Some(3));
        }

        assert!(numbers(&held).is_sorted_by(|a, b| a.0 < b.0 && a.1 <= b.1));
        assert_eq!(held.entries().chunk_by(|a, b| a.turn == b.turn).count(), 3);
    }

    #[tokio::test]
    async fn a_restarted_transcript_gives_a_turn_the_numbers_it_had() {
        let held = Mutex::new(Transcript::read_from_the_end());
        turn_at(&held, EARLIER).await;
        let before = numbers(&*held.lock().await);

        held.lock().await.restart();
        turn_at(&held, EARLIER).await;

        assert_eq!(numbers(&*held.lock().await), before);
    }

    #[tokio::test]
    async fn a_change_recorded_now_reads_the_clock_and_no_upstream_seq() {
        let transcript = Mutex::new(Transcript::<()>::default());
        let (events, _heard) = broadcast::channel(4);
        let sink = Sink::now("s1", &transcript, &events);

        let before = now_ms();
        sink.record(|_| EntryBody::AgentMessage(v2::AgentMessage::new("a")))
            .await;

        let held = transcript.lock().await;
        assert!((before..=now_ms()).contains(&held.entries[0].recorded_at));
        assert!(held.minted.is_empty() && held.folded_through.is_none());
    }

    #[tokio::test]
    async fn ending_a_turn_settles_open_calls_records_the_end_and_emits_it() {
        let transcript = Mutex::new(Transcript::<()>::default());
        let (events, mut heard) = broadcast::channel(16);
        let sink = Sink::now("s1", &transcript, &events);
        sink.record(|_| {
            EntryBody::ToolCallUpdate(
                v2::ToolCallUpdate::new("call_1").status(v2::ToolCallStatus::InProgress),
            )
        })
        .await;
        transcript.lock().await.running = true;
        heard.recv().await.expect("the call's entry");

        end_turn(&sink, "end_turn".into(), true).await;

        let held = transcript.lock().await;
        assert!(!held.running);
        let [call, end] = held.entries() else {
            panic!("expected two entries, got {:?}", held.entries());
        };
        assert!(matches!(
            &call.body,
            EntryBody::ToolCallUpdate(call)
                if call.status.value() == Some(&v2::ToolCallStatus::Cancelled)
        ));
        assert!(matches!(&end.body, EntryBody::TurnEnd(end) if end.stop_reason == "end_turn"));
        drop(held);
        let mut ended = false;
        while let Ok((event, _)) = heard.try_recv() {
            ended |= matches!(event, Event::StateUpdate(params) if params.stop_reason.as_deref() == Some("end_turn"));
        }
        assert!(ended);
    }

    #[tokio::test]
    async fn a_removed_plan_is_patched_empty_then_removed_live() {
        let transcript = Mutex::new(Transcript::<()>::default());
        let (events, mut heard) = broadcast::channel(16);
        let sink = Sink::now("s1", &transcript, &events);
        let mut turn = crate::fold::TurnState::default();
        for update in [
            serde_json::json!({
                "sessionUpdate": "plan_update",
                "plan": {"type": "markdown", "planId": "p1", "content": "# Plan"},
            }),
            serde_json::json!({"sessionUpdate": "plan_removed", "planId": "p1"}),
            serde_json::json!({"sessionUpdate": "plan_removed", "planId": "unseen"}),
        ] {
            let update: agent_client_protocol::v1::schema::SessionUpdate =
                serde_json::from_value(update).expect("an ACP session update");
            crate::fold::handle_update(&sink, update.into(), &mut turn).await;
        }

        let mut frames = Vec::new();
        while let Ok((event, seq)) = heard.try_recv() {
            let envelope = event.into_sequenced_envelope(seq).expect("encodes");
            frames.push(serde_json::to_value(envelope).expect("serialises")["params"].clone());
        }
        let [_announced, emptied, removed] = frames.as_slice() else {
            panic!("expected three frames, got {frames:#?}");
        };
        assert_eq!(
            emptied["update"],
            serde_json::json!({
                "sessionUpdate": "plan_update",
                "plan": {"type": "items", "planId": "p1", "entries": []},
            })
        );
        assert_eq!(emptied["_meta"]["sh.uniji/entry"]["op"], "patch");
        assert_eq!(
            *removed,
            serde_json::json!({
                "sessionId": "s1",
                "update": {"sessionUpdate": "plan_removed", "planId": "p1"},
            })
        );
    }

    #[tokio::test]
    async fn a_terminal_recorded_after_a_turn_ended_does_not_reopen_it() {
        let transcript = Mutex::new(Transcript::<()>::default());
        let (events, _heard) = broadcast::channel(16);
        let sink = Sink::now("s1", &transcript, &events);
        sink.record(|_| EntryBody::ToolCallUpdate(v2::ToolCallUpdate::new("call_1")))
            .await;
        assert!(transcript.lock().await.turn_open());

        end_turn(&sink, "end_turn".into(), false).await;
        sink.record(|_| EntryBody::TerminalUpdate(v2::TerminalUpdate::new("call_1")))
            .await;

        assert!(!transcript.lock().await.turn_open());
    }
}
