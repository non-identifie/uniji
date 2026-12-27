//! What an agent on a relayed server asks of a person. The daemon keeps it, the hub writes it on
//! the session's row, and the row, read off the watch link, says when it no longer stands.
//! Specified in the agent-session protocol page, § A relayed session asking for a person.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::mpsc;
use uniji_client::hub::{Attentions, RowAttention};
use uniji_client::merge::{BackendId, Merge};
use uniji_protocol::RpcError;
use uniji_protocol::daemon::{NeedsUserRequest, NeedsUserResponse};
use uniji_protocol::entry::TurnIndex;
use uniji_protocol::session::{DismissAttentionRequest, SessionId, SessionInfo};
use uniji_protocol::time::now_ms;

use crate::attention::{Attention, Request};
use crate::ipc::encode_result;
use crate::session_home::{self, Listed};
use crate::session_token::write_private;
use crate::state::SharedState;

/// The first wait before the transcript is read again for a turn that followed the calling one;
/// each wait doubles it, up to [`REREAD_CEILING`].
const REREAD_FIRST: Duration = Duration::from_millis(500);

const REREAD_CEILING: Duration = Duration::from_secs(8);

/// Where the turn that called stands, so that its own row is not read as a new turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Caller {
    /// It runs, under this index when its server said one.
    Running(Option<TurnIndex>),
    /// Its row reads no turn, and whether a queued one already followed is being read.
    Checking,
    /// The next turn on the row is a new one.
    Over,
}

#[derive(Debug)]
struct Held {
    server: BackendId,
    attention: Attention,
    caller: Caller,
    /// Which call it stands under, so a check begun for an earlier one settles nothing.
    call: u64,
    /// A person's prompt has left for the server since the request showed.
    prompted: bool,
    prompted_at: Option<u64>,
    /// Its row was listed in this run: until then a partial list without it says nothing.
    listed: bool,
}

impl Held {
    /// Whether the last call still has an effect that a new turn ends.
    fn stands(&self) -> bool {
        self.attention.reason().is_some() || self.attention.is_silenced()
    }
}

/// One session's request or dismissal, as the file keeps it.
#[derive(Debug, Serialize, Deserialize)]
struct Stored {
    server: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    details: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    dismissed: Option<String>,
    /// The calling turn had ended.
    over: bool,
}

#[derive(Debug, Default)]
struct Kept {
    file: Option<PathBuf>,
    calls: u64,
    sessions: HashMap<SessionId, Held>,
    told: Vec<mpsc::UnboundedSender<(BackendId, SessionId)>>,
}

/// A transcript to read, to tell the calling turn from one that followed it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Check {
    server: BackendId,
    session: SessionId,
    call: u64,
    turn: TurnIndex,
}

/// The requests of the sessions on relayed servers, kept across a restart.
#[derive(Debug, Default)]
pub(crate) struct RelayedAttention {
    kept: Mutex<Kept>,
    followed: AtomicBool,
}

impl Kept {
    fn save(&self) -> std::io::Result<()> {
        let Some(file) = &self.file else {
            return Ok(());
        };
        let stored: BTreeMap<&SessionId, Stored> = self
            .sessions
            .iter()
            .filter(|(_, held)| held.attention != Attention::Quiet)
            .map(|(session, held)| {
                let request = held.attention.request();
                let stored = Stored {
                    server: held.server.0.clone(),
                    reason: request.map(|request| request.reason.clone()),
                    details: request.and_then(|request| request.details.clone()),
                    dismissed: held.attention.dismissed().map(str::to_string),
                    over: held.caller == Caller::Over,
                };
                (session, stored)
            })
            .collect();
        write_private(file, &serde_json::to_vec_pretty(&stored)?)
    }

    fn save_or_warn(&self) {
        if let Err(error) = self.save() {
            tracing::warn!(%error, "could not keep what relayed sessions ask of a person");
        }
    }

    fn tell(&mut self, server: &BackendId, session: &SessionId) {
        self.told
            .retain(|told| told.send((server.clone(), session.clone())).is_ok());
    }

    /// Ends the last call's effect, keeping a dismissal.
    fn withdraw(&mut self, session: &SessionId) {
        let Some(held) = self.sessions.get_mut(session) else {
            return;
        };
        held.caller = Caller::Over;
        let was_silenced = held.attention.is_silenced();
        if held.attention.withdraw() || was_silenced {
            let server = held.server.clone();
            self.save_or_warn();
            self.tell(&server, session);
        }
    }
}

impl RelayedAttention {
    fn held(&self) -> MutexGuard<'_, Kept> {
        self.kept.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Keeps the requests in `file` from now on, with those it holds for the servers `relayed`.
    pub(crate) fn open(&self, file: PathBuf, relayed: &BTreeSet<&BackendId>) {
        let stored = match std::fs::read(&file) {
            Ok(bytes) => serde_json::from_slice(&bytes).unwrap_or_else(|error| {
                tracing::warn!(file = %file.display(), %error, "relayed sessions' requests are lost");
                BTreeMap::<SessionId, Stored>::new()
            }),
            Err(error) => {
                if error.kind() != std::io::ErrorKind::NotFound {
                    tracing::warn!(file = %file.display(), %error, "relayed sessions' requests are unread");
                }
                BTreeMap::new()
            }
        };
        let mut kept = self.held();
        kept.file = Some(file);
        for (session, stored) in stored {
            let server = BackendId(stored.server);
            if !relayed.contains(&server) {
                continue;
            }
            let held = Held {
                server,
                attention: Attention::stored(stored.reason, stored.details, stored.dismissed),
                caller: if stored.over {
                    Caller::Over
                } else {
                    Caller::Running(None)
                },
                call: 0,
                prompted: false,
                prompted_at: None,
                listed: false,
            };
            kept.sessions.insert(session, held);
        }
    }

    /// Raises `request`, called for in `turn`, or answers `false` when the person already put its
    /// reason aside, with the transcript read that says whether another turn followed.
    fn raise(
        &self,
        server: &BackendId,
        session: &SessionId,
        request: Request,
        caller: Caller,
    ) -> (bool, Option<Check>) {
        let mut kept = self.held();
        kept.calls += 1;
        let call = kept.calls;
        let held = kept
            .sessions
            .entry(session.clone())
            .or_insert_with(|| Held {
                server: server.clone(),
                attention: Attention::Quiet,
                caller,
                call,
                prompted: false,
                prompted_at: None,
                listed: true,
            });
        held.server = server.clone();
        held.caller = caller;
        held.call = call;
        let shown = held.attention.raise(request, 0);
        if shown {
            held.prompted = false;
        }
        kept.save_or_warn();
        kept.tell(server, session);
        let check = match caller {
            Caller::Running(Some(turn)) => Some(Check {
                server: server.clone(),
                session: session.clone(),
                call,
                turn,
            }),
            _ => None,
        };
        (shown, check)
    }

    /// A person's prompt is on its way to `session`'s server, which may yet refuse it.
    pub(crate) fn prompt_sent(&self, session: &str) {
        if let Some(held) = self.held().sessions.get_mut(session) {
            held.prompted = true;
        }
    }

    /// `session`'s server took a person's prompt, which ends a request or a dismissal that stood
    /// when it was sent.
    pub(crate) fn person_wrote(&self, session: &str) {
        let session = session.to_string();
        let mut kept = self.held();
        let Some(held) = kept.sessions.get_mut(&session) else {
            return;
        };
        let server = held.server.clone();
        held.prompted_at = Some(now_ms());
        if std::mem::take(&mut held.prompted) && held.attention != Attention::Quiet {
            held.attention = Attention::Quiet;
            kept.save_or_warn();
        }
        kept.tell(&server, &session);
    }

    /// Applies `session`'s row, answering the transcript read that says whether the calling turn
    /// was the last.
    fn observe(&self, session: &SessionId, listed: &Listed) -> Option<Check> {
        let mut kept = self.held();
        let held = kept.sessions.get_mut(session)?;
        let row = match listed {
            Listed::Row(row) => {
                held.listed = true;
                row
            }
            Listed::Gone { whole: false } if !held.listed => return None,
            Listed::Unread => {
                if let Caller::Running(turn) = &mut held.caller {
                    *turn = None;
                }
                return None;
            }
            Listed::Gone { .. } => {
                let server = held.server.clone();
                kept.sessions.remove(session);
                kept.save_or_warn();
                kept.tell(&server, session);
                return None;
            }
        };
        if session_home::is_archived(row) {
            kept.withdraw(session);
            return None;
        }
        match (row.status().has_turn(), held.caller) {
            (true, Caller::Checking | Caller::Over) => kept.withdraw(session),
            (false, Caller::Running(None)) => {
                held.caller = Caller::Over;
                kept.save_or_warn();
            }
            (false, Caller::Running(Some(turn))) => {
                held.caller = Caller::Checking;
                return Some(Check {
                    server: held.server.clone(),
                    session: session.clone(),
                    call: held.call,
                    turn,
                });
            }
            (true, Caller::Running(_)) | (false, Caller::Checking | Caller::Over) => {}
        }
        None
    }

    /// Settles `check` by whether another turn followed the calling one.
    fn checked(&self, check: &Check, followed: bool) {
        let mut kept = self.held();
        let Some(held) = kept.sessions.get_mut(&check.session) else {
            return;
        };
        if held.call != check.call || held.caller == Caller::Over {
            return;
        }
        if followed {
            kept.withdraw(&check.session);
        } else if held.caller == Caller::Checking {
            held.caller = Caller::Over;
            kept.save_or_warn();
            kept.tell(&check.server, &check.session);
        }
    }

    /// Whether the turn `check` names was still the calling one when the row last said.
    fn is_calling(&self, check: &Check) -> bool {
        self.held()
            .sessions
            .get(&check.session)
            .is_some_and(|held| {
                held.call == check.call
                    && held.caller == Caller::Running(Some(check.turn))
                    && held.stands()
            })
    }

    /// Whether `row`, which reads no turn, may be the end of a turn that followed the calling one,
    /// whose request then no longer stands.
    pub(crate) fn is_unsettled(&self, server: &BackendId, row: &SessionInfo) -> bool {
        !row.status().has_turn()
            && self.held().sessions.get(&row.id).is_some_and(|held| {
                held.server == *server
                    && held.stands()
                    && matches!(held.caller, Caller::Running(Some(_)) | Caller::Checking)
            })
    }

    /// The sessions a row can still change something of, each with its server.
    fn standing(&self) -> Vec<(BackendId, SessionId)> {
        self.held()
            .sessions
            .iter()
            .map(|(session, held)| (held.server.clone(), session.clone()))
            .collect()
    }

    /// Writes on `row`, listed by the relayed `server`, what a client of the hub reads there.
    pub(crate) fn mark(&self, server: &BackendId, row: &mut SessionInfo) {
        if row.uniji.needs_user.is_none()
            && let Some(held) = self.on_row(server, &row.id)
        {
            row.uniji.needs_user = Some(held.reason);
            row.uniji.attention = Some(held.request);
        }
    }

    /// Whether the last call of `session`'s agent repeated a reason the person had put aside.
    pub(crate) fn is_silenced(&self, server: &BackendId, session: &SessionId) -> bool {
        self.held()
            .sessions
            .get(session)
            .is_some_and(|held| held.server == *server && held.attention.is_silenced())
    }

    /// When a person's prompt last reached `session`, of those that asked for a person.
    pub(crate) fn prompted_at(&self, server: &BackendId, session: &SessionId) -> Option<u64> {
        self.held()
            .sessions
            .get(session)
            .filter(|held| held.server == *server)?
            .prompted_at
    }
}

impl Attentions for RelayedAttention {
    fn on_row(&self, server: &BackendId, session: &str) -> Option<RowAttention> {
        let kept = self.held();
        let held = kept
            .sessions
            .get(session)
            .filter(|held| held.server == *server)?;
        Some(RowAttention {
            reason: held.attention.reason()?.to_string(),
            request: held.attention.on_row()?,
        })
    }

    fn dismiss(
        &self,
        server: &BackendId,
        request: &DismissAttentionRequest,
    ) -> Result<(), RpcError> {
        let mut kept = self.held();
        let Some(held) = kept
            .sessions
            .get_mut(&request.session_id)
            .filter(|held| held.server == *server)
        else {
            return Ok(());
        };
        let open = held.attention.clone();
        if !held.attention.dismiss(&request.reason) {
            return Ok(());
        }
        if let Err(error) = kept.save() {
            tracing::warn!(%error, "could not keep a dismissal on a relayed session");
            if let Some(held) = kept.sessions.get_mut(&request.session_id) {
                held.attention = open;
            }
            return Err(RpcError::internal_error("the dismissal could not be saved"));
        }
        kept.tell(server, &request.session_id);
        Ok(())
    }

    fn changes(&self) -> mpsc::UnboundedReceiver<(BackendId, SessionId)> {
        let (told, changes) = mpsc::unbounded_channel();
        let mut kept = self.held();
        kept.told.retain(|told| !told.is_closed());
        kept.told.push(told);
        changes
    }
}

/// Serves `_sh.uniji/self/needs_user` to `session`, on the relayed server `backend`.
///
/// # Errors
///
/// When the reason or the details break their limits, or the server no longer lists the session.
pub(crate) async fn declare(
    params: NeedsUserRequest,
    session: SessionId,
    backend: BackendId,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    let request = crate::needs_user_tool::checked(params.reason, params.details)?;
    session_home::row_on(state, &backend, &session)
        .ok_or_else(crate::archive_tool::session_gone)?;
    let caller = calling_turn(state, &backend, &session).await;
    let (shown, check) = state
        .relays
        .attention()
        .raise(&backend, &session, request, caller);
    follow(state);
    if let Some(check) = check {
        tokio::spawn(follow_turn(Arc::clone(state), check));
    }
    encode_result(&NeedsUserResponse { dismissed: !shown })
}

/// The turn the call comes from, once the row that may lag it reads one.
async fn calling_turn(state: &SharedState, backend: &BackendId, session: &SessionId) -> Caller {
    if !session_home::has_turn_soon(state, backend, session).await {
        return Caller::Over;
    }
    let running = crate::relayed_archive::running_turn(state, backend, session);
    let turn = tokio::time::timeout(session_home::WITHIN, running).await;
    Caller::Running(turn.ok().and_then(Result::ok))
}

/// Reads the rows of the sessions that asked for a person, for the daemon's life, once one has.
pub(crate) fn follow(state: &Arc<SharedState>) {
    let attention = state.relays.attention();
    if attention.standing().is_empty() || attention.followed.swap(true, Ordering::Relaxed) {
        return;
    }
    let Some(merge) = state.relays.watched(&state.product_version.to_string()) else {
        return;
    };
    let mut raised = attention.changes();
    let state = Arc::clone(state);
    tokio::spawn(async move {
        let mut changes = merge.changes();
        loop {
            settle(&merge, &state);
            tokio::select! {
                () = changes.changed() => {}
                Some(_) = raised.recv() => {}
                () = state.shutdown.wait() => return,
            }
        }
    });
}

fn settle(merge: &Merge, state: &Arc<SharedState>) {
    let attention = state.relays.attention();
    for (server, session) in attention.standing() {
        let listed = session_home::listed_on(merge, &server, &session);
        if let Some(check) = attention.observe(&session, &listed) {
            tokio::spawn(settle_check(Arc::clone(state), check));
        }
    }
}

/// Reads the transcript while the calling turn runs: its row may read no end between that turn
/// and one queued behind it.
async fn follow_turn(state: Arc<SharedState>, check: Check) {
    let mut wait = REREAD_FIRST;
    loop {
        tokio::select! {
            () = tokio::time::sleep(wait) => {}
            () = state.shutdown.wait() => return,
        }
        if !state.relays.attention().is_calling(&check) {
            return;
        }
        if has_followed(&state, &check).await {
            state.relays.attention().checked(&check, true);
            return;
        }
        wait = (wait * 2).min(REREAD_CEILING);
    }
}

async fn settle_check(state: Arc<SharedState>, check: Check) {
    let followed = has_followed(&state, &check).await;
    state.relays.attention().checked(&check, followed);
}

async fn has_followed(state: &SharedState, check: &Check) -> bool {
    match session_home::opened(state, &check.server, &check.session).await {
        Ok(opened) => opened
            .transcript
            .last()
            .is_some_and(|last| last.turn != check.turn),
        Err(error) => {
            tracing::warn!(session = check.session, server = %check.server, ?error, "whether a turn followed the call is unread");
            false
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    const TURN: TurnIndex = 7;

    fn asking(caller: Caller) -> (RelayedAttention, SessionId) {
        let attention = RelayedAttention::default();
        let session = SessionId::from("s");
        attention.raise(
            &"desk".into(),
            &session,
            Request::new("merge", None),
            caller,
        );
        (attention, session)
    }

    fn row(state: &str) -> Listed {
        let row = serde_json::json!({"sessionId": "s", "title": "s", "cwd": null, "_meta": {
            "sh.uniji/session": {"agent": "a", "createdAt": 1, "capabilities": {}, "state": state,
                "promptCapabilities": {}, "lastError": null, "account": null}}});
        Listed::Row(Box::new(serde_json::from_value(row).expect("a row")))
    }

    fn asks(attention: &RelayedAttention) -> bool {
        attention.on_row(&"desk".into(), "s").is_some()
    }

    #[test]
    fn the_calling_turns_end_keeps_the_request_and_the_next_turn_ends_it() {
        let (attention, session) = asking(Caller::Running(Some(TURN)));

        assert_eq!(attention.observe(&session, &row("running")), None);
        let check = attention
            .observe(&session, &row("idle"))
            .expect("the transcript is read");
        assert_eq!(check.turn, TURN);
        assert_eq!(attention.observe(&session, &row("idle")), None, "once");
        attention.checked(&check, false);
        assert!(asks(&attention));

        attention.observe(&session, &row("running"));
        assert!(!asks(&attention));
    }

    #[test]
    fn a_turn_that_followed_with_no_idle_row_between_ends_the_request() {
        let (attention, session) = asking(Caller::Running(Some(TURN)));
        let check = attention
            .observe(&session, &row("idle"))
            .expect("the transcript is read");

        attention.checked(&check, true);

        assert!(!asks(&attention));
    }

    #[test]
    fn a_check_of_an_earlier_call_settles_nothing() {
        let (attention, session) = asking(Caller::Running(Some(TURN)));
        let check = attention
            .observe(&session, &row("idle"))
            .expect("the transcript is read");
        let again = Caller::Running(Some(TURN + 1));
        attention.raise(&"desk".into(), &session, Request::new("read", None), again);

        attention.checked(&check, true);

        assert!(asks(&attention));
    }

    fn kept_from_an_earlier_run() -> (RelayedAttention, SessionId) {
        let (attention, session) = asking(Caller::Over);
        let mut kept = attention.held();
        kept.sessions.get_mut(&session).expect("held").listed = false;
        drop(kept);
        (attention, session)
    }

    #[test]
    fn a_kept_request_outlives_a_partial_list_that_never_held_its_session() {
        let (attention, session) = kept_from_an_earlier_run();

        attention.observe(&session, &Listed::Gone { whole: false });
        assert!(asks(&attention), "a partial list after a restart");

        attention.observe(&session, &row("idle"));
        attention.observe(&session, &Listed::Gone { whole: false });
        assert!(!asks(&attention));
    }

    #[test]
    fn a_kept_request_ends_with_a_whole_list_without_its_session() {
        let (attention, session) = kept_from_an_earlier_run();

        attention.observe(&session, &Listed::Unread);
        assert!(asks(&attention), "a link that is down");

        attention.observe(&session, &Listed::Gone { whole: true });
        assert!(!asks(&attention));
    }

    #[test]
    fn a_lost_link_keeps_the_request_and_compares_no_turn_after_it() {
        let (attention, session) = asking(Caller::Running(Some(TURN)));

        attention.observe(&session, &Listed::Unread);
        attention.observe(&session, &row("running"));
        assert_eq!(attention.observe(&session, &row("idle")), None);

        assert!(asks(&attention));
    }

    #[test]
    fn a_session_whose_agent_is_put_to_sleep_still_asks() {
        let (attention, session) = asking(Caller::Over);

        attention.observe(&session, &row("_sh.uniji/asleep"));

        assert!(asks(&attention));
    }

    #[test]
    fn a_prompt_sent_before_the_request_showed_or_refused_ends_nothing() {
        let (attention, session) = asking(Caller::Over);
        attention.person_wrote(&session);
        assert!(asks(&attention), "taken, but sent before the request");

        attention.prompt_sent(&session);
        assert!(asks(&attention), "the server may refuse it");
        attention.person_wrote(&session);
        assert!(!asks(&attention));
    }

    #[test]
    fn a_file_keeps_the_requests_of_the_servers_still_relayed() {
        let dir = tempfile::tempdir().expect("tempdir");
        let file = dir.path().join("relayed-attention.json");
        let first = RelayedAttention::default();
        first.open(file.clone(), &BTreeSet::new());
        for server in ["desk", "gone"] {
            let details = Some("Checks are green".to_string());
            let request = Request::new("merge", details);
            first.raise(&server.into(), &server.to_string(), request, Caller::Over);
        }

        let second = RelayedAttention::default();
        second.open(file, &BTreeSet::from([&"desk".into()]));

        let kept = second.on_row(&"desk".into(), "desk").expect("kept");
        assert_eq!(kept.reason, "merge");
        assert_eq!(kept.request.details.as_deref(), Some("Checks are green"));
        assert_eq!(second.on_row(&"gone".into(), "gone"), None);
    }
}
