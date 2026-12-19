//! The pending-elicitation registry — what the daemon holds between an
//! agent's `elicitation/create` and a client answering it.
//!
//! **The daemon never chooses an answer**, as with [`crate::permission`]:
//! `ElicitationRegistry::respond` checks a client's response against the
//! form it answers and refuses anything else rather than repairing it. Guarded
//! by a `std::sync` mutex for the reason the permission registry is:
//! [`ElicitationLease`]'s `Drop` has to take the lock.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tokio::sync::oneshot;
use uniji_protocol::entry::EntryId;
use uniji_protocol::entry::{ElicitationBody, EntryBody};
use uniji_protocol::{
    RpcError,
    elicitation::{
        CreateElicitationResponse, ElicitationId, ElicitationRequestedNotification,
        ElicitationResolvedNotification, ElicitationSchema, Meta, RaisedMode, Unfit, validate,
        validate_page,
    },
    event::Event,
    session::SessionId,
};
use uniji_server::asks::Resolutions;
use uniji_server::elicitation::cancelled;

use crate::permission::{AgentGone, AskScope, Deliver, ids_where};
use crate::session_file::Transcript;
use crate::state::SharedState;

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum RespondError {
    /// Never raised, already answered, or withdrawn — one case, as for permissions.
    /// Holds what it resolved with, when the registry still knows.
    NotPending(Option<Box<CreateElicitationResponse>>),
    Invalid(Unfit),
    /// The agent's connection did not take the response; the elicitation stays pending.
    AgentGone,
}

impl RespondError {
    pub(crate) fn into_rpc(self, elicitation_id: &str) -> RpcError {
        match self {
            Self::NotPending(response) => {
                RpcError::unknown_elicitation(elicitation_id, response.as_deref())
            }
            Self::Invalid(unfit) => unfit.refusal(elicitation_id),
            Self::AgentGone => RpcError::unreachable(format!(
                "the agent that asked elicitation {elicitation_id} is gone"
            )),
        }
    }
}

/// What an agent asked, before the registry gives it an id.
#[derive(Debug)]
pub struct Asked {
    /// The session the agent asked in.
    pub session_id: SessionId,
    /// The call the question belongs to, when the agent named one.
    pub tool_call_id: Option<String>,
    /// What the agent asks the person.
    pub message: String,
    /// The form the answer has to fit; empty for a page to open.
    pub requested_schema: ElicitationSchema,
    /// The page to open, when the agent asks for one rather than a form.
    pub url: Option<String>,
    /// When the agent stops waiting, in milliseconds since the epoch.
    pub deadline_at: Option<u64>,
    /// The agent's own `_meta`, passed through.
    pub meta: Option<Meta>,
}

struct Pending {
    params: ElicitationRequestedNotification,
    deliver: Deliver<CreateElicitationResponse>,
    /// Wakes the ACP handler holding the agent's turn open.
    answer: oneshot::Sender<()>,
    seq: u64,
    scope: AskScope,
}

impl Pending {
    fn resolved(&self, response: CreateElicitationResponse) -> ElicitationResolvedNotification {
        ElicitationResolvedNotification {
            session_id: self.params.session_id.clone(),
            elicitation_id: self.params.elicitation_id.clone(),
            response,
        }
    }
}

#[derive(Default)]
struct Held {
    pending: BTreeMap<String, Pending>,
    resolutions: Resolutions<CreateElicitationResponse>,
}

impl Held {
    /// The agent's connection may already be gone, which a withdrawal does not wait on.
    fn withdraw(
        &mut self,
        elicitation_id: &str,
        announce: &mut impl FnMut(ElicitationResolvedNotification),
    ) -> Option<Pending> {
        let entry = self.pending.remove(elicitation_id)?;
        let _ = (entry.deliver)(&cancelled());
        self.resolutions.keep(elicitation_id, cancelled());
        announce(entry.resolved(cancelled()));
        Some(entry)
    }
}

/// Every elicitation still waiting for a client, and what the latest resolved with.
pub struct ElicitationRegistry {
    held: Mutex<Held>,
    next_id: AtomicU64,
    boot: u64,
}

impl std::fmt::Debug for ElicitationRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ElicitationRegistry")
            .field("pending", &self.held().pending.len())
            .finish_non_exhaustive()
    }
}

impl Default for ElicitationRegistry {
    fn default() -> Self {
        Self::starting_at(crate::session_file::now_ms())
    }
}

impl ElicitationRegistry {
    /// `boot` tells this daemon's ids from an earlier one's, whose entries a restored transcript
    /// still holds.
    #[must_use]
    pub(crate) fn starting_at(boot: u64) -> Self {
        Self {
            held: Mutex::default(),
            next_id: AtomicU64::new(0),
            boot,
        }
    }

    fn held(&self) -> MutexGuard<'_, Held> {
        // Every operation is one insert or remove, so a poisoned map is still whole.
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn resolution(&self, elicitation_id: &str) -> Option<CreateElicitationResponse> {
        self.held().resolutions.of(elicitation_id).cloned()
    }

    /// `earlier` is the id of the entry a re-sent request takes back. It keeps that id, since
    /// a patch cannot rename its item (the transcript protocol page, § A patch).
    pub fn register(
        &self,
        earlier: Option<ElicitationId>,
        asked: Asked,
        scope: AskScope,
        deliver: impl Fn(&CreateElicitationResponse) -> Result<(), AgentGone> + Send + 'static,
    ) -> (ElicitationRequestedNotification, oneshot::Receiver<()>) {
        let seq = self.next_id.fetch_add(1, Ordering::SeqCst) + 1;
        let elicitation_id = earlier.unwrap_or_else(|| {
            let minted = format!("elicitation-{}-{seq}", self.boot);
            ElicitationId::new(uniji_server::question_id::of(&asked.session_id, &minted).as_str())
        });
        let params = ElicitationRequestedNotification {
            session_id: asked.session_id,
            elicitation_id,
            tool_call_id: asked.tool_call_id,
            message: asked.message,
            requested_schema: asked.requested_schema,
            mode: if asked.url.is_some() {
                RaisedMode::Url
            } else {
                RaisedMode::Form
            },
            url: asked.url,
            deadline_at: asked.deadline_at,
            meta: asked.meta,
        };
        let (answer, receiver) = oneshot::channel();
        self.held().pending.insert(
            params.elicitation_id.0.to_string(),
            Pending {
                params: params.clone(),
                deliver: Box::new(deliver),
                answer,
                seq,
                scope,
            },
        );
        (params, receiver)
    }

    /// Validated before it is removed, so a refused response leaves the
    /// elicitation pending for the next client. Ordered as
    /// [`PermissionRegistry::answer`](crate::permission::PermissionRegistry::answer) is.
    pub(crate) fn respond(
        &self,
        elicitation_id: &str,
        response: CreateElicitationResponse,
        announce: impl FnOnce(ElicitationResolvedNotification),
    ) -> Result<SessionId, RespondError> {
        let mut held = self.held();
        let resolution = held.resolutions.of(elicitation_id).cloned();
        let not_pending = RespondError::NotPending(resolution.map(Box::new));
        let Some(entry) = held.pending.get(elicitation_id) else {
            return Err(not_pending);
        };
        match entry.params.mode {
            RaisedMode::Url => validate_page(&response),
            _ => validate(&entry.params.requested_schema, &response),
        }
        .map_err(RespondError::Invalid)?;
        (entry.deliver)(&response).map_err(|AgentGone| RespondError::AgentGone)?;
        let Some(entry) = held.pending.remove(elicitation_id) else {
            return Err(not_pending);
        };
        held.resolutions.keep(elicitation_id, response.clone());
        announce(entry.resolved(response));
        let _ = entry.answer.send(());
        Ok(entry.params.session_id)
    }

    /// `None` once answered, which keeps a lease from announcing a second
    /// resolution. `announce` runs under the lock, as in [`Self::respond`].
    pub(crate) fn withdraw(
        &self,
        elicitation_id: &str,
        mut announce: impl FnMut(ElicitationResolvedNotification),
    ) -> Option<SessionId> {
        self.held()
            .withdraw(elicitation_id, &mut announce)
            .map(|entry| entry.params.session_id)
    }

    /// `announce` runs for each withdrawal under the lock, before the agent's
    /// task is released, as in [`Self::respond`].
    pub(crate) fn withdraw_session(
        &self,
        session_id: &str,
        only: Option<AskScope>,
        mut announce: impl FnMut(ElicitationResolvedNotification),
    ) {
        let mut held = self.held();
        let ours = ids_where(&held.pending, |entry| {
            entry.params.session_id == session_id && only.is_none_or(|scope| entry.scope == scope)
        });
        let _until_all_are_announced: Vec<Pending> = ours
            .iter()
            .filter_map(|id| held.withdraw(id, &mut announce))
            .collect();
    }

    /// Oldest first.
    pub fn pending_for(&self, session_id: &str) -> Vec<ElicitationRequestedNotification> {
        let mut found: Vec<(u64, ElicitationRequestedNotification)> = self
            .held()
            .pending
            .iter()
            .filter(|(_, entry)| entry.params.session_id == session_id)
            .map(|(_, entry)| (entry.seq, entry.params.clone()))
            .collect();
        found.sort_by_key(|(n, _)| *n);
        found.into_iter().map(|(_, params)| params).collect()
    }

    pub(crate) fn adopt_into_turn(&self, session_id: &str) {
        for entry in self.held().pending.values_mut() {
            if entry.params.session_id == session_id {
                entry.scope = AskScope::Turn;
            }
        }
    }

    pub(crate) fn scope_of(&self, id: &str) -> Option<AskScope> {
        self.held().pending.get(id).map(|entry| entry.scope)
    }

    pub(crate) fn has_pending_for(&self, session_id: &str, only: Option<AskScope>) -> bool {
        self.held().pending.values().any(|entry| {
            entry.params.session_id == session_id && only.is_none_or(|scope| entry.scope == scope)
        })
    }
}

/// A pending elicitation's tenure, held by the ACP handler for as long as the
/// agent's request is open. On `Drop` it withdraws the elicitation, announces it
/// cancelled unless a client answered first, and records how it ended on its
/// entry, so an adapter exiting under it ends it the way an answer would.
pub struct ElicitationLease {
    state: Arc<SharedState>,
    elicitation_id: ElicitationId,
    recorded: Option<RecordedElicitation>,
}

impl std::fmt::Debug for ElicitationLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ElicitationLease")
            .field("elicitation_id", &self.elicitation_id)
            .finish_non_exhaustive()
    }
}

/// Where an elicitation's pending entry sits, so whoever ends it can write its
/// response there.
pub struct RecordedElicitation {
    /// The session the elicitation belongs to.
    pub session_id: SessionId,
    /// The transcript the entry sits in.
    pub transcript: Arc<Transcript>,
    /// The entry the elicitation was written as.
    pub entry_id: EntryId,
    /// The entry's body as written while the elicitation was pending.
    pub pending: ElicitationBody,
}

impl std::fmt::Debug for RecordedElicitation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RecordedElicitation")
            .field("session_id", &self.session_id)
            .field("entry_id", &self.entry_id)
            .finish_non_exhaustive()
    }
}

impl ElicitationLease {
    /// Holds `elicitation_id` in `state`'s registry until the lease is dropped,
    /// recording how it ended at `recorded` when there is a transcript entry.
    #[must_use]
    pub fn new(
        state: Arc<SharedState>,
        elicitation_id: ElicitationId,
        recorded: Option<RecordedElicitation>,
    ) -> Self {
        Self {
            state,
            elicitation_id,
            recorded,
        }
    }
}

impl Drop for ElicitationLease {
    fn drop(&mut self) {
        let withdrawn = self
            .state
            .elicitations
            .withdraw(&self.elicitation_id.0, |resolved| {
                self.state.publish(Event::ElicitationResolved(resolved));
            });
        let recorded = self.recorded.take();
        if withdrawn.is_none() && recorded.is_none() {
            return;
        }
        let response = self
            .state
            .elicitations
            .resolution(&self.elicitation_id.0)
            .unwrap_or_else(cancelled);
        // `Drop` cannot await; outside a runtime there is no transcript writer to reach.
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let state = self.state.clone();
        runtime.spawn(async move {
            if let Some(recorded) = recorded {
                let ended = ElicitationBody {
                    response: Some(response),
                    decided_at: Some(crate::session_file::now_ms()),
                    ..recorded.pending
                };
                crate::session_file::update_entry(
                    &state,
                    &recorded.session_id,
                    &recorded.transcript,
                    recorded.entry_id,
                    EntryBody::Elicitation(ended),
                )
                .await;
            }
            if let Some(session_id) = withdrawn {
                crate::session_view::publish_session_changed(&state, &session_id).await;
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use uniji_protocol::elicitation::ElicitationAction;

    use super::*;

    fn store() -> ElicitationSchema {
        serde_json::from_value(json!({
            "type": "object",
            "properties": {"store": {"type": "string", "oneOf": [
                {"const": "Postgres", "title": "Postgres"},
                {"const": "SQLite", "title": "SQLite"}
            ]}}
        }))
        .expect("a form")
    }

    fn asked(session: &str, meta: Option<Meta>) -> Asked {
        Asked {
            session_id: session.to_string(),
            tool_call_id: None,
            message: "Which?".to_string(),
            requested_schema: store(),
            url: None,
            deadline_at: None,
            meta,
        }
    }

    fn register(registry: &ElicitationRegistry, session: &str) -> (String, oneshot::Receiver<()>) {
        let (params, receiver) =
            registry.register(None, asked(session, None), AskScope::Turn, |_| Ok(()));
        (params.elicitation_id.0.to_string(), receiver)
    }

    fn pick(value: &str) -> CreateElicitationResponse {
        serde_json::from_value(json!({"action": "accept", "content": {"store": value}}))
            .expect("a response")
    }

    fn declined() -> CreateElicitationResponse {
        CreateElicitationResponse::new(ElicitationAction::Decline)
    }

    #[tokio::test]
    async fn an_answer_reaches_the_handler_and_a_second_is_not_pending() {
        let registry = ElicitationRegistry::default();
        let (id, receiver) = register(&registry, "s1");

        assert_eq!(
            registry.respond(&id, pick("SQLite"), |_| {}),
            Ok("s1".to_string())
        );
        receiver.await.expect("woken");
        assert_eq!(
            registry.respond(&id, declined(), |_| {}),
            Err(RespondError::NotPending(Some(Box::new(pick("SQLite")))))
        );
    }

    /// The elicitation protocol page, § Fan-out and the life of an elicitation:
    /// the agent accepts, then the resolution goes out.
    #[test]
    fn the_agent_is_handed_the_answer_before_it_is_announced() {
        let registry = ElicitationRegistry::default();
        let steps = Arc::new(Mutex::new(Vec::new()));
        let delivered = Arc::clone(&steps);
        let (params, _receiver) =
            registry.register(None, asked("s1", None), AskScope::Turn, move |response| {
                delivered
                    .lock()
                    .expect("steps")
                    .push(("agent", response.clone()));
                Ok(())
            });
        registry
            .respond(&params.elicitation_id.0, declined(), |resolved| {
                steps
                    .lock()
                    .expect("steps")
                    .push(("resolved", resolved.response));
            })
            .expect("pending");
        assert_eq!(
            *steps.lock().expect("steps"),
            [("agent", declined()), ("resolved", declined())]
        );
    }

    #[test]
    fn an_answer_the_agent_does_not_take_leaves_it_pending() {
        let registry = ElicitationRegistry::default();
        let (params, _receiver) =
            registry.register(None, asked("s1", None), AskScope::Turn, |_| Err(AgentGone));
        assert_eq!(
            registry.respond(&params.elicitation_id.0, declined(), |_| panic!(
                "not resolved"
            )),
            Err(RespondError::AgentGone)
        );
        assert!(registry.has_pending_for("s1", None));
    }

    /// The elicitation protocol page, § `_sh.uniji/elicitation/requested`: the push and
    /// what `session/open` lists carry the agent's `_meta`, in form mode.
    #[test]
    fn the_agents_meta_is_raised_in_form_mode() {
        let registry = ElicitationRegistry::default();
        let serde_json::Value::Object(meta) = json!({"vendor": 1}) else {
            unreachable!("an object literal");
        };
        let (params, _answer) = registry.register(
            None,
            asked("s1", Some(meta.clone())),
            AskScope::Turn,
            |_| Ok(()),
        );
        assert_eq!(params.mode, RaisedMode::Form);
        assert_eq!(params.meta, Some(meta));
        assert_eq!(registry.pending_for("s1"), vec![params]);
    }

    /// The permissions protocol page, § A question's id.
    #[test]
    fn an_id_carries_its_session() {
        let registry = ElicitationRegistry::starting_at(7);
        let (id, _a) = register(&registry, "claude:1:s1");
        assert_eq!(id, "claude:1:s1/elicitation-7-1");
    }

    #[test]
    fn a_restarted_daemon_does_not_repeat_an_id() {
        let before = ElicitationRegistry::starting_at(1_000);
        let after = ElicitationRegistry::starting_at(2_000);
        let (first, _a) = register(&before, "s1");
        let (second, _b) = register(&after, "s1");
        assert_ne!(first, second);
    }

    #[test]
    fn a_refused_answer_leaves_it_pending() {
        let registry = ElicitationRegistry::default();
        let (id, _receiver) = register(&registry, "s1");

        assert!(matches!(
            registry.respond(&id, pick("MySQL"), |_| {}),
            Err(RespondError::Invalid(_))
        ));
        assert!(registry.has_pending_for("s1", None));
    }

    #[test]
    fn pending_is_oldest_first_past_nine() {
        let registry = ElicitationRegistry::default();
        let receivers: Vec<_> = (0..11).map(|_| register(&registry, "s1")).collect();
        let ids: Vec<String> = registry
            .pending_for("s1")
            .into_iter()
            .map(|params| params.elicitation_id.0.to_string())
            .collect();
        let expected: Vec<String> = receivers.into_iter().map(|(id, _)| id).collect();
        assert_eq!(ids, expected);
    }

    #[test]
    fn an_answer_that_beat_the_agents_cancel_is_what_settles() {
        let registry = ElicitationRegistry::default();
        let (id, _receiver) = register(&registry, "s1");
        registry
            .respond(&id, declined(), |_| {})
            .expect("the client wins in the registry");
        assert_eq!(
            registry.withdraw(&id, |_| panic!("already resolved")),
            None,
            "the lease withdraws nothing"
        );
        assert_eq!(registry.resolution(&id), Some(declined()));
    }

    #[test]
    fn a_cancel_with_no_answer_behind_it_settles_cancelled() {
        let registry = ElicitationRegistry::default();
        let (id, _receiver) = register(&registry, "s1");
        assert_eq!(registry.withdraw(&id, |_| {}), Some("s1".to_string()));
        assert_eq!(registry.resolution(&id), Some(cancelled()));
    }

    #[test]
    fn withdrawing_reports_the_session_once() {
        let registry = ElicitationRegistry::default();
        let (id, _receiver) = register(&registry, "s1");
        assert_eq!(registry.withdraw(&id, |_| {}), Some("s1".to_string()));
        assert_eq!(registry.withdraw(&id, |_| {}), None);
    }

    /// The elicitation protocol page, § The elicitation entry: the resolution
    /// goes out while the agent's task still waits.
    #[test]
    fn an_answer_is_announced_before_the_task_holding_it_wakes() {
        let registry = ElicitationRegistry::default();
        let (id, mut receiver) = register(&registry, "s1");
        let mut announced = None;
        registry
            .respond(&id, declined(), |resolved| {
                assert_eq!(
                    receiver.try_recv(),
                    Err(oneshot::error::TryRecvError::Empty),
                    "the task is not woken before the answer is announced"
                );
                announced = Some((resolved.session_id, resolved.response));
            })
            .expect("pending");
        assert_eq!(announced, Some(("s1".to_string(), declined())));
        assert_eq!(receiver.try_recv(), Ok(()));
    }

    #[test]
    fn a_withdrawn_session_is_announced_before_its_tasks_are_released() {
        let registry = ElicitationRegistry::default();
        let (first, mut first_rx) = register(&registry, "s1");
        let (second, mut second_rx) = register(&registry, "s1");
        let (_, mut other_rx) = register(&registry, "s2");
        let mut announced = Vec::new();
        registry.withdraw_session("s1", None, |resolved| {
            assert_eq!(
                first_rx.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            );
            assert_eq!(
                second_rx.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            );
            announced.push(resolved.elicitation_id.0.to_string());
        });
        assert_eq!(announced, [first, second]);
        assert_eq!(
            first_rx.try_recv(),
            Err(oneshot::error::TryRecvError::Closed)
        );
        assert_eq!(
            second_rx.try_recv(),
            Err(oneshot::error::TryRecvError::Closed)
        );
        assert_eq!(
            other_rx.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        );
    }
}
