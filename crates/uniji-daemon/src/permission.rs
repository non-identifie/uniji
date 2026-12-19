//! The pending-permission registry — what the daemon holds between an agent
//! asking to run a tool and a client answering.
//!
//! **The daemon never chooses a permission answer.** Nothing here selects an
//! option: [`PermissionRegistry::answer`] takes the id a client sent, checks it
//! against what the agent offered, and refuses anything else rather than
//! translating, substituting or falling back. That refusal is the invariant the
//! whole frame exists to establish.
//!
//! Guarded by a `std::sync` mutex rather than tokio's, for the same reason the
//! command registry is: every operation is a short map update with no await
//! inside it, and [`PermissionLease`]'s `Drop` has to be able to take the lock.
//! A withdrawal that could only run on a graceful path would leave a request
//! pending forever after every other way an adapter can die.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use tokio::sync::oneshot;
use uniji_protocol::entry::{EntryBody, PermissionBody, v2};
use uniji_protocol::{
    entry::EntryId,
    event::Event,
    permission::{PermissionId, PermissionRequestedNotification, PermissionResolvedNotification},
    session::SessionId,
};

use uniji_server::asks::Resolutions;
use uniji_server::permission::{cancelled, selected};

use crate::session_file::Transcript;
use crate::state::SharedState;

/// The agent's connection did not take an answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AgentGone;

pub use uniji_server::asks::AskScope;

/// Hands the agent how its request ended. Called under the registry's lock, so it never waits.
pub(crate) type Deliver<A> = Box<dyn Fn(&A) -> Result<(), AgentGone> + Send>;

/// Why an answer was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum AnswerError {
    /// No such pending request — it never existed, or somebody already
    /// answered it. **One case, not two**: a client that lost the race cannot
    /// act differently on the two, so the registry does not distinguish them.
    /// Holds what it resolved with, when the registry still knows.
    NotPending(Option<v2::RequestPermissionOutcome>),
    /// The agent's connection did not take the answer; the request stays pending.
    AgentGone,
    /// An option id the agent never offered. Refused rather than mapped onto
    /// something near it — substituting would be the daemon choosing an answer.
    UnknownOption {
        /// The option ids the agent did offer.
        offered: Vec<String>,
    },
}

/// What the agent asked, as ACP v2 says it: everything
/// [`PermissionRequestedNotification`] carries but the ids the registry mints.
/// `Default` is the adapter that told us nothing.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RequestedPermission {
    /// What the agent says it wants to do.
    pub title: String,
    /// More detail on the request, when the agent gave any.
    pub description: Option<String>,
    /// What the request is about, when the agent named it.
    pub subject: Option<v2::RequestPermissionSubject>,
    /// The answers the agent will accept.
    pub options: Vec<v2::PermissionOption>,
    /// The agent's own `_meta`, passed through.
    pub meta: Option<v2::Meta>,
}

/// How a request is held: the work it belongs to, and whether a turn opening may adopt it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AskHold {
    scope: AskScope,
    pinned: bool,
}

impl AskHold {
    /// A sub-agent's ask on its root: background work's for good.
    pub const SUBAGENT: Self = Self {
        scope: AskScope::Background,
        pinned: true,
    };
}

impl From<AskScope> for AskHold {
    fn from(scope: AskScope) -> Self {
        Self {
            scope,
            pinned: false,
        }
    }
}

pub(crate) fn ids_where<K: Clone, V>(
    pending: &BTreeMap<K, V>,
    picked: impl Fn(&V) -> bool,
) -> Vec<K> {
    pending
        .iter()
        .filter(|(_, entry)| picked(entry))
        .map(|(id, _)| id.clone())
        .collect()
}

/// One request waiting for a client.
struct Pending {
    /// What was broadcast, kept verbatim so a client attaching later is handed
    /// the same thing rather than a second rendering of it.
    params: PermissionRequestedNotification,
    deliver: Deliver<v2::RequestPermissionOutcome>,
    /// Wakes the ACP handler holding the agent's turn open.
    answer: oneshot::Sender<v2::RequestPermissionOutcome>,
    seq: u64,
    scope: AskScope,
    /// A turn opening never adopts it.
    pinned: bool,
    /// The sub-agent's session that asked and each sub-agent above it, where the request is
    /// also shown.
    children: Vec<SessionId>,
}

impl Pending {
    fn shown_on(&self, session_id: &str) -> bool {
        self.params.session_id == session_id
            || self.children.iter().any(|child| child == session_id)
    }

    /// Each session it is shown on, as each one's resolution.
    fn announce(
        &self,
        outcome: &v2::RequestPermissionOutcome,
        announce: &mut impl FnMut(PermissionResolvedNotification),
    ) {
        for session_id in std::iter::once(&self.params.session_id).chain(&self.children) {
            announce(PermissionResolvedNotification {
                session_id: session_id.clone(),
                permission_id: self.params.permission_id.clone(),
                outcome: outcome.clone(),
            });
        }
    }

    /// Its params as read on `session_id`.
    fn params_on(&self, session_id: &str) -> PermissionRequestedNotification {
        PermissionRequestedNotification {
            session_id: session_id.to_string(),
            ..self.params.clone()
        }
    }
}

#[derive(Default)]
struct Held {
    pending: BTreeMap<PermissionId, Pending>,
    resolutions: Resolutions<v2::RequestPermissionOutcome>,
}

impl Held {
    /// The agent's connection may already be gone, which a withdrawal does not wait on.
    fn withdraw(
        &mut self,
        permission_id: &str,
        announce: &mut impl FnMut(PermissionResolvedNotification),
    ) -> Option<Pending> {
        let entry = self.pending.remove(permission_id)?;
        let _ = (entry.deliver)(&cancelled());
        self.resolutions.keep(permission_id, cancelled());
        entry.announce(&cancelled(), announce);
        Some(entry)
    }
}

/// Every permission request still waiting for a client, and what the latest
/// resolved with.
pub struct PermissionRegistry {
    held: Mutex<Held>,
    /// Numbered from 1, so a zero is never a live permission.
    next_id: AtomicU64,
    boot: u64,
}

impl std::fmt::Debug for PermissionRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PermissionRegistry")
            .field("pending", &self.held().pending.len())
            .finish_non_exhaustive()
    }
}

impl Default for PermissionRegistry {
    fn default() -> Self {
        Self::starting_at(crate::session_file::now_ms())
    }
}

impl PermissionRegistry {
    /// `boot` tells this daemon's ids from an earlier one's.
    #[must_use]
    pub(crate) fn starting_at(boot: u64) -> Self {
        Self {
            held: Mutex::default(),
            next_id: AtomicU64::new(0),
            boot,
        }
    }

    fn resolution(&self, permission_id: &str) -> Option<v2::RequestPermissionOutcome> {
        self.held().resolutions.of(permission_id).cloned()
    }

    fn held(&self) -> std::sync::MutexGuard<'_, Held> {
        // Poison is ignored: every operation is a single insert or remove, so a panic leaves no
        // half-written invariant.
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Records a request and hands back the id it was minted under, the channel
    /// its answer will arrive on, and the params to broadcast.
    ///
    /// The id is the daemon's, not the adapter's: the daemon holds the responder, so
    /// the key that finds it is the daemon's to issue.
    ///
    /// `earlier` is the id of the entry a re-sent request takes back. It keeps that id, since
    /// a patch cannot rename its item (the transcript protocol page, § A patch).
    pub fn register(
        &self,
        earlier: Option<PermissionId>,
        session_id: SessionId,
        requested: RequestedPermission,
        hold: impl Into<AskHold>,
        deliver: impl Fn(&v2::RequestPermissionOutcome) -> Result<(), AgentGone> + Send + 'static,
    ) -> (
        PermissionRequestedNotification,
        oneshot::Receiver<v2::RequestPermissionOutcome>,
    ) {
        let seq = self.next_id.fetch_add(1, Ordering::SeqCst) + 1;
        let permission_id = earlier.unwrap_or_else(|| {
            uniji_server::question_id::of(&session_id, &format!("perm-{}-{seq}", self.boot))
        });
        let params = PermissionRequestedNotification {
            session_id,
            permission_id: permission_id.clone(),
            title: requested.title,
            description: requested.description,
            subject: requested.subject,
            options: requested.options,
            meta: requested.meta,
        };
        let (answer, receiver) = oneshot::channel();
        let AskHold { scope, pinned } = hold.into();
        self.held().pending.insert(
            permission_id,
            Pending {
                params: params.clone(),
                deliver: Box::new(deliver),
                answer,
                seq,
                scope,
                pinned,
                children: Vec::new(),
            },
        );
        (params, receiver)
    }

    /// Shows a request a sub-agent asked on its root on the sub-agent's own session too:
    /// carried by both sessions' pending requests, and resolved on both. `announce` takes the
    /// params as the sub-agent's session reads them, under the lock a resolution is announced
    /// under, so the request goes out before its resolution can.
    pub(crate) fn show_on_child(
        &self,
        permission_id: &str,
        child: SessionId,
        announce: impl FnOnce(PermissionRequestedNotification),
    ) {
        let mut held = self.held();
        let Some(entry) = held.pending.get_mut(permission_id) else {
            return;
        };
        announce(entry.params_on(&child));
        entry.children.push(child);
    }

    /// Resolves `permission_id` with the option a client picked, returning the
    /// session it belonged to.
    ///
    /// **Validated before it is removed**: a refused answer must leave the
    /// request pending, or one client's typo would strand another client's
    /// prompt on a request nobody can answer any more.
    ///
    /// The agent is handed the option, then `announce` runs, then the handler
    /// wakes, all under the lock: the resolution goes out before that handler
    /// can update the entry, and before a late answer finds the request gone.
    ///
    /// # Errors
    ///
    /// [`AnswerError::NotPending`] when no such request waits,
    /// [`AnswerError::UnknownOption`] when the agent never offered `option_id`, and
    /// [`AnswerError::AgentGone`] when it did not take it.
    pub fn answer(
        &self,
        permission_id: &str,
        option_id: &str,
        announce: impl FnMut(PermissionResolvedNotification),
    ) -> Result<SessionId, AnswerError> {
        self.resolve(permission_id, selected(option_id), announce)
    }

    /// Resolves `permission_id` as `cancelled` for a client that dismissed it,
    /// the way [`Self::answer`] resolves a picked option.
    ///
    /// # Errors
    ///
    /// [`AnswerError::NotPending`] when no such request waits, and
    /// [`AnswerError::AgentGone`] when the agent did not take it.
    pub fn dismiss(
        &self,
        permission_id: &str,
        announce: impl FnMut(PermissionResolvedNotification),
    ) -> Result<SessionId, AnswerError> {
        self.resolve(permission_id, cancelled(), announce)
    }

    fn resolve(
        &self,
        permission_id: &str,
        outcome: v2::RequestPermissionOutcome,
        mut announce: impl FnMut(PermissionResolvedNotification),
    ) -> Result<SessionId, AnswerError> {
        let mut held = self.held();
        let not_pending = AnswerError::NotPending(held.resolutions.of(permission_id).cloned());
        let Some(entry) = held.pending.get(permission_id) else {
            return Err(not_pending);
        };
        if let v2::RequestPermissionOutcome::Selected(picked) = &outcome {
            let offered = &entry.params.options;
            if !offered
                .iter()
                .any(|option| option.option_id == picked.option_id)
            {
                return Err(AnswerError::UnknownOption {
                    offered: offered
                        .iter()
                        .map(|option| option.option_id.to_string())
                        .collect(),
                });
            }
        }
        (entry.deliver)(&outcome).map_err(|AgentGone| AnswerError::AgentGone)?;
        // Unreachable: the entry was just read under this same lock.
        let Some(entry) = held.pending.remove(permission_id) else {
            return Err(not_pending);
        };
        held.resolutions.keep(permission_id, outcome.clone());
        entry.announce(&outcome, &mut announce);
        // A receiver that had gone away would have withdrawn this entry through its lease first.
        let _ = entry.answer.send(outcome);
        Ok(entry.params.session_id)
    }

    /// Drops a request nobody answered, returning the session it belonged to
    /// when it was still pending. `None` once it has been answered, which is
    /// what keeps a lease's `Drop` from announcing a second resolution.
    ///
    /// `announce` runs under the lock, as in [`Self::answer`].
    pub(crate) fn withdraw(
        &self,
        permission_id: &str,
        mut announce: impl FnMut(PermissionResolvedNotification),
    ) -> Option<SessionId> {
        self.held()
            .withdraw(permission_id, &mut announce)
            .map(|entry| entry.params.session_id)
    }

    /// Drops every request still pending on `session_id`.
    ///
    /// What a cancelled turn leaves behind: the agent asked, nobody answered,
    /// and the turn it was blocking is being stopped. The agent is told
    /// `Cancelled`, and dropping the entry drops the sender with it, so
    /// `acp::await_permission`'s waiter fails.
    ///
    /// `announce` runs for each withdrawal under the lock, before the senders
    /// drop, as in [`Self::answer`]. A lease's `Drop` withdraws through
    /// [`PermissionRegistry::withdraw`], which returns `None` for an id
    /// withdrawn here, so none is announced twice.
    pub(crate) fn withdraw_session(
        &self,
        session_id: &str,
        only: Option<AskScope>,
        mut announce: impl FnMut(PermissionResolvedNotification),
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

    /// This session's still-pending requests, oldest first.
    ///
    /// What `open_session` carries, so a client that missed the broadcast — a
    /// phone that reconnected, a terminal reopened tomorrow — finds the request
    /// by opening the session rather than missing it forever.
    pub fn pending_for(&self, session_id: &str) -> Vec<PermissionRequestedNotification> {
        let held = self.held();
        let mut ours: Vec<&Pending> = held
            .pending
            .values()
            .filter(|entry| entry.shown_on(session_id))
            .collect();
        ours.sort_by_key(|entry| entry.seq);
        ours.into_iter()
            .map(|entry| entry.params_on(session_id))
            .collect()
    }

    /// Whether this session is waiting on a person.
    ///
    /// Separate from [`Self::pending_for`] rather than `!…is_empty()` on it,
    /// because the session list asks this once per session on every read and the
    /// answer is a bool: cloning every request's params to find out there is
    /// one is work proportional to what is pending, for a fact that is not.
    pub(crate) fn adopt_into_turn(&self, session_id: &str) {
        for entry in self.held().pending.values_mut() {
            if entry.params.session_id == session_id && !entry.pinned {
                entry.scope = AskScope::Turn;
            }
        }
    }

    pub(crate) fn scope_of(&self, id: &str) -> Option<AskScope> {
        self.held().pending.get(id).map(|entry| entry.scope)
    }

    pub(crate) fn has_pending_for(&self, session_id: &str, only: Option<AskScope>) -> bool {
        self.held().pending.values().any(|entry| {
            entry.shown_on(session_id) && only.is_none_or(|scope| entry.scope == scope)
        })
    }
}

/// A pending permission's tenure in the registry.
///
/// Held by the ACP handler for exactly as long as the agent's responder is
/// open, and withdrawn on `Drop`. That is what makes "a request the agent
/// withdrew, or whose adapter died under it, leaves through the same
/// notification" hold on *every* way that handler can end — a cancelled turn, a
/// dropped connection, a task unwinding — rather than only the paths something
/// remembered to clean up.
pub struct PermissionLease {
    state: Arc<SharedState>,
    permission_id: PermissionId,
    recorded: Option<RecordedPermission>,
}

impl std::fmt::Debug for PermissionLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PermissionLease")
            .field("permission_id", &self.permission_id)
            .finish_non_exhaustive()
    }
}

/// Where a request's pending `_sh.uniji/permission` entry sits, so whoever ends the
/// request can write its outcome there.
pub struct RecordedPermission {
    /// The session the request belongs to.
    pub session_id: SessionId,
    /// The transcript the entry sits in.
    pub transcript: Arc<Transcript>,
    /// The entry the request was written as.
    pub entry_id: EntryId,
    /// The entry's body as written while the request was pending.
    pub pending: PermissionBody,
}

impl std::fmt::Debug for RecordedPermission {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RecordedPermission")
            .field("session_id", &self.session_id)
            .field("entry_id", &self.entry_id)
            .finish_non_exhaustive()
    }
}

impl PermissionLease {
    /// Holds `permission_id` in `state`'s registry until the lease is dropped,
    /// recording its outcome at `recorded` when there is a transcript entry.
    #[must_use]
    pub fn new(
        state: Arc<SharedState>,
        permission_id: PermissionId,
        recorded: Option<RecordedPermission>,
    ) -> Self {
        Self {
            state,
            permission_id,
            recorded,
        }
    }

    /// Hands the entry to a caller that records the outcome itself, so `Drop`
    /// does not record a second one.
    pub(crate) fn settle(&mut self) -> Option<RecordedPermission> {
        self.recorded.take()
    }
}

impl Drop for PermissionLease {
    fn drop(&mut self) {
        // `None` means a client already answered and `_sh.uniji/permission/respond` announced it;
        // a second announcement would show the prompt cancelled after it was allowed.
        let withdrawn = self
            .state
            .permissions
            .withdraw(&self.permission_id, |resolved| {
                self.state.publish(Event::PermissionResolved(resolved));
            });
        let recorded = self.recorded.take();
        if withdrawn.is_none() && recorded.is_none() {
            return;
        }
        let outcome = self
            .state
            .permissions
            .resolution(&self.permission_id)
            .unwrap_or_else(cancelled);
        // `Drop` cannot await; outside a runtime there is no transcript writer to reach.
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let state = self.state.clone();
        runtime.spawn(async move {
            if let Some(recorded) = recorded {
                let ended = PermissionBody {
                    outcome: Some(outcome),
                    decided_at: Some(crate::session_file::now_ms()),
                    ..recorded.pending
                };
                crate::session_file::update_entry(
                    &state,
                    &recorded.session_id,
                    &recorded.transcript,
                    recorded.entry_id,
                    EntryBody::Permission(ended),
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
    use super::*;

    fn requested() -> RequestedPermission {
        RequestedPermission {
            options: vec![
                v2::PermissionOption::new("allow", "Allow", v2::PermissionOptionKind::AllowOnce),
                v2::PermissionOption::new("reject", "Reject", v2::PermissionOptionKind::RejectOnce),
            ],
            ..RequestedPermission::default()
        }
    }

    fn register(
        registry: &PermissionRegistry,
        session: &str,
    ) -> (String, oneshot::Receiver<v2::RequestPermissionOutcome>) {
        let (params, receiver) = registry.register(
            None,
            session.to_string(),
            requested(),
            AskScope::Turn,
            |_| Ok(()),
        );
        (params.permission_id, receiver)
    }

    #[test]
    fn a_turn_opening_adopts_a_background_ask_but_not_a_sub_agents() {
        let registry = PermissionRegistry::default();
        let held = |hold: AskHold| {
            let (params, _) = registry.register(None, "s1".into(), requested(), hold, |_| Ok(()));
            params.permission_id
        };
        let background = held(AskScope::Background.into());
        let subagent = held(AskHold::SUBAGENT);

        registry.adopt_into_turn("s1");

        assert_eq!(registry.scope_of(&background), Some(AskScope::Turn));
        assert_eq!(registry.scope_of(&subagent), Some(AskScope::Background));
    }

    #[tokio::test]
    async fn an_answer_reaches_the_handler_holding_the_turn() {
        let registry = PermissionRegistry::default();
        let (id, receiver) = register(&registry, "s1");

        assert_eq!(registry.answer(&id, "allow", |_| {}), Ok("s1".to_string()));
        assert_eq!(
            receiver.await.expect("the handler is woken"),
            selected("allow")
        );
    }

    /// The permissions protocol page, § The life of a request: the agent
    /// accepts, then the resolution goes out.
    #[test]
    fn the_agent_is_handed_the_answer_before_it_is_announced() {
        let registry = PermissionRegistry::default();
        let steps = Arc::new(Mutex::new(Vec::new()));
        let delivered = Arc::clone(&steps);
        let (params, _receiver) = registry.register(
            None,
            "s1".to_string(),
            requested(),
            AskScope::Turn,
            move |outcome| {
                delivered
                    .lock()
                    .expect("steps")
                    .push(("agent", outcome.clone()));
                Ok(())
            },
        );
        registry
            .answer(&params.permission_id, "allow", |resolved| {
                steps
                    .lock()
                    .expect("steps")
                    .push(("resolved", resolved.outcome));
            })
            .expect("pending");
        assert_eq!(
            *steps.lock().expect("steps"),
            [
                ("agent", selected("allow")),
                ("resolved", selected("allow"))
            ]
        );
    }

    #[test]
    fn an_answer_the_agent_does_not_take_leaves_the_request_pending() {
        let registry = PermissionRegistry::default();
        let (params, mut receiver) =
            registry.register(None, "s1".to_string(), requested(), AskScope::Turn, |_| {
                Err(AgentGone)
            });
        assert_eq!(
            registry.answer(&params.permission_id, "allow", |_| panic!("not resolved")),
            Err(AnswerError::AgentGone)
        );
        assert!(registry.has_pending_for("s1", None));
        assert_eq!(
            receiver.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        );
    }

    #[test]
    fn a_late_answer_is_told_how_the_request_resolved() {
        let registry = PermissionRegistry::default();
        let (answered, _a) = register(&registry, "s1");
        let (withdrawn, _b) = register(&registry, "s1");
        registry
            .answer(&answered, "allow", |_| {})
            .expect("pending");
        registry.withdraw(&withdrawn, |_| {});
        for (id, outcome) in [(answered, selected("allow")), (withdrawn, cancelled())] {
            assert_eq!(
                registry.answer(&id, "reject", |_| {}),
                Err(AnswerError::NotPending(Some(outcome)))
            );
        }
    }

    /// First answer wins; the second is refused rather than silently dropped,
    /// and cannot re-resolve a request whose turn has already moved on.
    #[tokio::test]
    async fn a_second_answer_for_the_same_request_is_refused() {
        let registry = PermissionRegistry::default();
        let (id, _receiver) = register(&registry, "s1");

        assert!(registry.answer(&id, "allow", |_| {}).is_ok());
        assert!(matches!(
            registry.answer(&id, "reject", |_| {}),
            Err(AnswerError::NotPending(_))
        ));
    }

    #[test]
    fn a_request_nobody_raised_is_not_pending() {
        let registry = PermissionRegistry::default();
        assert_eq!(
            registry.answer("perm-999", "allow", |_| {}),
            Err(AnswerError::NotPending(None))
        );
    }

    /// The daemon does not translate, substitute, or fall back to something
    /// allow-shaped — that would be the daemon choosing an answer.
    #[tokio::test]
    async fn an_option_the_agent_never_offered_is_refused_and_leaves_it_pending() {
        let registry = PermissionRegistry::default();
        let (id, receiver) = register(&registry, "s1");

        assert_eq!(
            registry.answer(&id, "allow_always", |_| {}),
            Err(AnswerError::UnknownOption {
                offered: vec!["allow".to_string(), "reject".to_string()],
            })
        );
        assert!(
            !registry.pending_for("s1").is_empty(),
            "a refused answer must not strand the request"
        );
        // ...and the real answer still lands.
        assert!(registry.answer(&id, "reject", |_| {}).is_ok());
        assert_eq!(receiver.await.expect("still open"), selected("reject"));
    }

    /// A client is streamed every session's requests, so what `open_session`
    /// hands back has to be this session's alone.
    #[test]
    fn only_the_named_sessions_requests_are_pending_for_it() {
        let registry = PermissionRegistry::default();
        let (ours, _a) = register(&registry, "s1");
        let (_theirs, _b) = register(&registry, "s2");

        let pending = registry.pending_for("s1");
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].permission_id, ours);
        assert_eq!(pending[0].options.len(), 2, "rendered from the same shape");
    }

    /// Every request gets its own key, across sessions and adapters alike —
    /// two requests sharing an id would have one answer resolve the other.
    #[test]
    fn ids_are_unique_across_the_daemon() {
        let registry = PermissionRegistry::default();
        let (first, _a) = register(&registry, "s1");
        let (second, _b) = register(&registry, "s2");
        assert_ne!(first, second);
    }

    /// The permissions protocol page, § A question's id: two daemons behind one relay mint
    /// the same sequence, so only the session tells their questions apart.
    #[test]
    fn an_id_carries_its_session() {
        let registry = PermissionRegistry::starting_at(7);
        let (id, _a) = register(&registry, "claude:1:s1");
        assert_eq!(id, "claude:1:s1/perm-7-1");
    }

    /// D29: a restart must not mint an id a transcript already holds.
    #[test]
    fn ids_do_not_repeat_across_a_restart() {
        let before = PermissionRegistry::starting_at(1_000);
        let after = PermissionRegistry::starting_at(2_000);
        let (first, _a) = register(&before, "s1");
        let (second, _b) = register(&after, "s1");
        assert_ne!(first, second);
    }

    /// D30: oldest first, past the point where string order and age disagree.
    #[test]
    fn pending_lists_oldest_first_past_nine() {
        let registry = PermissionRegistry::default();
        let minted: Vec<String> = (0..11).map(|_| register(&registry, "s1").0).collect();
        let listed: Vec<String> = registry
            .pending_for("s1")
            .into_iter()
            .map(|params| params.permission_id)
            .collect();
        assert_eq!(listed, minted);
    }

    #[test]
    fn withdrawing_reports_the_session_once_and_only_while_pending() {
        let registry = PermissionRegistry::default();
        let (id, _receiver) = register(&registry, "s1");

        assert_eq!(registry.withdraw(&id, |_| {}), Some("s1".to_string()));
        assert_eq!(
            registry.withdraw(&id, |_| panic!("already withdrawn")),
            None,
            "a second withdrawal must not announce a second resolution"
        );
    }

    /// The permissions protocol page, § The permission entry: the resolution
    /// goes out while the agent's task still waits.
    #[test]
    fn an_answer_is_announced_before_the_task_holding_it_wakes() {
        let registry = PermissionRegistry::default();
        let (id, mut receiver) = register(&registry, "s1");
        let mut announced = None;
        registry
            .answer(&id, "allow", |resolved| {
                assert_eq!(
                    receiver.try_recv(),
                    Err(tokio::sync::oneshot::error::TryRecvError::Empty),
                    "the task is not handed the option before it is announced"
                );
                announced = Some(resolved.session_id);
            })
            .expect("pending");
        assert_eq!(announced.as_deref(), Some("s1"));
        assert_eq!(receiver.try_recv(), Ok(selected("allow")));
    }

    #[test]
    fn a_withdrawn_session_is_announced_before_its_tasks_are_released() {
        use tokio::sync::oneshot::error::TryRecvError;
        let registry = PermissionRegistry::default();
        let (first, mut first_rx) = register(&registry, "s1");
        let (_, mut other_rx) = register(&registry, "s2");
        let mut announced = Vec::new();
        registry.withdraw_session("s1", None, |resolved| {
            assert_eq!(first_rx.try_recv(), Err(TryRecvError::Empty));
            announced.push(resolved.permission_id);
        });
        assert_eq!(announced, [first]);
        assert_eq!(first_rx.try_recv(), Err(TryRecvError::Closed));
        assert_eq!(other_rx.try_recv(), Err(TryRecvError::Empty));
    }
}
