//! What the daemon holds between an agent asking a person something and a client answering:
//! a permission or an elicitation, each kind in a [`Registry`] of its own.
//!
//! **The daemon never chooses an answer.** [`Registry::answer`] checks what a client sent
//! against what the agent asked, and refuses anything else rather than translating,
//! substituting or falling back.
//!
//! Guarded by a `std::sync` mutex rather than tokio's: every operation is a short map update
//! with no await inside it, and [`Lease`]'s `Drop` has to be able to take the lock.

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use tokio::sync::oneshot;
use uniji_protocol::entry::{EntryBody, EntryId};
use uniji_protocol::event::Event;
use uniji_protocol::session::SessionId;

use uniji_protocol::elicitation::ElicitationRequestedNotification;
use uniji_protocol::permission::PermissionRequestedNotification;
pub use uniji_server::asks::AskScope;

use crate::elicitation_lease::Elicitation;
use crate::permission::Permission;
use crate::session_file::Transcript;
use crate::state::SharedState;

static ARRIVED: AtomicU64 = AtomicU64::new(0);

/// When an ask reached the daemon: one order over both registries, which number their ids apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Arrival(pub(crate) u64);

impl Arrival {
    /// Taken as the agent's request is read: a later one may be registered first.
    pub(crate) fn next() -> Self {
        Self(ARRIVED.fetch_add(1, Ordering::SeqCst))
    }
}

/// The agent's connection did not take an answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AgentGone;

/// Hands the agent how its ask ended. Called under the registry's lock, so it never waits.
type Deliver<A> = Box<dyn Fn(&A) -> Result<(), AgentGone> + Send>;

/// What a kind of ask brings to its [`Registry`]: the wire types, which answer fits, and its
/// transcript entry.
pub trait Kind: Sized + 'static {
    /// What the agent asked, before the registry gives it an id.
    type Asked;
    /// What is broadcast when it is raised, and what `session/open` lists.
    type Params: Clone + Send;
    /// What is kept of `Asked` for the push alone, on no other part of the wire.
    type Unsent: Clone + Send;
    /// What it ends with.
    type Answer: Clone + Send + 'static;
    /// What is broadcast when it ends.
    type Resolved;
    /// Why an answer that does not fit was refused.
    type Refusal;
    /// Its transcript entry's body.
    type Body: Send + 'static;
    /// Begins the part of an id this daemon mints.
    const PREFIX: &'static str;

    /// This kind's registry in `asks`.
    fn of(asks: &Asks) -> &Registry<Self>;
    /// The params broadcast for `asked`, raised on `session_id` under `id`.
    fn params(id: String, session_id: SessionId, asked: Self::Asked) -> Self::Params;
    /// What of `asked` is kept beside its params.
    fn unsent(asked: &Self::Asked) -> Self::Unsent;
    /// Its id, as the registry keys it.
    fn id(params: &Self::Params) -> String;
    /// The session that raised it.
    fn session(params: &Self::Params) -> &SessionId;
    /// `params` as read on another session it is shown on.
    fn on(params: &Self::Params, session_id: &str) -> Self::Params;
    /// The resolution announced on `session_id`.
    fn resolved(params: &Self::Params, session_id: &str, answer: &Self::Answer) -> Self::Resolved;
    /// # Errors
    ///
    /// When `answer` is not one the agent asked for.
    fn check(params: &Self::Params, answer: &Self::Answer) -> Result<(), Self::Refusal>;
    /// What a withdrawn ask ends with.
    fn cancelled() -> Self::Answer;
    /// The event that raises it.
    fn requested_event(params: Self::Params) -> Event;
    /// The event that resolves it.
    fn resolved_event(resolved: Self::Resolved) -> Event;
    /// Its entry, written pending, as `answer` ended it.
    fn decided(pending: Self::Body, answer: Self::Answer) -> EntryBody;
    /// What is kept, announced and recorded of `answer` once the agent has it.
    fn kept(_params: &Self::Params, answer: Self::Answer) -> Self::Answer {
        answer
    }
}

/// Why an answer was refused.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum AnswerError<A, F> {
    /// Never raised, already answered, or withdrawn: **one case, not three**, since a client
    /// that lost the race cannot act differently on them. Holds what it ended with, when the
    /// registry still knows.
    NotPending(Option<Box<A>>),
    /// The agent's connection did not take the answer; the ask stays pending.
    AgentGone,
    /// An answer the agent did not ask for, refused rather than mapped onto something near it:
    /// substituting would be the daemon choosing an answer.
    Refused(F),
}

/// What an ask stays open for, beside the scope it holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Tenure {
    /// Its scope's work. A turn opening adopts a background one.
    Scope,
    /// The sub-agent that asked, whatever the root's turns do.
    Subagent,
    /// An answer or the person's next message, whatever turns do.
    Message,
}

/// How an ask is held: the work it belongs to, and whether a turn opening may adopt it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AskHold {
    scope: AskScope,
    tenure: Tenure,
    arrival: Arrival,
}

impl AskHold {
    /// A sub-agent's ask on its root: background work's for good.
    pub(crate) fn subagent() -> Self {
        Self::background(Tenure::Subagent)
    }

    /// A question no turn waits for, which a message a person types answers as well.
    pub(crate) fn until_message() -> Self {
        Self::background(Tenure::Message)
    }

    fn background(tenure: Tenure) -> Self {
        Self {
            scope: AskScope::Background,
            tenure,
            arrival: Arrival::next(),
        }
    }

    pub(crate) fn arrived(self, arrival: Arrival) -> Self {
        Self { arrival, ..self }
    }
}

impl From<AskScope> for AskHold {
    fn from(scope: AskScope) -> Self {
        Self {
            scope,
            tenure: Tenure::Scope,
            arrival: Arrival::next(),
        }
    }
}

struct Pending<K: Kind> {
    /// Kept verbatim, so a client attaching later is handed what was broadcast.
    params: K::Params,
    unsent: K::Unsent,
    deliver: Deliver<K::Answer>,
    /// Wakes the ACP handler holding the agent's request open.
    wake: oneshot::Sender<K::Answer>,
    arrival: Arrival,
    tenure: Tenure,
    /// Each sub-agent's session it is also shown on, from the one that asked up.
    children: Vec<SessionId>,
}

impl<K: Kind> Pending<K> {
    fn shown_on(&self, session_id: &str) -> bool {
        K::session(&self.params) == session_id
            || self.children.iter().any(|child| child == session_id)
    }

    fn announce(&self, answer: &K::Answer, announce: &mut impl FnMut(K::Resolved)) {
        for session_id in std::iter::once(K::session(&self.params)).chain(&self.children) {
            announce(K::resolved(&self.params, session_id, answer));
        }
    }

    /// The agent's connection may already be gone, which a withdrawal does not wait on.
    fn cancel(&self, announce: &mut impl FnMut(K::Resolved)) -> K::Answer {
        let cancelled = K::cancelled();
        let _ = (self.deliver)(&cancelled);
        self.announce(&cancelled, announce);
        cancelled
    }
}

/// Every ask of one kind still waiting for a client, and what the latest ended with.
pub struct Registry<K: Kind> {
    asks: uniji_server::asks::Asks<Pending<K>, K::Answer>,
    /// Numbered from 1, so a zero is never a live ask.
    next_id: AtomicU64,
    boot: u64,
}

impl<K: Kind> std::fmt::Debug for Registry<K> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Registry")
            .field("asks", &self.asks)
            .finish_non_exhaustive()
    }
}

impl<K: Kind> Default for Registry<K> {
    fn default() -> Self {
        Self::starting_at(crate::session_file::now_ms())
    }
}

impl<K: Kind> Registry<K> {
    /// `boot` tells this daemon's ids from an earlier one's, whose entries a restored
    /// transcript still holds.
    #[must_use]
    pub(crate) fn starting_at(boot: u64) -> Self {
        Self {
            asks: uniji_server::asks::Asks::default(),
            next_id: AtomicU64::new(0),
            boot,
        }
    }

    /// Records an ask, and hands back the params to broadcast and the channel its answer will
    /// arrive on. The id is the daemon's, since the daemon holds the responder.
    ///
    /// `earlier` is the id of the entry a re-sent request takes back. It keeps that id, since
    /// a patch cannot rename its item (the transcript protocol page, § A patch).
    pub fn register(
        &self,
        earlier: Option<String>,
        session_id: SessionId,
        asked: K::Asked,
        hold: impl Into<AskHold>,
        deliver: impl Fn(&K::Answer) -> Result<(), AgentGone> + Send + 'static,
    ) -> (K::Params, oneshot::Receiver<K::Answer>) {
        let seq = self.next_id.fetch_add(1, Ordering::SeqCst) + 1;
        let id = earlier.unwrap_or_else(|| {
            uniji_server::question_id::of(
                &session_id,
                &format!("{}-{}-{seq}", K::PREFIX, self.boot),
            )
        });
        let unsent = K::unsent(&asked);
        let params = K::params(id.clone(), session_id, asked);
        let (wake, woken) = oneshot::channel();
        let AskHold {
            scope,
            tenure,
            arrival,
        } = hold.into();
        let pending = Pending {
            params: params.clone(),
            unsent,
            deliver: Box::new(deliver),
            wake,
            arrival,
            tenure,
            children: Vec::new(),
        };
        self.asks.hold(&id, pending, scope);
        (params, woken)
    }

    /// Shows an ask a sub-agent raised on its root on the sub-agent's own session too.
    /// `announce` takes the params as that session reads them, under the lock a resolution is
    /// announced under, so the ask goes out before its resolution can.
    pub(crate) fn show_on_child(
        &self,
        id: &str,
        child: SessionId,
        announce: impl FnOnce(K::Params),
    ) {
        self.asks.change(id, |pending| {
            announce(K::on(&pending.params, &child));
            pending.children.push(child);
        });
    }

    /// Ends `id` with what a client answered, returning the session that raised it.
    ///
    /// **Checked before it is removed**: a refused answer leaves the ask pending, or one
    /// client's typo would strand another client's prompt on an ask nobody can answer.
    ///
    /// The agent is handed the answer and `announce` runs, both under the lock, then the
    /// handler wakes: the resolution goes out before that handler can update the entry, and
    /// before a late answer finds the ask gone.
    ///
    /// # Errors
    ///
    /// [`AnswerError::NotPending`] when no such ask waits, [`AnswerError::Refused`] when the
    /// answer does not fit, and [`AnswerError::AgentGone`] when the agent did not take it.
    pub fn answer(
        &self,
        id: &str,
        answer: K::Answer,
        mut announce: impl FnMut(K::Resolved),
    ) -> Result<SessionId, AnswerError<K::Answer, K::Refusal>> {
        let mut delivered = None;
        let settled = self.asks.settle(id, |pending| {
            K::check(&pending.params, &answer).map_err(AnswerError::Refused)?;
            (pending.deliver)(&answer).map_err(|AgentGone| AnswerError::AgentGone)?;
            let kept = K::kept(&pending.params, answer.clone());
            pending.announce(&kept, &mut announce);
            delivered = Some(answer);
            Ok(kept)
        })?;
        let (Some((pending, _)), Some(answer)) = (settled, delivered) else {
            return Err(AnswerError::NotPending(
                self.asks.resolution(id).map(Box::new),
            ));
        };
        // A receiver that had gone away would have withdrawn this ask through its lease first.
        let _ = pending.wake.send(answer);
        Ok(K::session(&pending.params).clone())
    }

    /// Drops an ask nobody answered, returning the session that raised it while it was still
    /// pending. `None` once it ended, which keeps a lease's `Drop` from announcing a second
    /// resolution. `announce` runs under the lock, as in [`Self::answer`].
    pub(crate) fn withdraw(
        &self,
        id: &str,
        mut announce: impl FnMut(K::Resolved),
    ) -> Option<SessionId> {
        let Ok(settled) = self
            .asks
            .settle::<Infallible>(id, |pending| Ok(pending.cancel(&mut announce)));
        settled.map(|(pending, _)| K::session(&pending.params).clone())
    }

    /// Drops every ask `session_id` raised, of scope `only` when given, telling the agent it
    /// was cancelled. Every one is announced, under the lock, before any handler is released.
    pub(crate) fn withdraw_session(
        &self,
        session_id: &str,
        only: Option<AskScope>,
        mut announce: impl FnMut(K::Resolved),
    ) {
        let _released_once_all_are_announced = self.asks.settle_each(
            |pending, scope| {
                K::session(&pending.params) == session_id && only.is_none_or(|only| only == scope)
            },
            |pending| pending.cancel(&mut announce),
        );
    }

    /// [`Self::withdraw_session`] for what a person's message answers.
    /// Answers whether there was any.
    fn withdraw_until_message(
        &self,
        session_id: &str,
        mut announce: impl FnMut(K::Resolved),
    ) -> bool {
        let released_once_all_are_announced = self.asks.settle_each(
            |pending, _| {
                K::session(&pending.params) == session_id && pending.tenure == Tenure::Message
            },
            |pending| pending.cancel(&mut announce),
        );
        !released_once_all_are_announced.is_empty()
    }

    /// The asks shown on this session, oldest first: what `session/open` carries, so a client
    /// that missed the broadcast finds them.
    pub fn pending_for(&self, session_id: &str) -> Vec<K::Params> {
        let mut pending = self.arrived_for(session_id);
        pending.sort_by_key(|(arrival, ..)| *arrival);
        pending.into_iter().map(|(_, params, _)| params).collect()
    }

    fn oldest_for(&self, session_id: &str) -> Option<(Arrival, K::Params, K::Unsent)> {
        self.arrived_for(session_id)
            .into_iter()
            .min_by_key(|(arrival, ..)| *arrival)
    }

    fn arrived_for(&self, session_id: &str) -> Vec<(Arrival, K::Params, K::Unsent)> {
        self.asks.waiting(|pending| {
            pending.shown_on(session_id).then(|| {
                let params = K::on(&pending.params, session_id);
                (pending.arrival, params, pending.unsent.clone())
            })
        })
    }

    pub(crate) fn adopt_into_turn(&self, session_id: &str) {
        self.asks.rescope(AskScope::Turn, |pending| {
            K::session(&pending.params) == session_id && pending.tenure == Tenure::Scope
        });
    }

    pub(crate) fn scope_of(&self, id: &str) -> Option<AskScope> {
        self.asks.scope_of(id)
    }

    /// Separate from [`Self::pending_for`]: the session list asks it of every session on each
    /// read, and cloning every ask's params to learn there is one costs what is pending.
    pub(crate) fn has_pending_for(&self, session_id: &str, only: Option<AskScope>) -> bool {
        let shown = |pending: &Pending<K>| pending.shown_on(session_id);
        match only {
            Some(scope) => self.asks.holds(scope, shown),
            None => self.asks.find(shown).is_some(),
        }
    }

    pub(crate) fn resolution(&self, id: &str) -> Option<K::Answer> {
        self.asks.resolution(id)
    }
}

/// Every ask still waiting for a client, of either kind.
#[derive(Debug, Default)]
pub struct Asks {
    /// Agents asking to run a tool — see [`crate::permission`].
    pub permissions: Registry<Permission>,
    /// Agents asking a person to fill a form or open a page — see
    /// [`crate::elicitation_lease`].
    pub elicitations: Registry<Elicitation>,
}

/// An ask of either kind, as the session it is shown on reads it.
#[derive(Debug, Clone)]
pub(crate) enum PendingAsk {
    Permission {
        params: Box<PermissionRequestedNotification>,
        /// As [`crate::permission::RequestedPermission::command`].
        command: Option<String>,
    },
    Question(Box<ElicitationRequestedNotification>),
}

impl Asks {
    /// The ask that has waited longest on this session.
    pub(crate) fn oldest_for(&self, session_id: &str) -> Option<(Arrival, PendingAsk)> {
        let permission =
            self.permissions
                .oldest_for(session_id)
                .map(|(arrival, params, command)| {
                    let params = Box::new(params);
                    (arrival, PendingAsk::Permission { params, command })
                });
        let question = self
            .elicitations
            .oldest_for(session_id)
            .map(|(arrival, params, ())| (arrival, PendingAsk::Question(Box::new(params))));
        permission
            .into_iter()
            .chain(question)
            .min_by_key(|(arrival, _)| *arrival)
    }

    pub(crate) fn adopt_into_turn(&self, session_id: &str) {
        self.permissions.adopt_into_turn(session_id);
        self.elicitations.adopt_into_turn(session_id);
    }

    pub(crate) fn has_pending_for(&self, session_id: &str, only: Option<AskScope>) -> bool {
        self.permissions.has_pending_for(session_id, only)
            || self.elicitations.has_pending_for(session_id, only)
    }

    /// [`Registry::withdraw_session`] on both kinds, each resolution `publish`ed.
    pub(crate) fn withdraw_session(
        &self,
        session_id: &str,
        only: Option<AskScope>,
        publish: impl Fn(Event),
    ) {
        self.permissions
            .withdraw_session(session_id, only, |resolved| {
                publish(Permission::resolved_event(resolved));
            });
        self.elicitations
            .withdraw_session(session_id, only, |resolved| {
                publish(Elicitation::resolved_event(resolved));
            });
    }

    /// Closes the questions no turn waits for, as a person types a message to `session_id`.
    /// Answers whether there was any.
    pub(crate) fn close_for_message(&self, session_id: &str, publish: impl Fn(Event)) -> bool {
        self.elicitations
            .withdraw_until_message(session_id, |resolved| {
                publish(Elicitation::resolved_event(resolved));
            })
    }
}

/// Where an ask's pending entry sits, so whoever ends the ask can write how it ended.
pub struct Recorded<B> {
    /// The session the ask belongs to.
    pub session_id: SessionId,
    /// The transcript the entry sits in.
    pub transcript: Arc<Transcript>,
    /// The entry the ask was written as.
    pub entry_id: EntryId,
    /// The entry's body as written while the ask was pending.
    pub pending: B,
}

impl<B> std::fmt::Debug for Recorded<B> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Recorded")
            .field("session_id", &self.session_id)
            .field("entry_id", &self.entry_id)
            .finish_non_exhaustive()
    }
}

/// An ask's tenure in its registry, held by the ACP handler for exactly as long as the agent's
/// request is open.
///
/// On `Drop` it withdraws the ask, announcing it cancelled unless a client answered first, and
/// records how it ended on its entry. That holds on *every* way the handler can end — an
/// answer, a cancelled turn, a dropped connection, a task unwinding — so an agent withdrawing,
/// or its adapter dying under it, ends the ask the way an answer would.
pub struct Lease<K: Kind> {
    state: Arc<SharedState>,
    id: String,
    recorded: Option<Recorded<K::Body>>,
}

impl<K: Kind> std::fmt::Debug for Lease<K> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Lease")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

impl<K: Kind> Lease<K> {
    /// Holds `id` in `state`'s registry of its kind until the lease is dropped, recording how
    /// it ended at `recorded` when there is a transcript entry.
    #[must_use]
    pub fn new(state: Arc<SharedState>, id: String, recorded: Option<Recorded<K::Body>>) -> Self {
        Self {
            state,
            id,
            recorded,
        }
    }
}

impl<K: Kind> Drop for Lease<K> {
    fn drop(&mut self) {
        let registry = K::of(&self.state.asks);
        // `None` means a client's answer ended it and was announced; a second announcement
        // would show the prompt cancelled after it was allowed.
        let withdrawn = registry.withdraw(&self.id, |resolved| {
            self.state.publish(K::resolved_event(resolved));
        });
        let recorded = self.recorded.take();
        if withdrawn.is_none() && recorded.is_none() {
            return;
        }
        let answer = registry.resolution(&self.id).unwrap_or_else(K::cancelled);
        // `Drop` cannot await; outside a runtime there is no transcript writer to reach.
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let state = self.state.clone();
        runtime.spawn(async move {
            if let Some(recorded) = recorded {
                crate::session_file::update_entry(
                    &state,
                    &recorded.session_id,
                    &recorded.transcript,
                    recorded.entry_id,
                    K::decided(recorded.pending, answer),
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
    use std::sync::Mutex;

    use tokio::sync::oneshot::error::TryRecvError;
    use uniji_protocol::entry::v2;
    use uniji_server::permission::{cancelled, selected};

    use super::*;
    use crate::permission::RequestedPermission;

    type Permissions = Registry<Permission>;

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
        registry: &Permissions,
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
        let registry = Permissions::default();
        let held = |hold: AskHold| {
            let (params, _) = registry.register(None, "s1".into(), requested(), hold, |_| Ok(()));
            params.permission_id
        };
        let background = held(AskScope::Background.into());
        let subagent = held(AskHold::subagent());

        registry.adopt_into_turn("s1");

        assert_eq!(registry.scope_of(&background), Some(AskScope::Turn));
        assert_eq!(registry.scope_of(&subagent), Some(AskScope::Background));
    }

    #[test]
    fn an_ask_shown_on_a_child_is_pending_and_resolved_on_both() {
        let registry = Permissions::default();
        let (id, _receiver) = register(&registry, "root");
        let mut shown = None;
        registry.show_on_child(&id, "child".into(), |params| {
            shown = Some(params.session_id);
        });
        assert_eq!(shown.as_deref(), Some("child"));
        assert_eq!(registry.pending_for("child")[0].session_id, "child");
        assert!(registry.has_pending_for("child", None));

        let mut resolved = Vec::new();
        registry
            .answer(&id, selected("allow"), |done| {
                resolved.push(done.session_id);
            })
            .expect("pending");
        assert_eq!(resolved, ["root", "child"]);
        assert!(!registry.has_pending_for("child", None));
    }

    #[tokio::test]
    async fn an_answer_reaches_the_handler_holding_the_turn() {
        let registry = Permissions::default();
        let (id, receiver) = register(&registry, "s1");

        assert_eq!(
            registry.answer(&id, selected("allow"), |_| {}),
            Ok("s1".to_string())
        );
        assert_eq!(
            receiver.await.expect("the handler is woken"),
            selected("allow")
        );
    }

    /// The permissions protocol page, § The life of a request: the agent
    /// accepts, then the resolution goes out.
    #[test]
    fn the_agent_is_handed_the_answer_before_it_is_announced() {
        let registry = Permissions::default();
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
            .answer(&params.permission_id, selected("allow"), |resolved| {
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
    fn an_answer_the_agent_does_not_take_leaves_the_ask_pending() {
        let registry = Permissions::default();
        let (params, mut receiver) =
            registry.register(None, "s1".to_string(), requested(), AskScope::Turn, |_| {
                Err(AgentGone)
            });
        assert_eq!(
            registry.answer(&params.permission_id, selected("allow"), |_| panic!(
                "not resolved"
            )),
            Err(AnswerError::AgentGone)
        );
        assert!(registry.has_pending_for("s1", None));
        assert_eq!(receiver.try_recv(), Err(TryRecvError::Empty));
    }

    /// First answer wins; a late one is told how the ask ended rather than silently dropped.
    #[test]
    fn a_late_answer_is_told_how_the_ask_ended() {
        let registry = Permissions::default();
        let (answered, _a) = register(&registry, "s1");
        let (withdrawn, _b) = register(&registry, "s1");
        registry
            .answer(&answered, selected("allow"), |_| {})
            .expect("pending");
        registry.withdraw(&withdrawn, |_| {});
        for (id, outcome) in [(answered, selected("allow")), (withdrawn, cancelled())] {
            assert_eq!(
                registry.answer(&id, selected("reject"), |_| {}),
                Err(AnswerError::NotPending(Some(Box::new(outcome))))
            );
        }
        assert_eq!(
            registry.answer("perm-999", selected("allow"), |_| {}),
            Err(AnswerError::NotPending(None))
        );
    }

    /// A client is streamed every session's asks, so what `open_session` hands back has to be
    /// this session's alone.
    #[test]
    fn only_the_named_sessions_asks_are_pending_for_it() {
        let registry = Permissions::default();
        let (ours, _a) = register(&registry, "s1");
        let (theirs, _b) = register(&registry, "s2");

        let pending = registry.pending_for("s1");
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].permission_id, ours);
        assert_ne!(ours, theirs, "ids are unique across sessions");
    }

    #[test]
    fn the_oldest_ask_is_the_next_once_it_is_answered() {
        let asks = Asks::default();
        let (first, _a) = register(&asks.permissions, "s1");
        let (second, _b) = register(&asks.permissions, "s1");
        let oldest = || match asks.oldest_for("s1") {
            Some((_, PendingAsk::Permission { params, .. })) => Some(params.permission_id),
            _ => None,
        };

        assert_eq!(oldest(), Some(first.clone()));
        asks.permissions
            .answer(&first, selected("allow"), |_| {})
            .expect("pending");
        assert_eq!(oldest(), Some(second));
        assert!(asks.oldest_for("s2").is_none());
    }

    /// The permissions protocol page, § A question's id: two daemons behind one relay mint
    /// the same sequence, so only the session tells their questions apart.
    #[test]
    fn an_id_carries_its_session() {
        let registry = Permissions::starting_at(7);
        let (id, _a) = register(&registry, "claude:1:s1");
        assert_eq!(id, "claude:1:s1/perm-7-1");
    }

    /// D29: a restart must not mint an id a transcript already holds.
    #[test]
    fn ids_do_not_repeat_across_a_restart() {
        let before = Permissions::starting_at(1_000);
        let after = Permissions::starting_at(2_000);
        let (first, _a) = register(&before, "s1");
        let (second, _b) = register(&after, "s1");
        assert_ne!(first, second);
    }

    #[test]
    fn pending_lists_an_ask_registered_late_where_it_arrived() {
        let registry = Permissions::default();
        let arrived = |arrival| {
            let hold = AskHold::from(AskScope::Turn).arrived(Arrival(arrival));
            let (params, _) =
                registry.register(None, "s1".to_string(), requested(), hold, |_| Ok(()));
            params.permission_id
        };
        let (second, first) = (arrived(2), arrived(1));
        let listed: Vec<String> = registry
            .pending_for("s1")
            .into_iter()
            .map(|params| params.permission_id)
            .collect();
        assert_eq!(listed, [first, second]);
    }

    /// D30: oldest first, past the point where string order and age disagree.
    #[test]
    fn pending_lists_oldest_first_past_nine() {
        let registry = Permissions::default();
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
        let registry = Permissions::default();
        let (id, _receiver) = register(&registry, "s1");

        assert_eq!(registry.withdraw(&id, |_| {}), Some("s1".to_string()));
        assert_eq!(
            registry.withdraw(&id, |_| panic!("already withdrawn")),
            None,
            "a second withdrawal must not announce a second resolution"
        );
        assert_eq!(registry.resolution(&id), Some(cancelled()));
    }

    /// The permissions protocol page, § The permission entry: the resolution goes out while
    /// the agent's task still waits.
    #[test]
    fn an_answer_is_announced_before_the_task_holding_it_wakes() {
        let registry = Permissions::default();
        let (id, mut receiver) = register(&registry, "s1");
        let mut announced = None;
        registry
            .answer(&id, selected("allow"), |resolved| {
                assert_eq!(
                    receiver.try_recv(),
                    Err(TryRecvError::Empty),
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
        let registry = Permissions::default();
        let (first, mut first_rx) = register(&registry, "s1");
        let (second, mut second_rx) = register(&registry, "s1");
        let (_, mut other_rx) = register(&registry, "s2");
        let mut announced = Vec::new();
        registry.withdraw_session("s1", None, |resolved| {
            assert_eq!(first_rx.try_recv(), Err(TryRecvError::Empty));
            assert_eq!(second_rx.try_recv(), Err(TryRecvError::Empty));
            announced.push(resolved.permission_id);
        });
        assert_eq!(announced, [first, second]);
        assert_eq!(first_rx.try_recv(), Err(TryRecvError::Closed));
        assert_eq!(second_rx.try_recv(), Err(TryRecvError::Closed));
        assert_eq!(other_rx.try_recv(), Err(TryRecvError::Empty));
    }
}
