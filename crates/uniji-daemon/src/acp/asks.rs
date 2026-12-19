//! Holding an agent's permission or form request open until a client answers it.

use std::path::Path;
use std::sync::Arc;

use agent_client_protocol::v1::Responder;
use agent_client_protocol::v1::schema::{
    self as v1, CreateElicitationResponse, ElicitationMode, ElicitationScope,
    PermissionOptionId as AcpPermissionOptionId, RequestPermissionOutcome,
    RequestPermissionRequest, RequestPermissionResponse, SelectedPermissionOutcome,
};
use anyhow::Result;
use tokio::sync::oneshot;

use uniji_config::ADAPTER_ID_SEPARATOR;
use uniji_protocol::entry::{self, lift_v1, v2};
use uniji_protocol::{
    elicitation::{ElicitationRequestedNotification, ElicitationSchema, mark_order, unmark_order},
    entry::{ElicitationBody, EntryId},
    event::Event,
    permission::PermissionRequestedNotification,
    session::SessionId,
};
use uniji_server::elicitation::Unraisable;
use uniji_server::fold::{TurnState, apply_call};

use super::between_turns::note_ask_settled;
use super::sink::DaemonSink;
use super::turn::agent_dir;
use crate::elicitation::{Eliciting, OrderedForm, Unrepresentable, deadline_from_meta, normalize};
use crate::elicitation_lease::{Asked, ElicitationLease, RecordedElicitation};
use crate::permission::{
    AgentGone, AskHold, AskScope, PermissionLease, RecordedPermission, RequestedPermission,
};
use crate::session_file::{Transcript, now_ms, record_entry, update_entry};
use crate::session_view::publish_session_changed;
use crate::state::{SharedState, TurnControl};

type Respond<T> = Box<
    dyn FnOnce(Result<T, agent_client_protocol::Error>) -> Result<(), agent_client_protocol::Error>
        + Send,
>;

/// An agent's open request, answered by whoever ends it first.
pub(super) struct OpenRequest<T>(Arc<std::sync::Mutex<Option<Respond<T>>>>);

impl<T> Clone for OpenRequest<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T: agent_client_protocol::JsonRpcResponse> OpenRequest<T> {
    pub(super) fn of(responder: Responder<T>) -> Self {
        Self::answered_by(Box::new(move |answer| {
            responder.respond_with_result(answer)
        }))
    }
}

impl<T> OpenRequest<T> {
    pub(super) fn answered_by(respond: Respond<T>) -> Self {
        Self(Arc::new(std::sync::Mutex::new(Some(respond))))
    }

    fn answer(&self, answer: Result<T, agent_client_protocol::Error>) -> Result<(), AgentGone> {
        let respond = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        respond.ok_or(AgentGone)?(answer).map_err(|error| {
            tracing::warn!(%error, "the agent's connection took no answer");
            AgentGone
        })
    }
}

/// Holds the agent's request open until a client answers, and translates
/// that answer back into ACP.
///
/// Nothing in here selects an option: it hands back exactly the id a client sent, and every
/// other outcome is a cancellation. No timer: the wait ends on a decision or teardown.
pub(super) async fn await_permission(
    state: Arc<SharedState>,
    adapter: String,
    generation: u64,
    request: RequestPermissionRequest,
    open: OpenRequest<RequestPermissionResponse>,
) {
    let acp_session_id = request.session_id.to_string();
    let (session_id, subagent) =
        daemon_session_id(&state, &adapter, generation, &acp_session_id).await;
    let dir = agent_dir(&state, &session_id).await;
    let request = link_call_media(&state, request).await;
    let requested = requested_permission(&request, dir.as_deref());
    if !uniji_server::permission::raisable(&requested.options) {
        tracing::warn!(%adapter, "permission request offers no option; refused");
        let _ = open.answer(Err(agent_client_protocol::Error::invalid_params()));
        return;
    }
    // A turn may end, or the agent's own turn open, while the call is queued: either side's
    // turn takes the ask, and `outlived_its_turn` withdraws one whose turn has gone.
    let arrived = ask_scope(&state, &session_id).await;
    let cancelled_on_arrival = cancel_sent(&state, &session_id).await;
    if let Some(call) = uniji_server::permission::subject_call(requested.subject.as_ref()) {
        apply_in_order(&state, &session_id, call).await;
    }
    #[cfg(test)]
    state.stalls.ask.wait(&session_id).await;
    let hold = match arrived {
        _ if subagent => AskHold::SUBAGENT,
        AskScope::Turn => arrived.into(),
        _ => ask_scope(&state, &session_id).await.into(),
    };
    // Recorded pending, before the broadcast: a client re-reading on the notification finds it,
    // and it sits where the agent asked rather than below what streamed while a person decided.
    let (params, answer, recorded) = raise_permission(
        &state,
        session_id,
        hold,
        requested,
        permission_delivery(open),
    )
    .await;
    let permission_id = params.permission_id.clone();
    tracing::info!(
        %adapter,
        %permission_id,
        session_id = %params.session_id,
        "holding a turn open for a client to answer",
    );

    // Taken before any await so a dropped future still resolves the request. Declared after
    // `answer`: locals drop in reverse, so the withdrawal lands before the receiver goes away.
    let mut lease = PermissionLease::new(state.clone(), permission_id, recorded);

    let session_id = params.session_id.clone();
    let asked_id = params.permission_id.clone();
    state.publish(Event::PermissionRequested(params));
    if subagent {
        crate::subagent_sessions::show_permission(&state, &session_id, &acp_session_id, &asked_id);
    }
    // A cancel sent while the call was queued swept before the ask was held.
    let scope = state.permissions.scope_of(&asked_id);
    let missed_cancel = scope == Some(AskScope::Turn)
        && !cancelled_on_arrival
        && cancel_sent(&state, &session_id).await;
    if missed_cancel || outlived_its_turn(&state, &session_id, scope).await {
        state.permissions.withdraw(&asked_id, |resolved| {
            state.publish(Event::PermissionResolved(resolved));
        });
    }
    // The row moved to `Blocked`, which a client watching only the session list learns only here.
    publish_session_changed(&state, &session_id).await;

    // The registry drops the sender of a request withdrawn rather than answered.
    let outcome = answer
        .await
        .unwrap_or_else(|_| uniji_server::permission::cancelled());
    note_ask_settled(&state, &session_id).await;
    // A withdrawal is recorded too: an entry left pending would read as still waiting.
    if let Some(recorded) = lease.settle() {
        update_entry(
            &state,
            &session_id,
            &recorded.transcript,
            recorded.entry_id,
            entry::EntryBody::Permission(decided(recorded.pending, outcome)),
        )
        .await;
    }
}

/// Stores the media the request's call carries, as an update's is before it is folded.
async fn link_call_media(
    state: &SharedState,
    mut request: RequestPermissionRequest,
) -> RequestPermissionRequest {
    let notification = v1::SessionNotification::new(
        request.session_id.clone(),
        v1::SessionUpdate::ToolCallUpdate(request.tool_call.clone()),
    );
    let linked = crate::media::link_agent_media(notification, &state.sessions_dir).await;
    if let v1::SessionUpdate::ToolCallUpdate(call) = linked.update {
        request.tool_call = call;
    }
    request
}

/// Applies the subject's call behind the updates the session has queued, or at once when
/// nothing reads that queue.
async fn apply_in_order(state: &Arc<SharedState>, session_id: &str, call: &v2::ToolCallUpdate) {
    let queued = state
        .sessions
        .lock()
        .await
        .get(session_id)
        .and_then(|entry| entry.turn.as_ref())
        .and_then(|turn| turn.queue_call(call.clone()));
    if let Some(applied) = queued
        && applied.await.is_ok()
    {
        return;
    }
    if let Some(transcript) = transcript_of(state, session_id).await {
        let sink = DaemonSink {
            session_id,
            transcript: &transcript,
            state,
        };
        apply_call(&sink, call, &mut TurnState::default()).await;
    }
}

fn permission_delivery(
    open: OpenRequest<RequestPermissionResponse>,
) -> impl Fn(&v2::RequestPermissionOutcome) -> Result<(), AgentGone> + Send + 'static {
    move |outcome| {
        let outcome = match outcome {
            v2::RequestPermissionOutcome::Selected(selected) => {
                RequestPermissionOutcome::Selected(SelectedPermissionOutcome::new(
                    AcpPermissionOptionId::new(selected.option_id.to_string()),
                ))
            }
            _ => RequestPermissionOutcome::Cancelled,
        };
        open.answer(Ok(RequestPermissionResponse::new(outcome)))
    }
}

/// An ACP v1 request in v2's shape: its tool call becomes the `tool_call`
/// subject, and its options pass through with their kinds, known or not.
pub(super) fn requested_permission(
    request: &RequestPermissionRequest,
    dir: Option<&Path>,
) -> RequestedPermission {
    let call = &request.tool_call;
    RequestedPermission {
        title: call.fields.title.clone().unwrap_or_default(),
        description: None,
        subject: Some(uniji_server::permission::subject(call.clone(), dir)),
        options: request
            .options
            .iter()
            .filter_map(|option| lift_v1(option).ok())
            .collect(),
        meta: request.meta.clone(),
    }
}

pub(super) fn pending_permission(
    params: &PermissionRequestedNotification,
) -> entry::PermissionBody {
    entry::PermissionBody {
        permission_id: params.permission_id.clone(),
        title: params.title.clone(),
        description: params.description.clone(),
        subject: params.subject.clone(),
        options: params.options.clone(),
        outcome: None,
        requested_at: now_ms(),
        decided_at: None,
        meta: params.meta.clone(),
    }
}

pub(super) fn decided(
    pending: entry::PermissionBody,
    outcome: v2::RequestPermissionOutcome,
) -> entry::PermissionBody {
    entry::PermissionBody {
        outcome: Some(outcome),
        decided_at: Some(now_ms()),
        ..pending
    }
}

/// Only the agent knows which work an ask belongs to, so one raised while no turn
/// runs is taken as background work's (ACP prompt-lifecycle § Cancellation).
async fn ask_scope(state: &SharedState, session_id: &str) -> AskScope {
    let sessions = state.sessions.lock().await;
    AskScope::arriving(
        sessions
            .get(session_id)
            .and_then(|entry| entry.turn.as_ref())
            .is_some_and(TurnControl::is_running),
    )
}

pub(super) async fn cancel_sent(state: &SharedState, session_id: &str) -> bool {
    state
        .sessions
        .lock()
        .await
        .get(session_id)
        .and_then(|entry| entry.turn.as_ref())
        .is_some_and(TurnControl::cancel_sent)
}

/// A turn that ended while its ask was being registered swept before the ask was held,
/// so the ask goes as that sweep would have taken it (docs/protocol/cancellation.md).
/// Read once the request is announced, so its resolution follows it.
async fn outlived_its_turn(state: &SharedState, session_id: &str, scope: Option<AskScope>) -> bool {
    scope == Some(AskScope::Turn) && ask_scope(state, session_id).await == AskScope::Background
}

pub(crate) async fn transcript_of(
    state: &SharedState,
    session_id: &str,
) -> Option<Arc<Transcript>> {
    let sessions = state.sessions.lock().await;
    Some(sessions.get(session_id)?.transcript.clone())
}

/// Registers a request and records its pending entry. One an adapter host re-sent after a
/// restart takes back the entry it was first recorded as, rather than appearing twice, and
/// that entry's id.
///
/// Nothing is recorded without a transcript, as [`daemon_session_id`]'s fallback case: an
/// entry minted here would not be the one the session later gets.
pub(crate) async fn raise_permission(
    state: &Arc<SharedState>,
    session_id: SessionId,
    held_as: impl Into<AskHold>,
    requested: RequestedPermission,
    deliver: impl Fn(&v2::RequestPermissionOutcome) -> Result<(), AgentGone> + Send + 'static,
) -> (
    PermissionRequestedNotification,
    oneshot::Receiver<v2::RequestPermissionOutcome>,
    Option<RecordedPermission>,
) {
    let transcript = transcript_of(state, &session_id).await;
    // Held across the registration, so two requests alike cannot take back one entry.
    let held = match &transcript {
        Some(transcript) => Some(transcript.lock().await),
        None => None,
    };
    let live: Vec<_> = state
        .permissions
        .pending_for(&session_id)
        .into_iter()
        .map(|asked| asked.permission_id)
        .collect();
    let earlier = held
        .iter()
        .flat_map(|held| held.iter().rev())
        .find_map(|entry| match &entry.body {
            entry::EntryBody::Permission(earlier)
                if earlier.title == requested.title
                    && earlier.subject == requested.subject
                    && earlier.options == requested.options
                    && earlier.decided_at.is_none()
                    && !live.contains(&earlier.permission_id) =>
            {
                Some((entry.id, earlier.permission_id.clone()))
            }
            _ => None,
        });
    let (earlier_entry, earlier_id) = earlier.unzip();
    let (params, answer) = state
        .permissions
        .register(earlier_id, session_id, requested, held_as, deliver);
    drop(held);
    let Some(transcript) = transcript else {
        return (params, answer, None);
    };
    let pending = pending_permission(&params);
    let entry_id = record_ask(
        state,
        &params.session_id,
        &transcript,
        earlier_entry,
        entry::EntryBody::Permission(pending.clone()),
    )
    .await;
    let recorded = RecordedPermission {
        session_id: params.session_id.clone(),
        transcript,
        entry_id,
        pending,
    };
    (params, answer, Some(recorded))
}

async fn record_ask(
    state: &Arc<SharedState>,
    session_id: &str,
    transcript: &Arc<Transcript>,
    earlier: Option<EntryId>,
    body: entry::EntryBody,
) -> EntryId {
    match earlier {
        Some(entry_id) => {
            crate::session_file::update_entry(state, session_id, transcript, entry_id, body).await;
            entry_id
        }
        None => record_entry(state, session_id, transcript, move |_| body).await,
    }
}

/// What the agent asks, raisable, and the agent's own id for a URL elicitation.
pub(super) async fn raisable_ask(
    state: &SharedState,
    adapter: &str,
    generation: u64,
    OrderedForm { request, order }: OrderedForm,
) -> Result<(Asked, Option<String>), Unraisable> {
    let (scope, requested_schema, url) = match &request.mode {
        ElicitationMode::Url(page) => (
            &page.scope,
            ElicitationSchema::default(),
            Some((page.url.clone(), page.elicitation_id.to_string())),
        ),
        mode => {
            let form = uniji_server::elicitation::form_mode(mode)?;
            let mut requested_schema = lift_v1(&form.requested_schema)
                .map_err(|error| Unraisable::Form(format!("not readable as ACP v2: {error}")))?;
            mark_order(&mut requested_schema, order.iter().map(String::as_str));
            let requested_schema =
                normalize(requested_schema).map_err(|Unrepresentable(field)| {
                    Unraisable::Form(format!("property `{field}`"))
                })?;
            (&form.scope, requested_schema, None)
        }
    };
    let ElicitationScope::Session(scope) = scope else {
        return Err(Unraisable::RequestScope);
    };
    let (session_id, _) =
        daemon_session_id(state, adapter, generation, &scope.session_id.to_string()).await;
    let (url, agents) = url.unzip();
    let asked = Asked {
        session_id,
        tool_call_id: scope.tool_call_id.as_ref().map(ToString::to_string),
        message: request.message.clone(),
        requested_schema,
        url,
        deadline_at: deadline_from_meta(request.meta.as_ref(), now_ms()),
        meta: request.meta.clone(),
    };
    Ok((asked, agents))
}

fn form_delivery(
    open: OpenRequest<CreateElicitationResponse>,
) -> impl Fn(&uniji_protocol::elicitation::CreateElicitationResponse) -> Result<(), AgentGone>
+ Send
+ 'static {
    move |response| {
        let response = lift_v1(response).map_err(|error| {
            tracing::warn!(%error, "an answer ACP v1 cannot say");
            AgentGone
        })?;
        open.answer(Ok(response))
    }
}

pub(super) async fn await_elicitation(
    Eliciting {
        state,
        adapter,
        urls,
        ..
    }: Eliciting,
    generation: u64,
    request: OrderedForm,
    responder: Responder<CreateElicitationResponse>,
) {
    let cancellation = responder.cancellation();
    let open = OpenRequest::of(responder);
    let (asked, agents) = match raisable_ask(&state, &adapter, generation, request).await {
        Ok(raisable) => raisable,
        Err(unraisable) => {
            tracing::warn!(%adapter, reason = unraisable.reason(), "elicitation refused");
            let _ = open.answer(Err(unraisable.refusal()));
            return;
        }
    };

    let raised = |params: &ElicitationRequestedNotification| {
        if let Some(agents) = agents {
            urls.raised(agents, params);
        }
    };
    let (params, answer, recorded) =
        raise_elicitation(&state, asked, form_delivery(open.clone()), raised).await;
    let elicitation_id = params.elicitation_id.clone();
    tracing::info!(
        %adapter,
        %elicitation_id,
        session_id = %params.session_id,
        "holding a turn open for a client to answer an elicitation",
    );

    // Declared after `answer` so a dropped future withdraws before the receiver goes away, and
    // settles the entry on drop, as in `await_permission`.
    let lease = ElicitationLease::new(state.clone(), elicitation_id, recorded);

    let session_id = params.session_id.clone();
    let asked_id = params.elicitation_id.0.to_string();
    state.publish(Event::ElicitationRequested(params));
    if outlived_its_turn(&state, &session_id, state.elicitations.scope_of(&asked_id)).await {
        state.elicitations.withdraw(&asked_id, |resolved| {
            state.publish(Event::ElicitationResolved(resolved));
        });
    }
    publish_session_changed(&state, &session_id).await;

    tokio::select! {
        biased;
        _ = answer => {}
        () = cancellation.cancelled() => {
            let _ = open.answer(Err(agent_client_protocol::Error::request_cancelled()));
        }
    }
    note_ask_settled(&state, &session_id).await;
    drop(lease);
}

/// Whether two forms ask the same, whatever the order.
fn alike(earlier: &ElicitationSchema, asked: &ElicitationSchema) -> bool {
    let [earlier, asked] = [earlier, asked].map(|form| {
        let mut form = form.clone();
        unmark_order(&mut form);
        form
    });
    earlier == asked
}

/// [`raise_permission`] for an elicitation.
pub(crate) async fn raise_elicitation(
    state: &Arc<SharedState>,
    mut asked: Asked,
    deliver: impl Fn(&uniji_protocol::elicitation::CreateElicitationResponse) -> Result<(), AgentGone>
    + Send
    + 'static,
    registered: impl FnOnce(&ElicitationRequestedNotification),
) -> (
    ElicitationRequestedNotification,
    oneshot::Receiver<()>,
    Option<RecordedElicitation>,
) {
    let scope = ask_scope(state, &asked.session_id).await;
    let transcript = transcript_of(state, &asked.session_id).await;
    // Held across the registration, so two elicitations alike cannot take back one entry.
    let held = match &transcript {
        Some(transcript) => Some(transcript.lock().await),
        None => None,
    };
    let live: Vec<_> = state
        .elicitations
        .pending_for(&asked.session_id)
        .into_iter()
        .map(|pending| pending.elicitation_id)
        .collect();
    let earlier = held
        .iter()
        .flat_map(|held| held.iter().rev())
        .find_map(|entry| match &entry.body {
            entry::EntryBody::Elicitation(earlier)
                if earlier.tool_call_id == asked.tool_call_id
                    && earlier.message == asked.message
                    && earlier.url == asked.url
                    && alike(&earlier.requested_schema, &asked.requested_schema)
                    && earlier.decided_at.is_none()
                    && !live.contains(&earlier.elicitation_id) =>
            {
                Some((entry.id, earlier.clone()))
            }
            _ => None,
        });
    let (earlier_entry, earlier_id) = match earlier {
        Some((entry, earlier)) => {
            asked.requested_schema = earlier.requested_schema;
            (Some(entry), Some(earlier.elicitation_id))
        }
        None => (None, None),
    };
    let (params, answer) = state
        .elicitations
        .register(earlier_id, asked, scope, deliver);
    registered(&params);
    drop(held);
    let Some(transcript) = transcript else {
        return (params, answer, None);
    };
    let pending = ElicitationBody {
        elicitation_id: params.elicitation_id.clone(),
        tool_call_id: params.tool_call_id.clone(),
        message: params.message.clone(),
        requested_schema: params.requested_schema.clone(),
        url: params.url.clone(),
        response: None,
        requested_at: now_ms(),
        decided_at: None,
        meta: params.meta.clone(),
        mode: params.mode,
    };
    let entry_id = record_ask(
        state,
        &params.session_id,
        &transcript,
        earlier_entry,
        entry::EntryBody::Elicitation(pending.clone()),
    )
    .await;
    let recorded = RecordedElicitation {
        session_id: params.session_id.clone(),
        transcript,
        entry_id,
        pending,
    };
    (params, answer, Some(recorded))
}

/// The daemon's id for the session an ACP request names.
///
/// Read from the session list, since a rebound ACP session keeps its old daemon id. A sub-agent's
/// child session asks on its root's, and says so with `true`. The minted form is the fallback, for
/// a request arriving before the list has the session.
async fn daemon_session_id(
    state: &SharedState,
    adapter: &str,
    generation: u64,
    acp_session_id: &str,
) -> (SessionId, bool) {
    let sessions = state.sessions.lock().await;
    let on_adapter = || {
        sessions
            .iter()
            .filter(|(_, entry)| entry.adapter == adapter && entry.generation == generation)
    };
    on_adapter()
        .find(|(_, entry)| entry.acp_session_id.as_deref() == Some(acp_session_id))
        .map(|(id, _)| (id.clone(), false))
        .or_else(|| {
            on_adapter()
                .find(|(_, entry)| entry.routes_child(acp_session_id))
                .map(|(id, _)| (id.clone(), true))
        })
        .unwrap_or_else(|| {
            let id = format!(
                "{adapter}{ADAPTER_ID_SEPARATOR}{generation}{ADAPTER_ID_SEPARATOR}{acp_session_id}"
            );
            (id, false)
        })
}
