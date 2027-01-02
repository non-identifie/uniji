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
use serde_json::Value;
use tokio::sync::oneshot;
use uniji_server::sync::locked;

use uniji_config::ADAPTER_ID_SEPARATOR;
use uniji_protocol::entry::{self, lift_v1, v2};
use uniji_protocol::{
    elicitation::{ElicitationRequestedNotification, ElicitationSchema, mark_order, unmark_order},
    entry::{ElicitationBody, EntryId},
    meta,
    permission::PermissionRequestedNotification,
    session::SessionId,
    tool_call::{ToolCallMeta, ToolCallSource},
};
use uniji_server::air::{AirName, permission_reason};
use uniji_server::elicitation::Unraisable;
use uniji_server::fold::{TurnState, apply_call};

use super::between_turns::note_ask_settled;
use super::sink::DaemonSink;
use super::turn::agent_dir;
use crate::asks::{AgentGone, Arrival, AskHold, AskScope, Kind, Lease, Recorded};
use crate::elicitation::{
    Eliciting, OrderedForm, Unrepresentable, deadline_from_meta, is_async, normalize,
};
use crate::elicitation_lease::{Asked, Elicitation};
use crate::permission::{Permission, RequestedPermission};
use crate::session_file::{Transcript, now_ms, record_entry};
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
        let respond = locked(&self.0).take();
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
    arrival: Arrival,
) {
    let from = asker(
        &state,
        &adapter,
        generation,
        &request.session_id.to_string(),
    )
    .await;
    let session_id = from.session_id;
    // Nobody sees a side chat's ask, so it is cancelled rather than left to its hook's timeout.
    if state.is_side_chat(&session_id) {
        let _ = open.answer(Ok(RequestPermissionResponse::new(
            RequestPermissionOutcome::Cancelled,
        )));
        return;
    }
    let dir = agent_dir(&state, &session_id).await;
    let request = link_call_media(&state, request).await;
    let mut requested = requested_permission(&request, dir.as_deref());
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
    if let Some((transcript, holder)) =
        call_holder(&state, &session_id, from.child.as_deref()).await
    {
        let sink = DaemonSink {
            session_id: &holder,
            transcript: &transcript,
            state: &state,
        };
        requested.command = shell_command(&request.tool_call, &transcript).await;
        uniji_server::permission::describe_subject(&sink, &mut requested.subject).await;
    }
    #[cfg(test)]
    state.stalls.ask.wait(&session_id).await;
    let hold = hold_of(&state, &session_id, arrived, from.child.is_some())
        .await
        .arrived(arrival);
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
    tracing::info!(
        %adapter,
        permission_id = %params.permission_id,
        session_id = %params.session_id,
        "holding a turn open for a client to answer",
    );
    let (_lease, session_id) = hold_open::<Permission>(
        &state,
        params,
        recorded,
        from.child.as_deref(),
        cancelled_on_arrival,
    )
    .await;
    // The registry drops the sender of a request withdrawn rather than answered.
    let _ = answer.await;
    note_ask_settled(&state, &session_id).await;
}

/// The transcript and session holding an ask's call: a sub-agent's ask is raised on its root,
/// and its call is on the sub-agent's own transcript.
async fn call_holder(
    state: &Arc<SharedState>,
    session_id: &SessionId,
    child: Option<&str>,
) -> Option<(Arc<Transcript>, SessionId)> {
    let child = child
        .map(|agent_id| crate::subagent_sessions::child_id(session_id, agent_id))
        .and_then(|id| Some((state.subagents.get(&id)?.transcript, id)));
    match child {
        Some(held) => Some(held),
        None => Some((transcript_of(state, session_id).await?, session_id.clone())),
    }
}

/// Members of a shell call's `rawInput` that ask for more than running its command: codex-acp's
/// network address and extra permissions, and Claude's way out of its sandbox.
const BEYOND_THE_COMMAND: [&str; 3] = ["url", "additionalPermissions", "dangerouslyDisableSandbox"];

/// How codex-acp titles a request for a host, the one trace of it where the protocol is a SOCKS
/// one: its `url` is for http and https alone (`CommandReporter.permission`, read 2027-01-01).
const NETWORK_TITLE: &str = " network access to ";

/// The command `call` runs in a shell, when that is all its request asks for.
async fn shell_command(call: &v1::ToolCallUpdate, transcript: &Transcript) -> Option<String> {
    let input = call.fields.raw_input.as_ref()?;
    let command = input.get("command")?.as_str()?;
    let asks = |member| {
        !matches!(
            input.get(member),
            None | Some(Value::Null | Value::Bool(false))
        )
    };
    let for_a_host = |title: &String| title.contains(NETWORK_TITLE);
    if BEYOND_THE_COMMAND.into_iter().any(asks)
        || call.fields.title.as_ref().is_some_and(for_a_host)
    {
        return None;
    }
    let id = call.tool_call_id.to_string();
    let held = transcript.lock().await;
    let held = held.iter().rev().find_map(|entry| match &entry.body {
        entry::EntryBody::ToolCallUpdate(held) if held.tool_call_id.to_string() == id => Some(held),
        _ => None,
    });
    runs_in_a_shell(call, held).then(|| command.to_string())
}

/// claude-agent-acp's request names no kind, so the held call's stands. Another tool can take a
/// `command` that is no shell's, as an editor's `create`.
pub(super) fn runs_in_a_shell(
    call: &v1::ToolCallUpdate,
    held: Option<&v2::ToolCallUpdate>,
) -> bool {
    let is_shell = match call.fields.kind {
        Some(kind) => kind == v1::ToolKind::Execute,
        None => held.is_some_and(|held| held.kind.value() == Some(&v2::ToolKind::Execute)),
    };
    let marks: Option<ToolCallMeta> =
        held.and_then(|held| meta::get(held.meta.value(), meta::key::TOOL_CALL));
    let is_mcp = matches!(
        marks.and_then(|marks| marks.source),
        Some(ToolCallSource::Mcp { .. })
    );
    is_shell && !is_mcp
}

/// Raises an allow-or-reject ask the daemon itself puts to the person on `session_id`'s card,
/// held as an agent's ask is, and answers whether they allowed it. A withdrawal is a refusal.
pub(crate) async fn ask_person(
    state: &Arc<SharedState>,
    session_id: SessionId,
    title: String,
    description: String,
) -> bool {
    let requested = RequestedPermission {
        title,
        description: Some(description),
        options: vec![
            v2::PermissionOption::new("allow", "Allow", v2::PermissionOptionKind::AllowOnce),
            v2::PermissionOption::new("reject", "Reject", v2::PermissionOptionKind::RejectOnce),
        ],
        ..RequestedPermission::default()
    };
    let hold = ask_scope(state, &session_id).await;
    let cancelled_on_arrival = cancel_sent(state, &session_id).await;
    let (params, answer, recorded) =
        raise_permission(state, session_id, hold, requested, |_| Ok(())).await;
    let (_lease, session_id) =
        hold_open::<Permission>(state, params, recorded, None, cancelled_on_arrival).await;
    let outcome = answer
        .await
        .unwrap_or_else(|_| uniji_server::permission::cancelled());
    note_ask_settled(state, &session_id).await;
    matches!(outcome, v2::RequestPermissionOutcome::Selected(selected)
        if selected.option_id.to_string() == "allow")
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
    let reason = request
        .meta
        .as_ref()
        .and_then(|meta| AirName::Permission.read(meta))
        .and_then(permission_reason);
    RequestedPermission {
        title: call.fields.title.clone().unwrap_or_default(),
        description: reason.map(str::to_string),
        subject: Some(uniji_server::permission::subject(call.clone(), dir)),
        options: request
            .options
            .iter()
            .filter_map(|option| lift_v1(option).ok())
            .collect(),
        meta: request.meta.clone(),
        command: None,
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

/// An ask arriving in a turn is that turn's; one arriving between turns is read again once
/// held, since the agent's own turn may have opened meanwhile.
async fn hold_of(
    state: &SharedState,
    session_id: &str,
    arrived: AskScope,
    subagent: bool,
) -> AskHold {
    match arrived {
        _ if subagent => AskHold::subagent(),
        AskScope::Turn => arrived.into(),
        _ => ask_scope(state, session_id).await.into(),
    }
}

/// Broadcasts an ask just raised, shows it on the sub-agent's session that asked, and hands
/// back the lease that ends it. Taken before any await, so a dropped future still ends the ask;
/// bound after the answer's receiver, so the withdrawal lands before that receiver goes away.
async fn hold_open<K: Kind>(
    state: &Arc<SharedState>,
    params: K::Params,
    recorded: Option<Recorded<K::Body>>,
    child: Option<&str>,
    cancelled_on_arrival: bool,
) -> (Lease<K>, SessionId) {
    let session_id = K::session(&params).clone();
    let id = K::id(&params);
    let lease = Lease::new(state.clone(), id.clone(), recorded);
    state.publish(K::requested_event(params));
    if let Some(child) = child {
        crate::subagent_sessions::show_ask::<K>(state, &session_id, child, &id);
    }
    let registry = K::of(&state.asks);
    // A cancel sent while the call was queued swept before the ask was held.
    let scope = registry.scope_of(&id);
    let missed_cancel = scope == Some(AskScope::Turn)
        && !cancelled_on_arrival
        && cancel_sent(state, &session_id).await;
    if missed_cancel || outlived_its_turn(state, &session_id, scope).await {
        registry.withdraw(&id, |resolved| {
            state.publish(K::resolved_event(resolved));
        });
    }
    // The row moved to `Blocked`, which a client watching only the session list learns only here.
    publish_session_changed(state, &session_id).await;
    (lease, session_id)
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
/// Nothing is recorded without a transcript, as [`asker`]'s fallback case: an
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
    Option<Recorded<entry::PermissionBody>>,
) {
    let transcript = transcript_of(state, &session_id).await;
    // Held across the registration, so two requests alike cannot take back one entry.
    let held = match &transcript {
        Some(transcript) => Some(transcript.lock().await),
        None => None,
    };
    let live: Vec<_> = state
        .asks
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
        .asks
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
    let recorded = Recorded {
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

/// Who asks, what, raisable, and the agent's own id for a URL elicitation.
pub(super) async fn raisable_ask(
    state: &SharedState,
    adapter: &str,
    generation: u64,
    OrderedForm { request, order }: OrderedForm,
) -> Result<(Asker, Asked, Option<String>), Unraisable> {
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
    let from = asker(state, adapter, generation, &scope.session_id.to_string()).await;
    let (url, agents) = url.unzip();
    let asked = Asked {
        tool_call_id: scope.tool_call_id.as_ref().map(ToString::to_string),
        message: request.message.clone(),
        requested_schema,
        url,
        deadline_at: deadline_from_meta(request.meta.as_ref(), now_ms()),
        meta: request.meta.clone(),
    };
    Ok((from, asked, agents))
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
    arrival: Arrival,
) {
    let cancellation = responder.cancellation();
    let open = OpenRequest::of(responder);
    let (from, asked, agents) = match raisable_ask(&state, &adapter, generation, request).await {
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
    let session_id = from.session_id;
    let arrived = ask_scope(&state, &session_id).await;
    let cancelled_on_arrival = cancel_sent(&state, &session_id).await;
    #[cfg(test)]
    state.stalls.ask.wait(&session_id).await;
    let no_turn_waits = is_async(asked.meta.as_ref());
    let hold = match from.child {
        None if no_turn_waits => AskHold::until_message(),
        ref child => hold_of(&state, &session_id, arrived, child.is_some()).await,
    }
    .arrived(arrival);
    let (params, answer, recorded) = raise_elicitation(
        &state,
        session_id,
        asked,
        hold,
        form_delivery(open.clone()),
        raised,
    )
    .await;
    tracing::info!(
        %adapter,
        elicitation_id = %params.elicitation_id,
        session_id = %params.session_id,
        no_turn_waits,
        "holding an elicitation open for a client to answer",
    );
    let (_lease, session_id) = hold_open::<Elicitation>(
        &state,
        params,
        recorded,
        from.child.as_deref(),
        cancelled_on_arrival,
    )
    .await;

    tokio::select! {
        biased;
        _ = answer => {}
        () = cancellation.cancelled() => {
            let _ = open.answer(Err(agent_client_protocol::Error::request_cancelled()));
        }
    }
    note_ask_settled(&state, &session_id).await;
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
    session_id: SessionId,
    mut asked: Asked,
    held_as: impl Into<AskHold>,
    deliver: impl Fn(&uniji_protocol::elicitation::CreateElicitationResponse) -> Result<(), AgentGone>
    + Send
    + 'static,
    registered: impl FnOnce(&ElicitationRequestedNotification),
) -> (
    ElicitationRequestedNotification,
    oneshot::Receiver<uniji_protocol::elicitation::CreateElicitationResponse>,
    Option<Recorded<ElicitationBody>>,
) {
    let transcript = transcript_of(state, &session_id).await;
    // Held across the registration, so two elicitations alike cannot take back one entry.
    let held = match &transcript {
        Some(transcript) => Some(transcript.lock().await),
        None => None,
    };
    let live: Vec<_> = state
        .asks
        .elicitations
        .pending_for(&session_id)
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
            (Some(entry), Some(earlier.elicitation_id.to_string()))
        }
        None => (None, None),
    };
    let (params, answer) = state
        .asks
        .elicitations
        .register(earlier_id, session_id, asked, held_as, deliver);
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
    let recorded = Recorded {
        session_id: params.session_id.clone(),
        transcript,
        entry_id,
        pending,
    };
    (params, answer, Some(recorded))
}

/// The daemon's session an ACP request asks on, and the sub-agent's ACP session when a
/// sub-agent asked on its root.
#[derive(Debug)]
pub(super) struct Asker {
    session_id: SessionId,
    child: Option<String>,
}

/// Read from the session list, since a rebound ACP session keeps its old daemon id. The minted
/// form is the fallback, for a request arriving before the list has the session.
async fn asker(state: &SharedState, adapter: &str, generation: u64, acp_session_id: &str) -> Asker {
    let sessions = state.sessions.lock().await;
    let on_adapter = || {
        sessions
            .iter()
            .filter(|(_, entry)| entry.adapter == adapter && entry.generation == generation)
    };
    let own = |session_id: &SessionId| Asker {
        session_id: session_id.clone(),
        child: None,
    };
    on_adapter()
        .find(|(_, entry)| entry.acp_session_id.as_deref() == Some(acp_session_id))
        .map(|(id, _)| own(id))
        .or_else(|| {
            on_adapter()
                .find(|(_, entry)| entry.routes_child(acp_session_id))
                .map(|(id, _)| Asker {
                    session_id: id.clone(),
                    child: Some(acp_session_id.to_string()),
                })
        })
        .unwrap_or_else(|| {
            own(&format!(
                "{adapter}{ADAPTER_ID_SEPARATOR}{generation}{ADAPTER_ID_SEPARATOR}{acp_session_id}"
            ))
        })
}
