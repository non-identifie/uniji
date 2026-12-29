//! Elicitations, driven end to end against an in-process ACP adapter that
//! raises `elicitation/create` on every prompt.

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::broadcast;
use uniji_daemon::asks::AskScope;
use uniji_daemon::asks::{Lease, Recorded};
use uniji_daemon::elicitation_lease::{Asked, Elicitation};
use uniji_daemon::ipc::handle_request;
use uniji_daemon::restore::restore;
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::session_file::record_entry;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{
    ELICITATION_CALL_ID, ELICITATION_CALL_TITLE, ELICITATION_MESSAGE, ElicitationLog,
    ElicitationShape, eliciting_stub_runner, exiting_eliciting_runner, harness, harness_at,
};
use uniji_protocol::entry::EntryBody;
use uniji_protocol::{
    RpcError,
    elicitation::{
        CreateElicitationResponse, ElicitationAction, ElicitationCompleteNotification,
        ElicitationId, ElicitationPropertySchema, ElicitationRequestedNotification,
        ElicitationResolvedNotification, RaisedMode, RespondElicitationRequest, free_text_for,
    },
    entry::ElicitationBody,
    error_code,
    event::Event,
    prompt::{PromptRequest, PromptRequestExt},
    request::ClientRequest,
    session::{
        ListSessionsResponse, NewSessionRequest, NewSessionResponse, OpenSessionRequest,
        OpenSessionResponse, SessionId, SessionState,
    },
};

const SOON: Duration = Duration::from_secs(5);

fn eliciting_daemon(
    shape: ElicitationShape,
) -> (
    Arc<SharedState>,
    broadcast::Receiver<SequencedEvent>,
    ElicitationLog,
) {
    let asked = ElicitationLog::new();
    let (state, events) = harness(vec![(
        "claude".to_string(),
        eliciting_stub_runner("acp", asked.clone(), shape, Duration::ZERO),
    )]);
    (state, events, asked)
}

async fn new_session(state: &Arc<SharedState>) -> SessionId {
    let result = handle_request(
        ClientRequest::NewSession(NewSessionRequest::default()),
        state,
    )
    .await
    .expect("the adapter starts");
    serde_json::from_value::<NewSessionResponse>(result)
        .expect("decodes")
        .session_id
        .to_string()
}

async fn prompt(state: &Arc<SharedState>, session_id: &str) {
    handle_request(
        ClientRequest::Prompt(PromptRequest::text(
            session_id.to_string(),
            "pick a store".to_string(),
        )),
        state,
    )
    .await
    .expect("the prompt is accepted");
}

fn response(value: Value) -> CreateElicitationResponse {
    serde_json::from_value(value).expect("an ACP response")
}

fn accept(content: Value) -> CreateElicitationResponse {
    let mut accepted = json!({"action": "accept"});
    accepted["content"] = content;
    response(accepted)
}

fn decline() -> CreateElicitationResponse {
    CreateElicitationResponse::new(ElicitationAction::Decline)
}

fn cancel() -> CreateElicitationResponse {
    CreateElicitationResponse::new(ElicitationAction::Cancel)
}

async fn respond(
    state: &Arc<SharedState>,
    elicitation_id: &ElicitationId,
    response: CreateElicitationResponse,
) -> Result<Value, RpcError> {
    handle_request(
        ClientRequest::RespondElicitation(RespondElicitationRequest {
            elicitation_id: elicitation_id.clone(),
            response,
        }),
        state,
    )
    .await
}

async fn next_event<T>(
    events: &mut broadcast::Receiver<SequencedEvent>,
    mut pick: impl FnMut(Event) -> Option<T>,
) -> T {
    tokio::time::timeout(SOON, async {
        loop {
            if let Ok(SequencedEvent { event, .. }) = events.recv().await
                && let Some(found) = pick(event)
            {
                return found;
            }
        }
    })
    .await
    .expect("the event arrives")
}

async fn next_elicitation(
    events: &mut broadcast::Receiver<SequencedEvent>,
) -> ElicitationRequestedNotification {
    next_event(events, |event| match event {
        Event::ElicitationRequested(params) => Some(params),
        _ => None,
    })
    .await
}

async fn next_resolved(
    events: &mut broadcast::Receiver<SequencedEvent>,
) -> ElicitationResolvedNotification {
    next_event(events, |event| match event {
        Event::ElicitationResolved(params) => Some(params),
        _ => None,
    })
    .await
}

/// The turn's stop reason.
async fn turn_ends(events: &mut broadcast::Receiver<SequencedEvent>, session_id: &str) -> String {
    next_event(events, |event| match event {
        Event::StateUpdate(params) if params.session_id == session_id => params.stop_reason,
        _ => None,
    })
    .await
}

/// `None` when the turn ended with nothing raised.
async fn raised_before_turn_end(
    events: &mut broadcast::Receiver<SequencedEvent>,
    session_id: &str,
) -> Option<ElicitationRequestedNotification> {
    next_event(events, |event| match event {
        Event::ElicitationRequested(params) => Some(Some(params)),
        Event::StateUpdate(params)
            if params.session_id == session_id && params.stop_reason.is_some() =>
        {
            Some(None)
        }
        _ => None,
    })
    .await
}

async fn elicitation_entries(state: &Arc<SharedState>, session_id: &str) -> Vec<ElicitationBody> {
    let transcript = {
        let sessions = state.sessions.lock().await;
        sessions
            .get(session_id)
            .expect("the session is in the session list")
            .transcript
            .clone()
    };
    let entries = transcript.lock().await;
    entries
        .iter()
        .filter_map(|entry| match &entry.body {
            EntryBody::Elicitation(body) => Some(body.clone()),
            _ => None,
        })
        .collect()
}

async fn response_of(
    state: &Arc<SharedState>,
    session_id: &str,
    elicitation_id: &ElicitationId,
) -> Option<CreateElicitationResponse> {
    elicitation_entries(state, session_id)
        .await
        .into_iter()
        .find(|body| &body.elicitation_id == elicitation_id)
        .and_then(|body| body.response)
}

fn responses(asked: &ElicitationLog) -> Vec<Value> {
    asked
        .responses()
        .iter()
        .map(|response| serde_json::to_value(response).expect("serialises"))
        .collect()
}

fn property<'a>(
    params: &'a ElicitationRequestedNotification,
    key: &str,
) -> &'a ElicitationPropertySchema {
    params
        .requested_schema
        .properties
        .get(key)
        .unwrap_or_else(|| panic!("{key} is raised"))
}

#[tokio::test]
async fn the_call_an_elicitation_is_scoped_to_is_recorded() {
    let (state, mut events, _asked) = eliciting_daemon(ElicitationShape::Claude);
    let session_id = new_session(&state).await;
    prompt(&state, &session_id).await;
    next_elicitation(&mut events).await;

    let transcript = {
        let sessions = state.sessions.lock().await;
        sessions
            .get(session_id.as_str())
            .expect("the session is in the session list")
            .transcript
            .clone()
    };
    // Polled: the stub's notification and its request reach the daemon on different tasks.
    tokio::time::timeout(SOON, async {
        loop {
            let recorded = transcript.lock().await.iter().any(|entry| {
                matches!(&entry.body, EntryBody::ToolCallUpdate(call)
                    if call.tool_call_id.to_string() == ELICITATION_CALL_ID
                        && call.title.value().map(String::as_str) == Some(ELICITATION_CALL_TITLE))
            });
            if recorded {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the call the elicitation is scoped to is recorded");
}

#[tokio::test]
async fn initialize_advertises_form_and_url_elicitation_compaction_notices_plans_and_air_recommendations()
 {
    let (state, _events, asked) = eliciting_daemon(ElicitationShape::Claude);
    new_session(&state).await;

    let capabilities = asked
        .capabilities
        .client_capabilities()
        .expect("the stub was initialized");
    let elicitation = capabilities.elicitation.expect("elicitation is advertised");
    assert!(elicitation.form.is_some());
    assert!(elicitation.url.is_some());
    assert!(
        capabilities
            .session
            .as_ref()
            .and_then(|session| session.config_options.as_ref())
            .and_then(|options| options.boolean.as_ref())
            .is_some(),
        "the boolean config option is still advertised"
    );
    assert!(
        capabilities
            .session
            .as_ref()
            .and_then(|session| session.compaction.as_ref())
            .is_some(),
        "compaction is advertised, so claude-agent-acp sends compaction_update rather than a tool call"
    );
    assert!(
        capabilities
            .session
            .as_ref()
            .and_then(|session| session.notices.as_ref())
            .is_some(),
        "notices are advertised, so claude-agent-acp sends `notice` rather than an agent message"
    );
    assert!(
        capabilities.plan.is_some(),
        "plans are advertised, so the adapters send a markdown `plan_update` rather than message text"
    );
    assert_eq!(
        capabilities
            .meta
            .as_ref()
            .and_then(|meta| meta.get("jetbrains").cloned()),
        Some(
            serde_json::json!({"air": {"version": 1, "capabilities": ["recommendedValue", "asyncTasks", "sessionFailure"]}})
        ),
        "an adapter whose command names neither claude-agent-acp nor codex-acp is declared what both serve"
    );
    assert_eq!(
        capabilities
            .meta
            .as_ref()
            .and_then(|meta| meta.get("parameterizedModelPicker").cloned()),
        Some(serde_json::json!(true))
    );
}

#[tokio::test]
async fn a_clients_answer_is_what_reaches_the_agent() {
    let (state, mut events, asked) = eliciting_daemon(ElicitationShape::Claude);
    let session_id = new_session(&state).await;
    prompt(&state, &session_id).await;

    let raised = next_elicitation(&mut events).await;
    assert_eq!(raised.session_id, session_id);
    assert_eq!(raised.message, ELICITATION_MESSAGE);
    assert_eq!(raised.tool_call_id.as_deref(), Some(ELICITATION_CALL_ID));
    assert_eq!(raised.deadline_at, None);
    assert_eq!(
        raised
            .requested_schema
            .properties
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        [
            "question_0",
            "question_0_custom",
            "question_1",
            "question_1_custom",
            "question_2",
            "question_2_custom"
        ]
    );
    let ElicitationPropertySchema::String(region) = property(&raised, "question_2") else {
        panic!("a single-select is a string property");
    };
    assert_eq!(region.one_of.as_ref().map(Vec::len), Some(30));
    assert_eq!(
        response_of(&state, &session_id, &raised.elicitation_id).await,
        None,
        "recorded pending before anyone answers"
    );

    let content = json!({
        "question_0": "Postgres",
        "question_1": ["Redis, not Memcached"],
        "question_1_custom": "also SQLite"
    });
    let answered = respond(&state, &raised.elicitation_id, accept(content.clone()))
        .await
        .expect("a client may answer");
    assert_eq!(answered, json!({}));
    turn_ends(&mut events, &session_id).await;

    assert_eq!(
        responses(&asked),
        [json!({"action": "accept", "content": content})]
    );
    assert_eq!(
        response_of(&state, &session_id, &raised.elicitation_id).await,
        Some(accept(content))
    );
}

#[tokio::test]
async fn a_number_an_integer_and_a_boolean_field_are_raised() {
    let (state, mut events, asked) = eliciting_daemon(ElicitationShape::Typed);
    let session_id = new_session(&state).await;
    prompt(&state, &session_id).await;

    let raised = next_elicitation(&mut events).await;
    assert!(matches!(
        property(&raised, "n"),
        ElicitationPropertySchema::Number(_)
    ));
    assert!(matches!(
        property(&raised, "count"),
        ElicitationPropertySchema::Integer(_)
    ));
    assert!(matches!(
        property(&raised, "ok"),
        ElicitationPropertySchema::Boolean(_)
    ));

    respond(
        &state,
        &raised.elicitation_id,
        accept(json!({"n": 2.5, "count": 3, "ok": true})),
    )
    .await
    .expect("a number, an integer and a boolean are answerable");
    turn_ends(&mut events, &session_id).await;
    assert_eq!(
        responses(&asked),
        [json!({"action": "accept", "content": {"n": 2.5, "count": 3, "ok": true}})]
    );
}

#[tokio::test]
async fn a_companion_is_marked_for_its_property() {
    let (state, mut events, _asked) = eliciting_daemon(ElicitationShape::Claude);
    let session_id = new_session(&state).await;
    prompt(&state, &session_id).await;

    let raised = next_elicitation(&mut events).await;
    for (companion, target) in [
        ("question_0_custom", "question_0"),
        ("question_1_custom", "question_1"),
        ("question_2_custom", "question_2"),
    ] {
        assert_eq!(free_text_for(property(&raised, companion)), Some(target));
    }
    assert_eq!(free_text_for(property(&raised, "question_0")), None);
    let ElicitationPropertySchema::String(custom) = property(&raised, "question_0_custom") else {
        panic!("a companion is a string property");
    };
    assert!(
        custom
            .meta
            .as_ref()
            .is_some_and(|meta| meta.contains_key("_askUserQuestionCustomAnswer")),
        "the adapter's own marker stays in place"
    );
}

#[tokio::test]
async fn a_typed_answer_with_no_pick_is_accepted() {
    let (state, mut events, asked) = eliciting_daemon(ElicitationShape::Claude);
    let session_id = new_session(&state).await;
    prompt(&state, &session_id).await;
    let raised = next_elicitation(&mut events).await;

    let typed = json!({"question_0_custom": "DuckDB"});
    respond(&state, &raised.elicitation_id, accept(typed.clone()))
        .await
        .expect("a typed answer stands on its own");
    turn_ends(&mut events, &session_id).await;
    assert_eq!(
        responses(&asked),
        [json!({"action": "accept", "content": typed})]
    );
}

#[tokio::test]
async fn an_empty_accept_on_an_optional_form_is_relayed() {
    let (state, mut events, asked) = eliciting_daemon(ElicitationShape::Claude);
    let session_id = new_session(&state).await;
    prompt(&state, &session_id).await;
    let raised = next_elicitation(&mut events).await;
    assert!(
        raised
            .requested_schema
            .required
            .as_deref()
            .unwrap_or_default()
            .is_empty(),
        "nothing on this form is required"
    );

    respond(&state, &raised.elicitation_id, accept(json!({})))
        .await
        .expect("an empty accept is not refused");
    turn_ends(&mut events, &session_id).await;
    assert_eq!(
        responses(&asked),
        [json!({"action": "accept", "content": {}})]
    );
}

#[tokio::test]
async fn a_codex_form_carries_its_deadline_and_note() {
    let (state, mut events, asked) = eliciting_daemon(ElicitationShape::Codex);
    let session_id = new_session(&state).await;
    prompt(&state, &session_id).await;

    let raised = next_elicitation(&mut events).await;
    let now = u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("after the epoch")
            .as_millis(),
    )
    .expect("fits");
    let deadline = raised.deadline_at.expect("the codex deadline is carried");
    assert!(deadline > now + 50_000 && deadline <= now + 60_000);

    let ElicitationPropertySchema::String(store) = property(&raised, "store") else {
        panic!("a single-select is a string property");
    };
    assert_eq!(store.title.as_deref(), Some("Store"), "swapped back");
    assert_eq!(store.description.as_deref(), Some("Which store?"));
    assert_eq!(
        free_text_for(property(&raised, "store_note")),
        Some("store")
    );

    let content = json!({"store": "Other", "store_note": "DuckDB", "name": "uniji"});
    respond(&state, &raised.elicitation_id, accept(content.clone()))
        .await
        .expect("a client may answer");
    turn_ends(&mut events, &session_id).await;

    assert_eq!(
        responses(&asked),
        [json!({"action": "accept", "content": content})]
    );
}

#[tokio::test]
async fn decline_keeps_the_turn_and_cancel_aborts_the_call() {
    let (state, mut events, asked) = eliciting_daemon(ElicitationShape::Claude);
    let session_id = new_session(&state).await;

    prompt(&state, &session_id).await;
    let declined = next_elicitation(&mut events).await;
    respond(&state, &declined.elicitation_id, decline())
        .await
        .expect("a client may decline");
    assert_eq!(turn_ends(&mut events, &session_id).await, "end_turn");
    assert_eq!(responses(&asked), [json!({"action": "decline"})]);
    assert_eq!(
        response_of(&state, &session_id, &declined.elicitation_id).await,
        Some(decline())
    );

    prompt(&state, &session_id).await;
    let cancelled = next_elicitation(&mut events).await;
    respond(&state, &cancelled.elicitation_id, cancel())
        .await
        .expect("a client may cancel");
    turn_ends(&mut events, &session_id).await;
    assert_eq!(
        responses(&asked),
        [json!({"action": "decline"}), json!({"action": "cancel"})]
    );
    assert_eq!(
        response_of(&state, &session_id, &cancelled.elicitation_id).await,
        Some(cancel())
    );
}

#[tokio::test]
async fn the_agent_abandoning_the_request_withdraws_it() {
    let (state, mut events, asked) = eliciting_daemon(ElicitationShape::Abandoning);
    let session_id = new_session(&state).await;
    prompt(&state, &session_id).await;

    let raised = next_elicitation(&mut events).await;
    let first = next_event(&mut events, |event| match event {
        Event::ElicitationResolved(params) => Some(Ok(params)),
        Event::StateUpdate(params)
            if params.session_id == session_id && params.stop_reason.is_some() =>
        {
            Some(Err(params))
        }
        _ => None,
    })
    .await;
    let resolved = first.expect("resolved by the agent's cancel, before its turn ended");
    assert_eq!(resolved.elicitation_id, raised.elicitation_id);
    assert_eq!(resolved.response, cancel());

    let refused = respond(&state, &raised.elicitation_id, decline())
        .await
        .expect_err("a withdrawn elicitation is not answerable");
    assert_eq!(refused.code, error_code::UNKNOWN_ELICITATION);

    let mut resolved_again = 0;
    next_event(&mut events, |event| match event {
        Event::ElicitationResolved(params) if params.elicitation_id == raised.elicitation_id => {
            resolved_again += 1;
            None
        }
        Event::StateUpdate(params)
            if params.session_id == session_id && params.stop_reason.is_some() =>
        {
            Some(())
        }
        _ => None,
    })
    .await;
    assert_eq!(
        resolved_again, 0,
        "resolved exactly once, not again by the turn-end sweep"
    );
    assert_eq!(responses(&asked), [] as [serde_json::Value; 0]);
    assert_eq!(
        response_of(&state, &session_id, &raised.elicitation_id).await,
        Some(cancel())
    );
}

#[tokio::test]
async fn the_second_answer_is_unknown() {
    let (state, mut events, _asked) = eliciting_daemon(ElicitationShape::Claude);
    let session_id = new_session(&state).await;
    prompt(&state, &session_id).await;
    let raised = next_elicitation(&mut events).await;

    let (first, second) = tokio::join!(
        respond(&state, &raised.elicitation_id, decline()),
        respond(
            &state,
            &raised.elicitation_id,
            accept(json!({"question_0": "SQLite"}))
        ),
    );
    let (won, lost) = match (first, second) {
        (Ok(won), Err(lost)) | (Err(lost), Ok(won)) => (won, lost),
        other => panic!("exactly one answer wins: {other:?}"),
    };
    assert_eq!(won, json!({}));
    assert_eq!(lost.code, error_code::UNKNOWN_ELICITATION);
}

#[tokio::test]
async fn cancelling_the_turn_withdraws_the_elicitation() {
    let (state, mut events, asked) = eliciting_daemon(ElicitationShape::Claude);
    let session_id = new_session(&state).await;
    prompt(&state, &session_id).await;
    let raised = next_elicitation(&mut events).await;

    uniji_daemon::ipc::cancel_session(
        uniji_protocol::prompt::CancelSessionNotification::new(session_id.clone()),
        &state,
    )
    .await
    .expect("a running turn may be cancelled");

    let resolved = next_resolved(&mut events).await;
    assert_eq!(resolved.elicitation_id, raised.elicitation_id);
    assert_eq!(resolved.response, cancel());
    turn_ends(&mut events, &session_id).await;
    assert_eq!(responses(&asked), [json!({"action": "cancel"})]);
}

#[tokio::test]
async fn reopening_seeds_the_pending_elicitation_and_reads_blocked() {
    let (state, mut events, asked) = eliciting_daemon(ElicitationShape::Claude);
    let session_id = new_session(&state).await;
    prompt(&state, &session_id).await;
    let raised = next_elicitation(&mut events).await;

    let opened: OpenSessionResponse = serde_json::from_value(
        handle_request(
            ClientRequest::OpenSession(OpenSessionRequest {
                session_id: session_id.clone(),
                limit: None,
            }),
            &state,
        )
        .await
        .expect("the session opens"),
    )
    .expect("decodes");
    assert_eq!(opened.pending_elicitations, std::slice::from_ref(&raised));

    let listed: ListSessionsResponse = serde_json::from_value(
        handle_request(
            ClientRequest::ListSessions(uniji_protocol::session::ListSessionsRequest::default()),
            &state,
        )
        .await
        .expect("sessions list"),
    )
    .expect("decodes");
    let row = listed
        .sessions
        .iter()
        .find(|row| row.id == session_id)
        .expect("the session is listed");
    assert_eq!(*row.status(), SessionState::RequiresAction);

    respond(
        &state,
        &opened.pending_elicitations[0].elicitation_id,
        decline(),
    )
    .await
    .expect("answerable off the reopened session");
    turn_ends(&mut events, &session_id).await;
    assert_eq!(responses(&asked), [json!({"action": "decline"})]);
}

/// The reason each refusal carried.
fn refusals(asked: &ElicitationLog) -> Vec<(i64, Option<Value>)> {
    asked
        .refusals()
        .into_iter()
        .map(|error| (i64::from(i32::from(error.code)), error.data))
        .collect()
}

#[tokio::test]
async fn an_unrepresentable_form_is_refused_invalid_params_without_a_push() {
    let (state, mut events, asked) = eliciting_daemon(ElicitationShape::Unrepresentable);
    let session_id = new_session(&state).await;
    prompt(&state, &session_id).await;

    assert_eq!(
        raised_before_turn_end(&mut events, &session_id).await,
        None,
        "nothing is raised for a form the daemon cannot show"
    );
    assert_eq!(responses(&asked), [] as [Value; 0]);
    assert_eq!(
        refusals(&asked),
        [(
            error_code::INVALID_PARAMS,
            Some(json!("the form cannot be shown: property `where`"))
        )]
    );
    assert_eq!(
        elicitation_entries(&state, &session_id).await,
        [] as [uniji_protocol::entry::ElicitationBody; 0]
    );
}

#[tokio::test]
async fn a_dangling_companion_is_refused_invalid_params_unraised() {
    let (state, mut events, asked) = eliciting_daemon(ElicitationShape::DanglingCompanion);
    let session_id = new_session(&state).await;
    prompt(&state, &session_id).await;

    assert_eq!(
        raised_before_turn_end(&mut events, &session_id).await,
        None,
        "a companion naming no property is not raised"
    );
    assert_eq!(responses(&asked), [] as [Value; 0]);
    assert_eq!(
        refusals(&asked),
        [(
            error_code::INVALID_PARAMS,
            Some(json!(
                "the form cannot be shown: property `question_9_custom`"
            ))
        )]
    );
    assert_eq!(
        elicitation_entries(&state, &session_id).await,
        [] as [uniji_protocol::entry::ElicitationBody; 0]
    );
}

/// The elicitation protocol page, § URL mode: raised as a form is, answered with no content, and
/// the agent's `elicitation/complete` goes out under the daemon's id.
#[tokio::test]
async fn a_url_elicitation_is_raised_answered_and_completed_under_the_daemons_id() {
    let (state, mut events, asked) = eliciting_daemon(ElicitationShape::Url);
    let session_id = new_session(&state).await;
    prompt(&state, &session_id).await;

    let raised = next_elicitation(&mut events).await;
    assert_eq!(raised.mode, RaisedMode::Url);
    assert_eq!(raised.url.as_deref(), Some("https://example.com/sign-in"));
    assert_ne!(
        raised.elicitation_id.to_string(),
        "url-1",
        "the daemon's id, not the agent's"
    );
    let wire = serde_json::to_value(&raised).expect("serializes");
    assert!(
        wire.get("requestedSchema").is_none(),
        "a page asks no form: {wire}"
    );

    assert_eq!(
        respond(&state, &raised.elicitation_id, accept(json!({"code": "x"})))
            .await
            .map_err(|error| error.code),
        Err(error_code::INVALID_PARAMS),
        "a page takes no content"
    );
    assert_eq!(
        respond(&state, &raised.elicitation_id, accept(json!({})))
            .await
            .map_err(|error| error.code),
        Err(error_code::INVALID_PARAMS),
        "not even an empty content"
    );
    respond(
        &state,
        &raised.elicitation_id,
        response(json!({"action": "accept"})),
    )
    .await
    .expect("accepted");

    let completed = next_event(&mut events, |event| match event {
        Event::ElicitationComplete(completed) => Some(completed),
        _ => None,
    })
    .await;
    assert_eq!(
        completed,
        ElicitationCompleteNotification {
            session_id: session_id.clone(),
            elicitation_id: raised.elicitation_id.clone(),
        }
    );
    assert_eq!(responses(&asked), [json!({"action": "accept"})]);
    let [entry] = elicitation_entries(&state, &session_id)
        .await
        .try_into()
        .expect("one entry");
    assert_eq!(entry.mode, RaisedMode::Url);
    assert_eq!(entry.url.as_deref(), Some("https://example.com/sign-in"));
}

#[tokio::test]
async fn a_request_scoped_form_is_refused_invalid_params_unraised() {
    let (state, mut events, asked) = eliciting_daemon(ElicitationShape::RequestScoped);
    let session_id = new_session(&state).await;
    prompt(&state, &session_id).await;

    assert_eq!(raised_before_turn_end(&mut events, &session_id).await, None);
    assert_eq!(responses(&asked), [] as [Value; 0]);
    assert_eq!(
        refusals(&asked),
        [(
            error_code::INVALID_PARAMS,
            Some(json!(
                "elicitation scoped by `requestId` is not supported; only a session's is"
            ))
        )]
    );
}

#[tokio::test]
async fn unknown_option_is_invalid_params() {
    let (state, mut events, asked) = eliciting_daemon(ElicitationShape::Claude);
    let session_id = new_session(&state).await;
    prompt(&state, &session_id).await;
    let raised = next_elicitation(&mut events).await;

    for content in [
        json!({"question_0": "MySQL"}),
        json!({"question_9": "Postgres"}),
        json!({"question_0": ["Postgres", "SQLite"]}),
        json!({"question_1": "Redis, not Memcached"}),
        json!({"question_1": ["Memcached"]}),
    ] {
        let refused = respond(&state, &raised.elicitation_id, accept(content.clone()))
            .await
            .expect_err("refused");
        assert_eq!(refused.code, error_code::INVALID_PARAMS, "{content}");
    }
    assert_eq!(responses(&asked), [] as [serde_json::Value; 0]);

    respond(
        &state,
        &raised.elicitation_id,
        accept(json!({"question_0": "SQLite"})),
    )
    .await
    .expect("still pending after the refusals");
    turn_ends(&mut events, &session_id).await;
    assert_eq!(
        responses(&asked),
        [json!({"action": "accept", "content": {"question_0": "SQLite"}})]
    );
}

#[tokio::test]
async fn an_unknown_action_is_relayed_and_resolves() {
    let (state, mut events, asked) = eliciting_daemon(ElicitationShape::Claude);
    let session_id = new_session(&state).await;
    prompt(&state, &session_id).await;
    let raised = next_elicitation(&mut events).await;
    let sent = json!({"action": "defer", "until": "later", "_meta": {"vendor": 1}});

    respond(&state, &raised.elicitation_id, response(sent.clone()))
        .await
        .expect("an action the daemon does not know is relayed");
    turn_ends(&mut events, &session_id).await;

    assert_eq!(responses(&asked), std::slice::from_ref(&sent));
    assert_eq!(
        response_of(&state, &session_id, &raised.elicitation_id).await,
        Some(response(sent))
    );
    let again = respond(&state, &raised.elicitation_id, decline())
        .await
        .expect_err("resolved");
    assert_eq!(again.code, error_code::UNKNOWN_ELICITATION);
}

/// Where in the event stream an elicitation's resolution and its entry's
/// update fell, read until the turn ends.
async fn resolution_and_entry_update(
    state: &Arc<SharedState>,
    events: &mut broadcast::Receiver<SequencedEvent>,
    session_id: &str,
    elicitation_id: &ElicitationId,
) -> (Vec<(usize, CreateElicitationResponse)>, Option<usize>) {
    let mut seen = Vec::new();
    next_event(events, |event| {
        let ended = matches!(&event, Event::StateUpdate(params)
            if params.session_id == session_id && params.stop_reason.is_some());
        seen.push(event);
        ended.then_some(())
    })
    .await;
    let transcript = state
        .sessions
        .lock()
        .await
        .get(session_id)
        .expect("the session")
        .transcript
        .clone();
    let entry_id = transcript
        .lock()
        .await
        .iter()
        .find_map(|entry| match &entry.body {
            EntryBody::Elicitation(body) if &body.elicitation_id == elicitation_id => {
                Some(entry.id)
            }
            _ => None,
        })
        .expect("the elicitation is recorded");
    let resolved = seen
        .iter()
        .enumerate()
        .filter_map(|(at, event)| match event {
            Event::ElicitationResolved(params) if &params.elicitation_id == elicitation_id => {
                Some((at, params.response.clone()))
            }
            _ => None,
        })
        .collect();
    let updated = seen.iter().position(
        |event| matches!(event, Event::TranscriptUpdate(params) if params.entry_id == entry_id),
    );
    (resolved, updated)
}

/// The protocol's elicitation page § The elicitation entry: a client never sees
/// the entry answered while the elicitation still reads pending.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_resolution_is_published_before_the_entry_takes_the_response() {
    let (state, mut events, _asked) = eliciting_daemon(ElicitationShape::Claude);
    let session_id = new_session(&state).await;
    prompt(&state, &session_id).await;
    let raised = next_elicitation(&mut events).await;

    respond(&state, &raised.elicitation_id, decline())
        .await
        .expect("a client may answer");

    let (resolved, updated) =
        resolution_and_entry_update(&state, &mut events, &session_id, &raised.elicitation_id).await;
    let updated = updated.expect("the entry takes the response");
    assert_eq!(resolved.len(), 1, "resolved once");
    assert!(
        resolved[0].0 < updated,
        "resolved at {resolved:?}, entry updated at {updated}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelling_publishes_the_resolution_before_the_entry_update() {
    let (state, mut events, _asked) = eliciting_daemon(ElicitationShape::Claude);
    let session_id = new_session(&state).await;
    prompt(&state, &session_id).await;
    let raised = next_elicitation(&mut events).await;

    uniji_daemon::ipc::cancel_session(
        uniji_protocol::prompt::CancelSessionNotification::new(session_id.clone()),
        &state,
    )
    .await
    .expect("a running turn may be cancelled");

    let (resolved, updated) =
        resolution_and_entry_update(&state, &mut events, &session_id, &raised.elicitation_id).await;
    let updated = updated.expect("the entry takes the cancel");
    assert_eq!(resolved.len(), 1, "resolved once");
    assert!(
        resolved[0].0 < updated,
        "resolved at {resolved:?}, entry updated at {updated}"
    );
    assert_eq!(
        response_of(&state, &session_id, &raised.elicitation_id).await,
        Some(cancel())
    );
}

/// The agent withdraws while a client answers: one resolution, and it is what
/// the entry records.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_answer_racing_the_agents_cancel_resolves_once_as_recorded() {
    let (state, mut events, _asked) = eliciting_daemon(ElicitationShape::Abandoning);
    let session_id = new_session(&state).await;
    prompt(&state, &session_id).await;
    let raised = next_elicitation(&mut events).await;

    let _ = respond(&state, &raised.elicitation_id, decline()).await;

    let (resolved, _) =
        resolution_and_entry_update(&state, &mut events, &session_id, &raised.elicitation_id).await;
    assert_eq!(resolved.len(), 1, "resolved once");
    assert_eq!(
        response_of(&state, &session_id, &raised.elicitation_id).await,
        Some(resolved[0].1.clone()),
        "the entry records what was announced"
    );
}

async fn settled_entries(
    state: &Arc<SharedState>,
    session_id: &str,
    count: usize,
) -> Vec<ElicitationBody> {
    tokio::time::timeout(SOON, async {
        loop {
            let settled: Vec<ElicitationBody> = elicitation_entries(state, session_id)
                .await
                .into_iter()
                .filter(|body| body.response.is_some())
                .collect();
            if settled.len() >= count {
                return settled;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("every entry records how it ended")
}

/// The protocol's elicitation page § The elicitation entry: an elicitation
/// resolves however it resolves, and its adapter exiting is one way.
#[tokio::test]
async fn an_elicitation_pending_when_its_adapter_exits_is_recorded_cancelled() {
    let (state, mut events) = harness(vec![(
        "claude".to_string(),
        exiting_eliciting_runner("acp", ElicitationLog::new()),
    )]);
    let session_id = new_session(&state).await;
    prompt(&state, &session_id).await;
    let first = next_elicitation(&mut events).await;
    let second = next_elicitation(&mut events).await;
    assert_ne!(first.elicitation_id, second.elicitation_id);

    let settled = settled_entries(&state, &session_id, 2).await;
    assert_eq!(settled.len(), 2);
    for body in settled {
        assert_eq!(body.response, Some(cancel()));
        assert!(body.decided_at.is_some());
    }
}

#[tokio::test]
async fn a_lease_dropped_after_an_answer_records_that_answer() {
    let (state, _events, _asked) = eliciting_daemon(ElicitationShape::Claude);
    let session_id = new_session(&state).await;
    let transcript = state
        .sessions
        .lock()
        .await
        .get(&session_id)
        .expect("the session")
        .transcript
        .clone();
    let (params, _answer) = state.asks.elicitations.register(
        None,
        session_id.clone(),
        Asked {
            tool_call_id: None,
            message: "Which?".to_string(),
            requested_schema: uniji_protocol::elicitation::ElicitationSchema::new(),
            url: None,
            deadline_at: None,
            meta: None,
        },
        AskScope::Turn,
        |_| Ok(()),
    );
    let pending = ElicitationBody {
        elicitation_id: params.elicitation_id.clone(),
        tool_call_id: None,
        message: "Which?".to_string(),
        requested_schema: uniji_protocol::elicitation::ElicitationSchema::new(),
        url: None,
        response: None,
        requested_at: 1,
        decided_at: None,
        meta: None,
        mode: params.mode,
    };
    let held = pending.clone();
    let entry_id = record_entry(&state, &session_id, &transcript, move |_| {
        EntryBody::Elicitation(held)
    })
    .await;
    let lease = Lease::<Elicitation>::new(
        state.clone(),
        params.elicitation_id.to_string(),
        Some(Recorded {
            session_id: session_id.clone(),
            transcript,
            entry_id,
            pending,
        }),
    );
    respond(&state, &params.elicitation_id, decline())
        .await
        .expect("a client may answer");

    drop(lease);

    let settled = settled_entries(&state, &session_id, 1).await;
    assert_eq!(settled[0].response, Some(decline()));
}

/// An elicitation pending when the daemon stopped restores as cancelled.
#[tokio::test]
async fn a_pending_elicitation_restores_cancelled() {
    let dir = tempfile::tempdir().expect("temp dir");
    let (session_id, requested_at) = {
        let (state, mut events) = harness_at(
            dir.path().to_path_buf(),
            vec![(
                "claude".to_string(),
                eliciting_stub_runner(
                    "acp",
                    ElicitationLog::new(),
                    ElicitationShape::Claude,
                    Duration::ZERO,
                ),
            )],
        );
        let session_id = new_session(&state).await;
        prompt(&state, &session_id).await;
        next_elicitation(&mut events).await;
        let requested_at = elicitation_entries(&state, &session_id).await[0].requested_at;
        (session_id, requested_at)
    };

    let restored = restore(dir.path()).await;
    let transcript = restored
        .sessions
        .get(&session_id)
        .expect("the session restores")
        .transcript
        .lock()
        .await
        .clone();
    let bodies: Vec<ElicitationBody> = transcript
        .iter()
        .filter_map(|entry| match &entry.body {
            EntryBody::Elicitation(body) => Some(body.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(bodies.len(), 1);
    assert_eq!(bodies[0].response, Some(cancel()));
    assert_eq!(bodies[0].requested_at, requested_at);
    assert_eq!(bodies[0].decided_at, None);
}

/// A client reads whether an ask is settled off the entry its id names, so a restored
/// session's next one must not take an answered one's.
#[tokio::test]
async fn a_restored_session_asks_again_under_an_id_of_its_own() {
    let dir = tempfile::tempdir().expect("temp dir");
    let daemon = || {
        let runner = eliciting_stub_runner(
            "acp",
            ElicitationLog::new(),
            ElicitationShape::Claude,
            Duration::ZERO,
        );
        harness_at(
            dir.path().to_path_buf(),
            vec![("claude".to_string(), runner)],
        )
    };
    let (session_id, answered) = {
        let (state, mut events) = daemon();
        let session_id = new_session(&state).await;
        prompt(&state, &session_id).await;
        let asked = next_elicitation(&mut events).await.elicitation_id;
        respond(&state, &asked, decline())
            .await
            .expect("a client may answer");
        turn_ends(&mut events, &session_id).await;
        (session_id, asked)
    };

    let (state, mut events) = daemon();
    let restored = restore(dir.path()).await;
    state.sessions.lock().await.extend(restored.sessions);
    prompt(&state, &session_id).await;
    let again = next_elicitation(&mut events).await.elicitation_id;

    assert_ne!(again, answered);
    let responses: Vec<_> = elicitation_entries(&state, &session_id)
        .await
        .into_iter()
        .map(|entry| (entry.elicitation_id, entry.response))
        .collect();
    assert_eq!(responses, [(answered, Some(decline())), (again, None)]);
}

/// `docs/protocol/elicitation.md` § Asking every connection: a connection where the session is
/// active is sent `elicitation/create`, and its response answers the agent.
#[tokio::test]
async fn an_elicitation_is_asked_as_acps_request_and_answered_by_its_response() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use uniji_daemon::transport::{ByteLines, ByteSink};
    use uniji_protocol::initialize::{Implementation, InitializeRequest, InitializeRequestExt};

    let (state, mut events, asked) = eliciting_daemon(ElicitationShape::Claude);
    let session_id = new_session(&state).await;
    let (client, server) = tokio::io::duplex(1 << 20);
    let (read, write) = tokio::io::split(server);
    tokio::spawn(ipc_serve(
        state.clone(),
        ByteLines::new(read),
        ByteSink(write),
    ));
    let (read, mut write) = tokio::io::split(client);
    let mut lines = BufReader::new(read).lines();
    let initialize = InitializeRequest::uniji_client(Implementation::new("uniji-test", "0.0.0"));
    for frame in [
        json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": initialize}),
        json!({"jsonrpc": "2.0", "id": 2, "method": "session/resume",
            "params": {"sessionId": session_id}}),
    ] {
        write
            .write_all(format!("{frame}\n").as_bytes())
            .await
            .expect("writes");
    }
    prompt(&state, &session_id).await;
    let raised = next_elicitation(&mut events).await;
    let request = tokio::time::timeout(SOON, async {
        loop {
            let line = lines.next_line().await.expect("reads").expect("open");
            let frame: Value = serde_json::from_str(&line).expect("json");
            if frame["method"] == "elicitation/create" {
                return frame;
            }
        }
    })
    .await
    .expect("asked");
    assert_eq!(request["params"]["mode"], "form");
    assert_eq!(
        request["params"]["_meta"]["sh.uniji/elicitation"]["elicitationId"],
        raised.elicitation_id.0.as_ref()
    );

    let answer = json!({"jsonrpc": "2.0", "id": request["id"], "result": {"action": "decline"}});
    write
        .write_all(format!("{answer}\n").as_bytes())
        .await
        .expect("writes");
    let resolved = next_event(&mut events, |event| match event {
        Event::ElicitationResolved(resolved) => Some(resolved),
        _ => None,
    })
    .await;
    assert_eq!(resolved.elicitation_id, raised.elicitation_id);
    assert_eq!(responses(&asked), [json!({"action": "decline"})]);
}

async fn ipc_serve(
    state: Arc<SharedState>,
    read: uniji_daemon::transport::ByteLines<tokio::io::ReadHalf<tokio::io::DuplexStream>>,
    write: uniji_daemon::transport::ByteSink<tokio::io::WriteHalf<tokio::io::DuplexStream>>,
) {
    let _ = uniji_daemon::ipc::serve_connection(read, write, state).await;
}
