//! An elicitation's transcript entry, from its ask to its response.

use agent_client_protocol::v1::schema as v1;
use tokio::sync::broadcast;
use uniji_protocol::elicitation::{
    CreateElicitationResponse, ElicitationAction, ElicitationId, ElicitationPropertySchema,
    ElicitationRequestedNotification, ElicitationResolvedNotification, ElicitationSchema,
    free_text_for,
};
use uniji_protocol::entry::{ElicitationBody, EntryId};
use uniji_protocol::entry::{EntryBody, TranscriptEntry};
use uniji_protocol::event::Event;

use crate::backend::Emitted;
use crate::sink::TranscriptSink;
use crate::time::now_ms;

/// How an ask nobody answered resolves.
#[must_use]
pub fn cancelled() -> CreateElicitationResponse {
    CreateElicitationResponse::new(ElicitationAction::Cancel)
}

/// An elicitation not raised. ACP has a client answer `-32602` for a mode it did
/// not advertise and for a form it cannot render, never `decline` or `cancel`.
/// <https://agentclientprotocol.com/protocol/v2/elicitation>
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Unraisable {
    /// A mode the server does not advertise.
    Mode(String),
    /// A form no client can be shown, and why.
    Form(String),
    /// A form scoped by `requestId`, which names no session to raise it in.
    RequestScope,
}

impl Unraisable {
    /// For the agent to read.
    #[must_use]
    pub fn reason(&self) -> String {
        match self {
            Self::Mode(mode) => {
                format!("elicitation mode `{mode}` is not supported")
            }
            Self::Form(why) => format!("the form cannot be shown: {why}"),
            Self::RequestScope => {
                "elicitation scoped by `requestId` is not supported; only a session's is"
                    .to_string()
            }
        }
    }

    /// The answer to the agent's request.
    #[must_use]
    pub fn refusal(&self) -> agent_client_protocol::Error {
        agent_client_protocol::Error::invalid_params().data(serde_json::Value::from(self.reason()))
    }
}

/// # Errors
/// Every mode but form, URL included.
pub fn form_mode(mode: &v1::ElicitationMode) -> Result<&v1::ElicitationFormMode, Unraisable> {
    match mode {
        v1::ElicitationMode::Form(form) => Ok(form),
        v1::ElicitationMode::Url(_) => Err(Unraisable::Mode("url".to_string())),
        v1::ElicitationMode::Other(other) => Err(Unraisable::Mode(other.mode.clone())),
        _ => Err(Unraisable::Mode("unknown".to_string())),
    }
}

/// The unanswered transcript entry for an ask, requested at `at`.
#[must_use]
pub fn asked(params: &ElicitationRequestedNotification, at: u64) -> EntryBody {
    EntryBody::Elicitation(ElicitationBody {
        elicitation_id: params.elicitation_id.clone(),
        tool_call_id: params.tool_call_id.clone(),
        mode: params.mode,
        message: params.message.clone(),
        requested_schema: params.requested_schema.clone(),
        url: params.url.clone(),
        meta: params.meta.clone(),
        response: None,
        requested_at: at,
        decided_at: None,
    })
}

/// The answered body for `entry`, if it is the ask `elicitation_id` names; a picker
/// for a newest-first search of the transcript.
#[must_use]
pub fn decided(
    entry: &TranscriptEntry,
    elicitation_id: &ElicitationId,
    response: &CreateElicitationResponse,
    at: u64,
) -> Option<(EntryId, EntryBody)> {
    let EntryBody::Elicitation(body) = &entry.body else {
        return None;
    };
    (body.elicitation_id == *elicitation_id).then(|| {
        let decided = ElicitationBody {
            response: Some(response.clone()),
            decided_at: Some(at),
            ..body.clone()
        };
        (entry.id, EntryBody::Elicitation(decided))
    })
}

/// Records the ask in the transcript, has `hold` hold it as pending, and tells subscribers, in
/// that order: a client may answer as soon as it is told.
pub async fn raise<S: TranscriptSink>(
    sink: &S,
    events: &broadcast::Sender<Emitted>,
    request: &ElicitationRequestedNotification,
    hold: impl FnOnce(),
) {
    let body = asked(request, now_ms());
    sink.record(move |_| body).await;
    hold();
    let _ = events.send((Event::ElicitationRequested(request.clone()), None));
}

/// Tells subscribers the ask resolved, whoever answered it. Called once the agent has accepted
/// the answer, and before [`decide`].
pub(crate) fn announce(
    events: &broadcast::Sender<Emitted>,
    request: &ElicitationRequestedNotification,
    response: &CreateElicitationResponse,
) {
    let _ = events.send((
        Event::ElicitationResolved(ElicitationResolvedNotification {
            session_id: request.session_id.clone(),
            elicitation_id: request.elicitation_id.clone(),
            response: response.clone(),
        }),
        None,
    ));
}

/// Answers the entry of an ask [`announce`] resolved.
pub(crate) async fn decide<S: TranscriptSink>(
    sink: &S,
    request: &ElicitationRequestedNotification,
    response: &CreateElicitationResponse,
) {
    let at = now_ms();
    let held = sink
        .find_held(|entry| decided(entry, &request.elicitation_id, response, at))
        .await;
    if let Some((entry_id, body)) = held {
        sink.update(entry_id, body).await;
    }
}

/// Whether the answer to `key` is a secret: codex marked its property so, or the choice it is the
/// typed answer of. Such an answer reaches the agent alone: it is recorded nowhere, and a client
/// keeps it off the screen.
#[must_use]
pub fn is_secret(schema: &ElicitationSchema, key: &str) -> bool {
    let Some(property) = schema.properties.get(key) else {
        return false;
    };
    let choice = free_text_for(property).and_then(|choice| schema.properties.get(choice));
    marked_secret(property) || choice.is_some_and(marked_secret)
}

fn marked_secret(property: &ElicitationPropertySchema) -> bool {
    let meta = match property {
        ElicitationPropertySchema::String(string) => string.meta.as_ref(),
        ElicitationPropertySchema::Number(number) => number.meta.as_ref(),
        ElicitationPropertySchema::Integer(integer) => integer.meta.as_ref(),
        ElicitationPropertySchema::Boolean(boolean) => boolean.meta.as_ref(),
        ElicitationPropertySchema::Array(multi) => multi.meta.as_ref(),
        _ => None,
    };
    meta.and_then(|meta| meta.get("codex")?.get("isSecret")?.as_bool()) == Some(true)
}

#[cfg(test)]
mod tests {
    use tokio::sync::{Mutex, broadcast};
    use uniji_protocol::elicitation::RaisedMode;

    use super::*;
    use crate::transcript::{Sink, Transcript};

    fn request() -> ElicitationRequestedNotification {
        ElicitationRequestedNotification {
            session_id: "s1".into(),
            elicitation_id: ElicitationId::new("e1"),
            tool_call_id: None,
            mode: RaisedMode::Form,
            message: "Which colour?".into(),
            requested_schema: ElicitationSchema::new(),
            url: None,
            deadline_at: None,
            meta: None,
        }
    }

    fn mode_of(params: serde_json::Value) -> v1::ElicitationMode {
        serde_json::from_value(params).expect("an elicitation mode")
    }

    #[test]
    fn only_form_mode_is_raised() {
        let form = mode_of(serde_json::json!({"mode": "form", "sessionId": "s1",
            "requestedSchema": {"type": "object", "properties": {}}}));
        assert!(form_mode(&form).is_ok());

        let url = mode_of(serde_json::json!({"mode": "url", "sessionId": "s1",
            "elicitationId": "e1", "url": "https://example.com"}));
        assert_eq!(form_mode(&url), Err(Unraisable::Mode("url".into())));

        let custom = mode_of(serde_json::json!({"mode": "_custom", "sessionId": "s1"}));
        assert_eq!(form_mode(&custom), Err(Unraisable::Mode("_custom".into())));
    }

    #[test]
    fn an_unraisable_elicitation_is_refused_invalid_params_with_its_reason() {
        let refusal = Unraisable::Mode("url".into()).refusal();
        assert_eq!(
            refusal.code,
            agent_client_protocol::Error::invalid_params().code
        );
        assert_eq!(
            refusal.data,
            Some(serde_json::json!("elicitation mode `url` is not supported"))
        );
    }

    #[test]
    fn a_typed_answer_is_a_secret_by_its_own_mark_or_its_choices() {
        let secret = serde_json::json!({"codex": {"isSecret": true}});
        let typed_for = |choice: &str| serde_json::json!({"freeTextFor": choice});
        let schema: ElicitationSchema = serde_json::from_value(serde_json::json!({
            "type": "object",
            "properties": {
                "key": {"type": "string", "enum": ["none"], "_meta": secret},
                "key_note": {"type": "string", "_meta": {"sh.uniji/property": typed_for("key")}},
                "store": {"type": "string", "enum": ["pg"]},
                "store_note": {"type": "string", "_meta": {
                    "sh.uniji/property": typed_for("store"), "codex": {"isSecret": true}}},
                "region": {"type": "string", "enum": ["eu"]},
                "region_note": {"type": "string",
                    "_meta": {"sh.uniji/property": typed_for("region")}},
            }
        }))
        .expect("a form");
        let secrets: Vec<&str> = schema
            .properties
            .keys()
            .map(String::as_str)
            .filter(|key| is_secret(&schema, key))
            .collect();
        assert_eq!(secrets, ["key", "key_note", "store_note"]);
        assert!(!is_secret(&schema, "absent"));
    }

    #[tokio::test]
    async fn a_raised_elicitation_is_an_entry_and_an_event_until_it_is_answered() {
        let transcript = Mutex::new(Transcript::<()>::default());
        let (events, mut heard) = broadcast::channel(16);
        let sink = Sink::now("s1", &transcript, &events);

        raise(&sink, &events, &request(), || {
            assert!(matches!(
                heard.try_recv(),
                Ok((Event::TranscriptEntry(_), _))
            ));
            assert!(heard.try_recv().is_err(), "held before it is published");
        })
        .await;
        let response = CreateElicitationResponse::new(ElicitationAction::Decline);
        announce(&events, &request(), &response);
        decide(&sink, &request(), &response).await;

        let held = transcript.lock().await;
        let [entry] = held.entries() else {
            panic!("expected one entry, got {:?}", held.entries());
        };
        assert!(matches!(
            &entry.body,
            EntryBody::Elicitation(body)
                if body.response == Some(response.clone()) && body.decided_at.is_some()
        ));
        drop(held);
        let mut kinds = Vec::new();
        while let Ok((event, _)) = heard.try_recv() {
            kinds.push(match event {
                Event::ElicitationRequested(_) => "requested",
                Event::ElicitationResolved(_) => "resolved",
                _ => "other",
            });
        }
        assert_eq!(kinds, ["requested", "resolved", "other"]);
    }
}
