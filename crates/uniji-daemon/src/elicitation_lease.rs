//! The elicitation [`Kind`]: an agent's `elicitation/create`, a form to fill or a page to
//! open.
//!
//! **The daemon never chooses an answer**, as with [`crate::permission`]: a client's
//! response is checked against the form it answers and refused rather than repaired.

use uniji_protocol::entry::{ElicitationBody, EntryBody};
use uniji_protocol::{
    RpcError,
    elicitation::{
        CreateElicitationResponse, ElicitationAction, ElicitationId, ElicitationPropertySchema,
        ElicitationRequestedNotification, ElicitationResolvedNotification, ElicitationSchema, Meta,
        RaisedMode, Unfit, validate, validate_page,
    },
    event::Event,
    session::SessionId,
};

use crate::asks::{AnswerError, Asks, Kind, Registry};

/// What an agent asked, before the registry gives it an id.
#[derive(Debug)]
pub struct Asked {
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

/// An agent asking a person to fill a form or open a page, answered with a response that fits.
#[derive(Debug)]
pub struct Elicitation;

impl Kind for Elicitation {
    type Asked = Asked;
    type Params = ElicitationRequestedNotification;
    type Answer = CreateElicitationResponse;
    type Resolved = ElicitationResolvedNotification;
    type Refusal = Unfit;
    type Body = ElicitationBody;
    const PREFIX: &'static str = "elicitation";

    fn of(asks: &Asks) -> &Registry<Self> {
        &asks.elicitations
    }

    fn params(id: String, session_id: SessionId, asked: Asked) -> Self::Params {
        ElicitationRequestedNotification {
            session_id,
            elicitation_id: ElicitationId::new(id),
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
        }
    }

    fn id(params: &Self::Params) -> String {
        params.elicitation_id.to_string()
    }

    fn session(params: &Self::Params) -> &SessionId {
        &params.session_id
    }

    fn on(params: &Self::Params, session_id: &str) -> Self::Params {
        ElicitationRequestedNotification {
            session_id: session_id.to_string(),
            ..params.clone()
        }
    }

    fn resolved(params: &Self::Params, session_id: &str, answer: &Self::Answer) -> Self::Resolved {
        ElicitationResolvedNotification {
            session_id: session_id.to_string(),
            elicitation_id: params.elicitation_id.clone(),
            response: answer.clone(),
        }
    }

    fn check(params: &Self::Params, answer: &Self::Answer) -> Result<(), Unfit> {
        match params.mode {
            RaisedMode::Url => validate_page(answer),
            _ => validate(&params.requested_schema, answer),
        }
    }

    fn cancelled() -> Self::Answer {
        uniji_server::elicitation::cancelled()
    }

    fn requested_event(params: Self::Params) -> Event {
        Event::ElicitationRequested(params)
    }

    fn resolved_event(resolved: Self::Resolved) -> Event {
        Event::ElicitationResolved(resolved)
    }

    fn decided(pending: ElicitationBody, answer: Self::Answer) -> EntryBody {
        EntryBody::Elicitation(ElicitationBody {
            response: Some(answer),
            decided_at: Some(crate::session_file::now_ms()),
            ..pending
        })
    }

    fn kept(params: &Self::Params, answer: Self::Answer) -> Self::Answer {
        without_secrets(&params.requested_schema, answer)
    }
}

/// A secret answer reaches only the agent: never the session file, a client or a fork.
fn without_secrets(
    schema: &ElicitationSchema,
    mut answer: CreateElicitationResponse,
) -> CreateElicitationResponse {
    if let ElicitationAction::Accept(accepted) = &mut answer.action
        && let Some(content) = &mut accepted.content
    {
        content.retain(|key, _| !schema.properties.get(key).is_some_and(is_secret));
    }
    answer
}

fn is_secret(property: &ElicitationPropertySchema) -> bool {
    let meta = match property {
        ElicitationPropertySchema::String(string) => string.meta.as_ref(),
        ElicitationPropertySchema::Number(number) => number.meta.as_ref(),
        ElicitationPropertySchema::Integer(integer) => integer.meta.as_ref(),
        ElicitationPropertySchema::Boolean(boolean) => boolean.meta.as_ref(),
        ElicitationPropertySchema::Array(multi) => multi.meta.as_ref(),
        _ => None,
    };
    crate::elicitation::codex_meta(meta)
        .and_then(|codex| codex.get("isSecret"))
        .and_then(serde_json::Value::as_bool)
        == Some(true)
}

/// The refusal a client is sent for `error`, answering `elicitation_id`.
pub(crate) fn refusal(
    error: AnswerError<CreateElicitationResponse, Unfit>,
    elicitation_id: &str,
) -> RpcError {
    match error {
        AnswerError::NotPending(response) => {
            RpcError::unknown_elicitation(elicitation_id, response.as_deref())
        }
        AnswerError::Refused(unfit) => unfit.refusal(elicitation_id),
        AnswerError::AgentGone => RpcError::unreachable(format!(
            "the agent that asked elicitation {elicitation_id} is gone"
        )),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::asks::AskScope;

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

    fn asked(meta: Option<Meta>) -> Asked {
        Asked {
            tool_call_id: None,
            message: "Which?".to_string(),
            requested_schema: store(),
            url: None,
            deadline_at: None,
            meta,
        }
    }

    fn pick(value: &str) -> CreateElicitationResponse {
        serde_json::from_value(json!({"action": "accept", "content": {"store": value}}))
            .expect("a response")
    }

    #[tokio::test]
    async fn a_response_that_does_not_fit_is_refused_and_leaves_it_pending() {
        let registry = Registry::<Elicitation>::starting_at(7);
        let (params, receiver) = registry.register(
            None,
            "claude:1:s1".into(),
            asked(None),
            AskScope::Turn,
            |_| Ok(()),
        );
        let id = params.elicitation_id.to_string();
        assert_eq!(id, "claude:1:s1/elicitation-7-1");

        assert!(matches!(
            registry.answer(&id, pick("MySQL"), |_| {}),
            Err(AnswerError::Refused(_))
        ));
        assert!(registry.has_pending_for("claude:1:s1", None));
        assert!(registry.answer(&id, pick("SQLite"), |_| {}).is_ok());
        assert_eq!(receiver.await.expect("woken"), pick("SQLite"));
    }

    #[tokio::test]
    async fn a_secret_answer_reaches_the_agent_and_nothing_else() {
        let registry = Registry::<Elicitation>::default();
        let schema = serde_json::from_value(json!({
            "type": "object",
            "properties": {
                "token": {"type": "string", "_meta": {"codex": {"isSecret": true}}},
                "store": {"type": "string", "_meta": {"codex": {"isSecret": false}}}
            }
        }))
        .expect("a form");
        let (params, receiver) = registry.register(
            None,
            "s1".into(),
            Asked {
                requested_schema: schema,
                ..asked(None)
            },
            AskScope::Turn,
            |_| Ok(()),
        );
        let id = params.elicitation_id.to_string();
        let answer: CreateElicitationResponse = serde_json::from_value(
            json!({"action": "accept", "content": {"token": "hunter2", "store": "SQLite"}}),
        )
        .expect("a response");
        let kept: CreateElicitationResponse =
            serde_json::from_value(json!({"action": "accept", "content": {"store": "SQLite"}}))
                .expect("a response");
        let mut announced = Vec::new();

        registry
            .answer(&id, answer.clone(), |resolved| {
                announced.push(resolved.response);
            })
            .expect("pending");

        assert_eq!(receiver.await.expect("woken"), answer);
        assert_eq!(announced, vec![kept.clone()]);
        assert_eq!(registry.resolution(&id), Some(kept));
    }

    /// The elicitation protocol page, § `_sh.uniji/elicitation/requested`: the push and
    /// what `session/open` lists carry the agent's `_meta`, in form mode.
    #[test]
    fn the_agents_meta_is_raised_in_form_mode() {
        let registry = Registry::<Elicitation>::default();
        let serde_json::Value::Object(meta) = json!({"vendor": 1}) else {
            unreachable!("an object literal");
        };
        let (params, _answer) = registry.register(
            None,
            "s1".into(),
            asked(Some(meta.clone())),
            AskScope::Turn,
            |_| Ok(()),
        );
        assert_eq!(params.mode, RaisedMode::Form);
        assert_eq!(params.meta, Some(meta));
        assert_eq!(registry.pending_for("s1"), vec![params]);
    }
}
