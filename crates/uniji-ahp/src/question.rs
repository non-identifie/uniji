//! An AHP input request as the form a client fills in, and the form's answer as the request's
//! completion.

use std::collections::HashMap;

use ahp_types::actions::ChatInputCompletedAction;
use ahp_types::state::{
    ChatInputAnswer, ChatInputQuestion, ChatInputRequest, ChatInputResponseKind,
};
use serde_json::{Map, Value, json};
use uniji_protocol::elicitation::{
    CreateElicitationResponse, ElicitationPropertySchema, ElicitationRequestedNotification,
    EnumOption, StringPropertySchema,
};
use uniji_server::form::{Form, choice};

/// What an answer needs to reach the host: the request it completes and how each question is
/// answered.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Question {
    pub elicitation_id: String,
    pub request_id: String,
    fields: Vec<Field>,
}

#[derive(Debug, Clone, PartialEq)]
struct Field {
    id: String,
    kind: Kind,
    /// The key of its "type your own" field.
    other: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Kind {
    Text,
    Number,
    Boolean,
    Selected,
    SelectedMany,
}

/// The form `request` asks, in `chat`; a question of a kind AHP added after this build is left out.
pub(crate) fn raised(
    session_id: &str,
    chat: &str,
    request: &ChatInputRequest,
) -> Option<(Question, ElicitationRequestedNotification)> {
    let mut asked = Vec::new();
    for question in request.questions.iter().flatten() {
        let Some(property) = property(question) else {
            tracing::warn!(chat, "left an input question unraised: its kind is unknown");
            continue;
        };
        asked.push((question_required(question), property));
    }
    let mut form = Form::new(asked.iter().map(|(_, asked)| asked.id.as_str()));
    let mut fields = Vec::new();
    for (required, asked) in asked {
        let property: ElicitationPropertySchema = serde_json::from_value(asked.form)
            .inspect_err(|error| tracing::warn!(chat, %error, "left an input request unraised"))
            .ok()?;
        form.ask(&asked.id, property, required);
        let other = asked
            .free_text
            .then(|| form.offer_free_text(&asked.id, own_words()));
        fields.push(Field {
            id: asked.id,
            kind: asked.kind,
            other,
        });
    }
    let mut schema = form.finish();
    // A request with no question is a URL to open, and an empty schema would be left off the wire.
    schema.required.get_or_insert_with(Vec::new);
    let message = request
        .message
        .clone()
        .or_else(|| {
            request
                .questions
                .iter()
                .flatten()
                .find_map(question_message)
        })
        .unwrap_or_else(|| "The agent asks".to_string());
    let message = match &request.url {
        Some(url) => format!("{message}\n\n{url}"),
        None => message,
    };
    let elicitation_id =
        uniji_server::question_id::of(session_id, &format!("{chat}#{}", request.id));
    let notification = serde_json::from_value(json!({
        "sessionId": session_id,
        "elicitationId": elicitation_id,
        "mode": "form",
        "message": message,
        "requestedSchema": schema,
    }))
    .inspect_err(|error| tracing::warn!(chat, %error, "left an input request unraised"))
    .ok()?;
    Some((
        Question {
            elicitation_id,
            request_id: request.id.clone(),
            fields,
        },
        notification,
    ))
}

/// The completion that answers `question` with `response`.
pub(crate) fn completion(
    question: &Question,
    response: &CreateElicitationResponse,
) -> ChatInputCompletedAction {
    let response = serde_json::to_value(response).unwrap_or_default();
    let kind = match response["action"].as_str() {
        Some("accept") => ChatInputResponseKind::Accept,
        Some("decline") => ChatInputResponseKind::Decline,
        _ => ChatInputResponseKind::Cancel,
    };
    let answers = (kind == ChatInputResponseKind::Accept).then(|| {
        let content = &response["content"];
        question
            .fields
            .iter()
            .filter_map(|field| {
                let other = field
                    .other
                    .as_ref()
                    .and_then(|other| content[other].as_str())
                    .filter(|text| !text.is_empty());
                let answered = answer(field.kind, &content[&field.id], other)?;
                serde_json::from_value::<ChatInputAnswer>(answered)
                    .ok()
                    .map(|answered| (field.id.clone(), answered))
            })
            .collect::<HashMap<_, _>>()
    });
    ChatInputCompletedAction {
        request_id: question.request_id.clone(),
        response: kind,
        answers,
    }
}

/// How a request completed elsewhere reads as the form's answer.
pub(crate) fn response(
    question: &Question,
    kind: Option<&ChatInputResponseKind>,
    answers: Option<&HashMap<String, ChatInputAnswer>>,
) -> CreateElicitationResponse {
    let action = match kind {
        Some(ChatInputResponseKind::Accept) => "accept",
        Some(ChatInputResponseKind::Decline) => "decline",
        _ => "cancel",
    };
    let mut response = json!({ "action": action });
    if action == "accept" {
        let content: Map<String, Value> = answers
            .into_iter()
            .flatten()
            .filter_map(|(id, answer)| {
                let answer = serde_json::to_value(answer).ok()?;
                let other = question
                    .fields
                    .iter()
                    .find(|field| field.id == *id)
                    .and_then(|field| field.other.as_deref());
                (answer["state"] == "submitted").then(|| content_of(id, other, &answer["value"]))
            })
            .flatten()
            .collect();
        response["content"] = Value::Object(content);
    }
    serde_json::from_value(response).unwrap_or_else(|_| uniji_server::elicitation::cancelled())
}

/// A submitted answer as the form's fields: typed text goes back to its companion field, and
/// out of the choices it was recorded among.
fn content_of(id: &str, other: Option<&str>, submitted: &Value) -> Vec<(String, Value)> {
    let mut value = submitted["value"].clone();
    let Some((other, typed)) = other.zip(submitted["freeformValues"][0].as_str()) else {
        return vec![(id.to_string(), value)];
    };
    if let Some(chosen) = value.as_array_mut() {
        chosen.retain(|choice| choice.as_str() != Some(typed));
    }
    let mut content = Vec::new();
    if value.as_str() != Some(typed) {
        content.push((id.to_string(), value));
    }
    content.push((other.to_string(), json!(typed)));
    content
}

fn answer(kind: Kind, value: &Value, other: Option<&str>) -> Option<Value> {
    let (kind, value) = match kind {
        Kind::Text => ("text", value.as_str()?.into()),
        Kind::Number => ("number", value.as_f64()?.into()),
        Kind::Boolean => ("boolean", value.as_bool()?.into()),
        Kind::Selected => ("selected", value.as_str().or(other)?.into()),
        Kind::SelectedMany => ("selected-many", value.clone()),
    };
    if kind == "selected-many" && !value.is_array() && other.is_none() {
        return None;
    }
    let mut answered = json!({ "kind": kind, "value": value });
    if kind == "selected-many" && !answered["value"].is_array() {
        answered["value"] = json!([]);
    }
    if let Some(other) = other {
        answered["freeformValues"] = json!([other]);
    }
    Some(json!({ "state": "submitted", "value": answered }))
}

fn question_required(question: &ChatInputQuestion) -> bool {
    let required = match question {
        ChatInputQuestion::Text(question) => question.required,
        ChatInputQuestion::Number(question) | ChatInputQuestion::Integer(question) => {
            question.required
        }
        ChatInputQuestion::Boolean(question) => question.required,
        ChatInputQuestion::SingleSelect(question) => question.required,
        ChatInputQuestion::MultiSelect(question) => question.required,
        ChatInputQuestion::Unknown(_) => None,
    };
    required == Some(true)
}

fn question_message(question: &ChatInputQuestion) -> Option<String> {
    match question {
        ChatInputQuestion::Text(question) => Some(question.message.clone()),
        ChatInputQuestion::Number(question) | ChatInputQuestion::Integer(question) => {
            Some(question.message.clone())
        }
        ChatInputQuestion::Boolean(question) => Some(question.message.clone()),
        ChatInputQuestion::SingleSelect(question) => Some(question.message.clone()),
        ChatInputQuestion::MultiSelect(question) => Some(question.message.clone()),
        ChatInputQuestion::Unknown(_) => None,
    }
}

struct Property {
    id: String,
    kind: Kind,
    form: Value,
    free_text: bool,
}

impl Property {
    fn closed(id: &str, kind: Kind, property: Value) -> Self {
        Self {
            id: id.to_string(),
            kind,
            form: property,
            free_text: false,
        }
    }
}

fn property(question: &ChatInputQuestion) -> Option<Property> {
    let titled = |mut property: Value, title: Option<&String>, message: &str| {
        if let Some(title) = title {
            property["title"] = json!(title);
        }
        property["description"] = json!(message);
        property
    };
    Some(match question {
        ChatInputQuestion::Text(question) => {
            let mut property = json!({ "type": "string" });
            if let Some(default) = &question.default_value {
                property["default"] = json!(default);
            }
            Property::closed(
                &question.id,
                Kind::Text,
                titled(property, question.title.as_ref(), &question.message),
            )
        }
        ChatInputQuestion::Number(question) => number(question, false, titled),
        ChatInputQuestion::Integer(question) => number(question, true, titled),
        ChatInputQuestion::Boolean(question) => {
            let mut property = json!({ "type": "boolean" });
            if let Some(default) = question.default_value {
                property["default"] = json!(default);
            }
            Property::closed(
                &question.id,
                Kind::Boolean,
                titled(property, question.title.as_ref(), &question.message),
            )
        }
        ChatInputQuestion::SingleSelect(question) => {
            let property = json!({ "type": "string", "oneOf": choices(&question.options) });
            Property {
                id: question.id.clone(),
                kind: Kind::Selected,
                form: titled(property, question.title.as_ref(), &question.message),
                free_text: question.allow_freeform_input == Some(true),
            }
        }
        ChatInputQuestion::MultiSelect(question) => {
            let mut property = json!({
                "type": "array", "items": { "anyOf": choices(&question.options) },
            });
            if let Some(min) = question.min {
                property["minItems"] = json!(min);
            }
            if let Some(max) = question.max {
                property["maxItems"] = json!(max);
            }
            Property {
                id: question.id.clone(),
                kind: Kind::SelectedMany,
                form: titled(property, question.title.as_ref(), &question.message),
                free_text: question.allow_freeform_input == Some(true),
            }
        }
        ChatInputQuestion::Unknown(_) => return None,
    })
}

fn number(
    question: &ahp_types::state::ChatInputNumberQuestion,
    integer: bool,
    titled: impl Fn(Value, Option<&String>, &str) -> Value,
) -> Property {
    let bound = |value: f64| {
        if integer {
            // AHP carries every number as f64; an integer property's bounds are whole.
            #[allow(clippy::cast_possible_truncation)]
            let whole = value.round() as i64;
            json!(whole)
        } else {
            json!(value)
        }
    };
    let mut property = json!({ "type": if integer { "integer" } else { "number" } });
    if let Some(min) = question.min {
        property["minimum"] = bound(min);
    }
    if let Some(max) = question.max {
        property["maximum"] = bound(max);
    }
    if let Some(default) = question.default_value {
        property["default"] = bound(default);
    }
    Property::closed(
        &question.id,
        Kind::Number,
        titled(property, question.title.as_ref(), &question.message),
    )
}

fn choices(options: &[ahp_types::state::ChatInputOption]) -> Vec<EnumOption> {
    options
        .iter()
        .map(|option| choice(&option.id, &option.label, option.description.as_deref()))
        .collect()
}

fn own_words() -> StringPropertySchema {
    StringPropertySchema::new()
        .title("Other".to_string())
        .description("Type your own".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn typed_own_multi_select_and_number_answers_reach_the_host_in_their_kinds() {
        let request: ChatInputRequest = serde_json::from_value(json!({
            "id": "q", "questions": [
                { "kind": "single-select", "id": "pick", "message": "Pick", "allowFreeformInput": true,
                  "options": [{ "id": "a", "label": "A" }] },
                { "kind": "multi-select", "id": "many", "message": "Many",
                  "options": [{ "id": "x", "label": "X" }, { "id": "y", "label": "Y" }] },
                { "kind": "integer", "id": "n", "message": "How many", "min": 1.0 }
            ]
        }))
        .expect("a request");
        let (question, form) = raised("s", "ahp-chat:/c", &request).expect("raised");
        let schema = serde_json::to_value(&form.requested_schema).expect("a schema");
        assert_eq!(schema["properties"]["n"]["type"], "integer");
        assert_eq!(
            schema["properties"]["pick_other"]["_meta"]["sh.uniji/property"]["freeTextFor"],
            "pick"
        );

        let response = serde_json::from_value(json!({
            "action": "accept",
            "content": { "pick_other": "mine", "many": ["x", "y"], "n": 3 },
        }))
        .expect("a response");
        let completed = serde_json::to_value(completion(&question, &response)).expect("completed");

        assert_eq!(
            completed["answers"],
            json!({
                "pick": { "state": "submitted",
                          "value": { "kind": "selected", "value": "mine", "freeformValues": ["mine"] } },
                "many": { "state": "submitted", "value": { "kind": "selected-many", "value": ["x", "y"] } },
                "n": { "state": "submitted", "value": { "kind": "number", "value": 3.0 } },
            })
        );
    }

    #[test]
    fn an_answer_recorded_with_typed_text_keeps_it_in_its_companion_field() {
        let answers: HashMap<String, ChatInputAnswer> = serde_json::from_value(json!({
            "many": { "state": "submitted",
                      "value": { "kind": "selected-many", "value": ["x"], "freeformValues": ["mine"] } },
        }))
        .expect("answers");

        let request: ChatInputRequest = serde_json::from_value(json!({
            "id": "q", "questions": [
                { "kind": "multi-select", "id": "many", "message": "Many",
                  "allowFreeformInput": true, "options": [{ "id": "x", "label": "X" }] }
            ]
        }))
        .expect("a request");
        let (question, _) = raised("s", "ahp-chat:/c", &request).expect("raised");

        let recorded = serde_json::to_value(response(
            &question,
            Some(&ChatInputResponseKind::Accept),
            Some(&answers),
        ))
        .expect("a response");

        assert_eq!(
            recorded["content"],
            json!({ "many": ["x"], "many_other": "mine" })
        );
    }
}
