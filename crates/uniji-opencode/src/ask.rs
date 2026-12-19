//! The permission requests and forms of `opencode serve` as Uniji protocol permissions and form
//! elicitations.
//! The `OpenCode` backend page § Permissions and questions

use std::collections::HashSet;

use uniji_protocol::IndexMap;

use serde_json::{Map, Value, json};
use uniji_protocol::elicitation::{
    CreateElicitationResponse, ElicitationAcceptAction, ElicitationAction, ElicitationContentValue,
    ElicitationId, ElicitationRequestedNotification, ElicitationSchema, RaisedMode, mark_order,
};
use uniji_protocol::entry::v2;
use uniji_protocol::permission::PermissionRequestedNotification;

const OTHER: &str = "_other";
const HIDDEN: &str = "hidden";
const REPLIES: [&str; 3] = ["once", "always", "reject"];

fn options() -> Vec<v2::PermissionOption> {
    vec![
        v2::PermissionOption::new("once", "Allow once", v2::PermissionOptionKind::AllowOnce),
        v2::PermissionOption::new(
            "always",
            "Always allow",
            v2::PermissionOptionKind::AllowAlways,
        ),
        v2::PermissionOption::new("reject", "Reject", v2::PermissionOptionKind::RejectOnce),
    ]
}

#[must_use]
pub(crate) fn permission(
    session_id: &str,
    request: &Value,
) -> Option<PermissionRequestedNotification> {
    let id = request["id"].as_str()?;
    let resources: Vec<&str> = request["resources"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    let action = request["action"].as_str().unwrap_or_default();
    let title = match request["message"]
        .as_str()
        .filter(|message| !message.is_empty())
    {
        Some(message) => message.to_string(),
        None if resources.is_empty() => action.to_string(),
        None => format!("{action}: {}", resources.join(", ")),
    };
    let subject = request["source"]["id"]
        .as_str()
        .map(|call| v2::RequestPermissionSubject::from(v2::ToolCallUpdate::new(call.to_string())));
    Some(PermissionRequestedNotification {
        session_id: session_id.to_string(),
        permission_id: uniji_server::question_id::of(session_id, id),
        title,
        description: None,
        subject,
        options: options(),
        meta: None,
    })
}

#[must_use]
pub(crate) fn outcome(reply: &str) -> Option<v2::RequestPermissionOutcome> {
    REPLIES
        .contains(&reply)
        .then(|| json!({"outcome": "selected", "optionId": reply}))
        .and_then(|outcome| serde_json::from_value(outcome).ok())
}

#[must_use]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    String,
    Number,
    Integer,
    Boolean,
    Multiselect,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Field {
    key: String,
    kind: Kind,
    other: Option<String>,
    hidden_default: Option<Value>,
    hidden: bool,
    options: Vec<String>,
}

impl Field {
    fn is_option(&self, value: &str) -> bool {
        self.options.iter().any(|option| option == value)
    }
}

fn choices(field: &Value) -> Vec<Value> {
    field["options"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|option| {
            let value = option["value"].as_str()?;
            let title = option["label"].as_str().unwrap_or(value);
            let mut choice = json!({"const": value, "title": title});
            if let Some(description) = option["description"]
                .as_str()
                .filter(|description| !description.is_empty())
            {
                choice["description"] = json!(description);
            }
            Some(choice)
        })
        .collect()
}

fn carry(property: &mut Map<String, Value>, field: &Value, keys: &[&str]) {
    for key in keys {
        if !field[*key].is_null() {
            property.insert((*key).into(), field[*key].clone());
        }
    }
}

fn property(kind: Kind, field: &Value) -> Value {
    let mut property = Map::new();
    let title = field["title"]
        .as_str()
        .unwrap_or_else(|| field["key"].as_str().unwrap_or_default());
    property.insert("title".into(), json!(title));
    carry(&mut property, field, &["description"]);
    let options = choices(field);
    match kind {
        Kind::String => {
            property.insert("type".into(), json!("string"));
            if !options.is_empty() {
                property.insert("oneOf".into(), Value::Array(options));
            }
            carry(
                &mut property,
                field,
                &["minLength", "maxLength", "format", "default"],
            );
        }
        Kind::Number => {
            property.insert("type".into(), json!("number"));
            carry(&mut property, field, &["minimum", "maximum", "default"]);
        }
        Kind::Integer => {
            property.insert("type".into(), json!("integer"));
            carry(&mut property, field, &["minimum", "maximum", "default"]);
        }
        Kind::Boolean => {
            property.insert("type".into(), json!("boolean"));
            carry(&mut property, field, &["default"]);
        }
        Kind::Multiselect => {
            property.insert("type".into(), json!("array"));
            property.insert("items".into(), json!({"anyOf": options}));
            carry(&mut property, field, &["minItems", "maxItems", "default"]);
        }
    }
    Value::Object(property)
}

fn kind_of(field: &Value) -> Option<Kind> {
    Some(match field["type"].as_str()? {
        "string" => Kind::String,
        "number" => Kind::Number,
        "integer" => Kind::Integer,
        "boolean" => Kind::Boolean,
        "multiselect" => Kind::Multiselect,
        _ => return None,
    })
}

/// A key beside `key` that no field of the form already uses.
fn companion(key: &str, taken: &HashSet<&str>) -> String {
    let mut other = format!("{key}{OTHER}");
    while taken.contains(other.as_str()) {
        other.push('_');
    }
    other
}

/// `None` for a form with an `external` field or a `when` condition.
#[must_use]
pub(crate) fn form(
    session_id: &str,
    info: &Value,
) -> Option<(Vec<Field>, ElicitationRequestedNotification)> {
    let id = info["id"].as_str()?;
    let taken: HashSet<&str> = info["fields"]
        .as_array()?
        .iter()
        .filter_map(|asked| asked["key"].as_str())
        .collect();
    let mut fields = Vec::new();
    let mut properties = Map::new();
    let mut required = Vec::new();
    for asked in info["fields"].as_array()? {
        let key = asked["key"].as_str().filter(|key| !key.is_empty())?;
        let kind = kind_of(asked)?;
        if asked["when"]
            .as_array()
            .is_some_and(|when| !when.is_empty())
        {
            return None;
        }
        let hidden = asked[HIDDEN].as_bool() == Some(true);
        let custom = asked["custom"].as_bool() == Some(true)
            && matches!(kind, Kind::String | Kind::Multiselect)
            && !hidden;
        let field = Field {
            key: key.to_string(),
            kind,
            other: custom.then(|| companion(key, &taken)),
            hidden_default: (!asked["default"].is_null()).then(|| asked["default"].clone()),
            hidden,
            options: choices(asked)
                .iter()
                .filter_map(|option| option["const"].as_str().map(ToString::to_string))
                .collect(),
        };
        if hidden {
            fields.push(field);
            continue;
        }
        properties.insert(key.to_string(), property(kind, asked));
        if let Some(other) = &field.other {
            properties.insert(
                other.clone(),
                json!({"type": "string", "title": "Other", "_meta": {"sh.uniji/property": {"freeTextFor": key}}}),
            );
        } else if asked["required"].as_bool() == Some(true) {
            required.push(key.to_string());
        }
        fields.push(field);
    }
    if properties.is_empty() {
        return None;
    }
    let mut schema: ElicitationSchema = serde_json::from_value(
        json!({"type": "object", "properties": properties, "required": required}),
    )
    .ok()?;
    mark_order(&mut schema, []);
    let asked = ElicitationRequestedNotification {
        session_id: session_id.to_string(),
        elicitation_id: ElicitationId::new(uniji_server::question_id::of(session_id, id)),
        tool_call_id: info["metadata"]["tool"]["id"]
            .as_str()
            .map(ToString::to_string),
        mode: RaisedMode::Form,
        message: message(info),
        requested_schema: schema,
        url: None,
        deadline_at: None,
        meta: None,
    };
    Some((fields, asked))
}

/// The question tool titles every form "Questions" (`packages/core/src/tool/plugin/question.ts`),
/// so its form sends none and is named by what it asks.
fn message(info: &Value) -> String {
    if info["metadata"]["kind"] == "question" {
        return String::new();
    }
    info["title"].as_str().unwrap_or_default().to_string()
}

fn typed(content: &IndexMap<String, ElicitationContentValue>, field: &Field) -> Option<String> {
    match content.get(field.other.as_ref()?) {
        Some(ElicitationContentValue::String(text)) if !text.trim().is_empty() => {
            Some(text.trim().to_string())
        }
        _ => None,
    }
}

/// `None` when the person declined or cancelled; a blank field is left out of the answer.
#[must_use]
pub(crate) fn answer(fields: &[Field], response: &CreateElicitationResponse) -> Option<Value> {
    let ElicitationAction::Accept(accepted) = &response.action else {
        return None;
    };
    let content = accepted.content.clone().unwrap_or_default();
    let mut answer = Map::new();
    for field in fields {
        if field.hidden {
            if let Some(default) = &field.hidden_default {
                answer.insert(field.key.clone(), default.clone());
            }
            continue;
        }
        let picked = content.get(&field.key);
        let value = match (field.kind, picked) {
            (Kind::String, _) => typed(&content, field)
                .or_else(|| match picked {
                    Some(ElicitationContentValue::String(text)) if !text.is_empty() => {
                        Some(text.clone())
                    }
                    _ => None,
                })
                .map(Value::String),
            (Kind::Multiselect, _) => {
                let mut picks = match picked {
                    Some(ElicitationContentValue::StringArray(picks)) => picks.clone(),
                    _ => Vec::new(),
                };
                picks.extend(typed(&content, field));
                (!picks.is_empty()).then(|| json!(picks))
            }
            (Kind::Number, Some(ElicitationContentValue::Number(number))) => Some(json!(number)),
            (Kind::Number | Kind::Integer, Some(ElicitationContentValue::Integer(number))) => {
                Some(json!(number))
            }
            (Kind::Boolean, Some(ElicitationContentValue::Boolean(flag))) => Some(json!(flag)),
            _ => None,
        };
        if let Some(value) = value {
            answer.insert(field.key.clone(), value);
        }
    }
    Some(Value::Object(answer))
}

/// The response that stands for an answer another client gave.
#[must_use]
pub(crate) fn response(fields: &[Field], answer: &Value) -> CreateElicitationResponse {
    let mut content = IndexMap::new();
    for field in fields.iter().filter(|field| !field.hidden) {
        match (field.kind, &answer[&field.key]) {
            (Kind::String, Value::String(text))
                if !field.is_option(text) && field.other.is_some() =>
            {
                if let Some(other) = &field.other {
                    content.insert(other.clone(), ElicitationContentValue::String(text.clone()));
                }
            }
            (Kind::String, Value::String(text)) => {
                content.insert(
                    field.key.clone(),
                    ElicitationContentValue::String(text.clone()),
                );
            }
            (Kind::Multiselect, Value::Array(items)) => {
                let (picks, others): (Vec<&str>, Vec<&str>) = items
                    .iter()
                    .filter_map(Value::as_str)
                    .partition(|item| field.is_option(item));
                content.insert(
                    field.key.clone(),
                    ElicitationContentValue::StringArray(
                        picks.into_iter().map(ToString::to_string).collect(),
                    ),
                );
                if let (Some(other), false) = (&field.other, others.is_empty()) {
                    content.insert(
                        other.clone(),
                        ElicitationContentValue::String(others.join(", ")),
                    );
                }
            }
            (Kind::Integer, Value::Number(number)) => {
                if let Some(number) = number.as_i64() {
                    content.insert(field.key.clone(), ElicitationContentValue::Integer(number));
                }
            }
            (Kind::Number, Value::Number(number)) => {
                if let Some(number) = number.as_f64() {
                    content.insert(field.key.clone(), ElicitationContentValue::Number(number));
                }
            }
            (Kind::Boolean, Value::Bool(flag)) => {
                content.insert(field.key.clone(), ElicitationContentValue::Boolean(*flag));
            }
            _ => {}
        }
    }
    let mut accepted = ElicitationAcceptAction::new();
    accepted.content = Some(content);
    CreateElicitationResponse::new(ElicitationAction::Accept(accepted))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn question() -> Value {
        json!({
            "id": "frm_1", "sessionID": "ses_1", "title": "Questions",
            "metadata": {"kind": "question", "tool": {"messageID": "msg_1", "id": "call_1"}},
            "fields": [
                {"key": "q0", "type": "string", "title": "Colour", "description": "Which colour?",
                 "custom": true, "options": [
                    {"value": "red", "label": "red", "description": "warm"},
                    {"value": "blue", "label": "blue", "description": "cool"}]},
                {"key": "q1", "type": "multiselect", "title": "Sizes", "description": "Which sizes?",
                 "options": [{"value": "s", "label": "s"}, {"value": "m", "label": "m"}]}
            ]
        })
    }

    fn accepted(content: Value) -> CreateElicitationResponse {
        let mut body = json!({"action": "accept"});
        body["content"] = content;
        serde_json::from_value(body).expect("a response")
    }

    #[test]
    fn a_question_is_a_property_per_field_with_a_typed_answer_beside_its_choices() {
        let (_, asked) = form("ses_1", &question()).expect("a form");

        assert_eq!(asked.tool_call_id.as_deref(), Some("call_1"));
        let _snapshots = crate::snapshot::settings().bind_to_scope();
        insta::assert_json_snapshot!(
            serde_json::to_value(&asked.requested_schema).expect("json")["properties"]
        );
    }

    #[test]
    fn the_question_tools_fixed_title_is_no_message() {
        let (_, asked) = form("ses_1", &question()).expect("a form");
        let mut titled = question();
        titled["metadata"] = json!({"kind": "plugin"});
        titled["title"] = json!("Deploy settings");
        let (_, other) = form("ses_1", &titled).expect("a form");

        assert_eq!(asked.message, "");
        assert_eq!(other.message, "Deploy settings");
    }

    #[test]
    fn a_form_with_an_external_field_or_a_condition_is_not_raised() {
        let mut external = question();
        external["fields"][1] = json!({"key": "login", "type": "external", "url": "https://x"});
        let mut conditional = question();
        conditional["fields"][1]["when"] = json!([{"key": "q0", "op": "eq", "value": "red"}]);

        assert!(form("ses_1", &external).is_none());
        assert!(form("ses_1", &conditional).is_none());
    }

    #[test]
    fn typed_text_beats_a_pick_and_a_blank_field_is_left_out() {
        let (fields, _) = form("ses_1", &question()).expect("a form");

        assert_eq!(
            answer(
                &fields,
                &accepted(json!({"q0": "red", "q0_other": " green ", "q1": ["m"]}))
            ),
            Some(json!({"q0": "green", "q1": ["m"]}))
        );
        assert_eq!(
            answer(&fields, &accepted(json!({"q0": "blue"}))),
            Some(json!({"q0": "blue"}))
        );
    }

    #[test]
    fn a_hidden_field_is_not_asked_and_sends_its_default() {
        let mut info = question();
        info["fields"].as_array_mut().expect("fields").push(
            json!({"key": "token", "type": "string", "hidden": true, "required": true, "default": "abc"}),
        );
        let (fields, asked) = form("ses_1", &info).expect("a form");

        assert!(!asked.requested_schema.properties.contains_key("token"));
        assert_eq!(
            answer(&fields, &accepted(json!({"q0": "red"}))),
            Some(json!({"q0": "red", "token": "abc"}))
        );
    }

    #[test]
    fn a_typed_answer_field_never_takes_the_key_of_a_real_field() {
        let mut info = question();
        info["fields"]
            .as_array_mut()
            .expect("fields")
            .push(json!({"key": "q0_other", "type": "string", "title": "Real field"}));
        let (fields, asked) = form("ses_1", &info).expect("a form");

        let keys: Vec<&String> = asked.requested_schema.properties.keys().collect();
        assert_eq!(keys, ["q0", "q0_other_", "q1", "q0_other"]);
        assert_eq!(
            asked.requested_schema.meta.expect("marked")["sh.uniji/form"],
            json!({"order": ["q0", "q0_other_", "q1", "q0_other"]})
        );
        assert_eq!(
            answer(
                &fields,
                &accepted(json!({"q0": "red", "q0_other": "real", "q0_other_": "typed"}))
            ),
            Some(json!({"q0": "typed", "q0_other": "real"}))
        );
    }

    #[test]
    fn a_decline_is_no_answer() {
        let (fields, _) = form("ses_1", &question()).expect("a form");
        let declined: CreateElicitationResponse =
            serde_json::from_value(json!({"action": "decline"})).expect("a response");

        assert_eq!(answer(&fields, &declined), None);
    }

    #[test]
    fn an_answer_from_another_client_reads_back_as_a_response() {
        let (fields, _) = form("ses_1", &question()).expect("a form");

        assert_eq!(
            response(&fields, &json!({"q0": "green", "q1": ["m", "xl"]})),
            accepted(json!({"q0_other": "green", "q1": ["m"]}))
        );
    }

    #[test]
    fn a_permission_names_the_action_and_its_resources_and_offers_the_three_replies() {
        let asked = permission(
            "ses_1",
            &json!({"id": "per_1", "sessionID": "ses_1", "action": "bash",
                    "resources": ["ls", "pwd"], "source": {"type": "tool", "messageID": "m", "id": "call_9"}}),
        )
        .expect("a permission");

        assert_eq!(asked.title, "bash: ls, pwd");
        let ids: Vec<String> = asked
            .options
            .iter()
            .map(|option| option.option_id.to_string())
            .collect();
        assert_eq!(ids, REPLIES);
        assert!(asked.subject.is_some());
    }
}
