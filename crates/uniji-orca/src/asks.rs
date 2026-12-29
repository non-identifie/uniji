//! Orca's `approval` and `question` journal items as Uniji permissions and form elicitations, and
//! the answers that resolve them. The Orca backend page § Approvals and questions

use serde_json::{Value, json};
use uniji_protocol::IndexMap;
use uniji_protocol::elicitation::{
    CreateElicitationResponse, ElicitationAcceptAction, ElicitationAction, ElicitationContentValue,
    ElicitationId, ElicitationPropertySchema, ElicitationRequestedNotification, EnumOption,
    RaisedMode, StringPropertySchema,
};
use uniji_protocol::entry::{ErrorBody, v2};
use uniji_protocol::permission::PermissionRequestedNotification;
use uniji_server::asks::{AskScope, Asks, Raised};
use uniji_server::form::{Form, choice};

/// The kind of an option that neither grants nor refuses the call, such as a stop.
pub(crate) const NO_INTENT: &str = "_sh.uniji/stop";
/// `agentSessionPromptQuestions`: the id a lone question answers under.
const SINGLE_QUESTION_ID: &str = "q1";
/// The code of the error recorded for an ask that cannot be raised.
const UNREADABLE: &str = "ask_unreadable";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Resolution {
    Pending,
    Resolved,
    Cancelled,
}

pub(crate) fn resolution(item: &Value) -> Resolution {
    match item["body"]["resolution"]["state"].as_str() {
        Some("resolved") => Resolution::Resolved,
        Some("cancelled") => Resolution::Cancelled,
        _ => Resolution::Pending,
    }
}

/// What the transcript says of an ask that cannot be raised, while it waits and once it does not.
pub(crate) fn unreadable(item: &Value) -> ErrorBody {
    let asked = if item["body"]["kind"] == "approval" {
        "an approval"
    } else {
        "an answer"
    };
    let message = if resolution(item) == Resolution::Pending {
        format!("Orca is waiting for {asked} Uniji can't show. Respond in Orca.")
    } else {
        format!("Orca asked for {asked} Uniji couldn't show.")
    };
    ErrorBody {
        message,
        code: Some(UNREADABLE.to_string()),
        failure: None,
    }
}

/// A question of the item, and the properties its answer is read from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Field {
    question_id: String,
    key: String,
    multi: bool,
    options: Vec<String>,
    other: Option<String>,
}

impl Field {
    fn is_option(&self, value: &str) -> bool {
        self.options.iter().any(|option| option == value)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Questioning {
    pub(crate) asked: ElicitationRequestedNotification,
    pub(crate) fields: Vec<Field>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Asked {
    Approval(PermissionRequestedNotification),
    Question(Questioning),
}

impl Asked {
    /// Says which sub-agent asks, since its ask is raised in its root's session.
    pub(crate) fn asked_by(&mut self, name: &str) {
        let line = format!("Asked by the sub-agent {name}");
        let under = |text: &str| match text {
            "" => line.clone(),
            text => format!("{line}\n\n{text}"),
        };
        match self {
            Self::Approval(request) => {
                request.description =
                    Some(under(request.description.as_deref().unwrap_or_default()));
            }
            Self::Question(questioning) => {
                questioning.asked.message = under(&questioning.asked.message);
            }
        }
    }
}

impl Raised for Questioning {
    type Request = ElicitationRequestedNotification;

    fn request(&self) -> &Self::Request {
        &self.asked
    }
}

/// An item waiting on a person, at the revision an answer must name.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Waiting<A> {
    pub(crate) item_id: String,
    pub(crate) revision: u64,
    pub(crate) asked: A,
}

impl<A: Raised> Raised for Waiting<A> {
    type Request = A::Request;

    fn request(&self) -> &Self::Request {
        self.asked.request()
    }
}

/// The approvals and questions of one followed session.
#[derive(Debug, Default)]
pub(crate) struct Waits {
    pub(crate) approvals:
        Asks<Waiting<PermissionRequestedNotification>, v2::RequestPermissionOutcome>,
    pub(crate) questions: Asks<Waiting<Questioning>, CreateElicitationResponse>,
}

impl Waits {
    /// Whether an ask of the running turn waits.
    pub(crate) fn blocking(&self) -> bool {
        self.approvals.holds(AskScope::Turn, |_| true)
            || self.questions.holds(AskScope::Turn, |_| true)
    }

    /// Whether background work holds an ask.
    pub(crate) fn behind(&self) -> bool {
        self.approvals.holds(AskScope::Background, |_| true)
            || self.questions.holds(AskScope::Background, |_| true)
    }

    /// What a turn that ended left waiting blocks no other.
    pub(crate) fn outlive_turn(&self) {
        self.approvals.rescope(AskScope::Background, |_| true);
        self.questions.rescope(AskScope::Background, |_| true);
    }

    pub(crate) fn revise(&self, id: &str, revision: u64) {
        self.approvals.change(id, |held| held.revision = revision);
        self.questions.change(id, |held| held.revision = revision);
    }

    pub(crate) fn forget_waiting(&self) {
        self.approvals.forget_waiting();
        self.questions.forget_waiting();
    }
}

fn kind(option: &Value) -> v2::PermissionOptionKind {
    match option["intent"].as_str() {
        Some("allow_once") => v2::PermissionOptionKind::AllowOnce,
        Some("allow_always") => v2::PermissionOptionKind::AllowAlways,
        Some("reject_once") => v2::PermissionOptionKind::RejectOnce,
        Some("reject_always") => v2::PermissionOptionKind::RejectAlways,
        _ => v2::PermissionOptionKind::Other(NO_INTENT.into()),
    }
}

fn text(value: &Value) -> Option<String> {
    value
        .as_str()
        .map(str::trim)
        .filter(|text| !text.is_empty())
        .map(ToString::to_string)
}

pub(crate) fn approval(session_id: &str, item_id: &str, body: &Value) -> Option<Asked> {
    let options: Vec<v2::PermissionOption> = body["options"]
        .as_array()?
        .iter()
        .filter_map(|option| {
            let id = option["id"].as_str()?;
            let label = option["label"].as_str().unwrap_or(id);
            Some(v2::PermissionOption::new(id, label, kind(option)))
        })
        .collect();
    if !uniji_server::permission::raisable(&options) {
        return None;
    }
    let title = text(&body["displayName"])
        .or_else(|| text(&body["title"]))
        .unwrap_or_else(|| "Approve".to_string());
    let description = [
        &body["description"],
        &body["detail"],
        &body["decisionReason"],
    ]
    .into_iter()
    .filter_map(text)
    .collect::<Vec<_>>();
    Some(Asked::Approval(PermissionRequestedNotification {
        session_id: session_id.to_string(),
        permission_id: uniji_server::question_id::of(session_id, item_id),
        title,
        description: (!description.is_empty()).then(|| description.join("\n\n")),
        subject: None,
        options,
        meta: None,
    }))
}

/// The item's grouped list, or the item itself as one question.
/// `agent-session-question-answer.ts` `agentSessionPromptQuestions`
fn questions(body: &Value) -> Vec<Value> {
    if let Some(questions) = body["questions"].as_array() {
        return questions.clone();
    }
    let mut question = json!({
        "id": body["freeTextQuestionId"].as_str().unwrap_or(SINGLE_QUESTION_ID),
        "question": body["question"], "options": body["options"], "multiSelect": false,
    });
    if body["freeTextQuestionId"].is_string() {
        question["freeTextQuestionId"] = body["freeTextQuestionId"].clone();
    }
    vec![question]
}

fn choices(question: &Value) -> Vec<EnumOption> {
    question["options"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|option| {
            let id = option["id"].as_str()?;
            let title = option["label"].as_str().unwrap_or(id);
            Some(choice(id, title, text(&option["description"]).as_deref()))
        })
        .collect()
}

fn property(question: &Value, id: &str, choices: &[EnumOption], multi: bool) -> Value {
    let title = text(&question["header"])
        .or_else(|| text(&question["question"]))
        .unwrap_or_else(|| id.to_string());
    let mut property = json!({"title": title});
    if let Some(description) = text(&question["question"]).filter(|asked| *asked != title) {
        property["description"] = json!(description);
    }
    if choices.is_empty() {
        property["type"] = json!("string");
    } else if multi {
        property["type"] = json!("array");
        property["items"] = json!({"anyOf": choices});
    } else {
        property["type"] = json!("string");
        property["oneOf"] = json!(choices);
    }
    property
}

pub(crate) fn question(session_id: &str, item_id: &str, body: &Value) -> Option<Asked> {
    let asked = questions(body);
    let mut form = Form::new(asked.iter().filter_map(|question| question["id"].as_str()));
    let mut fields = Vec::new();
    for question in &asked {
        let Some(id) = question["id"].as_str().filter(|id| !id.is_empty()) else {
            continue;
        };
        let choices = choices(question);
        let multi = question["multiSelect"] == true;
        let free_text = question["freeTextQuestionId"].is_string() && !choices.is_empty();
        let property: ElicitationPropertySchema =
            serde_json::from_value(property(question, id, &choices, multi)).ok()?;
        form.ask(id, property, !free_text && question["skippable"] != true);
        let other = free_text.then(|| {
            form.offer_free_text(id, StringPropertySchema::new().title("Other".to_string()))
        });
        fields.push(Field {
            question_id: id.to_string(),
            key: id.to_string(),
            multi,
            options: choices
                .iter()
                .map(|offered| offered.value.clone())
                .collect(),
            other,
        });
    }
    if fields.is_empty() {
        return None;
    }
    let message = if asked.len() == 1 {
        String::new()
    } else {
        text(&body["question"]).unwrap_or_default()
    };
    Some(Asked::Question(Questioning {
        asked: ElicitationRequestedNotification {
            session_id: session_id.to_string(),
            elicitation_id: ElicitationId::new(uniji_server::question_id::of(session_id, item_id)),
            tool_call_id: None,
            mode: RaisedMode::Form,
            message,
            requested_schema: form.finish(),
            url: None,
            deadline_at: None,
            meta: None,
        },
        fields,
    }))
}

/// `None` for a decline or a cancel. Every question is answered, a blank one with nothing, as
/// `isValidAgentSessionQuestionAnswers` requires one answer per question.
pub(crate) fn answers(
    fields: &[Field],
    response: &CreateElicitationResponse,
) -> Option<Result<Value, String>> {
    let ElicitationAction::Accept(accepted) = &response.action else {
        return None;
    };
    let content = accepted.content.clone().unwrap_or_default();
    let typed = |key: Option<&String>| match key.and_then(|key| content.get(key)) {
        Some(ElicitationContentValue::String(text)) if !text.trim().is_empty() => {
            Some(text.clone())
        }
        _ => None,
    };
    let mut answers = Vec::new();
    for field in fields {
        let mut picked = Vec::new();
        let mut other = typed(field.other.as_ref());
        match content.get(&field.key) {
            Some(ElicitationContentValue::String(text)) if field.is_option(text) => {
                picked.push(text.clone());
            }
            Some(ElicitationContentValue::String(_)) if field.options.is_empty() => {
                other = typed(Some(&field.key)).or(other);
            }
            Some(ElicitationContentValue::StringArray(picks)) => {
                picked.extend(picks.iter().filter(|pick| field.is_option(pick)).cloned());
            }
            _ => {}
        }
        if !field.multi && !picked.is_empty() && other.is_some() {
            return Some(Err(format!(
                "question {} takes one answer: a pick or typed text, not both",
                field.question_id
            )));
        }
        let mut answer = json!({"questionId": field.question_id, "optionIds": picked});
        if let Some(other) = other {
            answer["other"] = json!(other);
        }
        answers.push(answer);
    }
    Some(Ok(Value::Array(answers)))
}

/// Read back from Orca's `answers` into the form's properties.
pub(crate) fn response(fields: &[Field], item: &Value) -> CreateElicitationResponse {
    let resolution = &item["body"]["resolution"];
    if resolution["state"] != "resolved" {
        return uniji_server::elicitation::cancelled();
    }
    let mut content = IndexMap::new();
    for answer in resolution["answers"].as_array().into_iter().flatten() {
        let Some(field) = fields
            .iter()
            .find(|field| answer["questionId"] == field.question_id.as_str())
        else {
            continue;
        };
        let picked: Vec<String> = answer["optionIds"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|option| option.as_str().map(ToString::to_string))
            .collect();
        if field.multi {
            content.insert(
                field.key.clone(),
                ElicitationContentValue::StringArray(picked),
            );
        } else if let Some(first) = picked.into_iter().next() {
            content.insert(field.key.clone(), ElicitationContentValue::String(first));
        }
        if let Some(other) = answer["other"].as_str() {
            let key = field.other.as_ref().unwrap_or(&field.key);
            content.insert(
                key.clone(),
                ElicitationContentValue::String(other.to_string()),
            );
        }
    }
    let mut accepted = ElicitationAcceptAction::new();
    accepted.content = Some(content);
    CreateElicitationResponse::new(ElicitationAction::Accept(accepted))
}

pub(crate) fn outcome(item: &Value) -> v2::RequestPermissionOutcome {
    match item["body"]["resolution"]["selectedOptionId"].as_str() {
        Some(option) if resolution(item) == Resolution::Resolved => {
            uniji_server::permission::selected(option)
        }
        _ => uniji_server::permission::cancelled(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pending() -> Value {
        json!({"state": "pending", "selectedOptionId": null, "resolvedBy": null, "resolvedAt": null})
    }

    #[test]
    fn an_approval_keeps_its_options_intents() {
        let body = json!({"kind": "approval", "title": "Bash", "displayName": "Run ls",
        "description": "List files", "detail": "ls -la", "resolution": pending(),
        "options": [
            {"id": "a1", "label": "Allow", "intent": "allow_once"},
            {"id": "a2", "label": "Always", "intent": "allow_always"},
            {"id": "r1", "label": "Deny", "intent": "reject_once"},
            {"id": "r2", "label": "Never", "intent": "reject_always"},
            {"id": "s", "label": "Stop"},
        ]});
        let Some(Asked::Approval(asked)) = approval("s1", "i1", &body) else {
            panic!("an approval");
        };
        let asked = serde_json::to_value(asked).expect("serialises");
        assert_eq!(asked["permissionId"], "s1/i1");
        assert_eq!(asked["title"], "Run ls");
        assert_eq!(asked["description"], "List files\n\nls -la");
        let kinds: Vec<&str> = asked["options"]
            .as_array()
            .expect("options")
            .iter()
            .map(|option| option["kind"].as_str().expect("a kind"))
            .collect();
        assert_eq!(
            kinds,
            [
                "allow_once",
                "allow_always",
                "reject_once",
                "reject_always",
                NO_INTENT
            ]
        );
    }

    #[test]
    fn an_approval_without_options_is_not_raised() {
        let body =
            json!({"kind": "approval", "title": "x", "options": [], "resolution": pending()});
        assert_eq!(approval("s1", "i1", &body), None);
    }

    fn grouped() -> Value {
        json!({"kind": "question", "question": "A few things", "options": [], "resolution": pending(),
        "questions": [
            {"id": "colour", "question": "Which colour?", "header": "Colour", "multiSelect": false,
             "options": [{"id": "red", "label": "Red"}, {"id": "blue", "label": "Blue"}],
             "freeTextQuestionId": "colour"},
            {"id": "sizes", "question": "Which sizes?", "multiSelect": true,
             "options": [{"id": "s", "label": "S"}, {"id": "m", "label": "M"}]},
            {"id": "why", "question": "Why?", "multiSelect": false, "options": [], "skippable": true},
        ]})
    }

    fn questioning(body: &Value) -> Questioning {
        match question("s1", "i2", body) {
            Some(Asked::Question(questioning)) => questioning,
            other => panic!("a question, not {other:?}"),
        }
    }

    #[test]
    fn several_questions_are_a_property_each_with_free_text_beside_the_choices() {
        let asked = questioning(&grouped());
        let schema = serde_json::to_value(&asked.asked.requested_schema).expect("serialises");
        assert_eq!(asked.asked.elicitation_id.0.as_ref(), "s1/i2");
        assert_eq!(asked.asked.message, "A few things");
        assert_eq!(schema["properties"]["colour"]["oneOf"][1]["const"], "blue");
        assert_eq!(
            schema["properties"]["colour_other"]["_meta"]["sh.uniji/property"]["freeTextFor"],
            "colour"
        );
        assert_eq!(schema["properties"]["sizes"]["type"], "array");
        assert_eq!(schema["properties"]["why"]["type"], "string");
        assert_eq!(schema["required"], json!(["sizes"]));
    }

    fn accepted(content: &Value) -> CreateElicitationResponse {
        serde_json::from_value(json!({"action": "accept", "content": content})).expect("a response")
    }

    #[test]
    fn an_answer_names_each_questions_picks_and_typed_text() {
        let asked = questioning(&grouped());
        let answers = answers(
            &asked.fields,
            &accepted(&json!({"colour_other": "green", "sizes": ["s", "m"], "why": "because"})),
        )
        .expect("answers")
        .expect("one answer each");
        assert_eq!(
            answers,
            json!([
                {"questionId": "colour", "optionIds": [], "other": "green"},
                {"questionId": "sizes", "optionIds": ["s", "m"]},
                {"questionId": "why", "optionIds": [], "other": "because"},
            ])
        );
        let declined = serde_json::from_value(json!({"action": "decline"})).expect("a decline");
        assert_eq!(super::answers(&asked.fields, &declined), None);
    }

    #[test]
    fn a_lone_question_answers_under_its_default_id() {
        let body = json!({"kind": "question", "question": "Proceed?", "resolution": pending(),
            "options": [{"id": "yes", "label": "Yes"}, {"id": "no", "label": "No"}]});
        let asked = questioning(&body);
        assert_eq!(asked.asked.message, "");
        assert_eq!(
            answers(&asked.fields, &accepted(&json!({"q1": "yes"}))),
            Some(Ok(json!([{"questionId": "q1", "optionIds": ["yes"]}])))
        );
    }

    #[test]
    fn a_blank_question_is_answered_empty_and_a_pick_beside_other_is_refused() {
        let asked = questioning(&grouped());
        assert_eq!(
            answers(&asked.fields, &accepted(&json!({"sizes": ["s"]}))),
            Some(Ok(json!([
                {"questionId": "colour", "optionIds": []},
                {"questionId": "sizes", "optionIds": ["s"]},
                {"questionId": "why", "optionIds": []},
            ])))
        );
        assert!(matches!(
            answers(
                &asked.fields,
                &accepted(&json!({"colour": "red", "colour_other": "teal", "sizes": ["s"]}))
            ),
            Some(Err(_))
        ));
    }

    #[test]
    fn an_answer_from_elsewhere_reads_back_as_the_form_would_have_sent_it() {
        let asked = questioning(&grouped());
        let mut item = json!({"itemId": "i2", "body": grouped()});
        item["body"]["resolution"] = json!({"state": "resolved", "selectedOptionId": "x",
        "answers": [
            {"questionId": "colour", "optionIds": ["red"]},
            {"questionId": "sizes", "optionIds": ["m"]},
            {"questionId": "why", "optionIds": [], "other": "fun"},
        ]});
        let response = serde_json::to_value(response(&asked.fields, &item)).expect("serialises");
        assert_eq!(
            response,
            json!({"action": "accept", "content": {"colour": "red", "sizes": ["m"], "why": "fun"}})
        );
        item["body"]["resolution"]["state"] = json!("cancelled");
        assert_eq!(
            super::response(&asked.fields, &item),
            uniji_server::elicitation::cancelled()
        );
    }

    #[test]
    fn an_approval_resolves_with_the_option_picked() {
        let item = json!({"body": {"resolution": {"state": "resolved", "selectedOptionId": "a1"}}});
        assert_eq!(outcome(&item), uniji_server::permission::selected("a1"));
        let item =
            json!({"body": {"resolution": {"state": "cancelled", "selectedOptionId": null}}});
        assert_eq!(outcome(&item), uniji_server::permission::cancelled());
    }
}
