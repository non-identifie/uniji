//! Hermes' `clarify` request as a Uniji protocol form elicitation, and a person's
//! response as the `{answers, outcome}` Hermes takes back.
//!
//! Each question is a property keyed by its `qid`, in asking order. Hermes takes
//! typed text on any question, so a question with choices also has a "type your own"
//! field.

use uniji_protocol::IndexMap;

use serde_json::{Map, Value, json};
use uniji_protocol::elicitation::{
    CreateElicitationResponse, ElicitationAction, ElicitationContentValue,
    ElicitationPropertySchema, ElicitationSchema, StringPropertySchema,
};
use uniji_server::form::{Form, choice};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Question {
    qid: String,
    multi_select: bool,
    other: Option<String>,
}

fn qid_of(asked: &Value) -> Option<&str> {
    asked["qid"].as_str().filter(|qid| !qid.is_empty())
}

/// The form a `clarify` request's `questions` ask, or `None` when it asks none
/// this translator can read.
#[must_use]
pub(crate) fn form(params: &Value) -> Option<(Vec<Question>, ElicitationSchema)> {
    let mut questions = Vec::new();
    let every = params["questions"].as_array()?;
    let qids: Vec<&str> = every.iter().map(qid_of).collect::<Option<_>>()?;
    let mut form = Form::new(qids.iter().copied());
    for (asked, qid) in every.iter().zip(qids) {
        let text = asked["question"].as_str().unwrap_or_default();
        let choices: Vec<&str> = asked["choices"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect();
        let options: Vec<_> = choices
            .iter()
            .map(|offered| choice(*offered, *offered, None))
            .collect();
        let multi_select = asked["multi_select"].as_bool() == Some(true) && !choices.is_empty();
        let property = if choices.is_empty() {
            json!({"type": "string", "title": text})
        } else if multi_select {
            json!({"type": "array", "title": text, "items": {"anyOf": options}})
        } else {
            json!({"type": "string", "title": text, "oneOf": options})
        };
        let property: ElicitationPropertySchema = serde_json::from_value(property).ok()?;
        form.ask(qid, property, false);
        let other = (!choices.is_empty()).then(|| {
            form.offer_free_text(qid, StringPropertySchema::new().title("Other".to_string()))
        });
        questions.push(Question {
            qid: qid.to_string(),
            multi_select,
            other,
        });
    }
    if questions.is_empty() {
        return None;
    }
    Some((questions, form.finish()))
}

/// What Hermes is answered for `response`. A decline skips every question; a
/// multi-select answer is the JSON list Hermes Desktop sends.
#[must_use]
pub(crate) fn answer(questions: &[Question], response: &CreateElicitationResponse) -> Value {
    let content = match &response.action {
        ElicitationAction::Accept(accepted) => accepted.content.clone().unwrap_or_default(),
        ElicitationAction::Decline => IndexMap::default(),
        _ => return json!({"answers": {}, "outcome": "cancelled"}),
    };
    let answers: Map<String, Value> = questions
        .iter()
        .map(|question| {
            let typed = match question.other.as_ref().and_then(|other| content.get(other)) {
                Some(ElicitationContentValue::String(text)) if !text.trim().is_empty() => {
                    Some(text.trim().to_string())
                }
                _ => None,
            };
            let answer = if question.multi_select {
                let mut picks = match content.get(&question.qid) {
                    Some(ElicitationContentValue::StringArray(picks)) => picks.clone(),
                    _ => Vec::new(),
                };
                picks.extend(typed);
                (!picks.is_empty()).then(|| Value::String(json!(picks).to_string()))
            } else {
                let picked = match content.get(&question.qid) {
                    Some(ElicitationContentValue::String(text)) if !text.trim().is_empty() => {
                        Some(text.clone())
                    }
                    _ => None,
                };
                typed.or(picked).map(Value::String)
            };
            (question.qid.clone(), answer.unwrap_or(Value::Null))
        })
        .collect();
    json!({"answers": answers, "outcome": "submitted"})
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::snapshot;
    use insta::assert_json_snapshot;

    fn asked() -> Value {
        json!({"session_id": "c1a394af", "questions": [
            {"qid": "q0", "question": "Which colour?", "choices": ["red (Recommended)", "blue"], "multi_select": false},
            {"qid": "q1", "question": "Which sizes?", "choices": ["s", "m", "l"], "multi_select": true},
            {"qid": "q2", "question": "Anything else?", "choices": null, "multi_select": false}
        ]})
    }

    fn response(value: Value) -> CreateElicitationResponse {
        serde_json::from_value(value).expect("a response")
    }

    #[test]
    fn each_question_is_a_property_in_asking_order() {
        let (_, schema) = form(&asked()).expect("a form");

        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(serde_json::to_value(&schema).expect("json")["properties"]);
        let keys: Vec<&String> = schema.properties.keys().collect();
        assert_eq!(keys, ["q0", "q0_other", "q1", "q1_other", "q2"]);
        assert_eq!(
            schema.meta.expect("marked")["sh.uniji/form"],
            json!({"order": ["q0", "q0_other", "q1", "q1_other", "q2"]})
        );
    }

    #[test]
    fn a_clarify_with_no_readable_question_is_no_form() {
        assert_eq!(form(&json!({"questions": []})), None);
        assert_eq!(form(&json!({})), None);
        assert_eq!(form(&json!({"questions": [{"question": "no qid"}]})), None);
    }

    #[test]
    fn picks_typed_text_and_skips_go_back_as_answers() {
        let (questions, _) = form(&asked()).expect("a form");
        let accepted = response(json!({"action": "accept", "content": {
            "q0": "blue", "q1": ["s", "l"], "q1_other": "xl"
        }}));

        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(answer(&questions, &accepted));
    }

    #[test]
    fn typed_text_wins_over_a_single_pick() {
        let (questions, _) = form(&asked()).expect("a form");
        let accepted = response(json!({"action": "accept", "content": {
            "q0": "red (Recommended)", "q0_other": " green ", "q2": "no"
        }}));

        let answers = &answer(&questions, &accepted)["answers"];
        assert_eq!(answers["q0"], "green");
        assert_eq!(answers["q2"], "no");
    }

    #[test]
    fn a_decline_skips_every_question_and_a_cancel_cancels() {
        let (questions, _) = form(&asked()).expect("a form");

        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(
            "decline",
            answer(&questions, &response(json!({"action": "decline"})))
        );
        assert_json_snapshot!(
            "cancel",
            answer(&questions, &response(json!({"action": "cancel"})))
        );
    }
}
