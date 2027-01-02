//! What a session waits on, as a phone needs it to offer the right buttons: the protocol's push
//! page, § "What `needsUser` waits on".

use serde::Serialize;
use uniji_protocol::elicitation::{
    ElicitationPropertySchema, ElicitationRequestedNotification, RaisedMode, choices,
    free_text_for, in_order, title_and_description,
};
use uniji_protocol::entry::v2;
use uniji_protocol::permission::PermissionRequestedNotification;
use uniji_protocol::session::{SessionInfo, SessionState};
use uniji_server::elicitation::is_secret;

use crate::asks::PendingAsk;

/// An ask a session waits on.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Waits {
    /// `None` where the ask has no words, or the server holding it does not say them.
    pub(crate) words: Option<String>,
    pub(super) ask: Ask,
}

/// The detail's `ask`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(untagged, rename_all_fields = "camelCase")]
pub(super) enum Ask {
    Command {
        permission_id: String,
        command: String,
        options: Vec<Offered>,
    },
    Question {
        elicitation_id: String,
        #[serde(flatten)]
        pick: Option<Pick>,
        #[serde(skip_serializing_if = "Option::is_none")]
        text_property: Option<String>,
    },
    /// An ask the phone answers nothing of: `{}`.
    Other {},
}

impl Default for Ask {
    fn default() -> Self {
        Self::Other {}
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Offered {
    option_id: String,
    kind: v2::PermissionOptionKind,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(super) struct Pick {
    property: String,
    choices: Vec<Offer>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(super) struct Offer {
    value: String,
    title: String,
}

/// The ask `row` waits on, `None` when it takes a prompt. `oldest` is absent where the server
/// does not say which ask waits, and where it was answered since `row` was read.
pub(crate) fn waits_on(row: &SessionInfo, oldest: Option<&PendingAsk>) -> Option<Waits> {
    match oldest {
        Some(ask) => Some(Waits::of(ask)),
        None => (!takes_prompt(row)).then(Waits::default),
    }
}

/// A `needsUser` with no `attention` is the server's own sentence for an ask held in the background.
fn takes_prompt(row: &SessionInfo) -> bool {
    *row.status() != SessionState::RequiresAction && row.uniji.attention.is_some()
}

impl Waits {
    fn of(ask: &PendingAsk) -> Self {
        let (words, ask) = match ask {
            PendingAsk::Permission { params, command } => permission(params, command.as_deref()),
            PendingAsk::Question(question) => (question_words(question), asked(question)),
        };
        Self {
            words: words
                .map(str::trim)
                .filter(|words| !words.is_empty())
                .map(str::to_string),
            ask,
        }
    }
}

/// `called` is the command of the call the request names. The title never stands in for it, since
/// some agents title every such request `Run command`.
fn permission<'a>(
    params: &'a PermissionRequestedNotification,
    called: Option<&'a str>,
) -> (Option<&'a str>, Ask) {
    let command = match &params.subject {
        Some(v2::RequestPermissionSubject::Command(subject)) => Some(subject.command.as_str()),
        _ => called,
    };
    let Some(command) = command.filter(|command| !command.trim().is_empty()) else {
        return (Some(&params.title), Ask::default());
    };
    let options = params
        .options
        .iter()
        .map(|option| Offered {
            option_id: option.option_id.to_string(),
            kind: option.kind.clone(),
        })
        .collect();
    let ask = Ask::Command {
        permission_id: params.permission_id.clone(),
        command: command.to_string(),
        options,
    };
    (Some(command), ask)
}

fn question_words(question: &ElicitationRequestedNotification) -> Option<&str> {
    if !question.message.trim().is_empty() {
        return Some(&question.message);
    }
    let form = in_order(&question.requested_schema);
    title_and_description(form.first()?.1)
        .0
        .filter(|title| !title.trim().is_empty())
}

fn asked(question: &ElicitationRequestedNotification) -> Ask {
    one_question(question).unwrap_or_default()
}

fn one_question(question: &ElicitationRequestedNotification) -> Option<Ask> {
    if question.mode != RaisedMode::Form {
        return None;
    }
    let schema = &question.requested_schema;
    let properties = in_order(schema);
    let (typed, own): (Vec<_>, Vec<_>) = properties
        .into_iter()
        .partition(|(_, property)| free_text_for(property).is_some());
    let [(key, property)] = own[..] else {
        return None;
    };
    let secret = schema.properties.keys().any(|key| is_secret(schema, key));
    if secret || !says_all(question, property) {
        return None;
    }
    let ElicitationPropertySchema::String(_) = property else {
        return None;
    };
    let typed = match typed[..] {
        [] => None,
        [(typed, _)] => Some(typed.to_string()),
        _ => return None,
    };
    let (pick, text_property) = match choices(property) {
        Some(offered) => {
            if offered.is_empty() || offered.iter().any(|choice| choice.preview.is_some()) {
                return None;
            }
            let choices = offered
                .iter()
                .map(|choice| Offer {
                    value: choice.value.to_string(),
                    title: choice.title.to_string(),
                })
                .collect();
            let property = key.to_string();
            (Some(Pick { property, choices }), typed)
        }
        None if typed.is_none() => (None, Some(key.to_string())),
        None => return None,
    };
    Some(Ask::Question {
        elicitation_id: question.elicitation_id.to_string(),
        pick,
        text_property,
    })
}

/// Whether the push's `body` holds the whole question. codex-acp sends one sentence as every
/// form's message, and the question as its property's description.
fn says_all(
    question: &ElicitationRequestedNotification,
    property: &ElicitationPropertySchema,
) -> bool {
    let (_, description) = title_and_description(property);
    question_words(question).is_some_and(|words| {
        description.is_none_or(|description| words.contains(description.trim()))
    })
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};
    use uniji_protocol::elicitation::ElicitationSchema;

    use super::*;
    use crate::asks::Kind as _;
    use crate::elicitation_lease::{Asked, Elicitation};
    use crate::permission::{Permission, RequestedPermission};

    fn permission_for(requested: &Value, command: Option<&str>) -> Waits {
        let asked = RequestedPermission {
            title: requested["title"].as_str().unwrap_or_default().to_string(),
            subject: serde_json::from_value(requested["subject"].clone()).expect("a subject"),
            options: serde_json::from_value(json!([
                {"optionId": "allow", "name": "Allow", "kind": "allow_once"},
                {"optionId": "always", "name": "Always", "kind": "allow_always"},
                {"optionId": "reject", "name": "Reject", "kind": "reject_once"},
            ]))
            .expect("options"),
            command: command.map(str::to_string),
            ..RequestedPermission::default()
        };
        let command = Permission::unsent(&asked);
        let params = Permission::params("perm-1".to_string(), "s".to_string(), asked);
        Waits::of(&PendingAsk::Permission {
            params: Box::new(params),
            command,
        })
    }

    fn question(message: &str, properties: &Value, url: Option<&str>) -> Waits {
        let requested_schema = match url {
            Some(_) => ElicitationSchema::default(),
            None => serde_json::from_value(json!({"type": "object", "properties": properties}))
                .expect("a form"),
        };
        let params = Elicitation::params(
            "elicitation-1".to_string(),
            "s".to_string(),
            Asked {
                tool_call_id: None,
                message: message.to_string(),
                requested_schema,
                url: url.map(str::to_string),
                deadline_at: None,
                meta: None,
            },
        );
        Waits::of(&PendingAsk::Question(Box::new(params)))
    }

    fn sent(waits: &Waits) -> Value {
        serde_json::to_value(&waits.ask).expect("JSON")
    }

    fn sent_for(properties: &Value) -> Value {
        sent(&question("Which store?", properties, None))
    }

    fn typed_for(property: &str) -> Value {
        json!({"type": "string", "_meta": {"sh.uniji/property": {"freeTextFor": property}}})
    }

    #[test]
    fn a_command_permission_says_the_command_and_its_options() {
        let waits = permission_for(&json!({"title": "Run command"}), Some("git status"));
        assert_eq!(waits.words.as_deref(), Some("git status"));
        assert_eq!(
            sent(&waits),
            json!({"permissionId": "perm-1", "command": "git status", "options": [
                {"optionId": "allow", "kind": "allow_once"},
                {"optionId": "always", "kind": "allow_always"},
                {"optionId": "reject", "kind": "reject_once"},
            ]})
        );
    }

    #[test]
    fn a_command_subject_is_the_command() {
        let subject = json!({"type": "command", "command": "ls", "cwd": "/repo"});
        let waits = permission_for(&json!({"title": "Run command", "subject": subject}), None);
        assert_eq!(waits.words.as_deref(), Some("ls"));
        assert_eq!(sent(&waits)["command"], "ls");
    }

    #[test]
    fn a_permission_naming_no_command_sends_its_title_and_an_empty_ask() {
        let waits = permission_for(&json!({"title": "Run command"}), None);
        assert_eq!(waits.words.as_deref(), Some("Run command"));
        assert_eq!(sent(&waits), json!({}));
        assert_eq!(permission_for(&json!({"title": " \n"}), None).words, None);
    }

    #[test]
    fn a_single_choice_says_its_choices_and_where_a_typed_answer_goes() {
        let store = json!({"type": "string", "title": "Store", "oneOf": [
            {"const": "pg", "title": "Postgres", "description": "The one in use"},
            {"const": "lite", "title": "SQLite"},
        ]});
        let choices = json!([
            {"value": "pg", "title": "Postgres"}, {"value": "lite", "title": "SQLite"},
        ]);
        assert_eq!(
            sent_for(&json!({"store": store})),
            json!({"elicitationId": "elicitation-1", "property": "store", "choices": choices})
        );
        assert_eq!(
            sent_for(&json!({"store": store, "other": typed_for("store")})),
            json!({"elicitationId": "elicitation-1", "property": "store", "choices": choices,
                "textProperty": "other"})
        );
    }

    #[test]
    fn a_lone_text_field_says_where_the_answer_goes() {
        assert_eq!(
            sent_for(&json!({"name": {"type": "string", "title": "Name"}})),
            json!({"elicitationId": "elicitation-1", "textProperty": "name"})
        );
    }

    #[test]
    fn several_questions_send_an_empty_ask() {
        let text = json!({"type": "string"});
        assert_eq!(sent_for(&json!({"a": text, "b": text})), json!({}));
    }

    #[test]
    fn a_multiple_choice_sends_an_empty_ask() {
        let many = json!({"type": "array", "items": {"type": "string", "enum": ["a", "b"]}});
        assert_eq!(sent_for(&json!({"many": many})), json!({}));
    }

    #[test]
    fn a_page_to_open_sends_an_empty_ask() {
        let waits = question("Sign in", &json!({}), Some("https://example.com"));
        assert_eq!(waits.words.as_deref(), Some("Sign in"));
        assert_eq!(sent(&waits), json!({}));
    }

    #[test]
    fn an_option_with_a_preview_sends_an_empty_ask() {
        let preview = json!({"sh.uniji/enumOption": {"preview": "Title: Watch a tree"}});
        let choice = json!({"type": "string", "oneOf": [
            {"const": "a", "title": "A"}, {"const": "b", "title": "B", "_meta": preview},
        ]});
        assert_eq!(sent_for(&json!({"choice": choice})), json!({}));
    }

    #[test]
    fn a_number_or_a_yes_or_no_sends_an_empty_ask() {
        for kind in ["number", "integer", "boolean"] {
            assert_eq!(sent_for(&json!({"n": {"type": kind}})), json!({}), "{kind}");
        }
    }

    #[test]
    fn a_secret_sends_an_empty_ask() {
        let secret = json!({"type": "string", "_meta": {"codex": {"isSecret": true}}});
        assert_eq!(sent_for(&json!({"token": secret})), json!({}));

        let mut typed = typed_for("store");
        typed["_meta"]["codex"] = json!({"isSecret": true});
        let store = json!({"type": "string", "enum": ["pg", "lite"]});
        let choice = json!({"store": store, "other": typed});
        assert_eq!(sent_for(&choice), json!({}));
    }

    #[test]
    fn a_question_its_message_does_not_ask_sends_an_empty_ask() {
        let store = json!({"store": {"type": "string", "description": "Which store?",
            "enum": ["pg", "lite"]}});
        let codex = question("Codex needs your input to continue.", &store, None);
        assert_eq!(sent(&codex), json!({}));
        assert_eq!(sent_for(&store)["property"], "store");

        let untold = question(" ", &json!({"name": {"type": "string"}}), None);
        assert_eq!((untold.words.as_deref(), sent(&untold)), (None, json!({})));
    }
}
