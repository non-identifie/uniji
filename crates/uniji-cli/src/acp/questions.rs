//! The daemon's questions, a permission or an elicitation, asked of the editor in turn: the
//! editor's answer goes back to the daemon, and the daemon's withdrawal withdraws it from the
//! editor. A question the editor cannot show stays with the other clients.

use agent_client_protocol::v1::schema::{
    ClientCapabilities, CreateElicitationRequest, RequestPermissionRequest,
};
use agent_client_protocol::{Client, v1::ConnectionTo};
use serde::de::Error as _;
use serde_json::{Value, json};
use uniji_protocol::envelope::RequestId;
use uniji_protocol::question::{CREATE_ELICITATION, REQUEST_PERMISSION};

const OPTION_KINDS: [&str; 4] = ["allow_once", "allow_always", "reject_once", "reject_always"];

/// What the editor's `initialize` declared it shows: elicitation modes, boolean options,
/// plans by id, compactions, notices, a terminal drawn from a call's `_meta` and sub-agents.
#[derive(Debug, Default, Clone, Copy)]
#[allow(clippy::struct_excessive_bools)] // Each is one capability the editor declared, read alone.
pub(super) struct Shows {
    forms: bool,
    urls: bool,
    pub(super) booleans: bool,
    pub(super) plans: bool,
    pub(super) compactions: bool,
    pub(super) notices: bool,
    pub(super) terminals: bool,
    pub(super) subagents: bool,
}

impl Shows {
    pub(super) fn of(capabilities: &ClientCapabilities) -> Self {
        let elicitation = capabilities.elicitation.as_ref();
        let session = capabilities.session.as_ref();
        Self {
            forms: elicitation.is_some_and(|shown| shown.form.is_some()),
            urls: elicitation.is_some_and(|shown| shown.url.is_some()),
            booleans: session
                .and_then(|session| session.config_options.as_ref())
                .is_some_and(|options| options.boolean.is_some()),
            plans: capabilities.plan.is_some(),
            compactions: session.is_some_and(|session| session.compaction.is_some()),
            notices: session.is_some_and(|session| session.notices.is_some()),
            terminals: capabilities
                .meta
                .as_ref()
                .is_some_and(|meta| meta.get("terminal_output") == Some(&Value::Bool(true))),
            subagents: capabilities.subagents.is_some(),
        }
    }
}

#[cfg(test)]
impl Shows {
    pub(super) fn drawing_terminals() -> Self {
        Self {
            terminals: true,
            ..Self::default()
        }
    }

    pub(super) fn showing_subagents() -> Self {
        Self {
            subagents: true,
            ..Self::default()
        }
    }
}

/// A question as the daemon asked it.
#[derive(Debug)]
pub(super) struct Asked {
    pub(super) id: RequestId,
    pub(super) method: String,
    pub(super) params: Value,
}

impl Asked {
    pub(super) fn session(&self) -> Option<&str> {
        self.params["sessionId"].as_str()
    }

    /// The tool call it is about, by the id the agent gave it.
    pub(super) fn tool_call(&self) -> Option<&str> {
        let subject = &self.params["subject"];
        [
            &subject["toolCall"]["toolCallId"],
            &subject["toolCallId"],
            &self.params["toolCallId"],
        ]
        .into_iter()
        .find_map(Value::as_str)
    }

    /// The `elicitationId` of a URL elicitation, which the daemon completes under it.
    pub(super) fn page(&self) -> Option<&str> {
        (self.method == CREATE_ELICITATION && self.params["mode"] == "url")
            .then(|| self.params["elicitationId"].as_str())
            .flatten()
    }
}

/// A question as the editor is asked it.
pub(super) enum Lowered {
    Permission(RequestPermissionRequest),
    Elicitation(CreateElicitationRequest),
}

impl Lowered {
    /// `None` for a question v1 cannot carry or the editor did not declare it shows.
    ///
    /// # Errors
    ///
    /// When the question does not decode as v1's.
    pub(super) fn of(asked: &Asked, shows: Shows) -> serde_json::Result<Option<Self>> {
        match asked.method.as_str() {
            REQUEST_PERMISSION => Ok(permission(&asked.params)?.map(Self::Permission)),
            CREATE_ELICITATION => {
                let declared = match asked.params["mode"].as_str() {
                    Some("form") => shows.forms,
                    Some("url") => shows.urls,
                    Some(_) => false,
                    None => return Err(serde_json::Error::custom("it names no `mode`")),
                };
                declared
                    .then(|| serde_json::from_value(asked.params.clone()))
                    .transpose()
                    .map(|request| request.map(Self::Elicitation))
            }
            _ => Ok(None),
        }
    }

    pub(super) async fn ask(
        self,
        editor: &ConnectionTo<Client>,
    ) -> Result<Value, agent_client_protocol::Error> {
        let answer = match self {
            Self::Permission(request) => {
                serde_json::to_value(editor.send_request(request).block_task().await?)
            }
            Self::Elicitation(request) => {
                serde_json::to_value(editor.send_request(request).block_task().await?)
            }
        };
        answer.map_err(agent_client_protocol::Error::into_internal_error)
    }
}

/// v1 asks permission for a tool call, so a request about anything else names one of its
/// own, and an option of a kind v1 lacks is left out.
fn permission(params: &Value) -> serde_json::Result<Option<RequestPermissionRequest>> {
    let subject = &params["subject"];
    let mut call = match subject["type"].as_str() {
        Some("tool_call") => subject["toolCall"].clone(),
        Some("command") => json!({
            "toolCallId": subject["toolCallId"],
            "kind": "execute",
            "rawInput": {"command": subject["command"], "cwd": subject["cwd"]},
        }),
        _ => json!({}),
    };
    if call["toolCallId"].is_null() {
        call["toolCallId"] = params["_meta"]["sh.uniji/permission"]["permissionId"].clone();
    }
    if call["title"].is_null() {
        call["title"] = params["title"].clone();
    }
    let mut options = params["options"].clone();
    if let Some(options) = options.as_array_mut() {
        let kinds = options.iter().all(|option| option["kind"].is_string());
        options.retain(|option| {
            option["kind"]
                .as_str()
                .is_some_and(|kind| OPTION_KINDS.contains(&kind))
        });
        if options.is_empty() {
            return if kinds {
                Ok(None)
            } else {
                Err(serde_json::Error::custom("an option names no `kind`"))
            };
        }
    }
    serde_json::from_value(json!({
        "sessionId": params["sessionId"],
        "toolCall": call,
        "options": options,
        "_meta": params["_meta"],
    }))
    .map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn asked(method: &str, params: Value) -> Asked {
        Asked {
            id: RequestId::Number(1),
            method: method.to_owned(),
            params,
        }
    }

    fn permission_asked(subject: &Value) -> Asked {
        asked(
            REQUEST_PERMISSION,
            json!({
                "sessionId": "s", "title": "Run the tests", "subject": subject,
                "options": [
                    {"optionId": "allow", "name": "Allow", "kind": "allow_once"},
                    {"optionId": "later", "name": "Later", "kind": "snooze"},
                ],
                "_meta": {"sh.uniji/permission": {"permissionId": "s/perm-1"}},
            }),
        )
    }

    fn lowered_call(subject: &Value) -> Value {
        let Ok(Some(Lowered::Permission(request))) =
            Lowered::of(&permission_asked(subject), Shows::default())
        else {
            panic!("a permission is always asked");
        };
        let request = serde_json::to_value(request).expect("serializes");
        assert_eq!(request["options"].as_array().map(Vec::len), Some(1));
        assert_eq!(
            request["_meta"]["sh.uniji/permission"]["permissionId"],
            "s/perm-1"
        );
        request["toolCall"].clone()
    }

    #[test]
    fn a_permission_names_its_call_or_one_of_its_own() {
        let call = lowered_call(&json!({"type": "tool_call", "toolCall": {"toolCallId": "c1"}}));
        assert_eq!(call["toolCallId"], "c1");
        assert_eq!(call["title"], "Run the tests");

        let call = lowered_call(&json!({"type": "command", "command": "cargo test", "cwd": "/r"}));
        assert_eq!(call["toolCallId"], "s/perm-1");
        assert_eq!(call["rawInput"]["command"], "cargo test");

        assert_eq!(lowered_call(&Value::Null)["toolCallId"], "s/perm-1");
    }

    #[test]
    fn an_elicitation_reaches_an_editor_declaring_its_mode() {
        let form = asked(
            CREATE_ELICITATION,
            json!({"sessionId": "s", "mode": "form", "message": "Pick",
                   "requestedSchema": {"type": "object", "properties": {}}}),
        );
        let url = asked(
            CREATE_ELICITATION,
            json!({"sessionId": "s", "mode": "url", "message": "Sign in",
                   "elicitationId": "e", "url": "https://example.com"}),
        );
        let forms = Shows {
            forms: true,
            ..Shows::default()
        };
        assert!(matches!(
            Lowered::of(&form, forms),
            Ok(Some(Lowered::Elicitation(_)))
        ));
        assert!(matches!(Lowered::of(&url, forms), Ok(None)));
        assert!(matches!(Lowered::of(&form, Shows::default()), Ok(None)));
    }

    #[test]
    fn a_question_that_does_not_read_as_v1_is_not_one_the_editor_cannot_show() {
        for options in [Value::Null, json!([{"optionId": "allow", "name": "Allow"}])] {
            let mut unread = permission_asked(&Value::Null);
            unread.params["options"] = options;
            assert!(Lowered::of(&unread, Shows::default()).is_err());
        }
        let modeless = asked(CREATE_ELICITATION, json!({"sessionId": "s"}));
        assert!(Lowered::of(&modeless, Shows::default()).is_err());

        let mut unshown = permission_asked(&Value::Null);
        unshown.params["options"] =
            json!([{"optionId": "later", "name": "Later", "kind": "snooze"}]);
        assert!(matches!(Lowered::of(&unshown, Shows::default()), Ok(None)));
    }
}
