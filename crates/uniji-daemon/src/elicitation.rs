use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use agent_client_protocol::v1::schema::{
    CreateElicitationRequest, CreateElicitationResponse, Meta,
};
use serde_json::Value;
use uniji_protocol::elicitation::{
    ElicitationCompleteNotification, ElicitationId, ElicitationPropertySchema,
    ElicitationRequestedNotification, ElicitationSchema, EnumOption, MultiSelectItems,
    free_text_for, mark_free_text_for, mark_option_preview,
};
use uniji_protocol::event::Event;
use uniji_protocol::session::SessionId;
use uniji_server::air::AirName;

use crate::agent_auth::Logins;
use crate::state::SharedState;

/// A form property the daemon cannot show; carries the offending property key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Unrepresentable(pub String);

pub(crate) fn codex_meta(meta: Option<&Meta>) -> Option<&Meta> {
    meta?.get("codex")?.as_object()
}

fn companion_target(meta: Option<&Meta>) -> Option<&str> {
    if let Some(custom) = meta
        .and_then(|m| m.get(AirName::CustomAnswer.as_str()))
        .and_then(Value::as_object)
    {
        return custom.get("questionId").and_then(Value::as_str);
    }
    let codex = codex_meta(meta)?;
    if codex.get("role").and_then(Value::as_str) == Some("user_note") {
        return codex.get("questionId").and_then(Value::as_str);
    }
    None
}

fn is_choice(property: &ElicitationPropertySchema) -> bool {
    match property {
        ElicitationPropertySchema::String(string) => {
            string.one_of.is_some() || string.enum_values.is_some()
        }
        ElicitationPropertySchema::Array(_) => true,
        _ => false,
    }
}

/// claude-agent-acp 0.95+ writes `_askUserQuestionCustomAnswer` only for
/// `JetBrains` AIR, so to the daemon its companion is just `<question>_custom`.
fn unmarked_claude_companion(schema: &ElicitationSchema, key: &str) -> Option<String> {
    let ElicitationPropertySchema::String(string) = schema.properties.get(key)? else {
        return None;
    };
    if is_choice(&schema.properties[key]) || companion_target(string.meta.as_ref()).is_some() {
        return None;
    }
    let target = key.strip_suffix("_custom")?;
    is_choice(schema.properties.get(target)?).then(|| target.to_owned())
}

/// claude-agent-acp's key for an `AskUserQuestion` option's preview.
const CLAUDE_OPTION: &str = "_claude/askUserQuestionOption";

fn mark_claude_preview(option: &mut EnumOption) {
    let preview = option
        .meta
        .as_ref()
        .and_then(|meta| meta.get(CLAUDE_OPTION)?.get("preview")?.as_str())
        .map(str::to_owned);
    if let Some(preview) = preview {
        mark_option_preview(option, &preview);
    }
}

fn swap_if_codex(
    meta: Option<&Meta>,
    title: &mut Option<String>,
    description: &mut Option<String>,
) {
    if codex_meta(meta).is_some() {
        std::mem::swap(title, description);
    }
}

/// The agent's form as the daemon raises it: every adapter's companion marker also
/// written as the free-text marker a client reads, Claude's option previews as the
/// preview a client reads, and a property carrying `_meta.codex`
/// given back its header as `title` and its question as `description`.
///
/// Refuses a property of a type ACP does not define, a multi-select whose
/// items it cannot read, and a companion naming a property the form lacks.
pub(crate) fn normalize(
    mut schema: ElicitationSchema,
) -> Result<ElicitationSchema, Unrepresentable> {
    let unmarked: Vec<(String, String)> = schema
        .properties
        .keys()
        .filter_map(|key| Some((key.clone(), unmarked_claude_companion(&schema, key)?)))
        .collect();
    for (key, property) in &mut schema.properties {
        match property {
            ElicitationPropertySchema::String(string) => {
                let target = companion_target(string.meta.as_ref())
                    .map(str::to_owned)
                    .or_else(|| {
                        unmarked
                            .iter()
                            .find(|(companion, _)| companion == key)
                            .map(|(_, target)| target.clone())
                    });
                for option in string.one_of.iter_mut().flatten() {
                    mark_claude_preview(option);
                }
                if let Some(target) = target {
                    mark_free_text_for(string, &target);
                } else {
                    swap_if_codex(
                        string.meta.as_ref(),
                        &mut string.title,
                        &mut string.description,
                    );
                }
            }
            ElicitationPropertySchema::Number(number) => swap_if_codex(
                number.meta.as_ref(),
                &mut number.title,
                &mut number.description,
            ),
            ElicitationPropertySchema::Integer(integer) => swap_if_codex(
                integer.meta.as_ref(),
                &mut integer.title,
                &mut integer.description,
            ),
            ElicitationPropertySchema::Boolean(boolean) => swap_if_codex(
                boolean.meta.as_ref(),
                &mut boolean.title,
                &mut boolean.description,
            ),
            ElicitationPropertySchema::Array(multi) => {
                if !matches!(
                    multi.items,
                    MultiSelectItems::Titled(_) | MultiSelectItems::String(_)
                ) {
                    return Err(Unrepresentable(key.clone()));
                }
                if let MultiSelectItems::Titled(titled) = &mut multi.items {
                    titled.options.iter_mut().for_each(mark_claude_preview);
                }
                swap_if_codex(
                    multi.meta.as_ref(),
                    &mut multi.title,
                    &mut multi.description,
                );
            }
            _ => return Err(Unrepresentable(key.clone())),
        }
    }
    for (key, property) in &schema.properties {
        if let Some(target) = free_text_for(property)
            && (target == key || !schema.properties.contains_key(target))
        {
            return Err(Unrepresentable(key.clone()));
        }
    }
    Ok(schema)
}

pub(crate) fn deadline_from_meta(meta: Option<&Meta>, now_ms: u64) -> Option<u64> {
    let ms = codex_meta(meta)?.get("autoResolutionMs")?.as_u64()?;
    Some(now_ms.saturating_add(ms))
}

/// Whether no turn waits for the form: codex-acp's mark on a `request_user_input_async` question.
pub(crate) fn is_async(meta: Option<&Meta>) -> bool {
    codex_meta(meta)
        .and_then(|codex| codex.get("delivery"))
        .is_some_and(|delivery| delivery == "async")
}

/// `elicitation/create` with the order its form asks in, which ACP v1's schema
/// type does not keep.
#[derive(Debug, Clone)]
pub(crate) struct OrderedForm {
    pub(crate) request: CreateElicitationRequest,
    pub(crate) order: Vec<String>,
}

impl agent_client_protocol::JsonRpcMessage for OrderedForm {
    fn matches_method(method: &str) -> bool {
        CreateElicitationRequest::matches_method(method)
    }

    fn method(&self) -> &str {
        self.request.method()
    }

    fn to_untyped_message(
        &self,
    ) -> Result<agent_client_protocol::UntypedMessage, agent_client_protocol::Error> {
        self.request.to_untyped_message()
    }

    fn parse_message(
        method: &str,
        params: &serde_json::Value,
    ) -> Result<Self, agent_client_protocol::Error> {
        let order = params
            .pointer("/requestedSchema/properties")
            .and_then(serde_json::Value::as_object)
            .map(|properties| properties.keys().cloned().collect())
            .unwrap_or_default();
        Ok(Self {
            request: CreateElicitationRequest::parse_message(method, params)?,
            order,
        })
    }
}

impl agent_client_protocol::JsonRpcRequest for OrderedForm {
    type Response = CreateElicitationResponse;
}

/// The URL elicitations an adapter's connection raised, by the agent's own id, until the agent
/// completes them: `elicitation/complete` names the agent's id, and a client knows the daemon's.
#[derive(Debug, Clone, Default)]
pub(crate) struct UrlAsks(Arc<Mutex<HashMap<String, (SessionId, ElicitationId)>>>);

impl UrlAsks {
    fn held(&self) -> MutexGuard<'_, HashMap<String, (SessionId, ElicitationId)>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn raised(&self, agents: String, params: &ElicitationRequestedNotification) {
        self.held().insert(
            agents,
            (params.session_id.clone(), params.elicitation_id.clone()),
        );
    }

    fn complete(&self, agents: &str) -> Option<ElicitationCompleteNotification> {
        let (session_id, elicitation_id) = self.held().remove(agents)?;
        Some(ElicitationCompleteNotification {
            session_id,
            elicitation_id,
        })
    }
}

/// What an adapter's connection raises its agent's elicitations with.
#[derive(Clone)]
pub(crate) struct Eliciting {
    pub(crate) state: Arc<SharedState>,
    pub(crate) adapter: String,
    pub(crate) urls: UrlAsks,
    pub(crate) logins: Logins,
}

impl Eliciting {
    pub(crate) fn new(state: Arc<SharedState>, adapter: String) -> Self {
        Self {
            state,
            adapter,
            urls: UrlAsks::default(),
            logins: Logins::default(),
        }
    }

    /// The agent's `elicitation/complete`, told under the daemon's id; one it never raised, or
    /// already completed, tells nothing.
    pub(crate) fn complete(&self, agents: &str) {
        if self.logins.complete(agents) {
            return;
        }
        if let Some(completed) = self.urls.complete(agents) {
            self.state.publish(Event::ElicitationComplete(completed));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};
    use uniji_protocol::elicitation::StringPropertySchema;

    fn form(properties: Value, required: Option<Vec<&str>>) -> ElicitationSchema {
        let mut v = json!({"type": "object"});
        v["properties"] = properties;
        if let Some(r) = required {
            v["required"] = json!(r);
        }
        serde_json::from_value(v).unwrap()
    }

    fn string<'a>(schema: &'a ElicitationSchema, key: &str) -> &'a StringPropertySchema {
        match &schema.properties[key] {
            ElicitationPropertySchema::String(string) => string,
            other => panic!("{key} is not a string: {other:?}"),
        }
    }

    fn claude_set() -> ElicitationSchema {
        form(
            json!({
                "question_0": {
                    "type": "string", "title": "Store", "description": "Which store?",
                    "oneOf": [
                        {"const": "Postgres", "title": "Postgres", "description": "Relational",
                         "_meta": {"_claude/askUserQuestionOption": {"preview": "CREATE TABLE t ();"}}},
                        {"const": "SQLite", "title": "SQLite"}
                    ]
                },
                "question_0_custom": {
                    "type": "string", "title": "Other",
                    "description": "Type your own answer… (optional).",
                    "_meta": {"_askUserQuestionCustomAnswer":
                        {"questionId": "question_0", "isCustomAnswer": true}}
                },
                "question_1": {
                    "type": "array", "title": "Cache", "description": "Which cache?",
                    "items": {"anyOf": [
                        {"const": "Redis, not Memcached", "title": "Redis, not Memcached",
                         "_meta": {"_claude/askUserQuestionOption": {"preview": "SET k v"}}},
                        {"const": "None", "title": "None"}
                    ]}
                }
            }),
            None,
        )
    }

    fn codex_set() -> ElicitationSchema {
        form(
            json!({
                "store": {
                    "type": "string", "title": "Which store?", "description": "Store",
                    "_meta": {"codex": {"isOther": true, "isSecret": false}},
                    "oneOf": [
                        {"const": "Postgres", "title": "Postgres"},
                        {"const": "Other", "title": "Other"}
                    ]
                },
                "store_note": {
                    "type": "string", "title": "Additional answer or note",
                    "_meta": {"codex": {"questionId": "store", "role": "user_note",
                                        "isSecret": false}}
                },
                "retries": {
                    "type": "integer", "title": "How many retries?", "description": "Retries",
                    "_meta": {"codex": {"isOther": false}}
                }
            }),
            Some(vec!["store"]),
        )
    }

    #[test]
    fn a_claude_companion_is_marked_and_keeps_its_own_marker() {
        let normalized = normalize(claude_set()).unwrap();
        let custom = &normalized.properties["question_0_custom"];
        assert_eq!(free_text_for(custom), Some("question_0"));
        assert!(
            string(&normalized, "question_0_custom")
                .meta
                .as_ref()
                .is_some_and(|meta| meta.contains_key("_askUserQuestionCustomAnswer"))
        );
        assert_eq!(free_text_for(&normalized.properties["question_0"]), None);
        assert_eq!(
            string(&normalized, "question_0").title.as_deref(),
            Some("Store"),
            "a property without `_meta.codex` keeps its title"
        );
    }

    #[test]
    fn a_claude_option_preview_is_marked_and_keeps_its_own_key() {
        let normalized = normalize(claude_set()).unwrap();
        let options = string(&normalized, "question_0").one_of.as_ref().unwrap();
        assert_eq!(
            uniji_protocol::elicitation::option_preview(&options[0]),
            Some("CREATE TABLE t ();")
        );
        assert!(
            options[0]
                .meta
                .as_ref()
                .is_some_and(|meta| meta.contains_key(CLAUDE_OPTION))
        );
        assert_eq!(
            uniji_protocol::elicitation::option_preview(&options[1]),
            None
        );
        let ElicitationPropertySchema::Array(multi) = &normalized.properties["question_1"] else {
            panic!("question_1 is a multi-select");
        };
        let MultiSelectItems::Titled(titled) = &multi.items else {
            panic!("titled items");
        };
        assert_eq!(
            uniji_protocol::elicitation::option_preview(&titled.options[0]),
            Some("SET k v"),
            "a multi-select's options are marked too"
        );
    }

    #[test]
    fn a_claude_companion_sent_without_its_marker_is_still_a_companion() {
        let s = form(
            json!({
                "question_0": {"type": "string", "title": "Weekend trip",
                    "oneOf": [{"const": "Yes", "title": "Yes"}]},
                "question_0_custom": {"type": "string", "title": "Other"},
                "question_1": {"type": "array", "title": "Packing list",
                    "items": {"anyOf": [{"const": "No", "title": "No"}]}},
                "question_1_custom": {"type": "string", "title": "Other"},
                "free_custom": {"type": "string"},
                "free": {"type": "string"}
            }),
            None,
        );
        let normalized = normalize(s).unwrap();
        let target = |key: &str| free_text_for(&normalized.properties[key]);
        assert_eq!(target("question_0_custom"), Some("question_0"));
        assert_eq!(target("question_1_custom"), Some("question_1"));
        assert_eq!(target("free_custom"), None, "only a choice has a companion");
    }

    #[test]
    fn a_codex_property_gets_its_header_back_as_the_title() {
        let normalized = normalize(codex_set()).unwrap();
        let store = string(&normalized, "store");
        assert_eq!(store.title.as_deref(), Some("Store"));
        assert_eq!(store.description.as_deref(), Some("Which store?"));
        let ElicitationPropertySchema::Integer(retries) = &normalized.properties["retries"] else {
            panic!("an integer stays an integer");
        };
        assert_eq!(retries.title.as_deref(), Some("Retries"));
        let note = string(&normalized, "store_note");
        assert_eq!(
            free_text_for(&normalized.properties["store_note"]),
            Some("store")
        );
        assert_eq!(
            note.title.as_deref(),
            Some("Additional answer or note"),
            "a companion is a label, not a question, and is not swapped"
        );
        assert_eq!(normalized.required, Some(vec!["store".to_string()]));
    }

    #[test]
    fn every_type_acp_defines_is_representable() {
        let s = form(
            json!({
                "n": {"type": "number", "title": "How many"},
                "count": {"type": "integer"},
                "ok": {"type": "boolean"},
                "tags": {"type": "array", "items": {"type": "string", "enum": ["a", "b"]}}
            }),
            None,
        );
        assert_eq!(normalize(s.clone()), Ok(s));
    }

    #[test]
    fn a_type_acp_does_not_define_is_unrepresentable() {
        let s = form(json!({"where": {"type": "object"}}), None);
        assert_eq!(normalize(s), Err(Unrepresentable("where".into())));
    }

    #[test]
    fn a_companion_naming_a_missing_property_is_unrepresentable() {
        let s = form(
            json!({"x_note": {"type": "string",
                "_meta": {"codex": {"questionId": "x", "role": "user_note"}}}}),
            None,
        );
        assert_eq!(normalize(s), Err(Unrepresentable("x_note".into())));
    }

    #[test]
    fn an_agents_own_uniji_marker_naming_nothing_is_unrepresentable() {
        let s = form(
            json!({"note": {"type": "string", "_meta": {"sh.uniji/property": {"freeTextFor": "gone"}}}}),
            None,
        );
        assert_eq!(normalize(s), Err(Unrepresentable("note".into())));
    }

    #[test]
    fn codex_deadline_is_now_plus_auto_resolution() {
        let meta = json!({"codex": {"autoResolutionMs": 60000}});
        let none = json!({"codex": {"autoResolutionMs": null}});
        assert_eq!(deadline_from_meta(meta.as_object(), 1000), Some(61000));
        assert_eq!(deadline_from_meta(none.as_object(), 1000), None);
        assert_eq!(deadline_from_meta(None, 1000), None);
    }
}
