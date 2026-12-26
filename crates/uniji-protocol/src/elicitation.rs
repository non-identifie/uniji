//! ACP's form elicitation, carried as ACP defines it, and the marks Uniji adds
//! to it.
//!
//! The form and the answer are ACP's own types, re-exported rather than
//! mirrored. Uniji adds the multi-client layer around them, in the params
//! below, [`FormMeta`] and [`PropertyMeta`]. The protocol specification's
//! *Elicitation* page states the rules.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use crate::RpcError;
use crate::meta::{self, key};
use crate::session::SessionId;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub use agent_client_protocol_schema::v2::{
    BooleanPropertySchema, CreateElicitationResponse, ElicitationAcceptAction, ElicitationAction,
    ElicitationContentValue, ElicitationId, ElicitationPropertySchema, ElicitationSchema,
    EnumOption, IntegerPropertySchema, Meta, MultiSelectItems, MultiSelectPropertySchema,
    NumberPropertySchema, OtherElicitationAction, StringMultiSelectItems, StringPropertySchema,
    TitledMultiSelectItems,
};

/// What Uniji marks on a form, under `sh.uniji/form`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct FormMeta {
    /// Every property's key, once, in the order the agent asks them.
    pub order: Vec<String>,
}

/// What Uniji marks on a string property, under `sh.uniji/property`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PropertyMeta {
    /// The property this one is the "type your own" field of.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub free_text_for: Option<String>,
}

/// What Uniji marks on an option of a choice property, under `sh.uniji/enumOption`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct EnumOptionMeta {
    /// Markdown shown under the option, to compare it with the others.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preview: Option<String>,
}

/// ACP's `mode` on a raised elicitation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum RaisedMode {
    /// A form the person fills in.
    #[default]
    Form,
    /// A page the person opens, outside the client.
    Url,
}

/// Whether a raised elicitation's form is absent, as a URL elicitation's is.
#[must_use]
pub fn asks_no_form(schema: &ElicitationSchema) -> bool {
    *schema == ElicitationSchema::default()
}

fn named_order(schema: &ElicitationSchema) -> impl Iterator<Item = &str> {
    schema
        .meta
        .as_ref()
        .and_then(|meta| meta.get(key::FORM)?.get("order")?.as_array())
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
}

/// The form's properties in the order to present them: the order [`FormMeta`]
/// names, then those it does not name, by key.
#[must_use]
pub fn in_order(schema: &ElicitationSchema) -> Vec<(&str, &ElicitationPropertySchema)> {
    let mut unnamed: BTreeMap<&str, &ElicitationPropertySchema> = schema
        .properties
        .iter()
        .map(|(key, property)| (key.as_str(), property))
        .collect();
    let mut ordered: Vec<_> = named_order(schema)
        .filter_map(|key| unnamed.remove_entry(key))
        .collect();
    ordered.extend(unnamed);
    ordered
}

/// Marks `schema` with the order its properties are asked in: the one it
/// already names, then `asked`, then the rest in member order. Its members
/// take that order too.
pub fn mark_order<'a>(schema: &mut ElicitationSchema, asked: impl IntoIterator<Item = &'a str>) {
    let mut seen = BTreeSet::new();
    let order: Vec<String> = named_order(schema)
        .map(str::to_string)
        .chain(asked.into_iter().map(str::to_string))
        .chain(schema.properties.keys().cloned())
        .filter(|key| schema.properties.contains_key(key) && seen.insert(key.clone()))
        .collect();
    for (at, key) in order.iter().enumerate() {
        if let Some(from) = schema.properties.get_index_of(key) {
            schema.properties.move_index(from, at);
        }
    }
    meta::update::<FormMeta>(&mut schema.meta, key::FORM, |held| held.order = order);
}

/// Drops the mark [`mark_order`] writes, leaving the order to the members.
pub fn unmark_order(schema: &mut ElicitationSchema) {
    if let Some(meta) = &mut schema.meta {
        meta.retain(|key, _| key != key::FORM);
        if meta.is_empty() {
            schema.meta = None;
        }
    }
}

/// The property a string property is the "type your own" field of, when a
/// server marked it in [`PropertyMeta`].
#[must_use]
pub fn free_text_for(property: &ElicitationPropertySchema) -> Option<&str> {
    let ElicitationPropertySchema::String(string) = property else {
        return None;
    };
    string
        .meta
        .as_ref()?
        .get(key::PROPERTY)?
        .get("freeTextFor")?
        .as_str()
}

/// Marks `property` as the typed answer for `target`, keeping every other
/// `_meta` key it carries.
pub fn mark_free_text_for(property: &mut StringPropertySchema, target: &str) {
    meta::update::<PropertyMeta>(&mut property.meta, key::PROPERTY, |held| {
        held.free_text_for = Some(target.to_string());
    });
}

/// The preview a server marked on `option` in [`EnumOptionMeta`].
#[must_use]
pub fn option_preview(option: &EnumOption) -> Option<&str> {
    option
        .meta
        .as_ref()?
        .get(key::ENUM_OPTION)?
        .get("preview")?
        .as_str()
}

/// Marks `option` with `preview`, keeping every other `_meta` key it carries.
pub fn mark_option_preview(option: &mut EnumOption, preview: &str) {
    meta::update::<EnumOptionMeta>(&mut option.meta, key::ENUM_OPTION, |held| {
        held.preview = Some(preview.to_string());
    });
}

/// What a one-line reading of a form leads with: its first property's
/// `title`, or that property's `description` when it has none.
#[must_use]
pub fn heading(schema: &ElicitationSchema) -> Option<&str> {
    let (title, description) = match in_order(schema).first()?.1 {
        ElicitationPropertySchema::String(p) => (&p.title, &p.description),
        ElicitationPropertySchema::Number(p) => (&p.title, &p.description),
        ElicitationPropertySchema::Integer(p) => (&p.title, &p.description),
        ElicitationPropertySchema::Boolean(p) => (&p.title, &p.description),
        ElicitationPropertySchema::Array(p) => (&p.title, &p.description),
        _ => return None,
    };
    [title, description]
        .into_iter()
        .flatten()
        .map(|text| text.trim())
        .find(|text| !text.is_empty())
}

/// Why a response does not fit the form it answers.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Unfit {
    /// The content key at fault.
    pub key: String,
    /// What is wrong, for a log.
    pub reason: String,
}

impl Unfit {
    fn at(key: &str, reason: String) -> Self {
        Self {
            key: key.to_string(),
            reason,
        }
    }

    /// The refusal of a response to `elicitation_id`, naming the key at fault.
    #[must_use]
    pub fn refusal(&self, elicitation_id: &str) -> RpcError {
        RpcError::answer_refused(format!("elicitation {elicitation_id}: {self}"), None)
            .with_member("key", &self.key)
    }
}

impl fmt::Display for Unfit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.reason)
    }
}

/// Checks an `accept`'s content against the form it answers; no other action,
/// one this build does not know included, carries anything to check. It does
/// not enforce `required`.
///
/// # Errors
///
/// Why the content does not fit: a key the form does not ask, a value of the
/// wrong type for its property, or a pick outside a property's options.
pub fn validate(
    schema: &ElicitationSchema,
    response: &CreateElicitationResponse,
) -> Result<(), Unfit> {
    let ElicitationAction::Accept(accepted) = &response.action else {
        return Ok(());
    };
    let Some(content) = &accepted.content else {
        return Ok(());
    };
    for (key, value) in content {
        let property = schema
            .properties
            .get(key)
            .ok_or_else(|| Unfit::at(key, format!("the form asks nothing under {key:?}")))?;
        check_value(key, property, value).map_err(|reason| Unfit::at(key, reason))?;
    }
    Ok(())
}

/// Checks an answer to a page to open: an `accept` agrees to open it, and carries no `content`,
/// not even an empty one.
///
/// # Errors
/// An `accept` with `content`, under the key `content`.
pub fn validate_page(response: &CreateElicitationResponse) -> Result<(), Unfit> {
    match &response.action {
        ElicitationAction::Accept(accepted) if accepted.content.is_some() => Err(Unfit::at(
            "content",
            "a page to open takes no content".to_string(),
        )),
        _ => Ok(()),
    }
}

fn check_value(
    key: &str,
    property: &ElicitationPropertySchema,
    value: &ElicitationContentValue,
) -> Result<(), String> {
    let mismatch = || Err(format!("{key:?} does not take {value:?}"));
    match (property, value) {
        (ElicitationPropertySchema::String(string), ElicitationContentValue::String(text)) => {
            if offered(string).is_some_and(|offered| !offered.contains(&text.as_str())) {
                return Err(format!("{text:?} is not an option of {key:?}"));
            }
            Ok(())
        }
        (
            ElicitationPropertySchema::Number(_),
            ElicitationContentValue::Number(_) | ElicitationContentValue::Integer(_),
        )
        | (ElicitationPropertySchema::Integer(_), ElicitationContentValue::Integer(_))
        | (ElicitationPropertySchema::Boolean(_), ElicitationContentValue::Boolean(_)) => Ok(()),
        (ElicitationPropertySchema::Array(multi), ElicitationContentValue::StringArray(picks)) => {
            let items = items_of(&multi.items)
                .ok_or_else(|| format!("{key:?} offers items this build cannot read"))?;
            match picks.iter().find(|pick| !items.contains(&pick.as_str())) {
                Some(pick) => Err(format!("{pick:?} is not an option of {key:?}")),
                None => Ok(()),
            }
        }
        _ => mismatch(),
    }
}

fn offered(string: &StringPropertySchema) -> Option<Vec<&str>> {
    if let Some(titled) = &string.one_of {
        return Some(titled.iter().map(|option| option.value.as_str()).collect());
    }
    string
        .enum_values
        .as_ref()
        .map(|values| values.iter().map(String::as_str).collect())
}

fn items_of(items: &MultiSelectItems) -> Option<Vec<&str>> {
    match items {
        MultiSelectItems::Titled(titled) => Some(
            titled
                .options
                .iter()
                .map(|option| option.value.as_str())
                .collect(),
        ),
        MultiSelectItems::String(plain) => Some(plain.values.iter().map(String::as_str).collect()),
        _ => None,
    }
}

/// An agent asking a person to fill in a form or open a page. The turn behind it is blocked
/// until a client answers.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ElicitationRequestedNotification {
    /// The session whose turn is waiting.
    pub session_id: SessionId,
    /// The server's id for this request, which an answer names.
    pub elicitation_id: ElicitationId,
    /// The tool call the form belongs to, when the agent scoped it to one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_call_id: Option<String>,
    /// How the agent asks.
    #[serde(default)]
    pub mode: RaisedMode,
    /// What the agent asks, as it worded it.
    pub message: String,
    /// The form to fill in; absent in URL mode.
    #[serde(default, skip_serializing_if = "asks_no_form")]
    pub requested_schema: ElicitationSchema,
    /// The page to open, in URL mode.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    /// Advisory: when the agent stops waiting. No server enforces it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_at: Option<u64>,
    /// The agent's own `_meta` on the request, relayed.
    #[serde(rename = "_meta", default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<Meta>,
}

/// Answer one pending elicitation. No `sessionId`, for the reason
/// [`RespondPermissionRequest`](crate::permission::RespondPermissionRequest) has none.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct RespondElicitationRequest {
    /// The elicitation answered.
    pub elicitation_id: ElicitationId,
    /// The person's answer, checked against the form.
    pub response: CreateElicitationResponse,
}

/// The empty result of answering an elicitation.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct RespondElicitationResponse {}

/// A pending elicitation ended, answered here, elsewhere, or withdrawn.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ElicitationResolvedNotification {
    /// The session the elicitation belonged to.
    pub session_id: SessionId,
    /// The elicitation that ended.
    pub elicitation_id: ElicitationId,
    /// The answer that ended it; `cancel` when it was withdrawn.
    pub response: CreateElicitationResponse,
}

/// The agent says the page a URL elicitation opened is done with. It reaches only the connections
/// asked the elicitation, as ACP's `elicitation/complete` under the server's id
/// ([`crate::question::elicitation_complete`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ElicitationCompleteNotification {
    /// The session the elicitation was raised in.
    pub session_id: SessionId,
    /// The elicitation whose page is done with.
    pub elicitation_id: ElicitationId,
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_typed_answer_mark_sits_under_its_meta_key() {
        let mut property = StringPropertySchema::new();
        mark_free_text_for(&mut property, "mode");
        assert_eq!(
            serde_json::to_value(&property).expect("encodes")["_meta"],
            serde_json::json!({"sh.uniji/property": {"freeTextFor": "mode"}})
        );
        assert_eq!(
            free_text_for(&ElicitationPropertySchema::String(property)),
            Some("mode")
        );
    }

    use super::*;
    use serde_json::json;

    fn form() -> ElicitationSchema {
        serde_json::from_value(json!({
            "type": "object",
            "properties": {
                "mode": {"type": "string", "oneOf": [{"const": "fast", "title": "Fast"}]},
                "mode_other": {"type": "string", "_meta": {"sh.uniji/property": {"freeTextFor": "mode"}}},
                "n": {"type": "number"},
                "count": {"type": "integer"},
                "ok": {"type": "boolean"},
                "targets": {"type": "array", "items": {"anyOf": [{"const": "ios", "title": "iOS"}]}}
            },
            "required": ["mode"]
        }))
        .expect("a form")
    }

    fn response(value: Value) -> CreateElicitationResponse {
        serde_json::from_value(value).expect("a response")
    }

    #[test]
    fn a_whole_answer_of_every_type_is_valid() {
        let answer = response(json!({"action": "accept", "content": {
            "mode": "fast", "mode_other": "and quickly", "n": 2.5, "count": 3,
            "ok": true, "targets": ["ios"]
        }}));
        assert_eq!(validate(&form(), &answer), Ok(()));
    }

    #[test]
    fn a_whole_number_answers_a_number_property() {
        let answer = response(json!({"action": "accept", "content": {"n": 3}}));
        assert_eq!(validate(&form(), &answer), Ok(()));
    }

    fn keys(schema: &ElicitationSchema) -> Vec<&str> {
        in_order(schema).into_iter().map(|(key, _)| key).collect()
    }

    #[test]
    fn a_form_is_read_in_the_order_it_names_then_by_key() {
        let mut schema: ElicitationSchema = serde_json::from_value(json!({
            "type": "object",
            "properties": {
                "b": {"type": "boolean"}, "a": {"type": "boolean"},
                "é": {"type": "boolean"}, "Z": {"type": "boolean"}
            }
        }))
        .expect("a form");
        assert_eq!(keys(&schema), ["Z", "a", "b", "é"], "no order: by key");
        schema.meta = json!({"sh.uniji/form": {"order": ["b", "gone", "é", "b", 3]}})
            .as_object()
            .cloned();
        assert_eq!(keys(&schema), ["b", "é", "Z", "a"]);
        schema.meta = json!({"sh.uniji/form": {"order": "b"}})
            .as_object()
            .cloned();
        assert_eq!(keys(&schema), ["Z", "a", "b", "é"], "unreadable: by key");
    }

    #[test]
    fn a_marked_form_names_every_property_once_and_holds_them_so() {
        let mut schema = form();
        schema.meta = json!({"vendor": 1}).as_object().cloned();
        mark_order(&mut schema, ["count", "gone", "mode", "count"]);
        let order = ["count", "mode", "mode_other", "n", "ok", "targets"];
        assert_eq!(keys(&schema), order);
        assert!(schema.properties.keys().eq(order));
        assert_eq!(
            serde_json::to_value(&schema.meta).expect("encodes"),
            json!({"vendor": 1, "sh.uniji/form": {"order": order}})
        );

        mark_order(&mut schema, ["targets"]);
        assert_eq!(keys(&schema), order, "the order it names already stands");

        unmark_order(&mut schema);
        assert!(schema.properties.keys().eq(order));
        assert_eq!(
            serde_json::to_value(&schema.meta).expect("encodes"),
            json!({"vendor": 1})
        );
    }

    #[test]
    fn a_refused_answer_names_the_key_at_fault() {
        let refused = |answer: Value| {
            validate(&form(), &response(answer))
                .expect_err("does not fit")
                .refusal("e1")
        };
        let wrong = refused(json!({"action": "accept", "content": {"count": 2.5}}));
        assert_eq!(wrong.code, crate::error_code::INVALID_PARAMS);
        assert_eq!(
            wrong.data,
            Some(json!({"reason": "answerRefused", "key": "count"}))
        );
        let unasked = refused(json!({"action": "accept", "content": {"unasked": "x"}}));
        assert_eq!(
            unasked.data,
            Some(json!({"reason": "answerRefused", "key": "unasked"}))
        );
    }

    #[test]
    fn required_is_not_enforced() {
        let answer = response(json!({"action": "accept", "content": {}}));
        assert_eq!(validate(&form(), &answer), Ok(()));
        let bare = response(json!({"action": "accept"}));
        assert_eq!(validate(&form(), &bare), Ok(()));
    }

    #[test]
    fn decline_and_cancel_carry_nothing_to_check() {
        for action in ["decline", "cancel"] {
            assert_eq!(
                validate(&form(), &response(json!({"action": action}))),
                Ok(())
            );
        }
    }

    #[test]
    fn what_the_form_does_not_offer_is_refused() {
        for content in [
            json!({"mode": "slow"}),
            json!({"unasked": "x"}),
            json!({"n": "three"}),
            json!({"count": 2.5}),
            json!({"ok": "yes"}),
            json!({"mode": ["fast"]}),
            json!({"targets": ["android"]}),
            json!({"targets": "ios"}),
        ] {
            let answer = response(json!({"action": "accept", "content": content}));
            assert!(validate(&form(), &answer).is_err(), "{content}");
        }
    }

    #[test]
    fn an_unknown_action_carries_nothing_to_check() {
        let answer = response(json!({"action": "defer", "content": {"unasked": "x"}}));
        assert_eq!(validate(&form(), &answer), Ok(()));
    }

    #[test]
    fn the_heading_is_the_first_propertys_title_then_its_description() {
        let titled: ElicitationSchema =
            serde_json::from_value(json!({"type": "object", "properties": {
                "a": {"type": "boolean", "title": "Proceed", "description": "Carry on?"},
                "b": {"type": "string", "title": "Later"}
            }}))
            .expect("a form");
        assert_eq!(heading(&titled), Some("Proceed"));
        let described: ElicitationSchema =
            serde_json::from_value(json!({"type": "object", "properties": {
                "a": {"type": "number", "title": " ", "description": "How many?"}
            }}))
            .expect("a form");
        assert_eq!(heading(&described), Some("How many?"));
        assert_eq!(heading(&ElicitationSchema::new()), None);
    }

    #[test]
    fn a_string_with_an_unknown_format_decodes() {
        let schema: ElicitationSchema =
            serde_json::from_value(json!({"type": "object", "properties": {
                "when": {"type": "string", "format": "_custom", "title": "When"}
            }}))
            .expect("an unknown format is not a decode failure");
        assert_eq!(heading(&schema), Some("When"));
        let answer = response(json!({"action": "accept", "content": {"when": "soon"}}));
        assert_eq!(validate(&schema, &answer), Ok(()));
    }

    #[test]
    fn marking_a_companion_keeps_its_other_meta() {
        let mut note = StringPropertySchema::new().meta(
            json!({"vendor": {"role": "user_note"}})
                .as_object()
                .cloned(),
        );
        mark_free_text_for(&mut note, "store");
        let property = ElicitationPropertySchema::String(note.clone());
        assert_eq!(free_text_for(&property), Some("store"));
        assert_eq!(
            note.meta.as_ref().and_then(|meta| meta.get("vendor")),
            Some(&json!({"role": "user_note"}))
        );
    }
}

#[cfg(test)]
mod requests_and_responses {
    use super::*;
    use serde_json::json;

    /// `_sh.uniji/elicitation/requested` relays `mode` and `_meta` as the agent sent
    /// them.
    #[test]
    fn an_elicitation_request_carries_its_mode_and_meta() {
        let meta = json!({"vendor": 1});
        let params = ElicitationRequestedNotification {
            session_id: "abc".to_string(),
            elicitation_id: ElicitationId::new("elicitation-1"),
            tool_call_id: None,
            mode: RaisedMode::Form,
            message: "Which?".to_string(),
            requested_schema: ElicitationSchema::new(),
            url: None,
            deadline_at: None,
            meta: meta.as_object().cloned(),
        };
        let wire = serde_json::to_value(&params).expect("serializes");
        assert_eq!(wire["mode"], "form");
        assert_eq!(wire["_meta"], meta);
        let back: ElicitationRequestedNotification = serde_json::from_value(wire).expect("decodes");
        assert_eq!(back, params);
    }

    #[test]
    fn a_response_is_tagged_by_action() {
        assert_eq!(
            serde_json::to_value(CreateElicitationResponse::new(
                crate::elicitation::ElicitationAction::Cancel
            ))
            .expect("serializes"),
            json!({"action": "cancel"})
        );
    }
}
