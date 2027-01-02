//! ACP's session config options. Their vocabulary is the agent's: nothing here names a model, a
//! mode or a level. The protocol specification's *Session config options* page states the rules.

use std::path::PathBuf;

pub use agent_client_protocol_schema::v2::{
    InitialSessionConfigOption, OtherSessionConfigKind, OtherSessionConfigOptionValue,
    SessionConfigBoolean, SessionConfigId, SessionConfigKind, SessionConfigOption,
    SessionConfigOptionCategory, SessionConfigOptionValue, SessionConfigSelect,
    SessionConfigSelectGroup, SessionConfigSelectOption, SessionConfigSelectOptions,
    SessionConfigValueId, SessionOptionsResponse, SetSessionConfigOptionRequest,
    SetSessionConfigOptionResponse,
};

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::initialize::Meta;
use crate::meta::{self, key};
use crate::session::{SessionId, SettingReading, SettingValue};

/// What Uniji marks on an option, under `sh.uniji/option`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct OptionMeta {
    /// The session cannot change it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_only: Option<bool>,
}

/// Whether the session cannot change `option`.
#[must_use]
pub fn is_read_only(option: &SessionConfigOption) -> bool {
    meta::member(option.meta.as_ref(), key::OPTION, "readOnly").and_then(serde_json::Value::as_bool)
        == Some(true)
}

/// `option` marked as one the session cannot change, keeping every other `_meta` key.
#[must_use]
pub fn marked_read_only(mut option: SessionConfigOption) -> SessionConfigOption {
    meta::update::<OptionMeta>(&mut option.meta, key::OPTION, |held| {
        held.read_only = Some(true);
    });
    option
}

/// What Uniji marks on a select's choice, under `sh.uniji/choice`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ChoiceMeta {
    /// The value its agent starts at when none is chosen.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default: Option<bool>,
    /// In a `thought_level` select, the level advised for the session's model; in a `model` select,
    /// the model the agent advises.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recommended: Option<bool>,
    /// The model family a ladder stop stands for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ladder: Option<String>,
    /// Default effort beside a model row.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
}

fn marked_true(choice: &SessionConfigSelectOption, name: &str) -> bool {
    meta::member(choice.meta.as_ref(), key::CHOICE, name).and_then(serde_json::Value::as_bool)
        == Some(true)
}

fn marked(
    mut choice: SessionConfigSelectOption,
    change: impl FnOnce(&mut ChoiceMeta),
) -> SessionConfigSelectOption {
    meta::update(&mut choice.meta, key::CHOICE, change);
    choice
}

/// Whether `choice` is the value its agent starts at when none is chosen.
#[must_use]
pub fn is_default(choice: &SessionConfigSelectOption) -> bool {
    marked_true(choice, "default")
}

/// `choice` marked as its agent's default, keeping every other `_meta` key.
#[must_use]
pub fn marked_default(choice: SessionConfigSelectOption) -> SessionConfigSelectOption {
    marked(choice, |held| held.default = Some(true))
}

/// Whether `choice` is marked as the level or the model advised.
#[must_use]
pub fn is_recommended(choice: &SessionConfigSelectOption) -> bool {
    marked_true(choice, "recommended")
}

/// `choice` marked as the level or the model advised, keeping every other `_meta` key.
#[must_use]
pub fn marked_recommended(choice: SessionConfigSelectOption) -> SessionConfigSelectOption {
    marked(choice, |held| held.recommended = Some(true))
}

/// `choice` without its recommended mark, keeping every other `_meta` key.
#[must_use]
pub fn unmarked_recommended(choice: SessionConfigSelectOption) -> SessionConfigSelectOption {
    marked(choice, |held| held.recommended = None)
}

/// The `ladder` string on a model choice.
#[must_use]
pub fn ladder_stop(choice: &SessionConfigSelectOption) -> Option<&str> {
    meta::member(choice.meta.as_ref(), key::CHOICE, "ladder")?.as_str()
}

/// Marks `choice` as the ladder stop of `family`.
#[must_use]
pub fn marked_ladder(choice: SessionConfigSelectOption, family: &str) -> SessionConfigSelectOption {
    marked(choice, |held| held.ladder = Some(family.to_string()))
}

/// The default effort beside a model row.
#[must_use]
pub fn default_effort(choice: &SessionConfigSelectOption) -> Option<&str> {
    meta::member(choice.meta.as_ref(), key::CHOICE, "effort")?.as_str()
}

/// Each option's current value as its own words say it.
#[must_use]
pub fn readings(options: &[SessionConfigOption]) -> Vec<SettingReading> {
    options
        .iter()
        .filter_map(|option| {
            let value = match &option.kind {
                SessionConfigKind::Select(select) => SettingValue::Label(chosen_name(select)),
                SessionConfigKind::Boolean(boolean) => SettingValue::Toggle(boolean.current_value),
                _ => return None,
            };
            Some(SettingReading {
                config_id: option.config_id.clone(),
                name: option.name.clone(),
                category: option.category.clone(),
                value,
            })
        })
        .collect()
}

/// Every choice of a select, in declared order across its groups.
#[must_use]
pub fn choices(options: &SessionConfigSelectOptions) -> Vec<&SessionConfigSelectOption> {
    match options {
        SessionConfigSelectOptions::Ungrouped(choices) => choices.iter().collect(),
        SessionConfigSelectOptions::Grouped(groups) => {
            groups.iter().flat_map(|group| &group.options).collect()
        }
        _ => Vec::new(),
    }
}

/// [`choices`], to change in place.
#[must_use]
pub fn choices_mut(
    options: &mut SessionConfigSelectOptions,
) -> Vec<&mut SessionConfigSelectOption> {
    match options {
        SessionConfigSelectOptions::Ungrouped(choices) => choices.iter_mut().collect(),
        SessionConfigSelectOptions::Grouped(groups) => groups
            .iter_mut()
            .flat_map(|group| &mut group.options)
            .collect(),
        _ => Vec::new(),
    }
}

/// The first select of `category`, with the option that holds it.
#[must_use]
pub fn select_by_category<'a>(
    options: &'a [SessionConfigOption],
    category: &SessionConfigOptionCategory,
) -> Option<(&'a SessionConfigOption, &'a SessionConfigSelect)> {
    options.iter().find_map(|option| match &option.kind {
        SessionConfigKind::Select(select) if option.category.as_ref() == Some(category) => {
            Some((option, select))
        }
        _ => None,
    })
}

fn chosen_name(select: &SessionConfigSelect) -> String {
    choices(&select.options)
        .into_iter()
        .find(|choice| choice.value == select.current_value)
        .map_or_else(
            || select.current_value.0.to_string(),
            |choice| choice.name.clone(),
        )
}

/// ACP's `session/options` request: the options a session would start with,
/// asked before it exists.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionOptionsRequest {
    /// The working directory, as on `session/new`; options can depend on it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<PathBuf>,
    /// Passed to the agent, or refused when the server offers no roots or, with `sessionId`,
    /// when they are not that session's.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub additional_directories: Vec<PathBuf>,
    /// Present asks for that session's current set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<SessionId>,
    /// Uniji's members under [`key::SESSION_OPTIONS`], as [`SessionOptionsMeta`].
    #[serde(
        rename = "_meta",
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "session_options_meta"
    )]
    pub meta: Option<Meta>,
}

fn session_options_meta<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<Meta>, D::Error> {
    meta::object_holding::<SessionOptionsMeta, D>(d, key::SESSION_OPTIONS)
}

/// What Uniji adds to `session/options`, under [`key::SESSION_OPTIONS`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionOptionsMeta {
    /// Absent means the server's default agent.
    #[serde(default, rename = "agent", skip_serializing_if = "Option::is_none")]
    pub adapter: Option<String>,
    /// Starting values, as `session/new` would take them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub config_options: Vec<InitialSessionConfigOption>,
}

impl SessionOptionsRequest {
    /// Decodes the object once; read every member off the result. Absent is
    /// the default.
    #[must_use]
    pub fn uniji(&self) -> SessionOptionsMeta {
        meta::get(self.meta.as_ref(), key::SESSION_OPTIONS).unwrap_or_default()
    }

    /// `None` leaves the default adapter.
    #[must_use]
    pub fn with_adapter(mut self, adapter: impl Into<Option<String>>) -> Self {
        if let Some(adapter) = adapter.into() {
            meta::update::<SessionOptionsMeta>(&mut self.meta, key::SESSION_OPTIONS, |held| {
                held.adapter = Some(adapter);
            });
        }
        self
    }

    /// Sets the starting values, keeping every other member.
    #[must_use]
    pub fn with_starting_values(mut self, values: Vec<InitialSessionConfigOption>) -> Self {
        meta::update::<SessionOptionsMeta>(&mut self.meta, key::SESSION_OPTIONS, |held| {
            held.config_options = values;
        });
        self
    }
}

/// What Uniji adds to `session/set_config_option`, under [`key::SESSION_SET_CONFIG_OPTION`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionSetConfigOptionMeta {
    /// The `confirm` of the refusal a person has confirmed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confirm: Option<String>,
}

/// Uniji's members of ACP's `session/set_config_option` request.
pub trait SetSessionConfigOptionRequestExt {
    /// Absent is the default.
    #[must_use]
    fn uniji(&self) -> SessionSetConfigOptionMeta;

    /// `None` leaves `confirm` absent.
    #[must_use]
    fn with_confirm(self, confirm: Option<String>) -> Self;
}

impl SetSessionConfigOptionRequestExt for SetSessionConfigOptionRequest {
    fn uniji(&self) -> SessionSetConfigOptionMeta {
        meta::get(self.meta.as_ref(), key::SESSION_SET_CONFIG_OPTION).unwrap_or_default()
    }

    fn with_confirm(mut self, confirm: Option<String>) -> Self {
        if confirm.is_some() {
            meta::update::<SessionSetConfigOptionMeta>(
                &mut self.meta,
                key::SESSION_SET_CONFIG_OPTION,
                |held| held.confirm = confirm,
            );
        }
        self
    }
}

/// A session's configuration options, as they now stand.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionConfigChangedNotification {
    /// The session whose options changed.
    pub session_id: SessionId,
    /// The whole option set, each at its current value.
    pub config_options: Vec<SessionConfigOption>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn choice(id: &str, name: &str) -> SessionConfigSelectOption {
        SessionConfigSelectOption::new(id, name)
    }

    #[test]
    fn a_read_only_boolean_stays_a_boolean_under_its_mark() {
        let fast = SessionConfigOption::boolean("fast", "Fast", true);
        assert!(!is_read_only(&fast));
        let fixed = marked_read_only(fast);
        assert!(is_read_only(&fixed));
        assert_eq!(
            serde_json::to_value(&fixed).expect("serializes"),
            serde_json::json!({"configId": "fast", "name": "Fast", "type": "boolean",
                "currentValue": true, "_meta": {"sh.uniji/option": {"readOnly": true}}})
        );
    }

    #[test]
    fn only_a_true_mark_makes_an_option_read_only() {
        for mark in [serde_json::json!(false), serde_json::json!("true")] {
            let option: SessionConfigOption = serde_json::from_value(serde_json::json!({
                "configId": "fast", "name": "Fast", "type": "boolean", "currentValue": true,
                "_meta": {"sh.uniji/option": {"readOnly": mark}}}))
            .expect("decodes");
            assert!(!is_read_only(&option), "{mark}");
        }
    }

    #[test]
    fn a_select_reads_as_its_choices_name() {
        let option = SessionConfigOption::select(
            "model",
            "Model",
            "model-b-1",
            vec![
                SessionConfigSelectGroup::new(
                    "current",
                    "Current",
                    vec![choice("model-a-2", "Model A 2")],
                ),
                SessionConfigSelectGroup::new(
                    "older",
                    "Older",
                    vec![choice("model-b-1", "Model B 1")],
                ),
            ],
        )
        .category(Some(SessionConfigOptionCategory::Model));
        assert_eq!(
            readings(&[option]),
            [SettingReading {
                config_id: SessionConfigId::new("model"),
                name: "Model".to_string(),
                category: Some(SessionConfigOptionCategory::Model),
                value: SettingValue::Label("Model B 1".to_string()),
            }]
        );
    }

    #[test]
    fn a_category_finds_its_first_select_and_no_boolean() {
        let model = SessionConfigOptionCategory::Model;
        let switch = SessionConfigOption::boolean("fast", "Fast", true).category(model.clone());
        let select = SessionConfigOption::select("model", "Model", "a", vec![choice("a", "A")])
            .category(model.clone());
        let options = [switch, select];
        let (option, _) = select_by_category(&options, &model).expect("a select");
        assert_eq!(option.config_id, SessionConfigId::new("model"));
        assert!(select_by_category(&options, &SessionConfigOptionCategory::Mode).is_none());
    }

    #[test]
    fn a_boolean_reads_as_its_value() {
        let option = SessionConfigOption::boolean("feature:fast", "Fast mode", true);
        assert_eq!(readings(&[option])[0].value, SettingValue::Toggle(true));
    }

    #[test]
    fn a_value_missing_from_the_choices_reads_as_its_id() {
        let option =
            SessionConfigOption::select("mode", "Mode", "plan", vec![choice("auto", "Auto")]);
        assert_eq!(
            readings(&[option])[0].value,
            SettingValue::Label("plan".to_string())
        );
    }

    #[test]
    fn a_default_choice_is_marked_under_its_meta_key() {
        let marked = marked_default(choice("medium", "Medium"));
        assert!(is_default(&marked));
        assert_eq!(
            serde_json::to_value(&marked).expect("serializes"),
            serde_json::json!({"value": "medium", "name": "Medium", "_meta": {"sh.uniji/choice": {"default": true}}})
        );
        assert!(!is_default(&choice("high", "High")));
    }

    #[test]
    fn a_model_choice_round_trips_its_default_effort() {
        let mut marked = choice("provider-a:model-large", "Large");
        meta::update::<ChoiceMeta>(&mut marked.meta, key::CHOICE, |held| {
            held.effort = Some("Medium".to_string());
        });
        let decoded: SessionConfigSelectOption =
            serde_json::from_value(serde_json::to_value(&marked).expect("serializes"))
                .expect("decodes");
        assert_eq!(default_effort(&decoded), Some("Medium"));

        let bare = choice("default", "Auto");
        assert_eq!(default_effort(&bare), None);

        let wrong: SessionConfigSelectOption = serde_json::from_value(serde_json::json!({
            "value": "provider-a:model-large",
            "name": "Large",
            "_meta": {"sh.uniji/choice": {"effort": true}},
        }))
        .expect("decodes");
        assert_eq!(default_effort(&wrong), None);
    }

    #[test]
    fn marking_a_default_keeps_its_other_meta() {
        let json = serde_json::json!({
            "value": "low", "name": "Low",
            "_meta": {"vendor": 1, "sh.uniji/choice": {"ladder": "x"}},
        });
        let marked = marked_default(serde_json::from_value(json).expect("decodes"));
        assert_eq!(
            serde_json::to_value(&marked).expect("serializes")["_meta"],
            serde_json::json!({"vendor": 1, "sh.uniji/choice": {"ladder": "x", "default": true}})
        );
    }

    #[test]
    fn a_recommended_choice_is_marked_under_its_meta_key() {
        let marked = marked_recommended(choice("high", "High"));
        assert!(is_recommended(&marked));
        assert_eq!(
            serde_json::to_value(&marked).expect("serializes"),
            serde_json::json!({"value": "high", "name": "High", "_meta": {"sh.uniji/choice": {"recommended": true}}})
        );
        for meta in [
            serde_json::json!({"sh.uniji/choice": {"recommended": "true"}}),
            serde_json::json!({"sh.uniji/choice": {"default": true}}),
        ] {
            let choice: SessionConfigSelectOption = serde_json::from_value(
                serde_json::json!({"value": "low", "name": "Low", "_meta": meta}),
            )
            .expect("decodes");
            assert!(!is_recommended(&choice), "{meta}");
        }
    }

    #[test]
    fn a_malformed_sibling_leaves_each_mark_readable() {
        let choice: SessionConfigSelectOption = serde_json::from_value(serde_json::json!({
            "value": "low", "name": "Low",
            "_meta": {"sh.uniji/choice": {"default": true, "recommended": true, "ladder": 3}},
        }))
        .expect("decodes");
        assert!(is_default(&choice));
        assert!(is_recommended(&choice));
        assert_eq!(ladder_stop(&choice), None);
    }

    #[test]
    fn only_a_true_mark_is_a_default() {
        for meta in [
            serde_json::json!({"sh.uniji/choice": {"default": false}}),
            serde_json::json!({"sh.uniji/choice": {"default": "true"}}),
            serde_json::json!({"sh.uniji/choice": true}),
        ] {
            let choice: SessionConfigSelectOption = serde_json::from_value(
                serde_json::json!({"value": "low", "name": "Low", "_meta": meta}),
            )
            .expect("decodes");
            assert!(!is_default(&choice), "{meta}");
        }
    }

    #[test]
    fn an_unknown_category_survives_a_round_trip() {
        let json = serde_json::json!({
            "configId": "temperature",
            "name": "Temperature",
            "category": "_vendor_sampling",
            "type": "boolean",
            "currentValue": true,
        });

        let option: SessionConfigOption = serde_json::from_value(json.clone()).expect("decodes");
        assert_eq!(
            option.category,
            Some(SessionConfigOptionCategory::Other(
                "_vendor_sampling".into()
            ))
        );
        assert_eq!(serde_json::to_value(&option).expect("serializes"), json);
    }

    /// A `select` that does not match the modelled shape is a defect worth
    /// surfacing, not an unknown shape to wave through.
    #[test]
    fn a_malformed_known_shape_is_refused() {
        let json = serde_json::json!({
            "configId": "model",
            "name": "Model",
            "type": "select",
        });

        serde_json::from_value::<SessionConfigOption>(json).expect_err("must not decode");
    }
}

#[cfg(test)]
mod available_commands {
    use super::*;
    use agent_client_protocol_schema::v2;

    fn compact_command() -> v2::AvailableCommand {
        v2::AvailableCommand::Command(
            v2::Command::new("compact", "Summarise the conversation").input(
                v2::AvailableCommandInput::Text(v2::TextCommandInput::new("focus on")),
            ),
        )
    }

    #[test]
    fn session_options_result_carries_available_commands_only_when_present() {
        let previewed = |commands: Vec<v2::AvailableCommand>| {
            SessionOptionsResponse::new().available_commands(commands)
        };
        let full = serde_json::to_value(previewed(vec![compact_command()])).expect("serializes");
        assert_eq!(full["availableCommands"][0]["name"], "compact");
        assert_eq!(
            serde_json::from_value::<SessionOptionsResponse>(full).expect("decodes"),
            previewed(vec![compact_command()])
        );
        let empty = serde_json::to_value(previewed(Vec::new())).expect("serializes");
        assert!(empty.get("availableCommands").is_none());
    }
}
