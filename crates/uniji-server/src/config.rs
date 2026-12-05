//! Reading an agent's declared configuration off ACP, into
//! [`uniji_protocol::session_options`]'s vocabulary.
//!
//! ACP v1's decoder silently drops an option whose `type` it does not know, so
//! a declaration is read raw, one option at a time, as ACP v2's option, whose
//! `Other` arm keeps an unrecognised shape whole.

use crate::recommended::{mark_recommended, selected_model};
use agent_client_protocol::v1::schema::{SessionConfigOption as AcpConfigOption, SessionModeState};
use uniji_protocol::session_options::SessionConfigSelectOptions;
use uniji_protocol::session_options::{
    SessionConfigKind, SessionConfigOption, SessionConfigOptionCategory, SessionConfigSelectOption,
};
use uniji_protocol::session_options::{
    is_default, is_recommended, marked_default, marked_recommended,
};

use crate::air::AirName;
use crate::levels::name_levels;
use crate::models::tiered;
use serde_json::Value;

/// The option id minted for an adapter that speaks the older `modes`
/// mechanism instead of declaring a `mode` config option.
pub const MODE_CONFIG_ID: &str = "mode";

/// An ACP v1 option, respelled as v2: `id` becomes `configId`, and a group's
/// `group` becomes `groupId`. Nothing else differs between the two.
#[must_use]
pub fn v1_to_v2(option: &Value) -> Value {
    let mut option = option.clone();
    let Some(fields) = option.as_object_mut() else {
        return option;
    };
    if let Some(id) = fields.remove("id") {
        fields.insert("configId".to_string(), id);
    }
    if fields.get("type").and_then(Value::as_str) == Some("select")
        && let Some(Value::Array(entries)) = fields.get_mut("options")
    {
        for entry in entries {
            if let Some(group) = entry.as_object_mut()
                && let Some(id) = group.remove("group")
            {
                group.insert("groupId".to_string(), id);
            }
        }
    }
    option
}

/// Translates a declared v1 option list, dropping with a warning only the
/// entries that do not read at all, marks what is recommended where the agent
/// marked nothing, and groups a model list's older versions.
#[must_use]
pub fn options_from_json(values: &[Value]) -> Vec<SessionConfigOption> {
    let mut options = read_options(values);
    if let Some(model) = selected_model(&options) {
        mark_recommended(&mut options, &model);
    }
    mark_air_recommendations(&mut options);
    tier_models(&mut options);
    name_levels(&mut options);
    options
}

/// `_meta.jetbrains.air.recommendedValue` on a select that carries no mark yet.
/// claude-agent-acp declares it on its model too and means a recommendation;
/// codex-acp declares it on the level alone, and it is the model's default.
fn mark_air_recommendations(options: &mut [SessionConfigOption]) {
    let recommends_model = options.iter().any(|option| {
        option.category == Some(SessionConfigOptionCategory::Model)
            && air_recommended_value(option).is_some()
    });
    for option in options {
        let Some(value) = air_recommended_value(option) else {
            continue;
        };
        let is_level = option.category == Some(SessionConfigOptionCategory::ThoughtLevel);
        let (is_marked, mark): (fn(&SessionConfigSelectOption) -> bool, _) =
            if is_level && !recommends_model {
                (is_default, marked_default as fn(_) -> _)
            } else {
                (is_recommended, marked_recommended as fn(_) -> _)
            };
        let SessionConfigKind::Select(select) = &mut option.kind else {
            continue;
        };
        let choices: Vec<&mut SessionConfigSelectOption> = match &mut select.options {
            SessionConfigSelectOptions::Ungrouped(choices) => choices.iter_mut().collect(),
            SessionConfigSelectOptions::Grouped(groups) => groups
                .iter_mut()
                .flat_map(|group| group.options.iter_mut())
                .collect(),
            _ => continue,
        };
        if choices.iter().any(|choice| is_marked(choice)) {
            continue;
        }
        if let Some(choice) = choices.into_iter().find(|choice| *choice.value.0 == *value) {
            *choice = mark(choice.clone());
        }
    }
}

fn air_recommended_value(option: &SessionConfigOption) -> Option<String> {
    let value = AirName::RecommendedValue.read(option.meta.as_ref()?)?;
    Some(value.as_str()?.to_string())
}

fn tier_models(options: &mut [SessionConfigOption]) {
    for option in options {
        if option.category == Some(SessionConfigOptionCategory::Model)
            && let SessionConfigKind::Select(select) = &mut option.kind
            && let SessionConfigSelectOptions::Ungrouped(choices) = &mut select.options
        {
            select.options = tiered(std::mem::take(choices));
        }
    }
}

fn read_options(values: &[Value]) -> Vec<SessionConfigOption> {
    values
        .iter()
        .filter_map(
            |value| match serde_json::from_value::<SessionConfigOption>(v1_to_v2(value)) {
                Ok(option) => Some(option),
                Err(err) => {
                    tracing::warn!(
                        %err,
                        option = %value,
                        "an agent declared a configuration option this build cannot read; \
                         the rest of its options still stand"
                    );
                    None
                }
            },
        )
        .collect()
}

/// Translates a list ACP's decoder already stripped of unknown shapes, as
/// `config_option_update` arrives; fold it in with
/// [`merge_keeping_unknown_shapes`] rather than assigning it.
#[must_use]
pub fn options_from_acp(options: &[AcpConfigOption]) -> Vec<SessionConfigOption> {
    let values: Vec<Value> = options
        .iter()
        .filter_map(|option| serde_json::to_value(option).ok())
        .collect();
    options_from_json(&values)
}

/// An agent's declared options, read once from its `modes` and `configOptions`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Declaration {
    /// The options as Uniji serves them.
    pub options: Vec<SessionConfigOption>,
    /// [`MODE_CONFIG_ID`] was synthesised from `modes`, so a set goes out as
    /// `session/set_mode`; the other call answers "method not found".
    pub mode_is_legacy: bool,
}

impl Declaration {
    /// `config_options` wins over `modes`: v2 folded modes into config
    /// options, and carrying both would show two mode pickers.
    #[must_use]
    pub fn read(modes: Option<&SessionModeState>, config_options: Option<&[Value]>) -> Self {
        if let Some(values) = config_options
            && !values.is_empty()
        {
            let options = options_from_json(values);
            if !options.is_empty() {
                return Self {
                    options,
                    mode_is_legacy: false,
                };
            }
        }

        match modes {
            Some(modes) => Self {
                options: vec![mode_option(modes)],
                mode_is_legacy: true,
            },
            None => Self::default(),
        }
    }

    /// `None` when the reply declares nothing: a restored session whose agent
    /// did not restate its options has not said it has none.
    #[must_use]
    pub fn loaded(modes: Option<&Value>, config_options: Option<&[Value]>) -> Option<Self> {
        let modes =
            modes.and_then(|modes| serde_json::from_value::<SessionModeState>(modes.clone()).ok());
        if modes.is_none() && config_options.is_none() {
            return None;
        }
        Some(Self::read(modes.as_ref(), config_options))
    }
}

/// Replaces `held` with `options`, keeping each held option of a shape this build does not
/// know that `options` does not name again.
pub fn merge_keeping_unknown_shapes(
    held: &mut Vec<SessionConfigOption>,
    options: Vec<SessionConfigOption>,
) {
    let named: std::collections::HashSet<&str> =
        options.iter().map(|option| &*option.config_id.0).collect();
    let preserved: Vec<SessionConfigOption> = held
        .iter()
        .filter(|option| {
            matches!(option.kind, SessionConfigKind::Other(_))
                && !named.contains(&*option.config_id.0)
        })
        .cloned()
        .collect();
    held.clear();
    held.extend(options);
    held.extend(preserved);
}

/// Does nothing when the agent announces a mode it never declared.
pub fn set_current_mode(held: &mut [SessionConfigOption], mode_id: &str) {
    for option in held {
        if &*option.config_id.0 == MODE_CONFIG_ID
            && let SessionConfigKind::Select(select) = &mut option.kind
        {
            select.current_value = mode_id.into();
        }
    }
}

fn mode_option(modes: &SessionModeState) -> SessionConfigOption {
    let choices: Vec<SessionConfigSelectOption> = modes
        .available_modes
        .iter()
        .map(|mode| {
            SessionConfigSelectOption::new(mode.id.to_string(), mode.name.clone())
                .description(mode.description.clone())
        })
        .collect();
    SessionConfigOption::select(
        MODE_CONFIG_ID,
        "Mode",
        modes.current_mode_id.to_string(),
        choices,
    )
    .category(SessionConfigOptionCategory::Mode)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use uniji_protocol::session_options::SessionConfigSelectOptions;

    fn declared(model: &str, levels: &Value) -> Vec<Value> {
        vec![
            json!({"id": "model", "name": "Model", "category": "model", "type": "select",
                   "currentValue": model, "options": [{"value": model, "name": model}]}),
            json!({"id": "effort", "name": "Effort", "category": "thought_level",
                   "type": "select", "currentValue": "low", "options": levels}),
        ]
    }

    fn recommended(options: &[SessionConfigOption]) -> Vec<String> {
        options
            .iter()
            .filter_map(|option| match &option.kind {
                SessionConfigKind::Select(select) => match &select.options {
                    SessionConfigSelectOptions::Ungrouped(choices) => Some(choices),
                    _ => None,
                },
                _ => None,
            })
            .flatten()
            .filter(|choice| uniji_protocol::session_options::is_recommended(choice))
            .map(|choice| choice.value.0.to_string())
            .collect()
    }

    #[test]
    fn a_relayed_declaration_gets_its_models_recommended_level() {
        let levels =
            json!([{"value": "low", "name": "Low"}, {"value": "medium", "name": "Medium"}]);
        assert_eq!(
            recommended(&options_from_json(&declared("claude-opus-5-5", &levels))),
            ["medium"]
        );
        assert_eq!(
            recommended(&options_from_json(&declared("mystery", &levels))),
            Vec::<String>::new()
        );
    }

    #[test]
    fn an_agents_own_recommendation_is_kept() {
        let levels = json!([
            {"value": "low", "name": "Low", "_meta": {"sh.uniji/choice": {"recommended": true}}},
            {"value": "medium", "name": "Medium"},
        ]);
        assert_eq!(
            recommended(&options_from_json(&declared("claude-opus-5-5", &levels))),
            ["low"]
        );
    }

    fn air_marked(id: &str, category: &str, current: &str, recommended: &str) -> Value {
        json!({"id": id, "name": id, "category": category, "type": "select",
               "currentValue": current,
               "_meta": {"jetbrains": {"air": {"version": 1, "recommendedValue": recommended}}},
               "options": [{"value": "opus", "name": "Opus 5.5"},
                           {"value": "fable", "name": "Fable 5.1"},
                           {"value": "low", "name": "Low"},
                           {"value": "medium", "name": "Medium"},
                           {"value": "high", "name": "High"}]})
    }

    #[test]
    fn claude_agent_acps_recommended_model_and_level_are_marked() {
        let options = options_from_json(&[
            air_marked("model", "model", "opus", "fable"),
            air_marked("effort", "thought_level", "medium", "medium"),
        ]);
        assert_eq!(recommended(&options), ["fable", "medium"]);
    }

    #[test]
    fn the_table_outranks_claude_agent_acps_level() {
        let mut values = vec![air_marked("effort", "thought_level", "medium", "medium")];
        values.insert(
            0,
            json!({"id": "model", "name": "Model", "category": "model", "type": "select",
                   "currentValue": "claude-fable-5-1",
                   "options": [{"value": "claude-fable-5-1", "name": "Fable 5.1"}]}),
        );
        assert_eq!(recommended(&options_from_json(&values)), ["high"]);
    }

    #[test]
    fn the_table_outranks_claude_agent_acps_level_for_an_aliased_model() {
        let options = options_from_json(&[
            air_marked("model", "model", "fable", "fable"),
            air_marked("effort", "thought_level", "medium", "medium"),
        ]);
        assert_eq!(recommended(&options), ["fable", "high"]);
    }

    fn codex_levels(air: Option<&str>) -> Vec<SessionConfigOption> {
        let mut effort = json!({"id": "reasoning_effort", "name": "Reasoning effort",
            "category": "thought_level", "type": "select", "currentValue": "low",
            "options": [{"value": "low", "name": "Low"}, {"value": "xhigh", "name": "Xhigh"},
                        {"value": "ultra", "name": "Ultra"}]});
        if let Some(value) = air {
            effort["_meta"] =
                json!({"jetbrains": {"air": {"version": 1, "recommendedValue": value}}});
        }
        let model = json!({"id": "model", "name": "Model", "category": "model", "type": "select",
            "currentValue": "gpt-6-astra", "options": [{"value": "gpt-6-astra", "name": "6 Astra"}]});
        options_from_json(&[model, effort])
    }

    fn defaults(options: &[SessionConfigOption]) -> Vec<String> {
        options
            .iter()
            .filter_map(|option| match &option.kind {
                SessionConfigKind::Select(select) => match &select.options {
                    SessionConfigSelectOptions::Ungrouped(choices) => Some(choices),
                    _ => None,
                },
                _ => None,
            })
            .flatten()
            .filter(|choice| uniji_protocol::session_options::is_default(choice))
            .map(|choice| choice.value.0.to_string())
            .collect()
    }

    #[test]
    fn codex_acps_air_value_is_its_default_not_a_recommendation() {
        let options = codex_levels(Some("low"));
        assert_eq!(defaults(&options), ["low"]);
        assert_eq!(recommended(&options), Vec::<String>::new());
    }

    #[test]
    fn a_level_without_an_air_value_is_marked_neither_way() {
        let options = codex_levels(None);
        assert_eq!(defaults(&options), Vec::<String>::new());
        assert_eq!(recommended(&options), Vec::<String>::new());
    }

    #[test]
    fn a_relayed_level_named_only_by_its_id_takes_unijis_word() {
        let names: Vec<String> = codex_levels(None)
            .iter()
            .filter(|option| option.category == Some(SessionConfigOptionCategory::ThoughtLevel))
            .filter_map(|option| match &option.kind {
                SessionConfigKind::Select(select) => match &select.options {
                    SessionConfigSelectOptions::Ungrouped(choices) => Some(choices.clone()),
                    _ => None,
                },
                _ => None,
            })
            .flatten()
            .map(|choice| choice.name)
            .collect();
        assert_eq!(names, ["Low", "Extra high", "Ultra"]);
    }

    #[test]
    fn the_codex_2_5_0_capture_marks_no_level_recommended() {
        let capture: Value = serde_json::from_str(include_str!(
            "../tests/fixtures/codex-acp-2.5.0-session.json"
        ))
        .unwrap();
        let declared = capture["new"]["configOptions"].as_array().unwrap();
        let options = options_from_json(declared);
        assert_eq!(recommended(&options), Vec::<String>::new());
    }

    #[test]
    fn a_recommended_value_the_select_does_not_offer_marks_nothing() {
        let options = options_from_json(&[air_marked("model", "model", "opus", "sonnet")]);
        assert_eq!(recommended(&options), Vec::<String>::new());
    }
}
