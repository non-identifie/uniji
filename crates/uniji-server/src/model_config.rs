//! Model declarations presented without duplicating an agent's effort selector.

use std::collections::HashSet;

use crate::model_name::ModelName;

use uniji_protocol::session_options::{
    SessionConfigBoolean, SessionConfigKind, SessionConfigOption, SessionConfigOptionCategory,
    SessionConfigOptionValue, SessionConfigSelect, SessionConfigSelectOption,
    SessionConfigSelectOptions,
};

const SWITCH_OFF: &str = "off";
const SWITCH_ON: &str = "on";

/// Whether `category` is a model's own setting. claude-agent-acp before 0.109.0
/// and codex-acp before 2.8.0 file fast mode under `model_config`, later ones
/// under `speed`.
fn is_model_setting(category: Option<&SessionConfigOptionCategory>) -> bool {
    matches!(
        category,
        Some(SessionConfigOptionCategory::ModelConfig | SessionConfigOptionCategory::Speed)
    )
}

/// A model setting declared as an `off`/`on` or `false`/`true` select, or a
/// `thought_level` whose only values are `on` and `off`. The bool is whether
/// the current value is the on id.
fn boolean_pair(option: &SessionConfigOption) -> Option<([&str; 2], bool)> {
    let SessionConfigKind::Select(select) = &option.kind else {
        return None;
    };
    let SessionConfigSelectOptions::Ungrouped(values) = &select.options else {
        return None;
    };
    let mut ids: Vec<&str> = values.iter().map(|choice| &*choice.value.0).collect();
    ids.sort_unstable();
    let pair = if is_model_setting(option.category.as_ref()) && ids == [SWITCH_OFF, SWITCH_ON] {
        [SWITCH_OFF, SWITCH_ON]
    } else if is_model_setting(option.category.as_ref()) && ids == ["false", "true"] {
        ["false", "true"]
    } else if option.category == Some(SessionConfigOptionCategory::ThoughtLevel)
        && ids == [SWITCH_OFF, SWITCH_ON]
    {
        [SWITCH_OFF, SWITCH_ON]
    } else {
        return None;
    };
    Some((pair, &*select.current_value.0 == pair[1]))
}

const LEVEL_IDS: &[&str] = &["effort", "reasoning", "reasoning_effort"];

/// Groups an ungrouped model select by vendor, one vendor included.
fn group_by_vendor(select: &mut SessionConfigSelect) {
    if let SessionConfigSelectOptions::Ungrouped(rows) = &mut select.options {
        let groups = crate::model_ladder::vendor_groups(std::mem::take(rows));
        select.options = SessionConfigSelectOptions::Grouped(groups);
    }
}

/// Writes each model's default effort beside its row, unless the backend already did: a held
/// catalogue's entry for the model, else the level the agent marks default for the model in use,
/// else the vendor's level from `recommended_levels.toml`.
fn write_default_efforts(
    select: &mut SessionConfigSelect,
    level: Option<&SessionConfigSelect>,
    listed: &[ListedModel],
) {
    let current = select.current_value.clone();
    for choice in choices_mut(&mut select.options) {
        if uniji_protocol::session_options::default_effort(choice).is_some() {
            continue;
        }
        let word = match listed.iter().find(|model| *model.id == *choice.value.0) {
            Some(model) => listed_effort(model),
            None if choice.value == current => match level {
                Some(level) => {
                    declared_default(level).or_else(|| table_effort(choice, Some(level)))
                }
                None => table_effort(choice, None),
            },
            None => table_effort(choice, None),
        };
        let Some(word) = word else {
            continue;
        };
        uniji_protocol::meta::update(
            &mut choice.meta,
            uniji_protocol::meta::key::CHOICE,
            |held: &mut uniji_protocol::session_options::ChoiceMeta| {
                held.effort = Some(word);
            },
        );
    }
}

fn listed_effort(model: &ListedModel) -> Option<String> {
    let level = model.parameters.iter().find(|parameter| {
        LEVEL_IDS.contains(&&*parameter.config_id.0) && boolean_pair(parameter).is_none()
    })?;
    let SessionConfigKind::Select(select) = &level.kind else {
        return None;
    };
    level_name(select, &select.current_value.0)
}

fn declared_default(level: &SessionConfigSelect) -> Option<String> {
    choices(&level.options)
        .into_iter()
        .find(|choice| uniji_protocol::session_options::is_default(choice))
        .map(|choice| choice.name.clone())
}

/// The vendor's level for `choice`. For the model in use, only a level its select offers.
fn table_effort(
    choice: &SessionConfigSelectOption,
    offered: Option<&SessionConfigSelect>,
) -> Option<String> {
    let entry = crate::recommended::choice_level(&choice.value.0, &choice.name)?;
    match offered {
        Some(level) => level_name(level, &entry.level),
        None => Some(capitalised(&entry.level)),
    }
}

fn level_name(level: &SessionConfigSelect, id: &str) -> Option<String> {
    choices(&level.options)
        .into_iter()
        .find(|choice| *choice.value.0 == *id)
        .map(|choice| choice.name.clone())
}

fn capitalised(id: &str) -> String {
    let mut letters = id.chars();
    letters.next().map_or_else(String::new, |first| {
        first.to_uppercase().collect::<String>() + letters.as_str()
    })
}

fn choices_mut(options: &mut SessionConfigSelectOptions) -> Vec<&mut SessionConfigSelectOption> {
    match options {
        SessionConfigSelectOptions::Ungrouped(choices) => choices.iter_mut().collect(),
        SessionConfigSelectOptions::Grouped(groups) => groups
            .iter_mut()
            .flat_map(|group| &mut group.options)
            .collect(),
        _ => Vec::new(),
    }
}

fn choices(options: &SessionConfigSelectOptions) -> Vec<&SessionConfigSelectOption> {
    match options {
        SessionConfigSelectOptions::Ungrouped(choices) => choices.iter().collect(),
        SessionConfigSelectOptions::Grouped(groups) => {
            groups.iter().flat_map(|group| &group.options).collect()
        }
        _ => Vec::new(),
    }
}

fn selector<'a>(
    options: &'a [SessionConfigOption],
    category: &SessionConfigOptionCategory,
) -> Option<&'a SessionConfigSelect> {
    options.iter().find_map(|option| match &option.kind {
        SessionConfigKind::Select(select) if option.category.as_ref() == Some(category) => {
            Some(select)
        }
        _ => None,
    })
}

fn split_effort(id: &str) -> Option<(&str, &str)> {
    let (model, effort) = id.strip_suffix(']')?.rsplit_once('[')?;
    (!model.is_empty() && !effort.is_empty()).then_some((model, effort))
}

fn combined(
    options: &[SessionConfigOption],
) -> Option<(&SessionConfigSelect, &SessionConfigSelect)> {
    let model = selector(options, &SessionConfigOptionCategory::Model)?;
    let effort = selector(options, &SessionConfigOptionCategory::ThoughtLevel)?;
    let levels = choices(&effort.options);
    let models = choices(&model.options);
    if models.is_empty()
        || !models
            .iter()
            .any(|choice| choice.value == model.current_value)
    {
        return None;
    }
    let (_, current_effort) = split_effort(&model.current_value.0)?;
    if !levels
        .iter()
        .any(|choice| &*choice.value.0 == current_effort)
    {
        return None;
    }
    models
        .iter()
        .all(|choice| {
            split_effort(&choice.value.0)
                .is_some_and(|(_, level)| choice.name.ends_with(&format!(" ({level})")))
        })
        .then_some((model, effort))
}

/// What a session's list row reports of `raw`: one reading per option `session/options` serves,
/// labelled as it presents them.
#[must_use]
pub fn readings(raw: &[SessionConfigOption]) -> Vec<uniji_protocol::session::SettingReading> {
    uniji_protocol::session_options::readings(&present(raw))
}

/// One model of a catalogue an agent lists apart from the session, with the parameters that
/// model declares.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedModel {
    /// The model's id.
    pub id: String,
    /// That model's parameters.
    pub parameters: Vec<SessionConfigOption>,
}

/// `raw` as a client reads it: one choice per model with its effort left to the effort selector,
/// choices tiered or laddered, and an `off`/`on` select as a switch.
#[must_use]
pub fn present(raw: &[SessionConfigOption]) -> Vec<SessionConfigOption> {
    present_with(raw, &[])
}

/// [`present`], and when `listed` names the models, their display names and order stay as the
/// agent sent them.
#[must_use]
pub fn present_with(
    raw: &[SessionConfigOption],
    listed: &[ListedModel],
) -> Vec<SessionConfigOption> {
    let combined = combined(raw);
    let level = selector(raw, &SessionConfigOptionCategory::ThoughtLevel).cloned();
    let mut shown = labels(raw);
    for option in &mut shown {
        if let Some((pair, on)) = boolean_pair(option) {
            let legacy =
                pair == [SWITCH_OFF, SWITCH_ON] && is_model_setting(option.category.as_ref());
            if legacy || !listed.is_empty() {
                option.kind = SessionConfigKind::Boolean(SessionConfigBoolean::new(on));
                continue;
            }
        }
        if option.category != Some(SessionConfigOptionCategory::Model) {
            continue;
        }
        let SessionConfigKind::Select(select) = &mut option.kind else {
            continue;
        };
        if !listed.is_empty() {
            write_default_efforts(select, level.as_ref(), listed);
            group_by_vendor(select);
            // Ranked families use the ladder the sheet already draws.
            crate::model_ladder::mark_ladders(select);
            continue;
        }
        if let Some((model, _)) = combined {
            let mut seen = HashSet::new();
            let mut unique = Vec::new();
            for choice in choices(&model.options) {
                if let Some((base, effort)) = split_effort(&choice.value.0)
                    && seen.insert(base)
                {
                    let mut choice = choice.clone();
                    choice.value = base.into();
                    choice.name = choice
                        .name
                        .strip_suffix(&format!(" ({effort})"))
                        .unwrap_or(&choice.name)
                        .to_string();
                    // The agent's variant description describes effort as well as the model.
                    choice.description = None;
                    unique.push(choice);
                }
            }
            if let Some((base, _)) = split_effort(&model.current_value.0) {
                select.current_value = base.into();
            }
            select.options = crate::models::tiered(unique);
        }
        name_choices_by_id(&mut select.options);
        write_default_efforts(select, level.as_ref(), listed);
        crate::model_ladder::arrange(select);
    }
    // A catalogue's level is read as sent, so the vendor's advice is marked here.
    if !listed.is_empty()
        && let Some(model) = crate::recommended::selected_model(&shown)
    {
        crate::recommended::mark_recommended(&mut shown, &model);
    }
    shown
}

/// `raw` with each provider-routed model label shortened to the model's own name, where that
/// stays unambiguous.
#[must_use]
pub(crate) fn labels(raw: &[SessionConfigOption]) -> Vec<SessionConfigOption> {
    let mut shown = raw.to_vec();
    for option in &mut shown {
        if option.category == Some(SessionConfigOptionCategory::Model)
            && let SessionConfigKind::Select(select) = &mut option.kind
        {
            shorten_provider_labels(&mut select.options);
        }
    }
    shown
}

fn shorten_provider_labels(options: &mut SessionConfigSelectOptions) {
    let all = choices(options);
    let labels: Vec<_> = all
        .iter()
        .map(|choice| {
            choice.name.split_once(" · ").and_then(|(_, label)| {
                choice
                    .value
                    .0
                    .split_once(':')
                    .filter(|(_, model)| *model == label)
                    .map(|_| label.to_string())
            })
        })
        .collect();
    let names: Vec<String> = all
        .iter()
        .zip(&labels)
        .map(|(choice, label)| match label {
            Some(label)
                if labels
                    .iter()
                    .filter(|other| other.as_ref() == Some(label))
                    .count()
                    == 1
                    && !all
                        .iter()
                        .any(|other| other.value != choice.value && other.name == *label) =>
            {
                label.clone()
            }
            _ => choice.name.clone(),
        })
        .collect();
    let mut names = names.into_iter();
    let mut rename = |choice: &mut SessionConfigSelectOption| {
        if let Some(name) = names.next() {
            choice.name = name;
        }
    };
    match options {
        SessionConfigSelectOptions::Ungrouped(choices) => choices.iter_mut().for_each(rename),
        SessionConfigSelectOptions::Grouped(groups) => {
            for group in groups {
                group.options.iter_mut().for_each(&mut rename);
            }
        }
        _ => {}
    }
}

fn name_choices_by_id(options: &mut SessionConfigSelectOptions) {
    match options {
        SessionConfigSelectOptions::Ungrouped(choices) => {
            choices.iter_mut().for_each(name_by_id);
        }
        SessionConfigSelectOptions::Grouped(groups) => groups
            .iter_mut()
            .flat_map(|group| &mut group.options)
            .for_each(name_by_id),
        _ => {}
    }
}

/// Keeps the label's `Provider · ` route and trailing `(…)`, which tell apart two rows of one
/// model: the same id on two routes, or pi's `(latest)` beside the dated id.
fn name_by_id(choice: &mut SessionConfigSelectOption) {
    if split_effort(&choice.value.0)
        .is_some_and(|(_, effort)| choice.name.ends_with(&format!(" ({effort})")))
    {
        return;
    }
    let Some(name) = ModelName::from_value(&choice.value.0) else {
        return;
    };
    let route = choice
        .name
        .split_once(" · ")
        .map(|(route, _)| format!("{route} · "));
    let qualifier = choice
        .name
        .trim_end()
        .strip_suffix(')')
        .and_then(|label| label.rsplit_once(" ("))
        .map(|(_, qualifier)| format!(" ({qualifier})"));
    choice.name = format!(
        "{}{}{}",
        route.unwrap_or_default(),
        name.display(),
        qualifier.unwrap_or_default()
    );
}

/// Resolves a presented model choice using only variants the agent declared, and a presented
/// switch to the select it stands for.
#[must_use]
pub fn upstream_value(
    raw: &[SessionConfigOption],
    config_id: &str,
    value: &SessionConfigOptionValue,
) -> SessionConfigOptionValue {
    if let SessionConfigOptionValue::Boolean { value: on } = value
        && let Some(option) = raw.iter().find(|option| &*option.config_id.0 == config_id)
        && let Some((pair, _)) = boolean_pair(option)
    {
        return SessionConfigOptionValue::Id {
            value: pair[usize::from(*on)].into(),
        };
    }
    let Some((model, effort)) = combined(raw) else {
        return value.clone();
    };
    let is_model = raw.iter().any(|option| {
        &*option.config_id.0 == config_id
            && option.category == Some(SessionConfigOptionCategory::Model)
    });
    let SessionConfigOptionValue::Id { value: selected } = value else {
        return value.clone();
    };
    if !is_model {
        return value.clone();
    }
    let variants: Vec<_> = choices(&model.options)
        .into_iter()
        .filter(|choice| {
            split_effort(&choice.value.0).is_some_and(|(base, _)| base == &*selected.0)
        })
        .collect();
    variants
        .iter()
        .find(|choice| {
            split_effort(&choice.value.0)
                .is_some_and(|(_, level)| level == &*effort.current_value.0)
        })
        .or_else(|| variants.first())
        .map_or_else(
            || value.clone(),
            |choice| SessionConfigOptionValue::Id {
                value: choice.value.clone(),
            },
        )
}

#[cfg(test)]
mod tests {
    use super::*;
    use uniji_protocol::session_options::{
        SessionConfigKind, SessionConfigOption, SessionConfigOptionValue,
        SessionConfigSelectOptions,
    };

    fn captured(agent: &str) -> Vec<SessionConfigOption> {
        let text = match agent {
            "codex" => include_str!("../tests/fixtures/codex-acp-config.json"),
            "claude" => include_str!("../tests/fixtures/claude-acp-config.json"),
            _ => include_str!("../tests/fixtures/routed-model-config.json"),
        };
        let values: Vec<serde_json::Value> = serde_json::from_str(text).unwrap();
        crate::config::options_from_json(&values)
    }

    fn model(
        options: &[SessionConfigOption],
    ) -> &uniji_protocol::session_options::SessionConfigSelect {
        let SessionConfigKind::Select(select) = &options[0].kind else {
            panic!("model select")
        };
        select
    }

    #[test]
    fn codex_lists_each_model_once_and_keeps_its_separate_effort() {
        let raw = captured("codex");
        let shown = present(&raw);
        assert_eq!(&*model(&shown).current_value.0, "gpt-6-astra");
        let ids: Vec<_> = choices(&model(&shown).options)
            .iter()
            .map(|c| &*c.value.0)
            .collect();
        assert_eq!(ids.len(), 8);
        assert!(ids.contains(&"gpt-6.1-sol"));
        assert_eq!(shown[1], raw[1]);
        let changed = upstream_value(
            &raw,
            "model",
            &SessionConfigOptionValue::Id {
                value: "gpt-6.1-sol".into(),
            },
        );
        assert_eq!(
            changed,
            SessionConfigOptionValue::Id {
                value: "gpt-6.1-sol[low]".into()
            }
        );
    }

    fn fast_select(current: &str) -> SessionConfigOption {
        SessionConfigOption::select(
            "fast-mode",
            "Fast mode",
            current,
            vec![
                uniji_protocol::session_options::SessionConfigSelectOption::new("off", "Off"),
                uniji_protocol::session_options::SessionConfigSelectOption::new("on", "On"),
            ],
        )
        .category(uniji_protocol::session_options::SessionConfigOptionCategory::ModelConfig)
    }

    #[test]
    fn an_off_on_model_setting_reads_as_a_switch_and_sets_the_select() {
        let raw = vec![fast_select("on")];
        let SessionConfigKind::Boolean(shown) = &present(&raw)[0].kind else {
            panic!("a switch")
        };
        assert!(shown.current_value);
        assert_eq!(
            upstream_value(
                &raw,
                "fast-mode",
                &SessionConfigOptionValue::Boolean { value: false }
            ),
            SessionConfigOptionValue::Id {
                value: "off".into()
            }
        );
    }

    #[test]
    fn a_speed_select_of_off_and_on_reads_as_a_switch_too() {
        let mut raw = vec![fast_select("on")];
        raw[0].category =
            Some(serde_json::from_value(serde_json::json!("speed")).expect("any category reads"));
        let shown = present(&raw);
        assert!(matches!(shown[0].kind, SessionConfigKind::Boolean(_)));
        assert_eq!(shown[0].category, raw[0].category);
        assert_eq!(
            upstream_value(
                &raw,
                "fast-mode",
                &SessionConfigOptionValue::Boolean { value: false }
            ),
            SessionConfigOptionValue::Id {
                value: "off".into()
            }
        );
    }

    #[test]
    fn an_off_on_select_outside_the_model_settings_stays_a_select() {
        let mut raw = vec![fast_select("off")];
        raw[0].category = Some(uniji_protocol::session_options::SessionConfigOptionCategory::Mode);
        assert_eq!(present(&raw), raw);
    }

    #[test]
    fn a_model_switch_uses_only_an_effort_the_destination_declares() {
        let mut raw = captured("codex");
        if let SessionConfigKind::Select(select) = &mut raw[1].kind {
            select.current_value = "ultra".into();
        }
        assert_eq!(
            upstream_value(
                &raw,
                "model",
                &SessionConfigOptionValue::Id {
                    value: "gpt-6-luna".into()
                }
            ),
            SessionConfigOptionValue::Id {
                value: "gpt-6-luna[low]".into()
            }
        );
        assert_eq!(
            upstream_value(
                &raw,
                "model",
                &SessionConfigOptionValue::Id {
                    value: "gpt-6.1-sol".into()
                }
            ),
            SessionConfigOptionValue::Id {
                value: "gpt-6.1-sol[ultra]".into()
            }
        );
    }

    #[test]
    fn models_stay_normalized_when_the_selected_models_effort_set_is_smaller() {
        let mut raw = captured("codex");
        if let SessionConfigKind::Select(select) = &mut raw[0].kind {
            select.current_value = "gpt-6-luna[low]".into();
        }
        if let SessionConfigKind::Select(select) = &mut raw[1].kind
            && let SessionConfigSelectOptions::Ungrouped(levels) = &mut select.options
        {
            levels.retain(|level| &*level.value.0 != "ultra");
        }
        assert_eq!(&*model(&present(&raw)).current_value.0, "gpt-6-luna");
    }

    #[test]
    fn unknown_suffixes_and_combined_choices_without_an_effort_control_stay_intact() {
        let mut raw = captured("codex");
        raw.truncate(1);
        assert_eq!(present(&raw), raw);
        let unknown = SessionConfigOption::select(
            "model",
            "Model",
            "m[1m]",
            vec![
                uniji_protocol::session_options::SessionConfigSelectOption::new(
                    "m[1m]",
                    "M (large)",
                ),
            ],
        )
        .category(uniji_protocol::session_options::SessionConfigOptionCategory::Model);
        raw = captured("codex");
        raw[0] = unknown;
        assert_eq!(present(&raw), raw);
    }

    #[test]
    fn routed_names_drop_a_redundant_provider_but_routing_ids_stay_intact() {
        let raw = captured("routed");
        let shown = present(&raw);
        let options = choices(&model(&shown).options);
        let opus = options
            .iter()
            .find(|c| &*c.value.0 == "anthropic:claude-opus-5-5")
            .unwrap();
        assert_eq!(opus.name, "Opus 5.5");
        assert_eq!(model(&shown).current_value, model(&raw).current_value);
    }

    #[test]
    fn identical_model_names_on_different_provider_routes_remain_distinct() {
        let raw = vec![
            SessionConfigOption::select(
                "model",
                "Model",
                "a:m",
                vec![
                    uniji_protocol::session_options::SessionConfigSelectOption::new("a:m", "A · m"),
                    uniji_protocol::session_options::SessionConfigSelectOption::new("b:m", "B · m"),
                ],
            )
            .category(uniji_protocol::session_options::SessionConfigOptionCategory::Model),
        ];
        assert_eq!(present(&raw), raw);
    }

    #[test]
    fn a_named_model_on_two_routes_keeps_each_route() {
        let raw = captured("routed");
        let shown = present(&raw);
        let options = choices(&model(&shown).options);
        let name = |value: &str| {
            options
                .iter()
                .find(|c| &*c.value.0 == value)
                .map(|c| c.name.clone())
                .expect("a choice")
        };
        let anthropic = name("anthropic:claude-sonnet-5");
        let copilot = name("copilot:claude-sonnet-5");
        assert_ne!(anthropic, copilot);
        assert!(anthropic.ends_with(" · Sonnet 5"), "{anthropic}");
        assert!(copilot.ends_with(" · Sonnet 5"), "{copilot}");
    }

    #[test]
    fn a_provider_pick_sends_its_original_value() {
        let raw = vec![
            SessionConfigOption::select(
                "model",
                "Model",
                "llama.cpp/qwen3.8-27b",
                vec![
                    uniji_protocol::session_options::SessionConfigSelectOption::new(
                        "llama.cpp/qwen3.8-27b",
                        "qwen3.8-27b",
                    ),
                    uniji_protocol::session_options::SessionConfigSelectOption::new(
                        "llama-local/qwen3.8-27b",
                        "qwen3.8-27b",
                    ),
                ],
            )
            .category(uniji_protocol::session_options::SessionConfigOptionCategory::Model),
        ];
        let pick = SessionConfigOptionValue::Id {
            value: "llama-local/qwen3.8-27b".into(),
        };
        assert_eq!(upstream_value(&raw, "model", &pick), pick);
    }

    fn efforts(select: &SessionConfigSelect) -> Vec<(&str, &str)> {
        choices(&select.options)
            .into_iter()
            .filter_map(|choice| {
                uniji_protocol::session_options::default_effort(choice)
                    .map(|word| (&*choice.value.0, word))
            })
            .collect()
    }

    fn ungrouped_models(current: &str, ids: &[&str]) -> Vec<SessionConfigOption> {
        vec![
            SessionConfigOption::select(
                "model",
                "Model",
                current,
                ids.iter()
                    .map(|id| SessionConfigSelectOption::new(*id, *id))
                    .collect::<Vec<_>>(),
            )
            .category(SessionConfigOptionCategory::Model),
        ]
    }

    #[test]
    fn a_long_list_of_several_vendors_is_grouped_by_vendor_without_a_catalogue() {
        let raw = ungrouped_models(
            "grok-4-7",
            &[
                "grok-4-7",
                "grok-4-5",
                "kimi-k3",
                "kimi-k2-7-code",
                "deepseek-v4",
                "glm-5p3",
            ],
        );
        let shown = present(&raw);
        let SessionConfigSelectOptions::Grouped(groups) = &model(&shown).options else {
            panic!("vendors are groups");
        };
        let named: Vec<_> = groups
            .iter()
            .map(|group| (&*group.group_id.0, &*group.name))
            .collect();
        assert_eq!(
            named,
            [
                ("grok", "Grok"),
                ("kimi", "Kimi"),
                ("deepseek", "DeepSeek"),
                ("glm", "GLM"),
            ]
        );
        assert_eq!(&*model(&shown).current_value.0, "grok-4-7");
    }

    #[test]
    fn a_short_list_without_a_ladder_stays_a_list() {
        let raw = ungrouped_models("grok-4-7", &["grok-4-7", "kimi-k3", "deepseek-v4"]);
        assert!(matches!(
            model(&present(&raw)).options,
            SessionConfigSelectOptions::Ungrouped(_)
        ));
    }

    #[test]
    fn claude_acps_models_carry_the_tables_effort_and_stay_one_vendor() {
        let shown = present(&captured("claude"));
        let select = model(&shown);
        assert_eq!(groups_of(select), ["current", "older"]);
        let mut marked = efforts(select);
        marked.sort_unstable();
        assert_eq!(
            marked,
            [("fable", "High"), ("opus", "Medium"), ("sonnet", "Medium")]
        );
    }

    #[test]
    fn a_routed_model_finds_its_effort_by_id() {
        let raw = vec![
            SessionConfigOption::select(
                "model",
                "Model",
                "anthropic:claude-opus-5-5",
                vec![SessionConfigSelectOption::new(
                    "anthropic:claude-opus-5-5",
                    "Anthropic · Claude Opus (latest)",
                )],
            )
            .category(SessionConfigOptionCategory::Model),
        ];
        assert_eq!(
            efforts(model(&present(&raw))),
            [("anthropic:claude-opus-5-5", "Medium")]
        );
    }

    #[test]
    fn the_agents_declared_default_wins_over_the_table() {
        let mut raw = captured("claude");
        if let SessionConfigKind::Select(level) = &mut raw[1].kind
            && let SessionConfigSelectOptions::Ungrouped(levels) = &mut level.options
        {
            for choice in levels
                .iter_mut()
                .filter(|choice| &*choice.value.0 == "high")
            {
                *choice = uniji_protocol::session_options::marked_default(choice.clone());
            }
        }
        let shown = present(&raw);
        let marked = efforts(model(&shown));
        assert!(marked.contains(&("opus", "High")), "{marked:?}");
        assert!(marked.contains(&("sonnet", "Medium")), "{marked:?}");
    }

    fn groups_of(select: &SessionConfigSelect) -> Vec<&str> {
        match &select.options {
            SessionConfigSelectOptions::Grouped(groups) => {
                groups.iter().map(|group| &*group.group_id.0).collect()
            }
            _ => Vec::new(),
        }
    }

    fn cursor_select(
        id: &str,
        name: &str,
        category: uniji_protocol::session_options::SessionConfigOptionCategory,
        current: &str,
        choices: &[(&str, &str)],
    ) -> SessionConfigOption {
        SessionConfigOption::select(
            id,
            name,
            current,
            choices
                .iter()
                .map(|(value, name)| {
                    uniji_protocol::session_options::SessionConfigSelectOption::new(*value, *name)
                })
                .collect::<Vec<_>>(),
        )
        .category(category)
    }

    fn cursor_session() -> Vec<SessionConfigOption> {
        use uniji_protocol::session_options::SessionConfigOptionCategory::{
            Model, ModelConfig, ThoughtLevel,
        };
        vec![
            cursor_select(
                "model",
                "Model",
                Model,
                "claude-opus-5-5",
                &[
                    ("default", "Auto"),
                    ("claude-opus-5-5", "Claude Opus 5.5"),
                    ("grok-4.7", "Grok 4.7"),
                    ("composer-2.5", "Composer 2.5"),
                ],
            ),
            cursor_select(
                "effort",
                "Effort",
                ThoughtLevel,
                "high",
                &[
                    ("low", "Low"),
                    ("medium", "Medium"),
                    ("high", "High"),
                    ("max", "Max"),
                ],
            ),
            cursor_select(
                "fast",
                "Fast",
                ModelConfig,
                "false",
                &[("false", "false\u{2060}"), ("true", "true")],
            ),
            cursor_select(
                "context",
                "Context",
                ModelConfig,
                "300k",
                &[("300k", "300K"), ("1m", "1M")],
            ),
            cursor_select(
                "thinking",
                "Thinking",
                ThoughtLevel,
                "off",
                &[("off", "Off"), ("on", "On")],
            ),
        ]
    }

    fn cursor_listed() -> Vec<ListedModel> {
        use uniji_protocol::session_options::SessionConfigOptionCategory::{
            ModelConfig, ThoughtLevel,
        };
        vec![
            ListedModel {
                id: "claude-opus-5-5".into(),
                parameters: vec![cursor_select(
                    "effort",
                    "Effort",
                    ThoughtLevel,
                    "medium",
                    &[
                        ("low", "Low"),
                        ("medium", "Medium"),
                        ("high", "High"),
                        ("max", "Max"),
                    ],
                )],
            },
            ListedModel {
                id: "grok-4.7".into(),
                parameters: vec![cursor_select(
                    "reasoning_effort",
                    "Effort",
                    ThoughtLevel,
                    "high",
                    &[("low", "Low"), ("high", "High")],
                )],
            },
            ListedModel {
                id: "composer-2.5".into(),
                parameters: vec![cursor_select(
                    "fast",
                    "Fast",
                    ModelConfig,
                    "false",
                    &[("false", "false"), ("true", "true")],
                )],
            },
        ]
    }

    fn option<'a>(options: &'a [SessionConfigOption], id: &str) -> &'a SessionConfigOption {
        options
            .iter()
            .find(|option| &*option.config_id.0 == id)
            .unwrap_or_else(|| panic!("missing {id}"))
    }

    #[test]
    fn a_true_false_select_and_an_on_off_level_stay_selects_without_a_list() {
        use uniji_protocol::session_options::SessionConfigOptionCategory::{
            ModelConfig, ThoughtLevel,
        };
        let raw = vec![
            cursor_select(
                "fast",
                "Fast",
                ModelConfig,
                "false",
                &[("false", "false"), ("true", "true")],
            ),
            cursor_select(
                "thinking",
                "Thinking",
                ThoughtLevel,
                "off",
                &[("off", "Off"), ("on", "On")],
            ),
        ];
        for option in &present(&raw) {
            assert!(
                matches!(option.kind, SessionConfigKind::Select(_)),
                "{:?} became a switch without a list",
                option.config_id
            );
        }
        for option in &present_with(
            &raw,
            &[ListedModel {
                id: "composer-2.5".into(),
                parameters: Vec::new(),
            }],
        ) {
            assert!(
                matches!(option.kind, SessionConfigKind::Boolean(_)),
                "{:?} stayed a select beside a list",
                option.config_id
            );
        }
    }

    #[test]
    fn a_parameterized_catalogue_keeps_cursor_names_and_its_own_controls() {
        use uniji_protocol::session_options::{default_effort, ladder_stop};
        let session = cursor_session();
        let shown = present_with(&session, &cursor_listed());
        let select = model(&shown);
        let rows = choices(&select.options);
        assert_eq!(
            rows.iter().map(|row| &*row.value.0).collect::<Vec<_>>(),
            ["default", "composer-2.5", "claude-opus-5-5", "grok-4.7"]
        );
        assert_eq!(rows[2].name, "Claude Opus 5.5");
        assert!(rows.iter().all(|row| ladder_stop(row).is_none()));
        assert_eq!(default_effort(rows[0]), None);
        assert_eq!(default_effort(rows[1]), None);
        assert_eq!(default_effort(rows[2]), Some("Medium"));
        assert_eq!(default_effort(rows[3]), Some("High"));

        let effort = option(&shown, "effort");
        let SessionConfigKind::Select(level) = &effort.kind else {
            panic!("named levels stay a select");
        };
        assert_eq!(&*level.current_value.0, "high");

        let SessionConfigKind::Boolean(fast) = &option(&shown, "fast").kind else {
            panic!("fast is a capsule");
        };
        assert!(!fast.current_value);
        assert_eq!(
            upstream_value(
                &session,
                "fast",
                &SessionConfigOptionValue::Boolean { value: true }
            ),
            SessionConfigOptionValue::Id {
                value: "true".into()
            }
        );

        let SessionConfigKind::Select(context) = &option(&shown, "context").kind else {
            panic!("context stays a select");
        };
        assert_eq!(
            choices(&context.options)
                .iter()
                .map(|choice| &*choice.value.0)
                .collect::<Vec<_>>(),
            ["300k", "1m"]
        );

        assert!(matches!(
            option(&shown, "thinking").kind,
            SessionConfigKind::Boolean(_)
        ));
        assert_eq!(
            upstream_value(
                &session,
                "thinking",
                &SessionConfigOptionValue::Boolean { value: true }
            ),
            SessionConfigOptionValue::Id { value: "on".into() }
        );

        let composer = vec![
            cursor_select(
                "model",
                "Model",
                uniji_protocol::session_options::SessionConfigOptionCategory::Model,
                "composer-2.5",
                &[("composer-2.5", "Composer 2.5")],
            ),
            cursor_select(
                "fast",
                "Fast",
                uniji_protocol::session_options::SessionConfigOptionCategory::ModelConfig,
                "true",
                &[("false", "false"), ("true", "true")],
            ),
        ];
        let replaced = present_with(&composer, &cursor_listed());
        for id in ["context", "effort", "thinking"] {
            assert!(
                replaced.iter().all(|option| &*option.config_id.0 != id),
                "{id} stayed after the model change"
            );
        }
    }

    #[test]
    fn a_parameterized_catalogue_groups_vendors_without_changing_the_model() {
        use uniji_protocol::session_options::SessionConfigOptionCategory::Model;
        let raw = vec![cursor_select(
            "model",
            "Model",
            Model,
            "grok-4.7",
            &[
                ("grok-4.7", "Grok 4.7"),
                ("claude-opus-5-5", "Claude Opus 5.5"),
                ("claude-opus-5", "Claude Opus 5"),
                ("gpt-5-mini", "GPT-5 Mini"),
                ("default", "Auto"),
                ("composer-2.5", "Composer 2.5"),
            ],
        )];
        let shown = present_with(
            &raw,
            &[ListedModel {
                id: "grok-4.7".into(),
                parameters: Vec::new(),
            }],
        );
        let select = model(&shown);
        let SessionConfigSelectOptions::Grouped(groups) = &select.options else {
            panic!("vendors are groups");
        };
        let listed: Vec<_> = groups
            .iter()
            .map(|group| {
                (
                    &*group.group_id.0,
                    group.name.as_str(),
                    group
                        .options
                        .iter()
                        .map(|choice| &*choice.value.0)
                        .collect::<Vec<_>>(),
                )
            })
            .collect();
        assert_eq!(
            listed,
            [
                ("grok", "Grok", vec!["grok-4.7"]),
                ("claude", "Claude", vec!["claude-opus-5-5", "claude-opus-5"]),
                ("gpt", "OpenAI", vec!["gpt-5-mini"]),
                ("cursor", "Cursor", vec!["default", "composer-2.5"]),
            ]
        );
        assert!(groups.iter().all(|group| &*group.group_id.0 != "current"));
    }

    #[test]
    fn a_parameterized_catalogue_uses_the_existing_ladder_for_ranked_families() {
        use uniji_protocol::session_options::SessionConfigOptionCategory::Model;
        use uniji_protocol::session_options::ladder_stop;
        let raw = vec![cursor_select(
            "model",
            "Model",
            Model,
            "claude-opus-5-5",
            &[
                ("claude-opus-5-5", "Claude Opus 5.5"),
                ("claude-opus-5", "Claude Opus 5"),
                ("claude-sonnet-5", "Claude Sonnet 5"),
                ("claude-haiku-4-5", "Claude Haiku 4.5"),
                ("grok-4.7", "Grok 4.7"),
            ],
        )];
        let shown = present_with(
            &raw,
            &[ListedModel {
                id: "claude-opus-5-5".into(),
                parameters: Vec::new(),
            }],
        );
        let select = model(&shown);
        let SessionConfigSelectOptions::Grouped(groups) = &select.options else {
            panic!("vendors are groups");
        };
        let claude = groups
            .iter()
            .find(|group| &*group.group_id.0 == "claude")
            .unwrap();
        let stops: Vec<_> = claude
            .options
            .iter()
            .filter_map(|choice| ladder_stop(choice).map(|stop| (stop, &*choice.value.0)))
            .collect();
        assert_eq!(
            stops,
            [
                ("Haiku", "claude-haiku-4-5"),
                ("Sonnet", "claude-sonnet-5"),
                ("Opus", "claude-opus-5-5")
            ]
        );
        assert!(
            claude
                .options
                .iter()
                .any(|choice| &*choice.value.0 == "claude-opus-5" && ladder_stop(choice).is_none())
        );
        let opus = claude
            .options
            .iter()
            .find(|choice| &*choice.value.0 == "claude-opus-5-5")
            .unwrap();
        assert!(uniji_protocol::session_options::is_default(opus));
    }

    #[test]
    fn a_single_vendor_catalogue_still_gets_its_ladder() {
        use uniji_protocol::session_options::SessionConfigOptionCategory::Model;
        use uniji_protocol::session_options::ladder_stop;
        let raw = vec![cursor_select(
            "model",
            "Model",
            Model,
            "claude-opus-5-5",
            &[
                ("claude-opus-5-5", "Claude Opus 5.5"),
                ("claude-sonnet-5-5", "Claude Sonnet 5.5"),
                ("claude-haiku-5-5", "Claude Haiku 5.5"),
            ],
        )];
        let shown = present_with(
            &raw,
            &[ListedModel {
                id: "claude-opus-5-5".into(),
                parameters: Vec::new(),
            }],
        );
        let SessionConfigSelectOptions::Grouped(groups) = &model(&shown).options else {
            panic!("one vendor is still a group");
        };
        let [claude] = groups.as_slice() else {
            panic!("one group, got {}", groups.len());
        };
        assert_eq!(&*claude.group_id.0, "claude");
        assert_eq!(
            claude
                .options
                .iter()
                .filter_map(ladder_stop)
                .collect::<Vec<_>>(),
            ["Haiku", "Sonnet", "Opus"]
        );
    }

    #[test]
    fn each_vendor_of_a_catalogue_lands_on_its_own_default() {
        use uniji_protocol::session_options::SessionConfigOptionCategory::Model;
        use uniji_protocol::session_options::is_default;
        let raw = vec![cursor_select(
            "model",
            "Model",
            Model,
            "default",
            &[
                ("default", "Auto"),
                ("claude-opus-5-5", "Claude Opus 5.5"),
                ("claude-sonnet-5-5", "Claude Sonnet 5.5"),
                ("gpt-5.6-sol", "GPT-5.6 Sol"),
                ("gpt-5.6-terra", "GPT-5.6 Terra"),
                ("gpt-5.6-luna", "GPT-5.6 Luna"),
                ("gemini-4-neon", "Gemini 4 Neon"),
                ("gemini-4-carbon", "Gemini 4 Carbon"),
                ("gemini-4-hydrogen", "Gemini 4 Hydrogen"),
                ("gemini-4-argon", "Gemini 4 Argon"),
                ("gemini-3.8-flash", "Gemini 3.8 Flash"),
                ("muse-wonder-1.0", "Muse Wonder 1.0"),
                ("muse-spark-1.3", "Muse Spark 1.3"),
                ("qwen3.8-flash", "Qwen 3.8 Flash"),
                ("qwen3.7-plus", "Qwen 3.7 Plus"),
                ("qwen4-max", "Qwen 4 Max"),
                ("mistral-small-4-0-26-03", "Mistral Small 4"),
                ("mistral-medium-3-5", "Mistral Medium 3.5"),
                ("mistral-large-4-0", "Mistral Large 4"),
            ],
        )];
        let shown = present_with(
            &raw,
            &[ListedModel {
                id: "default".into(),
                parameters: Vec::new(),
            }],
        );
        let SessionConfigSelectOptions::Grouped(groups) = &model(&shown).options else {
            panic!("vendors are groups");
        };
        let defaults: Vec<_> = groups
            .iter()
            .map(|group| {
                (
                    &*group.group_id.0,
                    group
                        .options
                        .iter()
                        .filter(|choice| is_default(choice))
                        .map(|choice| &*choice.value.0)
                        .collect::<Vec<_>>(),
                )
            })
            .collect();
        assert_eq!(
            defaults,
            [
                ("cursor", vec![]),
                ("claude", vec!["claude-opus-5-5"]),
                ("gpt", vec!["gpt-5.6-sol"]),
                ("gemini", vec!["gemini-4-neon"]),
                ("muse", vec!["muse-spark-1.3"]),
                ("qwen", vec!["qwen4-max"]),
                ("mistral", vec!["mistral-large-4-0"]),
            ]
        );
        let stops_of = |vendor: &str| {
            groups
                .iter()
                .find(|group| &*group.group_id.0 == vendor)
                .unwrap()
                .options
                .iter()
                .filter_map(uniji_protocol::session_options::ladder_stop)
                .collect::<Vec<_>>()
        };
        assert_eq!(stops_of("gemini"), ["Hydrogen", "Neon", "Carbon"]);
        assert_eq!(stops_of("muse"), ["Spark", "Wonder"]);
        assert_eq!(stops_of("qwen"), ["Flash", "Plus", "Max"]);
        assert_eq!(stops_of("mistral"), ["Small", "Medium", "Large"]);
    }

    #[test]
    fn a_parameterized_catalogue_marks_the_recommended_level() {
        use uniji_protocol::session_options::SessionConfigOptionCategory::{Model, ThoughtLevel};
        let raw = vec![
            cursor_select(
                "model",
                "Model",
                Model,
                "claude-opus-5-5",
                &[
                    ("claude-opus-5-5", "Claude Opus 5.5"),
                    ("grok-4.7", "Grok 4.7"),
                ],
            ),
            cursor_select(
                "effort",
                "Effort",
                ThoughtLevel,
                "high",
                &[("low", "Low"), ("medium", "Medium"), ("high", "High")],
            ),
        ];
        let shown = present_with(
            &raw,
            &[ListedModel {
                id: "claude-opus-5-5".into(),
                parameters: Vec::new(),
            }],
        );
        let SessionConfigKind::Select(effort) = &option(&shown, "effort").kind else {
            panic!("effort is a select");
        };
        let marked: Vec<_> = choices(&effort.options)
            .into_iter()
            .filter(|choice| uniji_protocol::session_options::is_recommended(choice))
            .map(|choice| &*choice.value.0)
            .collect();
        assert_eq!(marked, ["medium"]);
    }

    #[test]
    fn a_combined_catalogue_still_lists_each_model_once_without_a_list_reply() {
        let ids: Vec<_> = choices(&model(&present(&captured("codex"))).options)
            .iter()
            .map(|choice| choice.value.0.clone())
            .collect();
        assert_eq!(ids.len(), 8);
        assert!(ids.iter().all(|id| !id.contains('[')));
    }
}
