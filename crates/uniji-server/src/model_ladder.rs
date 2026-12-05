//! A provider's models as a ladder of ranked families, cheapest first.

use std::collections::BTreeMap;

use crate::default_model::default_families;
use uniji_protocol::session_options::{
    SessionConfigSelect, SessionConfigSelectGroup, SessionConfigSelectOption,
    SessionConfigSelectOptions, is_default, ladder_stop, marked_default, marked_ladder,
};

use crate::model_name::{ModelName, Vendor};
use crate::models::{CURRENT, OLDER};
use crate::provider_name::provider_name;

const OTHER: &str = "other";

/// Each vendor's families, cheapest and least capable first; codex-acp's own
/// descriptions order the GPT ones.
const RANKS: &[(Vendor, &[&str])] = &[
    (Vendor::Claude, &["haiku", "sonnet", "opus", "fable"]),
    (Vendor::Gpt, &["luna", "terra", "sol", "astra"]),
];

/// The family's place on its vendor's ladder, for a variant-free model.
#[must_use]
pub(crate) fn rank(name: &ModelName) -> Option<usize> {
    if !name.variant.is_empty() {
        return None;
    }
    let family = name.family.as_deref()?;
    RANKS
        .iter()
        .find(|(vendor, _)| *vendor == name.vendor)?
        .1
        .iter()
        .position(|ranked| *ranked == family)
}

fn parsed(choice: &SessionConfigSelectOption) -> Option<ModelName> {
    ModelName::from_value(&choice.value.0)
        .or_else(|| ModelName::from_label(&choice.name).filter(|n| rank(n).is_some()))
}

/// Indices of `choices` that are the ladder's stops, cheapest first: the newest
/// model of each ranked family, when exactly one vendor has two or more.
fn stops(choices: &[SessionConfigSelectOption]) -> Vec<usize> {
    let mut newest: BTreeMap<(&'static str, usize), (usize, Vec<u32>)> = BTreeMap::new();
    for (index, choice) in choices.iter().enumerate() {
        let Some(name) = parsed(choice) else { continue };
        let Some(rank) = rank(&name) else { continue };
        let key = (name.vendor.id(), rank);
        if newest
            .get(&key)
            .is_none_or(|(_, best)| name.version > *best)
        {
            newest.insert(key, (index, name.version));
        }
    }
    let mut by_vendor: BTreeMap<&str, Vec<usize>> = BTreeMap::new();
    for ((vendor, _), (index, _)) in &newest {
        by_vendor.entry(vendor).or_default().push(*index);
    }
    let mut laddered = by_vendor.into_values().filter(|stops| stops.len() >= 2);
    match (laddered.next(), laddered.next()) {
        (Some(stops), None) => stops,
        _ => Vec::new(),
    }
}

/// `choices` with its stops first and marked, and the rest after them.
fn laddered(
    choices: Vec<SessionConfigSelectOption>,
) -> Option<(
    Vec<SessionConfigSelectOption>,
    Vec<SessionConfigSelectOption>,
)> {
    let stops = stops(&choices);
    if stops.is_empty() {
        return None;
    }
    let mut slots: Vec<Option<SessionConfigSelectOption>> = choices.into_iter().map(Some).collect();
    let marked = stops
        .iter()
        .filter_map(|&index| {
            let choice = slots[index].take()?;
            let family = parsed(&choice)?.family_name()?;
            Some(marked_ladder(choice, &family))
        })
        .collect();
    Some((marked, slots.into_iter().flatten().collect()))
}

/// Arranges a `model` select as its providers' ladders, then marks a default
/// from the table of default families when the select marks none.
pub(crate) fn arrange(select: &mut SessionConfigSelect) {
    let options = std::mem::replace(
        &mut select.options,
        SessionConfigSelectOptions::Ungrouped(Vec::new()),
    );
    let options = match by_provider(options) {
        Ok(groups) => SessionConfigSelectOptions::Grouped(groups),
        Err(options) => options,
    };
    select.options = match options {
        SessionConfigSelectOptions::Ungrouped(choices) => single(choices),
        SessionConfigSelectOptions::Grouped(groups) if is_tiered(&groups) => {
            let flat = groups.iter().flat_map(|g| g.options.clone()).collect();
            match laddered(flat) {
                Some(_) => single(groups.into_iter().flat_map(|g| g.options).collect()),
                None => SessionConfigSelectOptions::Grouped(groups),
            }
        }
        SessionConfigSelectOptions::Grouped(groups) => SessionConfigSelectOptions::Grouped(
            groups
                .into_iter()
                .map(|mut group| {
                    let choices = std::mem::take(&mut group.options);
                    group.options = match laddered(choices.clone()) {
                        Some((mut stops, rest)) => {
                            stops.extend(rest);
                            stops
                        }
                        None => choices,
                    };
                    group
                })
                .collect(),
        ),
        other => other,
    };
    mark_default(select);
}

/// Marks ranked families on groups a catalogue already formed, so the sheet's
/// existing ladder draws them.
pub(crate) fn mark_ladders(select: &mut SessionConfigSelect) {
    let SessionConfigSelectOptions::Grouped(groups) = &mut select.options else {
        return;
    };
    for group in groups.iter_mut() {
        let choices = std::mem::take(&mut group.options);
        group.options = match laddered(choices.clone()) {
            Some((mut stops, rest)) => {
                stops.extend(rest);
                stops
            }
            None => choices,
        };
        if !group.options.iter().any(is_default) {
            mark_table_default(&mut group.options);
        }
    }
}

fn prefix(text: &str) -> Option<&str> {
    let (prefix, _) = text.split_once('/')?;
    (!prefix.is_empty() && !prefix.contains(|c: char| c.is_whitespace() || c == ':'))
        .then_some(prefix)
}

fn provider_of(choice: &SessionConfigSelectOption) -> Option<String> {
    prefix(&choice.value.0)
        .or_else(|| prefix(&choice.name))
        .map(str::to_string)
}

/// An ungrouped or tiered select whose choices name two or more `provider/`
/// prefixes, as one group per provider with the prefix dropped from labels.
fn by_provider(
    options: SessionConfigSelectOptions,
) -> Result<Vec<SessionConfigSelectGroup>, SessionConfigSelectOptions> {
    let choices: Vec<SessionConfigSelectOption> = match &options {
        SessionConfigSelectOptions::Ungrouped(choices) => choices.clone(),
        SessionConfigSelectOptions::Grouped(groups) if is_tiered(groups) => {
            groups.iter().flat_map(|g| g.options.clone()).collect()
        }
        _ => return Err(options),
    };
    let mut providers: Vec<(String, Vec<SessionConfigSelectOption>)> = Vec::new();
    let mut other = Vec::new();
    for mut choice in choices {
        let Some(provider) = provider_of(&choice) else {
            other.push(choice);
            continue;
        };
        if let Some(name) = choice.name.strip_prefix(&format!("{provider}/")) {
            choice.name = name.to_string();
        }
        match providers.iter_mut().find(|(id, _)| *id == provider) {
            Some((_, group)) => group.push(choice),
            None => providers.push((provider, vec![choice])),
        }
    }
    if providers.len() < 2 {
        return Err(options);
    }
    let mut groups: Vec<_> = providers
        .into_iter()
        .map(|(id, choices)| {
            let name = provider_name(&id);
            SessionConfigSelectGroup::new(id, name, choices)
        })
        .collect();
    if !other.is_empty() {
        groups.push(SessionConfigSelectGroup::new(OTHER, "Other", other));
    }
    Ok(groups)
}

fn is_tiered(groups: &[SessionConfigSelectGroup]) -> bool {
    groups
        .iter()
        .all(|group| [CURRENT, OLDER].contains(&&*group.group_id.0))
}

fn single(choices: Vec<SessionConfigSelectOption>) -> SessionConfigSelectOptions {
    match laddered(choices.clone()) {
        Some((stops, rest)) if rest.is_empty() => SessionConfigSelectOptions::Ungrouped(stops),
        Some((stops, rest)) => SessionConfigSelectOptions::Grouped(vec![
            SessionConfigSelectGroup::new(CURRENT, "Current", stops),
            SessionConfigSelectGroup::new(OLDER, "Older", rest),
        ]),
        None => SessionConfigSelectOptions::Ungrouped(choices),
    }
}

/// Marks the stop of the first table family on offer, the current value's
/// group searched first; a backend's own mark wins.
fn mark_default(select: &mut SessionConfigSelect) {
    let current = select.current_value.clone();
    let mut groups: Vec<&mut Vec<SessionConfigSelectOption>> = match &mut select.options {
        SessionConfigSelectOptions::Ungrouped(choices) => vec![choices],
        SessionConfigSelectOptions::Grouped(groups) => {
            groups.iter_mut().map(|group| &mut group.options).collect()
        }
        _ => return,
    };
    if groups.iter().any(|choices| choices.iter().any(is_default)) {
        return;
    }
    groups.sort_by_key(|choices| !choices.iter().any(|choice| choice.value == current));
    for family in default_families() {
        for choices in &mut groups {
            if mark_family_stop(choices, &family.id) {
                return;
            }
        }
    }
}

/// One default per vendor group of a catalogue: each vendor lands on its own.
/// `docs/protocol/session-config-options.md`.
fn mark_table_default(choices: &mut [SessionConfigSelectOption]) {
    for family in default_families() {
        if mark_family_stop(choices, &family.id) {
            return;
        }
    }
}

fn mark_family_stop(choices: &mut [SessionConfigSelectOption], family: &str) -> bool {
    let stop = choices.iter_mut().find(|choice| {
        ladder_stop(choice).is_some()
            && parsed(choice).and_then(|name| name.family_id()).as_deref() == Some(family)
    });
    if let Some(choice) = stop {
        *choice = marked_default(choice.clone());
        return true;
    }
    false
}

#[cfg(test)]
mod tests {
    use uniji_protocol::session_options::{
        SessionConfigKind, SessionConfigOption, SessionConfigOptionCategory, SessionConfigSelect,
        SessionConfigSelectGroup, SessionConfigSelectOption, SessionConfigSelectOptions,
        is_default, ladder_stop, marked_default,
    };

    use super::arrange;

    fn codex_capture() -> SessionConfigSelect {
        let capture: serde_json::Value = serde_json::from_str(include_str!(
            "../tests/fixtures/codex-acp-2.5.0-session.json"
        ))
        .expect("capture");
        let options = capture["new"]["configOptions"]
            .as_array()
            .expect("config options")
            .clone();
        let shown = crate::model_config::present(&crate::config::options_from_json(&options));
        shown
            .into_iter()
            .find(|option| option.category == Some(SessionConfigOptionCategory::Model))
            .and_then(|option| match option.kind {
                SessionConfigKind::Select(select) => Some(select),
                _ => None,
            })
            .expect("a model select")
    }

    fn provider(slug: &str, models: &[&str]) -> SessionConfigSelectGroup {
        SessionConfigSelectGroup::new(
            slug.to_string(),
            slug.to_string(),
            models
                .iter()
                .map(|model| SessionConfigSelectOption::new(format!("{slug}:{model}"), *model))
                .collect(),
        )
    }

    fn arranged(current: &str, groups: Vec<SessionConfigSelectGroup>) -> SessionConfigSelect {
        let mut select =
            SessionConfigSelect::new(current, SessionConfigSelectOptions::Grouped(groups));
        arrange(&mut select);
        select
    }

    fn groups(select: &SessionConfigSelect) -> &[SessionConfigSelectGroup] {
        let SessionConfigSelectOptions::Grouped(groups) = &select.options else {
            panic!("grouped: {:?}", select.options)
        };
        groups
    }

    fn ladder(group: &SessionConfigSelectGroup) -> (Vec<(String, String)>, Option<String>) {
        let stops = group
            .options
            .iter()
            .filter_map(|c| Some((c.value.0.to_string(), ladder_stop(c)?.to_string())))
            .collect();
        let default = group
            .options
            .iter()
            .find(|c| is_default(c))
            .map(|c| c.value.0.to_string());
        (stops, default)
    }

    fn pairs(stops: &[(&str, &str)]) -> Vec<(String, String)> {
        stops
            .iter()
            .map(|(v, f)| ((*v).to_string(), (*f).to_string()))
            .collect()
    }

    #[test]
    fn codex_climbs_luna_terra_sol_astra_and_defaults_to_sol() {
        let select = codex_capture();
        let groups = groups(&select);
        assert_eq!(&*groups[0].group_id.0, "current");
        assert_eq!(
            ladder(&groups[0]),
            (
                pairs(&[
                    ("gpt-6-luna", "Luna"),
                    ("gpt-6.1-terra", "Terra"),
                    ("gpt-6.1-sol", "Sol"),
                    ("gpt-6-astra", "Astra"),
                ]),
                Some("gpt-6.1-sol".to_string())
            )
        );
        let older: Vec<_> = groups[1].options.iter().map(|c| &*c.value.0).collect();
        assert_eq!(
            older,
            ["gpt-6-sol", "gpt-5.6-sol", "gpt-5.6-terra", "gpt-5.6-luna"]
        );
        assert_eq!(&*select.current_value.0, "gpt-6-astra");
    }

    #[test]
    fn a_ladder_follows_the_catalogue_as_it_changes() {
        let models = [
            "claude-fable-5.1",
            "claude-opus-5-5",
            "claude-sonnet-5",
            "claude-haiku-4-5-20251001",
            "claude-opus-4-8",
        ];
        let base = arranged(
            "anthropic:claude-opus-5-5",
            vec![provider("anthropic", &models)],
        );
        assert_eq!(
            ladder(&groups(&base)[0]),
            (
                pairs(&[
                    ("anthropic:claude-haiku-4-5-20251001", "Haiku"),
                    ("anthropic:claude-sonnet-5", "Sonnet"),
                    ("anthropic:claude-opus-5-5", "Opus"),
                    ("anthropic:claude-fable-5.1", "Fable"),
                ]),
                Some("anthropic:claude-opus-5-5".to_string())
            )
        );
        assert_eq!(
            &*groups(&base)[0].options[4].value.0,
            "anthropic:claude-opus-4-8",
            "what is not a stop follows the stops"
        );

        let mut added = models.to_vec();
        added.push("claude-opus-5-6");
        let added = arranged(
            "anthropic:claude-opus-5-5",
            vec![provider("anthropic", &added)],
        );
        let (stops, default) = ladder(&groups(&added)[0]);
        assert_eq!(stops[2], pairs(&[("anthropic:claude-opus-5-6", "Opus")])[0]);
        assert_eq!(default.as_deref(), Some("anthropic:claude-opus-5-6"));

        let removed = arranged(
            "anthropic:claude-opus-5-5",
            vec![provider("anthropic", &models[1..])],
        );
        assert_eq!(ladder(&groups(&removed)[0]).0.len(), 3, "no Fable stop");

        let missing = arranged("anthropic:local", vec![provider("anthropic", &models)]);
        assert_eq!(ladder(&groups(&missing)[0]), ladder(&groups(&base)[0]));
    }

    #[test]
    fn a_provider_without_two_ranked_families_keeps_its_list() {
        let models = [
            "claude-opus-5-5",
            "claude-opus-5",
            "deepseek/deepseek-v4-pro",
        ];
        let select = arranged("a:claude-opus-5-5", vec![provider("a", &models)]);
        let group = &groups(&select)[0];
        assert_eq!(ladder(group), (Vec::new(), None));
        let values: Vec<_> = group
            .options
            .iter()
            .map(|c| c.value.0.to_string())
            .collect();
        assert_eq!(values, models.map(|m| format!("a:{m}")));
    }

    #[test]
    fn a_provider_with_two_vendors_ladders_keeps_its_list() {
        let models = [
            "anthropic/claude-opus-5.5",
            "anthropic/claude-haiku-5.5",
            "openai/gpt-6-luna",
            "openai/gpt-6-astra",
        ];
        let select = arranged("nous:openai/gpt-6-luna", vec![provider("nous", &models)]);
        assert_eq!(ladder(&groups(&select)[0]).0, Vec::new());
    }

    #[test]
    fn a_backend_default_wins_over_the_table() {
        let mut group = provider("anthropic", &["claude-sonnet-5", "claude-opus-5-5"]);
        group.options[0] = marked_default(group.options[0].clone());
        let select = arranged("anthropic:claude-opus-5-5", vec![group]);
        assert_eq!(
            ladder(&groups(&select)[0]).1.as_deref(),
            Some("anthropic:claude-sonnet-5")
        );
    }

    #[test]
    fn the_default_is_searched_in_the_current_providers_group_first() {
        let select = arranged(
            "two:claude-sonnet-5",
            vec![
                provider("one", &["claude-sonnet-5", "claude-opus-5-5"]),
                provider("two", &["claude-sonnet-5", "claude-opus-5-5"]),
            ],
        );
        assert_eq!(ladder(&groups(&select)[0]).1, None);
        assert_eq!(
            ladder(&groups(&select)[1]).1.as_deref(),
            Some("two:claude-opus-5-5")
        );
    }

    #[test]
    fn an_alias_takes_the_version_its_label_names() {
        let choices = [
            ("default", "Default (recommended)"),
            ("opus", "Opus 5.5"),
            ("claude-fable-5-1", "Fable 5.1"),
            ("sonnet", "Sonnet 5"),
            ("haiku", "Haiku 4.5"),
            ("claude-opus-5", "Opus 5"),
            ("claude-fable-5", "Fable 5"),
            ("claude-opus-4-8", "Opus 4.8"),
            ("claude-sonnet-4-6", "Sonnet 4.6"),
        ]
        .map(|(value, name)| SessionConfigSelectOption::new(value, name))
        .to_vec();
        let mut select =
            SessionConfigSelect::new("opus", SessionConfigSelectOptions::Ungrouped(choices));
        arrange(&mut select);
        let groups = groups(&select);
        let stops: Vec<_> = groups[0]
            .options
            .iter()
            .map(|c| (&*c.value.0, ladder_stop(c).map(str::to_string)))
            .collect();
        assert_eq!(
            stops,
            [
                ("haiku", Some("Haiku".to_string())),
                ("sonnet", Some("Sonnet".to_string())),
                ("opus", Some("Opus".to_string())),
                ("claude-fable-5-1", Some("Fable".to_string())),
            ]
        );
        assert_eq!(ladder(&groups[0]).1.as_deref(), Some("opus"));
        assert!(groups[1].options.iter().any(|c| &*c.value.0 == "default"));
    }

    #[test]
    fn arranging_twice_changes_nothing() {
        let once = codex_capture();
        let mut twice = once.clone();
        arrange(&mut twice);
        assert_eq!(once, twice);
    }

    fn model_select(options: &[SessionConfigOption]) -> SessionConfigSelect {
        crate::model_config::present(options)
            .into_iter()
            .find(|option| option.category == Some(SessionConfigOptionCategory::Model))
            .and_then(|option| match option.kind {
                SessionConfigKind::Select(select) => Some(select),
                _ => None,
            })
            .expect("a model select")
    }

    fn pi_acp_capture() -> SessionConfigSelect {
        let options: serde_json::Value =
            serde_json::from_str(include_str!("../tests/fixtures/pi-acp-session-new.json"))
                .expect("capture");
        model_select(&crate::config::options_from_json(
            options.as_array().expect("config options"),
        ))
    }

    /// A `pi` provider's models as a translator hands them to `present`: tiered first.
    fn pi_tiered_capture() -> SessionConfigSelect {
        let models: Vec<serde_json::Value> =
            serde_json::from_str(include_str!("../tests/fixtures/pi-models-tiered.json"))
                .expect("capture");
        let choices = models
            .iter()
            .map(|model| {
                SessionConfigSelectOption::new(
                    model["id"].as_str().expect("id"),
                    model["label"].as_str().expect("label"),
                )
            })
            .collect();
        model_select(&[SessionConfigOption::select(
            "model",
            "Model",
            "openai-codex/gpt-6.1-sol",
            crate::models::tiered(choices),
        )
        .category(Some(SessionConfigOptionCategory::Model))])
    }

    fn ungrouped(values: &[&str]) -> SessionConfigSelect {
        let mut select = SessionConfigSelect::new(
            values[0],
            SessionConfigSelectOptions::Ungrouped(
                values
                    .iter()
                    .map(|value| SessionConfigSelectOption::new(*value, *value))
                    .collect(),
            ),
        );
        arrange(&mut select);
        select
    }

    fn ids(select: &SessionConfigSelect) -> Vec<&str> {
        groups(select).iter().map(|g| &*g.group_id.0).collect()
    }

    fn group<'a>(select: &'a SessionConfigSelect, id: &str) -> &'a SessionConfigSelectGroup {
        groups(select)
            .iter()
            .find(|g| &*g.group_id.0 == id)
            .expect("a provider group")
    }

    #[test]
    fn a_pi_acp_list_groups_by_provider() {
        let select = pi_acp_capture();
        assert_eq!(
            ids(&select),
            ["openai-codex", "claude-agent-sdk", "llama-local"]
        );
        let names: Vec<_> = groups(&select).iter().map(|g| &*g.name).collect();
        assert_eq!(names, ["Codex", "Claude", "llama-local"]);
        for group in groups(&select) {
            for choice in &group.options {
                assert!(!choice.name.contains('/'), "{}", choice.name);
                assert!(
                    choice
                        .value
                        .0
                        .starts_with(&format!("{}/", group.group_id.0))
                );
            }
        }
        let marked: Vec<_> = groups(&select)
            .iter()
            .filter(|g| g.options.iter().any(is_default))
            .map(|g| &*g.group_id.0)
            .collect();
        assert_eq!(marked.len(), 1, "{marked:?}");
    }

    #[test]
    fn each_frontier_provider_ladders_and_local_ones_do_not() {
        let select = pi_tiered_capture();
        assert_eq!(
            ids(&select),
            [
                "openai-codex",
                "claude-agent-sdk",
                "llama.cpp",
                "llama-local"
            ]
        );
        let stops = |id| {
            ladder(group(&select, id))
                .0
                .into_iter()
                .map(|(value, family)| (value.rsplit('/').next().unwrap_or("").to_string(), family))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            stops("openai-codex"),
            pairs(&[
                ("gpt-6-luna", "Luna"),
                ("gpt-6.1-terra", "Terra"),
                ("gpt-6.1-sol", "Sol"),
                ("gpt-6-astra", "Astra"),
            ])
        );
        assert_eq!(
            stops("claude-agent-sdk"),
            pairs(&[
                ("claude-haiku-5-5", "Haiku"),
                ("claude-sonnet-5-5", "Sonnet"),
                ("claude-opus-5-5", "Opus"),
                ("claude-fable-5-2", "Fable"),
            ])
        );
        assert_eq!(stops("llama.cpp"), Vec::<(String, String)>::new());
        assert_eq!(stops("llama-local"), Vec::<(String, String)>::new());
    }

    fn name_of<'a>(select: &'a SessionConfigSelect, value: &str) -> &'a str {
        groups(select)
            .iter()
            .flat_map(|g| &g.options)
            .find(|c| &*c.value.0 == value)
            .map(|c| &*c.name)
            .expect("a choice")
    }

    #[test]
    fn a_pi_model_is_named_from_its_id() {
        let tiered = pi_tiered_capture();
        for (value, name) in [
            ("claude-agent-sdk/claude-opus-5-5", "Opus 5.5"),
            ("claude-agent-sdk/claude-sonnet-5-5", "Sonnet 5.5"),
            ("claude-agent-sdk/claude-haiku-4-5", "Haiku 4.5 (latest)"),
            ("openai-codex/gpt-6-astra", "GPT-6 Astra"),
            ("llama-local/qwen3.8-27b", "qwen3.8-27b"),
        ] {
            assert_eq!(name_of(&tiered, value), name);
        }
        let acp = pi_acp_capture();
        for (value, name) in [
            ("claude-agent-sdk/claude-opus-5", "Opus 5"),
            ("openai-codex/gpt-6-astra", "GPT-6 Astra"),
            ("llama-local/qwen3.8-27b", "qwen3.8-27b"),
        ] {
            assert_eq!(name_of(&acp, value), name);
        }
    }

    #[test]
    fn the_same_model_under_two_providers_stays_in_each() {
        let select = pi_tiered_capture();
        for provider in ["llama.cpp", "llama-local"] {
            let choice = group(&select, provider)
                .options
                .iter()
                .find(|c| c.name == "qwen3.8-27b")
                .expect("qwen in each local provider");
            assert_eq!(&*choice.value.0, format!("{provider}/qwen3.8-27b"));
        }
    }

    #[test]
    fn a_prefixed_label_loses_its_prefix() {
        let select = ungrouped(&["a/x", "b/y"]);
        let names: Vec<_> = groups(&select)
            .iter()
            .flat_map(|g| g.options.iter().map(|c| (&*c.value.0, &*c.name)))
            .collect();
        assert_eq!(names, [("a/x", "x"), ("b/y", "y")]);
    }

    #[test]
    fn one_prefix_or_none_stays_ungrouped() {
        for values in [&["a/x", "a/y"][..], &["x", "y"], &["p:x", "q:y"]] {
            let select = ungrouped(values);
            assert!(
                matches!(select.options, SessionConfigSelectOptions::Ungrouped(_)),
                "{values:?}: {:?}",
                select.options
            );
        }
    }

    #[test]
    fn an_unprefixed_choice_joins_other() {
        let select = ungrouped(&["a/x", "b/y", "z"]);
        assert_eq!(ids(&select), ["a", "b", "other"]);
    }

    #[test]
    fn grouping_twice_changes_nothing() {
        let once = pi_tiered_capture();
        let mut twice = once.clone();
        arrange(&mut twice);
        assert_eq!(once, twice);
    }
}
