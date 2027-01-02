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

/// Each vendor's families, cheapest and least capable first.
const RANKS: &[(Vendor, &[&str])] = &[
    (Vendor::Claude, &["haiku", "sonnet", "opus", "fable"]),
    (Vendor::Gpt, &["luna", "terra", "sol", "astra"]),
    (Vendor::Gemini, &["hydrogen", "neon", "carbon"]),
    (Vendor::Mistral, &["small", "medium", "large"]),
    (Vendor::Qwen, &["flash", "plus", "max"]),
    (Vendor::Muse, &["spark", "wonder"]),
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

/// The newest model of the cheapest ranked family a `model` select offers. Between vendors, the
/// first the ladder table names wins a tie.
#[must_use]
pub fn cheapest(select: &SessionConfigSelect) -> Option<&SessionConfigSelectOption> {
    let choices: Vec<&SessionConfigSelectOption> = match &select.options {
        SessionConfigSelectOptions::Ungrouped(choices) => choices.iter().collect(),
        SessionConfigSelectOptions::Grouped(groups) => {
            groups.iter().flat_map(|group| &group.options).collect()
        }
        _ => Vec::new(),
    };
    let mut best: Option<((usize, usize), Vec<u32>, &SessionConfigSelectOption)> = None;
    for choice in choices {
        let Some(name) = parsed(choice) else { continue };
        let Some(rank) = rank(&name) else { continue };
        let vendor = RANKS.iter().position(|(vendor, _)| *vendor == name.vendor);
        let place = (rank, vendor.unwrap_or(RANKS.len()));
        let better = best.as_ref().is_none_or(|(held, version, _)| {
            place < *held || (place == *held && name.version > *version)
        });
        if better {
            best = Some((place, name.version, choice));
        }
    }
    best.map(|(_, _, choice)| choice)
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
    let options = match by_provider(options).or_else(by_vendor) {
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

/// Past this many models a client folds a vendor's earlier versions under Older, so a list
/// this long is grouped by vendor even when no vendor has a ladder.
const FOLD_PAST: usize = 5;

/// An ungrouped or tiered select without `provider:` routes whose choices span
/// two or more vendors, grouped by vendor when one of them has a ladder or the
/// list is long enough to fold.
fn by_vendor(
    options: SessionConfigSelectOptions,
) -> Result<Vec<SessionConfigSelectGroup>, SessionConfigSelectOptions> {
    let choices: Vec<SessionConfigSelectOption> = match &options {
        SessionConfigSelectOptions::Ungrouped(choices) => choices.clone(),
        SessionConfigSelectOptions::Grouped(groups) if is_tiered(groups) => {
            groups.iter().flat_map(|g| g.options.clone()).collect()
        }
        _ => return Err(options),
    };
    if choices
        .iter()
        .any(|choice| choice.value.0.contains(':') || provider_of(choice).is_some())
    {
        return Err(options);
    }
    let long = choices.len() > FOLD_PAST;
    let mut groups = Vec::new();
    let mut other = Vec::new();
    for (vendor, choices) in by_vendor_key(choices) {
        if vendor.alias {
            other.extend(choices);
        } else {
            groups.push(vendor_group(vendor.id, choices));
        }
    }
    if groups.len() < 2 || !(long || groups.iter().any(|group| !stops(&group.options).is_empty())) {
        return Err(options);
    }
    if !other.is_empty() {
        groups.push(SessionConfigSelectGroup::new(OTHER, "Other", other));
    }
    Ok(groups)
}

/// `choices` as one group per vendor, in the order the models arrived, an alias's vendor
/// included, so a catalogue's Auto (`default`) joins the vendor the table gives it.
pub(crate) fn vendor_groups(
    choices: Vec<SessionConfigSelectOption>,
) -> Vec<SessionConfigSelectGroup> {
    by_vendor_key(choices)
        .into_iter()
        .map(|(vendor, choices)| vendor_group(vendor.id, choices))
        .collect()
}

/// A vendor is an alias only when every model in it reads its vendor off the table alone.
fn by_vendor_key(
    choices: Vec<SessionConfigSelectOption>,
) -> Vec<(VendorKey, Vec<SessionConfigSelectOption>)> {
    let mut vendors: Vec<(VendorKey, Vec<SessionConfigSelectOption>)> = Vec::new();
    for choice in choices {
        let key = vendor_of(&choice);
        match vendors.iter_mut().find(|(vendor, _)| vendor.id == key.id) {
            Some((vendor, group)) => {
                vendor.alias &= key.alias;
                group.push(choice);
            }
            None => vendors.push((key, vec![choice])),
        }
    }
    vendors
}

fn vendor_group(id: String, choices: Vec<SessionConfigSelectOption>) -> SessionConfigSelectGroup {
    let name = vendor_name(&id);
    SessionConfigSelectGroup::new(id, name, choices)
}

struct VendorKey {
    id: String,
    /// Read from the vendor table off an id with no vendor word, so it forms no vendor alone.
    alias: bool,
}

/// The vendor a model name parses to, from the id, a ranked label, or a
/// description naming the model an alias stands for (claude-agent-acp's
/// `default` reads *Fable 5.1*), else the vendor table's word for the id.
fn vendor_of(choice: &SessionConfigSelectOption) -> VendorKey {
    parsed(choice)
        .or_else(|| {
            choice
                .description
                .as_deref()
                .and_then(ModelName::from_label)
                .filter(|name| rank(name).is_some())
        })
        .map_or_else(
            || VendorKey {
                id: vendor_slug(&choice.value.0).to_string(),
                alias: !choice.value.0.contains('-'),
            },
            |name| VendorKey {
                id: name.vendor.id().to_string(),
                alias: false,
            },
        )
}

/// Auto (`default`) and Composer are Cursor's own models.
fn vendor_slug(id: &str) -> &str {
    match id.split('-').next().filter(|slug| !slug.is_empty()) {
        Some("default" | "composer") => "cursor",
        Some(slug) if slug.starts_with("qwen") => "qwen",
        Some(slug) => slug,
        None => id,
    }
}

fn vendor_name(slug: &str) -> String {
    match slug {
        "cursor" => "Cursor".to_string(),
        "gpt" => "OpenAI".to_string(),
        "glm" => "GLM".to_string(),
        "deepseek" => "DeepSeek".to_string(),
        other => {
            let mut letters = other.chars();
            match letters.next() {
                Some(first) => first.to_uppercase().to_string() + letters.as_str(),
                None => String::new(),
            }
        }
    }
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
    for choices in &mut groups {
        for family in default_families() {
            if mark_family_stop(choices, &family.id) {
                return;
            }
        }
    }
}

/// One default per vendor group of a catalogue: each vendor lands on its own.
/// The protocol specification's *Session config options* page states the rule.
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

    use super::{arrange, cheapest};

    #[test]
    fn the_cheapest_model_is_the_newest_of_the_lowest_ranked_family() {
        let select = |choices: &[(&str, &str)]| {
            let choices: Vec<_> = choices
                .iter()
                .map(|(value, name)| {
                    SessionConfigSelectOption::new(value.to_string(), name.to_string())
                })
                .collect();
            SessionConfigSelect::new("default", choices)
        };
        let claude = select(&[
            ("default", "Default (recommended)"),
            ("opus", "Opus 5.5"),
            ("claude-haiku-4-5-20251001", "Haiku 4.5"),
            ("haiku", "Haiku 5.5"),
            ("sonnet", "Sonnet 5.5"),
        ]);
        let picked = |select: &SessionConfigSelect| {
            cheapest(select).map(|choice| choice.value.0.to_string())
        };
        assert_eq!(picked(&claude).as_deref(), Some("haiku"));
        let single = select(&[("sonnet", "Sonnet 5.5"), ("custom", "Custom")]);
        assert_eq!(picked(&single).as_deref(), Some("sonnet"));
        assert_eq!(picked(&select(&[("a", "A"), ("b", "B")])), None);
    }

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
            serde_json::from_str(crate::testing::PI_MODELS_TIERED).expect("capture");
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
    fn one_provider_offering_two_vendors_stays_ungrouped() {
        let select = ungrouped(&[
            "nous/claude-sonnet-5-5",
            "nous/claude-opus-5-5",
            "nous/gemini-4-neon",
            "nous/gemini-4-carbon",
        ]);
        assert!(
            matches!(select.options, SessionConfigSelectOptions::Ungrouped(_)),
            "{:?}",
            select.options
        );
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

    #[test]
    fn gemini_climbs_hydrogen_neon_carbon_and_defaults_to_neon() {
        let models = [
            "gemini-4-neon",
            "gemini-4-carbon",
            "gemini-4-hydrogen",
            "gemini-4-argon",
            "gemini-3.8-flash",
            "gemini-3.1-pro",
        ];
        let select = arranged(
            "google:gemini-4-hydrogen",
            vec![provider("google", &models)],
        );
        let group = &groups(&select)[0];
        assert_eq!(
            ladder(group),
            (
                pairs(&[
                    ("google:gemini-4-hydrogen", "Hydrogen"),
                    ("google:gemini-4-neon", "Neon"),
                    ("google:gemini-4-carbon", "Carbon"),
                ]),
                Some("google:gemini-4-neon".to_string())
            )
        );
        let older: Vec<_> = group.options[3..]
            .iter()
            .map(|choice| &*choice.value.0)
            .collect();
        assert_eq!(
            older,
            [
                "google:gemini-4-argon",
                "google:gemini-3.8-flash",
                "google:gemini-3.1-pro"
            ]
        );
    }

    #[test]
    fn mistral_qwen_and_muse_climb_their_ladders() {
        let mistral = arranged(
            "mistral:mistral-small-4-0-26-03",
            vec![provider(
                "mistral",
                &[
                    "mistral-large-4-0",
                    "mistral-medium-3-5-26-04",
                    "mistral-small-4-0-26-03",
                    "mistral-large-3-0",
                ],
            )],
        );
        assert_eq!(
            ladder(&groups(&mistral)[0]),
            (
                pairs(&[
                    ("mistral:mistral-small-4-0-26-03", "Small"),
                    ("mistral:mistral-medium-3-5-26-04", "Medium"),
                    ("mistral:mistral-large-4-0", "Large"),
                ]),
                Some("mistral:mistral-large-4-0".to_string())
            )
        );

        let qwen = arranged(
            "qwen:qwen3.8-flash",
            vec![provider(
                "qwen",
                &[
                    "qwen4-max",
                    "qwen3.8-max-0902",
                    "qwen3.7-plus",
                    "qwen3.8-flash",
                    "qwen3.8-27b",
                ],
            )],
        );
        assert_eq!(
            ladder(&groups(&qwen)[0]),
            (
                pairs(&[
                    ("qwen:qwen3.8-flash", "Flash"),
                    ("qwen:qwen3.7-plus", "Plus"),
                    ("qwen:qwen4-max", "Max"),
                ]),
                Some("qwen:qwen4-max".to_string())
            )
        );

        let muse = arranged(
            "meta:muse-wonder-1.0",
            vec![provider(
                "meta",
                &[
                    "muse-wonder-1.0",
                    "muse-spark-1.3",
                    "muse-spark-1.2",
                    "muse-wonder-1.0-full",
                ],
            )],
        );
        assert_eq!(
            ladder(&groups(&muse)[0]),
            (
                pairs(&[
                    ("meta:muse-spark-1.3", "Spark"),
                    ("meta:muse-wonder-1.0", "Wonder"),
                ]),
                Some("meta:muse-spark-1.3".to_string())
            )
        );
    }

    #[test]
    fn an_ungrouped_multi_vendor_list_groups_by_vendor_so_each_gets_a_ladder() {
        let choices = [
            ("claude-sonnet-5-5", "Sonnet 5.5"),
            ("claude-opus-5-5", "Opus 5.5"),
            ("gemini-4-neon", "Gemini 4 Neon"),
            ("gemini-4-carbon", "Gemini 4 Carbon"),
            ("gemini-4-hydrogen", "Gemini 4 Hydrogen"),
            ("orchestrator-neon", "Orchestrator (Neon)"),
            ("orchestrator-carbon", "Orchestrator (Carbon)"),
            ("orchestrator-argon", "Orchestrator (Argon)"),
        ]
        .map(|(value, name)| SessionConfigSelectOption::new(value, name))
        .to_vec();
        let mut select = SessionConfigSelect::new(
            "gemini-4-neon",
            SessionConfigSelectOptions::Ungrouped(choices),
        );
        arrange(&mut select);
        assert_eq!(ids(&select), ["claude", "gemini", "orchestrator"]);
        let names: Vec<_> = groups(&select).iter().map(|g| &*g.name).collect();
        assert_eq!(names, ["Claude", "Gemini", "Orchestrator"]);
        assert_eq!(
            ladder(group(&select, "claude")).0,
            pairs(&[("claude-sonnet-5-5", "Sonnet"), ("claude-opus-5-5", "Opus"),])
        );
        assert_eq!(
            ladder(group(&select, "gemini")),
            (
                pairs(&[
                    ("gemini-4-hydrogen", "Hydrogen"),
                    ("gemini-4-neon", "Neon"),
                    ("gemini-4-carbon", "Carbon"),
                ]),
                Some("gemini-4-neon".to_string())
            )
        );
        assert_eq!(ladder(group(&select, "orchestrator")).0, Vec::new());

        let mut twice = select.clone();
        arrange(&mut twice);
        assert_eq!(select, twice);
    }

    #[test]
    fn aliased_gemini_and_claude_models_still_split_into_vendor_ladders() {
        let choices = [
            ("m-sonnet", "Sonnet 5.5"),
            ("m-opus", "Opus 5.5"),
            ("m-neon", "Gemini 4 Neon"),
            ("m-carbon", "Gemini 4 Carbon"),
            ("m-hydrogen", "Gemini 4 Hydrogen"),
            ("orch", "Orchestrator (Neon)"),
        ]
        .map(|(value, name)| SessionConfigSelectOption::new(value, name))
        .to_vec();
        let mut select =
            SessionConfigSelect::new("m-neon", SessionConfigSelectOptions::Ungrouped(choices));
        arrange(&mut select);
        assert_eq!(ids(&select), ["claude", "gemini", "other"]);
        assert_eq!(
            ladder(group(&select, "gemini")).0,
            pairs(&[
                ("m-hydrogen", "Hydrogen"),
                ("m-neon", "Neon"),
                ("m-carbon", "Carbon"),
            ])
        );
        assert_eq!(
            ladder(group(&select, "claude")).0,
            pairs(&[("m-sonnet", "Sonnet"), ("m-opus", "Opus")])
        );
    }
}
