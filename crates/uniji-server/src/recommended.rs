//! The thinking level a model's vendor recommends, where the backend names none.
//!
//! A translator folds it into the option set it serves, so a client only reads
//! a mark.

use std::sync::LazyLock;

use serde::Deserialize;

use uniji_protocol::session_options::{
    SessionConfigKind, SessionConfigOption, SessionConfigOptionCategory, SessionConfigSelect,
    SessionConfigSelectOption, SessionConfigSelectOptions, is_recommended, marked_recommended,
    unmarked_recommended,
};

const RECOMMENDED_LEVELS_TOML: &str = include_str!("recommended_levels.toml");

/// One model's vendor-recommended level, with where and when it was read.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub(crate) struct RecommendedLevel {
    pub(crate) id: String,
    pub(crate) level: String,
    pub(crate) source: String,
    /// The day `source` was read, `YYYY-MM-DD`.
    pub(crate) read: String,
}

#[derive(Deserialize)]
struct Table {
    model: Vec<RecommendedLevel>,
}

// The table is compiled in and a test parses it, so a parse failure cannot reach a caller.
#[allow(clippy::expect_used)]
static TABLE: LazyLock<Vec<RecommendedLevel>> = LazyLock::new(|| {
    toml::from_str::<Table>(RECOMMENDED_LEVELS_TOML)
        .expect("recommended_levels.toml is compiled in and pinned by a test")
        .model
});

/// The entry for `model`, compared without a provider prefix (through the last
/// `/`) or a bracketed variant (`[1m]`), and with `.` read as `-`, as Nous
/// writes `claude-opus-5.5`.
#[must_use]
pub(crate) fn recommended_level(model: &str) -> Option<&'static RecommendedLevel> {
    let key = model_key(model).replace('.', "-");
    TABLE.iter().find(|entry| entry.id.replace('.', "-") == key)
}

fn model_key(model: &str) -> &str {
    let unprefixed = model.rsplit('/').next().unwrap_or(model);
    match unprefixed.find('[') {
        Some(bracket) if unprefixed.ends_with(']') => &unprefixed[..bracket],
        _ => unprefixed,
    }
}

/// The model the set's `model` select runs, if it has one: its current value,
/// or the listed id its label names when the value is an alias, as
/// claude-agent-acp's `fable` is labelled `Fable 5.1`.
#[must_use]
pub fn selected_model(options: &[SessionConfigOption]) -> Option<String> {
    let select = options
        .iter()
        .find_map(|option| match (&option.category, &option.kind) {
            (Some(SessionConfigOptionCategory::Model), SessionConfigKind::Select(select)) => {
                Some(select)
            }
            _ => None,
        })?;
    let current = &*select.current_value.0;
    if recommended_level(current).is_some() {
        return Some(current.to_string());
    }
    let labelled = choices(select)
        .find(|choice| *choice.value.0 == *current)
        .and_then(|choice| labelled_level(&choice.name));
    Some(labelled.map_or_else(|| current.to_string(), |entry| entry.id.clone()))
}

/// The entry for a model choice, by its id past any `provider:` route or, for an alias, the
/// model its label names.
#[must_use]
pub(crate) fn choice_level(value: &str, label: &str) -> Option<&'static RecommendedLevel> {
    let unrouted = value.rsplit_once(':').map_or(value, |(_, model)| model);
    recommended_level(unrouted).or_else(|| labelled_level(label))
}

fn labelled_level(label: &str) -> Option<&'static RecommendedLevel> {
    let normalized = label
        .split_whitespace()
        .collect::<Vec<_>>()
        .join("-")
        .to_ascii_lowercase()
        .replace('.', "-");
    if normalized.is_empty() {
        return None;
    }
    TABLE.iter().find(|entry| {
        let id = entry.id.replace('.', "-");
        id == normalized
            || id
                .split_once('-')
                .is_some_and(|(_, unprefixed)| unprefixed == normalized)
    })
}

/// Marks `model`'s recommended level on each `thought_level` select that marks
/// none. A select that already carries a mark keeps it: the backend's word wins.
pub fn mark_recommended(options: &mut [SessionConfigOption], model: &str) {
    let Some(entry) = recommended_level(model) else {
        return;
    };
    for option in options {
        if option.category != Some(SessionConfigOptionCategory::ThoughtLevel) {
            continue;
        }
        let SessionConfigKind::Select(select) = &mut option.kind else {
            continue;
        };
        if choices(select).any(is_recommended) {
            continue;
        }
        if let Some(choice) = choices_mut(select).find(|choice| *choice.value.0 == *entry.level) {
            *choice = marked_recommended(choice.clone());
        }
    }
}

/// Marks the level the selected model's vendor recommends, after a starting
/// value moved the model: every mark the set carried, the backend's included,
/// was for the model it was declared at.
pub fn remark_recommended(options: &mut [SessionConfigOption]) {
    for option in options.iter_mut() {
        if option.category != Some(SessionConfigOptionCategory::ThoughtLevel) {
            continue;
        }
        if let SessionConfigKind::Select(select) = &mut option.kind {
            for choice in choices_mut(select) {
                if is_recommended(choice) {
                    *choice = unmarked_recommended(choice.clone());
                }
            }
        }
    }
    if let Some(model) = selected_model(options) {
        mark_recommended(options, &model);
    }
}

fn choices(
    select: &SessionConfigSelect,
) -> Box<dyn Iterator<Item = &SessionConfigSelectOption> + '_> {
    match &select.options {
        SessionConfigSelectOptions::Ungrouped(choices) => Box::new(choices.iter()),
        SessionConfigSelectOptions::Grouped(groups) => {
            Box::new(groups.iter().flat_map(|group| &group.options))
        }
        _ => Box::new(std::iter::empty()),
    }
}

fn choices_mut(
    select: &mut SessionConfigSelect,
) -> Box<dyn Iterator<Item = &mut SessionConfigSelectOption> + '_> {
    match &mut select.options {
        SessionConfigSelectOptions::Ungrouped(choices) => Box::new(choices.iter_mut()),
        SessionConfigSelectOptions::Grouped(groups) => {
            Box::new(groups.iter_mut().flat_map(|group| &mut group.options))
        }
        _ => Box::new(std::iter::empty()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uniji_protocol::session_options::marked_default;

    fn level(value: &str) -> SessionConfigSelectOption {
        SessionConfigSelectOption::new(value.to_string(), value.to_string())
    }

    fn thinking(choices: Vec<SessionConfigSelectOption>) -> SessionConfigOption {
        SessionConfigOption::select("thinking", "Thinking", "low", choices)
            .category(SessionConfigOptionCategory::ThoughtLevel)
    }

    fn marked(options: &[SessionConfigOption]) -> Vec<String> {
        options
            .iter()
            .filter_map(|option| match &option.kind {
                SessionConfigKind::Select(select) => Some(select),
                _ => None,
            })
            .flat_map(|select| choices(select).filter(|choice| is_recommended(choice)))
            .map(|choice| choice.value.0.to_string())
            .collect()
    }

    fn levels() -> Vec<SessionConfigSelectOption> {
        ["low", "medium", "high", "xhigh", "max"]
            .into_iter()
            .map(level)
            .collect()
    }

    #[test]
    fn the_table_lists_each_model_with_its_source_and_read_date() {
        for id in [
            "claude-fable-5-2",
            "claude-fable-5-1",
            "claude-opus-5-5",
            "claude-sonnet-5-5",
            "gemini-4-hydrogen",
            "gemini-4-neon",
            "gemini-4-carbon",
            "gemini-4-argon",
            "mistral-large-4-0",
            "mistral-large-4",
            "mistral-medium-3-5",
            "mistral-medium-3-5-26-04",
        ] {
            let entry = recommended_level(id).unwrap_or_else(|| panic!("{id} is not listed"));
            assert!(
                entry.source.starts_with("https://"),
                "{id}: {}",
                entry.source
            );
            let read: jiff::civil::Date = entry.read.parse().expect("a date");
            assert!(read.year() >= 2026, "{id}: {read}");
            assert!(!entry.level.is_empty(), "{id}");
        }
    }

    #[test]
    fn gemini_models_get_their_recommended_levels_by_id_or_label() {
        for (id, expected) in [
            ("gemini-4-hydrogen", "high"),
            ("google/gemini-4-neon", "high"),
            ("gemini-4-carbon", "medium"),
            ("gemini-4-argon", "medium"),
        ] {
            let mut options = vec![thinking(levels())];
            mark_recommended(&mut options, id);
            assert_eq!(marked(&options), [expected], "{id}");
        }
        let choices = [("m-neon", "Gemini 4 Neon"), ("m-carbon", "Gemini 4 Carbon")];
        assert_eq!(
            selected_model(&[model("m-neon", &choices)]).as_deref(),
            Some("gemini-4-neon")
        );
        assert_eq!(
            selected_model(&[model("m-carbon", &choices)]).as_deref(),
            Some("gemini-4-carbon")
        );
    }

    #[test]
    fn a_listed_model_gets_its_level_marked() {
        let mut options = vec![thinking(levels())];
        mark_recommended(&mut options, "claude-fable-5-1");
        assert_eq!(marked(&options), ["high"]);
    }

    #[test]
    fn a_backend_recommendation_wins_over_the_table() {
        let mut choices = levels();
        choices[3] = marked_recommended(choices[3].clone());
        let mut options = vec![thinking(choices)];
        mark_recommended(&mut options, "claude-opus-5-5");
        assert_eq!(marked(&options), ["xhigh"]);
    }

    #[test]
    fn a_model_in_neither_source_gets_no_mark() {
        let mut options = vec![thinking(levels())];
        mark_recommended(&mut options, "gpt-7");
        mark_recommended(&mut options, "opus");
        assert_eq!(marked(&options), Vec::<String>::new());
    }

    #[test]
    fn a_level_the_select_does_not_offer_is_not_marked() {
        let mut options = vec![thinking(vec![level("low"), level("max")])];
        mark_recommended(&mut options, "claude-opus-5-5");
        assert_eq!(marked(&options), Vec::<String>::new());
    }

    #[test]
    fn only_a_thought_level_select_is_marked() {
        let mut options = vec![SessionConfigOption::select(
            "effort",
            "Effort",
            "low",
            levels(),
        )];
        mark_recommended(&mut options, "claude-opus-5-5");
        assert_eq!(marked(&options), Vec::<String>::new());
    }

    #[test]
    fn the_mark_keeps_the_default_mark_beside_it() {
        let mut offered = levels();
        offered[1] = marked_default(offered[1].clone());
        let mut options = vec![thinking(offered)];
        mark_recommended(&mut options, "claude-sonnet-5-5");
        let SessionConfigKind::Select(select) = &options[0].kind else {
            panic!("a select");
        };
        let medium = choices(select).nth(1).expect("medium");
        assert!(uniji_protocol::session_options::is_default(medium) && is_recommended(medium));
    }

    #[test]
    fn a_provider_prefix_and_a_variant_suffix_still_match() {
        for id in [
            "claude-opus-5-5",
            "anthropic/claude-opus-5-5",
            "claude-opus-5-5[1m]",
        ] {
            assert_eq!(
                recommended_level(id).map(|entry| entry.id.as_str()),
                Some("claude-opus-5-5"),
                "{id}"
            );
        }
        assert!(recommended_level("claude-opus-5").is_none());
    }

    fn model(current: &str, choices: &[(&str, &str)]) -> SessionConfigOption {
        let choices: Vec<SessionConfigSelectOption> = choices
            .iter()
            .map(|(value, name)| {
                SessionConfigSelectOption::new((*value).to_string(), (*name).to_string())
            })
            .collect();
        SessionConfigOption::select("model", "Model", current.to_string(), choices)
            .category(SessionConfigOptionCategory::Model)
    }

    #[test]
    fn the_model_is_read_from_the_model_select() {
        let model = model("claude-opus-5-5", &[("claude-opus-5-5", "claude-opus-5-5")]);
        assert_eq!(
            selected_model(&[thinking(levels()), model]).as_deref(),
            Some("claude-opus-5-5")
        );
        assert_eq!(selected_model(&[thinking(levels())]), None);
    }

    #[test]
    fn an_alias_is_the_listed_model_its_label_names() {
        let choices = [("opus", "Opus 5.5"), ("fable", "Fable 5.1")];
        assert_eq!(
            selected_model(&[model("fable", &choices)]).as_deref(),
            Some("claude-fable-5-1")
        );
        assert_eq!(
            selected_model(&[model("opus", &choices)]).as_deref(),
            Some("claude-opus-5-5")
        );
    }

    #[test]
    fn a_moved_model_drops_the_old_models_mark_for_its_own() {
        let choices = [("opus", "Opus 5.5"), ("fable", "Fable 5.1")];
        let mut offered = levels();
        offered[1] = marked_recommended(offered[1].clone());
        let mut options = vec![model("fable", &choices), thinking(offered)];
        remark_recommended(&mut options);
        assert_eq!(marked(&options), ["high"]);
    }

    #[test]
    fn a_dated_mistral_id_named_by_itself_gets_its_level_marked() {
        let dated = "mistral-medium-3-5-26-04";
        let mut options = vec![model(dated, &[(dated, dated)]), thinking(levels())];
        remark_recommended(&mut options);
        assert_eq!(marked(&options), ["high"]);
    }

    #[test]
    fn a_moved_model_the_table_does_not_list_keeps_no_mark() {
        let mut offered = levels();
        offered[1] = marked_recommended(offered[1].clone());
        let mut options = vec![model("gpt-7", &[("gpt-7", "GPT 7")]), thinking(offered)];
        remark_recommended(&mut options);
        assert_eq!(marked(&options), Vec::<String>::new());
    }

    #[test]
    fn an_alias_whose_label_names_no_listed_model_stays_itself() {
        for label in ["Fable 5", "Fable", "Default (recommended)"] {
            assert_eq!(
                selected_model(&[model("fable", &[("fable", label)])]).as_deref(),
                Some("fable"),
                "{label}"
            );
        }
    }
}
