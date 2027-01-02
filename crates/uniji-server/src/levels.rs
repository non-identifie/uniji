//! How a thinking level is named, whichever backend declares it.

use crate::model_name::capitalised;
use uniji_protocol::session_options::{
    SessionConfigKind, SessionConfigOption, SessionConfigOptionCategory, SessionConfigSelectOption,
    choices_mut,
};

const NAMES: &[(&str, &str)] = &[
    ("minimal", "Minimal"),
    ("low", "Low"),
    ("medium", "Medium"),
    ("high", "High"),
    ("xhigh", "Extra high"),
    ("max", "Max"),
    ("ultra", "Ultra"),
];

/// The word Uniji shows for a level it knows.
#[must_use]
pub fn level_name(id: &str) -> Option<&'static str> {
    NAMES
        .iter()
        .find_map(|(known, name)| (*known == id).then_some(*name))
}

fn name_choice(choice: &mut SessionConfigSelectOption) {
    if choice.name == capitalised(&choice.value.0)
        && let Some(name) = level_name(&choice.value.0)
    {
        choice.name = name.to_string();
    }
}

/// Renames each `thought_level` choice whose name is only its id capitalised
/// and that [`level_name`] has a word for; a name the agent wrote is kept.
pub fn name_levels(options: &mut [SessionConfigOption]) {
    for option in options {
        if option.category != Some(SessionConfigOptionCategory::ThoughtLevel) {
            continue;
        }
        let SessionConfigKind::Select(select) = &mut option.kind else {
            continue;
        };
        choices_mut(&mut select.options)
            .into_iter()
            .for_each(name_choice);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uniji_protocol::session_options::{
        SessionConfigSelectGroup, SessionConfigSelectOptions, choices,
    };

    fn level(id: &str, name: &str) -> SessionConfigSelectOption {
        SessionConfigSelectOption::new(id, name)
    }

    fn named(
        choices: Vec<SessionConfigSelectOption>,
        category: SessionConfigOptionCategory,
    ) -> Vec<String> {
        let mut options = vec![
            SessionConfigOption::select(
                "effort",
                "Effort",
                "low",
                SessionConfigSelectOptions::Ungrouped(choices),
            )
            .category(category),
        ];
        name_levels(&mut options);
        let SessionConfigKind::Select(select) = &options[0].kind else {
            panic!("a select")
        };
        let SessionConfigSelectOptions::Ungrouped(choices) = &select.options else {
            panic!("ungrouped")
        };
        choices.iter().map(|choice| choice.name.clone()).collect()
    }

    #[test]
    fn a_bare_capitalised_id_takes_unijis_word() {
        let choices = vec![
            level("low", "Low"),
            level("xhigh", "Xhigh"),
            level("max", "Max"),
            level("ultra", "Ultra"),
        ];
        assert_eq!(
            named(choices, SessionConfigOptionCategory::ThoughtLevel),
            ["Low", "Extra high", "Max", "Ultra"]
        );
    }

    #[test]
    fn a_name_the_agent_wrote_is_kept() {
        let choices = vec![
            level("xhigh", "Deepest"),
            level("ultra", "Ultracode"),
            level("turbo", "Turbo"),
            level("high", "high"),
        ];
        assert_eq!(
            named(choices, SessionConfigOptionCategory::ThoughtLevel),
            ["Deepest", "Ultracode", "Turbo", "high"]
        );
    }

    #[test]
    fn a_grouped_level_is_named_too() {
        let groups = vec![SessionConfigSelectGroup::new(
            "older",
            "Older",
            vec![level("xhigh", "Xhigh")],
        )];
        let mut options = vec![
            SessionConfigOption::select("effort", "Effort", "xhigh", groups)
                .category(SessionConfigOptionCategory::ThoughtLevel),
        ];
        name_levels(&mut options);
        let SessionConfigKind::Select(select) = &options[0].kind else {
            panic!("a select")
        };
        assert_eq!(choices(&select.options)[0].name, "Extra high");
    }

    #[test]
    fn only_a_thought_level_select_is_renamed() {
        assert_eq!(
            named(
                vec![level("xhigh", "Xhigh")],
                SessionConfigOptionCategory::Model
            ),
            ["Xhigh"]
        );
    }
}
