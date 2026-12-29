//! A session's options as a person or an agent names them: a model by its value or its name, any
//! other option by its id, each settled against what the agent offers.

use serde_json::Value;
use uniji_protocol::daemon::OptionChanges;
use uniji_protocol::session_options::{
    InitialSessionConfigOption, SessionConfigId, SessionConfigKind, SessionConfigOption,
    SessionConfigOptionCategory, SessionConfigOptionValue, SessionConfigSelect,
    SessionConfigSelectOption, SessionConfigSelectOptions, is_read_only,
};

#[derive(Debug, Clone, PartialEq, Eq)]
enum Named {
    /// The first option of a category, called by the word a person uses for it.
    Category(SessionConfigOptionCategory, &'static str),
    Id(String),
}

/// One option to change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Change {
    option: Named,
    wanted: Value,
}

/// What was asked for, in the order given: the model, the effort, the mode, then the rest by id.
#[must_use]
pub fn asked(changes: &OptionChanges) -> Vec<Change> {
    use SessionConfigOptionCategory::{Mode, Model, ThoughtLevel};
    [
        (Model, "model", &changes.model),
        (ThoughtLevel, "effort", &changes.effort),
        (Mode, "mode", &changes.mode),
    ]
    .into_iter()
    .filter_map(|(category, name, wanted)| {
        Some(Change {
            option: Named::Category(category, name),
            wanted: Value::from(wanted.clone()?),
        })
    })
    .chain(changes.options.iter().map(|(id, wanted)| Change {
        option: Named::Id(id.clone()),
        wanted: wanted.clone(),
    }))
    .collect()
}

/// Puts a change of model first, since it can change what the others offer, and refuses, before
/// anything is changed, the first change `options` cannot take. After a change of model the others
/// are left to be settled against what that model offers.
///
/// # Errors
///
/// The change's name, and what is offered instead, or that its option is named twice.
pub fn check(changes: &mut [Change], options: &[SessionConfigOption]) -> Result<(), String> {
    changes.sort_by_key(|change| !change.is_model(options));
    for (at, change) in changes.iter().enumerate() {
        let target = change.target(options).map(|option| &option.config_id);
        let named_before =
            |other: &Change| other.target(options).map(|option| &option.config_id) == target;
        if target.is_some() && changes[..at].iter().any(named_before) {
            return Err(format!("{}: the option is named twice", change.name()));
        }
    }
    let known = match changes.first() {
        Some(first) if first.is_model(options) => 1,
        _ => changes.len(),
    };
    changes[..known]
        .iter()
        .try_for_each(|change| change.settle(options).map(drop))
}

impl Change {
    /// What the asker called the option.
    #[must_use]
    pub fn name(&self) -> &str {
        match &self.option {
            Named::Category(_, name) => name,
            Named::Id(id) => id,
        }
    }

    fn is_model(&self, options: &[SessionConfigOption]) -> bool {
        self.target(options)
            .is_some_and(|option| option.category == Some(SessionConfigOptionCategory::Model))
    }

    fn target<'a>(&self, options: &'a [SessionConfigOption]) -> Option<&'a SessionConfigOption> {
        match &self.option {
            Named::Category(category, name) => select_in(options, category, name)
                .ok()
                .map(|(option, _)| option),
            Named::Id(id) => options.iter().find(|option| *option.config_id.0 == **id),
        }
    }

    /// Whether this names the reasoning level, which is never a mode.
    #[must_use]
    pub fn is_effort(&self) -> bool {
        matches!(
            self.option,
            Named::Category(SessionConfigOptionCategory::ThoughtLevel, _)
        )
    }

    /// The change with its value as asked for, for a value `options` do not settle.
    #[must_use]
    pub fn as_asked(&self, options: &[SessionConfigOption]) -> InitialSessionConfigOption {
        let value = match &self.wanted {
            Value::Bool(on) => SessionConfigOptionValue::boolean(*on),
            Value::String(value) => SessionConfigOptionValue::id(value.clone()),
            other => SessionConfigOptionValue::id(other.to_string()),
        };
        let config_id = self.target(options).map_or_else(
            || self.name().to_string().into(),
            |option| option.config_id.clone(),
        );
        InitialSessionConfigOption::new(config_id, value)
    }

    /// The option's id and the value to set it to.
    ///
    /// # Errors
    ///
    /// The change's name, and what is offered instead.
    pub fn settle(
        &self,
        options: &[SessionConfigOption],
    ) -> Result<InitialSessionConfigOption, String> {
        let named = |refusal: String| format!("{}: {refusal}", self.name());
        let option = match &self.option {
            Named::Category(category, name) => {
                select_in(options, category, name).map(|(option, _)| option)
            }
            Named::Id(_) => self.target(options).ok_or_else(|| {
                let ids: Vec<&str> = options.iter().map(|option| &*option.config_id.0).collect();
                format!("the session has no such option, only {}", ids.join(", "))
            }),
        }
        .map_err(named)?;
        if is_read_only(option) {
            return Err(named("this session cannot change it".to_string()));
        }
        value_for(option, &self.wanted)
            .map(|value| InitialSessionConfigOption::new(option.config_id.clone(), value))
            .map_err(named)
    }
}

fn value_for(
    option: &SessionConfigOption,
    wanted: &Value,
) -> Result<SessionConfigOptionValue, String> {
    match &option.kind {
        SessionConfigKind::Select(select) => {
            let wanted = wanted
                .as_str()
                .ok_or_else(|| format!("it is chosen from a list, not {wanted}"))?;
            pick(select, wanted).map(SessionConfigOptionValue::id)
        }
        SessionConfigKind::Boolean(_) => match wanted {
            Value::Bool(on) => Some(*on),
            Value::String(word) => word.parse().ok(),
            _ => None,
        }
        .map(SessionConfigOptionValue::boolean)
        .ok_or_else(|| format!("it is true or false, not {wanted}")),
        _ => Err("it takes neither a choice nor true or false".to_string()),
    }
}

/// The id of the select in `category`, which a person calls `name`, and the value of its choice
/// whose value or name is `wanted`.
///
/// # Errors
///
/// What the agent offers instead.
pub fn choose(
    options: &[SessionConfigOption],
    category: &SessionConfigOptionCategory,
    name: &str,
    wanted: &str,
) -> Result<(SessionConfigId, String), String> {
    let (option, select) = select_in(options, category, name)?;
    Ok((option.config_id.clone(), pick(select, wanted)?))
}

fn select_in<'a>(
    options: &'a [SessionConfigOption],
    category: &SessionConfigOptionCategory,
    name: &str,
) -> Result<(&'a SessionConfigOption, &'a SessionConfigSelect), String> {
    options
        .iter()
        .find_map(|option| match &option.kind {
            SessionConfigKind::Select(select) if option.category.as_ref() == Some(category) => {
                Some((option, select))
            }
            _ => None,
        })
        .ok_or_else(|| format!("the agent offers no {name} option"))
}

/// A value wins over an earlier choice carrying it as a name.
fn pick(select: &SessionConfigSelect, wanted: &str) -> Result<String, String> {
    let groups = groups_of(&select.options);
    let all = || groups.iter().flat_map(|(_, choices)| choices.iter());
    all()
        .find(|choice| *choice.value.0 == *wanted)
        .or_else(|| all().find(|choice| choice.name.eq_ignore_ascii_case(wanted)))
        .map(|choice| choice.value.0.to_string())
        .ok_or_else(|| format!("the agent offers no {wanted}, only {}", offered(&groups)))
}

/// The choices under a group's name; `None` for an ungrouped list.
type Group<'a> = (Option<&'a str>, &'a [SessionConfigSelectOption]);

fn groups_of(options: &SessionConfigSelectOptions) -> Vec<Group<'_>> {
    match options {
        SessionConfigSelectOptions::Ungrouped(choices) => vec![(None, choices)],
        SessionConfigSelectOptions::Grouped(groups) => groups
            .iter()
            .map(|group| (Some(group.name.as_str()), group.options.as_slice()))
            .collect(),
        _ => Vec::new(),
    }
}

fn offered(groups: &[Group<'_>]) -> String {
    groups
        .iter()
        .filter(|(_, choices)| !choices.is_empty())
        .map(|(group, choices)| {
            let choices: Vec<String> = choices
                .iter()
                .map(|choice| {
                    if choice.name.eq_ignore_ascii_case(&choice.value.0) {
                        choice.value.0.to_string()
                    } else {
                        format!("{} ({})", choice.value.0, choice.name)
                    }
                })
                .collect();
            match group {
                Some(name) => format!("{name}: {}", choices.join(", ")),
                None => choices.join(", "),
            }
        })
        .collect::<Vec<_>>()
        .join("; ")
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used)]

    use serde_json::json;
    use uniji_protocol::session_options::{SessionConfigSelectGroup, marked_read_only};

    use super::*;

    fn choices(list: &[(&str, &str)]) -> Vec<SessionConfigSelectOption> {
        list.iter()
            .map(|(value, name)| SessionConfigSelectOption::new(*value, *name))
            .collect()
    }

    fn select(
        id: &str,
        current: &str,
        options: impl Into<SessionConfigSelectOptions>,
    ) -> SessionConfigOption {
        SessionConfigOption::select(id.to_string(), id, current.to_string(), options)
    }

    fn declared() -> Vec<SessionConfigOption> {
        let models = SessionConfigSelectOptions::Grouped(vec![
            SessionConfigSelectGroup::new(
                "current",
                "Current",
                choices(&[("fable", "Fable 5.2"), ("opus", "Opus 5.5")]),
            ),
            SessionConfigSelectGroup::new(
                "older",
                "Older",
                choices(&[("claude-fable-5-1", "Fable 5.1")]),
            ),
        ]);
        let efforts = choices(&[("high", "High"), ("xhigh", "Extra high")]);
        let approvals = choices(&[("fast", "Balanced"), ("balanced", "Careful")]);
        vec![
            select("model", "opus", models).category(SessionConfigOptionCategory::Model),
            select("reasoning", "high", efforts)
                .category(SessionConfigOptionCategory::ThoughtLevel),
            select("mode", "fast", approvals).category(SessionConfigOptionCategory::Mode),
            SessionConfigOption::boolean("ultracode", "Ultracode", false),
            marked_read_only(select("branch", "main", choices(&[("main", "main")]))),
        ]
    }

    fn settled(changes: serde_json::Value) -> Result<serde_json::Value, String> {
        let changes: OptionChanges = serde_json::from_value(changes).expect("decodes");
        let options = declared();
        asked(&changes)
            .iter()
            .map(|change| change.settle(&options))
            .collect::<Result<Vec<_>, _>>()
            .map(|set| serde_json::to_value(set).expect("encodes"))
    }

    fn refused(changes: serde_json::Value) -> String {
        settled(changes).expect_err("refused")
    }

    #[test]
    fn a_choice_is_taken_by_its_value_or_by_the_name_a_person_reads() {
        for wanted in ["fable", "Fable 5.2"] {
            assert_eq!(
                settled(json!({"model": wanted})).expect("offered"),
                json!([{"configId": "model", "type": "id", "value": "fable"}])
            );
        }
    }

    #[test]
    fn a_value_wins_over_an_earlier_choice_carrying_it_as_a_name() {
        let set = settled(json!({"mode": "balanced"})).expect("offered");
        assert_eq!(set[0]["value"], "balanced");
    }

    #[test]
    fn a_refusal_names_each_choice_under_its_group() {
        assert_eq!(
            refused(json!({"model": "claude-fable-5-2"})),
            "model: the agent offers no claude-fable-5-2, only Current: fable (Fable 5.2), \
             opus (Opus 5.5); Older: claude-fable-5-1 (Fable 5.1)"
        );
    }

    #[test]
    fn an_ungrouped_refusal_drops_a_name_that_only_repeats_the_value() {
        assert_eq!(
            refused(json!({"effort": "max"})),
            "effort: the agent offers no max, only high, xhigh (Extra high)"
        );
    }

    #[test]
    fn an_option_is_set_by_its_id_whatever_its_kind() {
        for on in [json!(true), json!("true")] {
            assert_eq!(
                settled(json!({"options": {"ultracode": on, "reasoning": "Extra high"}}))
                    .expect("taken"),
                json!([
                    {"configId": "reasoning", "type": "id", "value": "xhigh"},
                    {"configId": "ultracode", "type": "boolean", "value": true},
                ])
            );
        }
        assert_eq!(
            refused(json!({"options": {"ultracode": "on"}})),
            "ultracode: it is true or false, not \"on\""
        );
        assert_eq!(
            refused(json!({"options": {"reasoning": true}})),
            "reasoning: it is chosen from a list, not true"
        );
        assert_eq!(
            refused(json!({"options": {"ultra": true}})),
            "ultra: the session has no such option, only model, reasoning, mode, ultracode, branch"
        );
        assert_eq!(
            refused(json!({"options": {"branch": "main"}})),
            "branch: this session cannot change it"
        );
    }

    fn checked(changes: serde_json::Value) -> Result<Vec<String>, String> {
        let changes: OptionChanges = serde_json::from_value(changes).expect("decodes");
        let mut changes = asked(&changes);
        check(&mut changes, &declared())?;
        Ok(changes
            .iter()
            .map(|change| change.name().to_string())
            .collect())
    }

    #[test]
    fn the_model_goes_first_and_leaves_the_others_to_what_it_offers() {
        for model in [
            json!({"effort": "max", "model": "fable"}),
            json!({"effort": "max", "options": {"model": "fable"}}),
        ] {
            assert_eq!(checked(model).expect("taken"), ["model", "effort"]);
        }

        assert!(checked(json!({"effort": "max"})).is_err());
        assert!(checked(json!({"effort": "high", "model": "enormous"})).is_err());
    }

    #[test]
    fn an_option_named_twice_is_refused() {
        assert_eq!(
            checked(json!({"mode": "fast", "options": {"mode": "balanced"}})),
            Err("mode: the option is named twice".to_string())
        );
        assert_eq!(
            checked(json!({"model": "fable", "effort": "max", "options": {"reasoning": "high"}})),
            Err("reasoning: the option is named twice".to_string())
        );
    }
}
