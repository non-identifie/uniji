//! What `session/options` answers from: the set each new session declared.
//!
//! The record is kept in memory, seeded at start from the sessions a restart restores.

use std::collections::HashMap;
use std::path::Path;

use uniji_protocol::session_options::{
    InitialSessionConfigOption, SessionConfigOption, SessionConfigOptionValue,
};
use uniji_protocol::session_options::{SessionConfigKind, choices};
use uniji_server::recommended::{remark_recommended, selected_model};

/// Which record a session fills and a preview reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PreviewKey {
    exact: String,
    any_cwd: String,
    adapter: String,
    config: Vec<InitialSessionConfigOption>,
}

impl PreviewKey {
    /// The adapter as the caller named it, so an absent one and the default
    /// named explicitly are two records.
    #[must_use]
    pub(crate) fn new(
        adapter: Option<&str>,
        cwd: Option<&Path>,
        config: &[InitialSessionConfigOption],
    ) -> Self {
        Self {
            exact: serde_json::json!([adapter, cwd, config]).to_string(),
            any_cwd: serde_json::json!([adapter, config]).to_string(),
            adapter: serde_json::json!([adapter]).to_string(),
            config: config.to_vec(),
        }
    }
}

/// The configuration options each new session declared, by working directory and by
/// adapter.
#[derive(Debug, Default)]
pub struct ConfigPreviews {
    by_cwd: HashMap<String, Vec<SessionConfigOption>>,
    latest_any_cwd: HashMap<String, Vec<SessionConfigOption>>,
    latest_for_adapter: HashMap<String, Vec<SessionConfigOption>>,
}

impl ConfigPreviews {
    /// Each adapter's restored declaration, under the adapter alone, which any
    /// session after the restart replaces.
    #[must_use]
    pub(crate) fn seeded<'a>(
        declared: impl IntoIterator<Item = (&'a str, Vec<SessionConfigOption>)>,
    ) -> Self {
        let mut previews = Self::default();
        for (adapter, options) in declared {
            if !options.is_empty() {
                let key = PreviewKey::new(Some(adapter), None, &[]);
                previews.latest_for_adapter.insert(key.adapter, options);
            }
        }
        previews
    }

    pub(crate) fn record(&mut self, key: PreviewKey, options: Vec<SessionConfigOption>) {
        self.latest_for_adapter.insert(key.adapter, options.clone());
        self.latest_any_cwd.insert(key.any_cwd, options.clone());
        self.by_cwd.insert(key.exact, options);
    }

    /// The record for the `cwd`, else the same adapter and starting values'
    /// most recent one in any other, else the adapter's most recent one with
    /// the starting values applied where it lists them: model and effort
    /// declarations do not depend on the directory, and an empty answer
    /// leaves a client on a stale cache.
    #[must_use]
    pub(crate) fn answer(&self, key: &PreviewKey) -> Vec<SessionConfigOption> {
        if let Some(matched) = self
            .by_cwd
            .get(&key.exact)
            .or_else(|| self.latest_any_cwd.get(&key.any_cwd))
        {
            return matched.clone();
        }
        let mut latest = self
            .latest_for_adapter
            .get(&key.adapter)
            .cloned()
            .unwrap_or_default();
        start_at_each(&mut latest, &key.config);
        latest
    }
}

/// Each starting value applied where `options` lists it.
pub(crate) fn start_at_each(
    options: &mut [SessionConfigOption],
    config: &[InitialSessionConfigOption],
) {
    let model_before = selected_model(options);
    for starting in config {
        if let Some(option) = options
            .iter_mut()
            .find(|option| option.config_id == starting.config_id)
        {
            start_at(option, &starting.value);
        }
    }
    if selected_model(options) != model_before {
        remark_recommended(options);
    }
}

/// Sets `option` to `value` when it lists it, and leaves it at the agent's choice otherwise.
pub(crate) fn start_at(option: &mut SessionConfigOption, value: &SessionConfigOptionValue) {
    match (&mut option.kind, value) {
        (SessionConfigKind::Select(select), SessionConfigOptionValue::Id { value }) => {
            let listed = choices(&select.options)
                .iter()
                .any(|choice| choice.value == *value);
            if listed {
                select.current_value = value.clone();
            }
        }
        (SessionConfigKind::Boolean(boolean), SessionConfigOptionValue::Boolean { value }) => {
            boolean.current_value = *value;
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn options(name: &str) -> Vec<SessionConfigOption> {
        vec![SessionConfigOption::boolean("fast", name, false)]
    }

    fn key(adapter: &str, cwd: &str) -> PreviewKey {
        PreviewKey::new(Some(adapter), Some(Path::new(cwd)), &[])
    }

    #[test]
    fn another_directory_answers_the_most_recent_record_elsewhere() {
        let mut previews = ConfigPreviews::default();
        previews.record(key("claude", "/a"), options("first"));
        previews.record(key("claude", "/b"), options("second"));

        assert_eq!(previews.answer(&key("claude", "/c")), options("second"));
        assert_eq!(previews.answer(&key("claude", "/a")), options("first"));
    }

    #[test]
    fn other_starting_values_answer_the_adapters_latest_record_started_at_them() {
        let mut previews = ConfigPreviews::default();
        previews.record(key("codex", "/a"), options("first"));
        let chosen = [
            InitialSessionConfigOption::new(
                "fast",
                SessionConfigOptionValue::Boolean { value: true },
            ),
            InitialSessionConfigOption::new("model", SessionConfigOptionValue::id("gpt-6-luna")),
        ];
        let asked = PreviewKey::new(Some("codex"), Some(Path::new("/b")), &chosen);

        let answered = previews.answer(&asked);
        assert_eq!(answered[0].config_id, options("first")[0].config_id);
        let SessionConfigKind::Boolean(fast) = &answered[0].kind else {
            panic!("a switch")
        };
        assert!(fast.current_value, "the starting value is applied");
    }

    #[test]
    fn a_chosen_model_moves_the_recommended_level_to_its_own() {
        use uniji_protocol::session_options::{
            SessionConfigOptionCategory, SessionConfigSelectOption, SessionConfigSelectOptions,
            is_recommended, marked_recommended,
        };
        let models = vec![
            SessionConfigSelectOption::new("opus", "Opus 5.5"),
            SessionConfigSelectOption::new("fable", "Fable 5.1"),
        ];
        let levels = ["low", "medium", "high"]
            .map(|level| {
                let choice = SessionConfigSelectOption::new(level, level);
                if level == "medium" {
                    marked_recommended(choice)
                } else {
                    choice
                }
            })
            .to_vec();
        let mut previews = ConfigPreviews::default();
        previews.record(
            key("claude", "/a"),
            vec![
                SessionConfigOption::select("model", "Model", "opus", models)
                    .category(SessionConfigOptionCategory::Model),
                SessionConfigOption::select("effort", "Effort", "medium", levels)
                    .category(SessionConfigOptionCategory::ThoughtLevel),
            ],
        );
        let chosen = [InitialSessionConfigOption::new(
            "model",
            SessionConfigOptionValue::id("fable"),
        )];

        let answered = previews.answer(&PreviewKey::new(
            Some("claude"),
            Some(Path::new("/a")),
            &chosen,
        ));
        let SessionConfigKind::Select(effort) = &answered[1].kind else {
            panic!("a select")
        };
        let SessionConfigSelectOptions::Ungrouped(levels) = &effort.options else {
            panic!("ungrouped")
        };
        let marked: Vec<_> = levels
            .iter()
            .filter(|choice| is_recommended(choice))
            .map(|choice| &*choice.value.0)
            .collect();
        assert_eq!(marked, ["high"]);
    }

    #[test]
    fn a_restored_declaration_answers_until_a_session_records_one() {
        let mut previews = ConfigPreviews::seeded([("codex", options("restored"))]);
        assert_eq!(previews.answer(&key("codex", "/a")), options("restored"));

        previews.record(key("codex", "/b"), options("new"));
        assert_eq!(previews.answer(&key("codex", "/a")), options("new"));
    }

    #[test]
    fn a_starting_value_listed_in_a_group_is_taken() {
        use uniji_protocol::session_options::{
            SessionConfigSelectGroup, SessionConfigSelectOption,
        };
        let groups = vec![SessionConfigSelectGroup::new(
            "older",
            "Older",
            vec![SessionConfigSelectOption::new("fable", "Fable 5.1")],
        )];
        let mut option = SessionConfigOption::select("model", "Model", "opus", groups);

        start_at(&mut option, &SessionConfigOptionValue::id("fable"));

        let SessionConfigKind::Select(select) = &option.kind else {
            panic!("a select")
        };
        assert_eq!(&*select.current_value.0, "fable");
    }

    #[test]
    fn an_adapter_with_no_record_anywhere_answers_empty() {
        let mut previews = ConfigPreviews::default();
        previews.record(key("claude", "/a"), options("first"));

        assert_eq!(previews.answer(&key("codex", "/a")), []);
    }
}
