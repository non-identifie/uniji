//! What a Hermes session runs on, as Uniji's session config: the model, the
//! reasoning effort, fast mode and the approval mode, read from `SessionLiveInfo`
//! and set with `config.set`.

use serde_json::{Value, json};
use uniji_protocol::envelope::RpcError;
use uniji_protocol::session_options::{
    SessionConfigOption, SessionConfigOptionCategory, SessionConfigOptionValue,
    SessionConfigSelectGroup, SessionConfigSelectOption, SessionConfigSelectOptions,
    marked_default, marked_read_only,
};
use uniji_server::levels::level_name;
use uniji_server::model_name::model_name;
use uniji_server::provider_name::provider_name;
use uniji_server::recommended::mark_recommended;

pub(crate) const MODEL: &str = "model";
pub(crate) const EFFORT: &str = "reasoning_effort";
pub(crate) const FAST: &str = "fast";
pub(crate) const MODE: &str = "mode";
const ASK: &str = "ask";
const YOLO: &str = "yolo";
/// The profile's `approvals.mode` that approves every command, whatever a session says.
const APPROVALS_OFF: &str = "off";
/// The effort a session runs at when none was picked: `SessionLiveInfo` reads it `""`.
const DEFAULT_EFFORT: &str = "default";
const OFF: &str = "none";
const EFFORTS: &[&str] = &["minimal", "low", "medium", "high", "xhigh", "max", "ultra"];

/// A session's settings, beside the catalogue `model.options` answered for it.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Settings {
    pub model: String,
    pub provider: String,
    /// Unknown until Hermes builds the session's agent: a lazy `info` names no effort.
    pub effort: Option<String>,
    pub fast: bool,
    /// `SessionLiveInfo.yolo`, unknown on a lazy `info`.
    pub yolo: Option<bool>,
    /// The profile's `approvals.mode`, not the session's.
    pub approval_mode: String,
    /// `model.options`' `providers`.
    pub catalogue: Vec<Value>,
}

/// What `config.set` is sent for a choice: its `key` and `value`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Set {
    pub key: &'static str,
    pub value: String,
}

/// The `session.mutate` `model` payload a model choice is on the gateway's socket, which refuses
/// it as a `config.set`.
pub(crate) fn model_mutation(config_id: &str, value: &SessionConfigOptionValue) -> Option<Value> {
    let (MODEL, SessionConfigOptionValue::Id { value }) = (config_id, value) else {
        return None;
    };
    Some(match value.0.split_once(':') {
        Some((provider, model)) => json!({"model": model, "provider": provider}),
        None => json!({"model": &*value.0}),
    })
}

/// The model a session stays on, from the `session.updated` of a pick Hermes deferred past a turn
/// and then did not apply.
pub(crate) fn kept_model(updated: &Value) -> Option<Value> {
    if updated["operation"] != "model" {
        return None;
    }
    match updated["status"].as_str()? {
        "refused" => Some(json!({"model": updated["model"], "provider": updated["provider"]})),
        "confirmation_required" => Some(json!({
            "model": updated["committed_model"], "provider": updated["committed_provider"],
        })),
        _ => None,
    }
}

impl Settings {
    /// `info` as `session.create`, `session.resume` or `session.info` carry it, over the
    /// model and provider `catalogue` names when a lazy `info` leaves them out.
    #[must_use]
    pub(crate) fn read(info: &Value, catalogue: &Value) -> Self {
        let mut settings = Self {
            model: word(&catalogue["model"]),
            provider: word(&catalogue["provider"]),
            catalogue: catalogue["providers"]
                .as_array()
                .cloned()
                .unwrap_or_default(),
            ..Self::default()
        };
        settings.update(info);
        settings
    }

    /// Takes what `info` names, keeping what it leaves out.
    pub(crate) fn update(&mut self, info: &Value) {
        for (field, key) in [(&mut self.model, "model"), (&mut self.provider, "provider")] {
            if let Some(value) = info[key].as_str().filter(|value| !value.is_empty()) {
                *field = value.to_string();
            }
        }
        if let Some(effort) = info["reasoning_effort"].as_str() {
            self.effort = Some(effort.to_string());
        }
        if let Some(fast) = info["fast"].as_bool() {
            self.fast = fast;
        }
        if let Some(yolo) = info["yolo"].as_bool() {
            self.yolo = Some(yolo);
        }
        if let Some(mode) = info["approval_mode"].as_str() {
            self.approval_mode = mode.to_string();
        }
    }

    /// Takes a newer `model.options` answer's providers; one naming none keeps the last.
    pub(crate) fn recatalogue(&mut self, catalogue: &Value) {
        if let Some(providers) = catalogue["providers"].as_array() {
            self.catalogue.clone_from(providers);
        }
    }

    /// What a session created now would start on, by `model.options` alone: no effort pin,
    /// at the normal tier.
    #[must_use]
    pub(crate) fn preview(catalogue: &Value) -> Self {
        Self {
            effort: Some(String::new()),
            ..Self::read(&Value::Null, catalogue)
        }
    }

    #[must_use]
    pub(crate) fn options(&self) -> Vec<SessionConfigOption> {
        let mut options = vec![self.model_option()];
        let capability = self.capability();
        if let Some(effort) = &self.effort
            && capability["reasoning"].as_bool() != Some(false)
        {
            options.push(effort_option(
                effort,
                capability["can_disable_reasoning"].as_bool() == Some(true),
            ));
        }
        if self.fast || capability["fast"].as_bool() == Some(true) {
            options.push(
                SessionConfigOption::boolean(FAST, "Fast mode", self.fast)
                    .category(SessionConfigOptionCategory::ModelConfig)
                    .description("Hermes' priority service tier".to_string()),
            );
        }
        if let Some(yolo) = self.yolo {
            options.push(self.mode_option(yolo));
        }
        mark_recommended(&mut options, &self.model);
        options
    }

    fn mode_option(&self, yolo: bool) -> SessionConfigOption {
        let auto_approve = SessionConfigSelectOption::new(YOLO, "Bypass").description(
            "Hermes' yolo flag for this session: commands run without asking".to_string(),
        );
        let choices = if self.approval_mode == APPROVALS_OFF {
            vec![auto_approve]
        } else {
            vec![SessionConfigSelectOption::new(ASK, "Ask"), auto_approve]
        };
        let fixed = choices.len() == 1;
        let mode = SessionConfigOption::select(
            MODE,
            "Mode",
            if yolo || fixed { YOLO } else { ASK },
            SessionConfigSelectOptions::Ungrouped(choices),
        )
        .category(SessionConfigOptionCategory::Mode);
        if fixed { marked_read_only(mode) } else { mode }
    }

    /// The `config.set` a choice is, or `None` when it is what the session already runs on.
    ///
    /// # Errors
    ///
    /// `invalid_params` for an option Hermes has no setter for, or a value it does not take.
    pub(crate) fn set(
        &self,
        config_id: &str,
        value: &SessionConfigOptionValue,
    ) -> Result<Option<Set>, RpcError> {
        let set = match (config_id, value) {
            (MODEL, SessionConfigOptionValue::Id { value }) => {
                let target = match value.0.split_once(':') {
                    Some((provider, model)) => format!("{model} --provider {provider}"),
                    None => value.0.to_string(),
                };
                // The scope a pick lands in
                Set {
                    key: "model",
                    value: format!("{target} --session"),
                }
            }
            (EFFORT, SessionConfigOptionValue::Id { value }) if &*value.0 == DEFAULT_EFFORT => {
                if self.effort.as_deref().is_none_or(str::is_empty) {
                    return Ok(None);
                }
                return Err(RpcError::option_refused(
                    "Hermes cannot return a session to its default effort once one is picked",
                    None,
                ));
            }
            (EFFORT, SessionConfigOptionValue::Id { value })
                if &*value.0 == OFF || EFFORTS.contains(&&*value.0) =>
            {
                Set {
                    key: "reasoning",
                    value: value.0.to_string(),
                }
            }
            (FAST, SessionConfigOptionValue::Boolean { value }) => Set {
                key: "fast",
                value: if *value { "fast" } else { "normal" }.into(),
            },
            (MODE, SessionConfigOptionValue::Id { value })
                if &*value.0 == ASK && self.approval_mode == APPROVALS_OFF =>
            {
                return Err(RpcError::option_refused(
                    "Hermes' approvals.mode is off for the whole profile, so it approves every command whatever this session says",
                    None,
                ));
            }
            (MODE, SessionConfigOptionValue::Id { value }) if [ASK, YOLO].contains(&&*value.0) => {
                Set {
                    key: "yolo",
                    value: if &*value.0 == YOLO { "on" } else { "off" }.into(),
                }
            }
            _ => {
                return Err(RpcError::option_refused(
                    format!("Hermes has no setting {config_id} taking that value"),
                    None,
                ));
            }
        };
        Ok(Some(set))
    }

    /// Records a choice `config.set` accepted: a model switch sends no `session.info`.
    pub(crate) fn chose(&mut self, config_id: &str, value: &SessionConfigOptionValue) {
        match (config_id, value) {
            (MODEL, SessionConfigOptionValue::Id { value }) => match value.0.split_once(':') {
                Some((provider, model)) => {
                    self.provider = provider.to_string();
                    self.model = model.to_string();
                }
                None => self.model = value.0.to_string(),
            },
            (EFFORT, SessionConfigOptionValue::Id { value }) => {
                self.effort = Some(value.0.to_string());
            }
            (FAST, SessionConfigOptionValue::Boolean { value }) => self.fast = *value,
            (MODE, SessionConfigOptionValue::Id { value }) => {
                self.yolo = Some(&*value.0 == YOLO);
            }
            _ => {}
        }
    }

    fn current_model(&self) -> String {
        if self.provider.is_empty() {
            self.model.clone()
        } else {
            format!("{}:{}", self.provider, self.model)
        }
    }

    /// What the catalogue says the current model can do: `fast`, `reasoning`,
    /// `can_disable_reasoning`.
    fn capability(&self) -> &Value {
        self.catalogue
            .iter()
            .find(|row| row["slug"] == self.provider.as_str())
            .map_or(&Value::Null, |row| &row["capabilities"][&self.model])
    }

    fn model_option(&self) -> SessionConfigOption {
        let current = self.current_model();
        let mut groups: Vec<SessionConfigSelectGroup> = self
            .catalogue
            .iter()
            .filter_map(|row| {
                let slug = row["slug"].as_str()?;
                let name = row["name"]
                    .as_str()
                    .map_or_else(|| provider_name(slug), str::to_string);
                let choices = row["models"]
                    .as_array()?
                    .iter()
                    .filter_map(Value::as_str)
                    .map(|model| {
                        SessionConfigSelectOption::new(format!("{slug}:{model}"), model_name(model))
                    })
                    .collect::<Vec<_>>();
                (!choices.is_empty()).then(|| SessionConfigSelectGroup::new(slug, name, choices))
            })
            .collect();
        let listed = groups
            .iter()
            .flat_map(|group| &group.options)
            .any(|choice| *choice.value.0 == *current);
        if !listed {
            let choice = SessionConfigSelectOption::new(current.clone(), model_name(&self.model));
            match groups
                .iter_mut()
                .find(|group| *group.group_id.0 == *self.provider)
            {
                Some(group) => group.options.insert(0, choice),
                None => groups.insert(
                    0,
                    SessionConfigSelectGroup::new(
                        self.provider.clone(),
                        provider_name(&self.provider),
                        vec![choice],
                    ),
                ),
            }
        }
        SessionConfigOption::select(
            MODEL,
            "Model",
            current,
            SessionConfigSelectOptions::Grouped(groups),
        )
        .category(SessionConfigOptionCategory::Model)
    }
}

fn effort_option(current: &str, can_disable: bool) -> SessionConfigOption {
    let mut choices = Vec::new();
    if current.is_empty() {
        let unset = SessionConfigSelectOption::new(DEFAULT_EFFORT, "Default");
        choices.push(marked_default(unset));
    }
    if can_disable || current == OFF {
        choices.push(SessionConfigSelectOption::new(OFF, "Off"));
    }
    choices.extend(
        EFFORTS
            .iter()
            .map(|id| SessionConfigSelectOption::new(*id, level_name(id).unwrap_or(id))),
    );
    if !current.is_empty() && !choices.iter().any(|choice| *choice.value.0 == *current) {
        choices.push(SessionConfigSelectOption::new(current, current));
    }
    let current = if current.is_empty() {
        DEFAULT_EFFORT
    } else {
        current
    };
    SessionConfigOption::select(
        EFFORT,
        "Reasoning effort",
        current,
        SessionConfigSelectOptions::Ungrouped(choices),
    )
    .category(SessionConfigOptionCategory::ThoughtLevel)
}

fn word(value: &Value) -> String {
    value.as_str().unwrap_or_default().to_string()
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use uniji_protocol::session_options::{SessionConfigKind, SessionConfigSelect};

    use super::*;

    fn catalogue() -> Value {
        json!({"model": "claude-opus-5-5", "provider": "anthropic", "providers": [
            {"slug": "anthropic", "name": "Anthropic",
             "models": ["claude-opus-5-5", "claude-sonnet-5"],
             "capabilities": {
                "claude-opus-5-5": {"fast": true, "reasoning": true},
                "claude-sonnet-5": {"fast": false, "reasoning": true}}},
            {"slug": "nous", "name": "Nous Portal", "models": ["anthropic/claude-opus-5.5"],
             "capabilities": {"anthropic/claude-opus-5.5":
                {"fast": false, "reasoning": true, "can_disable_reasoning": true}}}
        ]})
    }

    fn info() -> Value {
        json!({"model": "claude-opus-5-5", "provider": "anthropic",
               "reasoning_effort": "medium", "fast": false,
               "yolo": false, "approval_mode": "smart"})
    }

    fn select<'a>(options: &'a [SessionConfigOption], id: &str) -> &'a SessionConfigSelect {
        let option = options
            .iter()
            .find(|option| &*option.config_id.0 == id)
            .expect("the option");
        let SessionConfigKind::Select(select) = &option.kind else {
            panic!("a select")
        };
        select
    }

    fn id(value: &str) -> SessionConfigOptionValue {
        SessionConfigOptionValue::Id {
            value: value.into(),
        }
    }

    #[test]
    fn a_built_session_offers_its_model_effort_and_fast_mode() {
        let options = Settings::read(&info(), &catalogue()).options();
        let ids: Vec<_> = options.iter().map(|option| &*option.config_id.0).collect();
        assert_eq!(ids, [MODEL, EFFORT, FAST, MODE]);
        assert_eq!(
            options[2].category,
            Some(SessionConfigOptionCategory::ModelConfig)
        );
        assert_eq!(
            &*select(&options, MODEL).current_value.0,
            "anthropic:claude-opus-5-5"
        );
        assert_eq!(&*select(&options, EFFORT).current_value.0, "medium");
        let shown = uniji_server::model_config::present(&options);
        let SessionConfigSelectOptions::Grouped(groups) = &select(&shown, MODEL).options else {
            panic!("grouped by provider")
        };
        let opus = groups[0]
            .options
            .iter()
            .find(|choice| &*choice.value.0 == "anthropic:claude-opus-5-5")
            .expect("listed");
        assert_eq!(opus.name, "Opus 5.5");
        assert_eq!(groups[1].options[0].name, "Opus 5.5", "Nous' own spelling");
    }

    fn recommended(options: &[SessionConfigOption]) -> Vec<&str> {
        let SessionConfigSelectOptions::Ungrouped(choices) = &select(options, EFFORT).options
        else {
            panic!("ungrouped")
        };
        choices
            .iter()
            .filter(|choice| uniji_protocol::session_options::is_recommended(choice))
            .map(|choice| &*choice.value.0)
            .collect()
    }

    #[test]
    fn a_listed_model_gets_the_recommended_mark_hermes_does_not_send() {
        let options = Settings::read(&info(), &catalogue()).options();
        assert_eq!(recommended(&options), ["medium"]);
    }

    #[test]
    fn a_dotted_model_id_reads_as_the_listed_one() {
        let mut settings = Settings::read(&info(), &catalogue());
        settings.chose(MODEL, &id("nous:anthropic/claude-opus-5.5"));
        assert_eq!(recommended(&settings.options()), ["medium"]);
    }

    #[test]
    fn a_model_the_table_does_not_list_gets_no_recommended_mark() {
        let mut settings = Settings::read(&info(), &catalogue());
        settings.chose(MODEL, &id("anthropic:claude-sonnet-5"));
        assert_eq!(recommended(&settings.options()), Vec::<&str>::new());
    }

    /// A synthetic `model.options` in the shape Hermes 0.23.0 serves.
    fn captured_catalogue() -> Value {
        serde_json::from_str(include_str!("../tests/fixtures/model-options.json")).expect("capture")
    }

    fn ladder(group: &SessionConfigSelectGroup) -> Vec<(&str, &str, &str)> {
        group
            .options
            .iter()
            .filter_map(|choice| {
                Some((
                    &*choice.value.0,
                    choice.name.as_str(),
                    uniji_protocol::session_options::ladder_stop(choice)?,
                ))
            })
            .collect()
    }

    #[test]
    fn the_captured_catalogue_ranks_each_providers_ladder() {
        let settings = Settings::read(&info(), &captured_catalogue());
        let shown = uniji_server::model_config::present(&settings.options());
        let SessionConfigSelectOptions::Grouped(groups) = &select(&shown, MODEL).options else {
            panic!("grouped by provider")
        };
        let group = |slug: &str| {
            groups
                .iter()
                .find(|group| &*group.group_id.0 == slug)
                .expect("the provider")
        };
        assert_eq!(
            ladder(group("anthropic")),
            [
                ("anthropic:claude-haiku-4-5-20251001", "Haiku 4.5", "Haiku"),
                ("anthropic:claude-sonnet-5", "Sonnet 5", "Sonnet"),
                ("anthropic:claude-opus-5-5", "Opus 5.5", "Opus"),
                ("anthropic:claude-fable-5.1", "Fable 5.1", "Fable"),
            ]
        );
        assert_eq!(
            ladder(group("openai-codex")),
            [
                ("openai-codex:gpt-6-luna", "GPT-6 Luna", "Luna"),
                ("openai-codex:gpt-6.1-terra", "GPT-6.1 Terra", "Terra"),
                ("openai-codex:gpt-6.1-sol", "GPT-6.1 Sol", "Sol"),
                ("openai-codex:gpt-6-astra", "GPT-6 Astra", "Astra"),
            ]
        );
        assert!(
            group("openai-codex")
                .options
                .iter()
                .any(|choice| choice.name == "GPT-6 Astra 900K")
        );
        assert_eq!(ladder(group("nous")), [], "two vendors' ladders: a list");
        let defaults: Vec<_> = groups
            .iter()
            .flat_map(|group| &group.options)
            .filter(|choice| uniji_protocol::session_options::is_default(choice))
            .map(|choice| &*choice.value.0)
            .collect();
        assert_eq!(defaults, ["anthropic:claude-opus-5-5"]);
    }

    #[test]
    fn a_current_model_missing_from_the_catalogue_is_named_and_left_off_the_ladder() {
        let info = json!({"model": "claude-opus-5-6", "provider": "anthropic",
                          "reasoning_effort": ""});
        let mut catalogue = captured_catalogue();
        catalogue["providers"]
            .as_array_mut()
            .expect("providers")
            .retain(|row| row["slug"] == "anthropic");
        let shown =
            uniji_server::model_config::present(&Settings::read(&info, &catalogue).options());
        let SessionConfigSelectOptions::Grouped(groups) = &select(&shown, MODEL).options else {
            panic!("grouped")
        };
        let stops = ladder(&groups[0]);
        assert_eq!(
            stops[2],
            ("anthropic:claude-opus-5-6", "Opus 5.6", "Opus"),
            "the newer current model is the Opus stop"
        );
        assert_eq!(
            &*select(&shown, MODEL).current_value.0,
            "anthropic:claude-opus-5-6"
        );
    }

    #[test]
    fn a_catalogue_row_without_a_name_reads_its_provider_name() {
        let catalogue = json!({"model": "gpt-6-astra", "provider": "openai-codex", "providers": [
            {"slug": "openai-codex", "models": ["gpt-6-astra"]},
            {"slug": "llama-local", "models": ["qwen3.8-27b"]}
        ]});
        let options = Settings::read(&Value::Null, &catalogue).options();
        let SessionConfigSelectOptions::Grouped(groups) = &select(&options, MODEL).options else {
            panic!("grouped")
        };
        let names: Vec<_> = groups.iter().map(|g| (&*g.group_id.0, &*g.name)).collect();
        assert_eq!(
            names,
            [("openai-codex", "Codex"), ("llama-local", "llama-local")]
        );
    }

    #[test]
    fn a_lazy_session_takes_its_provider_from_the_catalogue_and_names_no_effort() {
        let lazy = json!({"model": "claude-opus-5-5", "provider": null,
                          "reasoning_effort": null, "fast": null, "lazy": true});
        let settings = Settings::read(&lazy, &catalogue());
        assert_eq!(settings.provider, "anthropic");
        let ids: Vec<_> = settings
            .options()
            .iter()
            .map(|option| option.config_id.0.to_string())
            .collect();
        assert_eq!(ids, [MODEL, FAST]);
    }

    #[test]
    fn fast_mode_is_offered_only_where_the_model_has_it() {
        let mut settings = Settings::read(&info(), &catalogue());
        settings.chose(MODEL, &id("anthropic:claude-sonnet-5"));
        assert!(
            !settings
                .options()
                .iter()
                .any(|option| &*option.config_id.0 == FAST)
        );
        settings.chose(MODEL, &id("nous:anthropic/claude-opus-5.5"));
        let options = settings.options();
        let SessionConfigSelectOptions::Ungrouped(levels) = &select(&options, EFFORT).options
        else {
            panic!("ungrouped")
        };
        assert_eq!(&*levels[0].value.0, OFF);
    }

    #[test]
    fn each_choice_is_the_session_scoped_config_set_hermes_takes() {
        let settings = Settings::read(&info(), &catalogue());
        let set = |config_id: &str, value: SessionConfigOptionValue| {
            settings
                .set(config_id, &value)
                .expect("taken")
                .expect("a set")
        };
        assert_eq!(
            set(MODEL, id("anthropic:claude-sonnet-5")),
            Set {
                key: "model",
                value: "claude-sonnet-5 --provider anthropic --session".into()
            }
        );
        assert_eq!(
            set(EFFORT, id("low")),
            Set {
                key: "reasoning",
                value: "low".into()
            }
        );
        assert_eq!(
            set(FAST, SessionConfigOptionValue::Boolean { value: true }),
            Set {
                key: "fast",
                value: "fast".into()
            }
        );
        assert!(settings.set(EFFORT, &id("hgih")).is_err());
        assert!(settings.set(EFFORT, &id(DEFAULT_EFFORT)).is_err());
        assert!(settings.set("approval_mode", &id("off")).is_err());
    }

    fn choices(options: &[SessionConfigOption]) -> Vec<String> {
        let SessionConfigSelectOptions::Ungrouped(choices) = &select(options, MODE).options else {
            panic!("ungrouped")
        };
        choices
            .iter()
            .map(|choice| choice.value.0.to_string())
            .collect()
    }

    #[test]
    fn the_mode_is_the_sessions_yolo_flag() {
        let mut settings = Settings::read(&info(), &catalogue());
        let options = settings.options();
        assert_eq!(&*select(&options, MODE).current_value.0, ASK);
        assert_eq!(choices(&options), [ASK, YOLO]);
        assert_eq!(
            settings.set(MODE, &id(YOLO)).expect("taken"),
            Some(Set {
                key: "yolo",
                value: "on".into()
            })
        );
        settings.chose(MODE, &id(YOLO));
        assert_eq!(&*select(&settings.options(), MODE).current_value.0, YOLO);
        assert_eq!(
            settings.set(MODE, &id(ASK)).expect("taken"),
            Some(Set {
                key: "yolo",
                value: "off".into()
            })
        );
        assert!(settings.set(MODE, &id("plan")).is_err());
    }

    #[test]
    fn a_profile_that_approves_everything_offers_auto_approve_alone() {
        let mut settings = Settings::read(&info(), &catalogue());
        settings.update(&json!({"yolo": true, "approval_mode": "off"}));
        let options = settings.options();
        assert_eq!(choices(&options), [YOLO]);
        assert_eq!(&*select(&options, MODE).current_value.0, YOLO);
        let read_only: Vec<_> = options
            .iter()
            .filter(|option| uniji_protocol::session_options::is_read_only(option))
            .map(|option| &*option.config_id.0)
            .collect();
        assert_eq!(read_only, [MODE]);
        assert!(
            settings.set(MODE, &id(ASK)).is_err(),
            "the profile approves everything"
        );
        assert!(settings.set(MODE, &id(YOLO)).is_ok());
    }

    #[test]
    fn a_profile_that_approves_everything_reads_as_bypass_whatever_the_session_flag() {
        let mut settings = Settings::read(&info(), &catalogue());
        settings.update(&json!({"yolo": false, "approval_mode": "off"}));
        let options = settings.options();
        assert_eq!(choices(&options), [YOLO]);
        assert_eq!(&*select(&options, MODE).current_value.0, YOLO);
    }

    #[test]
    fn an_unpinned_effort_reads_as_the_default_and_staying_there_sends_nothing() {
        let settings = Settings::preview(&catalogue());
        let options = settings.options();
        let effort = select(&options, EFFORT);
        assert_eq!(&*effort.current_value.0, DEFAULT_EFFORT);
        let SessionConfigSelectOptions::Ungrouped(choices) = &effort.options else {
            panic!("ungrouped")
        };
        let unset: Vec<_> = choices
            .iter()
            .filter(|choice| uniji_protocol::session_options::is_default(choice))
            .map(|choice| &*choice.value.0)
            .collect();
        assert_eq!(unset, [DEFAULT_EFFORT]);
        assert_eq!(settings.set(EFFORT, &id(DEFAULT_EFFORT)).expect("ok"), None);
    }

    #[test]
    fn a_model_the_catalogue_omits_is_still_the_current_choice() {
        let info = json!({"model": "local-llama", "provider": "custom", "reasoning_effort": ""});
        let options = Settings::read(&info, &catalogue()).options();
        let SessionConfigSelectOptions::Grouped(groups) = &select(&options, MODEL).options else {
            panic!("grouped")
        };
        assert_eq!(&*groups[0].options[0].value.0, "custom:local-llama");
    }
}
