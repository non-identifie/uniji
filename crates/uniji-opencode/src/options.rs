//! What an `OpenCode` session runs on, as Uniji's session config: the model, the agent and the
//! model's variant. The `OpenCode` backend page § Session options

use std::sync::Arc;

use serde_json::{Map, Value, json};
use uniji_protocol::envelope::RpcError;
use uniji_protocol::session::SettingReading;
use uniji_protocol::session_options::InitialSessionConfigOption;
use uniji_protocol::session_options::{
    SessionConfigOption, SessionConfigOptionCategory, SessionConfigOptionValue,
    SessionConfigSelectGroup, SessionConfigSelectOption, SessionConfigSelectOptions,
    marked_default,
};
use uniji_server::levels::level_name;
use uniji_server::recommended::mark_recommended;

pub(crate) const MODEL: &str = "model";
pub(crate) const AGENT: &str = "agent";
pub(crate) const VARIANT: &str = "variant";
const DEFAULT_VARIANT: &str = "default";
const LEVELS: &[&str] = &["minimal", "low", "medium", "high", "xhigh", "max", "ultra"];

#[derive(Debug, Clone, PartialEq, Eq)]
struct Model {
    provider: String,
    id: String,
    name: String,
    variants: Vec<String>,
}

impl Model {
    fn value(&self) -> String {
        format!("{}:{}", self.provider, self.id)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Agent {
    id: String,
    name: String,
    description: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Catalogue {
    models: Vec<Model>,
    default_model: Option<(String, String)>,
    agents: Vec<Agent>,
}

impl Catalogue {
    /// The answers of `GET /api/model`, `/api/model/default` and `/api/agent`.
    #[must_use]
    pub(crate) fn read(models: &Value, default: &Value, agents: &Value) -> Self {
        let models = models["data"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|row| row["enabled"].as_bool() != Some(false))
            .filter_map(|row| {
                let id = row["id"].as_str()?;
                Some(Model {
                    provider: row["providerID"].as_str()?.to_string(),
                    id: id.to_string(),
                    name: row["name"].as_str().unwrap_or(id).to_string(),
                    variants: row["variants"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|variant| variant["id"].as_str().map(ToString::to_string))
                        .collect(),
                })
            })
            .collect();
        let agents = agents["data"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|row| row["mode"] != "subagent" && row["hidden"].as_bool() != Some(true))
            .filter_map(|row| {
                let id = row["id"].as_str()?;
                Some(Agent {
                    id: id.to_string(),
                    name: row["name"].as_str().unwrap_or(id).to_string(),
                    description: row["description"].as_str().map(ToString::to_string),
                })
            })
            .collect();
        Self {
            models,
            default_model: reference(&default["data"]),
            agents,
        }
    }

    /// Whether a model or agent `choice` names is listed. Any other option's values follow the
    /// model, so they wait for nothing.
    #[must_use]
    pub(crate) fn lists(&self, choice: &InitialSessionConfigOption) -> bool {
        let SessionConfigOptionValue::Id { value } = &choice.value else {
            return true;
        };
        match &*choice.config_id.0 {
            MODEL => value
                .0
                .split_once(':')
                .is_some_and(|(provider, id)| self.model(provider, id).is_some()),
            AGENT => self.agents.iter().any(|agent| agent.id == *value.0),
            _ => true,
        }
    }

    /// The first model `config` names that is not listed.
    #[must_use]
    pub(crate) fn unlisted_model<'a>(
        &self,
        config: &'a [InitialSessionConfigOption],
    ) -> Option<&'a str> {
        config
            .iter()
            .filter(|choice| *choice.config_id.0 == *MODEL && !self.lists(choice))
            .find_map(|choice| match &choice.value {
                SessionConfigOptionValue::Id { value } => Some(&*value.0),
                _ => None,
            })
    }

    fn model(&self, provider: &str, id: &str) -> Option<&Model> {
        self.models
            .iter()
            .find(|model| model.provider == provider && model.id == id)
    }

    fn default_model(&self) -> Option<(String, String)> {
        self.default_model
            .clone()
            .filter(|(provider, id)| self.model(provider, id).is_some())
            .or_else(|| {
                self.models
                    .first()
                    .map(|model| (model.provider.clone(), model.id.clone()))
            })
    }

    fn default_agent(&self) -> Option<String> {
        self.agents.first().map(|agent| agent.id.clone())
    }
}

fn reference(model: &Value) -> Option<(String, String)> {
    Some((
        model["providerID"].as_str()?.to_string(),
        model["id"].as_str()?.to_string(),
    ))
}

/// `POST /api/session/{id}/{path}` with `body`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Route {
    pub path: &'static str,
    pub body: Value,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Settings {
    catalogue: Arc<Catalogue>,
    model: Option<(String, String)>,
    variant: Option<String>,
    agent: Option<String>,
    /// What was not named is the catalogue's default, and moves with it.
    model_named: bool,
    agent_named: bool,
}

impl Settings {
    /// `session` is a `Session.Info`; what it leaves unnamed is the catalogue's default.
    #[must_use]
    pub(crate) fn read(catalogue: impl Into<Arc<Catalogue>>, session: &Value) -> Self {
        let catalogue = catalogue.into();
        let mut settings = Self {
            model: catalogue.default_model(),
            variant: None,
            agent: catalogue.default_agent(),
            model_named: false,
            agent_named: false,
            catalogue,
        };
        settings.update_model(&session["model"]);
        settings.update_agent(session["agent"].as_str());
        settings
    }

    #[must_use]
    pub(crate) fn preview(catalogue: impl Into<Arc<Catalogue>>) -> Self {
        Self::read(catalogue, &Value::Null)
    }

    pub(crate) fn update_model(&mut self, model: &Value) {
        if let Some(chosen) = reference(model) {
            self.model = Some(chosen);
            self.variant = model["variant"].as_str().map(ToString::to_string);
            self.model_named = true;
        }
    }

    pub(crate) fn update_agent(&mut self, agent: Option<&str>) {
        if let Some(agent) = agent {
            self.agent = Some(agent.to_string());
            self.agent_named = true;
        }
    }

    #[must_use]
    pub(crate) fn catalogue(&self) -> &Arc<Catalogue> {
        &self.catalogue
    }

    /// The same choices over `catalogue`.
    #[must_use]
    pub(crate) fn over(mut self, catalogue: Arc<Catalogue>) -> Self {
        if !self.model_named {
            self.model = catalogue.default_model();
        }
        if !self.agent_named {
            self.agent = catalogue.default_agent();
        }
        self.catalogue = catalogue;
        self
    }

    #[must_use]
    pub(crate) fn options(&self) -> Vec<SessionConfigOption> {
        let mut options = Vec::new();
        if let Some((provider, id)) = &self.model {
            options.push(self.model_option(provider, id));
        }
        if let Some(agent) = &self.agent {
            options.push(self.agent_option(agent));
        }
        if let Some(variants) = self.current().map(|model| &model.variants)
            && !variants.is_empty()
        {
            options.push(self.variant_option(variants));
        }
        if let Some((_, id)) = &self.model {
            mark_recommended(&mut options, id);
        }
        options
    }

    #[must_use]
    pub(crate) fn readings(&self) -> Vec<SettingReading> {
        uniji_server::model_config::readings(&self.options())
    }

    fn current(&self) -> Option<&Model> {
        let (provider, id) = self.model.as_ref()?;
        self.catalogue.model(provider, id)
    }

    /// Grouped by provider, so `uniji_server::model_ladder` ladders each provider on its own
    /// rather than folding every non-ladder model, including the `opencode` provider's whole
    /// free catalogue, into one `Older` bucket.
    fn model_option(&self, provider: &str, id: &str) -> SessionConfigOption {
        let current = format!("{provider}:{id}");
        let mut groups: Vec<SessionConfigSelectGroup> = Vec::new();
        for model in &self.catalogue.models {
            let choice = SessionConfigSelectOption::new(model.value(), &model.name);
            match groups
                .iter_mut()
                .find(|group| *group.group_id.0 == *model.provider)
            {
                Some(group) => group.options.push(choice),
                None => groups.push(SessionConfigSelectGroup::new(
                    model.provider.clone(),
                    model.provider.clone(),
                    vec![choice],
                )),
            }
        }
        let listed = groups
            .iter()
            .flat_map(|group| &group.options)
            .any(|choice| *choice.value.0 == *current);
        if !listed {
            let choice = SessionConfigSelectOption::new(current.clone(), id);
            match groups
                .iter_mut()
                .find(|group| *group.group_id.0 == *provider)
            {
                Some(group) => group.options.insert(0, choice),
                None => groups.insert(
                    0,
                    SessionConfigSelectGroup::new(provider, provider, vec![choice]),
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

    fn agent_option(&self, current: &str) -> SessionConfigOption {
        let mut choices: Vec<_> = self
            .catalogue
            .agents
            .iter()
            .map(|agent| {
                let choice = SessionConfigSelectOption::new(agent.id.as_str(), agent.name.as_str());
                match &agent.description {
                    Some(description) => choice.description(description.clone()),
                    None => choice,
                }
            })
            .collect();
        if !choices.iter().any(|choice| *choice.value.0 == *current) {
            choices.insert(0, SessionConfigSelectOption::new(current, current));
        }
        SessionConfigOption::select(
            AGENT,
            "Agent",
            current,
            SessionConfigSelectOptions::Ungrouped(choices),
        )
        .category(SessionConfigOptionCategory::Mode)
    }

    fn variant_option(&self, variants: &[String]) -> SessionConfigOption {
        let named = |id: &str| level_name(id).unwrap_or(id).to_string();
        let mut choices = vec![marked_default(SessionConfigSelectOption::new(
            DEFAULT_VARIANT,
            "Default",
        ))];
        let mut ranked: Vec<_> = variants
            .iter()
            .filter(|id| *id != DEFAULT_VARIANT)
            .collect();
        ranked.sort_by_key(|id| LEVELS.iter().position(|level| level == id));
        choices.extend(
            ranked
                .into_iter()
                .map(|id| SessionConfigSelectOption::new(id.as_str(), named(id))),
        );
        let current = self.current_variant();
        if !choices.iter().any(|choice| *choice.value.0 == *current) {
            choices.push(SessionConfigSelectOption::new(current, current));
        }
        SessionConfigOption::select(
            VARIANT,
            "Effort",
            current,
            SessionConfigSelectOptions::Ungrouped(choices),
        )
        .category(SessionConfigOptionCategory::ThoughtLevel)
    }

    fn current_variant(&self) -> &str {
        self.variant.as_deref().unwrap_or(DEFAULT_VARIANT)
    }

    fn model_route(&self) -> Option<Route> {
        let (provider, id) = self.model.as_ref()?;
        let mut model = json!({"providerID": provider, "id": id});
        if let Some(variant) = &self.variant {
            model["variant"] = json!(variant);
        }
        Some(Route {
            path: "model",
            body: json!({"model": model}),
        })
    }

    /// The route a choice is sent to and the settings the session then runs on, or `None` when
    /// the session already runs on it by choice.
    ///
    /// # Errors
    ///
    /// `option_refused` for an option `OpenCode` has no route for, or a value the catalogue lacks.
    pub(crate) fn with(
        &self,
        config_id: &str,
        value: &SessionConfigOptionValue,
    ) -> Result<Option<(Route, Self)>, RpcError> {
        let refused = || {
            RpcError::option_refused(
                format!("OpenCode has no setting {config_id} taking that value"),
                None,
            )
        };
        let SessionConfigOptionValue::Id { value } = value else {
            return Err(refused());
        };
        let mut next = self.clone();
        match config_id {
            MODEL => {
                let (provider, id) = value.0.split_once(':').ok_or_else(refused)?;
                let model = self.catalogue.model(provider, id).ok_or_else(refused)?;
                let chosen = Some((provider.to_string(), id.to_string()));
                if self.model_named && self.model == chosen {
                    return Ok(None);
                }
                next.variant = self
                    .variant
                    .clone()
                    .filter(|variant| model.variants.contains(variant));
                next.model = chosen;
                next.model_named = true;
            }
            VARIANT => {
                let listed = self.current().ok_or_else(refused)?;
                let chosen = &*value.0;
                if chosen == self.current_variant() {
                    return Ok(None);
                }
                let offered = listed.variants.iter().any(|id| id == chosen);
                if offered {
                    next.variant = Some(chosen.to_string());
                } else if chosen == DEFAULT_VARIANT {
                    next.variant = None;
                } else {
                    return Err(refused());
                }
                next.model_named = true;
            }
            AGENT => {
                if !self
                    .catalogue
                    .agents
                    .iter()
                    .any(|agent| agent.id == *value.0)
                {
                    return Err(refused());
                }
                if self.agent_named && self.agent.as_deref() == Some(&*value.0) {
                    return Ok(None);
                }
                next.agent = Some(value.0.to_string());
                next.agent_named = true;
                let route = Route {
                    path: "agent",
                    body: json!({"agent": &*value.0}),
                };
                return Ok(Some((route, next)));
            }
            _ => return Err(refused()),
        }
        Ok(next.model_route().map(|route| (route, next)))
    }

    /// What `session/new` starts on once `config` is applied in order, with the fields of
    /// `POST /api/session` that say so. A value the catalogue refuses leaves the default. One that
    /// is the default now is still named, since a cold location's default can move.
    #[must_use]
    pub(crate) fn starting(
        catalogue: impl Into<Arc<Catalogue>>,
        config: &[InitialSessionConfigOption],
    ) -> (Self, Map<String, Value>) {
        let mut settings = Self::preview(catalogue);
        for choice in config {
            if let Ok(Some((_, next))) = settings.with(&choice.config_id.0, &choice.value) {
                settings = next;
            }
        }
        let mut fields = Map::new();
        if settings.model_named
            && let Some(Route { body, .. }) = settings.model_route()
        {
            fields.insert("model".into(), body["model"].clone());
        }
        if settings.agent_named {
            fields.insert("agent".into(), json!(settings.agent));
        }
        (settings, fields)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn catalogue() -> Catalogue {
        Catalogue::read(
            &json!({"data": [
                {"id": "opus", "providerID": "anthropic", "name": "Opus", "enabled": true,
                 "variants": [{"id": "low"}, {"id": "high"}]},
                {"id": "plain", "providerID": "local", "name": "Plain", "enabled": true, "variants": []},
                {"id": "off", "providerID": "local", "name": "Off", "enabled": false, "variants": []},
            ]}),
            &json!({"data": {"id": "opus", "providerID": "anthropic"}}),
            &json!({"data": [
                {"id": "build", "name": "Build", "mode": "primary", "hidden": false},
                {"id": "task", "name": "Task", "mode": "subagent", "hidden": false},
                {"id": "plan", "name": "Plan", "mode": "all", "hidden": false},
                {"id": "secret", "name": "Secret", "mode": "primary", "hidden": true},
            ]}),
        )
    }

    fn id(value: &str) -> SessionConfigOptionValue {
        SessionConfigOptionValue::Id {
            value: value.into(),
        }
    }

    #[test]
    fn disabled_models_subagents_and_hidden_agents_are_left_out() {
        let catalogue = catalogue();
        let models: Vec<_> = catalogue.models.iter().map(Model::value).collect();
        let agents: Vec<_> = catalogue.agents.iter().map(|agent| &*agent.id).collect();

        assert_eq!(models, ["anthropic:opus", "local:plain"]);
        assert_eq!(agents, ["build", "plan"]);
    }

    #[test]
    fn a_fresh_session_runs_on_the_default_model_and_the_first_agent() {
        let settings = Settings::preview(catalogue());

        assert_eq!(settings.model, Some(("anthropic".into(), "opus".into())));
        assert_eq!(settings.agent.as_deref(), Some("build"));
        let ids: Vec<_> = settings
            .options()
            .iter()
            .map(|option| option.config_id.0.to_string())
            .collect();
        assert_eq!(ids, ["model", "agent", "variant"]);
    }

    #[test]
    fn a_listed_model_gets_the_recommended_mark_opencode_does_not_send() {
        let catalogue = Catalogue::read(
            &json!({"data": [
                {"id": "claude-opus-5-5", "providerID": "anthropic", "name": "Opus 5.5",
                 "enabled": true, "variants": [{"id": "low"}, {"id": "medium"}, {"id": "high"}]},
            ]}),
            &json!({"data": {"id": "claude-opus-5-5", "providerID": "anthropic"}}),
            &json!({"data": []}),
        );
        let options = Settings::preview(catalogue).options();
        let variant = options
            .iter()
            .find(|option| &*option.config_id.0 == VARIANT)
            .expect("the variant");
        assert_eq!(variant.name, "Effort");
        let uniji_protocol::session_options::SessionConfigKind::Select(select) = &variant.kind
        else {
            panic!("a select")
        };
        let SessionConfigSelectOptions::Ungrouped(choices) = &select.options else {
            panic!("ungrouped")
        };
        let marked: Vec<_> = choices
            .iter()
            .filter(|choice| uniji_protocol::session_options::is_recommended(choice))
            .map(|choice| &*choice.value.0)
            .collect();
        assert_eq!(marked, ["medium"]);
    }

    #[test]
    fn switching_to_a_model_without_the_variant_drops_it() {
        let mut settings = Settings::preview(catalogue());
        settings.update_model(&json!({"providerID": "anthropic", "id": "opus", "variant": "high"}));

        let (route, next) = settings
            .with(MODEL, &id("local:plain"))
            .expect("accepted")
            .expect("a change");

        assert_eq!(
            route.body,
            json!({"model": {"providerID": "local", "id": "plain"}})
        );
        assert!(
            next.options()
                .iter()
                .all(|option| *option.config_id.0 != *VARIANT)
        );
    }

    #[test]
    fn an_unlisted_value_is_refused() {
        let settings = Settings::preview(catalogue());

        assert!(settings.with(MODEL, &id("anthropic:nope")).is_err());
        assert!(settings.with(AGENT, &id("task")).is_err());
        assert!(settings.with(VARIANT, &id("ultra")).is_err());
    }

    /// The `opencode` provider's free third-party models ride alongside
    /// `claude-agent`'s own, and must not fold into `claude-agent`'s `Older`
    /// group once `uniji_server::model_ladder` arranges the select.
    #[test]
    fn the_opencode_providers_free_models_keep_their_own_group() {
        let catalogue = Catalogue::read(
            &json!({"data": [
                {"id": "claude-haiku-4-5", "providerID": "claude-agent", "name": "Haiku 4.5", "enabled": true, "variants": []},
                {"id": "claude-sonnet-5", "providerID": "claude-agent", "name": "Sonnet 5", "enabled": true, "variants": []},
                {"id": "claude-opus-5-5", "providerID": "claude-agent", "name": "Opus 5", "enabled": true, "variants": []},
                {"id": "deepseek-v4.1", "providerID": "opencode", "name": "DeepSeek V4.1", "enabled": true, "variants": []},
                {"id": "minimax-m3.1", "providerID": "opencode", "name": "MiniMax M3.1", "enabled": true, "variants": []},
            ]}),
            &json!({"data": {"id": "claude-sonnet-5", "providerID": "claude-agent"}}),
            &json!({"data": []}),
        );
        let settings = Settings::preview(catalogue);
        let shown = uniji_server::model_config::present(&settings.options());
        let option = shown
            .iter()
            .find(|option| *option.config_id.0 == *MODEL)
            .expect("a model option");
        let uniji_protocol::session_options::SessionConfigKind::Select(select) = &option.kind
        else {
            panic!("a select")
        };
        let SessionConfigSelectOptions::Grouped(groups) = &select.options else {
            panic!("grouped by provider: {:?}", select.options)
        };
        let group = |id: &str| {
            groups
                .iter()
                .find(|group| *group.group_id.0 == *id)
                .unwrap_or_else(|| panic!("a {id} group"))
        };
        let opencode_values: Vec<_> = group("opencode")
            .options
            .iter()
            .map(|choice| &*choice.value.0)
            .collect();
        assert_eq!(
            opencode_values,
            ["opencode:deepseek-v4.1", "opencode:minimax-m3.1"],
            "the free catalogue is not split across groups"
        );
        assert!(
            group("opencode")
                .options
                .iter()
                .all(|choice| uniji_protocol::session_options::ladder_stop(choice).is_none()),
            "unranked models are not marked as ladder stops"
        );
        assert_eq!(
            group("claude-agent")
                .options
                .iter()
                .filter_map(uniji_protocol::session_options::ladder_stop)
                .collect::<Vec<_>>(),
            ["Haiku", "Sonnet", "Opus"],
            "claude-agent still ladders on its own"
        );
    }
}
