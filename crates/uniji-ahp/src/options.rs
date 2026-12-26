//! A session's options: its agent's models, the chosen model's settings, and the session's own
//! config. AHP picks a model per message, so the choice is held here and sent with each turn.

use ahp_types::state::{AgentInfo, ModelSelection, SessionConfigState, Turn};
use serde_json::{Map, Value, json};
use uniji_protocol::envelope::RpcError;
use uniji_protocol::session_options::{
    InitialSessionConfigOption, SessionConfigOption, SessionConfigOptionValue,
};

const MODEL: &str = "model";
/// VS Code's well-known key for a model's reasoning level.
const REASONING_EFFORT: &str = "reasoningEffort";

/// The model and its settings chosen for a session; an empty choice leaves the host's default.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Choice {
    pub model: Option<String>,
    pub settings: Map<String, Value>,
}

impl Choice {
    /// The selection the newest of `turns` was sent with.
    pub(crate) fn of_turns(turns: &[Turn]) -> Self {
        turns
            .iter()
            .rev()
            .find_map(|turn| turn.message.model.as_ref())
            .map(|model| Self {
                model: Some(model.id.clone()),
                settings: model
                    .config
                    .iter()
                    .flatten()
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect(),
            })
            .unwrap_or_default()
    }
}

/// Where a set lands: on the choice held here, or on the host's session config.
pub(crate) enum Target {
    Held,
    Session(String, Value),
}

/// What a session is configured with, as the host and this translator hold it.
#[derive(Clone, Debug, Default)]
pub(crate) struct Held {
    pub choice: Choice,
    pub config: Option<SessionConfigState>,
}

impl Held {
    /// The options as a client is shown them; once `made`, config the host does not let a
    /// session change is read-only.
    pub(crate) fn options(
        &self,
        agent: Option<&AgentInfo>,
        made: bool,
    ) -> Vec<SessionConfigOption> {
        let mut options = Vec::new();
        if let Some(agent) = agent.filter(|agent| !agent.models.is_empty()) {
            let current = self.current_model(agent);
            let choices = agent
                .models
                .iter()
                .map(|model| json!({ "value": model.id, "name": model.name }))
                .collect();
            options.extend(select(
                MODEL,
                "Model",
                None,
                Some("model"),
                &current,
                choices,
                false,
            ));
            for (key, property) in self.model_properties(agent) {
                let category = (key == REASONING_EFFORT).then_some("thought_level");
                let current = self.choice.settings.get(&key).cloned();
                options.extend(property_option(&key, &property, current, category, false));
            }
        }
        if let Some(config) = &self.config {
            let mut properties = sorted(&config.schema.properties);
            // why: a client draws the first option as its chip when the agent lists no models.
            properties.sort_by_key(|(_, property)| {
                property["sessionMutable"] != json!(true) || property["readOnly"] == json!(true)
            });
            for (key, property) in properties {
                let fixed = made && property["sessionMutable"] != json!(true);
                let current = config.values.get(&key).cloned();
                options.extend(property_option(&key, &property, current, None, fixed));
            }
        }
        options
    }

    /// Applies a set of `id` to `value`, once the options offer it; config the host does not let
    /// a session change is refused once the session `exists`. A session not yet made, whose
    /// config is not resolved, leaves its config for the host to judge.
    ///
    /// # Errors
    ///
    /// `INVALID_PARAMS` for an option no one offers, or a value it does not take.
    pub(crate) fn choose(
        &mut self,
        agent: Option<&AgentInfo>,
        id: &str,
        value: Value,
        exists: bool,
    ) -> Result<Target, RpcError> {
        let refused = || RpcError::invalid_params(format!("{id} does not take {value}"));
        if id == MODEL {
            let offered = agent.is_none_or(|agent| {
                agent
                    .models
                    .iter()
                    .any(|model| Some(model.id.as_str()) == value.as_str())
            });
            if !offered {
                return Err(refused());
            }
            self.choice.model = value.as_str().map(String::from);
            let kept: Vec<String> = agent
                .map(|agent| {
                    self.model_properties(agent)
                        .into_iter()
                        .map(|(key, _)| key)
                        .collect()
                })
                .unwrap_or_default();
            self.choice.settings.retain(|key, _| kept.contains(key));
            return Ok(Target::Held);
        }
        let setting = agent.and_then(|agent| {
            self.model_properties(agent)
                .into_iter()
                .find(|(key, _)| key == id)
        });
        if let Some((_, property)) = setting {
            if !takes(&property, &value) {
                return Err(refused());
            }
            self.choice.settings.insert(id.to_string(), value);
            return Ok(Target::Held);
        }
        if self.config.is_none() && !exists {
            return Ok(Target::Session(id.to_string(), value));
        }
        let property = self
            .config
            .as_ref()
            .and_then(|config| {
                sorted(&config.schema.properties)
                    .into_iter()
                    .find(|(key, _)| key == id)
            })
            .map(|(_, property)| property)
            .ok_or_else(|| RpcError::invalid_params(format!("no option {id}")))?;
        let fixed = exists && property["sessionMutable"] != json!(true);
        if fixed || !takes(&property, &value) {
            return Err(refused());
        }
        Ok(Target::Session(id.to_string(), value))
    }

    /// Applies starting values in order, returning the ones bound for the host's session config.
    pub(crate) fn start(
        &mut self,
        agent: Option<&AgentInfo>,
        values: &[InitialSessionConfigOption],
    ) -> Map<String, Value> {
        let mut config = Map::new();
        for value in values {
            if let Ok(Target::Session(key, value)) =
                self.choose(agent, &value.config_id.0, plain(&value.value), false)
            {
                if let Some(held) = &mut self.config {
                    held.values.insert(key.clone(), value.clone());
                }
                config.insert(key, value);
            }
        }
        config
    }

    /// The selection a turn is sent with; none leaves the host's default model.
    pub(crate) fn selection(&self, agent: Option<&AgentInfo>) -> Option<ModelSelection> {
        if self.choice == Choice::default() {
            return None;
        }
        let id = agent.map_or_else(
            || self.choice.model.clone().unwrap_or_default(),
            |agent| self.current_model(agent),
        );
        let config = (!self.choice.settings.is_empty()).then(|| {
            self.choice
                .settings
                .iter()
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect()
        });
        Some(ModelSelection {
            id,
            config,
            extra: Map::new(),
        })
    }

    fn current_model(&self, agent: &AgentInfo) -> String {
        self.choice
            .model
            .clone()
            .or_else(|| agent.models.first().map(|model| model.id.clone()))
            .unwrap_or_default()
    }

    fn model_properties(&self, agent: &AgentInfo) -> Vec<(String, Value)> {
        let current = self.current_model(agent);
        agent
            .models
            .iter()
            .find(|model| model.id == current)
            .and_then(|model| model.config_schema.as_ref())
            .map(|schema| sorted(&schema.properties))
            .unwrap_or_default()
    }
}

/// A set's or a starting value's value as the host takes it.
pub(crate) fn plain(value: &SessionConfigOptionValue) -> Value {
    serde_json::to_value(value)
        .ok()
        .and_then(|value| value.get("value").cloned())
        .unwrap_or(Value::Null)
}

/// `properties` in key order, each as JSON, since the schema's map keeps none.
fn sorted<T: serde::Serialize>(
    properties: &std::collections::HashMap<String, T>,
) -> Vec<(String, Value)> {
    let mut sorted: Vec<(String, Value)> = properties
        .iter()
        .filter_map(|(key, property)| Some((key.clone(), serde_json::to_value(property).ok()?)))
        .collect();
    sorted.sort_by(|(a, _), (b, _)| a.cmp(b));
    sorted
}

/// A schema property as an option: an enum as a select, a boolean as a switch, any other
/// shape left out.
fn property_option(
    key: &str,
    property: &Value,
    current: Option<Value>,
    category: Option<&str>,
    fixed: bool,
) -> Option<SessionConfigOption> {
    let name = property["title"].as_str().unwrap_or(key);
    let description = property["description"].as_str();
    let current = current
        .or_else(|| property.get("default").cloned())
        .filter(|value| !value.is_null());
    let fixed = fixed || property["readOnly"] == json!(true);
    if let Some(values) = property["enum"].as_array() {
        let labels = property["enumLabels"].as_array();
        let descriptions = property["enumDescriptions"].as_array();
        let choices = values
            .iter()
            .enumerate()
            .filter_map(|(at, value)| {
                let value = value.as_str()?;
                let mut choice = json!({
                    "value": value,
                    "name": labels.and_then(|labels| labels.get(at)?.as_str()).unwrap_or(value),
                });
                if let Some(description) =
                    descriptions.and_then(|descriptions| descriptions.get(at)?.as_str())
                {
                    choice["description"] = json!(description);
                }
                Some(choice)
            })
            .collect::<Vec<_>>();
        let current = current
            .as_ref()
            .and_then(Value::as_str)
            .or_else(|| choices.first().and_then(|choice| choice["value"].as_str()))?
            .to_string();
        return select(key, name, description, category, &current, choices, fixed);
    }
    if property["type"] == "boolean" {
        let mut option = json!({
            "configId": key, "name": name, "type": "boolean",
            "currentValue": current.and_then(|value| value.as_bool()).unwrap_or(false),
        });
        if let Some(description) = description {
            option["description"] = json!(description);
        }
        if fixed {
            option["_meta"] = read_only();
        }
        return serde_json::from_value(option).ok();
    }
    None
}

fn select(
    key: &str,
    name: &str,
    description: Option<&str>,
    category: Option<&str>,
    current: &str,
    mut choices: Vec<Value>,
    fixed: bool,
) -> Option<SessionConfigOption> {
    if fixed {
        choices.retain(|choice| choice["value"] == current);
    }
    let mut option = json!({
        "configId": key, "name": name, "type": "select",
        "currentValue": current, "options": choices,
    });
    if let Some(description) = description {
        option["description"] = json!(description);
    }
    if let Some(category) = category {
        option["category"] = json!(category);
    }
    if fixed {
        option["_meta"] = read_only();
    }
    serde_json::from_value(option).ok()
}

fn read_only() -> Value {
    json!({ "sh.uniji/option": { "readOnly": true } })
}

/// Whether a schema `property` takes `value`: one of its `enum` when it has one, else a value of
/// its `type`.
fn takes(property: &Value, value: &Value) -> bool {
    if let Some(choices) = property["enum"].as_array() {
        return choices.contains(value);
    }
    match property["type"].as_str() {
        Some("boolean") => value.is_boolean(),
        Some("string") => value.is_string(),
        Some("number") => value.is_number(),
        Some("integer") => value.is_i64() || value.is_u64(),
        _ => true,
    }
}
