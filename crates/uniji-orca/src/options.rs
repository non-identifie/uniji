//! What an Orca chat runs on, as Uniji's session config: the model, its effort and the permission
//! mode. The Orca backend page § Session options

use serde_json::{Value, json};
use uniji_protocol::session_options::{
    InitialSessionConfigOption, SessionConfigKind, SessionConfigOption,
    SessionConfigOptionCategory, SessionConfigOptionValue, SessionConfigSelectOption,
    SessionConfigSelectOptions, marked_default,
};
use uniji_server::recommended::{mark_recommended, selected_model};

pub(crate) const MODEL: &str = "model";
pub(crate) const EFFORT: &str = "effort";
/// `AGENT_CHAT_PERMISSION_MODE_OPTION_ID`.
pub(crate) const PERMISSION_MODE: &str = "permissionMode";
/// The one option that is a switch, which Orca takes as `"true"` or `"false"`.
pub(crate) const FAST_MODE: &str = "fastMode";
/// The effort shown while Orca names neither the one in use nor the model's default. It is never
/// written to Orca, and no agent's own effort is called this.
pub(crate) const UNSET_EFFORT: &str = "uniji:unset";
pub(crate) const KEYS: [&str; 4] = [MODEL, EFFORT, PERMISSION_MODE, FAST_MODE];

/// `structured-agent-session-permission-option.ts` `MODE_COPY`.
const MODES: [(&str, &str, &str); 4] = [
    (
        "ask",
        "Ask for approval",
        "Asks before edits and commands your settings don't allow",
    ),
    (
        "accept-edits",
        "Accept edits",
        "Approves file edits and file commands; asks for the rest",
    ),
    (
        "auto",
        "Approve for me",
        "Reviews approval requests for you",
    ),
    (
        "full-access",
        "Full access",
        "Never asks before edits or commands",
    ),
];

fn choice(value: &str, label: &str, description: Option<&str>) -> SessionConfigSelectOption {
    let choice = SessionConfigSelectOption::new(value, label);
    match description.filter(|description| !description.is_empty()) {
        Some(description) => choice.description(description.to_string()),
        None => choice,
    }
}

fn select(
    id: &str,
    name: &str,
    current: &str,
    mut choices: Vec<SessionConfigSelectOption>,
    category: SessionConfigOptionCategory,
) -> SessionConfigOption {
    if !choices.iter().any(|choice| *choice.value.0 == *current) {
        choices.insert(0, SessionConfigSelectOption::new(current, current));
    }
    SessionConfigOption::select(
        id,
        name,
        current,
        SessionConfigSelectOptions::Ungrouped(choices),
    )
    .category(category)
}

fn listed_choices(rows: &Value, id: &str, label: &str) -> Vec<SessionConfigSelectOption> {
    rows.as_array()
        .into_iter()
        .flatten()
        .filter_map(|row| {
            let value = row[id].as_str().filter(|value| !value.is_empty())?;
            Some(choice(
                value,
                row[label].as_str().unwrap_or(value),
                row["description"].as_str(),
            ))
        })
        .collect()
}

/// Writes `value` into `answer`'s `current` as Orca reports one it has taken.
pub(crate) fn write_current(answer: &mut Value, key: &str, value: &str) {
    if value == UNSET_EFFORT {
        return;
    }
    // Orca ignores a saved effort the model does not list. `savedEffectiveEffort`
    if key == MODEL
        && !lists_effort(&answer["models"], value, &answer["current"][EFFORT])
        && let Some(current) = answer["current"].as_object_mut()
    {
        current.remove(EFFORT);
    }
    answer["current"][key] = if key == FAST_MODE {
        json!(value == "true")
    } else {
        json!(value)
    };
}

fn lists_effort(models: &Value, model: &str, effort: &Value) -> bool {
    models
        .as_array()
        .into_iter()
        .flatten()
        .filter(|row| row["id"] == model)
        .flat_map(|row| row["efforts"].as_array().into_iter().flatten())
        .any(|level| level["value"] == *effort)
}

/// The `current` a new chat asking for `wanted` starts at: each model, effort and switch that
/// `models` lists, an effort for the model it starts on.
pub(crate) fn starting(models: &Value, wanted: &[InitialSessionConfigOption]) -> Value {
    let asked = |key: &str| {
        wanted
            .iter()
            .find(|option| *option.config_id.0 == *key)
            .map(|option| &option.value)
    };
    let id = |key: &str| match asked(key) {
        Some(SessionConfigOptionValue::Id { value }) => Some(value.0.to_string()),
        _ => None,
    };
    let rows = || models.as_array().into_iter().flatten();
    let mut current = json!({});
    let named = id(MODEL).and_then(|wanted| rows().find(|row| row["id"] == wanted.as_str()));
    if let Some(row) = named {
        current[MODEL] = row["id"].clone();
    }
    let row = named
        .or_else(|| rows().find(|row| row["isDefault"] == true))
        .or_else(|| rows().next());
    if let (Some(row), Some(effort)) = (row, id(EFFORT)) {
        let mut efforts = row["efforts"].as_array().into_iter().flatten();
        if efforts.any(|level| level["value"] == effort.as_str()) {
            current[EFFORT] = json!(effort);
        }
    }
    if let Some(SessionConfigOptionValue::Boolean { value }) = asked(FAST_MODE) {
        current[FAST_MODE] = json!(value);
    }
    current
}

/// Read from a chat's `agentSession.options` answer.
pub(crate) fn read(answer: &Value) -> Vec<SessionConfigOption> {
    read_from(answer, false)
}

/// Read from a `modelCatalog` answer, its `current` being what a draft asks for. Nothing is
/// written yet, so an effort asked for can still be taken back.
pub(crate) fn read_draft(answer: &Value) -> Vec<SessionConfigOption> {
    read_from(answer, true)
}

/// Whether `options` stand at no effort Orca names.
pub(crate) fn effort_is_unset(options: &[SessionConfigOption]) -> bool {
    options
        .iter()
        .filter(|option| *option.config_id.0 == *EFFORT)
        .any(|option| match &option.kind {
            SessionConfigKind::Select(select) => *select.current_value.0 == *UNSET_EFFORT,
            _ => false,
        })
}

fn read_from(answer: &Value, draft: bool) -> Vec<SessionConfigOption> {
    let models = &answer["models"];
    let current = &answer["current"];
    let mut options = Vec::new();
    let default = models
        .as_array()
        .into_iter()
        .flatten()
        .find(|model| model["isDefault"] == true);
    let model = current[MODEL]
        .as_str()
        .filter(|model| !model.is_empty())
        .or_else(|| default.and_then(|model| model["id"].as_str()))
        .or_else(|| {
            models
                .as_array()
                .and_then(|models| models.first())
                .and_then(|model| model["id"].as_str())
        });
    if let Some(model) = model {
        options.push(select(
            MODEL,
            "Model",
            model,
            listed_choices(models, "id", "label"),
            SessionConfigOptionCategory::Model,
        ));
        let row = models
            .as_array()
            .into_iter()
            .flatten()
            .find(|row| row["id"] == model);
        let mut efforts = row
            .map(|row| listed_choices(&row["efforts"], "value", "label"))
            .unwrap_or_default();
        let declared = row.and_then(|row| row["defaultEffort"].as_str());
        let effort = current[EFFORT].as_str().or(declared);
        if !efforts.is_empty() {
            if effort.is_none() || (draft && declared.is_none()) {
                let unset = SessionConfigSelectOption::new(UNSET_EFFORT, "Default");
                efforts.insert(0, marked_default(unset));
            }
            options.push(select(
                EFFORT,
                "Effort",
                effort.unwrap_or(UNSET_EFFORT),
                efforts,
                SessionConfigOptionCategory::ThoughtLevel,
            ));
        }
        let offered = answer["fastModeSupport"]["supported"] == true
            && row.is_some_and(|row| row["supportsFastMode"] == true);
        if offered {
            let fast = current[FAST_MODE]
                .as_bool()
                .unwrap_or_else(|| row.is_some_and(|row| row["defaultFastMode"] == true));
            options.push(
                SessionConfigOption::boolean(FAST_MODE, "Fast mode", fast)
                    .category(SessionConfigOptionCategory::ModelConfig),
            );
        }
    }
    if let Some(mode) = current[PERMISSION_MODE].as_str() {
        let permission_modes = MODES
            .iter()
            .map(|(value, label, description)| choice(value, label, Some(description)))
            .collect();
        options.push(select(
            PERMISSION_MODE,
            "Permissions",
            mode,
            permission_modes,
            SessionConfigOptionCategory::Mode,
        ));
    }
    if let Some(model) = selected_model(&options) {
        mark_recommended(&mut options, &model);
    }
    options
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn answer() -> Value {
        json!({
            "models": [
                {"id": "sonnet", "label": "Sonnet", "isDefault": true, "defaultEffort": "medium",
                 "efforts": [{"value": "low", "label": "Low"}, {"value": "medium", "label": "Medium"},
                    {"value": "high", "label": "High"}]},
                {"id": "opus", "label": "Opus", "isDefault": false, "efforts": []},
            ],
            "current": {"model": "sonnet", "effort": "high", "permissionMode": "accept-edits"},
        })
    }

    fn by_id(options: &[SessionConfigOption]) -> Value {
        let options = serde_json::to_value(options).expect("serialises");
        options
            .as_array()
            .expect("options")
            .iter()
            .map(|option| {
                (
                    option["configId"].as_str().expect("an id").to_string(),
                    option.clone(),
                )
            })
            .collect::<serde_json::Map<_, _>>()
            .into()
    }

    #[test]
    fn a_chat_serves_its_model_effort_and_permission_mode() {
        let options = by_id(&read(&answer()));
        assert_eq!(options["model"]["currentValue"], "sonnet");
        assert_eq!(options["model"]["category"], "model");
        assert_eq!(options["model"]["options"][1]["value"], "opus");
        assert_eq!(options["effort"]["currentValue"], "high");
        assert_eq!(options["effort"]["category"], "thought_level");
        assert_eq!(options["permissionMode"]["currentValue"], "accept-edits");
        let modes: Vec<&str> = options["permissionMode"]["options"]
            .as_array()
            .expect("modes")
            .iter()
            .map(|mode| mode["value"].as_str().expect("a value"))
            .collect();
        assert_eq!(modes, ["ask", "accept-edits", "auto", "full-access"]);
    }

    #[test]
    fn a_catalog_starts_from_its_default_model() {
        let catalog = json!({"origin": "probe", "models": answer()["models"], "fetchedAt": 1});
        let options = by_id(&read(&json!({"models": catalog["models"], "current": {}})));
        assert_eq!(options["model"]["currentValue"], "sonnet");
        assert_eq!(options["effort"]["currentValue"], "medium");
        assert!(options.get("permissionMode").is_none());
    }

    #[test]
    fn a_model_without_efforts_has_no_effort_option() {
        let mut answer = answer();
        answer["current"] = json!({"model": "opus"});
        let options = by_id(&read(&answer));
        assert!(options.get("effort").is_none());
    }
}
