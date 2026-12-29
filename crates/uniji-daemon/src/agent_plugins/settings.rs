//! A plugin's settings: what its `plugin.json` offers, and what a person set in `config.toml`.
//! No message here repeats a value, which may be a secret written by mistake.

use std::collections::BTreeMap;

use serde::Deserialize;
use serde_json::{Map, Value};

use super::Hold;

/// One setting a plugin offers.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Setting {
    #[serde(rename = "type")]
    kind: Kind,
    title: String,
    description: String,
    #[serde(default)]
    required: bool,
    default: Option<Value>,
    #[serde(default)]
    multiple: bool,
    options: Option<Vec<String>>,
    #[serde(default)]
    sensitive: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Kind {
    String,
    Number,
    Boolean,
}

/// The settings that have a value, by name.
#[derive(Clone, Default, PartialEq)]
pub(super) struct Values(Map<String, Value>);

/// Names the settings alone.
impl std::fmt::Debug for Values {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_set().entries(self.0.keys()).finish()
    }
}

impl Values {
    /// The one object `UNIJI_PLUGIN_SETTINGS` holds.
    pub(super) fn json(&self) -> String {
        Value::Object(self.0.clone()).to_string()
    }
}

/// What a person wrote in `config.toml`, and the secrets it names, read once.
#[derive(Clone, Default)]
pub(super) struct Given {
    tables: BTreeMap<String, toml::Value>,
    secrets: BTreeMap<String, String>,
}

/// Names the plugins alone.
impl std::fmt::Debug for Given {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_set().entries(self.tables.keys()).finish()
    }
}

impl Given {
    pub(super) fn read(
        tables: BTreeMap<String, toml::Value>,
        secrets: &uniji_config::SecretStore,
    ) -> Self {
        let secrets = if tables.is_empty() {
            BTreeMap::new()
        } else {
            secrets.all().unwrap_or_else(|error| {
                tracing::warn!("no plugin's setting is given a secret: {error}");
                BTreeMap::new()
            })
        };
        Self { tables, secrets }
    }

    /// The folders of the plugins that are given any.
    pub(super) fn folders(&self) -> impl Iterator<Item = &str> {
        self.tables.keys().map(String::as_str)
    }

    /// The values of the settings `offered` by the plugin in `folder`, defaults included.
    pub(super) fn settle(
        &self,
        folder: &str,
        offered: &BTreeMap<String, Setting>,
    ) -> Result<Values, Hold> {
        let disabled = |why: String| Hold::Disabled(why);
        let none = toml::Table::new();
        let given = match self.tables.get(folder) {
            None => &none,
            Some(toml::Value::Table(given)) => given,
            Some(_) => return Err(disabled("its `settings` are not a table".into())),
        };
        if let Some(name) = given.keys().find(|name| !offered.contains_key(*name)) {
            return Err(disabled(format!("it has no setting `{name}`")));
        }
        let mut values = Map::new();
        let mut unfilled = None;
        for (name, setting) in offered {
            let value = match given.get(name) {
                Some(given) => setting
                    .value(given, &self.secrets)
                    .map_err(|why| disabled(format!("its setting `{name}` {why}")))?,
                None => setting.default.clone(),
            };
            match value {
                Some(value) => {
                    values.insert(name.clone(), value);
                }
                None if setting.required || given.contains_key(name) => {
                    unfilled.get_or_insert(name);
                }
                None => {}
            }
        }
        match unfilled {
            Some(name) => Err(Hold::Setting(name.clone())),
            None => Ok(Values(values)),
        }
    }
}

impl Setting {
    /// Checks what a plugin says of a setting it calls `name`.
    pub(super) fn check(&self, name: &str) -> Result<(), String> {
        let is_name = !name.is_empty()
            && name
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-');
        if !is_name {
            return Err("is not named in lower case, digits and hyphens".into());
        }
        if self.title.trim().is_empty() || self.description.trim().is_empty() {
            return Err("has an empty `title` or `description`".into());
        }
        let only_on_text = self.multiple || self.sensitive || self.options.is_some();
        if self.kind != Kind::String && only_on_text {
            return Err("has a member that only a `string` takes".into());
        }
        if self.required && self.default.is_some() {
            return Err("is `required` and has a `default`".into());
        }
        match &self.default {
            Some(default) if !self.takes(default) => Err("has a `default` it does not take".into()),
            _ => Ok(()),
        }
    }

    fn takes(&self, value: &Value) -> bool {
        let is_offered = |text: &str| {
            let options = self.options.as_ref();
            options.is_none_or(|options| options.iter().any(|option| option == text))
        };
        match (self.kind, value) {
            (Kind::String, Value::Array(each)) if self.multiple => {
                each.iter().all(|one| one.as_str().is_some_and(is_offered))
            }
            (Kind::String, Value::String(text)) => !self.multiple && is_offered(text),
            (Kind::Number, Value::Number(_)) | (Kind::Boolean, Value::Bool(_)) => true,
            _ => false,
        }
    }

    /// What `given` stands for; `None` when it names a secret that is not kept.
    fn value(
        &self,
        given: &toml::Value,
        secrets: &BTreeMap<String, String>,
    ) -> Result<Option<Value>, String> {
        let value = if self.sensitive {
            match given {
                toml::Value::Array(each) if self.multiple => each
                    .iter()
                    .map(|one| secret(one, secrets))
                    .collect::<Result<Option<Vec<_>>, _>>()?
                    .map(Value::Array),
                one => secret(one, secrets)?,
            }
        } else {
            plain(given)
                .map(Some)
                .ok_or_else(|| format!("takes {}", self.taken()))?
        };
        match value {
            Some(value) if !self.takes(&value) => Err(format!("takes {}", self.taken())),
            value => Ok(value),
        }
    }

    /// What a person may give, in words.
    fn taken(&self) -> String {
        let one = match (self.kind, &self.options) {
            (Kind::Number, _) => return "a number".into(),
            (Kind::Boolean, _) => return "`true` or `false`".into(),
            (Kind::String, None) if self.multiple => return "a list of strings".into(),
            (Kind::String, None) => return "a string".into(),
            (Kind::String, Some(options)) => options.join(", "),
        };
        if self.multiple {
            format!("a list of any of {one}")
        } else {
            format!("one of {one}")
        }
    }
}

fn secret(
    given: &toml::Value,
    secrets: &BTreeMap<String, String>,
) -> Result<Option<Value>, String> {
    let named = given
        .as_table()
        .filter(|table| table.len() == 1)
        .and_then(|table| table.get("secret")?.as_str());
    let name = named.ok_or(
        "is a secret, and is given as `{ secret = \"<name>\" }`, kept by \
         `uniji tool secret set <name>`",
    )?;
    Ok(secrets.get(name).cloned().map(Value::String))
}

fn plain(given: &toml::Value) -> Option<Value> {
    Some(match given {
        toml::Value::String(text) => text.clone().into(),
        toml::Value::Integer(number) => (*number).into(),
        toml::Value::Float(number) => serde_json::Number::from_f64(*number)?.into(),
        toml::Value::Boolean(on) => (*on).into(),
        toml::Value::Array(each) => each.iter().map(plain).collect::<Option<Vec<_>>>()?.into(),
        toml::Value::Table(_) | toml::Value::Datetime(_) => return None,
    })
}
