//! The `_meta` each adapter's `session/new` carries, as `config.toml` declares
//! it under `[agents.<id>.session-meta]`, with `[agents.<id>.unattended.session-meta]`
//! merged over it for an unattended session.
//!
//! Forwarded unread: the adapter's own docs are the reference for what it
//! reads, and Uniji keeps no mapping of its own.

use std::collections::HashMap;

use serde_json::{Map, Value};

/// Adapter id → the `_meta` object its `session/new` carries.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SessionMeta {
    base: HashMap<String, Map<String, Value>>,
    unattended: HashMap<String, Map<String, Value>>,
}

impl SessionMeta {
    /// Keeps each declared object; anything else is logged and dropped, so the
    /// adapter still starts sessions, only without the passthrough.
    #[must_use]
    pub fn from_declared(
        base: impl IntoIterator<Item = (String, Value)>,
        unattended: impl IntoIterator<Item = (String, Value)>,
    ) -> Self {
        Self {
            base: tables("session-meta", base),
            unattended: tables("unattended.session-meta", unattended),
        }
    }

    /// [`Self::from_declared`] over what `config` declares.
    #[must_use]
    pub fn from_config(config: &uniji_config::UserConfig) -> Self {
        Self::from_declared(config.session_meta(), config.unattended_session_meta())
    }

    /// What `adapter`'s `session/new` carries; `None` when nothing is declared.
    #[must_use]
    pub(crate) fn for_adapter(
        &self,
        adapter: &str,
        unattended: bool,
    ) -> Option<Map<String, Value>> {
        let base = self.base.get(adapter);
        let Some(over) = unattended.then(|| self.unattended.get(adapter)).flatten() else {
            return base.cloned();
        };
        let mut merged = base.cloned().unwrap_or_default();
        merge(&mut merged, over);
        Some(merged)
    }
}

fn tables(
    key: &str,
    declared: impl IntoIterator<Item = (String, Value)>,
) -> HashMap<String, Map<String, Value>> {
    let mut kept = HashMap::new();
    for (adapter, value) in declared {
        match value {
            Value::Object(meta) => {
                kept.insert(adapter, meta);
            }
            other => tracing::warn!(
                %adapter,
                received = kind(&other),
                "ignoring {key}: it must be a table, so session/new is sent without it"
            ),
        }
    }
    kept
}

/// The value itself is never logged: it may hold credentials.
fn kind(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "a boolean",
        Value::Number(_) => "a number",
        Value::String(_) => "a string",
        Value::Array(_) => "an array",
        Value::Object(_) => "a table",
    }
}

/// Tables merge key by key; anything else in `over` replaces what `base` holds.
fn merge(base: &mut Map<String, Value>, over: &Map<String, Value>) {
    for (key, value) in over {
        match (base.get_mut(key), value) {
            (Some(Value::Object(inner)), Value::Object(over)) => merge(inner, over),
            _ => {
                base.insert(key.clone(), value.clone());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn meta(base: Value, unattended: Value) -> SessionMeta {
        SessionMeta::from_declared(
            [("claude".to_string(), base)],
            [("claude".to_string(), unattended)],
        )
    }

    fn read(meta: &SessionMeta, unattended: bool) -> Option<Value> {
        meta.for_adapter("claude", unattended).map(Value::Object)
    }

    #[test]
    fn a_table_is_kept_and_anything_else_is_dropped() {
        let meta = SessionMeta::from_declared(
            [
                ("claude".to_string(), json!({"claudeCode": {"options": {}}})),
                ("codex".to_string(), json!("not a table")),
            ],
            [("codex".to_string(), json!(1))],
        );
        assert_eq!(
            read(&meta, false),
            Some(json!({"claudeCode": {"options": {}}}))
        );
        assert_eq!(meta.for_adapter("codex", false), None);
        assert_eq!(meta.for_adapter("codex", true), None);
        assert_eq!(meta.for_adapter("unknown", true), None);
    }

    #[test]
    fn unattended_merges_tables_key_by_key_and_replaces_anything_else() {
        let meta = meta(
            json!({
                "claudeCode": {"options": {
                    "env": {"A": "1", "B": "base"},
                    "extraArgs": {"thinking-display": "summarized"},
                    "list": [1, 2],
                }},
                "other": {"kept": true},
            }),
            json!({
                "claudeCode": {"options": {
                    "env": {"B": "unattended", "C": "3"},
                    "list": [3],
                }},
                "other": "replaced",
            }),
        );
        assert_eq!(
            read(&meta, true),
            Some(json!({
                "claudeCode": {"options": {
                    "env": {"A": "1", "B": "unattended", "C": "3"},
                    "extraArgs": {"thinking-display": "summarized"},
                    "list": [3],
                }},
                "other": "replaced",
            }))
        );
    }

    #[test]
    fn an_attended_session_reads_the_base_alone() {
        let meta = meta(json!({"a": {"b": 1}}), json!({"a": {"c": 2}}));
        assert_eq!(read(&meta, false), Some(json!({"a": {"b": 1}})));
    }

    #[test]
    fn unattended_alone_is_sent_without_a_base() {
        let meta =
            SessionMeta::from_declared(Vec::new(), [("claude".to_string(), json!({"a": 1}))]);
        assert_eq!(read(&meta, true), Some(json!({"a": 1})));
        assert_eq!(read(&meta, false), None);
    }
}
