//! The `_meta` each adapter's `session/new` carries, as `config.toml` declares
//! it under `[agents.<id>.session-meta]`.
//!
//! Forwarded unread: the adapter's own docs are the reference for what it
//! reads, and Uniji keeps no mapping of its own.

use std::collections::HashMap;

use serde_json::{Map, Value};

/// Adapter id → the `_meta` object its `session/new` carries.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SessionMeta(HashMap<String, Map<String, Value>>);

impl SessionMeta {
    /// Keeps each declared object; anything else is logged and dropped, so the
    /// adapter still starts sessions, only without the passthrough.
    #[must_use]
    pub fn from_declared(declared: impl IntoIterator<Item = (String, Value)>) -> Self {
        let mut kept = HashMap::new();
        for (adapter, value) in declared {
            match value {
                Value::Object(meta) => {
                    kept.insert(adapter, meta);
                }
                other => tracing::warn!(
                    %adapter,
                    value = %other,
                    "ignoring session-meta: it must be a table, so session/new is sent without it"
                ),
            }
        }
        Self(kept)
    }

    /// What `adapter`'s `session/new` carries; `None` when nothing is declared.
    #[must_use]
    pub(crate) fn for_adapter(&self, adapter: &str) -> Option<Map<String, Value>> {
        self.0.get(adapter).cloned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_table_is_kept_and_anything_else_is_dropped() {
        let meta = SessionMeta::from_declared([
            ("claude".to_string(), json!({"claudeCode": {"options": {}}})),
            ("codex".to_string(), json!("not a table")),
        ]);
        assert_eq!(
            meta.for_adapter("claude").map(Value::Object),
            Some(json!({"claudeCode": {"options": {}}}))
        );
        assert_eq!(meta.for_adapter("codex"), None);
        assert_eq!(meta.for_adapter("unknown"), None);
    }
}
