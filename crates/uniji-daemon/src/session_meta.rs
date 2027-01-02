//! The `_meta` each adapter's `session/new` carries, as `config.toml` declares
//! it under `[agents.<id>.session-meta]`, with `[agents.<id>.unattended.session-meta]`
//! merged over it for an unattended session.
//!
//! Forwarded unread: the adapter's own docs are the reference for what it
//! reads, and Uniji keeps no mapping of its own.

use std::collections::HashMap;
use std::path::Path;

use anyhow::Context as _;
use serde_json::{Map, Value, json};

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

/// The `_meta` that starts claude-agent-acp without a tool: of what `declared` says, only what
/// decides the account and the program, then no built-in tool, no MCP server of the person's
/// own, and none of their instructions, hooks or output style. A settings file is read here, from
/// `cwd` as the agent would, since only a table can have its hooks turned off.
/// <https://code.claude.com/docs/en/agent-sdk/typescript#options>
///
/// # Errors
///
/// Fails when the declared settings are a file that does not read as a JSON object.
pub(crate) async fn toolless(
    declared: Option<Map<String, Value>>,
    cwd: &Path,
) -> anyhow::Result<Map<String, Value>> {
    const KEPT: [&str; 5] = [
        "env",
        "managedSettings",
        "pathToClaudeCodeExecutable",
        "settingSources",
        "settings",
    ];
    let declared = declared.map(Value::Object).unwrap_or_default();
    let mut options: Map<String, Value> = declared
        .pointer("/claudeCode/options")
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
        .filter(|(name, _)| KEPT.contains(&name.as_str()))
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect();
    if let Some(Value::String(settings)) = options.get("settings") {
        let settings = settings_in(settings, cwd).await?;
        options.insert("settings".into(), Value::Object(settings));
    }
    let bare = json!({
        "tools": [],
        "strictMcpConfig": true,
        "env": {
            "CLAUDE_CODE_DISABLE_CLAUDE_MDS": "1",
            "CLAUDE_CODE_DISABLE_AUTO_MEMORY": "1",
        },
        "settings": {"disableAllHooks": true, "outputStyle": "default"},
    });
    if let Some(bare) = bare.as_object() {
        merge(&mut options, bare);
    }
    let mut meta = Map::new();
    meta.insert("claudeCode".into(), json!({"options": options}));
    Ok(meta)
}

/// Settings given as text: a JSON object, or the path of a file that holds one.
async fn settings_in(given: &str, cwd: &Path) -> anyhow::Result<Map<String, Value>> {
    if given.trim_start().starts_with('{') {
        return serde_json::from_str(given).context("reading the agent's inline settings");
    }
    let path = cwd.join(given);
    let reading = || format!("reading the agent's settings in {}", path.display());
    let text = tokio::fs::read_to_string(&path)
        .await
        .with_context(reading)?;
    serde_json::from_str(&text).with_context(reading)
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

    fn meta(base: Value, unattended: Value) -> SessionMeta {
        SessionMeta::from_declared(
            [("claude".to_string(), base)],
            [("claude".to_string(), unattended)],
        )
    }

    fn read(meta: &SessionMeta, unattended: bool) -> Option<Value> {
        meta.for_adapter("claude", unattended).map(Value::Object)
    }

    #[tokio::test]
    async fn a_toolless_start_keeps_the_account_and_drops_every_other_option() {
        let declared = json!({
            "claudeCode": {"options": {
                "env": {"CLAUDE_CONFIG_DIR": "/work", "CLAUDE_CODE_DISABLE_CLAUDE_MDS": "0"},
                "settings": {"apiKeyHelper": "key", "disableAllHooks": false},
                "tools": ["Bash"],
                "allowedTools": ["Bash"],
                "mcpServers": {"notes": {"command": "notes"}},
                "extraArgs": {"tools": "Bash"},
            }},
            "disableBuiltInTools": false,
        });
        let meta = toolless(declared.as_object().cloned(), Path::new("/"))
            .await
            .expect("reads");
        assert_eq!(
            Value::Object(meta),
            json!({"claudeCode": {"options": {
                "tools": [],
                "strictMcpConfig": true,
                "env": {
                    "CLAUDE_CONFIG_DIR": "/work",
                    "CLAUDE_CODE_DISABLE_CLAUDE_MDS": "1",
                    "CLAUDE_CODE_DISABLE_AUTO_MEMORY": "1",
                },
                "settings": {
                    "apiKeyHelper": "key", "disableAllHooks": true, "outputStyle": "default",
                },
            }}})
        );
    }

    #[tokio::test]
    async fn a_toolless_start_turns_off_the_hooks_of_a_settings_file() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let settings = r#"{"apiKeyHelper": "key", "hooks": {"Stop": []}}"#;
        std::fs::write(dir.path().join("settings.json"), settings).expect("writes");
        for given in ["settings.json", settings] {
            let declared = json!({"claudeCode": {"options": {"settings": given}}});
            let meta = toolless(declared.as_object().cloned(), dir.path())
                .await
                .expect("reads");
            let kept = &meta["claudeCode"]["options"]["settings"];
            assert_eq!(kept["apiKeyHelper"], "key");
            assert_eq!(kept["disableAllHooks"], true);
        }

        let gone = json!({"claudeCode": {"options": {"settings": "gone.json"}}});
        let refused = toolless(gone.as_object().cloned(), dir.path()).await;
        assert!(refused.is_err());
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
