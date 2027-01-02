//! The keys `config.toml` accepts, read back out of [`UserConfig`]'s own schema.
//!
//! Nothing here lists a key: the list is whatever the structs declare, the text
//! is their doc comments and the reader is each field's `x-read-by`. A key
//! added without either shows up empty, which `every_key_carries_a_doc` and
//! `every_key_names_its_reader` turn into failing tests.

use serde_json::Value;

use crate::UserConfig;

/// What a map of tables is keyed by in a key's path, as `adapters.<id>`.
const ENTRY: &str = "<id>";

/// One key of `config.toml`, named by its dotted path (`adapters.<id>.command`).
/// A table is listed too, with `kind` `"table"` and no reader.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigKey {
    /// The dotted path, with `<id>` for a table's entries.
    pub name: String,
    /// The value's type, or the values an enumerated key accepts.
    pub kind: String,
    /// Whether the file must set it.
    pub required: bool,
    /// The value it takes when unset, as JSON.
    pub default: Option<String>,
    /// How `config docs` words a default that is not a value, as "the daemon's working directory".
    pub default_text: Option<String>,
    /// Whether the key can go without notice.
    pub experimental: bool,
    /// Which side reads it: `daemon`, `client` or both.
    pub read_by: Option<String>,
    /// What the key does, from its doc comment.
    pub doc: String,
}

impl ConfigKey {
    /// Whether the key is a table rather than a value.
    #[must_use]
    pub fn is_table(&self) -> bool {
        self.kind == "table"
    }
}

/// Every key, tables followed by their fields, in schema order.
#[must_use]
pub fn config_keys() -> Vec<ConfigKey> {
    let schema = Value::from(schemars::schema_for!(UserConfig));
    let mut keys = Vec::new();
    collect(&schema, &schema, "", &mut keys);
    keys
}

/// A table's own fields come before its sub-tables, so `config docs` never prints a
/// field under a sub-table's heading.
fn collect(root: &Value, schema: &Value, prefix: &str, keys: &mut Vec<ConfigKey>) {
    let Some(properties) = schema.get("properties").and_then(Value::as_object) else {
        return;
    };
    let required = schema
        .get("required")
        .and_then(Value::as_array)
        .map_or(&[][..], Vec::as_slice);
    let mut tables = Vec::new();
    for (name, property) in properties {
        let path = if prefix.is_empty() {
            name.clone()
        } else {
            format!("{prefix}.{name}")
        };
        let target = resolve(root, property);
        let entry = target
            .get("additionalProperties")
            .map(|entry| resolve(root, entry))
            .filter(|entry| entry.get("properties").is_some());
        if let Some(entry) = entry {
            let placeholder = property
                .get("x-entry")
                .and_then(Value::as_str)
                .map_or(ENTRY.to_string(), |name| format!("<{name}>"));
            tables.push((
                format!("{path}.{placeholder}"),
                text(entry, "description"),
                entry,
            ));
            if target.get("properties").is_none() {
                continue;
            }
        }
        if target.get("properties").is_some() {
            tables.push((path, text(property, "description"), target));
            continue;
        }
        let items = property.get("items").map(|items| resolve(root, items));
        keys.push(ConfigKey {
            name: path,
            kind: kind_of(property, target, items),
            required: required.iter().any(|entry| entry == name),
            default: property
                .get("default")
                .filter(|default| !default.is_null())
                .map(Value::to_string),
            default_text: property
                .get("x-default-text")
                .and_then(Value::as_str)
                .map(str::to_string),
            experimental: property.get("x-experimental") == Some(&Value::Bool(true)),
            read_by: property
                .get("x-read-by")
                .and_then(Value::as_str)
                .map(str::to_string),
            doc: text(property, "description"),
        });
    }
    for (path, doc, schema) in tables {
        keys.push(table(&path, doc));
        collect(root, schema, &path, keys);
    }
}

fn table(path: &str, doc: String) -> ConfigKey {
    ConfigKey {
        name: path.to_string(),
        kind: "table".into(),
        required: false,
        default: None,
        default_text: None,
        experimental: false,
        read_by: None,
        doc,
    }
}

fn text(schema: &Value, field: &str) -> String {
    schema
        .get(field)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}

/// Follows a `$ref`, and an optional table's `anyOf: [<ref>, null]` to its table.
fn resolve<'a>(root: &'a Value, schema: &'a Value) -> &'a Value {
    let schema = schema
        .get("anyOf")
        .and_then(Value::as_array)
        .and_then(|variants| {
            variants
                .iter()
                .find(|variant| variant.get("type") != Some(&Value::from("null")))
        })
        .unwrap_or(schema);
    schema
        .get("$ref")
        .and_then(Value::as_str)
        .and_then(|reference| reference.strip_prefix("#/"))
        .and_then(|pointer| root.pointer(&format!("/{pointer}")))
        .unwrap_or(schema)
}

fn kind_of(property: &Value, target: &Value, items: Option<&Value>) -> String {
    if let Some(kind) = property.get("x-kind").and_then(Value::as_str) {
        return kind.to_string();
    }
    if let Some(values) = target.get("enum").and_then(Value::as_array) {
        let values: Vec<_> = values.iter().filter_map(Value::as_str).collect();
        return values.join(", ");
    }
    if let Some(variants) = target.get("oneOf").and_then(Value::as_array) {
        let values: Vec<_> = variants
            .iter()
            .filter_map(|variant| variant.get("const").and_then(Value::as_str))
            .collect();
        if !values.is_empty() {
            return values.join(", ");
        }
    }
    let named = match property.get("type").or_else(|| target.get("type")) {
        Some(Value::String(kind)) => vec![kind.as_str()],
        Some(Value::Array(kinds)) => kinds.iter().filter_map(Value::as_str).collect(),
        _ => Vec::new(),
    };
    let kind = named
        .into_iter()
        .find(|kind| *kind != "null")
        .unwrap_or("value");
    match (kind, items) {
        ("array", Some(items)) => match items.get("type").and_then(Value::as_str) {
            Some(item) => format!("array of {item}s"),
            None => "array".into(),
        },
        ("object", _) if target.pointer("/additionalProperties/type") == Some(&"string".into()) => {
            "table of strings".into()
        }
        ("object", _) => match entry_kinds(target) {
            Some(kinds) => format!("table of {kinds}"),
            None => kind.into(),
        },
        (kind, _) => kind.into(),
    }
}

/// The forms a table's values take when they take several, a table form spelled by its
/// keys: `strings or { secret }`.
fn entry_kinds(table: &Value) -> Option<String> {
    let forms = table.pointer("/additionalProperties/anyOf")?.as_array()?;
    let kinds: Vec<_> = forms
        .iter()
        .filter_map(
            |form| match form.get("properties").and_then(Value::as_object) {
                Some(keys) => {
                    let keys: Vec<_> = keys.keys().map(String::as_str).collect();
                    Some(format!("{{ {} }}", keys.join(", ")))
                }
                None => Some(format!("{}s", form.get("type")?.as_str()?)),
            },
        )
        .collect();
    Some(kinds.join(" or "))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(name: &str) -> ConfigKey {
        config_keys()
            .into_iter()
            .find(|key| key.name == name)
            .unwrap_or_else(|| panic!("no key {name}"))
    }

    #[test]
    fn every_key_carries_a_doc() {
        let undocumented: Vec<_> = config_keys()
            .into_iter()
            .filter(|key| key.doc.trim().is_empty())
            .map(|key| key.name)
            .collect();
        assert!(
            undocumented.is_empty(),
            "no doc comment on: {undocumented:?}"
        );
    }

    #[test]
    fn every_key_names_its_reader() {
        let unread: Vec<_> = config_keys()
            .into_iter()
            .filter(|key| !key.is_table() && key.read_by.is_none())
            .map(|key| key.name)
            .collect();
        assert!(unread.is_empty(), "no x-read-by on: {unread:?}");
    }

    #[test]
    fn the_list_is_every_key_the_file_accepts() {
        let mut names: Vec<_> = config_keys().into_iter().map(|key| key.name).collect();
        names.sort();
        assert_eq!(
            names,
            [
                "agents.<id>",
                "agents.<id>.claude-agent-acp",
                "agents.<id>.claude-agent-acp.force-prompt-suggestions",
                "agents.<id>.command",
                "agents.<id>.description",
                "agents.<id>.name",
                "agents.<id>.session-meta",
                "agents.<id>.unattended",
                "agents.<id>.unattended.session-meta",
                "explain",
                "explain.agent",
                "explain.model",
                "files",
                "files.roots",
                "hooks",
                "listener",
                "listener.address",
                "opentunnel",
                "opentunnel.on",
                "opentunnel.server",
                "plugins",
                "plugins.<folder>",
                "plugins.<folder>.settings",
                "plugins.folder",
                "redaction",
                "redaction.agent-stderr",
                "servers.<id>",
                "servers.<id>.address",
                "servers.<id>.kind",
                "servers.<id>.name",
                "servers.<id>.off",
                "servers.<id>.relay",
                "servers.<id>.ssh",
                "servers.<id>.ssh.command",
                "servers.<id>.ssh.instance",
                "sessions",
                "sessions.agent",
                "sessions.auto-title",
                "sessions.directories",
                "sessions.server",
                "terminal",
                "terminal.glyphs",
                "terminal.notifications",
                "terminal.session-list",
                "tools.<server>",
                "tools.<server>.command",
                "tools.<server>.env",
                "tools.<server>.headers",
                "tools.<server>.off",
                "tools.<server>.url",
                "worktrees",
                "worktrees.exclude-from-backups",
                "worktrees.idle-process-grace-minutes",
            ]
        );
    }

    #[test]
    fn types_defaults_and_readers_come_from_the_struct() {
        let roots = key("files.roots");
        assert_eq!(roots.kind, "array of strings");
        assert_eq!(roots.default.as_deref(), Some("[]"));
        assert_eq!(
            roots.default_text.as_deref(),
            Some("the daemon's working directory")
        );
        assert_eq!(roots.read_by.as_deref(), Some("daemon"));
        let directories = key("sessions.directories");
        assert_eq!(directories.kind, "array of strings");
        assert_eq!(directories.default.as_deref(), Some("[]"));
        assert_eq!(directories.read_by.as_deref(), Some("daemon"));
        let backups = key("worktrees.exclude-from-backups");
        assert_eq!(backups.kind, "boolean");
        assert_eq!(backups.default.as_deref(), Some("false"));
        let redaction = key("redaction.agent-stderr");
        assert_eq!(redaction.kind, "boolean");
        assert_eq!(redaction.default.as_deref(), Some("true"));
        assert_eq!(redaction.read_by.as_deref(), Some("daemon"));
        let adapter = key("sessions.agent");
        assert_eq!(adapter.kind, "string");
        assert_eq!(adapter.default, None);
        assert_eq!(adapter.read_by.as_deref(), Some("daemon, client"));
        assert_eq!(
            key("agents.<id>.command").read_by.as_deref(),
            Some("daemon, client")
        );
        assert_eq!(key("listener.address").read_by.as_deref(), Some("daemon"));
        assert!(key("agents.<id>").is_table());
        let force = key("agents.<id>.claude-agent-acp.force-prompt-suggestions");
        assert_eq!(force.default.as_deref(), Some("true"));
        assert!(!force.experimental);
        assert!(key("servers.<id>.ssh").is_table());
    }

    #[test]
    fn a_declared_servers_env_and_headers_are_tables_of_strings_or_secrets() {
        for name in ["tools.<server>.env", "tools.<server>.headers"] {
            let key = key(name);
            assert_eq!(key.kind, "table of strings or { secret }", "{name}");
            assert!(!key.is_table(), "{name}");
            assert_eq!(key.read_by.as_deref(), Some("daemon"), "{name}");
        }
        assert_eq!(key("tools.<server>.command").kind, "string");
    }

    #[test]
    fn a_tables_own_fields_come_before_its_sub_tables() {
        let names: Vec<_> = config_keys().into_iter().map(|key| key.name).collect();
        let at = |name: &str| names.iter().position(|key| key == name).expect(name);
        assert!(at("servers.<id>.off") < at("servers.<id>.ssh"));
        assert!(at("agents.<id>.session-meta") < at("agents.<id>.unattended"));
    }

    #[test]
    fn only_an_adapters_command_and_a_backends_kind_are_always_required() {
        let mut required: Vec<_> = config_keys()
            .into_iter()
            .filter(|key| key.required)
            .map(|key| key.name)
            .collect();
        required.sort();
        assert_eq!(required, ["agents.<id>.command", "servers.<id>.kind"]);
    }

    #[test]
    fn the_backends_table_says_in_one_line_it_is_not_the_daemons() {
        let table = key("servers.<id>");
        assert!(table.is_table());
        assert_eq!(
            table.doc.replace('\n', " "),
            "The servers this machine's clients connect to, and the daemon for one it relays, not what its own daemon runs: that is `[agents]`."
        );
    }

    #[test]
    fn the_daemon_reads_the_keys_of_a_server_it_may_relay() {
        assert_eq!(key("servers.<id>.kind").kind, "string");
        assert_eq!(key("servers.<id>.off").default.as_deref(), Some("false"));
        for name in ["kind", "address", "name", "off", "relay"] {
            let read_by = key(&format!("servers.<id>.{name}")).read_by;
            assert_eq!(read_by.as_deref(), Some("daemon, client"), "{name}");
        }
        for name in [
            "sessions.server",
            "servers.<id>.ssh.command",
            "servers.<id>.ssh.instance",
        ] {
            assert_eq!(key(name).read_by.as_deref(), Some("client"), "{name}");
        }
    }

    #[test]
    fn the_terminal_glyphs_take_three_values_and_default_to_auto() {
        assert!(key("terminal").is_table());
        let glyphs = key("terminal.glyphs");
        assert_eq!(glyphs.kind, "plain, extended, auto");
        assert_eq!(glyphs.default.as_deref(), Some("\"auto\""));
        assert_eq!(glyphs.read_by.as_deref(), Some("client"));
    }

    #[test]
    fn the_terminal_notifications_take_three_values_and_default_to_all() {
        let notifications = key("terminal.notifications");
        assert_eq!(notifications.kind, "off, bell, all");
        assert_eq!(notifications.default.as_deref(), Some("\"all\""));
        assert_eq!(notifications.read_by.as_deref(), Some("client"));
    }

    #[test]
    fn the_terminal_session_list_takes_two_values_and_defaults_to_drawer() {
        let list = key("terminal.session-list");
        assert_eq!(list.kind, "drawer, pinned");
        assert_eq!(list.default.as_deref(), Some("\"drawer\""));
        assert_eq!(list.read_by.as_deref(), Some("client"));
    }
}
