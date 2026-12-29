//! Writing and removing one `[servers.<id>]` in `config.toml`, keeping every other byte.

use std::path::Path;

use anyhow::{Context, Result};
use toml_edit::{DocumentMut, Item, TableLike, value};

use uniji_config::{BackendKind, UserConfig};

use crate::adapter::config_edit::table_at;

pub(crate) struct NewBackend<'a> {
    pub(crate) id: &'a str,
    pub(crate) kind: &'a BackendKind,
    pub(crate) address: &'a str,
    pub(crate) name: Option<&'a str>,
    pub(crate) username: Option<&'a str>,
    pub(crate) command: Option<&'a str>,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Removed {
    pub(crate) table: bool,
    /// `sessions.server` named it, and goes with it.
    pub(crate) default: bool,
}

fn document(source: &str, path: &Path) -> Result<DocumentMut> {
    source
        .parse()
        .with_context(|| format!("{} is not valid TOML", path.display()))
}

fn checked(written: String, path: &Path) -> Result<String> {
    UserConfig::parse(&written, path)
        .context("the file would be refused after the change, so nothing was written")?;
    Ok(written)
}

/// Adds the table; the caller has already checked the file declares none under this id.
pub(crate) fn insert_backend(
    source: &str,
    backend: &NewBackend<'_>,
    path: &Path,
) -> Result<String> {
    let shown = path.display().to_string();
    let mut document = document(source, path)?;
    let (backends, inline) = table_at(document.as_table_mut(), false, "servers", &shown)?;
    let (table, inline) = table_at(backends, inline, backend.id, &shown)?;
    table.insert("kind", value(backend.kind.as_str()));
    if !backend.address.is_empty() {
        table.insert("address", value(backend.address));
    }
    if let Some(name) = backend.name {
        table.insert("name", value(name));
    }
    for (kind, key, text) in [
        (backend.kind, "username", backend.username),
        (&BackendKind::SSH, "command", backend.command),
    ] {
        if let Some(text) = text {
            let (own, _) = table_at(table, inline, kind.as_str(), &shown)?;
            own.insert(key, value(text));
        }
    }
    checked(document.to_string(), path)
}

/// Sets `relay` on a backend the file already declares.
pub(crate) fn set_relay(source: &str, id: &str, relay: bool, path: &Path) -> Result<String> {
    let shown = path.display().to_string();
    let mut document = document(source, path)?;
    let (backends, inline) = table_at(document.as_table_mut(), false, "servers", &shown)?;
    let (table, _) = table_at(backends, inline, id, &shown)?;
    table.insert("relay", value(relay));
    checked(document.to_string(), path)
}

/// Sets `key` in `[servers.<id>.<kind>]` of a backend the file already declares.
pub(crate) fn set_kind_key(
    source: &str,
    id: &str,
    kind: &BackendKind,
    key: &str,
    text: &str,
    path: &Path,
) -> Result<String> {
    let shown = path.display().to_string();
    let mut document = document(source, path)?;
    let (backends, inline) = table_at(document.as_table_mut(), false, "servers", &shown)?;
    let (table, inline) = table_at(backends, inline, id, &shown)?;
    let (own, _) = table_at(table, inline, kind.as_str(), &shown)?;
    own.insert(key, value(text));
    checked(document.to_string(), path)
}

pub(crate) fn remove_backend(source: &str, id: &str, path: &Path) -> Result<(String, Removed)> {
    let mut document = document(source, path)?;
    let root = document.as_table_mut();
    let table = root
        .get_mut("servers")
        .and_then(Item::as_table_like_mut)
        .is_some_and(|backends| backends.remove(id).is_some());
    if root
        .get("servers")
        .and_then(Item::as_table_like)
        .is_some_and(TableLike::is_empty)
    {
        root.remove("servers");
    }
    let sessions = root.get_mut("sessions").and_then(Item::as_table_like_mut);
    let default = sessions.is_some_and(|sessions| {
        let named = sessions.get("server").and_then(Item::as_str) == Some(id);
        if named {
            sessions.remove("server");
        }
        named
    });
    let written = checked(document.to_string(), path)?;
    Ok((written, Removed { table, default }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn path() -> &'static Path {
        Path::new("/tmp/config.toml")
    }

    static UNIJI: BackendKind = BackendKind::UNIJI;

    fn work() -> NewBackend<'static> {
        NewBackend {
            id: "work",
            kind: &UNIJI,
            address: "wss://work.example.ts.net",
            name: None,
            username: None,
            command: None,
        }
    }

    #[test]
    fn an_insert_keeps_every_other_byte() {
        let source =
            "# mine\n[sessions]\nagent = \"a\"\n\n[agents.a]\n# keep me\ncommand = \"x\"\n";
        let written = insert_backend(source, &work(), path()).expect("inserts");
        assert!(written.starts_with(source), "{written}");
        assert!(
            written.ends_with(
                "[servers.work]\nkind = \"uniji\"\naddress = \"wss://work.example.ts.net\"\n"
            ),
            "{written}"
        );
        let config = UserConfig::parse(&written, path()).expect("parses");
        assert_eq!(config.backends["work"].kind, BackendKind::UNIJI);
        assert_eq!(config.sessions.backend, None);
    }

    #[test]
    fn an_insert_writes_a_name_and_username_only_when_given() {
        let written = insert_backend(
            "",
            &NewBackend {
                id: "dash",
                kind: &BackendKind::named("dashboard"),
                address: "https://dash",
                name: Some("Dashboard"),
                username: Some("operator"),
                command: None,
            },
            path(),
        )
        .expect("inserts");
        let config = UserConfig::parse(&written, path()).expect("parses");
        assert_eq!(config.backends["dash"].name.as_deref(), Some("Dashboard"));
        assert_eq!(config.backends["dash"].username(), Some("operator"));
        assert!(!written.contains("[servers]\n"), "{written}");
    }

    #[test]
    fn a_username_joins_a_declared_table_in_place() {
        let source = "# mine\n[servers.dash]\nkind = \"dashboard\"\naddress = \"dash\"\n\n[servers.work]\nkind = \"uniji\"\naddress = \"wss://t\"\n";
        let kind = BackendKind::named("dashboard");
        let set_username = |text| set_kind_key(source, "dash", &kind, "username", text, path());
        let written = set_username("op").expect("sets");
        assert!(written.starts_with("# mine\n[servers.dash]\n"), "{written}");
        let config = UserConfig::parse(&written, path()).expect("parses");
        assert_eq!(config.backends["dash"].username(), Some("op"));
        assert_eq!(config.backends["work"].username(), None);
        assert!(set_username(" ").is_err());
    }

    #[test]
    fn a_removal_takes_the_table_and_a_default_naming_it() {
        let source = "# mine\n[sessions]\nagent = \"a\"\nserver = \"work\"\n\n[agents.a]\ncommand = \"x\"\n\n[servers.work]\nkind = \"uniji\"\naddress = \"wss://t\"\n\n[servers.desk]\nkind = \"other\"\naddress = \"desk\"\n";
        let (written, removed) = remove_backend(source, "work", path()).expect("removes");
        assert_eq!(
            removed,
            Removed {
                table: true,
                default: true
            }
        );
        let config = UserConfig::parse(&written, path()).expect("parses");
        assert!(!config.backends.contains_key("work"));
        assert!(config.backends.contains_key("desk"));
        assert_eq!(config.sessions.backend, None);
        assert_eq!(config.sessions.adapter.as_deref(), Some("a"));
        assert!(written.starts_with("# mine\n"), "{written}");
    }

    #[test]
    fn removing_the_last_backend_leaves_no_empty_table_and_another_default_stays() {
        let source = "[sessions]\nserver = \"desk\"\n\n[servers.work]\nkind = \"uniji\"\naddress = \"wss://t\"\n";
        let (written, removed) = remove_backend(source, "work", path()).expect("removes");
        assert_eq!(
            removed,
            Removed {
                table: true,
                default: false
            }
        );
        assert_eq!(written, "[sessions]\nserver = \"desk\"\n");
    }

    #[test]
    fn removing_what_is_not_declared_changes_nothing() {
        let source = "[sessions]\nagent = \"a\"\n";
        let (written, removed) = remove_backend(source, "work", path()).expect("removes");
        assert_eq!(written, source);
        assert_eq!(
            removed,
            Removed {
                table: false,
                default: false
            }
        );
    }
}
