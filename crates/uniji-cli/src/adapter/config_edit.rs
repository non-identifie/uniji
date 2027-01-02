//! Writing one `[agents.<id>]` into `config.toml` without disturbing the rest.

use std::path::Path;

use anyhow::{Context as _, Result};
use toml_edit::{DocumentMut, InlineTable, Item, Table, TableLike, value};

use uniji_config::{UserConfig, UserConfigError};

use super::command::{CommandEdit, replace_where};

pub(crate) struct NewAdapter {
    pub(crate) id: String,
    pub(crate) name: String,
    pub(crate) description: String,
    pub(crate) command: String,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum ConfigEditError {
    #[error("{path} is not valid TOML: {detail}")]
    Malformed { path: String, detail: String },
    #[error("`{key}` in {path} is not a table")]
    NotTable { path: String, key: String },
    #[error("the file would be refused after adding {id:?}, so nothing was written: {source}")]
    Refused {
        id: String,
        #[source]
        source: UserConfigError,
    },
    #[error("nothing was written: {0}")]
    Unparsed(UserConfigError),
    #[error("{path} no longer gives {id:?} the command that was checked, so nothing was written")]
    Changed { path: String, id: String },
    #[error(
        "{path} writes the command of {id:?} in a way that cannot be edited in place; change {from} to {to} there"
    )]
    Uneditable {
        path: String,
        id: String,
        from: String,
        to: String,
    },
}

/// Apply `edit` to the command of `[agents.<id>]`, changing only the text it replaces. The
/// result must read as the same configuration with that one command changed.
pub(crate) fn edit_command(
    source: &str,
    id: &str,
    edit: &CommandEdit,
    path: &Path,
) -> Result<String, ConfigEditError> {
    let shown = path.display().to_string();
    let changed = || ConfigEditError::Changed {
        path: shown.clone(),
        id: id.to_string(),
    };
    let mut expected = UserConfig::parse(source, path).map_err(ConfigEditError::Unparsed)?;
    match expected.adapters.get_mut(id) {
        Some(adapter) if adapter.command == edit.before => {
            adapter.command.clone_from(&edit.after);
        }
        _ => return Err(changed()),
    }
    replace_where(source, &edit.from, &edit.to, |candidate| {
        UserConfig::parse(candidate, path).is_ok_and(|read| read == expected)
    })
    .ok_or(ConfigEditError::Uneditable {
        path: shown.clone(),
        id: id.to_string(),
        from: edit.from.clone(),
        to: edit.to.clone(),
    })
}

/// Fill the `[agents.<id>]` table, creating it if absent, and name it in
/// `sessions.agent` when the file names no adapter there and declared none
/// before. Every other byte of `source` is kept, and a result the daemon would
/// refuse is an error.
pub(crate) fn upsert_adapter(
    source: &str,
    adapter: &NewAdapter,
    path: &Path,
) -> Result<String, ConfigEditError> {
    let shown = path.display().to_string();
    let mut document: DocumentMut =
        source
            .parse()
            .map_err(|error: toml_edit::TomlError| ConfigEditError::Malformed {
                path: shown.clone(),
                detail: error.to_string(),
            })?;

    let first = document
        .get("agents")
        .and_then(Item::as_table_like)
        .is_none_or(TableLike::is_empty);
    if first {
        let (sessions, _) = table_at(document.as_table_mut(), false, "sessions", &shown)?;
        if !sessions.contains_key("agent") {
            sessions.insert("agent", value(adapter.id.as_str()));
        }
    }
    let (adapters, inline) = table_at(document.as_table_mut(), false, "agents", &shown)?;
    let (table, _) = table_at(adapters, inline, &adapter.id, &shown)?;
    fill(table, adapter);

    let written = document.to_string();
    UserConfig::parse(&written, path)
        .and_then(|config| config.resolve(path).map(drop))
        .map_err(|source| ConfigEditError::Refused {
            id: adapter.id.clone(),
            source,
        })?;
    Ok(written)
}

/// The table under `key`, standard or inline, and whether it is inline. A
/// missing one is created inline under an inline `parent`, since an inline
/// table holds only values, and implicit otherwise, so it writes no header.
pub(crate) fn table_at<'a>(
    parent: &'a mut dyn TableLike,
    parent_inline: bool,
    key: &str,
    path: &str,
) -> Result<(&'a mut dyn TableLike, bool), ConfigEditError> {
    let item = parent.entry(key).or_insert_with(|| {
        if parent_inline {
            Item::Value(InlineTable::new().into())
        } else {
            let mut table = Table::new();
            table.set_implicit(true);
            Item::Table(table)
        }
    });
    let inline = item.is_inline_table();
    item.as_table_like_mut()
        .map(|table| (table, inline))
        .ok_or_else(|| ConfigEditError::NotTable {
            path: path.to_string(),
            key: key.to_string(),
        })
}

fn fill(table: &mut dyn TableLike, adapter: &NewAdapter) {
    for (key, text) in [
        ("name", &adapter.name),
        ("description", &adapter.description),
    ] {
        if !text.trim().is_empty() {
            table.insert(key, value(text.as_str()));
        }
    }
    table.insert("command", value(adapter.command.as_str()));
}

pub(crate) fn document(source: &str, path: &Path) -> Result<DocumentMut> {
    source
        .parse()
        .with_context(|| format!("{} is not valid TOML", path.display()))
}

pub(crate) fn checked(written: String, path: &Path) -> Result<String> {
    UserConfig::parse(&written, path)
        .context("the file would be refused after the change, so nothing was written")?;
    Ok(written)
}

pub(crate) fn lock(path: &Path) -> Result<ConfigLock> {
    lock_config(path).with_context(|| format!("locking {}", path.display()))
}

/// The file's text, empty when there is no file yet.
pub(crate) fn read_source(path: &Path) -> Result<String> {
    match std::fs::read_to_string(path) {
        Ok(source) => Ok(source),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(String::new()),
        Err(err) => Err(err).with_context(|| format!("reading {}", path.display())),
    }
}

pub(crate) fn replace(path: &Path, text: &str) -> Result<()> {
    write_config(path, text).with_context(|| format!("writing {}", path.display()))
}

/// Reads the file under the lock and writes back what `edit` makes of it.
pub(crate) fn rewrite(path: &Path, edit: impl FnOnce(&str) -> Result<String>) -> Result<()> {
    let _lock = lock(path)?;
    let written = edit(&read_source(path)?)?;
    replace(path, &written)
}

/// Held while a CLI writer reads, edits and replaces the configuration file; released on drop.
#[must_use = "the lock is released when the guard is dropped"]
pub(crate) struct ConfigLock {
    _held: std::fs::File,
}

/// Waits for every other CLI writer of `path` to finish, creating the directory if needed.
/// The lock is on a file beside it, since `write_config` replaces the file itself.
fn lock_config(path: &Path) -> std::io::Result<ConfigLock> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(".lock");
    let file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(path.with_file_name(name))?;
    file.lock()?;
    Ok(ConfigLock { _held: file })
}

/// Write beside the file and rename, creating the directory if needed. A file that
/// exists keeps its permissions.
fn write_config(path: &Path, contents: &str) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let staging = path.with_extension(format!("toml.partial-{}", std::process::id()));
    write_staging(&staging, path, contents)
        .and_then(|()| std::fs::rename(&staging, path))
        .inspect_err(|_| {
            let _ = std::fs::remove_file(&staging);
        })
}

fn write_staging(staging: &Path, path: &Path, contents: &str) -> std::io::Result<()> {
    use std::io::Write as _;
    use std::os::unix::fs::OpenOptionsExt as _;

    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    let existing = std::fs::metadata(path).ok().map(|meta| meta.permissions());
    if existing.is_some() {
        options.mode(0o600);
    }
    let mut file = options.open(staging)?;
    file.write_all(contents.as_bytes())?;
    match existing {
        Some(permissions) => file.set_permissions(permissions),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn new(id: &str, command: &str) -> NewAdapter {
        NewAdapter {
            id: id.to_string(),
            name: format!("{id} name"),
            description: format!("{id} description"),
            command: command.to_string(),
        }
    }

    fn path() -> &'static Path {
        Path::new("/tmp/config.toml")
    }

    #[test]
    fn a_command_edit_of_a_file_that_no_longer_parses_reports_the_parse_error() {
        let edit = CommandEdit::new("tool@1.0", 0, "tool@2.0").expect("edits");
        let error = edit_command("[agents.a\ncommand = \"tool@1.0\"\n", "a", &edit, path())
            .expect_err("refused");
        assert!(
            matches!(
                error,
                ConfigEditError::Unparsed(UserConfigError::Malformed { .. })
            ),
            "{error}"
        );
    }

    #[test]
    fn an_upsert_keeps_comments_other_keys_and_other_adapters() {
        let source = "# mine\n[sessions]\nagent = \"a\"\n\n[files]\nroots = [\"/srv\"]\n\n[agents.a]\n# keep me\ncommand = \"one\"\n";
        let written = upsert_adapter(source, &new("b", "two"), path()).expect("upserts");
        assert!(written.starts_with(source), "{written}");
        assert!(written.contains("[agents.b]"), "{written}");
        assert!(written.contains("command = \"two\""), "{written}");
        let config = UserConfig::parse(&written, path()).expect("parses");
        assert_eq!(config.sessions.adapter.as_deref(), Some("a"));
    }

    #[test]
    fn an_upsert_replaces_the_entry_with_the_same_id_in_place() {
        let source = "[sessions]\nagent = \"b\"\n\n[agents.a]\ncommand = \"old\"\n\n[agents.b]\ncommand = \"keep\"\n";
        let written = upsert_adapter(source, &new("a", "new"), path()).expect("upserts");
        let config = UserConfig::parse(&written, path()).expect("parses");
        assert_eq!(config.adapters.len(), 2);
        assert_eq!(config.adapters["a"].command, "new");
        assert_eq!(config.adapters["b"].command, "keep");
        assert_eq!(config.sessions.adapter.as_deref(), Some("b"));
    }

    #[test]
    fn the_first_adapter_added_is_named_in_sessions_adapter() {
        let written = upsert_adapter("", &new("a", "x"), path()).expect("upserts");
        let config = UserConfig::parse(&written, path()).expect("parses");
        assert_eq!(config.adapters.len(), 1);
        assert_eq!(config.sessions.adapter.as_deref(), Some("a"));
        assert_eq!(config.files.roots.len(), 0);
        assert!(!written.contains("[agents]\n"), "{written}");
    }

    #[test]
    fn a_later_adapter_leaves_sessions_adapter_alone() {
        let first = upsert_adapter("", &new("a", "x"), path()).expect("upserts");
        let second = upsert_adapter(&first, &new("b", "y"), path()).expect("upserts");
        assert!(second.starts_with(&first), "{second}");
        let config = UserConfig::parse(&second, path()).expect("parses");
        assert_eq!(config.sessions.adapter.as_deref(), Some("a"));
    }

    /// A hand-written file with one adapter and no `sessions.agent` is valid,
    /// and adding a second makes it ambiguous, so nothing is written.
    #[test]
    fn a_second_adapter_beside_an_unnamed_first_is_refused() {
        let err = upsert_adapter("[agents.a]\ncommand = \"x\"\n", &new("b", "y"), path())
            .expect_err("refused");
        assert!(
            matches!(
                err,
                ConfigEditError::Refused {
                    source: UserConfigError::NoDefault { .. },
                    ..
                }
            ),
            "{err}"
        );
        assert!(err.to_string().contains("sessions.agent"), "{err}");
    }

    #[test]
    fn a_default_naming_no_adapter_is_refused_before_it_is_written() {
        let err = upsert_adapter("[sessions]\nagent = \"missing\"\n", &new("a", "x"), path())
            .expect_err("refused");
        assert!(matches!(err, ConfigEditError::Refused { .. }), "{err}");
    }

    #[test]
    fn a_result_the_parser_refuses_is_an_error_and_not_returned() {
        let err =
            upsert_adapter("[sessions]\nagent = 1\n", &new("a", "x"), path()).expect_err("refused");
        assert!(matches!(err, ConfigEditError::Refused { .. }), "{err}");
    }

    /// Every file the parser accepts stays editable, inline tables included.
    #[test]
    fn an_inline_adapters_table_takes_a_new_adapter_inline() {
        let source = "sessions = { agent = \"a\" }\nagents = { a = { command = \"x\" } }\n";
        let written = upsert_adapter(source, &new("b", "y"), path()).expect("upserts");
        assert!(
            written.starts_with("sessions = { agent = \"a\" }\n"),
            "{written}"
        );
        let config = UserConfig::parse(&written, path()).expect("parses");
        assert_eq!(config.adapters["a"].command, "x");
        assert_eq!(config.adapters["b"].command, "y");
        assert_eq!(config.sessions.adapter.as_deref(), Some("a"));
    }

    #[test]
    fn an_inline_adapter_under_adapters_is_replaced_in_place() {
        let source = "# mine\n[sessions]\nagent = \"b\"\n\n[agents]\na = { command = \"old\" }\nb = { command = \"keep\" }\n";
        let written = upsert_adapter(source, &new("a", "new"), path()).expect("upserts");
        assert!(
            written.starts_with("# mine\n[sessions]\nagent = \"b\"\n\n[agents]\na = {"),
            "{written}"
        );
        assert!(
            written.ends_with("b = { command = \"keep\" }\n"),
            "{written}"
        );
        let config = UserConfig::parse(&written, path()).expect("parses");
        assert_eq!(config.adapters["a"].command, "new");
        assert_eq!(config.adapters["b"].command, "keep");
    }

    #[test]
    fn an_inline_sessions_table_takes_the_first_adapter() {
        let source = "sessions = {}\n";
        let written = upsert_adapter(source, &new("a", "x"), path()).expect("upserts");
        let config = UserConfig::parse(&written, path()).expect("parses");
        assert_eq!(config.sessions.adapter.as_deref(), Some("a"));
        assert_eq!(config.adapters["a"].command, "x");
    }

    #[test]
    fn a_rewritten_file_keeps_its_permissions() {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir().expect("dir");
        let path = dir.path().join("config.toml");
        for mode in [0o600, 0o644] {
            std::fs::write(&path, "old").expect("writes");
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).expect("chmod");
            write_config(&path, "new").expect("rewrites");
            let read = std::fs::metadata(&path).expect("exists").permissions();
            assert_eq!(read.mode() & 0o777, mode);
            assert_eq!(std::fs::read_to_string(&path).expect("reads"), "new");
        }
    }

    #[test]
    fn a_held_config_lock_excludes_another_writer_until_dropped_or_rewritten() {
        let dir = tempfile::tempdir().expect("dir");
        let path = dir.path().join("config").join("config.toml");
        let other = || {
            std::fs::OpenOptions::new()
                .write(true)
                .open(dir.path().join("config").join("config.toml.lock"))
                .expect("opens the lock file")
        };

        let held = lock_config(&path).expect("locks");
        write_config(&path, "new").expect("rewrites");
        assert!(other().try_lock().is_err());
        drop(held);
        other().try_lock().expect("free once dropped");
    }

    #[test]
    fn an_adapters_key_that_is_not_a_table_is_refused() {
        let err = upsert_adapter("agents = 1\n", &new("a", "x"), path()).expect_err("refused");
        assert!(matches!(err, ConfigEditError::NotTable { .. }), "{err}");
    }
}
