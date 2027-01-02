//! VS Code's own agent host, looked up in the registry each running host publishes itself in.

use std::cmp::Reverse;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use serde::Deserialize;

/// The version of the registry's entries this build reads.
const SCHEMA_VERSION: u64 = 2;

/// The registry one VS Code data directory keeps, holding a file for each agent host running
/// from it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Registry {
    entries: PathBuf,
}

/// Why no host could be picked. Each names VS Code, for the person who reads it.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum Missing {
    /// There is no registry.
    #[error(
        "VS Code has published no agent host on this machine, as {} does not exist: open VS Code, \
         or update it if it is open", .0.display()
    )]
    Registry(PathBuf),
    /// The registry is there and cannot be read.
    #[error("VS Code's agent host registry {} cannot be read: {reason}", .path.display())]
    Closed {
        /// The registry's directory.
        path: PathBuf,
        /// What reading it answered.
        reason: String,
    },
    /// A running host publishes itself in a version of the registry this build does not read.
    #[error(
        "VS Code publishes its agent host in version {found} of its registry, which this build \
         does not read; it reads version {SCHEMA_VERSION}"
    )]
    UnknownSchema {
        /// The version it publishes.
        found: String,
    },
    /// A running host's entry is not what its version says it is.
    #[error("VS Code's agent host published {}, which this build cannot read", .0.display())]
    Malformed(PathBuf),
    /// `code agent host` runs and VS Code does not.
    #[error(
        "VS Code is not running. A `code agent host` is: add it as an `ahp` server at the \
         address it prints"
    )]
    OnlyStandalone,
    /// No host is running.
    #[error("VS Code is not running")]
    NotRunning,
}

impl Missing {
    /// Whether VS Code is only closed, rather than open and not usable.
    pub(crate) fn is_closed(&self) -> bool {
        matches!(
            self,
            Self::Registry(_) | Self::OnlyStandalone | Self::NotRunning
        )
    }
}

/// What runs a published agent host.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum HostKind {
    /// A VS Code window.
    Editor,
    /// `code agent host`, or the VS Code server.
    Standalone,
}

/// Where a host listens.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub(crate) enum Address {
    Socket { path: PathBuf },
    Tcp { host: String, port: u16 },
}

/// A host to dial, with the token it published.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Endpoint {
    pub(crate) address: Address,
    pub(crate) token: String,
}

impl std::fmt::Debug for Endpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Endpoint")
            .field("address", &self.address)
            .finish_non_exhaustive()
    }
}

/// One entry. Not `Debug`, since it holds the token.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Entry {
    #[serde(rename = "type")]
    kind: HostKind,
    instance_id: String,
    connection_token: String,
    endpoint: Address,
    /// Set on a window's host kept alive only for its scheduled automations.
    #[serde(default)]
    automation_only: bool,
}

struct Published {
    entry: Entry,
    at: SystemTime,
}

impl Registry {
    /// The registry of the VS Code installed for this user, in the data directory VS Code
    /// itself would resolve; `None` without a home directory.
    #[must_use]
    pub fn of_this_machine() -> Option<Self> {
        let variable = |name: &str| {
            std::env::var_os(name)
                .filter(|value| !value.is_empty())
                .map(PathBuf::from)
        };
        user_data(&variable).map(|user_data| Self::at(&user_data))
    }

    /// The registry kept under the VS Code data directory `user_data`.
    #[must_use]
    pub fn at(user_data: &Path) -> Self {
        Self {
            entries: user_data.join("agent-host/local-endpoint/entries"),
        }
    }

    /// What runs each live host, the one that would be relayed first.
    ///
    /// # Errors
    ///
    /// When the registry cannot be read, or holds a live host this build cannot read.
    pub fn hosts(&self) -> Result<Vec<HostKind>, Missing> {
        let (published, unread) = self.read()?;
        match unread {
            Some(unread) => Err(unread),
            None => Ok(published.iter().map(|host| host.entry.kind).collect()),
        }
    }

    /// Whether a window's host is running.
    #[must_use]
    pub fn is_running(&self) -> bool {
        self.look_up().is_ok()
    }

    /// The host VS Code runs for its windows. Of several, one a window uses goes before one kept
    /// for automations, then the last published.
    pub(crate) fn look_up(&self) -> Result<Endpoint, Missing> {
        let (published, unread) = self.read()?;
        let any = !published.is_empty();
        let editor = published
            .into_iter()
            .map(|host| host.entry)
            .find(|entry| entry.kind == HostKind::Editor);
        match editor {
            Some(entry) => Ok(Endpoint {
                address: entry.endpoint,
                token: entry.connection_token,
            }),
            None => Err(unread.unwrap_or(if any {
                Missing::OnlyStandalone
            } else {
                Missing::NotRunning
            })),
        }
    }

    /// The live hosts, in the order [`Self::look_up`] prefers them, and why the first live one
    /// that could not be read was not.
    fn read(&self) -> Result<(Vec<Published>, Option<Missing>), Missing> {
        let closed = |error: std::io::Error| match error.kind() {
            std::io::ErrorKind::NotFound => Missing::Registry(self.entries.clone()),
            _ => Missing::Closed {
                path: self.entries.clone(),
                reason: error.to_string(),
            },
        };
        let mut published = Vec::new();
        let mut unread = None;
        for file in fs::read_dir(&self.entries).map_err(closed)? {
            let path = file.map_err(closed)?.path();
            if path.extension().is_none_or(|extension| extension != "json") {
                continue;
            }
            match read_entry(&path) {
                Ok(Some(entry)) => published.push(entry),
                Ok(None) => {}
                Err(missing) => {
                    unread.get_or_insert(missing);
                }
            }
        }
        published.sort_by_cached_key(|host| {
            (
                host.entry.kind != HostKind::Editor,
                host.entry.automation_only,
                Reverse(host.at),
                host.entry.instance_id.clone(),
            )
        });
        Ok((published, unread))
    }
}

/// The entry at `path`; `None` for one whose host is gone, or that is not a plain file, which VS
/// Code never writes.
fn read_entry(path: &Path) -> Result<Option<Published>, Missing> {
    let malformed = || Missing::Malformed(path.to_path_buf());
    let unread = |error: std::io::Error| match error.kind() {
        std::io::ErrorKind::NotFound => Ok(None),
        _ => Err(malformed()),
    };
    let file = match fs::symlink_metadata(path) {
        Ok(file) if file.is_file() => file,
        Ok(_) => return Ok(None),
        Err(error) => return unread(error),
    };
    let at = file.modified().map_err(|_| malformed())?;
    let text = match fs::read(path) {
        Ok(text) => text,
        Err(error) => return unread(error),
    };
    let value: serde_json::Value = serde_json::from_slice(&text).map_err(|_| malformed())?;
    if value["pid"].as_i64().is_some_and(|pid| !is_alive(pid)) {
        return Ok(None);
    }
    match &value["schemaVersion"] {
        version if *version == SCHEMA_VERSION => {}
        serde_json::Value::Null => return Err(malformed()),
        version => {
            return Err(Missing::UnknownSchema {
                found: version.to_string(),
            });
        }
    }
    if value["pid"].as_i64().is_none() {
        return Err(malformed());
    }
    let entry = Entry::deserialize(value).map_err(|_| malformed())?;
    Ok(Some(Published { entry, at }))
}

fn is_alive(pid: i64) -> bool {
    use rustix::process::{Pid, test_kill_process};
    i32::try_from(pid)
        .ok()
        .filter(|pid| *pid > 0)
        .and_then(Pid::from_raw)
        .is_some_and(|pid| test_kill_process(pid) != Err(rustix::io::Errno::SRCH))
}

/// Where VS Code keeps its data, by the order it resolves it in.
fn user_data(variable: &dyn Fn(&str) -> Option<PathBuf>) -> Option<PathBuf> {
    if let Some(portable) = variable("VSCODE_PORTABLE") {
        return Some(portable.join("user-data"));
    }
    let application_data = || {
        let home = || variable("HOME");
        if cfg!(target_os = "macos") {
            home().map(|home| home.join("Library/Application Support"))
        } else {
            variable("XDG_CONFIG_HOME").or_else(|| home().map(|home| home.join(".config")))
        }
    };
    variable("VSCODE_APPDATA")
        .or_else(application_data)
        .map(|application_data| application_data.join("Code"))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used)]

    use std::time::Duration;

    use serde_json::{Value, json};

    use super::*;

    const TOKEN: &str = "t0ken-of-the-host";

    struct VsCode(tempfile::TempDir);

    impl VsCode {
        fn never_opened() -> Self {
            Self(tempfile::tempdir().expect("a data directory"))
        }

        fn closed() -> Self {
            let code = Self::never_opened();
            fs::create_dir_all(&code.registry().entries).expect("a registry");
            code
        }

        fn registry(&self) -> Registry {
            Registry::at(self.0.path())
        }

        /// Publishes an entry last written `age` seconds ago.
        fn publishing(self, name: &str, age: u64, entry: &Value) -> Self {
            let path = self.registry().entries.join(format!("{name}.json"));
            fs::write(&path, entry.to_string()).expect("an entry");
            let file = fs::File::options().append(true).open(&path).expect("opens");
            file.set_modified(SystemTime::now() - Duration::from_secs(age))
                .expect("a time");
            self
        }

        fn picked(&self) -> Result<String, Missing> {
            self.registry().look_up().map(|host| match host.address {
                Address::Socket { path } => path.to_string_lossy().into_owned(),
                Address::Tcp { host, port } => format!("{host}:{port}"),
            })
        }
    }

    fn editor(name: &str) -> Value {
        json!({
            "schemaVersion": 2, "type": "editor", "pid": std::process::id(), "instanceId": name,
            "protocolVersion": "1.2.0", "connectionToken": TOKEN, "quality": "stable",
            "endpoint": { "type": "socket", "path": format!("/tmp/{name}.sock") },
        })
    }

    fn with(mut entry: Value, key: &str, value: Value) -> Value {
        entry[key] = value;
        entry
    }

    fn standalone() -> Value {
        let entry = with(editor("cli"), "type", json!("standalone"));
        with(
            entry,
            "endpoint",
            json!({ "type": "tcp", "host": "127.0.0.1", "port": 8765 }),
        )
    }

    /// A process that has run and is gone.
    fn gone() -> u32 {
        let mut child = std::process::Command::new("true").spawn().expect("runs");
        let pid = child.id();
        child.wait().expect("ends");
        pid
    }

    #[test]
    fn a_window_is_found_at_its_socket_with_its_token() {
        let code = VsCode::closed().publishing("a", 0, &editor("a"));
        let host = code.registry().look_up().expect("found");
        assert_eq!(host.token, TOKEN);
        assert_eq!(code.picked().as_deref(), Ok("/tmp/a.sock"));
        assert!(!format!("{host:?}").contains(TOKEN));
    }

    #[test]
    fn of_several_windows_the_last_published_is_picked() {
        let code = VsCode::closed()
            .publishing("a", 60, &editor("a"))
            .publishing("b", 5, &editor("b"))
            .publishing("c", 30, &editor("c"));
        assert_eq!(code.picked().as_deref(), Ok("/tmp/b.sock"));
    }

    #[test]
    fn a_window_goes_before_a_later_host_kept_for_automations() {
        let kept = with(editor("kept"), "automationOnly", json!(true));
        let code = VsCode::closed().publishing("kept", 0, &kept).publishing(
            "window",
            60,
            &editor("window"),
        );
        assert_eq!(code.picked().as_deref(), Ok("/tmp/window.sock"));
        let alone = VsCode::closed().publishing("kept", 0, &kept);
        assert_eq!(alone.picked().as_deref(), Ok("/tmp/kept.sock"));
    }

    #[test]
    fn a_code_agent_host_is_never_picked() {
        let code = VsCode::closed()
            .publishing("cli", 0, &standalone())
            .publishing("window", 60, &editor("window"));
        assert_eq!(code.picked().as_deref(), Ok("/tmp/window.sock"));
        let alone = VsCode::closed().publishing("cli", 0, &standalone());
        assert_eq!(alone.picked(), Err(Missing::OnlyStandalone));
        assert_eq!(alone.registry().hosts(), Ok(vec![HostKind::Standalone]));
    }

    #[test]
    fn an_absent_registry_is_told_from_a_closed_vs_code() {
        let never = VsCode::never_opened();
        let missing = never.picked().expect_err("nothing there");
        assert_eq!(missing, Missing::Registry(never.registry().entries));
        assert!(missing.to_string().starts_with("VS Code has published no"));
        assert_eq!(VsCode::closed().picked(), Err(Missing::NotRunning));
    }

    #[test]
    fn an_entry_left_by_a_process_that_is_gone_is_passed_over() {
        let left = with(editor("left"), "pid", json!(gone()));
        let code = VsCode::closed().publishing("left", 0, &left).publishing(
            "newer",
            0,
            &with(left.clone(), "schemaVersion", json!(3)),
        );
        assert_eq!(code.picked(), Err(Missing::NotRunning));
    }

    #[test]
    fn an_unknown_schema_is_named_and_hides_no_window_that_is_read() {
        let newer = with(editor("newer"), "schemaVersion", json!(3));
        let code = VsCode::closed().publishing("newer", 0, &newer);
        let missing = code.picked().expect_err("not read");
        assert_eq!(missing, Missing::UnknownSchema { found: "3".into() });
        assert!(
            missing.to_string().contains("version 3") && missing.to_string().contains("version 2"),
            "{missing}"
        );
        let code = code.publishing("window", 60, &editor("window"));
        assert_eq!(code.picked().as_deref(), Ok("/tmp/window.sock"));
    }

    #[test]
    fn an_entry_that_does_not_read_is_named_without_what_it_holds() {
        for broken in [
            with(
                editor("a"),
                "endpoint",
                json!({ "type": "pigeon", "token": TOKEN }),
            ),
            with(editor("a"), "connectionToken", Value::Null),
            with(editor("a"), "pid", Value::Null),
            json!([editor("a")]),
        ] {
            let code = VsCode::closed().publishing("a", 0, &broken);
            let missing = code.picked().expect_err("not read");
            let path = code.registry().entries.join("a.json");
            assert_eq!(missing, Missing::Malformed(path), "{broken}");
            assert!(!format!("{missing} {missing:?}").contains(TOKEN));
        }
    }

    #[test]
    fn an_entry_that_cannot_be_looked_at_is_not_a_closed_vs_code() {
        use std::os::unix::fs::PermissionsExt as _;
        let code = VsCode::closed().publishing("a", 0, &editor("a"));
        let entries = code.registry().entries;
        let allow = |mode| {
            fs::set_permissions(&entries, fs::Permissions::from_mode(mode)).expect("chmod");
        };
        allow(0o400);
        let picked = code.picked();
        allow(0o700);
        let missing = picked.expect_err("not read");
        assert!(!missing.is_closed(), "{missing}");
    }

    #[test]
    fn what_is_not_an_entry_is_left_alone() {
        let code = VsCode::closed();
        let entries = code.registry().entries;
        fs::write(entries.join("a.json.tmp"), "{").expect("a temporary file");
        std::os::unix::fs::symlink("/etc/hosts", entries.join("b.json")).expect("a link");
        fs::create_dir(entries.join("c.json")).expect("a directory");
        assert_eq!(code.picked(), Err(Missing::NotRunning));
    }

    #[test]
    fn the_data_directory_is_resolved_as_vs_code_resolves_it() {
        let resolved = |set: &[(&str, &str)]| {
            user_data(&|name| {
                set.iter()
                    .find(|(key, _)| *key == name)
                    .map(|(_, value)| PathBuf::from(value))
            })
        };
        let home = if cfg!(target_os = "macos") {
            "/h/Library/Application Support/Code"
        } else {
            "/h/.config/Code"
        };
        assert_eq!(resolved(&[("HOME", "/h")]), Some(home.into()));
        assert_eq!(
            resolved(&[("HOME", "/h"), ("VSCODE_APPDATA", "/a")]),
            Some("/a/Code".into())
        );
        assert_eq!(
            resolved(&[("VSCODE_PORTABLE", "/p"), ("VSCODE_APPDATA", "/a")]),
            Some("/p/user-data".into())
        );
        assert_eq!(resolved(&[]), None);
    }
}
