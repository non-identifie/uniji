//! The one user configuration file.
//!
//! Uniji is driven by a single TOML file — `config.toml` under the platform
//! config directory. This module reads it; the writers are `uniji agent add`,
//! which upserts an `[agents.<id>]` table, and `uniji server add|remove`. Uniji ships no
//! adapter list of its own: the adapters are the ones this file declares.
//!
//! Absence is the ordinary case, not a failure. A file that *is* present and
//! unreadable is the opposite: it refuses to start rather than degrading to
//! defaults, because the operator asked for something specific and silently
//! not doing it is worse than stopping.

use std::collections::BTreeMap;
use std::fmt;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::sessions::Sessions;

/// One agent as the file declares it, under `[agents.<id>]`: what `uniji
/// agent add` writes.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize, JsonSchema)]
#[serde(rename = "UserAgent", rename_all = "kebab-case")]
pub struct UserAdapter {
    /// The full command line that starts the agent, split as a POSIX shell splits words.
    #[schemars(extend("x-read-by" = "daemon, client"))]
    pub command: String,
    /// The name shown wherever a person picks between agents. Falls back to
    /// the id.
    #[schemars(extend("x-read-by" = "daemon, client"))]
    pub name: Option<String>,
    /// What the agent is. Falls back to the id.
    #[schemars(extend("x-read-by" = "daemon, client"))]
    pub description: Option<String>,
    /// A table sent unread as `_meta` on every `session/new` to this agent;
    /// the agent's own docs say what it reads (claude-agent-acp:
    /// `claudeCode.options`).
    #[schemars(extend("x-read-by" = "daemon"))]
    pub session_meta: Option<serde_json::Value>,
    /// What differs for a session nobody watches until it needs a person.
    #[serde(default)]
    pub unattended: Unattended,
    /// What only claude-agent-acp reads.
    #[serde(default)]
    pub claude_agent_acp: ClaudeAgentAcp,
    #[serde(flatten, skip_serializing)]
    #[schemars(skip)]
    unknown: BTreeMap<String, toml::Value>,
}

/// `[agents.<id>.claude-agent-acp]`: the keys only claude-agent-acp reads.
/// Refuses an unknown key.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct ClaudeAgentAcp {
    /// Sets `CLAUDE_CODE_ENABLE_PROMPT_SUGGESTION=true` in the agent's
    /// environment, so it suggests a next prompt even while the account nears
    /// its rate limit.
    #[serde(default = "on")]
    #[schemars(extend("x-read-by" = "daemon"))]
    pub force_prompt_suggestions: bool,
}

impl Default for ClaudeAgentAcp {
    fn default() -> Self {
        Self {
            force_prompt_suggestions: true,
        }
    }
}

/// `[agents.<id>.unattended]`: an agent's settings for its unattended sessions.
/// Unlike the other tables, it refuses an unknown key.
#[derive(Debug, Clone, Default, PartialEq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct Unattended {
    /// A table merged key by key over the agent's `session-meta` for an
    /// unattended session: tables merge, anything else replaces.
    #[schemars(extend("x-read-by" = "daemon"))]
    pub session_meta: Option<serde_json::Value>,
}

/// `[files]`: what the daemon lets a client browse and fetch.
#[derive(Debug, Clone, Default, PartialEq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub struct Files {
    /// The absolute paths a client may browse, and no others. Left out, the
    /// daemon's working directory is the one root.
    #[schemars(extend("x-default-text" = "the daemon's working directory"))]
    #[serde(default)]
    #[schemars(extend("x-read-by" = "daemon"))]
    pub roots: Vec<PathBuf>,
    #[serde(flatten, skip_serializing)]
    #[schemars(skip)]
    unknown: BTreeMap<String, toml::Value>,
}

/// `[worktrees]`: the daemon's session worktrees.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub struct Worktrees {
    /// Whether Time Machine skips the daemon's worktree root. Off by default, because
    /// a live worktree's uncommitted changes are often their only copy.
    #[serde(default)]
    #[schemars(extend("x-read-by" = "daemon"))]
    pub exclude_from_backups: bool,
    /// How long after a session is archived a process that only has its working
    /// directory in the session's worktree still keeps it, in minutes. Past it, the
    /// tree is removed under the process, which runs on.
    #[serde(default = "an_hour")]
    #[schemars(extend("x-read-by" = "daemon"))]
    pub idle_process_grace_minutes: u64,
    #[serde(flatten, skip_serializing)]
    #[schemars(skip)]
    unknown: BTreeMap<String, toml::Value>,
}

impl Default for Worktrees {
    fn default() -> Self {
        Self {
            exclude_from_backups: false,
            idle_process_grace_minutes: an_hour(),
            unknown: BTreeMap::new(),
        }
    }
}

fn an_hour() -> u64 {
    60
}

/// `[redaction]`: what the daemon blanks out of a child process's own text.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub struct Redaction {
    /// Whether the daemon blanks tokens a vendor prefix marks as credentials (`sk-`,
    /// `ghp_`, `github_pat_`, `xoxb-`, `AKIA`, `AIza`, JWTs) out of agent and git stderr
    /// before any client or log sees it. Nothing else is touched; `false` passes stderr through.
    #[serde(default = "on", rename = "agent-stderr")]
    #[schemars(extend("x-read-by" = "daemon"))]
    pub adapter_stderr: bool,
    #[serde(flatten, skip_serializing)]
    #[schemars(skip)]
    unknown: BTreeMap<String, toml::Value>,
}

impl Default for Redaction {
    fn default() -> Self {
        Self {
            adapter_stderr: true,
            unknown: BTreeMap::new(),
        }
    }
}

fn on() -> bool {
    true
}

/// `[listener]`: serving the Uniji protocol over WebSocket.
#[derive(Debug, Clone, Default, PartialEq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub struct Listener {
    /// Where the daemon serves the Uniji protocol over WebSocket, as `PORT` or
    /// `ADDR:PORT` with an IP address, not a hostname; a bare port binds
    /// loopback only. Absent, there is no listener. `--listen` wins over it.
    #[serde(default)]
    #[schemars(extend("x-read-by" = "daemon"))]
    pub address: Option<String>,
    #[serde(flatten, skip_serializing)]
    #[schemars(skip)]
    unknown: BTreeMap<String, toml::Value>,
}

/// `[opentunnel]`: reaching the daemon off the tailnet through a relay it does not run.
#[derive(Debug, Clone, Default, PartialEq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub struct OpenTunnel {
    /// Serves the daemon through a tunnel relay at a `wss://` address, which `uniji
    /// pair` with no address prints a code for. Off by default: turning it on puts the
    /// pairing endpoint on the internet, behind its per-source throttle.
    #[serde(default)]
    #[schemars(extend("x-read-by" = "daemon"))]
    pub on: bool,
    /// The tunnel server's base URL, `https://opentunnel.xyz` when absent.
    #[serde(default)]
    #[schemars(extend("x-read-by" = "daemon"))]
    pub server: Option<String>,
    #[serde(flatten, skip_serializing)]
    #[schemars(skip)]
    unknown: BTreeMap<String, toml::Value>,
}

/// The user's file, parsed and validated as far as it can be on its own.
///
/// What needs the whole adapter set to check — does `sessions.agent` name a
/// declared adapter — belongs to [`Self::resolve`].
#[derive(Debug, Clone, Default, PartialEq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub struct UserConfig {
    /// What a session gets when it names nothing.
    #[serde(default)]
    pub sessions: Sessions,
    /// The agents Uniji runs, keyed by id, one `[agents.<id>]` table each;
    /// `uniji agent add` writes them.
    #[serde(default, rename = "agents")]
    pub adapters: BTreeMap<String, UserAdapter>,
    /// What the daemon lets a client browse and fetch.
    #[serde(default)]
    pub files: Files,
    /// The daemon's session worktrees.
    #[serde(default)]
    pub worktrees: Worktrees,
    /// Serving the Uniji protocol over WebSocket.
    #[serde(default)]
    pub listener: Listener,
    /// Reaching the daemon off the tailnet through a relay.
    #[serde(default)]
    pub opentunnel: OpenTunnel,
    /// What the daemon blanks out of an agent's own text.
    #[serde(default)]
    pub redaction: Redaction,
    /// The servers this machine's clients connect to, keyed by id; `uniji
    /// server add` writes them.
    #[serde(default, rename = "servers")]
    pub backends: BTreeMap<String, crate::UserBackend>,
    /// How the terminal client draws.
    #[serde(default)]
    pub terminal: crate::Terminal,
    /// The MCP servers the daemon hands every session, one `[tools.<server>]`
    /// table each. Every server is on unless its table turns it off.
    #[serde(default)]
    #[schemars(extend("x-entry" = "server"))]
    pub tools: BTreeMap<String, crate::UserTool>,
    /// What runs at a point of a session's life, one `[[hooks]]` entry each, run in the order
    /// written, or all at once on `PreArchive`. An entry sets `event` and a handler: `command` on `Stop`, `SessionStart`,
    /// `UserPromptSubmit`, `SessionTitle`, `PreArchive`, `PreToolUse` and `PostToolUse`;
    /// `side-chat` on the first four; `followup` or `skill` on the first two. `PostArchive`
    /// and `PostWorktreeCreate` take a `command` too, and `mcp-tool` goes wherever a `command`
    /// does. It may set `timeout` (seconds) and `on-failure` (`allow` or
    /// `deny`). `tool` narrows the two tool events, and `source` narrows `SessionStart`.
    #[serde(default)]
    #[schemars(extend("x-read-by" = "daemon, uniji hook"))]
    pub hooks: Vec<crate::Hook>,
    /// The Agent Plugins whose hooks run after the `[[hooks]]` entries.
    #[serde(default)]
    #[schemars(extend("x-entry" = "folder"))]
    pub plugins: crate::AgentPlugins,
    #[serde(flatten, skip_serializing)]
    #[schemars(skip)]
    unknown: BTreeMap<String, toml::Value>,
}

/// The keys only one kind of agent reads, with the sub-table each belongs in.
const AGENT_KEYS: [(&str, &str); 1] = [("force-prompt-suggestions", "claude-agent-acp")];

/// The keys only one kind of server reads, with the sub-table each belongs in.
const SERVER_KEYS: [(&str, &str); 2] = [("command", "ssh"), ("instance", "ssh")];

/// Refuses a kind-specific key left in `table` itself, where the parse kept it as unknown.
fn refuse_kind_specific(
    path: &Path,
    table: &str,
    unknown: &BTreeMap<String, toml::Value>,
    keys: &[(&str, &str)],
) -> Result<(), UserConfigError> {
    match keys.iter().find(|(key, _)| unknown.contains_key(*key)) {
        Some((key, kind)) => Err(UserConfigError::KindSpecificKey {
            path: path.to_path_buf(),
            key: format!("{table}.{key}"),
            table: format!("{table}.{kind}"),
        }),
        None => Ok(()),
    }
}

/// Whether a server is relayed: `relay` as written, else `by_default`.
#[must_use]
pub fn settled_relay(relay: Option<bool>, by_default: bool) -> bool {
    relay.unwrap_or(by_default)
}

fn refuse_relay(
    path: &Path,
    id: &str,
    backend: &crate::UserBackend,
) -> Result<(), UserConfigError> {
    if backend.kind == crate::BackendKind::SSH {
        return Err(UserConfigError::RelayOfKind {
            path: path.to_path_buf(),
            id: id.to_string(),
            kind: backend.kind.clone(),
        });
    }
    Ok(())
}

/// `id` as a dotted TOML path writes it: bare when it can be, else quoted.
fn key_segment(id: &str) -> String {
    let bare = !id.is_empty()
        && id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_');
    if bare {
        id.to_string()
    } else {
        toml::Value::String(id.to_string()).to_string()
    }
}

/// How a key the configuration renamed is written now, or `None` for any other key.
/// The old key's value is never read: this only names where it goes.
#[must_use]
pub fn renamed_key(key: &str) -> Option<String> {
    const RENAMED: [(&str, &str); 5] = [
        ("adapters", "agents"),
        ("backends", "servers"),
        ("sessions.adapter", "sessions.agent"),
        ("sessions.backend", "sessions.server"),
        ("redaction.adapter-stderr", "redaction.agent-stderr"),
    ];
    RENAMED.iter().find_map(|(old, new)| {
        let rest = key.strip_prefix(old)?;
        (rest.is_empty() || rest.starts_with('.')).then(|| format!("{new}{rest}"))
    })
}

/// Reads a listener address: a bare port is loopback-scoped rather than
/// wildcard, so widening past this machine stays something written on purpose.
///
/// # Errors
///
/// Fails with a message when `value` is neither a port nor `ADDR:PORT`.
pub fn parse_listener_address(value: &str) -> Result<SocketAddr, String> {
    if let Ok(port) = value.parse::<u16>() {
        return Ok(SocketAddr::from((Ipv4Addr::LOCALHOST, port)));
    }
    value
        .parse::<SocketAddr>()
        .map_err(|_| format!("expected `PORT` or `ADDR:PORT`, got {value:?}"))
}

/// A user configuration Uniji refuses to start on.
///
/// Every variant names the file, because the first thing an operator needs is
/// *which* file — there is only one, but its path is platform-dependent and
/// not everyone knows where their config directory is.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum UserConfigError {
    /// The file exists and cannot be read.
    Unreadable {
        /// The configuration file.
        path: PathBuf,
        /// What the read reported.
        detail: String,
    },
    /// The file is not valid TOML, or not a configuration.
    Malformed {
        /// The configuration file.
        path: PathBuf,
        /// What the parser reported.
        detail: String,
    },
    /// An adapter field is empty or blank.
    EmptyField {
        /// The configuration file.
        path: PathBuf,
        /// The adapter's id.
        id: String,
        /// The field that is empty.
        field: &'static str,
    },
    /// An adapter id carries the session-id separator.
    IdCarriesSeparator {
        /// The configuration file.
        path: PathBuf,
        /// The offending id.
        id: String,
    },
    /// `sessions.agent` names an adapter the file does not declare.
    UnknownDefault {
        /// The configuration file.
        path: PathBuf,
        /// The id `sessions.agent` names.
        id: String,
    },
    /// Several adapters and no `sessions.agent`: the order of the tables is
    /// not allowed to pick one.
    NoDefault {
        /// The configuration file.
        path: PathBuf,
        /// The declared ids.
        ids: Vec<String>,
    },
    /// A root under `files.roots` or `sessions.directories`, or `plugins.folder`, that
    /// is not an absolute path.
    ///
    /// Refused rather than resolved against the daemon's working directory: a
    /// relative root means something different depending on where the daemon
    /// was started, and a security boundary that moves with the launch
    /// directory is not one.
    RelativeRoot {
        /// The configuration file.
        path: PathBuf,
        /// The key that lists the root.
        key: &'static str,
        /// The root as written.
        root: PathBuf,
    },
    /// `listener.address` is neither `PORT` nor `ADDR:PORT`.
    ListenerAddress {
        /// The configuration file.
        path: PathBuf,
        /// What the address parse reported.
        detail: String,
    },
    /// A backend field is empty or blank.
    EmptyBackendField {
        /// The configuration file.
        path: PathBuf,
        /// The backend's id.
        id: String,
        /// The field that is empty.
        field: &'static str,
    },
    /// A server of a kind that is looked up declares an address.
    AddressOfKind {
        /// The configuration file.
        path: PathBuf,
        /// The backend's id.
        id: String,
        /// Its kind.
        kind: crate::BackendKind,
    },
    /// A server's id carries [`crate::SERVER_NAME_SEPARATOR`], which ends the prefix of a name
    /// the hub relays.
    BackendIdCarriesSeparator {
        /// The configuration file.
        path: PathBuf,
        /// The backend's id.
        id: String,
    },
    /// A key only one kind of agent or server reads, outside that kind's sub-table.
    KindSpecificKey {
        /// The configuration file.
        path: PathBuf,
        /// The key as written, by dotted path.
        key: String,
        /// The sub-table it belongs in, by dotted path.
        table: String,
    },
    /// A server carries the sub-table of a kind it is not.
    SubTableOfAnotherKind {
        /// The configuration file.
        path: PathBuf,
        /// The server's id.
        id: String,
        /// The server's kind.
        kind: crate::BackendKind,
        /// The sub-table's kind.
        table: crate::BackendKind,
    },
    /// `relay = true` on a server of a kind the daemon does not relay.
    RelayOfKind {
        /// The configuration file.
        path: PathBuf,
        /// The server's id.
        id: String,
        /// The server's kind.
        kind: crate::BackendKind,
    },
    /// A `[tools.<name>]` table declares no server an agent can be handed.
    ToolServer {
        /// The configuration file.
        path: PathBuf,
        /// The table's name.
        name: String,
        /// What is wrong with it.
        problem: crate::ToolServerError,
    },
    /// A `[[hooks]]` entry this build cannot run.
    Hook {
        /// The configuration file.
        path: PathBuf,
        /// The entry's place among the `[[hooks]]`, from 0.
        index: usize,
        /// What is wrong with it.
        problem: String,
    },
    /// The declared adapters fail a rule every adapter set obeys; see
    /// [`crate::CatalogError`].
    Catalog(crate::CatalogError),
    /// The file is valid alone, and the environment, `--config` or a flag
    /// made it invalid.
    Overridden(Box<UserConfigError>),
}

impl From<crate::CatalogError> for UserConfigError {
    fn from(err: crate::CatalogError) -> Self {
        Self::Catalog(err)
    }
}

impl fmt::Display for UserConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unreadable { path, detail } => {
                write!(f, "{} could not be read: {detail}", path.display())
            }
            Self::Malformed { path, detail } => {
                write!(
                    f,
                    "{} is not a valid Uniji configuration: {detail}",
                    path.display()
                )
            }
            Self::EmptyField { path, id, field } => {
                write!(f, "{}: agent {id:?} has an empty {field}", path.display())
            }
            Self::IdCarriesSeparator { path, id } => write!(
                f,
                "{}: agent id {id:?} must not contain {:?} or {:?}",
                path.display(),
                crate::ADAPTER_ID_SEPARATOR,
                crate::SERVER_NAME_SEPARATOR
            ),
            Self::UnknownDefault { path, id } => write!(
                f,
                "{}: sessions.agent names agent {id:?}, which this file does not declare",
                path.display()
            ),
            Self::NoDefault { path, ids } => write!(
                f,
                "{}: {} agents are declared ({}), so sessions.agent must name the one a session gets by default",
                path.display(),
                ids.len(),
                ids.join(", ")
            ),
            Self::RelativeRoot { path, key, root } => write!(
                f,
                "{}: {key} entry {:?} must be an absolute path",
                path.display(),
                root.display().to_string()
            ),
            Self::ListenerAddress { path, detail } => {
                write!(f, "{}: listener.address: {detail}", path.display())
            }
            Self::EmptyBackendField { path, id, field } => {
                write!(f, "{}: server {id:?} has an empty {field}", path.display())
            }
            Self::AddressOfKind { path, id, kind } => write!(
                f,
                "{}: server {id:?} is a {kind} server, which is looked up: remove its address",
                path.display()
            ),
            Self::BackendIdCarriesSeparator { path, id } => write!(
                f,
                "{}: server id {id:?} must not contain {:?}",
                path.display(),
                crate::SERVER_NAME_SEPARATOR
            ),
            Self::KindSpecificKey { path, key, table } => write!(
                f,
                "{}: {key} is read only under [{table}]: move it there",
                path.display()
            ),
            Self::SubTableOfAnotherKind {
                path,
                id,
                kind,
                table,
            } => write!(
                f,
                "{}: server {id:?} is of kind {kind}, and [servers.{}.{table}] is read only on kind {table}",
                path.display(),
                key_segment(id)
            ),
            Self::RelayOfKind { path, id, kind } => write!(
                f,
                "{}: the daemon does not relay a {kind} server: remove `relay` from [servers.{}]",
                path.display(),
                key_segment(id)
            ),
            Self::ToolServer {
                path,
                name,
                problem,
            } => write!(f, "{}: tool server {name:?} {problem}", path.display()),
            Self::Hook {
                path,
                index,
                problem,
            } => write!(f, "{}: hooks[{index}]: {problem}", path.display()),
            Self::Catalog(err) => write!(f, "{err}"),
            Self::Overridden(err) => write!(
                f,
                "{err}, once the environment, --config and flags are applied over it"
            ),
        }
    }
}

impl std::error::Error for UserConfigError {}

impl UserConfig {
    /// Read the user's file, treating its absence as an empty configuration.
    ///
    /// Only `NotFound` is the empty case: a file that exists but cannot be
    /// read is a real failure, and reporting it as "no config" would be the
    /// silent degrade this whole surface refuses.
    ///
    /// # Errors
    ///
    /// Fails when the file exists and cannot be read, or is refused by [`Self::parse`].
    pub fn load_from(path: &Path) -> Result<Self, UserConfigError> {
        let source = match std::fs::read_to_string(path) {
            Ok(source) => source,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Self::default()),
            Err(err) => {
                return Err(UserConfigError::Unreadable {
                    path: path.to_path_buf(),
                    detail: err.to_string(),
                });
            }
        };
        Self::parse(&source, path)
    }

    /// Read the file from its one real location, with the environment and
    /// this process's `--config` over it ([`crate::layers`]).
    ///
    /// A platform with no config directory ([`crate::config_path`] returning
    /// `None`) is treated exactly like an absent file, not like an error: the
    /// alternative — falling back to a shared temp directory to have
    /// somewhere to read — is the unsafe fallback this file's location
    /// deliberately does not have. See [`crate::config_dir`].
    ///
    /// # Errors
    ///
    /// Fails when the file cannot be read, or the configuration is refused with
    /// every layer applied.
    pub fn load() -> Result<Self, UserConfigError> {
        crate::layers::Layered::load(&[]).map(|layered| layered.config)
    }

    /// Parse and validate a configuration source.
    ///
    /// `path` is carried purely so every message can name the file; it is not
    /// read.
    ///
    /// # Errors
    ///
    /// Fails when `source` is not valid TOML, not a configuration, or breaks a rule
    /// checkable on the file alone.
    pub fn parse(source: &str, path: &Path) -> Result<Self, UserConfigError> {
        let config: Self = toml::from_str(source).map_err(|err| UserConfigError::Malformed {
            path: path.to_path_buf(),
            detail: err.to_string(),
        })?;
        config.validate(path)?;
        for key in config.unknown_keys() {
            if let Some(renamed) = renamed_key(&key) {
                tracing::warn!(
                    file = %path.display(),
                    key,
                    "ignoring a key the Uniji configuration renamed: write it as {renamed}"
                );
            } else {
                tracing::warn!(
                    file = %path.display(),
                    key,
                    "ignoring an unknown key in the Uniji configuration"
                );
            }
        }
        Ok(config)
    }

    /// Settles each server's unset `relay`: true for a kind `by_default` names, false
    /// otherwise.
    pub fn relay_by_default(&mut self, by_default: impl Fn(&crate::BackendKind) -> bool) {
        for backend in self.backends.values_mut() {
            backend.relay = Some(settled_relay(backend.relay, by_default(&backend.kind)));
        }
    }

    pub(crate) fn from_table(table: toml::Table, path: &Path) -> Result<Self, UserConfigError> {
        let config: Self =
            toml::Value::Table(table)
                .try_into()
                .map_err(|err: toml::de::Error| UserConfigError::Malformed {
                    path: path.to_path_buf(),
                    detail: err.to_string(),
                })?;
        config.validate(path)?;
        Ok(config)
    }

    /// Keys this build does not know, by dotted path. They are ignored rather
    /// than refused so a file written by another build still starts the daemon.
    #[must_use]
    pub fn unknown_keys(&self) -> Vec<String> {
        let under = |table: &str, unknown: &BTreeMap<String, toml::Value>| {
            unknown
                .keys()
                .map(|key| format!("{table}.{key}"))
                .collect::<Vec<_>>()
        };
        let mut keys: Vec<String> = self.unknown.keys().cloned().collect();
        keys.extend(under("sessions", &self.sessions.unknown));
        let plugins = self.plugins.unknown_keys();
        keys.extend(plugins.into_iter().map(|key| format!("plugins.{key}")));
        for (id, adapter) in &self.adapters {
            keys.extend(under(&format!("agents.{id}"), &adapter.unknown));
        }
        keys.extend(under("files", &self.files.unknown));
        keys.extend(under("worktrees", &self.worktrees.unknown));
        keys.extend(under("listener", &self.listener.unknown));
        keys.extend(under("opentunnel", &self.opentunnel.unknown));
        keys.extend(under("redaction", &self.redaction.unknown));
        for (id, backend) in &self.backends {
            let own_table = format!("servers.{id}.{}", backend.kind);
            keys.extend(
                under(&format!("servers.{id}"), &backend.unknown)
                    .into_iter()
                    .filter(|key| *key != own_table),
            );
        }
        keys.extend(under("terminal", &self.terminal.unknown));
        for (server, tool) in &self.tools {
            keys.extend(under(&format!("tools.{server}"), &tool.unknown));
        }
        keys
    }

    /// What to say when no agent is declared: the plain hint, or, when the file still
    /// declares agents under the old `[adapters]` table, that table's new name.
    #[must_use]
    pub fn no_agent_hint(&self) -> String {
        if self.unknown.contains_key("adapters") {
            "no agent is configured: `[adapters]` is now `[agents]`, so rename the table".into()
        } else {
            crate::NO_ADAPTER_HINT.into()
        }
    }

    /// Each adapter's `session-meta`, by id, for the adapters that declare one.
    #[must_use]
    pub fn session_meta(&self) -> Vec<(String, serde_json::Value)> {
        self.adapters
            .iter()
            .filter_map(|(id, adapter)| Some((id.clone(), adapter.session_meta.clone()?)))
            .collect()
    }

    /// Each adapter's `unattended.session-meta`, by id, for the adapters that declare one.
    #[must_use]
    pub fn unattended_session_meta(&self) -> Vec<(String, serde_json::Value)> {
        self.adapters
            .iter()
            .filter_map(|(id, adapter)| {
                let meta = adapter.unattended.session_meta.clone()?;
                Some((id.clone(), meta))
            })
            .collect()
    }

    /// The ids of the adapters that set `force-prompt-suggestions`.
    #[must_use]
    pub fn forcing_prompt_suggestions(&self) -> Vec<String> {
        self.adapters
            .iter()
            .filter(|(_, adapter)| adapter.claude_agent_acp.force_prompt_suggestions)
            .map(|(id, _)| id.clone())
            .collect()
    }

    /// Whether the file asks for anything at all.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.sessions.adapter.is_none()
            && self.adapters.is_empty()
            && self.files.roots.is_empty()
            && self.sessions.directories.is_empty()
            && !self.sessions.auto_title
            && self.listener.address.is_none()
            && self.opentunnel == OpenTunnel::default()
            && self.redaction.adapter_stderr
            && self.sessions.backend.is_none()
            && self.backends.is_empty()
            && self.tools.is_empty()
            && self.hooks.is_empty()
            && self.plugins.folder.is_none()
            && self.plugins.settings().is_empty()
            && self.terminal.glyphs == crate::Glyphs::default()
            && self.terminal.notifications == crate::Notifications::default()
            && self.terminal.session_list == crate::SessionList::default()
            && self.worktrees.exclude_from_backups == Worktrees::default().exclude_from_backups
            && self.worktrees.idle_process_grace_minutes
                == Worktrees::default().idle_process_grace_minutes
    }

    /// The listener address the file declares, read as `--listen` reads one.
    ///
    /// # Errors
    ///
    /// Fails when `listener.address` is neither a port nor `ADDR:PORT`.
    pub fn listener_address(&self, path: &Path) -> Result<Option<SocketAddr>, UserConfigError> {
        self.listener
            .address
            .as_deref()
            .map(parse_listener_address)
            .transpose()
            .map_err(|detail| UserConfigError::ListenerAddress {
                path: path.to_path_buf(),
                detail,
            })
    }

    /// Everything checkable on the file alone: no blank fields, ids that can
    /// round-trip through a session id, absolute roots and a readable listener
    /// address. A duplicate id is already a TOML error.
    fn validate(&self, path: &Path) -> Result<(), UserConfigError> {
        for (id, adapter) in &self.adapters {
            let named: [(&'static str, Option<&String>); 4] = [
                ("id", Some(id)),
                ("name", adapter.name.as_ref()),
                ("description", adapter.description.as_ref()),
                ("command", Some(&adapter.command)),
            ];
            for (field, value) in named {
                if value.is_some_and(|value| value.trim().is_empty()) {
                    return Err(UserConfigError::EmptyField {
                        path: path.to_path_buf(),
                        id: id.clone(),
                        field,
                    });
                }
            }
            if id.contains(crate::AGENT_ID_RESERVED) {
                return Err(UserConfigError::IdCarriesSeparator {
                    path: path.to_path_buf(),
                    id: id.clone(),
                });
            }
            refuse_kind_specific(
                path,
                &format!("agents.{}", key_segment(id)),
                &adapter.unknown,
                &AGENT_KEYS,
            )?;
        }
        for (key, roots) in [
            ("files.roots", &self.files.roots),
            ("sessions.directories", &self.sessions.directories),
        ] {
            if let Some(root) = roots.iter().find(|root| !root.is_absolute()) {
                return Err(UserConfigError::RelativeRoot {
                    path: path.to_path_buf(),
                    key,
                    root: root.clone(),
                });
            }
        }
        if let Some(root) = self.plugins.relative_folder() {
            return Err(UserConfigError::RelativeRoot {
                path: path.to_path_buf(),
                key: "plugins.folder",
                root: root.to_path_buf(),
            });
        }
        self.listener_address(path)?;
        for (index, hook) in self.hooks.iter().enumerate() {
            hook.validate(path, index)?;
        }
        self.validate_tools(path)?;
        self.validate_backends(path)
    }

    fn validate_backends(&self, path: &Path) -> Result<(), UserConfigError> {
        for (id, backend) in &self.backends {
            if id.contains(crate::SERVER_NAME_SEPARATOR) {
                return Err(UserConfigError::BackendIdCarriesSeparator {
                    path: path.to_path_buf(),
                    id: id.clone(),
                });
            }
            if let Some(table) = backend.unknown.get(backend.kind.as_str()) {
                let login = table.as_table().map(|table| table.get("username"));
                if !matches!(login, Some(None | Some(toml::Value::String(_)))) {
                    return Err(UserConfigError::Malformed {
                        path: path.to_path_buf(),
                        detail: format!(
                            "servers.{}.{} must be a table whose username is a string",
                            key_segment(id),
                            backend.kind
                        ),
                    });
                }
            }
            if backend.unknown.contains_key("username") {
                let table = format!("servers.{}", key_segment(id));
                return Err(UserConfigError::KindSpecificKey {
                    path: path.to_path_buf(),
                    key: format!("{table}.username"),
                    table: format!("{table}.{}", backend.kind),
                });
            }
            if backend.relays() {
                refuse_relay(path, id, backend)?;
            }
            let addressed = backend.kind.needs_address();
            if !addressed && !backend.address.is_empty() {
                return Err(UserConfigError::AddressOfKind {
                    path: path.to_path_buf(),
                    id: id.clone(),
                    kind: backend.kind.clone(),
                });
            }
            let named: [(&'static str, Option<&str>); 4] = [
                ("id", Some(id)),
                ("address", addressed.then_some(&backend.address)),
                ("name", backend.name.as_deref()),
                ("username", backend.username()),
            ];
            for (field, value) in named {
                if value.is_some_and(|value| value.trim().is_empty()) {
                    return Err(UserConfigError::EmptyBackendField {
                        path: path.to_path_buf(),
                        id: id.clone(),
                        field,
                    });
                }
            }
            let declares_ssh = backend
                .ssh
                .as_ref()
                .is_some_and(|ssh| *ssh != crate::SshServer::default());
            if declares_ssh && backend.kind != crate::BackendKind::SSH {
                return Err(UserConfigError::SubTableOfAnotherKind {
                    path: path.to_path_buf(),
                    id: id.clone(),
                    kind: backend.kind.clone(),
                    table: crate::BackendKind::SSH,
                });
            }
            refuse_kind_specific(
                path,
                &format!("servers.{}", key_segment(id)),
                &backend.unknown,
                &SERVER_KEYS,
            )?;
        }
        Ok(())
    }

    /// The adapters this file declares; none when it declares none.
    ///
    /// `path` names the file in any error; pass the path the config was read
    /// from.
    ///
    /// # Errors
    ///
    /// Fails when `sessions.agent` names an adapter the file does not declare,
    /// or several are declared and none is named.
    pub fn resolve(&self, path: &Path) -> Result<crate::catalog::AdapterCatalog, UserConfigError> {
        let adapters = self
            .adapters
            .iter()
            .map(|(id, user)| crate::catalog::CatalogAdapter {
                id: id.clone(),
                name: user.name.clone().unwrap_or_else(|| id.clone()),
                description: user.description.clone().unwrap_or_else(|| id.clone()),
                command: user.command.clone(),
            })
            .collect();

        crate::catalog::AdapterCatalog::from_parts(adapters, self.sessions.adapter.clone()).map_err(
            |err| match err {
                crate::CatalogError::UnknownDefault { id } => UserConfigError::UnknownDefault {
                    path: path.to_path_buf(),
                    id,
                },
                crate::CatalogError::NoDefault { ids } => UserConfigError::NoDefault {
                    path: path.to_path_buf(),
                    ids,
                },
                other => UserConfigError::Catalog(other),
            },
        )
    }

    /// [`Self::resolve`] against the file's real location.
    ///
    /// On the platforms Uniji supports, [`crate::config_path`] is always
    /// `Some`; the placeholder below only stands in for a message on the
    /// platform-with-no-config-dir case, which reaches here at all only if a
    /// caller resolves a hand-built (non-empty) configuration directly rather
    /// than going through [`Self::load`] — [`Self::load`] itself never
    /// reaches this path with anything but an empty, unfailing config.
    pub(crate) fn resolve_default(
        &self,
    ) -> Result<crate::catalog::AdapterCatalog, UserConfigError> {
        let path = crate::config_path();
        let path = path
            .as_deref()
            .unwrap_or_else(|| Path::new("uniji/config.toml"));
        self.resolve(path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(source: &str) -> Result<UserConfig, UserConfigError> {
        UserConfig::parse(source, Path::new("/home/u/.config/uniji/config.toml"))
    }

    fn resolve(source: &str) -> Result<crate::catalog::AdapterCatalog, UserConfigError> {
        let path = Path::new("/home/u/.config/uniji/config.toml");
        parse(source).expect("parses").resolve(path)
    }

    #[test]
    fn adapter_stderr_is_redacted_unless_the_file_says_otherwise() {
        let default = parse("").unwrap();
        assert!(default.redaction.adapter_stderr);
        assert!(default.is_empty());
        let off = parse("[redaction]\nagent-stderr = false").unwrap();
        assert!(!off.redaction.adapter_stderr);
        assert!(!off.is_empty());
        assert_eq!(off.unknown_keys(), Vec::<String>::new());
    }

    #[test]
    fn a_file_holding_only_worktrees_or_the_session_list_is_not_empty() {
        for source in [
            "[worktrees]\nexclude-from-backups = true",
            "[worktrees]\nidle-process-grace-minutes = 5",
            "[terminal]\nsession-list = \"pinned\"",
        ] {
            assert!(!parse(source).unwrap().is_empty(), "{source}");
        }
    }

    #[test]
    fn sessions_are_titled_automatically_only_when_the_file_says_so() {
        assert!(!parse("").unwrap().sessions.auto_title);
        let set = parse("[sessions]\nauto-title = true").unwrap();
        assert!(set.sessions.auto_title);
        assert!(!set.is_empty());
        assert_eq!(set.unknown_keys(), Vec::<String>::new());
    }

    #[test]
    fn worktrees_stay_in_backups_unless_the_file_says_otherwise() {
        assert!(!parse("").unwrap().worktrees.exclude_from_backups);
        let set = parse("[worktrees]\nexclude-from-backups = true").unwrap();
        assert!(set.worktrees.exclude_from_backups);
    }

    #[test]
    fn an_idle_process_keeps_a_worktree_for_an_hour_unless_the_file_says_otherwise() {
        assert_eq!(parse("").unwrap().worktrees.idle_process_grace_minutes, 60);
        let set = parse("[worktrees]\nidle-process-grace-minutes = 5").unwrap();
        assert_eq!(set.worktrees.idle_process_grace_minutes, 5);
    }

    #[test]
    fn a_missing_file_is_an_empty_config() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("uniji").join("config.toml");
        let config = UserConfig::load_from(&path).expect("absence is not an error");
        assert!(config.is_empty());
    }

    /// Uniji owns no file next to the user's — reading must not create one.
    #[test]
    fn reading_an_absent_file_writes_nothing() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("uniji").join("config.toml");
        UserConfig::load_from(&path).expect("absence is not an error");
        assert!(!path.exists(), "Uniji must not create the config file");
        assert!(
            !path.parent().expect("has a parent").exists(),
            "Uniji must not create the config directory"
        );
    }

    #[test]
    fn parses_every_table_of_the_documented_shape() {
        let config = parse(
            r#"
            [sessions]
            agent = "codex"

            [files]
            roots = ["/home/u/Code"]

            [agents.codex]
            name = "Codex ACP"
            description = "d"
            command = "my-codex"

            [agents.claude]
            command = "my-claude"

            [worktrees]
            exclude-from-backups = true

            [listener]
            address = "0.0.0.0:8420"

            [opentunnel]
            on = true
            server = "https://tunnel.example"
            "#,
        )
        .expect("parses");
        assert_eq!(config.sessions.adapter.as_deref(), Some("codex"));
        assert_eq!(config.adapters["codex"].command, "my-codex");
        assert_eq!(config.adapters["codex"].name.as_deref(), Some("Codex ACP"));
        assert_eq!(config.files.roots, [PathBuf::from("/home/u/Code")]);
        assert!(config.worktrees.exclude_from_backups);
        assert_eq!(config.listener.address.as_deref(), Some("0.0.0.0:8420"));
        assert!(config.opentunnel.on);
        assert_eq!(
            config.opentunnel.server.as_deref(),
            Some("https://tunnel.example")
        );
        assert_eq!(config.unknown_keys(), Vec::<String>::new());
    }

    #[test]
    fn opentunnel_is_off_until_the_file_turns_it_on() {
        let config = parse("").expect("parses");
        assert!(!config.opentunnel.on);
        assert_eq!(config.opentunnel.server, None);
    }

    #[test]
    fn force_prompt_suggestions_is_on_unless_an_adapter_turns_it_off() {
        let config = parse(
            r#"
            [sessions]
            agent = "claude"

            [agents.claude]
            command = "claude-agent-acp"

            [agents.codex]
            command = "codex-acp"

            [agents.codex.claude-agent-acp]
            force-prompt-suggestions = false
            "#,
        )
        .expect("parses");
        assert_eq!(config.forcing_prompt_suggestions(), ["claude"]);
        assert_eq!(config.unknown_keys(), Vec::<String>::new());
        assert_eq!(
            parse("").unwrap().forcing_prompt_suggestions(),
            Vec::<String>::new()
        );
    }

    #[test]
    fn a_kind_specific_key_outside_its_sub_table_is_refused() {
        let cases = [
            (
                "[agents.claude]\ncommand = \"c\"\nforce-prompt-suggestions = false\n",
                "agents.claude.force-prompt-suggestions",
                "agents.claude.claude-agent-acp",
            ),
            (
                "[servers.box]\nkind = \"ssh\"\naddress = \"box\"\ncommand = \"uniji\"\n",
                "servers.box.command",
                "servers.box.ssh",
            ),
            (
                "[servers.box]\nkind = \"ssh\"\naddress = \"box\"\ninstance = \"work\"\n",
                "servers.box.instance",
                "servers.box.ssh",
            ),
            (
                "[servers.dash]\nkind = \"dashboard\"\naddress = \"dash\"\nusername = \"op\"\n",
                "servers.dash.username",
                "servers.dash.dashboard",
            ),
        ];
        for (source, key, table) in cases {
            let Err(UserConfigError::KindSpecificKey {
                key: refused,
                table: home,
                ..
            }) = parse(source)
            else {
                panic!("{source} was not refused for {key}");
            };
            assert_eq!((refused.as_str(), home.as_str()), (key, table));
        }
    }

    #[test]
    fn relay_is_refused_on_an_ssh_server_and_kept_on_a_daemon() {
        assert!(matches!(
            parse("[servers.box]\nkind = \"ssh\"\naddress = \"b\"\nrelay = true\n"),
            Err(UserConfigError::RelayOfKind { .. })
        ));
        let daemon =
            parse("[servers.desk]\nkind = \"uniji\"\naddress = \"ws://d\"\nrelay = true\n")
                .expect("a daemon may be relayed");
        assert!(daemon.backends["desk"].is_relayed());
    }

    #[test]
    fn an_unset_relay_settles_by_kind_and_a_written_one_stands() {
        let mut config = parse(
            r#"
            [servers.unset]
            kind = "translated"
            address = "a"

            [servers.kept-off]
            kind = "translated"
            address = "b"
            relay = false

            [servers.box]
            kind = "dashboard"
            address = "c"
            relay = true

            [servers.direct]
            kind = "uniji"
            address = "wss://d"
            "#,
        )
        .expect("parses");
        assert!(
            config
                .backends
                .values()
                .all(|backend| backend.relay != Some(true) || backend.kind.as_str() == "dashboard")
        );
        config.relay_by_default(|kind| kind.as_str() == "translated");
        let relay = |id: &str| config.backends[id].relay;
        assert_eq!(relay("unset"), Some(true));
        assert_eq!(relay("kept-off"), Some(false));
        assert_eq!(relay("box"), Some(true));
        assert_eq!(relay("direct"), Some(false));
    }

    #[test]
    fn a_username_that_is_no_string_is_refused() {
        for table in ["username = 3", "username = [\"op\"]"] {
            let source = format!(
                "[servers.dash]\nkind = \"dashboard\"\naddress = \"d\"\n[servers.dash.dashboard]\n{table}\n"
            );
            assert!(matches!(
                parse(&source),
                Err(UserConfigError::Malformed { .. })
            ));
        }
    }

    #[test]
    fn a_kind_specific_sub_table_reads_its_keys_and_refuses_any_other() {
        let config = parse(
            "[servers.box]\nkind = \"ssh\"\naddress = \"box\"\n\
             [servers.box.ssh]\ncommand = \"/opt/uniji\"\ninstance = \"work\"\n",
        )
        .expect("parses");
        let server = &config.backends["box"];
        assert_eq!(server.ssh_command(), Some("/opt/uniji"));
        assert_eq!(server.ssh_instance(), Some("work"));
        for source in [
            "[servers.box]\nkind = \"ssh\"\naddress = \"box\"\n[servers.box.ssh]\nname = \"x\"\n",
            "[agents.c]\ncommand = \"c\"\n[agents.c.claude-agent-acp]\ncommand = \"x\"\n",
        ] {
            assert!(
                matches!(parse(source), Err(UserConfigError::Malformed { .. })),
                "{source}"
            );
        }
    }

    #[test]
    fn a_refusal_names_a_dotted_id_as_a_header_that_can_be_pasted() {
        let Err(refused) =
            parse("[servers.\"work.box\"]\nkind = \"ssh\"\naddress = \"b\"\ncommand = \"uniji\"\n")
        else {
            panic!("not refused");
        };
        assert!(
            refused.to_string().ends_with(
                "servers.\"work.box\".command is read only under [servers.\"work.box\".ssh]: move it there"
            ),
            "{refused}"
        );
    }

    #[test]
    fn an_emptied_ssh_sub_table_does_not_hold_a_server_to_ssh() {
        parse("[servers.work]\nkind = \"uniji\"\naddress = \"wss://work\"\n[servers.work.ssh]\n")
            .expect("an empty sub-table carries no key the kind ignores");
    }

    #[test]
    fn a_server_of_another_kind_refuses_the_ssh_sub_table() {
        let refused = parse(
            "[servers.work]\nkind = \"uniji\"\naddress = \"wss://work\"\n\
             [servers.work.ssh]\ninstance = \"work\"\n",
        )
        .expect_err("refused");
        assert!(
            matches!(
                &refused,
                UserConfigError::SubTableOfAnotherKind { id, kind, .. }
                    if id == "work" && *kind == crate::BackendKind::UNIJI
            ),
            "{refused:?}"
        );
        assert!(
            refused.to_string().ends_with(
                "server \"work\" is of kind uniji, and [servers.work.ssh] is read only on kind ssh"
            ),
            "{refused}"
        );
    }

    #[test]
    fn session_meta_is_read_as_json_per_adapter() {
        let config = parse(
            r#"
            [sessions]
            agent = "claude"

            [agents.claude]
            command = "c"

            [agents.claude.session-meta.claudeCode.options.extraArgs]
            thinking-display = "summarized"

            [agents.codex]
            command = "x"
            "#,
        )
        .expect("parses");
        assert_eq!(
            config.session_meta(),
            [(
                "claude".to_string(),
                serde_json::json!({
                    "claudeCode": {"options": {"extraArgs": {"thinking-display": "summarized"}}}
                })
            )]
        );
        assert_eq!(config.unknown_keys(), Vec::<String>::new());
    }

    #[test]
    fn unattended_session_meta_is_read_apart_from_the_base() {
        let config = parse(
            r#"
            [sessions]
            agent = "claude"

            [agents.claude]
            command = "c"

            [agents.claude.session-meta.claudeCode.options.env]
            A = "1"

            [agents.claude.unattended.session-meta.claudeCode.options.env]
            CLAUDE_CODE_AUTO_COMPACT_WINDOW = "400000"

            [agents.codex]
            command = "x"
            "#,
        )
        .expect("parses");
        assert_eq!(
            config.unattended_session_meta(),
            [(
                "claude".to_string(),
                serde_json::json!({
                    "claudeCode": {"options": {"env": {"CLAUDE_CODE_AUTO_COMPACT_WINDOW": "400000"}}}
                })
            )]
        );
        assert_eq!(
            config.session_meta(),
            [(
                "claude".to_string(),
                serde_json::json!({"claudeCode": {"options": {"env": {"A": "1"}}}})
            )]
        );
    }

    #[test]
    fn an_unknown_key_under_unattended_fails_to_load() {
        let error = parse(
            r#"
            [agents.claude]
            command = "c"

            [agents.claude.unattended]
            sesion-meta = { a = 1 }
            "#,
        )
        .expect_err("refused");
        assert!(error.to_string().contains("sesion-meta"), "{error}");
    }

    #[test]
    fn a_renamed_key_names_its_new_spelling_and_no_other_key_does() {
        for (old, new) in [
            ("adapters", "agents"),
            ("adapters.claude.command", "agents.claude.command"),
            ("backends.desk.kind", "servers.desk.kind"),
            ("sessions.adapter", "sessions.agent"),
            ("sessions.backend", "sessions.server"),
            ("redaction.adapter-stderr", "redaction.agent-stderr"),
        ] {
            assert_eq!(renamed_key(old).as_deref(), Some(new), "{old}");
        }
        for other in [
            "surprise",
            "adaptersx",
            "sessions.adapters",
            "agents.claude",
        ] {
            assert_eq!(renamed_key(other), None, "{other}");
        }
    }

    #[test]
    fn an_old_adapters_table_reads_as_no_agent_and_the_hint_names_the_rename() {
        let config = parse("[adapters.claude]\ncommand = \"c\"\n").expect("parses");
        assert!(config.adapters.is_empty());
        assert!(
            config
                .no_agent_hint()
                .contains("`[adapters]` is now `[agents]`"),
            "{}",
            config.no_agent_hint()
        );
        assert_eq!(
            parse("").expect("parses").no_agent_hint(),
            crate::NO_ADAPTER_HINT
        );
    }

    #[test]
    fn an_unknown_key_is_ignored_and_named_by_its_path() {
        let config = parse(
            r#"
            surprise = 1

            [sessions]
            adapter = "work"

            [agents.claude]
            command = "c"
            install = "mise use -g node@22"
            "#,
        )
        .expect("parses");
        assert_eq!(config.adapters["claude"].command, "c");
        assert_eq!(
            config.unknown_keys(),
            ["surprise", "sessions.adapter", "agents.claude.install"]
        );
    }

    #[test]
    fn a_snake_case_key_is_not_its_kebab_case_spelling() {
        let config = parse("[worktrees]\nexclude_from_backups = true").expect("parses");
        assert!(!config.worktrees.exclude_from_backups);
        assert_eq!(config.unknown_keys(), ["worktrees.exclude_from_backups"]);
    }

    #[test]
    fn an_empty_field_is_refused_and_named() {
        let err = parse("[agents.claude]\ncommand = \"   \"\n").expect_err("refuses");
        let message = err.to_string();
        assert!(
            message.contains("/home/u/.config/uniji/config.toml"),
            "{message}"
        );
        assert!(message.contains("command"), "{message}");
        assert!(message.contains("empty"), "{message}");
    }

    #[test]
    fn an_empty_id_is_refused() {
        let err = parse("[agents.\"\"]\ncommand = \"c\"\n").expect_err("refuses");
        assert!(
            matches!(err, UserConfigError::EmptyField { field: "id", .. }),
            "{err:?}"
        );
    }

    /// The same injectivity rule `--agent` ids and catalog ids obey —
    /// session ids are `<adapter>:<generation>:<acp id>`.
    #[test]
    fn an_id_carrying_the_session_separator_is_refused() {
        for id in ["a:b", "a/b"] {
            let err = parse(&format!("[agents.\"{id}\"]\ncommand = \"c\"\n")).expect_err("refuses");
            assert!(
                matches!(err, UserConfigError::IdCarriesSeparator { .. }),
                "{err:?}"
            );
        }
    }

    /// The hub names a relayed server's agents `<server>/<agent>`.
    #[test]
    fn a_server_id_carrying_the_name_separator_is_refused() {
        let err =
            parse("[servers.\"a/b\"]\nkind = \"other\"\naddress = \"x\"\n").expect_err("refuses");
        assert!(
            matches!(err, UserConfigError::BackendIdCarriesSeparator { .. }),
            "{err:?}"
        );
    }

    #[test]
    fn a_duplicate_id_is_a_toml_error() {
        let err = parse("[agents.claude]\ncommand = \"one\"\n[agents.claude]\ncommand = \"two\"\n")
            .expect_err("refuses");
        assert!(matches!(err, UserConfigError::Malformed { .. }), "{err:?}");
    }

    #[test]
    fn a_present_file_is_read_from_disk() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("config.toml");
        std::fs::write(&path, "[agents.claude]\ncommand = \"mine\"\n").expect("writes fixture");
        let config = UserConfig::load_from(&path).expect("loads");
        assert_eq!(config.adapters["claude"].command, "mine");
    }

    #[test]
    fn no_config_resolves_to_an_empty_catalog() {
        let catalog = resolve("").expect("resolves");
        assert_eq!(catalog.adapters(), []);
        assert!(catalog.default_adapter().is_none());
        assert_eq!(catalog.declared(), []);
    }

    #[test]
    fn one_adapter_is_the_default_without_sessions_adapter() {
        let catalog = resolve("[agents.only]\ncommand = \"x\"\n").expect("resolves");
        assert_eq!(catalog.declared()[0].name, "only");
    }

    #[test]
    fn sessions_adapter_leads_the_advertised_set() {
        let catalog = resolve(
            "[sessions]\nagent = \"b\"\n[agents.a]\ncommand = \"x\"\n[agents.b]\ncommand = \"y\"\n",
        )
        .expect("resolves");
        let names: Vec<_> = catalog.declared().into_iter().map(|a| a.name).collect();
        assert_eq!(names, ["b", "a"]);
    }

    #[test]
    fn several_adapters_without_sessions_adapter_are_refused_naming_the_key() {
        let err = resolve("[agents.b]\ncommand = \"y\"\n[agents.a]\ncommand = \"x\"\n")
            .expect_err("refuses");
        assert!(matches!(err, UserConfigError::NoDefault { .. }), "{err:?}");
        let message = err.to_string();
        assert!(message.contains("sessions.agent"), "{message}");
        assert!(
            message.contains("/home/u/.config/uniji/config.toml"),
            "{message}"
        );
    }

    #[test]
    fn the_order_of_the_adapter_tables_decides_nothing() {
        let forward = "[sessions]\nagent = \"m\"\n[agents.z]\ncommand = \"1\"\n[agents.m]\ncommand = \"2\"\n[agents.a]\ncommand = \"3\"\n";
        let backward = "[sessions]\nagent = \"m\"\n[agents.a]\ncommand = \"3\"\n[agents.m]\ncommand = \"2\"\n[agents.z]\ncommand = \"1\"\n";
        assert_eq!(
            resolve(forward).expect("resolves"),
            resolve(backward).expect("resolves")
        );
    }

    #[test]
    fn a_default_naming_no_adapter_is_refused() {
        for source in [
            "[sessions]\nagent = \"nope\"",
            "[sessions]\nagent = \"nope\"\n[agents.a]\ncommand = \"x\"\n",
        ] {
            let err = resolve(source).expect_err("refuses");
            assert!(
                matches!(err, UserConfigError::UnknownDefault { .. }),
                "{err:?}"
            );
            assert!(err.to_string().contains("sessions.agent"), "{err}");
        }
    }

    #[test]
    fn an_adapter_without_a_command_fails_to_parse() {
        let err = parse("[agents.mine]\nname = \"Mine\"\n").expect_err("refuses");
        assert!(err.to_string().contains("command"), "{err}");
    }

    #[test]
    fn browsable_roots_are_read_as_written() {
        let config = parse(r#"files.roots = ["/home/u/Code", "/srv/work"]"#).expect("parses");
        assert_eq!(
            config.files.roots,
            [PathBuf::from("/home/u/Code"), PathBuf::from("/srv/work")]
        );
        assert!(
            !config.is_empty(),
            "a file declaring roots asks for something"
        );
    }

    /// A root that moves with the daemon's launch directory is not a boundary.
    #[test]
    fn a_relative_root_is_refused() {
        let err = parse("[files]\nroots = [\"Code\"]").expect_err("refuses");
        assert!(
            matches!(err, UserConfigError::RelativeRoot { .. }),
            "{err:?}"
        );
        assert!(
            err.to_string()
                .contains("/home/u/.config/uniji/config.toml"),
            "the message names the file to fix: {err}"
        );
    }

    #[test]
    fn session_directories_are_read_in_order() {
        let config =
            parse("[sessions]\ndirectories = [\"/srv/notes\", \"/home/u/lib\"]\n").expect("parses");
        assert_eq!(
            config.sessions.directories,
            [PathBuf::from("/srv/notes"), PathBuf::from("/home/u/lib")]
        );
        assert!(!config.is_empty());
        assert_eq!(config.unknown_keys(), Vec::<String>::new());
    }

    #[test]
    fn a_relative_session_directory_is_refused_by_its_key() {
        let err = parse("[sessions]\ndirectories = [\"/srv\", \"notes\"]\n").expect_err("refuses");
        assert!(
            matches!(
                &err,
                UserConfigError::RelativeRoot { key: "sessions.directories", root, .. }
                    if root == Path::new("notes")
            ),
            "{err:?}"
        );
        assert!(
            err.to_string()
                .contains("sessions.directories entry \"notes\""),
            "{err}"
        );
    }

    #[test]
    fn a_listener_address_reads_as_listen_does() {
        let path = Path::new("/tmp/config.toml");
        let port = parse("[listener]\naddress = \"8420\"").expect("parses");
        assert_eq!(
            port.listener_address(path).expect("reads"),
            Some(SocketAddr::from((Ipv4Addr::LOCALHOST, 8420)))
        );
        let wide = parse("[listener]\naddress = \"0.0.0.0:8420\"").expect("parses");
        assert_eq!(
            wide.listener_address(path).expect("reads"),
            Some("0.0.0.0:8420".parse().expect("an address"))
        );
        assert_eq!(parse("").expect("parses").listener_address(path), Ok(None));
    }

    #[test]
    fn an_unreadable_listener_address_is_refused_naming_the_key() {
        let err = parse("[listener]\naddress = \"everywhere\"").expect_err("refuses");
        assert!(
            matches!(err, UserConfigError::ListenerAddress { .. }),
            "{err:?}"
        );
        assert!(err.to_string().contains("listener.address"), "{err}");
    }

    #[test]
    fn a_backend_reads_every_key_and_sessions_backend_names_one() {
        let config = parse(
            r#"
            [sessions]
            server = "work"

            [servers.work]
            kind = "uniji"
            address = "wss://work.example.ts.net"

            [servers.dash]
            kind = "dashboard"
            address = "https://dash.example.ts.net"
            name = "Dashboard"
            off = true
            relay = true

            [servers.dash.dashboard]
            username = "operator"
            "#,
        )
        .expect("parses");
        assert_eq!(config.sessions.backend.as_deref(), Some("work"));
        let work = &config.backends["work"];
        assert_eq!(work.kind, crate::BackendKind::UNIJI);
        assert_eq!(work.address, "wss://work.example.ts.net");
        assert_eq!(work.name_or("work"), "work");
        assert!(!work.off);
        let dash = &config.backends["dash"];
        assert_eq!(dash.kind.as_str(), "dashboard");
        assert_eq!(dash.name_or("dash"), "Dashboard");
        assert_eq!(dash.username(), Some("operator"));
        assert!(dash.off);
        assert!(dash.relays() && !dash.is_relayed());
        assert_eq!(config.unknown_keys(), Vec::<String>::new());
        assert!(!config.is_empty());
    }

    /// No secret is declared: one written in the table is an unknown key, not a
    /// credential.
    #[test]
    fn a_secret_in_a_backend_table_is_warned_as_unknown() {
        let config = parse(
            "[servers.work]\nkind = \"uniji\"\naddress = \"wss://t\"\ntoken = \"t\"\npassword = \"p\"\n",
        )
        .expect("parses");
        assert_eq!(
            config.unknown_keys(),
            ["servers.work.password", "servers.work.token"]
        );
    }

    #[test]
    fn a_backend_of_a_misspelled_kind_or_without_an_address_is_refused() {
        let err = parse("[servers.a]\nkind = \"Other\"\naddress = \"x\"\n").expect_err("refuses");
        assert!(matches!(err, UserConfigError::Malformed { .. }), "{err:?}");
        let err = parse("[servers.a]\nkind = \"other\"\n").expect_err("refuses");
        assert!(err.to_string().contains("address"), "{err}");
    }

    #[test]
    fn an_empty_backend_field_is_refused_and_named() {
        let err = parse("[servers.a]\nkind = \"other\"\naddress = \" \"\n").expect_err("refuses");
        assert!(
            matches!(
                err,
                UserConfigError::EmptyBackendField {
                    field: "address",
                    ..
                }
            ),
            "{err:?}"
        );
        assert!(err.to_string().contains("server \"a\""), "{err}");
    }

    /// The daemon reads none of it, so a backend never decides whether a
    /// daemon starts.
    #[test]
    fn backends_leave_the_adapter_catalog_alone() {
        let catalog = resolve(
            "[sessions]\nserver = \"nowhere\"\n[servers.a]\nkind = \"other\"\naddress = \"x\"\n",
        )
        .expect("resolves");
        assert_eq!(catalog.adapters(), []);
    }

    #[test]
    fn a_turn_end_hook_reads_its_keys_in_file_order() {
        let config = parse(
            "[[hooks]]\nevent = \"Stop\"\ncommand = \"~/bin/a --x\"\ntimeout = 5\non-failure = \"deny\"\n\
             [[hooks]]\nevent = \"Stop\"\ncommand = \"b\"\n",
        )
        .unwrap();
        let [first, second] = config.hooks.as_slice() else {
            panic!("two hooks: {:?}", config.hooks);
        };
        assert_eq!(first.event, crate::HookEvent::Stop);
        assert_eq!(first.timeout_seconds(), 5);
        assert_eq!(first.failure(), crate::OnFailure::Deny);
        assert_eq!(second.command.as_deref(), Some("b"));
        assert_eq!(second.timeout_seconds(), crate::DEFAULT_TIMEOUT_SECONDS);
        assert_eq!(second.failure(), crate::OnFailure::Allow);
        assert!(!config.is_empty());
    }

    #[test]
    fn an_unknown_event_refuses_the_file() {
        let err =
            parse("[[hooks]]\nevent = \"turn.begin\"\ncommand = \"b\"\n").expect_err("refuses");
        assert!(matches!(err, UserConfigError::Malformed { .. }), "{err:?}");
        assert!(err.to_string().contains("turn.begin"), "{err}");
    }

    #[test]
    fn a_followup_or_skill_reads_as_its_handler() {
        let config = parse(
            "[[hooks]]\nevent = \"Stop\"\nfollowup = \"check it\"\n\
             [[hooks]]\nevent = \"Stop\"\nskill = \"verification\"\n",
        )
        .unwrap();
        let handlers: Vec<_> = config.hooks.iter().map(crate::Hook::handler).collect();
        assert_eq!(
            handlers,
            [
                Some(crate::Handler::Followup("check it")),
                Some(crate::Handler::Skill("verification"))
            ]
        );
    }

    #[test]
    fn a_followup_or_skill_on_an_event_where_no_turn_starts_is_refused() {
        for handler in ["followup = \"x\"", "skill = \"x\""] {
            for event in ["SessionEnd", "DaemonStart"] {
                let source = format!("[[hooks]]\nevent = \"{event}\"\n{handler}\n");
                let err = parse(&source).expect_err("refuses");
                assert!(
                    matches!(err, UserConfigError::Hook { index: 0, .. }),
                    "{event} {handler}: {err:?}"
                );
                assert!(err.to_string().contains("a turn can start"), "{err}");
            }
            let source = format!("[[hooks]]\nevent = \"PreArchive\"\n{handler}\n");
            let err = parse(&source).expect_err("refuses");
            assert!(err.to_string().contains("not run on"), "{err}");
        }
    }

    #[test]
    fn a_side_chat_hook_reads_its_keys_and_defaults_to_the_sessions_own() {
        let config = parse(
            "[[hooks]]\nevent = \"Stop\"\n\
             side-chat = { agent = \"claude\", model = \"haiku\", prompt = \"Check.\", context = \"tail\", mode = \"edit\" }\n\
             [[hooks]]\nevent = \"Stop\"\nside-chat = { prompt = \"Check.\" }\n\
             [[hooks]]\nevent = \"Stop\"\nside-chat = { prompt = \"Check.\", mode = \"testing\" }\n",
        )
        .unwrap();
        let [first, second, third] = config.hooks.as_slice() else {
            panic!("three hooks: {:?}", config.hooks);
        };
        let chat = third.side_chat.as_ref().expect("a side chat");
        assert_eq!(chat.mode, crate::SideChatMode::Preset("testing".into()));
        let chat = first.side_chat.as_ref().expect("a side chat");
        assert_eq!(chat.agent.as_deref(), Some("claude"));
        assert_eq!(chat.model.as_deref(), Some("haiku"));
        assert_eq!(chat.context, crate::SideChatContext::Tail);
        assert_eq!(chat.mode, crate::SideChatMode::Edit);
        let chat = second.side_chat.as_ref().expect("a side chat");
        assert_eq!((chat.agent.as_deref(), chat.model.as_deref()), (None, None));
        assert_eq!(chat.context, crate::SideChatContext::Fork);
        assert_eq!(chat.mode, crate::SideChatMode::ReadOnly);
        assert_eq!(second.command, None);
    }

    #[test]
    fn a_hook_has_exactly_one_handler() {
        for (handlers, said) in [
            (
                "command = \"b\"\nside-chat = { prompt = \"x\" }",
                "exactly one",
            ),
            ("command = \"b\"\nfollowup = \"x\"", "exactly one"),
            ("command = \"b\"\nskill = \"x\"", "exactly one"),
            ("", "exactly one of"),
            (
                "side-chat = { prompt = \" \" }",
                "`side-chat.prompt` is empty",
            ),
            (
                "side-chat = { prompt = \"x\", model = \"\" }",
                "named or left out",
            ),
            (
                "side-chat = { prompt = \"x\", mode = \"\" }",
                "`side-chat.mode` is empty",
            ),
        ] {
            let source = format!("[[hooks]]\nevent = \"Stop\"\n{handlers}\n");
            let err = parse(&source).expect_err("refuses");
            assert!(
                matches!(err, UserConfigError::Hook { index: 0, .. }),
                "{handlers}: {err:?}"
            );
            assert!(err.to_string().contains(said), "{handlers}: {err}");
        }
        let err = parse("[[hooks]]\nevent = \"PreArchive\"\nside-chat = { prompt = \"x\" }\n")
            .expect_err("refuses");
        assert!(err.to_string().contains("does not run on"), "{err}");
        let err =
            parse("[[hooks]]\nevent = \"Stop\"\ncommand = \"b\"\nside-chat = { agent = \"a\" }\n")
                .expect_err("refuses");
        assert!(matches!(err, UserConfigError::Malformed { .. }), "{err:?}");
    }

    #[test]
    fn a_session_title_hook_is_a_command_or_a_side_chat_and_refuses_when_it_fails() {
        let config = parse(
            "[[hooks]]\nevent = \"SessionTitle\"\ncommand = \"b\"\n\
             [[hooks]]\nevent = \"SessionTitle\"\nside-chat = { prompt = \"Title it.\" }\n",
        )
        .unwrap();
        for hook in &config.hooks {
            assert_eq!(hook.failure(), crate::OnFailure::Deny);
            assert_eq!(hook.timeout_seconds(), crate::DEFAULT_TIMEOUT_SECONDS);
            assert!(!hook.event.notifies_plugins());
        }
        for handler in ["followup = \"x\"", "skill = \"x\""] {
            let source = format!("[[hooks]]\nevent = \"SessionTitle\"\n{handler}\n");
            let err = parse(&source).expect_err("refuses");
            assert!(err.to_string().contains("a turn can start"), "{err}");
        }
    }

    #[test]
    fn a_post_archive_hook_is_an_observing_command() {
        let config = parse("[[hooks]]\nevent = \"PostArchive\"\ncommand = \"b\"\n").unwrap();
        assert_eq!(
            config.hooks[0].timeout_seconds(),
            crate::OBSERVER_TIMEOUT_SECONDS
        );
        for refused in [
            "followup = \"x\"",
            "side-chat = { prompt = \"x\" }",
            "command = \"b\"\non-failure = \"deny\"",
        ] {
            let source = format!("[[hooks]]\nevent = \"PostArchive\"\n{refused}\n");
            parse(&source).expect_err(refused);
        }
    }

    #[test]
    fn a_post_worktree_create_hook_is_a_command_that_refuses_when_it_fails() {
        let event = "[[hooks]]\nevent = \"PostWorktreeCreate\"\n";
        let config = parse(&format!("{event}command = \"b\"\n")).unwrap();
        assert_eq!(config.hooks[0].failure(), crate::OnFailure::Deny);
        assert!(!config.hooks[0].event.notifies_plugins());
        for refused in ["followup = \"x\"", "side-chat = { prompt = \"x\" }"] {
            parse(&format!("{event}{refused}\n")).expect_err(refused);
        }
    }

    #[test]
    fn a_hook_this_build_cannot_run_is_refused_and_named() {
        for (extra, event) in [
            ("tool = \"shell\"", "Stop"),
            ("source = \"new\"", "Stop"),
            ("timeout = 0", "Stop"),
            ("", "SessionEnd"),
        ] {
            let source = format!("[[hooks]]\nevent = \"{event}\"\ncommand = \"b\"\n{extra}\n");
            let err = parse(&source).expect_err("refuses");
            assert!(
                matches!(err, UserConfigError::Hook { index: 0, .. }),
                "{extra}: {err:?}"
            );
            assert!(err.to_string().contains("hooks[0]"), "{err}");
        }
        let err = parse("[[hooks]]\nevent = \"Stop\"\ncommand = \" \"\n").expect_err("refuses");
        assert!(err.to_string().contains("`command` is empty"), "{err}");
        let err = parse("[[hooks]]\nevent = \"Stop\"\ncommand = \"''\"\n").expect_err("refuses");
        assert!(err.to_string().contains("`command` is empty"), "{err}");
    }
}
