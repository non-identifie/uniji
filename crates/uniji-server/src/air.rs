//! The names of `JetBrains` AIR's private extension that a Uniji server
//! declares to its agents, reads from them or sends them. Every use goes through
//! [`AirName`], since the release check compares this list with what an
//! adapter's package spells.
//! Specified in the ACP backend page, § claude-agent-acp's AIR extension.

use agent_client_protocol::v1::schema::Meta;
use serde::Deserialize;
use serde_json::{Map, Value, json};

const JETBRAINS: &str = "jetbrains";
const AIR: &str = "air";
const VERSION_KEY: &str = "version";
const CAPABILITIES_KEY: &str = "capabilities";
const VERSION: u64 = 1;

/// The names the extension's payloads and the declaration are wrapped in, which
/// every adapter that serves it reads.
pub const ENVELOPE: [&str; 4] = [JETBRAINS, AIR, VERSION_KEY, CAPABILITIES_KEY];

/// How a server uses an [`AirName`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum AirRole {
    /// A capability the server declares at `initialize`.
    Declared,
    /// A payload, update kind or `_meta` key the server reads.
    Read,
    /// A payload or method the server sends.
    Sent,
}

impl AirRole {
    /// The role, as the release check prints it.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Declared => "declared",
            Self::Read => "read",
            Self::Sent => "sent",
        }
    }
}

/// The Claude adapter, by its npm name without the scope.
pub const CLAUDE: &str = "claude-agent-acp";
/// The Codex adapter, as [`CLAUDE`] is named.
pub const CODEX: &str = "codex-acp";

macro_rules! air_names {
    ($($(#[$doc:meta])* $variant:ident = $name:literal, [$($role:ident),+], [$($adapter:ident),+];)+) => {
        /// A name of the extension this crate or the daemon uses.
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        #[non_exhaustive]
        pub enum AirName {
            $($(#[$doc])* $variant,)+
        }

        impl AirName {
            /// Every name, for the release check.
            pub const ALL: &[Self] = &[$(Self::$variant),+];

            /// The name as the wire spells it.
            #[must_use]
            pub const fn as_str(self) -> &'static str {
                match self { $(Self::$variant => $name,)+ }
            }

            /// How a server uses it.
            #[must_use]
            pub const fn roles(self) -> &'static [AirRole] {
                match self { $(Self::$variant => &[$(AirRole::$role),+],)+ }
            }

            /// The adapters that serve it.
            #[must_use]
            pub const fn adapters(self) -> &'static [&'static str] {
                match self { $(Self::$variant => &[$($adapter),+],)+ }
            }
        }
    };
}

air_names! {
    /// The value an agent recommends for a configuration option.
    RecommendedValue = "recommendedValue", [Declared, Read], [CLAUDE, CODEX];
    /// Background shells, monitors and workflows as task updates.
    AsyncTasks = "asyncTasks", [Declared], [CLAUDE, CODEX];
    /// A turn that ends while its background sub-agents still run.
    BackgroundSubagents = "backgroundSubagents", [Declared], [CLAUDE];
    /// A failure with a category and the actions that answer it.
    SessionFailure = "sessionFailure", [Declared, Read], [CLAUDE, CODEX];
    /// The skill file a `Skill` call loaded.
    Skill = "skill", [Read], [CLAUDE];
    /// Where a fork is cut.
    Fork = "fork", [Sent], [CLAUDE, CODEX];
    /// The next prompt an agent predicts, under `_meta` itself.
    PromptSuggestions = "promptSuggestions", [Read], [CLAUDE, CODEX];
    /// What a choice is, such as a mode that approves by itself. A server relays
    /// it and a client reads it.
    Kind = "kind", [Read], [CLAUDE, CODEX];
    /// What an approval's heading and reason read as.
    Permission = "permission", [Read], [CLAUDE, CODEX];
    /// The free-text companion of a question, under a property's `_meta` itself.
    /// Codex's carries no question, so its companion is read from its own `_meta`.
    CustomAnswer = "_askUserQuestionCustomAnswer", [Read], [CLAUDE];
    /// An `asyncTasks` update kind: a task started.
    AsyncTaskSpawned = "async_task_spawned", [Read], [CLAUDE, CODEX];
    /// An `asyncTasks` update kind: a task changed state.
    AsyncTaskStateUpdate = "async_task_state_update", [Read], [CLAUDE, CODEX];
    /// An `asyncTasks` update kind: a task reported progress.
    AsyncTaskProgress = "async_task_progress", [Read], [CLAUDE, CODEX];
    /// The method that stops a task.
    AsyncTaskStop = "_session/async_task/stop", [Sent], [CLAUDE, CODEX];
    /// A sub-agent reported as a child session, the subagents RFD's earlier draft. Not
    /// codex-acp's: 2.13 leaves a spawn whose child ends unannounced running for good.
    NativeSubagentSessions = "nativeSubagentSessions", [Declared], [CLAUDE];
    /// A `nativeSubagentSessions` update kind: a child session started.
    SubagentSpawned = "subagent_spawned", [Read], [CLAUDE];
    /// A `nativeSubagentSessions` update kind: a child session ended.
    SubagentStateUpdate = "subagent_state_update", [Read], [CLAUDE];
}

impl AirName {
    fn is_declared(self) -> bool {
        self.roles().contains(&AirRole::Declared)
    }

    /// Declared to the adapter `command` starts when that adapter is listed, and to
    /// a command naming no known adapter only when every adapter is.
    fn is_declared_to(self, command: Option<&str>) -> bool {
        self.is_declared()
            && match command.and_then(adapter_named) {
                Some(adapter) => self.adapters().contains(&adapter),
                None => ADAPTERS
                    .iter()
                    .all(|adapter| self.adapters().contains(adapter)),
            }
    }

    /// Finds the name a wire string spells, among `names`.
    #[must_use]
    pub fn spelled_among(wire: &str, names: &[Self]) -> Option<Self> {
        names.iter().copied().find(|name| name.as_str() == wire)
    }

    /// Reads this name's payload from `_meta.jetbrains.air`.
    #[must_use]
    pub fn read(self, meta: &Meta) -> Option<&Value> {
        meta.get(JETBRAINS)?.get(AIR)?.get(self.as_str())
    }

    /// The `_meta` that sends this name's payload.
    #[must_use]
    pub fn meta(self, payload: &Value) -> Meta {
        wrapped(&json!({ self.as_str(): payload }))
    }
}

/// The texts of the prompts an adapter predicts, read from an
/// [`AirName::PromptSuggestions`] payload, or `None` when the payload is not that list.
#[must_use]
pub fn prompt_suggestions(payload: &Value) -> Option<Vec<String>> {
    #[derive(Deserialize)]
    struct Suggestions {
        suggestions: Vec<Suggestion>,
    }
    #[derive(Deserialize)]
    struct Suggestion {
        text: String,
    }
    let read = Suggestions::deserialize(payload).ok()?;
    Some(
        read.suggestions
            .into_iter()
            .map(|suggestion| suggestion.text)
            .collect(),
    )
}

/// Why the agent asks rather than runs, read from an [`AirName::Permission`] payload.
#[must_use]
pub fn permission_reason(payload: &Value) -> Option<&str> {
    let reason = payload.get("description")?.as_str()?.trim();
    (!reason.is_empty()).then_some(reason)
}

const ADAPTERS: [&str; 2] = [CLAUDE, CODEX];

/// The adapter a command line starts, read as the launcher splits it: its program after any
/// `env` and assignments, or the package a package runner's program runs, versioned or not.
/// A runner given options that name what it runs starts no adapter it can name.
#[must_use]
pub fn adapter_named(command: &str) -> Option<&'static str> {
    let words = shell_words::split(command).ok()?;
    let mut words = words
        .iter()
        .map(String::as_str)
        .skip_while(|word| file_name(word) == "env" || word.contains('='));
    let mut target = words.next()?;
    if matches!(file_name(target), "bun" | "pnpm") {
        words.next().filter(|verb| matches!(*verb, "x" | "dlx"))?;
        target = "npx";
    }
    if matches!(file_name(target), "npx" | "bunx" | "pnpx") {
        target =
            words.find(|word| !matches!(*word, "-y" | "--yes" | "-q" | "--quiet" | "--silent"))?;
        if target.starts_with('-') {
            return None;
        }
    }
    let file = file_name(target);
    let name = file.split('@').next().unwrap_or(file);
    ADAPTERS.into_iter().find(|adapter| *adapter == name)
}

fn file_name(path: &str) -> &str {
    path.rsplit('/').next().unwrap_or(path)
}

/// The `_meta` that declares the [`AirRole::Declared`] names the adapter `command`
/// starts is listed for.
#[must_use]
pub fn declaration(command: Option<&str>) -> Meta {
    let names: Vec<&str> = AirName::ALL
        .iter()
        .filter(|name| name.is_declared_to(command))
        .map(|name| name.as_str())
        .collect();
    wrapped(&json!({VERSION_KEY: VERSION, CAPABILITIES_KEY: names}))
}

fn wrapped(air: &Value) -> Meta {
    let mut meta = Map::new();
    meta.insert(JETBRAINS.to_string(), json!({ AIR: air }));
    meta
}

#[cfg(test)]
mod tests {
    use super::*;

    fn declared(command: Option<&str>) -> Value {
        Value::Object(declaration(command))["jetbrains"]["air"]["capabilities"].clone()
    }

    #[test]
    fn claude_is_declared_every_name_it_is_listed_for() {
        assert_eq!(
            declared(Some("/opt/homebrew/bin/claude-agent-acp --verbose")),
            json!([
                "recommendedValue",
                "asyncTasks",
                "backgroundSubagents",
                "sessionFailure",
                "nativeSubagentSessions"
            ])
        );
    }

    #[test]
    fn codex_is_declared_no_name_listed_for_claude_alone() {
        assert_eq!(
            declared(Some("/usr/bin/env X=1 /opt/bin/codex-acp")),
            json!(["recommendedValue", "asyncTasks", "sessionFailure"])
        );
    }

    #[test]
    fn an_adapter_is_named_by_a_word_of_its_command_not_a_substring() {
        assert_eq!(
            adapter_named("/opt/claude-agent-acp-tools/bin/codex-acp"),
            Some(CODEX)
        );
        assert_eq!(
            adapter_named(&format!("npx -y @agentclientprotocol/{CLAUDE}@0.115.1")),
            Some(CLAUDE)
        );
        assert_eq!(adapter_named("/opt/bin/claude-agent-acp-wrapper"), None);
        assert_eq!(
            adapter_named(&format!("\"/opt/bin/codex-acp\" --label {CLAUDE}")),
            Some(CODEX)
        );
        assert_eq!(
            adapter_named(&format!("bun x @agentclientprotocol/{CODEX}")),
            Some(CODEX)
        );
        assert_eq!(adapter_named(&format!("/bin/my-agent {CLAUDE}")), None);
        assert_eq!(
            adapter_named(&format!("npx --package {CLAUDE} -- /opt/bin/codex-acp")),
            None
        );
    }

    #[test]
    fn an_unknown_adapter_is_declared_what_every_adapter_serves() {
        assert_eq!(declared(Some("my-agent --acp")), declared(None));
        assert_eq!(
            declared(None),
            json!(["recommendedValue", "asyncTasks", "sessionFailure"])
        );
        assert_eq!(
            Value::Object(declaration(None))["jetbrains"]["air"]["version"],
            json!(1)
        );
    }

    #[test]
    fn a_payload_sent_is_read_back() {
        let meta = AirName::Fork.meta(&json!({"version": 1, "messageId": "m"}));
        assert_eq!(
            Value::Object(meta.clone()),
            json!({"jetbrains": {"air": {"fork": {"version": 1, "messageId": "m"}}}})
        );
        assert_eq!(
            AirName::Fork.read(&meta),
            Some(&json!({"version": 1, "messageId": "m"}))
        );
        assert_eq!(AirName::Skill.read(&meta), None);
    }
}
