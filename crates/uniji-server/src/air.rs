//! The names of `JetBrains` AIR's private extension that a Uniji server
//! declares to its agents, reads from them or sends them. Every use goes through
//! [`AirName`], since the release check compares this list with what an
//! adapter's package spells.
//! Specified in the ACP backend page, § claude-agent-acp's AIR extension.

use agent_client_protocol::v1::schema::Meta;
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
}

impl AirName {
    fn is_declared(self) -> bool {
        self.roles().contains(&AirRole::Declared)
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

/// The `_meta` that declares every [`AirRole::Declared`] name.
#[must_use]
pub fn declaration() -> Meta {
    let names: Vec<&str> = AirName::ALL
        .iter()
        .filter(|name| name.is_declared())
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

    #[test]
    fn the_declaration_lists_the_declared_names_and_no_other() {
        assert_eq!(
            Value::Object(declaration()),
            json!({"jetbrains": {"air": {"version": 1, "capabilities":
                ["recommendedValue", "asyncTasks", "backgroundSubagents", "sessionFailure"]}}})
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
