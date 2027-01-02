//! The configuration a Uniji daemon and its clients read from disk: the
//! user's `config.toml`, the adapters and backends it declares, and where Uniji
//! keeps its data.
//!
//! It owns the typed file and its checks ([`UserConfig`]), where each value came
//! from ([`layers`]), the keys the file accepts, read back from its schema
//! ([`config_keys`]), the paths of one Uniji instance ([`Instance`]) and the
//! credentials a client keeps for the backends it connects to
//! ([`CredentialStore`]), and the secrets a daemon keeps by name ([`SecretStore`]). It reads and checks; it starts nothing and connects to
//! nothing, and what a daemon announces from it in `initialize` is the daemon's
//! to choose.
//!
//! The Rust API carries no stability promise: a release may change a type,
//! a function or a module while `config.toml` keeps reading the same way.
//!
//! ```
//! use std::path::Path;
//! use uniji_config::UserConfig;
//!
//! let source = "[sessions]\nagent = \"main\"\n\n[agents.main]\ncommand = \"agent --acp\"\n";
//! let config = UserConfig::parse(source, Path::new("config.toml"))?;
//! assert_eq!(config.sessions.adapter.as_deref(), Some("main"));
//! assert_eq!(config.adapters["main"].command, "agent --acp");
//! # Ok::<(), uniji_config::UserConfigError>(())
//! ```

mod adapters;
mod agent_plugins;
mod backends;
mod catalog;
pub mod config_keys;
mod credentials;
mod explain;
mod hook_input;
mod hooks;
mod instance;
pub mod layers;
mod paths;
mod secrets;
mod sessions;
mod store;
mod terminal;
mod tool_hooks;
mod tools;
mod user_config;

pub use adapters::{
    ADAPTER_ID_SEPARATOR, AGENT_ID_RESERVED, AdapterConfigError, DeclaredAdapter, NO_ADAPTER_HINT,
    SERVER_NAME_SEPARATOR, resolve_adapters, resolve_adapters_with,
};
pub use agent_plugins::{AgentPlugins, PluginFolder};
pub use backends::{BackendKind, SshServer, UnknownKind, UserBackend};
pub use catalog::{AdapterCatalog, CatalogAdapter};
pub use credentials::{Credential, CredentialStore};
pub use explain::Explain;
pub use hook_input::{HookInput, PromptInput, RaisedEnvelope, SessionStartInput, UnreadInput};
pub use hooks::{
    ArchiveOrigin, DEFAULT_TIMEOUT_SECONDS, Handler, Hook, HookEnvelope, HookEvent, HookKind,
    McpTool, OBSERVER_TIMEOUT_SECONDS, OnFailure, PostArchiveInput, PostWorktreeCreateInput,
    PreArchiveInput, SessionTitleInput, SideChat, SideChatContext, SideChatMode, StartSource,
    StopInput, TitleHeld, TitleSource, TreeRemoval,
};
pub use instance::{Instance, InstanceError, instances_parent, is_instance_dir_name, job_command};
pub use paths::{NoDataDir, PRIVATE_DIR_MODE, config_dir, config_path, create_private_dir};
pub use secrets::SecretStore;
pub use sessions::Sessions;
pub use store::{Store, StoreError};
pub use terminal::{Glyphs, Notifications, SessionList, Terminal};
pub use tool_hooks::{
    FileModifyInput, FileModifyResult, FileOperation, FileReadInput, FileReadResult, McpInput,
    MisplacedResult, ProfileContent, ShellInput, ShellResult, TextContent, ToolCall, ToolCallEnded,
    ToolFilter, ToolHookInput, ToolProfile, UnknownTool, WebFetchInput, WebFetchResult,
    WebSearchInput, WebSearchItem, WebSearchResult,
};
pub use tools::{ToolServer, ToolServerError, ToolValue, UserTool};
pub use user_config::{
    ClaudeAgentAcp, Files, Listener, OpenTunnel, UserAdapter, UserConfig, UserConfigError,
    Worktrees, parse_listener_address, renamed_key, settled_relay,
};
