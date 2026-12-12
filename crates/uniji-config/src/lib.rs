//! The configuration a Uniji daemon and its clients read from disk: the
//! user's `config.toml`, the adapters and backends it declares, and where Uniji
//! keeps its data.
//!
//! It owns the typed file and its checks ([`UserConfig`]), where each value came
//! from ([`layers`]), the keys the file accepts, read back from its schema
//! ([`config_keys`]), the paths of one Uniji instance ([`Instance`]) and the
//! credentials a client keeps for the backends it connects to
//! ([`CredentialStore`]). It reads and checks; it starts nothing and connects to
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
mod backends;
mod catalog;
pub mod config_keys;
mod credentials;
mod instance;
pub mod layers;
mod paths;
mod terminal;
mod user_config;

pub use adapters::{
    ADAPTER_ID_SEPARATOR, AdapterConfigError, DeclaredAdapter, NO_ADAPTER_HINT, resolve_adapters,
    resolve_adapters_with,
};
pub use backends::{BackendKind, UnknownKind, UserBackend};
pub use catalog::{AdapterCatalog, CatalogAdapter, CatalogError};
pub use credentials::{Credential, CredentialStore, CredentialsError};
pub use instance::{Instance, InstanceError, instances_parent, is_instance_dir_name};
pub use paths::{NoDataDir, PRIVATE_DIR_MODE, config_dir, config_path, create_private_dir};
pub use terminal::{Glyphs, Notifications, SessionList, Terminal};
pub use user_config::{
    Files, Listener, Sessions, UserAdapter, UserConfig, UserConfigError, UserTool, Worktrees,
    parse_listener_address, renamed_key,
};
