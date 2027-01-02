//! Why Uniji refuses to start on a configuration file.

use std::fmt;
use std::path::{Path, PathBuf};

use super::key_segment;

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
    /// `explain.agent` names an adapter the file does not declare.
    UnknownExplainer {
        /// The configuration file.
        path: PathBuf,
        /// The id `explain.agent` names.
        id: String,
    },
    /// A key is set to nothing but blanks.
    BlankKey {
        /// The configuration file.
        path: PathBuf,
        /// The key.
        key: &'static str,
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
    /// The file is valid alone, and the environment, `--config` or a flag
    /// made it invalid.
    Overridden(Box<UserConfigError>),
}

fn undeclared(f: &mut fmt::Formatter<'_>, path: &Path, key: &str, id: &str) -> fmt::Result {
    let file = path.display();
    write!(
        f,
        "{file}: {key} names agent {id:?}, which this file does not declare"
    )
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
            Self::UnknownDefault { path, id } => undeclared(f, path, "sessions.agent", id),
            Self::UnknownExplainer { path, id } => undeclared(f, path, "explain.agent", id),
            Self::BlankKey { path, key } => {
                write!(f, "{}: {key} is empty", path.display())
            }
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
            Self::Overridden(err) => write!(
                f,
                "{err}, once the environment, --config and flags are applied over it"
            ),
        }
    }
}

impl std::error::Error for UserConfigError {}
