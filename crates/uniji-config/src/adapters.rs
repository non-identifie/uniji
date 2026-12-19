//! Declaring adapters: the one parser and the one set of rules both sides use.
//!
//! The daemon owns these rules — an adapter name may not carry the session-id
//! separator, and no two adapters may share a name — but a client has to apply
//! exactly the same ones *before* it decides a running daemon is stale.
//! Comparing against a configuration the daemon would refuse is how a healthy
//! daemon gets shut down for a replacement that then fails to start, leaving
//! the user with neither. So the rules live here, in the crate both already
//! depend on, rather than in two copies free to drift apart.

use std::collections::HashSet;
use std::fmt;

/// Separates the components of a session id
/// (`<adapter>:<generation>:<acp id>`). Adapter names may not contain it, so
/// the split stays unambiguous.
pub const ADAPTER_ID_SEPARATOR: char = ':';

/// Separates a relayed server's id from an agent's or account's name behind the hub
/// (`<server>/<name>`). Neither a server id nor an agent id may contain it, so a name
/// says which server it is on.
pub const SERVER_NAME_SEPARATOR: char = '/';

/// What an agent id may not contain.
pub const AGENT_ID_RESERVED: [char; 2] = [ADAPTER_ID_SEPARATOR, SERVER_NAME_SEPARATOR];

/// One adapter a configuration declares: what a daemon runs and advertises it as.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclaredAdapter {
    /// What a session is asked for by.
    pub name: String,
    /// The command line that starts it.
    pub command: String,
    /// What a reader is shown, when it differs from `name`.
    pub label: Option<String>,
}

impl DeclaredAdapter {
    /// An adapter declared with no label.
    pub fn new(name: impl Into<String>, command: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            command: command.into(),
            label: None,
        }
    }
}

/// What a daemon, a client and `uniji config check` say when no adapter is
/// declared.
pub const NO_ADAPTER_HINT: &str =
    "no agent is configured: run `uniji agent list` to browse, then `uniji agent add <id>`";

/// A requested adapter configuration the daemon would refuse.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum AdapterConfigError {
    /// A declaration has no `=` between the id and the command.
    MissingSeparator {
        /// The declaration as given.
        raw: String,
    },
    /// A declaration names no adapter.
    EmptyName {
        /// The declaration as given.
        raw: String,
    },
    /// An adapter id carries one of [`AGENT_ID_RESERVED`].
    NameCarriesSeparator {
        /// The declaration as given.
        raw: String,
    },
    /// An adapter has no command to run.
    EmptyCommand {
        /// The adapter's name.
        name: String,
    },
    /// Two adapters share a name.
    DuplicateName {
        /// The repeated name.
        name: String,
    },
    /// The configured adapters break a rule every adapter set obeys.
    Catalog(crate::CatalogError),
    /// The user's configuration file is one Uniji refuses to start on.
    Config(crate::UserConfigError),
}

impl From<crate::CatalogError> for AdapterConfigError {
    fn from(err: crate::CatalogError) -> Self {
        Self::Catalog(err)
    }
}

impl From<crate::UserConfigError> for AdapterConfigError {
    fn from(err: crate::UserConfigError) -> Self {
        Self::Config(err)
    }
}

impl fmt::Display for AdapterConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingSeparator { raw } => {
                write!(f, "an agent is declared as <id>=<command>, got {raw:?}")
            }
            Self::EmptyName { raw } => {
                write!(f, "an agent id must not be empty (in {raw:?})")
            }
            Self::NameCarriesSeparator { raw } => write!(
                f,
                "an agent id must not contain {ADAPTER_ID_SEPARATOR:?} or {SERVER_NAME_SEPARATOR:?} (in {raw:?})"
            ),
            Self::EmptyCommand { name } => {
                write!(f, "the command for agent {name:?} must not be empty")
            }
            Self::DuplicateName { name } => {
                write!(f, "agent {name:?} declared more than once")
            }
            Self::Catalog(err) => write!(f, "{err}"),
            Self::Config(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for AdapterConfigError {}

/// Parse one `--agent <id>=<command>` declaration.
///
/// The command may itself contain `=`, so only the first separator splits.
/// Both halves are trimmed: the daemon and its clients compare these strings
/// verbatim, so a stray space either side of the `=` must not be what decides
/// a daemon is stale.
pub(crate) fn parse_adapter(raw: &str) -> Result<DeclaredAdapter, AdapterConfigError> {
    let Some((name, command)) = raw.split_once('=') else {
        return Err(AdapterConfigError::MissingSeparator {
            raw: raw.to_string(),
        });
    };
    let (name, command) = (name.trim(), command.trim());
    if name.is_empty() {
        return Err(AdapterConfigError::EmptyName {
            raw: raw.to_string(),
        });
    }
    // Session ids are `<adapter>:<generation>:<acp id>`, and the hub names a relayed agent
    // `<server>/<agent>`: either separator in the name would make one ambiguous.
    if name.contains(AGENT_ID_RESERVED) {
        return Err(AdapterConfigError::NameCarriesSeparator {
            raw: raw.to_string(),
        });
    }
    if command.is_empty() {
        return Err(AdapterConfigError::EmptyCommand {
            name: name.to_string(),
        });
    }
    Ok(DeclaredAdapter::new(name, command))
}

/// The set-level rule the per-declaration parse cannot see: two adapters may
/// not share a name, since the name is what routes a session.
pub(crate) fn validate_adapter_set(adapters: &[DeclaredAdapter]) -> Result<(), AdapterConfigError> {
    let mut seen = HashSet::with_capacity(adapters.len());
    for adapter in adapters {
        if !seen.insert(adapter.name.as_str()) {
            return Err(AdapterConfigError::DuplicateName {
                name: adapter.name.clone(),
            });
        }
    }
    Ok(())
}

/// The adapters this process's configuration declares, in the order a daemon
/// advertises them: the file under the environment and `--config`.
///
/// A client resolves through this and hands its `--config` values to a daemon
/// it starts, so both read one set; a client that read another set would take
/// a healthy daemon for a stale one.
///
/// # Errors
///
/// Fails when the configuration is refused; see [`resolve_adapters_with`].
pub fn resolve_adapters() -> Result<Vec<DeclaredAdapter>, AdapterConfigError> {
    resolve_adapters_with(&crate::UserConfig::load()?, &[])
}

/// The daemon's adapters: its `--agent <id>=<command>` declarations when it
/// was given any, in order, the first the default; otherwise the configuration's.
///
/// The configuration is resolved whichever way, so one Uniji would refuse is
/// refused under `--agent` too.
///
/// # Errors
///
/// Fails when the configuration is refused, or a declaration is not
/// `<id>=<command>`, or two declarations share a name.
pub fn resolve_adapters_with(
    config: &crate::UserConfig,
    declared: &[String],
) -> Result<Vec<DeclaredAdapter>, AdapterConfigError> {
    let catalog = config.resolve_default()?;
    if declared.is_empty() {
        return Ok(catalog.declared());
    }
    let adapters = declared
        .iter()
        .map(|raw| parse_adapter(raw))
        .collect::<Result<Vec<_>, _>>()?;
    validate_adapter_set(&adapters)?;
    Ok(adapters)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_a_name_and_command() {
        let adapter = parse_adapter("claude=npx -y claude-agent-acp").expect("parses");
        assert_eq!(adapter.name, "claude");
        assert_eq!(adapter.command, "npx -y claude-agent-acp");
    }

    /// Only the first `=` splits — an adapter command may legitimately carry
    /// its own `KEY=value` arguments.
    #[test]
    fn splits_on_the_first_separator_only() {
        let adapter = parse_adapter("codex=run --flag=on").expect("parses");
        assert_eq!(adapter.name, "codex");
        assert_eq!(adapter.command, "run --flag=on");
    }

    /// The trimming is part of the contract, not a nicety: the two sides
    /// compare these strings verbatim.
    #[test]
    fn both_halves_are_trimmed() {
        let adapter = parse_adapter("  claude  =  some-command  ").expect("parses");
        assert_eq!(adapter.name, "claude");
        assert_eq!(adapter.command, "some-command");
    }

    /// The separator has to stay unambiguous, or `<adapter>:<generation>:<acp
    /// id>` is not injective.
    #[test]
    fn rejects_a_name_carrying_the_id_separator() {
        for raw in ["a:b=cmd", "a/b=cmd"] {
            assert_eq!(
                parse_adapter(raw),
                Err(AdapterConfigError::NameCarriesSeparator {
                    raw: raw.to_string()
                })
            );
        }
    }

    #[test]
    fn rejects_malformed_declarations() {
        for raw in ["claude", "=cmd", "claude=", "  =  "] {
            assert!(
                parse_adapter(raw).is_err(),
                "expected {raw:?} to be rejected"
            );
        }
    }

    #[test]
    fn no_declarations_and_no_config_declares_no_adapter() {
        let adapters = resolve_adapters_with(&crate::UserConfig::default(), &[]).expect("resolves");
        assert_eq!(adapters, []);
    }

    #[test]
    fn declarations_keep_their_order() {
        let declared = vec![
            "claude=claude-acp".to_string(),
            "codex=codex-acp".to_string(),
        ];
        let adapters =
            resolve_adapters_with(&crate::UserConfig::default(), &declared).expect("resolves");

        let named: Vec<(&str, &str)> = adapters
            .iter()
            .map(|adapter| (adapter.name.as_str(), adapter.command.as_str()))
            .collect();
        assert_eq!(
            named,
            [("claude", "claude-acp"), ("codex", "codex-acp")],
            "declaration order decides the default adapter, so it must survive parsing"
        );
    }

    /// The set-level rule a per-declaration parse cannot catch. It is exactly
    /// as fatal as a malformed name: the daemon refuses to start on it, so a
    /// client must refuse to act on it too.
    #[test]
    fn rejects_a_duplicate_adapter_name() {
        let declared = vec!["claude=one".to_string(), "claude=two".to_string()];
        assert_eq!(
            resolve_adapters_with(&crate::UserConfig::default(), &declared),
            Err(AdapterConfigError::DuplicateName {
                name: "claude".to_string()
            })
        );
    }

    #[test]
    fn the_user_config_reaches_the_undeclared_case() {
        let config = crate::UserConfig::parse(
            "[sessions]\nagent = \"a\"\n[agents.a]\ncommand = \"one\"\n[agents.b]\ncommand = \"two\"\n",
            std::path::Path::new("/tmp/config.toml"),
        )
        .expect("parses");

        let adapters = resolve_adapters_with(&config, &[]).expect("resolves");
        assert_eq!(adapters.len(), 2);
        assert_eq!(adapters[0].name, "a");
        assert_eq!(adapters[1].command, "two");
    }

    /// `--agent` replaces the file's set.
    #[test]
    fn declarations_replace_the_configured_adapters() {
        let config = crate::UserConfig::parse(
            "[agents.claude]\ncommand = \"my-claude\"\n",
            std::path::Path::new("/tmp/config.toml"),
        )
        .expect("parses");

        let declared = vec!["only=one-command".to_string()];
        let adapters = resolve_adapters_with(&config, &declared).expect("resolves");
        assert_eq!(adapters.len(), 1);
        assert_eq!(adapters[0].name, "only");
    }

    /// A configuration Uniji refuses stops the resolve rather than degrading to
    /// defaults — which is what makes the daemon and the client refuse to
    /// start on it.
    ///
    /// The path in the message is `config_path()`, not the one the fixture was
    /// parsed with: `resolve_adapters_with` names the file Uniji would actually
    /// have read, since that is the file the operator has to go and fix.
    #[test]
    fn a_refused_config_fails_the_resolve() {
        let config = crate::UserConfig::parse(
            "[sessions]\nagent = \"nope\"\n",
            std::path::Path::new("/home/u/.config/uniji/config.toml"),
        )
        .expect("parses");

        let err = resolve_adapters_with(&config, &[]).expect_err("refuses");
        let message = err.to_string();
        assert!(message.contains("nope"), "{message}");
        assert!(
            message.contains(
                &crate::config_path()
                    .expect("this platform has a config dir")
                    .display()
                    .to_string()
            ),
            "{message}"
        );
    }

    /// A config Uniji would refuse must not pass silently just because
    /// adapters were also declared.
    #[test]
    fn a_refused_config_fails_the_resolve_even_with_declarations() {
        let config = crate::UserConfig::parse(
            "[sessions]\nagent = \"nope\"\n",
            std::path::Path::new("/home/u/.config/uniji/config.toml"),
        )
        .expect("parses");

        let declared = vec!["claude=some-cmd".to_string()];
        let err = resolve_adapters_with(&config, &declared).expect_err("refuses");
        assert!(
            matches!(
                err,
                AdapterConfigError::Config(crate::UserConfigError::UnknownDefault { .. })
            ),
            "{err:?}"
        );
    }
}
