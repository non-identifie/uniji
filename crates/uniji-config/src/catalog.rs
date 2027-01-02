//! The adapters a configuration declares, validated.
//!
//! Uniji ships no adapter list: `uniji agent add` writes `[agents.<id>]`
//! tables into the user's `config.toml` and this is the validated set they make.
//! The default is named, or the only adapter: declaration order never picks it.

use std::path::Path;

use crate::{DeclaredAdapter, UserConfigError};

/// One declared adapter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogAdapter {
    /// Stable short id — the name this adapter is declared and routed under.
    pub id: String,
    /// Human-facing name, for messages that show a choice.
    pub name: String,
    /// What the adapter is.
    pub description: String,
    /// The full command line, split as a POSIX shell splits words when the adapter starts.
    pub command: String,
}

/// The declared adapters, validated; possibly none.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdapterCatalog {
    adapters: Vec<CatalogAdapter>,
    default_index: Option<usize>,
}

impl AdapterCatalog {
    /// Settle the default among adapters `UserConfig` already validated; `default` may be absent
    /// only with at most one. `path` names the file in an error.
    pub(crate) fn from_parts(
        adapters: Vec<CatalogAdapter>,
        default: Option<String>,
        path: &Path,
    ) -> Result<Self, UserConfigError> {
        let default_index = match default {
            Some(id) => Some(
                adapters
                    .iter()
                    .position(|adapter| adapter.id == id)
                    .ok_or_else(|| UserConfigError::UnknownDefault {
                        path: path.to_path_buf(),
                        id,
                    })?,
            ),
            None if adapters.len() > 1 => {
                return Err(UserConfigError::NoDefault {
                    path: path.to_path_buf(),
                    ids: adapters.iter().map(|adapter| adapter.id.clone()).collect(),
                });
            }
            None => (!adapters.is_empty()).then_some(0),
        };

        Ok(Self {
            adapters,
            default_index,
        })
    }

    /// Every declared adapter, in the order given.
    #[must_use]
    pub fn adapters(&self) -> &[CatalogAdapter] {
        &self.adapters
    }

    /// The adapter used when a session names none; `None` with no adapter.
    #[must_use]
    pub fn default_adapter(&self) -> Option<&CatalogAdapter> {
        self.default_index.map(|index| &self.adapters[index])
    }

    /// The set as a daemon declares it, the default first: position carries
    /// the default to the registry and the handshake.
    #[must_use]
    pub fn declared(&self) -> Vec<DeclaredAdapter> {
        let Some(default) = self.default_adapter() else {
            return Vec::new();
        };
        std::iter::once(default)
            .chain(
                self.adapters
                    .iter()
                    .filter(|adapter| adapter.id != default.id),
            )
            .map(|adapter| DeclaredAdapter {
                label: (adapter.name != adapter.id).then(|| adapter.name.clone()),
                ..DeclaredAdapter::new(adapter.id.clone(), adapter.command.clone())
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn path() -> &'static Path {
        Path::new("config.toml")
    }

    fn adapter(id: &str, command: &str) -> CatalogAdapter {
        CatalogAdapter {
            id: id.to_string(),
            name: id.to_string(),
            description: id.to_string(),
            command: command.to_string(),
        }
    }

    #[test]
    fn an_empty_catalog_has_no_default_and_advertises_nothing() {
        let catalog = AdapterCatalog::from_parts(Vec::new(), None, path()).expect("builds");
        assert!(catalog.default_adapter().is_none());
        assert_eq!(catalog.declared(), []);
    }

    #[test]
    fn the_only_adapter_is_the_default_when_none_is_named() {
        let catalog =
            AdapterCatalog::from_parts(vec![adapter("a", "x")], None, path()).expect("builds");
        assert_eq!(catalog.default_adapter().map(|a| a.id.as_str()), Some("a"));
    }

    #[test]
    fn several_adapters_with_no_named_default_are_refused() {
        assert_eq!(
            AdapterCatalog::from_parts(vec![adapter("a", "x"), adapter("b", "y")], None, path()),
            Err(UserConfigError::NoDefault {
                path: path().to_path_buf(),
                ids: vec!["a".to_string(), "b".to_string()]
            })
        );
    }

    #[test]
    fn a_named_default_leads_the_advertised_set() {
        let catalog = AdapterCatalog::from_parts(
            vec![adapter("a", "x"), adapter("b", "y")],
            Some("b".to_string()),
            path(),
        )
        .expect("builds");
        let names: Vec<_> = catalog.declared().into_iter().map(|a| a.name).collect();
        assert_eq!(names, ["b", "a"]);
    }

    #[test]
    fn a_name_other_than_the_id_is_advertised_as_the_label() {
        let named = CatalogAdapter {
            name: "Claude".to_string(),
            ..adapter("claude-acp", "x")
        };
        let catalog = AdapterCatalog::from_parts(
            vec![named, adapter("k7", "y")],
            Some("claude-acp".into()),
            path(),
        )
        .expect("builds");
        let labels: Vec<_> = catalog.declared().into_iter().map(|a| a.label).collect();
        assert_eq!(labels, [Some("Claude".to_string()), None]);
    }

    #[test]
    fn a_default_naming_no_declared_adapter_is_refused() {
        assert_eq!(
            AdapterCatalog::from_parts(vec![adapter("a", "x")], Some("nope".to_string()), path()),
            Err(UserConfigError::UnknownDefault {
                path: path().to_path_buf(),
                id: "nope".to_string()
            })
        );
        assert_eq!(
            AdapterCatalog::from_parts(Vec::new(), Some("nope".to_string()), path()),
            Err(UserConfigError::UnknownDefault {
                path: path().to_path_buf(),
                id: "nope".to_string()
            })
        );
    }
}
