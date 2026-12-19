//! What the daemon keeps secret, in `secrets.json` in the instance's data directory: one
//! string per name, and under `servers` the credential of each server it relays, by id.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::Credential;
use crate::store::{Store, StoreError};

pub(crate) const SECRETS_FILE: &str = "secrets.json";
const LOCK_FILE: &str = "secrets.lock";

/// The name a secret cannot take: it holds the relayed servers' credentials.
const SERVERS: &str = "servers";

#[derive(Clone, Default, Deserialize, Serialize)]
struct Held {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    servers: BTreeMap<String, Credential>,
    #[serde(flatten)]
    named: BTreeMap<String, String>,
}

impl std::fmt::Debug for Held {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Held")
            .field("servers", &self.servers)
            .field("named", &self.named.keys().collect::<Vec<_>>())
            .finish()
    }
}

/// `secrets.json`: mode `0600`, every write under an exclusive lock on `secrets.lock`
/// beside it and replaced by rename.
#[derive(Debug, Clone)]
pub struct SecretStore {
    store: Store<Held>,
}

impl SecretStore {
    /// The store kept in the file at `path`; nothing is read or created yet.
    #[must_use]
    pub fn at(path: impl Into<PathBuf>) -> Self {
        Self {
            store: Store::at(path.into(), LOCK_FILE, "secrets"),
        }
    }

    /// The secrets file.
    #[must_use]
    pub fn path(&self) -> &Path {
        self.store.path()
    }

    /// Every named secret kept; none when the file is missing.
    ///
    /// # Errors
    ///
    /// Fails when the file exists and cannot be read, or is not a secrets file.
    pub fn all(&self) -> Result<BTreeMap<String, String>, StoreError> {
        Ok(self.store.all()?.named)
    }

    /// The secret kept under `name`; `None` when it is missing, the file included.
    ///
    /// # Errors
    ///
    /// Fails when the file exists and cannot be read, or is not a secrets file.
    pub fn get(&self, name: &str) -> Result<Option<String>, StoreError> {
        Ok(self.all()?.remove(name))
    }

    /// Keeps `value` under `name`, replacing any held.
    ///
    /// # Errors
    ///
    /// Fails when the directory, the lock or the file cannot be created or written, or
    /// the existing file is not a secrets file; and when `name` is `servers`.
    pub fn set(&self, name: &str, value: String) -> Result<(), StoreError> {
        if name == SERVERS {
            return Err(StoreError::Reserved);
        }
        self.store
            .update(|held| {
                held.named.insert(name.to_string(), value);
                true
            })
            .map(drop)
    }

    /// Every relayed server's credential, by server id; none when the file is missing.
    ///
    /// # Errors
    ///
    /// Fails as [`Self::all`] does.
    pub fn servers(&self) -> Result<BTreeMap<String, Credential>, StoreError> {
        Ok(self.store.all()?.servers)
    }

    /// Keeps `credential` for the relayed server `id`, replacing any held.
    ///
    /// # Errors
    ///
    /// Fails as [`Self::set`] does.
    pub fn set_server(&self, id: &str, credential: Credential) -> Result<(), StoreError> {
        self.store
            .update(|held| {
                held.servers.insert(id.to_string(), credential);
                true
            })
            .map(drop)
    }

    /// Forgets the credential held for the relayed server `id`; whether there was one.
    ///
    /// # Errors
    ///
    /// Fails as [`Self::set`] does.
    pub fn remove_server(&self, id: &str) -> Result<bool, StoreError> {
        if !self.servers()?.contains_key(id) {
            return Ok(false);
        }
        self.store.update(|held| held.servers.remove(id).is_some())
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt as _;

    use super::*;
    use crate::Instance;

    fn mode(path: &Path) -> u32 {
        std::fs::metadata(path).expect("stat").permissions().mode() & 0o777
    }

    #[test]
    fn the_reader_returns_a_stored_value_and_none_for_a_missing_name_or_file() {
        let dir = tempfile::tempdir().expect("temp dir");
        let store = Instance::at(dir.path()).secrets();
        assert_eq!(store.path(), dir.path().join(SECRETS_FILE));
        assert_eq!(store.get("github").expect("reads"), None);
        assert!(!store.path().exists());
        store.set("github", "ghp_1".into()).expect("sets");
        assert_eq!(
            store.get("github").expect("reads").as_deref(),
            Some("ghp_1")
        );
        assert_eq!(store.get("linear").expect("reads"), None);
    }

    #[test]
    fn the_file_is_0600_and_stays_so_across_a_rewrite() {
        let dir = tempfile::tempdir().expect("temp dir");
        let store = SecretStore::at(dir.path().join(SECRETS_FILE));
        store.set("a", "1".into()).expect("sets");
        assert_eq!(mode(store.path()), 0o600);
        assert_eq!(mode(&dir.path().join(LOCK_FILE)), 0o600);
        store.set("a", "2".into()).expect("sets");
        assert_eq!(mode(store.path()), 0o600);
        assert_eq!(store.get("a").expect("reads").as_deref(), Some("2"));
        let written = std::fs::read_to_string(store.path()).expect("reads");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&written).expect("json"),
            serde_json::json!({"a": "2"})
        );
    }

    #[test]
    fn concurrent_sets_on_different_names_are_all_kept() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join(SECRETS_FILE);
        let names: Vec<String> = (0..16).map(|n| format!("name-{n}")).collect();
        std::thread::scope(|scope| {
            for name in &names {
                let store = SecretStore::at(&path);
                scope.spawn(move || store.set(name, format!("{name}-value")).expect("sets"));
            }
        });
        let store = SecretStore::at(&path);
        for name in &names {
            assert_eq!(
                store.get(name).expect("reads"),
                Some(format!("{name}-value"))
            );
        }
    }

    #[test]
    fn a_refused_file_never_quotes_what_it_holds() {
        let dir = tempfile::tempdir().expect("temp dir");
        let store = SecretStore::at(dir.path().join(SECRETS_FILE));
        for held in [
            r#""ghp_toplevel""#,
            r#"{"pin": 482913}"#,
            "{\"a\": tru-hunter",
        ] {
            std::fs::write(store.path(), held).expect("writes");
            let err = store.set("b", "v".into()).expect_err("refuses");
            let shown = err.to_string();
            for secret in ["ghp_toplevel", "482913", "hunter"] {
                assert!(!shown.contains(secret), "{shown}");
            }
        }
    }

    #[test]
    fn a_file_that_is_not_a_secrets_object_is_refused_naming_it() {
        let dir = tempfile::tempdir().expect("temp dir");
        let store = SecretStore::at(dir.path().join(SECRETS_FILE));
        std::fs::write(store.path(), r#"{"a": {"token": "t"}}"#).expect("writes");
        let err = store.get("a").expect_err("refuses");
        assert!(err.to_string().contains("is not a secrets file"), "{err}");
    }
    fn several_fields() -> Credential {
        Credential {
            password: Some("p".into()),
            fields: BTreeMap::from([("client-id".into(), "c".into())]),
            ..Credential::default()
        }
    }

    #[test]
    fn a_servers_credential_sits_under_servers_beside_the_named_secrets() {
        let dir = tempfile::tempdir().expect("temp dir");
        let store = SecretStore::at(dir.path().join(SECRETS_FILE));
        store.set("github", "ghp_1".into()).expect("sets");
        store.set_server("desk", several_fields()).expect("sets");
        let written = std::fs::read_to_string(store.path()).expect("reads");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&written).expect("json"),
            serde_json::json!({
                "github": "ghp_1",
                "servers": {"desk": {"password": "p", "client-id": "c"}},
            })
        );
        assert_eq!(store.servers().expect("reads")["desk"], several_fields());
        assert_eq!(store.all().expect("reads").len(), 1);
    }

    #[test]
    fn removing_a_servers_credential_keeps_the_named_secrets() {
        let dir = tempfile::tempdir().expect("temp dir");
        let store = SecretStore::at(dir.path().join(SECRETS_FILE));
        assert!(!store.remove_server("desk").expect("removes"));
        assert!(!store.path().exists());
        store.set("github", "ghp_1".into()).expect("sets");
        store.set_server("desk", several_fields()).expect("sets");
        assert!(store.remove_server("desk").expect("removes"));
        assert!(store.servers().expect("reads").is_empty());
        assert_eq!(
            store.get("github").expect("reads").as_deref(),
            Some("ghp_1")
        );
    }

    #[test]
    fn a_secret_cannot_take_the_name_the_servers_are_under() {
        let dir = tempfile::tempdir().expect("temp dir");
        let store = SecretStore::at(dir.path().join(SECRETS_FILE));
        let err = store.set(SERVERS, "v".into()).expect_err("refused");
        assert!(err.to_string().contains("servers"), "{err}");
        assert!(!store.path().exists());
    }
}
