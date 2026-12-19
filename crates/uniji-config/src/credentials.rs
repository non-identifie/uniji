//! Each backend's secret, by id, in `credentials.json` in the default instance's data directory.

use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::store::{Store, StoreError};

pub(crate) const CREDENTIALS_FILE: &str = "credentials.json";
const LOCK_FILE: &str = "credentials.lock";

/// What a backend's kind needs to connect; a field its kind does not use
/// stays empty.
#[derive(Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
pub struct Credential {
    /// A Uniji device token, a translator's listener token or a server's token.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
    /// A server's password.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub password: Option<String>,
    /// What one kind's login keeps beyond a token and a password, by its name in the file;
    /// any JSON value, so a field one build does not read never fails the file in another.
    #[serde(flatten)]
    pub fields: BTreeMap<String, serde_json::Value>,
}

impl Credential {
    /// The field `name`, when it holds a string.
    #[must_use]
    pub fn field(&self, name: &str) -> Option<&str> {
        self.fields.get(name).and_then(serde_json::Value::as_str)
    }
}

impl fmt::Debug for Credential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let held = |field: &Option<String>| field.as_ref().map(|_| "<redacted>");
        f.debug_struct("Credential")
            .field("token", &held(&self.token))
            .field("password", &held(&self.password))
            .field("fields", &self.fields.keys().collect::<Vec<_>>())
            .finish()
    }
}

/// `credentials.json`: mode `0600`, every write under an exclusive lock on
/// `credentials.lock` beside it and replaced by rename.
#[derive(Debug, Clone)]
pub struct CredentialStore {
    store: Store<BTreeMap<String, Credential>>,
}

impl CredentialStore {
    /// The store kept in the file at `path`; nothing is read or created yet.
    #[must_use]
    pub fn at(path: impl Into<PathBuf>) -> Self {
        Self {
            store: Store::at(path.into(), LOCK_FILE, "credentials"),
        }
    }

    /// The credentials file.
    #[must_use]
    pub fn path(&self) -> &Path {
        self.store.path()
    }

    /// Every credential, by backend id; none when the file is absent.
    ///
    /// # Errors
    ///
    /// Fails when the file exists and cannot be read, or is not a credentials file.
    pub fn all(&self) -> Result<BTreeMap<String, Credential>, StoreError> {
        self.store.all()
    }

    /// The credential held for backend `id`, if any.
    ///
    /// # Errors
    ///
    /// Fails as [`Self::all`] does.
    pub fn get(&self, id: &str) -> Result<Option<Credential>, StoreError> {
        Ok(self.all()?.remove(id))
    }

    /// Keeps `credential` for backend `id`, replacing any held.
    ///
    /// # Errors
    ///
    /// Fails when the directory, the lock or the file cannot be created or
    /// written, or the existing file is not a credentials file.
    pub fn set(&self, id: &str, credential: Credential) -> Result<(), StoreError> {
        self.store
            .update(|all| {
                all.insert(id.to_string(), credential);
                true
            })
            .map(drop)
    }

    /// Forgets the credential held for backend `id`; whether there was one.
    ///
    /// # Errors
    ///
    /// Fails as [`Self::set`] does.
    pub fn remove(&self, id: &str) -> Result<bool, StoreError> {
        self.store.update(|all| all.remove(id).is_some())
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt as _;

    use super::*;

    fn token(value: &str) -> Credential {
        Credential {
            token: Some(value.into()),
            ..Credential::default()
        }
    }

    #[test]
    fn an_absent_file_holds_nothing_and_reading_it_writes_nothing() {
        let dir = tempfile::tempdir().expect("temp dir");
        let store = CredentialStore::at(dir.path().join("data").join(CREDENTIALS_FILE));
        assert!(store.all().expect("reads").is_empty());
        assert!(!store.path().exists());
        assert!(!dir.path().join("data").exists());
    }

    #[test]
    fn a_credential_is_kept_by_id_in_a_0600_file() {
        let dir = tempfile::tempdir().expect("temp dir");
        let store = CredentialStore::at(dir.path().join(CREDENTIALS_FILE));
        store.set("work", token("t1")).expect("sets");
        store
            .set(
                "home",
                Credential {
                    password: Some("p".into()),
                    ..Credential::default()
                },
            )
            .expect("sets");
        assert_eq!(store.get("work").expect("reads"), Some(token("t1")));
        assert_eq!(store.all().expect("reads").len(), 2);
        let mode = std::fs::metadata(store.path())
            .expect("stat")
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
        let lock = std::fs::metadata(dir.path().join(LOCK_FILE)).expect("stat");
        assert_eq!(lock.permissions().mode() & 0o777, 0o600);
        assert!(!store.store.staged_path().exists());
    }

    #[test]
    fn setting_replaces_and_removing_says_whether_there_was_one() {
        let dir = tempfile::tempdir().expect("temp dir");
        let store = CredentialStore::at(dir.path().join(CREDENTIALS_FILE));
        store.set("work", token("old")).expect("sets");
        store.set("work", token("new")).expect("sets");
        assert_eq!(store.get("work").expect("reads"), Some(token("new")));
        assert!(store.remove("work").expect("removes"));
        assert!(!store.remove("work").expect("removes"));
        assert_eq!(store.get("work").expect("reads"), None);
    }

    #[test]
    fn the_file_holds_only_the_fields_a_kind_uses() {
        let dir = tempfile::tempdir().expect("temp dir");
        let store = CredentialStore::at(dir.path().join(CREDENTIALS_FILE));
        store.set("work", token("t")).expect("sets");
        let written = std::fs::read_to_string(store.path()).expect("reads");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&written).expect("json"),
            serde_json::json!({"work": {"token": "t"}})
        );
    }

    #[test]
    fn debug_never_prints_a_secret() {
        let shown = format!(
            "{:?}",
            Credential {
                token: Some("hunter2".into()),
                password: Some("hunter3".into()),
                fields: BTreeMap::from([("link".into(), "https://example.net/#offer=x".into())]),
            }
        );
        assert!(!shown.contains("hunter"), "{shown}");
        assert!(!shown.contains("offer"), "{shown}");
    }

    #[test]
    fn a_kinds_own_fields_sit_beside_the_token_and_password_in_the_file() {
        let dir = tempfile::tempdir().expect("temp dir");
        let store = CredentialStore::at(dir.path().join(CREDENTIALS_FILE));
        let file = serde_json::json!({"desk": {"password": "p", "pairing-link": "l", "client-id": "c", "tries": 3}});
        std::fs::write(store.path(), file.to_string()).expect("writes");
        let held = store.get("desk").expect("reads").expect("held");
        assert_eq!(held.password.as_deref(), Some("p"));
        assert_eq!(held.field("client-id"), Some("c"));
        store.set("desk", held).expect("sets");
        let written = std::fs::read_to_string(store.path()).expect("reads");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&written).expect("json"),
            file
        );
    }

    #[test]
    fn a_failed_write_keeps_the_held_credentials_whatever_the_file_is_named() {
        let dir = tempfile::tempdir().expect("temp dir");
        let store = CredentialStore::at(dir.path().join("credentials.writing"));
        store.set("work", token("old")).expect("sets");
        std::fs::create_dir(store.store.staged_path()).expect("blocks staging");
        store.set("work", token("new")).expect_err("staging fails");
        assert_eq!(store.get("work").expect("reads"), Some(token("old")));
    }

    #[test]
    fn a_file_that_is_not_json_is_refused_naming_it() {
        let dir = tempfile::tempdir().expect("temp dir");
        let store = CredentialStore::at(dir.path().join(CREDENTIALS_FILE));
        std::fs::write(store.path(), "nope").expect("writes");
        let err = store.all().expect_err("refuses");
        assert!(err.to_string().contains(CREDENTIALS_FILE), "{err}");
    }
}
