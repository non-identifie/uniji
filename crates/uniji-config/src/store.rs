//! A JSON object kept in one private file: mode `0600`, every write under an exclusive
//! lock on a file beside it and replaced by rename.

use std::fs::File;
use std::io::Write as _;
use std::marker::PhantomData;
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::{Path, PathBuf};

use serde::Serialize;
use serde::de::DeserializeOwned;

/// A store file that cannot be read, written or understood.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum StoreError {
    /// Reading, creating or writing the file or its directory failed.
    #[error("{action} {path}: {source}")]
    Io {
        /// What was being done: `reading`, `creating`, `opening`, `locking`, `writing` or `replacing`.
        action: &'static str,
        /// The file or directory involved.
        path: PathBuf,
        /// The underlying error.
        #[source]
        source: std::io::Error,
    },
    /// The file is not a JSON object of what it keeps.
    #[error("{path} is not a {kind} file: {detail}")]
    Malformed {
        /// The file.
        path: PathBuf,
        /// What it keeps, such as `credentials` or `secrets`.
        kind: &'static str,
        /// What the parser reported.
        detail: String,
    },
    /// A secret was given the name the relayed servers' credentials are kept under.
    #[error(
        "`servers` is where the credentials of relayed servers are kept: give the secret another name"
    )]
    Reserved,
}

/// One JSON object in one private file, for what a program keeps beside the daemon's own files.
#[derive(Debug, Clone)]
pub struct Store<T> {
    path: PathBuf,
    lock_file: &'static str,
    kind: &'static str,
    holds: PhantomData<fn() -> T>,
}

impl<T: Default + Serialize + DeserializeOwned> Store<T> {
    /// The store kept in the file at `path`, locked by `lock_file` beside it; nothing is read or
    /// created yet. `kind` is what an error calls the file.
    #[must_use]
    pub fn at(path: PathBuf, lock_file: &'static str, kind: &'static str) -> Self {
        Self {
            path,
            lock_file,
            kind,
            holds: PhantomData,
        }
    }

    /// The file.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// What the file holds; the default when it is missing.
    ///
    /// # Errors
    ///
    /// When the file cannot be read or does not hold a `T`.
    pub fn all(&self) -> Result<T, StoreError> {
        let source = match std::fs::read(&self.path) {
            Ok(source) => source,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(T::default()),
            Err(source) => return Err(io("reading", &self.path, source)),
        };
        serde_json::from_slice(&source).map_err(|err| self.malformed(&err))
    }

    /// Applies `change` under the lock, and writes the file when it returns `true`, which this
    /// then returns.
    ///
    /// # Errors
    ///
    /// When the file or its directory cannot be read, created, locked or written.
    pub fn update(&self, change: impl FnOnce(&mut T) -> bool) -> Result<bool, StoreError> {
        if let Some(dir) = self.path.parent() {
            crate::create_private_dir(dir).map_err(|source| io("creating", dir, source))?;
        }
        let _lock = self.lock()?;
        let mut all = self.all()?;
        let changed = change(&mut all);
        if changed {
            self.write(&all)?;
        }
        Ok(changed)
    }

    fn lock(&self) -> Result<File, StoreError> {
        let path = self.path.with_file_name(self.lock_file);
        let file = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(&path)
            .map_err(|source| io("opening", &path, source))?;
        file.lock().map_err(|source| io("locking", &path, source))?;
        Ok(file)
    }

    pub(crate) fn staged_path(&self) -> PathBuf {
        let mut name = self.path.file_name().unwrap_or_default().to_os_string();
        name.push(".writing");
        self.path.with_file_name(name)
    }

    fn write(&self, all: &T) -> Result<(), StoreError> {
        let staged = self.staged_path();
        let _ = std::fs::remove_file(&staged);
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&staged)
            .map_err(|source| io("creating", &staged, source))?;
        let json = serde_json::to_vec_pretty(all).map_err(|err| self.malformed(&err))?;
        file.write_all(&json)
            .map_err(|source| io("writing", &staged, source))?;
        std::fs::rename(&staged, &self.path).map_err(|source| io("replacing", &self.path, source))
    }

    /// `serde_json`'s own message quotes the value it refused, which may be a secret.
    fn malformed(&self, err: &serde_json::Error) -> StoreError {
        let what = match err.classify() {
            serde_json::error::Category::Data => "unexpected value",
            serde_json::error::Category::Io
            | serde_json::error::Category::Syntax
            | serde_json::error::Category::Eof => "invalid JSON",
        };
        StoreError::Malformed {
            path: self.path.clone(),
            kind: self.kind,
            detail: format!("{what} at line {}, column {}", err.line(), err.column()),
        }
    }
}

fn io(action: &'static str, path: &Path, source: std::io::Error) -> StoreError {
    StoreError::Io {
        action,
        path: path.to_path_buf(),
        source,
    }
}
