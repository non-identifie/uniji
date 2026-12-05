//! The token a WebSocket listener of the Uniji protocol requires on every upgrade.

use std::fmt;
use std::io::Write as _;
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};

use crate::http::RequestHead;

/// The token's file name, in the directory that holds the listener's state.
pub const TOKEN_FILE: &str = "listener-token";

const TOKEN_BYTES: usize = 32;

/// The token every upgrade must present as `Authorization: Bearer`, read from its file on each
/// handshake or fixed for the listener's life.
#[derive(Clone, Debug)]
pub struct ListenerToken(Source);

#[derive(Clone)]
enum Source {
    File(PathBuf),
    Fixed(String),
}

impl fmt::Debug for Source {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::File(path) => f.debug_tuple("File").field(path).finish(),
            Self::Fixed(_) => f.debug_tuple("Fixed").finish_non_exhaustive(),
        }
    }
}

impl ListenerToken {
    /// Mints the file when absent and never rewrites one that exists.
    ///
    /// # Errors
    ///
    /// When the random source fails, or the file cannot be created or read.
    pub fn ensure(path: &Path) -> Result<Self> {
        if !path.exists() {
            write_new(path, &mint()?)?;
        }
        let token = Self(Source::File(path.to_path_buf()));
        token.read()?;
        Ok(token)
    }

    /// A token that never changes and is read from no file.
    pub fn fixed(token: String) -> Self {
        Self(Source::Fixed(token))
    }

    /// Writes a newly minted token to `path` and answers it. Takes effect on the next
    /// handshake, since every handshake reads the file.
    ///
    /// # Errors
    ///
    /// When the random source fails, or the file cannot be written or replaced.
    pub fn rotate(path: &Path) -> Result<String> {
        let token = mint()?;
        let staged = path.with_extension("rotating");
        let _ = std::fs::remove_file(&staged);
        write_new(&staged, &token)?;
        std::fs::rename(&staged, path)
            .with_context(|| format!("replacing the listener token at {}", path.display()))?;
        Ok(token)
    }

    /// The token as it stands, trimmed.
    ///
    /// # Errors
    ///
    /// When the token's file cannot be read.
    pub fn read(&self) -> Result<String> {
        match &self.0 {
            Source::Fixed(token) => Ok(token.clone()),
            Source::File(path) => std::fs::read_to_string(path)
                .map(|token| token.trim().to_string())
                .with_context(|| format!("reading the listener token at {}", path.display())),
        }
    }

    pub(crate) fn admits(&self, head: &RequestHead) -> bool {
        let expected = match self.read() {
            Ok(token) if !token.is_empty() => token,
            Ok(_) | Err(_) => {
                tracing::warn!(token = ?self.location(), "listener token unreadable; refusing");
                return false;
            }
        };
        let Some(presented) = head.header("authorization").and_then(bearer) else {
            return false;
        };
        constant_time_eq(presented.as_bytes(), expected.as_bytes())
    }

    fn location(&self) -> Option<&Path> {
        match &self.0 {
            Source::File(path) => Some(path),
            Source::Fixed(_) => None,
        }
    }
}

pub(crate) fn bearer(value: &str) -> Option<&str> {
    let (scheme, token) = value.split_once(' ')?;
    scheme.eq_ignore_ascii_case("bearer").then(|| token.trim())
}

pub(crate) fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

pub(crate) fn mint() -> Result<String> {
    let mut bytes = [0u8; TOKEN_BYTES];
    getrandom::fill(&mut bytes).map_err(|error| anyhow::anyhow!("no random source: {error}"))?;
    Ok(data_encoding::HEXLOWER.encode(&bytes))
}

fn write_new(path: &Path, token: &str) -> Result<()> {
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .with_context(|| format!("creating the listener token at {}", path.display()))?;
    writeln!(file, "{token}")
        .with_context(|| format!("writing the listener token at {}", path.display()))
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt as _;

    use super::*;
    use crate::http::{RequestHead, read_head};

    async fn head_with(header: Option<&str>) -> RequestHead {
        let mut raw = String::from(
            "GET / HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n",
        );
        if let Some(header) = header {
            raw.push_str(header);
            raw.push_str("\r\n");
        }
        raw.push_str("\r\n");
        read_head(&mut raw.as_bytes())
            .await
            .expect("reads")
            .expect("a complete head")
    }

    #[test]
    fn ensure_mints_a_0600_file_of_64_hex_chars() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join(TOKEN_FILE);
        let token = ListenerToken::ensure(&path).expect("mints");
        let mode = std::fs::metadata(&path)
            .expect("exists")
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
        let value = token.read().expect("reads");
        assert_eq!(value.len(), 64);
        assert!(value.chars().all(|c| c.is_ascii_hexdigit()));
    }

    #[test]
    fn ensure_keeps_an_existing_token() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join(TOKEN_FILE);
        std::fs::write(&path, "abc\n").expect("writes");
        let token = ListenerToken::ensure(&path).expect("keeps");
        assert_eq!(token.read().expect("reads"), "abc");
    }

    #[test]
    fn rotate_replaces_the_value_and_keeps_the_mode() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join(TOKEN_FILE);
        let token = ListenerToken::ensure(&path).expect("mints");
        let before = token.read().expect("reads");
        let rotated = ListenerToken::rotate(&path).expect("rotates");
        assert_ne!(before, rotated);
        assert_eq!(token.read().expect("reads"), rotated);
        let mode = std::fs::metadata(&path)
            .expect("exists")
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    #[tokio::test]
    async fn admits_only_the_matching_bearer() {
        let token = ListenerToken::fixed("s3cret".into());
        assert!(token.admits(&head_with(Some("Authorization: Bearer s3cret")).await));
        for refused in [
            Some("Authorization: Bearer wrong"),
            None,
            Some("Authorization: Basic s3cret"),
            Some("Authorization: Bearer "),
            Some("Authorization: Bearer s3cret2"),
        ] {
            assert!(!token.admits(&head_with(refused).await), "{refused:?}");
        }
        let in_query =
            read_head(&mut "GET /?token=s3cret HTTP/1.1\r\nUpgrade: websocket\r\n\r\n".as_bytes())
                .await
                .expect("reads")
                .expect("a head");
        assert!(!token.admits(&in_query));
    }

    #[tokio::test]
    async fn header_name_and_scheme_are_case_insensitive() {
        let token = ListenerToken::fixed("s3cret".into());
        assert!(token.admits(&head_with(Some("authorization: bearer s3cret")).await));
    }

    #[tokio::test]
    async fn a_trailing_newline_in_the_file_still_admits() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join(TOKEN_FILE);
        std::fs::write(&path, "s3cret\n").expect("writes");
        let token = ListenerToken::ensure(&path).expect("keeps");
        assert!(token.admits(&head_with(Some("Authorization: Bearer s3cret")).await));
    }

    #[tokio::test]
    async fn a_missing_file_admits_nobody() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join(TOKEN_FILE);
        let token = ListenerToken::ensure(&path).expect("mints");
        let value = token.read().expect("reads");
        std::fs::remove_file(&path).expect("removes");
        let header = format!("Authorization: Bearer {value}");
        assert!(!token.admits(&head_with(Some(&header)).await));
    }
}
