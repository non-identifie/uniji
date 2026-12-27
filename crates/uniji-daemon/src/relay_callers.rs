//! The session tools for agents running on a relayed server: one token per server, registered
//! once in that server's configuration, and the caller each call names resolved to a token of
//! its own session.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::{Mutex, PoisonError};

use serde_json::Value;
use uniji_client::backends::Declared;
use uniji_client::merge::BackendId;
use uniji_config::BackendKind;
use uniji_protocol::session::SessionId;

use crate::session_token::{SessionTokens, random_hex, write_private};

/// How a relayed server's agents call the session tools, as its kind registers it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ToolCaller {
    /// Each `tools/call` names the calling session in its `_meta`, under this key.
    Named(&'static str),
    /// A call names no session.
    Unnamed,
    /// A call names its session under this key when it has one, and acts as no session when
    /// it names none.
    Optional(&'static str),
}

/// The kinds whose agents get the session tools, each with how its calls name their caller.
pub type ToolCallers = Vec<(BackendKind, ToolCaller)>;

/// A relayed server whose agents reach the session tools with one token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallerServer {
    /// Its id in the configuration file.
    pub id: BackendId,
    /// How its calls name their caller.
    pub caller: ToolCaller,
}

/// Every relayed server's token, and the token minted for each relayed session that called.
#[derive(Debug, Default)]
pub struct RelayCallers {
    servers: HashMap<String, CallerServer>,
    sessions: Mutex<HashMap<SessionId, String>>,
}

impl RelayCallers {
    /// The tokens `file` keeps for the relayed servers in `declared` whose kind `callers`
    /// registers, minting and writing one for each server that has none yet. A file that cannot
    /// be read or decoded is left as it is, and no server is given a token.
    pub fn keep(file: &Path, declared: &[Declared], callers: &[(BackendKind, ToolCaller)]) -> Self {
        let mut kept = match kept_tokens(file) {
            Ok(kept) => kept,
            Err(error) => {
                tracing::warn!(file = %file.display(), %error, "serving no relayed server's token");
                return Self::default();
            }
        };
        let mut servers = HashMap::new();
        let mut minted = false;
        for server in declared {
            let Some(caller) = callers
                .iter()
                .find_map(|(kind, caller)| (*kind == server.backend.kind).then_some(*caller))
            else {
                continue;
            };
            let id = server.id.0.clone();
            let token = match kept.get(&id) {
                Some(token) => token.clone(),
                None => match random_hex(16) {
                    Ok(token) => {
                        minted = true;
                        kept.insert(id.clone(), token.clone());
                        token
                    }
                    Err(error) => {
                        tracing::warn!(server = %id, %error, "no token minted for a relayed server's agents");
                        continue;
                    }
                },
            };
            servers.insert(
                token,
                CallerServer {
                    id: server.id.clone(),
                    caller,
                },
            );
        }
        if minted {
            let written = serde_json::to_vec_pretty(&kept)
                .map_err(std::io::Error::other)
                .and_then(|bytes| write_private(file, &bytes));
            if let Err(error) = written {
                tracing::warn!(file = %file.display(), %error, "could not keep the relayed servers' tokens");
            }
        }
        Self {
            servers,
            sessions: Mutex::default(),
        }
    }

    /// Every relayed server's token.
    pub fn tokens(&self) -> impl Iterator<Item = &str> {
        self.servers.keys().map(String::as_str)
    }

    /// The relayed server `token` was handed to.
    #[must_use]
    pub fn server(&self, token: &str) -> Option<&CallerServer> {
        self.servers.get(token)
    }

    /// A token bound to `session`, minted on its first call.
    ///
    /// # Errors
    ///
    /// When the system has no randomness to give.
    pub fn session_token(
        &self,
        tokens: &SessionTokens,
        session: &SessionId,
    ) -> std::io::Result<String> {
        let mut sessions = self.sessions.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(token) = sessions.get(session)
            && tokens.session(token).as_ref() == Some(session)
        {
            return Ok(token.clone());
        }
        let token = tokens.mint_unkept(session.clone())?;
        sessions.insert(session.clone(), token.clone());
        Ok(token)
    }
}

/// The caller a `tools/call` names under `key`, in its `_meta`.
#[must_use]
pub fn named_caller<'a>(call: &'a Value, key: &str) -> Option<&'a str> {
    call.get("params")?
        .get("_meta")?
        .get(key)?
        .as_str()
        .filter(|caller| !caller.is_empty())
}

fn kept_tokens(file: &Path) -> std::io::Result<BTreeMap<String, String>> {
    match std::fs::read(file) {
        Ok(bytes) => serde_json::from_slice(&bytes).map_err(std::io::Error::from),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(BTreeMap::new()),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    fn keep(file: &Path) -> RelayCallers {
        let declared = Declared {
            id: "desk".into(),
            backend: serde_json::from_value(serde_json::json!({"kind": "desk", "address": "desk"}))
                .expect("a server table"),
            credential: uniji_config::Credential::default(),
        };
        let callers = [(BackendKind::named("desk"), ToolCaller::Unnamed)];
        RelayCallers::keep(file, &[declared], &callers)
    }

    fn file_holding(bytes: &[u8]) -> (tempfile::TempDir, std::path::PathBuf) {
        let dir = tempfile::tempdir().expect("tempdir");
        let file = dir.path().join("relay-tokens.json");
        std::fs::write(&file, bytes).expect("written");
        (dir, file)
    }

    #[test]
    fn a_missing_file_is_given_a_token_that_the_next_run_reads() {
        let dir = tempfile::tempdir().expect("tempdir");
        let file = dir.path().join("relay-tokens.json");

        let minted: Vec<String> = keep(&file).tokens().map(str::to_string).collect();

        assert_eq!(minted.len(), 1);
        assert_eq!(keep(&file).tokens().collect::<Vec<_>>(), minted);
    }

    #[test]
    fn a_file_that_does_not_decode_is_left_as_it_is_and_serves_no_token() {
        let (_dir, file) = file_holding(b"{\"desk\":");

        let callers = keep(&file);

        assert_eq!(callers.tokens().count(), 0);
        assert_eq!(std::fs::read(&file).expect("read"), b"{\"desk\":");
    }

    #[test]
    fn a_file_that_cannot_be_read_is_left_as_it_is_and_serves_no_token() {
        let dir = tempfile::tempdir().expect("tempdir");
        let file = dir.path().join("relay-tokens.json");
        // A link to itself fails to read for root too, and minting would rename a file over it.
        std::os::unix::fs::symlink(&file, &file).expect("linked");

        let callers = keep(&file);

        assert_eq!(callers.tokens().count(), 0);
        assert_eq!(std::fs::read_link(&file).expect("still a link"), file);
    }
}
