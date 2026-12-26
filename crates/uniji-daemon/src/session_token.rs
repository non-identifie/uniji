//! Which session each MCP server the daemon hands out was given to.

use std::collections::HashMap;
use std::io::Write as _;
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::{Path, PathBuf};

use data_encoding::HEXLOWER;
use tokio_util::sync::CancellationToken;
use uniji_protocol::session::SessionId;

struct Held {
    session: Option<SessionId>,
    dropped: CancellationToken,
    /// Written to the token file; a relayed session's token is minted again after a restart.
    kept: bool,
    /// Kept on disk but refused: its session's file is there and did not restore.
    dormant: bool,
}

impl Held {
    fn new(session: Option<SessionId>) -> Self {
        Self {
            session,
            dropped: CancellationToken::new(),
            kept: true,
            dormant: false,
        }
    }
}

/// A token is minted unbound and bound once the agent's reply names the session.
#[derive(Default)]
pub struct SessionTokens {
    tokens: std::sync::Mutex<HashMap<String, Held>>,
    /// Where bound tokens are kept, so an agent's MCP server outlives a
    /// daemon restart.
    file: Option<PathBuf>,
}

impl std::fmt::Debug for SessionTokens {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionTokens")
            .field("held", &self.held().len())
            .field("file", &self.file)
            .finish_non_exhaustive()
    }
}

impl SessionTokens {
    /// A store that reads its bound tokens from `file` and rewrites it on each
    /// change. A file that cannot be read starts the store empty.
    #[must_use]
    pub fn persisted(file: PathBuf) -> Self {
        let bound: HashMap<String, SessionId> = std::fs::read(&file)
            .inspect_err(|error| {
                if error.kind() != std::io::ErrorKind::NotFound {
                    tracing::warn!(file = %file.display(), %error, "agents' bound tokens are not recognized: the token file could not be read");
                }
            })
            .ok()
            .and_then(|bytes| {
                serde_json::from_slice(&bytes)
                    .inspect_err(|error| {
                        tracing::warn!(file = %file.display(), %error, "ignoring an unreadable token file");
                    })
                    .ok()
            })
            .unwrap_or_default();
        Self {
            tokens: std::sync::Mutex::new(
                bound
                    .into_iter()
                    .map(|(token, session_id)| (token, Held::new(Some(session_id))))
                    .collect(),
            ),
            file: Some(file),
        }
    }

    fn held(&self) -> std::sync::MutexGuard<'_, HashMap<String, Held>> {
        self.tokens
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn persist(&self, tokens: &HashMap<String, Held>) {
        let Some(file) = &self.file else {
            return;
        };
        let bound: HashMap<&String, &SessionId> = tokens
            .iter()
            .filter(|(_, held)| held.kept)
            .filter_map(|(token, held)| held.session.as_ref().map(|id| (token, id)))
            .collect();
        let written = serde_json::to_vec(&bound)
            .map_err(std::io::Error::other)
            .and_then(|bytes| write_private(file, &bytes));
        if let Err(error) = written {
            tracing::warn!(file = %file.display(), %error, "could not keep the session tokens");
        }
    }

    /// Drops every bound token whose session `keep` refuses.
    pub(crate) fn retain_sessions(&self, keep: impl Fn(&SessionId) -> bool) {
        let mut tokens = self.held();
        drop_where(&mut tokens, |held| {
            held.session.as_ref().is_some_and(|id| !keep(id))
        });
        self.persist(&tokens);
    }

    /// Wakes the bound tokens whose session `restored` holds, keeps those whose
    /// session is only `on_disk` dormant, drops the rest, and answers the
    /// sessions left dormant.
    pub(crate) fn resume(
        &self,
        restored: impl Fn(&SessionId) -> bool,
        on_disk: impl Fn(&SessionId) -> bool,
    ) -> Vec<SessionId> {
        let mut tokens = self.held();
        drop_where(&mut tokens, |held| {
            held.session
                .as_ref()
                .is_some_and(|id| !restored(id) && !on_disk(id))
        });
        let mut dormant = Vec::new();
        for held in tokens.values_mut() {
            if let Some(id) = &held.session {
                held.dormant = !restored(id);
                if held.dormant {
                    dormant.push(id.clone());
                }
            }
        }
        self.persist(&tokens);
        dormant
    }

    /// Mints a token bound to no session yet.
    ///
    /// # Errors
    ///
    /// When the system has no randomness to give.
    pub fn mint(&self) -> std::io::Result<String> {
        let token = random_hex(16)?;
        self.held().insert(token.clone(), Held::new(None));
        Ok(token)
    }

    /// Holds `token`, minted elsewhere, bound to no session, so the servers it opens see it held.
    pub fn hold(&self, token: &str) {
        self.held()
            .entry(token.to_string())
            .or_insert_with(|| Held::new(None));
    }

    /// Mints a token bound to `session_id` that the token file does not keep.
    ///
    /// # Errors
    ///
    /// When the system has no randomness to give.
    pub fn mint_unkept(&self, session_id: SessionId) -> std::io::Result<String> {
        let token = random_hex(16)?;
        let mut held = Held::new(Some(session_id));
        held.kept = false;
        self.held().insert(token.clone(), held);
        Ok(token)
    }

    /// Binds `token` to the session the agent's reply named, and keeps it.
    pub fn bind(&self, token: &str, session_id: SessionId) {
        let mut tokens = self.held();
        tokens
            .entry(token.to_string())
            .or_insert_with(|| Held::new(None))
            .session = Some(session_id);
        self.persist(&tokens);
    }

    /// The session `token` is bound to, `None` for an unknown or unbound token.
    #[must_use]
    pub fn session(&self, token: &str) -> Option<SessionId> {
        self.held()
            .get(token)
            .filter(|held| !held.dormant)
            .and_then(|held| held.session.clone())
    }

    /// Whether `token` was minted here and not yet dropped, bound or not: an
    /// agent may reach its servers before its reply binds the token.
    #[must_use]
    pub fn holds(&self, token: &str) -> bool {
        self.held().get(token).is_some_and(|held| !held.dormant)
    }

    /// Cancelled once `token` is dropped; `None` for a token not held.
    #[must_use]
    pub fn dropped(&self, token: &str) -> Option<CancellationToken> {
        self.held()
            .get(token)
            .filter(|held| !held.dormant)
            .map(|held| held.dropped.clone())
    }

    /// Drops `token` when it was minted and never bound: its session was never made.
    pub fn drop_unbound(&self, token: &str) {
        let mut tokens = self.held();
        if tokens.get(token).is_some_and(|held| held.session.is_none())
            && let Some(held) = tokens.remove(token)
        {
            held.dropped.cancel();
        }
    }

    /// Drops every token bound to `session_id`.
    pub fn forget_session(&self, session_id: &SessionId) {
        let mut tokens = self.held();
        if drop_where(&mut tokens, |held| {
            held.session.as_ref() == Some(session_id)
        }) {
            self.persist(&tokens);
        }
    }
}

/// Answers whether any token was dropped.
fn drop_where(tokens: &mut HashMap<String, Held>, drop: impl Fn(&Held) -> bool) -> bool {
    let before = tokens.len();
    tokens.retain(|_, held| {
        let dropped = drop(held);
        if dropped {
            held.dropped.cancel();
        }
        !dropped
    });
    tokens.len() != before
}

/// Owner-only, and swapped in whole so a crash never leaves half a file.
pub(crate) fn write_private(file: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let staged = file.with_extension("json.tmp");
    let mut out = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&staged)?;
    out.write_all(bytes)?;
    out.sync_all()?;
    std::fs::rename(&staged, file)
}

/// `byte_count` random bytes, as lowercase hex.
///
/// # Errors
///
/// When the system has no randomness to give.
pub fn random_hex(byte_count: usize) -> std::io::Result<String> {
    let mut buffer = vec![0; byte_count];
    getrandom::fill(&mut buffer).map_err(std::io::Error::other)?;
    Ok(HEXLOWER.encode(&buffer))
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt as _;
    use std::sync::Arc;

    use super::*;

    fn file(dir: &tempfile::TempDir) -> std::path::PathBuf {
        dir.path().join("session-tokens.json")
    }

    #[test]
    fn a_token_file_that_cannot_be_read_is_logged() {
        let (log, _guard) = crate::log_capture::Captured::start();
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(file(&dir), "{}").expect("writes");
        std::fs::set_permissions(file(&dir), std::fs::Permissions::from_mode(0o000))
            .expect("chmod");

        let tokens = SessionTokens::persisted(file(&dir));

        assert!(tokens.held().is_empty());
        assert!(
            log.text().contains("token file could not be read"),
            "{}",
            log.text()
        );
    }

    #[test]
    fn a_missing_token_file_is_not_logged() {
        let (log, _guard) = crate::log_capture::Captured::start();
        let dir = tempfile::tempdir().expect("tempdir");

        let tokens = SessionTokens::persisted(file(&dir));

        assert!(tokens.held().is_empty());
        assert_eq!(log.text(), "");
    }

    #[test]
    fn bound_tokens_survive_a_reload() {
        let dir = tempfile::tempdir().expect("tempdir");
        let tokens = SessionTokens::persisted(file(&dir));
        let token = tokens.mint().expect("a token");
        tokens.bind(&token, "stub:1:a".to_string());

        let reloaded = SessionTokens::persisted(file(&dir));
        assert_eq!(reloaded.session(&token), Some("stub:1:a".to_string()));
    }

    #[test]
    fn a_forgotten_session_is_not_reloaded() {
        let dir = tempfile::tempdir().expect("tempdir");
        let tokens = SessionTokens::persisted(file(&dir));
        let token = tokens.mint().expect("a token");
        tokens.bind(&token, "stub:1:a".to_string());
        tokens.forget_session(&"stub:1:a".to_string());

        let reloaded = SessionTokens::persisted(file(&dir));
        assert_eq!(reloaded.session(&token), None);
    }

    #[test]
    fn unbound_tokens_are_not_persisted() {
        let dir = tempfile::tempdir().expect("tempdir");
        let tokens = SessionTokens::persisted(file(&dir));
        let unbound = tokens.mint().expect("a token");
        let bound = tokens.mint().expect("a token");
        tokens.bind(&bound, "stub:1:a".to_string());

        let text = std::fs::read_to_string(file(&dir)).expect("the token file");
        assert!(!text.contains(&unbound), "{text}");
    }

    #[test]
    fn the_token_file_is_private() {
        let dir = tempfile::tempdir().expect("tempdir");
        let tokens = SessionTokens::persisted(file(&dir));
        let token = tokens.mint().expect("a token");
        tokens.bind(&token, "stub:1:a".to_string());

        let mode = std::fs::metadata(file(&dir))
            .expect("the token file")
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    #[test]
    fn retained_sessions_keep_their_tokens_only() {
        let dir = tempfile::tempdir().expect("tempdir");
        let tokens = SessionTokens::persisted(file(&dir));
        let kept = tokens.mint().expect("a token");
        tokens.bind(&kept, "stub:1:kept".to_string());
        let gone = tokens.mint().expect("a token");
        tokens.bind(&gone, "stub:1:gone".to_string());

        tokens.retain_sessions(|session_id| session_id == "stub:1:kept");
        let reloaded = SessionTokens::persisted(file(&dir));
        assert_eq!(reloaded.session(&kept), Some("stub:1:kept".to_string()));
        assert_eq!(reloaded.session(&gone), None);
    }

    #[test]
    fn dropping_a_token_cancels_what_it_opened() {
        let tokens = SessionTokens::default();
        let kept = tokens.mint().expect("a token");
        tokens.bind(&kept, "stub:1:kept".to_string());
        let forgotten = tokens.mint().expect("a token");
        tokens.bind(&forgotten, "stub:1:forgotten".to_string());
        let retained_out = tokens.mint().expect("a token");
        tokens.bind(&retained_out, "stub:1:gone".to_string());
        let [kept_dropped, forgotten_dropped, retained_out_dropped] =
            [&kept, &forgotten, &retained_out].map(|token| tokens.dropped(token).expect("held"));

        tokens.forget_session(&"stub:1:forgotten".to_string());
        tokens.retain_sessions(|session_id| session_id != "stub:1:gone");

        assert!(forgotten_dropped.is_cancelled());
        assert!(retained_out_dropped.is_cancelled());
        assert!(!kept_dropped.is_cancelled());
        assert!(tokens.dropped(&forgotten).is_none());
    }

    #[test]
    fn a_token_no_session_bound_is_released_and_a_bound_one_kept() {
        let tokens = Arc::new(SessionTokens::default());
        let unbound = tokens.mint().expect("a token");
        let bound = tokens.mint().expect("a token");
        tokens.bind(&bound, "stub:1:a".to_string());
        let unbound_dropped = tokens.dropped(&unbound).expect("held");

        let refused = crate::extension::SessionServer::tokened(
            agent_client_protocol::v1::schema::McpServer::Stdio(
                agent_client_protocol::v1::schema::McpServerStdio::new("uniji", "/bin/uniji"),
            ),
            &tokens,
            unbound.clone(),
        );
        (refused.release)();
        tokens.drop_unbound(&bound);

        assert!(!tokens.holds(&unbound));
        assert!(unbound_dropped.is_cancelled());
        assert!(tokens.holds(&bound));
    }

    #[test]
    fn a_session_only_on_disk_keeps_its_token_dormant() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let tokens = SessionTokens::persisted(file(&dir));
        let restored = tokens.mint().expect("a token");
        tokens.bind(&restored, "stub:1:a".to_string());
        let unread = tokens.mint().expect("a token");
        tokens.bind(&unread, "stub:1:b".to_string());
        let gone = tokens.mint().expect("a token");
        tokens.bind(&gone, "stub:1:c".to_string());

        let dormant = tokens.resume(|id| id == "stub:1:a", |id| id != "stub:1:c");

        assert_eq!(dormant, vec!["stub:1:b".to_string()]);
        assert_eq!(tokens.session(&restored), Some("stub:1:a".to_string()));
        assert!(!tokens.holds(&unread));
        assert_eq!(tokens.session(&unread), None);
        assert!(!tokens.holds(&gone));
        let reloaded = SessionTokens::persisted(file(&dir));
        assert_eq!(reloaded.session(&unread), Some("stub:1:b".to_string()));
        assert_eq!(reloaded.session(&gone), None);
    }
}
