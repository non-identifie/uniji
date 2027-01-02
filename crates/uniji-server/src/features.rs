//! A backend's column in the backends README's table of what each backend serves,
//! read against what its translator advertises.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use uniji_protocol::backend::AdvertisedBackend;
use uniji_protocol::initialize::AgentCapabilitiesExt;
use uniji_protocol::initialize::CapabilitiesExt;
use uniji_protocol::initialize::InitializeRequestExt;

use uniji_protocol::envelope::{RpcError, error_code};
use uniji_protocol::initialize::{
    AgentCapabilities, Implementation, InitializeRequest, InitializeResponse, MarkKind,
    SessionCapabilitiesExt,
};
use uniji_protocol::meta::key;
use uniji_protocol::prompt::PromptCapabilities;
use uniji_protocol::session::{ListSessionsRequest, ListSessionsResponse, ResumeSessionRequest};

/// The capability key review advertises under. Review is linked above this crate,
/// so the crate repeats the key to read it.
pub const REVIEW_KEY: &str = "sh.uniji/review";

use crate::backend::Backend;

/// What a client is handed: the `initialize` result's capabilities, and the
/// sessions `sessions/list` answers.
pub trait Advertises: Sync {
    /// The capabilities the translator's `initialize` result carries.
    ///
    /// # Errors
    ///
    /// When the handshake or its reply fails.
    fn capabilities(&self) -> impl Future<Output = Result<AgentCapabilities, String>> + Send;
    /// The sessions the translator lists.
    ///
    /// # Errors
    ///
    /// When the listing or its reply fails.
    fn sessions(&self) -> impl Future<Output = Result<ListSessionsResponse, String>> + Send;
    /// The transcript entry kinds the translator emits, which no capability announces.
    fn entry_kinds(&self) -> &'static [&'static str];
    /// Whether `session/resume` is served, which no capability announces: a session's updates
    /// reach only the connections it was resumed on.
    ///
    /// # Errors
    ///
    /// When the request cannot be sent or its reply read.
    fn follows(&self) -> impl Future<Output = Result<bool, String>> + Send;
}

/// Whether a `session/resume` answered `reply`: refusing an unknown session is serving it.
#[must_use]
pub fn resume_served(reply: &Result<serde_json::Value, RpcError>) -> bool {
    !matches!(reply, Err(error) if error.code == error_code::METHOD_NOT_FOUND)
}

/// The session a [`Advertises::follows`] probe resumes, which no backend lists.
pub const UNKNOWN_SESSION: &str = "features-probe-unknown-session";

impl<B: Backend> Advertises for B {
    async fn capabilities(&self) -> Result<AgentCapabilities, String> {
        let params = InitializeRequest::uniji_client(Implementation::new("features", "0"));
        let params = serde_json::to_value(params).map_err(|error| error.to_string())?;
        let result = crate::serve::handshake(self, &crate::serve::Origin::default(), params)
            .await
            .map_err(|error| error.to_string())?;
        let result: InitializeResponse =
            serde_json::from_value(result).map_err(|error| error.to_string())?;
        Ok(result.capabilities)
    }

    async fn sessions(&self) -> Result<ListSessionsResponse, String> {
        let listed = self
            .list_sessions(ListSessionsRequest::default())
            .await
            .map_err(|error| error.to_string())?;
        serde_json::from_value(listed).map_err(|error| error.to_string())
    }

    fn entry_kinds(&self) -> &'static [&'static str] {
        Backend::entry_kinds(self)
    }

    async fn follows(&self) -> Result<bool, String> {
        let probe = ResumeSessionRequest {
            session_id: UNKNOWN_SESSION.into(),
            replay_from: None,
            config_options: Vec::new(),
            system_prompt: None,
            mcp_servers: None,
            additional_directories: None,
        };
        Ok(resume_served(&Box::pin(self.resume(probe)).await))
    }
}

const KEYS: &[&str] = &[
    "prompt.image",
    "prompt.audio",
    "prompt.embeddedContext",
    "prompt.skill",
    "turn.cancel",
    "turn.steer",
    "turn.rewind",
    "turn.fork",
    "turn.sideChat",
    "turn.explain",
    "session.options",
    "session.follow",
    "session.delete",
    "session.archive",
    "session.worktree",
    "session.pin",
    "session.set_aside",
    "session.setParent",
    "session.dismissAttention",
    "session.disarmArchive",
    "session.diff",
    "session.references",
    "session.startKey",
    "session.generateTitle",
    "session.page",
    "session.mcp",
    "session.additionalDirectories",
    "session.systemPrompt",
    "entry/agent_thought",
    "entry/plan_update",
    "entry/compaction_update",
    "entry/terminal_update",
    "entry/_sh.uniji/elicitation",
    "upload",
    "fetch",
    "fetch.paths",
    "directories",
    "home",
    "defaultCwd",
    "accounts",
    "auth",
    "review",
];

/// Rows no capability advertises, so `check()` cannot read them: each translator's own tests read
/// its cell with `served()`, beside the behaviour the cell describes.
pub(crate) const UNADVERTISED: &[&str] = &[
    "session.background",
    "session.unread",
    "session.origin",
    "session.forkPoint",
    "session.subagent",
    "session.sideChat",
    "fileLinks",
    "externalLinks",
    "directories.isRepoRoot",
];

/// Whether a server reaching no other advertises one live backend of `kind`, itself, and names it
/// on each of its agents, of which it must have one.
///
/// # Errors
///
/// Names what it advertises instead, or why its handshake could not be read.
pub async fn check_backend<A: Advertises>(kind: &str, server: &A) -> Result<(), String> {
    let capabilities = server.capabilities().await?;
    let backends = capabilities.backends();
    let [own] = backends.as_slice() else {
        return Err(format!("advertises {backends:?}, not itself alone"));
    };
    if *own != AdvertisedBackend::new(&own.id, &own.name, kind) {
        return Err(format!("advertises {own:?}, not a live {kind} backend"));
    }
    let agents = capabilities.adapters();
    if agents.is_empty() {
        return Err("advertises no agent to read a backend on".to_string());
    }
    match agents
        .iter()
        .find(|agent| agent.backend.as_ref() != Some(&own.id))
    {
        Some(astray) => Err(format!("{astray:?} does not name {}", own.id)),
        None => Ok(()),
    }
}

/// Whether `backend`'s cell in the row for `key` starts with ✅.
///
/// # Errors
///
/// When no table has a `backend` column, a cell is malformed, or no row names `key`.
pub fn served(doc: &str, backend: &str, key: &str) -> Result<bool, String> {
    column(doc, backend)?
        .get(key)
        .copied()
        .ok_or_else(|| format!("{key}: no row"))
}

/// A `✅ when …` cell reads as advertised, so `translator` must meet every
/// condition its column names, and list at least one session.
///
/// # Errors
///
/// Names each row the table and the translator disagree on, or the reason the
/// column or the translator could not be read.
pub async fn check<A: Advertises>(doc: &str, backend: &str, translator: &A) -> Result<(), String> {
    let column = column(doc, backend)?;
    let advertised = advertised(translator).await?;
    let mut wrong = Vec::new();
    for key in KEYS {
        match column.get(*key) {
            None => wrong.push(format!("{key}: no row")),
            Some(&said) if said != advertised.contains(*key) => wrong.push(format!(
                "{key}: the table says {}, the translator {}",
                mark(said),
                mark(!said)
            )),
            Some(_) => {}
        }
    }
    for key in column.keys() {
        if !KEYS.contains(&key.as_str()) && !UNADVERTISED.contains(&key.as_str()) {
            wrong.push(format!("{key}: a row nothing reads"));
        }
    }
    if wrong.is_empty() {
        Ok(())
    } else {
        Err(wrong.join("\n"))
    }
}

fn mark(served: bool) -> &'static str {
    if served { "✅" } else { "❌" }
}

fn column(doc: &str, backend: &str) -> Result<BTreeMap<String, bool>, String> {
    let mut column = BTreeMap::new();
    let mut found = false;
    let mut lines = doc.lines().peekable();
    while let Some(line) = lines.next() {
        let is_header = line.starts_with('|')
            && lines
                .peek()
                .is_some_and(|next| next.starts_with("|---") || next.starts_with("| ---"));
        if !is_header {
            continue;
        }
        let header = cells(line);
        let at = |name: &str| header.iter().position(|cell| *cell == name);
        let (Some(key_at), Some(backend_at)) = (at("Key"), at(backend)) else {
            continue;
        };
        found = true;
        lines.next();
        while let Some(row) = lines.next_if(|row| row.starts_with('|')) {
            let row = cells(row);
            let (Some(key), Some(cell)) = (row.get(key_at), row.get(backend_at)) else {
                return Err(format!("a row too short for its table: {row:?}"));
            };
            let key = key.trim_matches('`').to_string();
            let served = if cell.starts_with('✅') {
                true
            } else if cell.starts_with('❌') {
                false
            } else {
                return Err(format!(
                    "{key}: {backend}'s cell starts with neither ✅ nor ❌"
                ));
            };
            if column.insert(key.clone(), served).is_some() {
                return Err(format!("{key}: two rows"));
            }
        }
    }
    if found {
        Ok(column)
    } else {
        Err(format!("no table has a {backend} column"))
    }
}

fn cells(row: &str) -> Vec<&str> {
    row.trim()
        .trim_start_matches('|')
        .trim_end_matches('|')
        .split('|')
        .map(str::trim)
        .collect()
}

fn prompt_rows(prompt: &PromptCapabilities) -> [(&'static str, bool); 4] {
    [
        ("prompt.image", prompt.image.is_some()),
        ("prompt.audio", prompt.audio.is_some()),
        ("prompt.embeddedContext", prompt.embedded_context.is_some()),
        ("prompt.skill", prompt.skill.is_some()),
    ]
}

async fn advertised<A: Advertises>(translator: &A) -> Result<BTreeSet<String>, String> {
    let mut advertised = BTreeSet::new();
    let mut read = |key: &str, served: bool| {
        if served {
            advertised.insert(key.to_string());
        }
    };
    let capabilities = translator.capabilities().await?;
    let declared = |name: &str| capabilities.capability::<serde_json::Value>(name).is_some();
    for name in [key::UPLOAD, key::FETCH, key::DIRECTORIES, REVIEW_KEY] {
        read(name.trim_start_matches("sh.uniji/"), declared(name));
    }
    let fetch = capabilities.fetch();
    read(
        "fetch.paths",
        fetch.is_some_and(|fetch| fetch.paths.is_some()),
    );
    let session = capabilities.session_capabilities();
    let marks = session.marks();
    for (field, served) in [
        ("delete", session.delete.is_some()),
        ("archive", session.archive.is_some()),
        ("worktree", session.worktree()),
        ("pin", marks.contains(&MarkKind::Pinned)),
        ("set_aside", marks.contains(&MarkKind::SetAside)),
        ("setParent", session.set_parent()),
        ("dismissAttention", session.attention()),
        ("disarmArchive", session.pending_archive()),
        ("diff", session.diff()),
        ("references", session.references()),
        ("startKey", session.start_key()),
        ("generateTitle", session.generate_title()),
        ("page", session.page()),
        ("options", session.options.is_some()),
        ("mcp", session.mcp.is_some()),
        (
            "additionalDirectories",
            session.additional_directories.is_some(),
        ),
        ("systemPrompt", session.system_prompt.is_some()),
    ] {
        read(&format!("session.{field}"), served);
    }
    read("session.follow", translator.follows().await?);
    let kinds = translator.entry_kinds();
    for kind in [
        "agent_thought",
        "plan_update",
        "compaction_update",
        "terminal_update",
        "_sh.uniji/elicitation",
    ] {
        read(&format!("entry/{kind}"), kinds.contains(&kind));
    }
    read("home", declared(key::HOME));
    read("defaultCwd", declared(key::DEFAULT_CWD));
    read("accounts", capabilities.accounts().is_some());
    read("auth", declared(key::AUTH));

    if let Some(prompt) = capabilities.session_capabilities().prompt {
        for (key, granted) in prompt_rows(&prompt) {
            read(key, granted);
        }
    }
    let listed = translator.sessions().await?;
    if listed.sessions.is_empty() {
        return Err("no session listed, so no turn.* or prompt.* row can be read".into());
    }
    for session in &listed.sessions {
        let turn = &session.uniji.capabilities;
        read("turn.cancel", turn.cancel.is_some());
        read("turn.steer", turn.steer.is_some());
        read("turn.rewind", turn.rewind.is_some());
        read("turn.fork", turn.fork.is_some());
        let side_chats = turn.fork.as_ref().is_some_and(|fork| fork.side_chat);
        read("turn.sideChat", side_chats);
        read("turn.explain", turn.explain.is_some());
        if session.status().is_bound() {
            for (key, granted) in prompt_rows(&session.uniji.prompt_capabilities) {
                read(key, granted);
            }
        }
    }
    Ok(advertised)
}

#[cfg(test)]
mod tests {
    use super::*;

    const DOC: &str = "\
| Group | Key | One | Two |
|---|---|---|---|
| A | `upload` | ✅ | ❌ |
| | `fetch` | ✅ when asked | ❌ |

| Key | One |
|---|---|
| `home` | ❌ |
";

    #[test]
    fn a_column_is_read_across_every_table_naming_it() {
        let one = column(DOC, "One").expect("read");
        assert_eq!(
            one,
            BTreeMap::from([
                ("upload".into(), true),
                ("fetch".into(), true),
                ("home".into(), false),
            ])
        );
        assert_eq!(column(DOC, "Two").expect("read").len(), 2);
    }

    #[test]
    fn a_single_cell_is_read_by_its_key() {
        assert_eq!(served(DOC, "One", "upload"), Ok(true));
        assert_eq!(served(DOC, "Two", "fetch"), Ok(false));
        assert!(served(DOC, "One", "review").is_err());
    }

    #[test]
    fn a_column_no_table_has_is_refused() {
        assert!(column(DOC, "Three").is_err());
    }

    #[test]
    fn a_cell_that_is_neither_yes_nor_no_is_refused() {
        let doc = "| Key | One |\n|---|---|\n| `home` | maybe |\n";
        assert!(column(doc, "One").is_err());
    }

    #[test]
    fn a_key_twice_is_refused() {
        let doc = "| Key | One |\n|---|---|\n| `home` | ✅ |\n| `home` | ❌ |\n";
        assert!(column(doc, "One").is_err());
    }
}
