//! The MCP servers `[tools.<name>]` declares and the roots `[sessions] directories`
//! lists, handed to every session's agent after the daemon's own and before a client's, and
//! whether `[sessions] auto-title` has the daemon title them, and what `[explain]` names.

use std::cell::OnceCell;
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Mutex;

use agent_client_protocol::v1::schema::{
    EnvVariable, HttpHeader, McpServer, McpServerHttp, McpServerStdio,
};
use uniji_config::{Explain, SecretStore, StoreError, ToolServer, ToolValue, UserConfig};
use uniji_server::sync::locked;

/// What the configuration declares for every session, read once when the daemon starts.
#[derive(Debug, Default)]
pub struct DeclaredSetup {
    servers: Vec<McpServer>,
    /// Every declared server left on, or why it is left out, for the daemon's own connections.
    reachable: BTreeMap<String, Result<Reachable, String>>,
    directories: Vec<PathBuf>,
    auto_title: bool,
    explain: Explain,
    /// The agents already warned about, since every bind asks again.
    warned: Mutex<BTreeSet<String>>,
}

/// A declared server as the daemon connects to it itself.
#[derive(Clone)]
pub(crate) struct Reachable {
    pub(crate) server: McpServer,
    /// What [`Self::without_secrets`] cuts, longest first.
    secrets: Vec<String>,
}

impl std::fmt::Debug for Reachable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Reachable")
            .field("server", &crate::client_setup::v1_name(&self.server))
            .finish_non_exhaustive()
    }
}

impl Reachable {
    /// `secrets` are the values kept for the server, one of a header with its scheme before it.
    fn new(server: McpServer, secrets: &[String]) -> Self {
        let bare = secrets.iter().filter_map(|value| {
            let (_scheme, credential) = value.split_once(' ')?;
            Some(credential.trim().to_string())
        });
        let mut cut: Vec<String> = secrets.iter().cloned().chain(bare).collect();
        let escaped: Vec<String> = cut
            .iter()
            .map(|value| serde_json::Value::from(value.as_str()).to_string())
            .map(|quoted| quoted[1..quoted.len() - 1].to_string())
            .collect();
        cut.extend(escaped);
        cut.retain(|value| !value.is_empty());
        cut.sort_by_key(|value| std::cmp::Reverse(value.len()));
        cut.dedup();
        Self {
            server,
            secrets: cut,
        }
    }

    /// `text` with every secret of the server cut out, for a log or a person to read.
    pub(crate) fn without_secrets(&self, text: &str) -> String {
        self.secrets.iter().fold(text.to_string(), |text, secret| {
            text.replace(secret.as_str(), "…")
        })
    }
}

impl DeclaredSetup {
    /// The roots `config` lists, and the servers it declares and leaves on, each
    /// `{ secret = "<name>" }` read from `secrets`. A server whose secret cannot be read is
    /// left out, and the log says why.
    #[must_use]
    pub fn from_config(config: &UserConfig, secrets: &SecretStore) -> Self {
        let secrets = Snapshot::of(secrets);
        let reachable: BTreeMap<_, _> = config
            .declared_servers()
            .into_iter()
            .map(|(name, server)| (name.clone(), reachable(name, server, &secrets)))
            .collect();
        Self {
            servers: reachable
                .values()
                .flatten()
                .map(|reached| reached.server.clone())
                .collect(),
            reachable,
            directories: config.sessions.directories.clone(),
            auto_title: config.sessions.auto_title,
            explain: config.explain.clone(),
            warned: Mutex::default(),
        }
    }

    pub(crate) fn auto_title(&self) -> bool {
        self.auto_title
    }

    pub(crate) fn explain(&self) -> &Explain {
        &self.explain
    }

    pub(crate) fn directories(&self) -> &[PathBuf] {
        &self.directories
    }

    pub(crate) fn reachable(&self) -> &BTreeMap<String, Result<Reachable, String>> {
        &self.reachable
    }

    pub(crate) fn servers(&self) -> &[McpServer] {
        &self.servers
    }

    /// What `agent` is handed. An HTTP server is left out for one that takes no
    /// `http`, and the first time the log says which.
    pub(crate) fn servers_for(&self, agent: &str, http: bool) -> Vec<McpServer> {
        let (taken, left_out): (Vec<_>, Vec<_>) = self
            .servers
            .iter()
            .partition(|server| http || !matches!(server, McpServer::Http(_)));
        if !left_out.is_empty() && self.first_warning(agent) {
            let servers: Vec<_> = left_out
                .into_iter()
                .filter_map(crate::client_setup::v1_name)
                .collect();
            tracing::warn!(
                agent,
                ?servers,
                "this agent takes no HTTP MCP server, so it is not handed the declared ones"
            );
        }
        taken.into_iter().cloned().collect()
    }

    fn first_warning(&self, agent: &str) -> bool {
        locked(&self.warned).insert(agent.to_string())
    }
}

/// The store as first read, so one secret named twice has one value.
struct Snapshot<'a> {
    store: &'a SecretStore,
    read: OnceCell<Result<BTreeMap<String, String>, StoreError>>,
}

impl<'a> Snapshot<'a> {
    fn of(store: &'a SecretStore) -> Self {
        Self {
            store,
            read: OnceCell::new(),
        }
    }

    fn get(&self, name: &str) -> Result<Option<&str>, &StoreError> {
        let kept = self.read.get_or_init(|| self.store.all()).as_ref()?;
        Ok(kept.get(name).map(String::as_str))
    }
}

/// The server with its secrets read, or why it is left out, which the log says too.
fn reachable(
    name: String,
    server: ToolServer,
    secrets: &Snapshot<'_>,
) -> Result<Reachable, String> {
    let mut read = Vec::new();
    let server = match server {
        ToolServer::Stdio { program, args, env } => {
            let env = resolved(&name, env, secrets, &mut read, EnvVariable::new)?;
            McpServer::Stdio(McpServerStdio::new(name, program).args(args).env(env))
        }
        ToolServer::Http { url, headers } => {
            let headers = resolved(&name, headers, secrets, &mut read, HttpHeader::new)?;
            McpServer::Http(McpServerHttp::new(name, url).headers(headers))
        }
        _ => return Err("is declared in a way this build does not know".into()),
    };
    Ok(Reachable::new(server, &read))
}

/// `entries` with every secret read, each added to `read`, or which of `server`'s are missing
/// or that the store cannot be read, once the log says so.
fn resolved<T>(
    server: &str,
    entries: BTreeMap<String, ToolValue>,
    secrets: &Snapshot<'_>,
    read: &mut Vec<String>,
    make: fn(String, String) -> T,
) -> Result<Vec<T>, String> {
    let mut values = Vec::new();
    let mut missing = Vec::new();
    for (name, value) in entries {
        match value {
            ToolValue::Plain(value) => values.push(make(name, value)),
            ToolValue::Secret { secret } => match secrets.get(&secret) {
                Ok(Some(value)) => {
                    read.push(value.to_string());
                    values.push(make(name, value.to_string()));
                }
                Ok(None) => missing.push(secret),
                Err(error) => {
                    tracing::warn!(
                        server,
                        secret,
                        %error,
                        "leaving a declared MCP server out: its secret cannot be read"
                    );
                    return Err(format!("is left out: its secret `{secret}` cannot be read"));
                }
            },
        }
    }
    if !missing.is_empty() {
        tracing::warn!(
            server,
            secrets = ?missing,
            "leaving a declared MCP server out: `uniji tool secret set <name>` keeps what it \
             is missing, read when the daemon starts"
        );
        let missing = missing.join("`, `");
        return Err(format!("is left out: it is missing the secret `{missing}`"));
    }
    Ok(values)
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use serde_json::json;

    use super::*;
    use crate::log_capture::Captured;

    fn declared(source: &str) -> DeclaredSetup {
        declared_with(source, &SecretStore::at("/nonexistent/secrets.json"))
    }

    fn declared_with(source: &str, secrets: &SecretStore) -> DeclaredSetup {
        let config = UserConfig::parse(source, Path::new("config.toml")).expect("parses");
        DeclaredSetup::from_config(&config, secrets)
    }

    fn names(servers: &[McpServer]) -> Vec<&str> {
        servers
            .iter()
            .filter_map(crate::client_setup::v1_name)
            .collect()
    }

    const SECRETS: &str = "[tools.fs]\ncommand = \"/opt/mcp-fs\"\n\
         env = { FS_MODE = \"ro\", FS_TOKEN = { secret = \"fs\" } }\n\
         [tools.docs]\nurl = \"https://docs.example\"\n\
         headers = { Authorization = { secret = \"docs\" }, X-Key = { secret = \"key\" } }\n\
         [tools.wiki]\nurl = \"https://wiki.example\"\n";

    const BOTH: &str = "[tools.fs]\ncommand = \"/opt/mcp-fs --root '/a b'\"\n\
         env = { FS_TOKEN = \"hidden\" }\n\
         [tools.docs]\nurl = \"https://docs.example\"\nheaders = { Authorization = \"hidden\" }\n\
         [tools.wiki]\nurl = \"https://wiki.example\"\n";

    #[test]
    fn a_declared_server_is_spelled_as_the_agent_reads_it() {
        let servers = declared(BOTH).servers_for("claude", true);
        assert_eq!(
            serde_json::to_value(servers).expect("serializes"),
            json!([
                {"type": "http", "name": "docs", "url": "https://docs.example",
                 "headers": [{"name": "Authorization", "value": "hidden"}]},
                {"name": "fs", "command": "/opt/mcp-fs", "args": ["--root", "/a b"],
                 "env": [{"name": "FS_TOKEN", "value": "hidden"}]},
                {"type": "http", "name": "wiki", "url": "https://wiki.example", "headers": []}
            ])
        );
    }

    #[test]
    fn an_agent_taking_no_http_is_warned_about_once_with_every_server_it_misses() {
        let (log, _guard) = Captured::start();
        let declared = declared(BOTH);

        for agent in ["codex", "codex", "gemini"] {
            let names: Vec<_> = declared
                .servers_for(agent, false)
                .iter()
                .filter_map(|server| crate::client_setup::v1_name(server).map(str::to_owned))
                .collect();
            assert_eq!(names, ["fs"]);
        }
        declared.servers_for("claude", true);

        let logged = log.text();
        let warnings: Vec<_> = logged.lines().collect();
        assert_eq!(warnings.len(), 2, "{logged}");
        assert!(warnings[0].contains("codex"), "{logged}");
        assert!(warnings[0].contains(r#"["docs", "wiki"]"#), "{logged}");
        assert!(warnings[1].contains("gemini"), "{logged}");
        assert!(!logged.contains("hidden"), "{logged}");
    }

    #[test]
    fn a_named_secret_is_handed_as_the_value_kept_under_it() {
        let (log, _guard) = Captured::start();
        let dir = tempfile::tempdir().expect("temp dir");
        let secrets = SecretStore::at(dir.path().join("secrets.json"));
        for (name, value) in [
            ("fs", "kept-fs"),
            ("docs", "kept-docs"),
            ("key", "kept-key"),
        ] {
            secrets.set(name, value.into()).expect("sets");
        }

        let servers = declared_with(SECRETS, &secrets).servers_for("claude", true);

        assert_eq!(
            serde_json::to_value(servers).expect("serializes"),
            json!([
                {"type": "http", "name": "docs", "url": "https://docs.example",
                 "headers": [{"name": "Authorization", "value": "kept-docs"},
                             {"name": "X-Key", "value": "kept-key"}]},
                {"name": "fs", "command": "/opt/mcp-fs", "args": [],
                 "env": [{"name": "FS_MODE", "value": "ro"},
                         {"name": "FS_TOKEN", "value": "kept-fs"}]},
                {"type": "http", "name": "wiki", "url": "https://wiki.example", "headers": []}
            ])
        );
        assert_eq!(log.text(), "");
    }

    #[test]
    fn a_missing_secret_leaves_only_its_server_out_and_is_logged_by_name() {
        let (log, _guard) = Captured::start();
        let dir = tempfile::tempdir().expect("temp dir");
        let secrets = SecretStore::at(dir.path().join("secrets.json"));
        secrets.set("docs", "kept-docs".into()).expect("sets");
        secrets.set("fs", "kept-fs".into()).expect("sets");

        let declared = declared_with(SECRETS, &secrets);

        assert_eq!(names(declared.servers()), ["fs", "wiki"]);
        declared.servers_for("claude", true);
        declared.servers_for("codex", false);
        let logged = log.text();
        let missing: Vec<_> = logged
            .lines()
            .filter(|line| line.contains("secret"))
            .collect();
        assert_eq!(missing.len(), 1, "{logged}");
        assert!(missing[0].contains(r#"server="docs""#), "{logged}");
        assert!(missing[0].contains(r#"["key"]"#), "{logged}");
        assert!(!logged.contains("kept-"), "{logged}");
    }

    #[test]
    fn a_secrets_file_that_cannot_be_read_leaves_out_only_the_servers_naming_one() {
        let (log, _guard) = Captured::start();
        let dir = tempfile::tempdir().expect("temp dir");
        let secrets = SecretStore::at(dir.path().join("secrets.json"));
        std::fs::write(secrets.path(), r#"{"fs": "kept-fs", "docs": 1}"#).expect("writes");

        let declared = declared_with(SECRETS, &secrets);

        assert_eq!(names(declared.servers()), ["wiki"]);
        let logged = log.text();
        assert!(logged.contains("is not a secrets file"), "{logged}");
        assert!(!logged.contains("kept-"), "{logged}");
    }

    #[test]
    fn a_secret_replaced_while_the_servers_are_read_keeps_its_first_value() {
        let dir = tempfile::tempdir().expect("temp dir");
        let store = SecretStore::at(dir.path().join("secrets.json"));
        store.set("fs", "first".into()).expect("sets");
        let secrets = Snapshot::of(&store);

        assert_eq!(secrets.get("fs").expect("reads"), Some("first"));
        store.set("fs", "second".into()).expect("sets");
        assert_eq!(secrets.get("fs").expect("reads"), Some("first"));
    }

    #[test]
    fn a_server_turned_off_asks_for_no_secret() {
        let (log, _guard) = Captured::start();
        let off = "[tools.fs]\ncommand = \"/opt/mcp-fs\"\noff = true\n\
                   env = { FS_TOKEN = { secret = \"fs\" } }\n";

        assert_eq!(declared(off).servers(), []);
        assert_eq!(log.text(), "");
    }
}
