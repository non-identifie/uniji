//! A client's `mcpServers` and `additionalDirectories`, carried between its v2
//! spelling and the agent's v1, after the daemon's own servers.
//!
//! The protocol specification's *Session setup* page, § MCP servers and
//! directories, states the rules.

use std::path::PathBuf;

use agent_client_protocol::v1::schema as v1;
use uniji_protocol::RpcError;
use uniji_protocol::session::{
    McpCapabilities, McpHttpCapabilities, McpServer, McpStdioCapabilities,
    SessionAdditionalDirectoriesCapabilities, SetupOffer, check_additional_directories,
    check_mcp_servers,
};

/// What a client named for a session. Live state, not persisted: its `env` and
/// headers can hold secrets.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClientSetup {
    /// Handed to the agent after the daemon's own.
    pub mcp_servers: Vec<McpServer>,
    /// Absolute paths on the agent's host.
    pub additional_directories: Vec<PathBuf>,
}

impl ClientSetup {
    /// A list named replaces the one held; `None` keeps it.
    #[must_use]
    pub fn replaced(
        self,
        mcp_servers: Option<Vec<McpServer>>,
        additional_directories: Option<Vec<PathBuf>>,
    ) -> Self {
        Self {
            mcp_servers: mcp_servers.unwrap_or(self.mcp_servers),
            additional_directories: additional_directories.unwrap_or(self.additional_directories),
        }
    }

    /// Whether an agent offering `offered`, already handed `own`, can take this.
    /// `declared` is every declared server, as one left out still holds its name.
    pub(crate) fn check(
        &self,
        offered: SetupOffer,
        own: &[v1::McpServer],
        declared: &[v1::McpServer],
    ) -> Result<(), RpcError> {
        let taken: Vec<&str> = own.iter().chain(declared).filter_map(v1_name).collect();
        check_mcp_servers(&self.mcp_servers, offered, &taken)?;
        check_additional_directories(&self.additional_directories, offered)
    }

    /// `own` and the `declared` roots first, then the client's, as the agent's
    /// `session/new`, `load`, `resume` and `fork` carry them.
    pub(crate) fn handed(&self, own: Vec<v1::McpServer>, declared: &[PathBuf]) -> Handed {
        let servers = own
            .into_iter()
            .chain(self.mcp_servers.iter().filter_map(for_agent))
            .collect();
        Handed {
            servers,
            roots: [declared, &self.additional_directories].concat(),
        }
    }
}

/// What one bind hands the agent beside its `cwd`.
#[derive(Debug, Clone, Default)]
pub(crate) struct Handed {
    pub(crate) servers: Vec<v1::McpServer>,
    pub(crate) roots: Vec<PathBuf>,
}

/// What the daemon relays, whatever each session's agent takes.
pub(crate) fn relayed_mcp() -> McpCapabilities {
    McpCapabilities::new()
        .stdio(McpStdioCapabilities::new())
        .http(McpHttpCapabilities::new())
}

pub(crate) fn relayed_directories() -> SessionAdditionalDirectoriesCapabilities {
    SessionAdditionalDirectoriesCapabilities::new()
}

/// What the agent's `initialize` offers. Every ACP v1 agent takes stdio.
pub(crate) fn offered(declared: &v1::AgentCapabilities) -> SetupOffer {
    SetupOffer {
        stdio: true,
        http: declared.mcp_capabilities.http,
        additional_directories: declared
            .session_capabilities
            .additional_directories
            .is_some(),
    }
}

pub(crate) fn v1_name(server: &v1::McpServer) -> Option<&str> {
    match server {
        v1::McpServer::Http(server) => Some(&server.name),
        v1::McpServer::Sse(server) => Some(&server.name),
        v1::McpServer::Stdio(server) => Some(&server.name),
        _ => None,
    }
}

/// v2 leaves an empty `args`, `env` or `headers` out, where v1 requires each.
fn for_agent(server: &McpServer) -> Option<v1::McpServer> {
    let mut value = serde_json::to_value(server).ok()?;
    let object = value.as_object_mut()?;
    let required: &[&str] = match server {
        McpServer::Stdio(_) => &["args", "env"],
        McpServer::Http(_) => &["headers"],
        _ => &[],
    };
    for member in required {
        object
            .entry(*member)
            .or_insert_with(|| serde_json::Value::Array(Vec::new()));
    }
    serde_json::from_value(value).ok()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn setup(servers: &serde_json::Value) -> ClientSetup {
        ClientSetup {
            mcp_servers: serde_json::from_value(servers.clone()).unwrap_or_default(),
            additional_directories: vec![PathBuf::from("/elsewhere")],
        }
    }

    #[test]
    fn a_clients_servers_follow_the_daemons_as_the_agent_spells_them() {
        let own = vec![v1::McpServer::Stdio(v1::McpServerStdio::new(
            "uniji",
            "/bin/uniji",
        ))];
        let client = setup(&json!([
            {"type": "http", "name": "docs", "url": "https://x", "headers": [{"name": "a", "value": "b"}]},
            {"type": "stdio", "name": "fs", "command": "/bin/fs"}
        ]));

        let handed = client.handed(own, &[PathBuf::from("/declared")]);

        let names: Vec<_> = handed.servers.iter().filter_map(v1_name).collect();
        assert_eq!(names, ["uniji", "docs", "fs"]);
        assert_eq!(
            serde_json::to_value(&handed.servers[1]).unwrap_or_default(),
            json!({"type": "http", "name": "docs", "url": "https://x", "headers": [{"name": "a", "value": "b"}]})
        );
        assert_eq!(
            handed.roots,
            [PathBuf::from("/declared"), PathBuf::from("/elsewhere")]
        );
    }

    #[test]
    fn a_name_the_daemon_holds_is_refused() {
        let own = [v1::McpServer::Stdio(v1::McpServerStdio::new(
            "uniji",
            "/bin/uniji",
        ))];
        let client = setup(&json!([
            {"type": "stdio", "name": "uniji", "command": "/bin/fs", "args": [], "env": []}
        ]));
        let offered = SetupOffer {
            stdio: true,
            http: false,
            additional_directories: true,
        };
        assert_eq!(
            client
                .check(offered, &own, &[])
                .expect_err("refused")
                .reason(),
            Some("mcpServerNameTaken")
        );
    }

    #[test]
    fn a_named_list_replaces_and_an_absent_one_keeps() {
        let held = setup(&json!([]));
        let kept = held.clone().replaced(None, None);
        let emptied = held.clone().replaced(None, Some(Vec::new()));
        assert_eq!(kept, held);
        assert_eq!(emptied.additional_directories, Vec::<PathBuf>::new());
    }
}
