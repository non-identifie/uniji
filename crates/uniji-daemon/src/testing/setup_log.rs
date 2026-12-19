//! What a stub agent was handed at each bind.

use std::path::PathBuf;
use std::sync::{Arc, PoisonError};

use agent_client_protocol::v1::schema::{
    ForkSessionRequest, McpServer, NewSessionRequest, SessionAdditionalDirectoriesCapabilities,
    SessionCapabilities,
};

/// What a stub agent takes of a client's servers and roots, and each bind's.
#[derive(Clone, Debug, Default)]
pub struct SetupLog {
    pub(super) takes_http: bool,
    takes_roots: bool,
    sent: Arc<std::sync::Mutex<Vec<Sent>>>,
}

type Sent = (&'static str, Vec<McpServer>, Vec<PathBuf>);

/// The method a bind went out on, the names of its servers and its roots.
pub type SentSetup = (&'static str, Vec<String>, Vec<PathBuf>);

impl SetupLog {
    /// A log whose stub takes HTTP servers and roots, beside stdio.
    #[must_use]
    pub fn taking_all() -> Self {
        Self {
            takes_http: true,
            takes_roots: true,
            ..Self::default()
        }
    }

    /// A log whose stub takes stdio servers alone, and no roots.
    #[must_use]
    pub fn stdio_only() -> Self {
        Self::default()
    }

    /// Each bind and `session/options` the stub was asked for, in arrival order.
    #[must_use]
    pub fn sent(&self) -> Vec<SentSetup> {
        self.sent
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(|(method, servers, roots)| (*method, names(servers), roots.clone()))
            .collect()
    }

    /// The servers of each entry of [`Self::sent`], whole.
    #[must_use]
    pub fn servers(&self) -> Vec<Vec<McpServer>> {
        self.sent
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(|(_, servers, _)| servers.clone())
            .collect()
    }

    pub(super) fn record(&self, method: &'static str, servers: &[McpServer], roots: &[PathBuf]) {
        self.sent
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((method, servers.to_vec(), roots.to_vec()));
    }

    pub(super) fn record_new(&self, request: &NewSessionRequest) {
        let NewSessionRequest {
            mcp_servers,
            additional_directories,
            ..
        } = request;
        self.record("session/new", mcp_servers, additional_directories);
    }

    pub(super) fn record_fork(&self, request: &ForkSessionRequest) {
        let ForkSessionRequest {
            mcp_servers,
            additional_directories,
            ..
        } = request;
        self.record("session/fork", mcp_servers, additional_directories);
    }

    pub(super) fn offering(&self, sessions: SessionCapabilities) -> SessionCapabilities {
        if self.takes_roots {
            sessions.additional_directories(SessionAdditionalDirectoriesCapabilities::new())
        } else {
            sessions
        }
    }
}

fn names(servers: &[McpServer]) -> Vec<String> {
    servers
        .iter()
        .map(|server| {
            crate::client_setup::v1_name(server)
                .unwrap_or_default()
                .to_string()
        })
        .collect()
}

impl super::ConfigOptionsStub {
    /// Takes servers and roots through `setups`, `session/options`' roots included.
    #[must_use]
    pub fn with_setups(mut self, setups: SetupLog) -> Self {
        self.setups = setups;
        self
    }
}

impl super::ForkLog {
    /// A log whose agent takes and records servers and roots through `setups`.
    #[must_use]
    pub fn with_setups(setups: SetupLog) -> Self {
        Self {
            setups,
            ..Self::default()
        }
    }

    pub(super) fn offering(&self, sessions: SessionCapabilities) -> SessionCapabilities {
        self.setups.offering(self.system_prompts.offering(sessions))
    }

    /// The `mcpServers` each `session/new` and `session/fork` carried, in
    /// arrival order.
    #[must_use]
    pub fn servers(&self) -> Vec<Vec<McpServer>> {
        self.setups.servers()
    }
}
