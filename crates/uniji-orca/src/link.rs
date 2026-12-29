//! The connection to one paired host, opened again when the socket drops.

use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;
use tokio::sync::watch;
use uniji_protocol::backend::BackendLink;
use uniji_server::upstream_link::{UpstreamLink, UpstreamLinkGauge};

use crate::capabilities;
use crate::client::{ConnectError, Connection, RequestError, check_status};
use crate::pairing::Pairing;

/// How long a request may wait on the host's answer.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// What Orca's own client allows `agentSession.delete`, which scans history before answering.
const DELETE_TIMEOUT: Duration = Duration::from_secs(120);
/// What Orca's own client allows `agentSession.rewind`, which may put a workspace's files back.
const REWIND_TIMEOUT: Duration = Duration::from_secs(195);
/// A `create` that copies a chat reads its whole history first.
const FORK_TIMEOUT: Duration = Duration::from_secs(120);
/// What Orca's own client allows `worktree.create`. `worktree-create-timeout.ts`
const WORKTREE_TIMEOUT: Duration = Duration::from_secs(600);

/// What a person does about a host that refuses its pairing.
pub const PAIR_AGAIN: &str =
    "run `orca pair --address` on its machine and pair again with the link it prints";

#[derive(Debug)]
pub(crate) struct Link {
    pairing: Pairing,
    gauge: UpstreamLinkGauge,
    current: tokio::sync::Mutex<Arc<Connection>>,
}

impl Link {
    /// Connects and checks the host is one this crate speaks, answering its `status.get`.
    pub(crate) async fn open(pairing: &Pairing) -> Result<(Self, Value), ConnectError> {
        let (connection, status) = connect(pairing).await?;
        Ok((
            Self {
                pairing: pairing.clone(),
                gauge: UpstreamLinkGauge::default(),
                current: tokio::sync::Mutex::new(Arc::new(connection)),
            },
            status,
        ))
    }

    /// The open connection, reconnecting first when the socket dropped.
    pub(crate) async fn connection(&self) -> Result<Arc<Connection>, ConnectError> {
        let mut current = self.current.lock().await;
        if current.is_closed() {
            if *self.gauge.reader().borrow() == UpstreamLink::live() {
                self.gauge
                    .lost(BackendLink::Reconnecting, "the Orca connection closed");
            }
            let (connection, _) = Box::pin(connect(&self.pairing))
                .await
                .inspect_err(|error| self.lost(error))?;
            *current = Arc::new(connection);
            self.gauge.live();
            tracing::info!("reconnected to Orca");
        }
        Ok(Arc::clone(&current))
    }

    /// Where the link stands, as clients are told it moves.
    pub(crate) fn upstream(&self) -> watch::Receiver<UpstreamLink> {
        self.gauge.reader()
    }

    fn lost(&self, error: &ConnectError) {
        match error {
            ConnectError::Unauthorized { .. } | ConnectError::HostKeyMismatch { .. } => self
                .gauge
                .lost(BackendLink::Down, format!("{error}: {PAIR_AGAIN}")),
            ConnectError::Incompatible(_) => {
                self.gauge.lost(BackendLink::Down, error.to_string());
            }
            _ => self
                .gauge
                .lost(BackendLink::Reconnecting, error.to_string()),
        }
    }

    pub(crate) async fn request(&self, method: &str, params: &Value) -> Result<Value, LinkError> {
        let connection = self.connection().await?;
        let wait = match method {
            "agentSession.delete" => DELETE_TIMEOUT,
            "agentSession.rewind" => REWIND_TIMEOUT,
            "worktree.create" => WORKTREE_TIMEOUT,
            "agentSession.create" if params["forkFrom"].is_object() => FORK_TIMEOUT,
            _ => REQUEST_TIMEOUT,
        };
        tokio::time::timeout(wait, connection.request(method, params))
            .await
            .map_err(|_| LinkError::TimedOut(method.to_string(), wait))?
            .map_err(LinkError::Refused)
    }
}

async fn connect(pairing: &Pairing) -> Result<(Connection, Value), ConnectError> {
    let connection = Connection::open(pairing, &capabilities::names()).await?;
    let status = check_status(&connection).await?;
    Ok((connection, status))
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum LinkError {
    #[error(transparent)]
    Connect(#[from] ConnectError),
    #[error(transparent)]
    Refused(RequestError),
    #[error("Orca did not answer {0} within {1:?}")]
    TimedOut(String, Duration),
}
