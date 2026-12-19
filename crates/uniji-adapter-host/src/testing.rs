//! An adapter host relaying an agent the test runs in process, so a fixture
//! stands a host up without spawning the binary.

use std::path::{Path, PathBuf};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite};

use crate::attach::HostIdentity;
use crate::relay::{HostListeners, RelayTiming, SOCKET_CHECK, SocketFile, relay};
use crate::replay::REPLAY_CAP_BYTES;

/// A host's daemon and status sockets, bound before a runtime serves them.
#[derive(Debug)]
pub struct BoundHost {
    daemon: std::os::unix::net::UnixListener,
    status: std::os::unix::net::UnixListener,
    socket: SocketFile,
}

impl BoundHost {
    /// Binds at `socket`, replacing whatever files a dead host left there.
    ///
    /// # Errors
    ///
    /// When either socket cannot be bound.
    pub fn bind(socket: &Path) -> std::io::Result<Self> {
        let status = crate::status_path(socket);
        for stale in [
            socket.to_path_buf(),
            status.clone(),
            crate::host_ack::ack_path(socket),
        ] {
            let _ = std::fs::remove_file(stale);
        }
        let bind = |path: &PathBuf| {
            let listener = std::os::unix::net::UnixListener::bind(path)?;
            listener.set_nonblocking(true)?;
            Ok::<_, std::io::Error>(listener)
        };
        Ok(Self {
            daemon: bind(&socket.to_path_buf())?,
            status: bind(&status)?,
            socket: SocketFile::of(socket),
        })
    }

    /// Relays the agent's stdio to whichever daemon attaches, until the host ends.
    /// `replay_cap` bounds what is kept for a re-attaching daemon, by default the
    /// host binary's.
    pub async fn relay<R, W>(
        self,
        from_adapter: R,
        to_adapter: W,
        identity: HostIdentity,
        replay_cap: Option<usize>,
    ) where
        R: AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let (Ok(daemon), Ok(status)) = (
            tokio::net::UnixListener::from_std(self.daemon),
            tokio::net::UnixListener::from_std(self.status),
        ) else {
            return;
        };
        let listeners = HostListeners {
            daemon,
            status,
            socket: self.socket,
        };
        let timing = RelayTiming {
            first_attach: Duration::from_secs(60),
            idle: Duration::from_secs(60),
            socket_check: SOCKET_CHECK,
            replay_cap: replay_cap.unwrap_or(REPLAY_CAP_BYTES),
        };
        let _ = relay(
            &listeners,
            from_adapter,
            to_adapter,
            std::future::pending(),
            identity,
            timing,
        )
        .await;
    }
}
