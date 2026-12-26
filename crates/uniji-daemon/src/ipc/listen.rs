//! The Unix socket and the connections it accepts.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context, Result};
use tokio::net::{UnixListener, UnixStream};

use crate::state::SharedState;
use crate::transport::{ByteLines, ByteSink, LineSink, LineStream};
use uniji_server::accept::accept_surviving;
use uniji_server::serve::Origin;

/// Binds the daemon's socket.
///
/// Split from [`serve`] so a caller can bind *before* it starts anything that
/// will connect to it; binding first is what makes the ordering a guarantee
/// instead of a race.
///
/// # Errors
///
/// When the socket cannot be bound, such as a path another daemon already holds, or its
/// mode cannot be made private.
pub fn bind(socket_path: &Path) -> Result<UnixListener> {
    let listener = UnixListener::bind(socket_path)
        .with_context(|| format!("binding socket at {}", socket_path.display()))?;
    crate::instance::make_socket_private(socket_path)?;
    Ok(listener)
}

/// Binds the daemon's socket at `socket_path` and serves it until shutdown.
///
/// # Errors
///
/// What [`bind`] fails with; once bound, it serves until shutdown.
pub async fn serve(socket_path: PathBuf, state: Arc<SharedState>) -> Result<()> {
    serve_on(bind(&socket_path)?, state).await
}

/// Serves every connection to a socket [`bind`] already bound, until a client asks the
/// daemon to shut down.
///
/// # Errors
///
/// None: a failed connection ends alone, and a failed accept is retried.
pub async fn serve_on(listener: UnixListener, state: Arc<SharedState>) -> Result<()> {
    let mut connections = tokio::task::JoinSet::new();
    loop {
        let (stream, _addr) = tokio::select! {
            accepted = accept_surviving(&listener) => accepted,
            Some(_) = connections.join_next() => continue,
            () = state.shutdown.wait() => {
                tracing::info!("shutdown requested; stopping");
                state.adapters.host_acks.stop_all();
                until_left(connections, &state).await;
                return Ok(());
            }
        };
        let state = state.clone();
        connections.spawn(async move {
            if let Err(err) = handle_client(stream, state).await {
                tracing::warn!(?err, "client connection ended with an error");
            }
        });
    }
}

/// Returns once every connection has closed, or [`LEAVE_WITHIN`] has passed.
///
/// [`LEAVE_WITHIN`]: uniji_server::serve::LEAVE_WITHIN
pub(crate) async fn until_left(mut connections: tokio::task::JoinSet<()>, state: &SharedState) {
    tokio::select! {
        () = async { while connections.join_next().await.is_some() {} } => {}
        () = state.shutdown.wait_past(uniji_server::serve::LEAVE_WITHIN) => {
            tracing::debug!(open = connections.len(), "leaving connections that did not close");
        }
    }
}

async fn handle_client(stream: UnixStream, state: Arc<SharedState>) -> Result<()> {
    let (read_half, write_half) = stream.into_split();
    serve_connection_until(
        ByteLines::new(read_half),
        ByteSink(write_half),
        state,
        Origin {
            local: true,
            ..Origin::default()
        },
        None,
        std::future::pending(),
    )
    .await
}

/// Numbers each connection for the log: two clients of one build send the same handshake,
/// so only this says which one stalled.
static NEXT_PEER: AtomicU64 = AtomicU64::new(1);

/// Serves one connection, over whichever wire the caller framed, through
/// [`uniji_server::serve`] with the daemon as its backend.
///
/// # Errors
///
/// None: a connection that fails ends alone.
#[tracing::instrument(
    skip_all,
    fields(peer = NEXT_PEER.fetch_add(1, Ordering::Relaxed))
)]
pub async fn serve_connection<R, W>(lines: R, write_half: W, state: Arc<SharedState>) -> Result<()>
where
    R: LineStream + 'static,
    // `'static`: the sink moves into a task of its own (see `crate::transport`).
    W: LineSink + 'static,
{
    serve_connection_until(
        lines,
        write_half,
        state,
        Origin::default(),
        None,
        std::future::pending(),
    )
    .await
}

/// [`serve_connection`] for a peer the transport admitted as `origin`, cut off once `ended` resolves or when
/// it has not initialized within `initialize_within`.
///
/// # Errors
///
/// None, as [`serve_connection`].
pub(crate) async fn serve_connection_until<R, W>(
    lines: R,
    write_half: W,
    state: Arc<SharedState>,
    origin: Origin,
    initialize_within: Option<std::time::Duration>,
    ended: impl Future<Output = ()> + Send + 'static,
) -> Result<()>
where
    R: LineStream + 'static,
    W: LineSink + 'static,
{
    crate::hub::serve_connection(
        lines,
        write_half,
        state,
        origin,
        uniji_server::serve::Lifetime {
            ended,
            initialize_within,
        },
    )
    .await;
    Ok(())
}
