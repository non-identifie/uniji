//! The WebSocket listener — the Uniji protocol's remote edge.
//!
//! Core daemon code rather than an extension, deliberately: no install step may sit
//! between a fresh daemon and a phone pairing with it. It is off unless an
//! address is supplied.
//!
//! There is no second protocol implementation here. Once the WebSocket
//! handshake completes, the connection is handed to [`crate::ipc::
//! serve_connection`], the same state machine the Unix socket runs.

use std::net::{IpAddr, SocketAddr};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::sync::Semaphore;

use uniji_server::accept::{Acceptor, accept_surviving};
use uniji_server::devices::DeviceStore;
use uniji_server::http::Replay;

use crate::ipc;
use crate::revocation::{REVOCATION_POLL, Revocations};
use crate::state::SharedState;
use crate::transport::{acked_halves, landed};

mod pending;
use pending::{Admitting, PendingBySource, is_proxy, source_of};

/// What a peer that is not yet admitted may hold.
#[derive(Clone, Copy, Debug)]
struct Limits {
    /// Connections accepted and not yet admitted; one past it is closed at once.
    pending: usize,
    /// The share of `pending` one source may hold.
    per_source: usize,
    /// From the upgrade to `initialize`; a connection that misses it is closed.
    initialize: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            pending: 64,
            per_source: 8,
            initialize: Duration::from_secs(10),
        }
    }
}

/// Binds the WebSocket listener's port.
///
/// Split from [`serve_on`] for the reason [`crate::ipc::bind`] is: a caller that
/// needs the *bound* address — a test asking the OS for a free port, so that
/// port cannot be taken by someone else between the asking and the serving —
/// has no gap to lose it in.
///
/// Binding is the caller's decision: the address bound is the one given, and
/// nothing widens loopback to a routable interface on its own.
///
/// # Errors
///
/// When `addr` cannot be bound.
pub async fn bind(addr: SocketAddr) -> Result<TcpListener> {
    TcpListener::bind(addr)
        .await
        .with_context(|| format!("binding websocket listener at {addr}"))
}

/// Binds `addr` with the paired devices kept beside the daemon's other state.
pub(crate) async fn bind_gated(
    addr: SocketAddr,
    devices_file: &Path,
) -> Result<(TcpListener, DeviceStore)> {
    let devices = DeviceStore::open(devices_file)?;
    Ok((bind(addr).await?, devices))
}

/// Accepts Uniji protocol connections over WebSocket on `listener` until shutdown.
///
/// `gate` is `None` only for a test fixture; the shipped daemon always passes one.
///
/// # Errors
///
/// When the listener fails to accept.
pub async fn serve_on(
    listener: TcpListener,
    state: Arc<SharedState>,
    gate: Option<DeviceStore>,
) -> Result<()> {
    if let Ok(bound) = listener.local_addr() {
        tracing::info!(listen = %bound, "Uniji daemon serving its protocol over websocket");
    }
    accept_connections(listener, state, gate, Limits::default()).await
}

/// Serves visitors the tunnel hands over, each read as the address its PROXY header names.
#[cfg(feature = "opentunnel")]
pub(crate) async fn serve_tunnelled(
    listener: uniji_server::proxied::ProxiedListener,
    state: Arc<SharedState>,
    gate: DeviceStore,
) -> Result<()> {
    accept_connections(listener, state, Some(gate), Limits::default()).await
}

async fn accept_connections<A>(
    listener: A,
    state: Arc<SharedState>,
    gate: Option<DeviceStore>,
    limits: Limits,
) -> Result<()>
where
    A: Acceptor<Peer = SocketAddr> + Send + Sync,
    A::Stream: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let gate = gate.map(|devices| {
        let revocations = Revocations::watch(devices.clone(), REVOCATION_POLL);
        (devices, revocations)
    });
    let pending = Arc::new(Semaphore::new(limits.pending));
    let by_source = PendingBySource::new(limits.per_source);
    let mut connections = tokio::task::JoinSet::new();
    loop {
        let (stream, peer) = tokio::select! {
            accepted = accept_surviving(&listener) => accepted,
            Some(_) = connections.join_next() => continue,
            () = state.shutdown.wait() => {
                tracing::info!("shutdown requested; stopping the websocket listener");
                ipc::until_left(connections, &state).await;
                return Ok(());
            }
        };
        let Ok(all) = Arc::clone(&pending).try_acquire_owned() else {
            tracing::warn!(%peer, limit = limits.pending, "too many connections awaiting admission; closing");
            drop(stream);
            continue;
        };
        let mut admitting = Admitting {
            _all: all,
            source: None,
        };
        if !is_proxy(peer.ip()) {
            let Some(slot) = by_source.charge(peer.ip()) else {
                tracing::warn!(%peer, limit = limits.per_source, "too many connections awaiting admission from one source; closing");
                continue;
            };
            admitting.source = Some(slot);
        }
        let state = state.clone();
        let gate = gate.clone();
        let by_source = by_source.clone();
        connections.spawn(async move {
            let served = serve_connection(stream, peer, state, gate, admitting, by_source, limits);
            if let Err(err) = served.await {
                // A phone locking is ordinary: the Unix loop's `warn`, not an escalation.
                tracing::warn!(?err, %peer, "websocket connection ended with an error");
            }
        });
    }
}

/// Reads the request head within the deadline, then hands the connection,
/// head replayed, to the WebSocket handshake.
async fn serve_connection<S>(
    mut stream: S,
    peer: SocketAddr,
    state: Arc<SharedState>,
    gate: Option<(DeviceStore, Revocations)>,
    mut admitting: Admitting,
    by_source: PendingBySource,
    limits: Limits,
) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let head = tokio::time::timeout(
        limits.initialize,
        uniji_server::http::read_head(&mut stream),
    );
    let Some(head) = unless_stopping(&state, head).await else {
        return Ok(());
    };
    let Some(head) = head.context("no complete request head in time")?? else {
        return Ok(());
    };
    let source = source_of(peer.ip(), &head);
    if admitting.source.is_none() {
        let Some(slot) = by_source.charge(source) else {
            tracing::warn!(%source, limit = limits.per_source, "too many connections awaiting admission from one source; closing");
            return Ok(());
        };
        admitting.source = Some(slot);
    }
    let stream = Replay::new(head.into_read_bytes(), stream);
    serve_protocol(stream, source, state, gate, admitting, limits.initialize).await
}

/// `None` once the daemon is stopping, for what holds no protocol connection to close.
async fn unless_stopping<T>(state: &SharedState, work: impl Future<Output = T>) -> Option<T> {
    tokio::select! {
        done = work => Some(done),
        () = state.shutdown.wait() => None,
    }
}

/// Completes the WebSocket handshake and hands the connection to the Uniji protocol.
/// `admitting` is held until the peer is admitted or refused.
async fn serve_protocol<S>(
    stream: S,
    source: IpAddr,
    state: Arc<SharedState>,
    gate: Option<(DeviceStore, Revocations)>,
    admitting: Admitting,
    initialize_within: Duration,
) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    // A client that fails the upgrade never reaches the protocol, so it is not
    // answered in protocol terms: there is no protocol connection to answer on.
    let (stream, landings) = landed(stream);
    let Some((devices, revocations)) = gate else {
        let upgraded = unless_stopping(&state, uniji_server::serve::upgrade(stream, None)).await;
        drop(admitting);
        let Some(ws) = upgraded
            .transpose()
            .context("completing the websocket handshake")?
            .flatten()
        else {
            return Ok(());
        };
        let (source, sink) = acked_halves(ws, landings);
        return ipc::serve_connection(source, sink, state).await;
    };
    let upgraded = unless_stopping(
        &state,
        uniji_server::pair::upgrade_device(stream, &devices, source),
    )
    .await;
    drop(admitting);
    let Some((ws, device)) = upgraded
        .transpose()
        .context("completing the websocket handshake")?
        .flatten()
    else {
        return Ok(());
    };
    let (source, sink) = acked_halves(ws, landings);
    let revoked = revocations.revoked(device.clone());
    crate::hub::serve_connection(
        source,
        sink,
        state,
        uniji_server::serve::Origin {
            device: Some(device),
            local: false,
        },
        uniji_server::serve::Lifetime {
            ended: revoked,
            initialize_within: Some(initialize_within),
        },
    )
    .await;
    Ok(())
}

#[cfg(test)]
mod tests;
