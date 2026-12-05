//! The trace proxy: an ACP `Proxy` component that observes every message it
//! forwards, in both directions, without altering protocol semantics.
//!
//! It exists to prove the seam rather than to do anything useful: the
//! cheapest honest test of the proxy chain is one that only watches. Every handler
//! records the message and then returns [`Handled::No`], which hands the
//! message back to the SDK's default proxy forwarding. Nothing is rewritten,
//! nothing is dropped.

#[cfg(test)]
use std::sync::{Arc, Mutex};

use agent_client_protocol::v1::Dispatch;
use agent_client_protocol::{Agent, Client, Conductor, ConnectTo, Handled, Proxy};

/// Which way a traced message was travelling through the proxy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Direction {
    /// Client to agent: a request or notification heading down the chain, or a
    /// response to something the agent asked.
    Downstream,
    /// Agent to client: a notification or request heading back up the chain, or
    /// a response to something the client asked.
    Upstream,
}

/// One observed message. Only the routing facts are kept — the payload stays in
/// the message that continues down the chain.
#[cfg(test)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TraceRecord {
    pub(crate) direction: Direction,
    pub(crate) method: String,
}

/// Shared, cloneable handle to what the proxy has seen.
///
/// In a daemon build this carries no state at all: the proxy's only output is
/// the `tracing` event it emits per message. The in-memory vector exists solely
/// so the round-trip test can assert on what was observed, and is `cfg(test)`
/// for a reason — the daemon holds one chain for the adapter's whole lifetime,
/// and nothing reads or drains the vector, so retaining every streamed
/// `session/update` would grow without bound.
#[derive(Debug, Clone, Default)]
pub struct TraceLog {
    #[cfg(test)]
    records: Arc<Mutex<Vec<TraceRecord>>>,
}

impl TraceLog {
    /// An empty log.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Snapshot of everything observed so far.
    ///
    /// # Panics
    ///
    /// If a previous holder of the lock panicked.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn records(&self) -> Vec<TraceRecord> {
        self.records.lock().expect("trace log poisoned").clone()
    }

    /// Methods observed travelling in `direction`, in arrival order.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn methods(&self, direction: Direction) -> Vec<String> {
        self.records()
            .into_iter()
            .filter(|record| record.direction == direction)
            .map(|record| record.method)
            .collect()
    }

    // Outside tests the log holds no field, so `self` is unused; the test build reads it.
    #[cfg_attr(not(test), allow(clippy::unused_self))]
    fn push(&self, direction: Direction, method: &str) {
        tracing::trace!(?direction, method, "trace proxy observed message");
        #[cfg(test)]
        self.records
            .lock()
            .expect("trace log poisoned")
            .push(TraceRecord {
                direction,
                method: method.to_string(),
            });
    }
}

/// Build a trace proxy component that records into `log`.
///
/// The returned value is a chain component: hand it to
/// [`ProxiesAndAgent::proxy`](agent_client_protocol_conductor::ProxiesAndAgent::proxy).
pub(crate) fn trace_proxy(log: TraceLog) -> impl ConnectTo<Conductor> + use<> {
    let downstream = log.clone();
    let upstream = log;

    Proxy
        .v1()
        .name("uniji-trace")
        .on_receive_dispatch_from(
            Client,
            async move |dispatch: Dispatch, _connection| {
                downstream.push(Direction::Downstream, dispatch.method());
                Ok(Handled::No {
                    message: dispatch,
                    retry: false,
                })
            },
            agent_client_protocol::on_receive_dispatch!(),
        )
        .on_receive_dispatch_from(
            Agent,
            async move |dispatch: Dispatch, _connection| {
                upstream.push(Direction::Upstream, dispatch.method());
                Ok(Handled::No {
                    message: dispatch,
                    retry: false,
                })
            },
            agent_client_protocol::on_receive_dispatch!(),
        )
}
