//! Who a connection awaiting admission is charged to, and how many one source may hold.

use std::collections::HashMap;
use std::net::{IpAddr, Ipv6Addr};
use std::sync::{Arc, Mutex, PoisonError};

use tokio::sync::OwnedSemaphorePermit;
use uniji_server::http::RequestHead;

/// What a connection holds until it is admitted or refused.
pub(super) struct Admitting {
    pub(super) _all: OwnedSemaphorePermit,
    pub(super) source: Option<SourceSlot>,
}

/// A peer on loopback is the proxy in front of the listener (`tailscale serve`), or a
/// local client; either way its address says nothing about who is asking.
pub(super) fn is_proxy(peer: IpAddr) -> bool {
    peer.to_canonical().is_loopback()
}

/// Who a connection is charged to: the forwarded client when a proxy hands it over,
/// else the socket peer. A remote peer's `X-Forwarded-For` is its own to forge.
pub(super) fn source_of(peer: IpAddr, head: &RequestHead) -> IpAddr {
    if is_proxy(peer) {
        head.forwarded_for().unwrap_or(peer)
    } else {
        peer
    }
}

/// One IPv6 subscriber is handed a whole /64, so a source is that prefix.
fn source_key(source: IpAddr) -> IpAddr {
    match source.to_canonical() {
        IpAddr::V6(v6) => IpAddr::V6(Ipv6Addr::from_bits(v6.to_bits() & !u128::from(u64::MAX))),
        v4 @ IpAddr::V4(_) => v4,
    }
}

/// Pending connections counted per source, so one source cannot hold every slot.
#[derive(Clone)]
pub(super) struct PendingBySource {
    cap: usize,
    held: Arc<Mutex<HashMap<IpAddr, usize>>>,
}

impl PendingBySource {
    pub(super) fn new(cap: usize) -> Self {
        Self {
            cap,
            held: Arc::default(),
        }
    }

    pub(super) fn charge(&self, source: IpAddr) -> Option<SourceSlot> {
        let key = source_key(source);
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        let count = held.entry(key).or_default();
        if *count >= self.cap {
            return None;
        }
        *count += 1;
        Some(SourceSlot {
            held: Arc::clone(&self.held),
            key,
        })
    }
}

pub(super) struct SourceSlot {
    held: Arc<Mutex<HashMap<IpAddr, usize>>>,
    key: IpAddr,
}

impl Drop for SourceSlot {
    fn drop(&mut self) {
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(count) = held.get_mut(&self.key) {
            *count -= 1;
            if *count == 0 {
                held.remove(&self.key);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uniji_server::http;

    #[test]
    fn an_ipv6_source_is_its_64_prefix() {
        let by_source = PendingBySource::new(1);
        let first = by_source.charge("2001:db8:0:1::1".parse().expect("an ip"));
        assert!(first.is_some());
        assert!(
            by_source
                .charge("2001:db8:0:1::2".parse().expect("an ip"))
                .is_none()
        );
        assert!(
            by_source
                .charge("2001:db8:0:2::1".parse().expect("an ip"))
                .is_some()
        );
        drop(first);
        assert!(
            by_source
                .charge("2001:db8:0:1::2".parse().expect("an ip"))
                .is_some()
        );
    }

    #[tokio::test]
    async fn a_non_loopback_peer_is_its_own_source_whatever_it_forwards() {
        let head =
            http::read_head(&mut &b"GET / HTTP/1.1\r\nX-Forwarded-For: 203.0.113.7\r\n\r\n"[..])
                .await
                .expect("reads")
                .expect("a head");
        let remote: IpAddr = "192.0.2.10".parse().expect("an ip");
        assert_eq!(source_of(remote, &head), remote);
        let forwarded: IpAddr = "203.0.113.7".parse().expect("an ip");
        assert_eq!(
            source_of("127.0.0.1".parse().expect("an ip"), &head),
            forwarded
        );
        assert_eq!(
            source_of("::ffff:127.0.0.1".parse().expect("an ip"), &head),
            forwarded
        );
    }
}
