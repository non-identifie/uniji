//! A translator's link to the server it speaks to, as its own clients are told it moves.

use tokio::sync::watch;
use uniji_protocol::backend::BackendLink;

/// Where a translator stands with the server behind it, and why when it is not live.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpstreamLink {
    /// Live, or the state the translator is in without its server.
    pub link: BackendLink,
    /// Why the link is not live.
    pub reason: Option<String>,
}

impl UpstreamLink {
    /// Reached.
    #[must_use]
    pub fn live() -> Self {
        Self {
            link: BackendLink::Live,
            reason: None,
        }
    }
}

/// The translator's side: it reports each move, and [`crate::backend::Backend::upstream_link`]
/// hands every connection a reader.
#[derive(Debug)]
pub struct UpstreamLinkGauge(watch::Sender<UpstreamLink>);

impl Default for UpstreamLinkGauge {
    fn default() -> Self {
        Self(watch::channel(UpstreamLink::live()).0)
    }
}

impl UpstreamLinkGauge {
    /// A view of the link that wakes on each move.
    #[must_use]
    pub fn reader(&self) -> watch::Receiver<UpstreamLink> {
        self.0.subscribe()
    }

    /// Reached again.
    pub fn live(&self) {
        self.set(UpstreamLink::live());
    }

    /// Not reached; `link` says whether it is being retried.
    pub fn lost(&self, link: BackendLink, reason: impl Into<String>) {
        self.set(UpstreamLink {
            link,
            reason: Some(reason.into()),
        });
    }

    fn set(&self, to: UpstreamLink) {
        self.0.send_if_modified(|now| {
            let changed = *now != to;
            *now = to;
            changed
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_repeated_report_is_not_a_move() {
        let gauge = UpstreamLinkGauge::default();
        let mut reader = gauge.reader();
        gauge.lost(BackendLink::Down, "closed");
        assert!(reader.has_changed().unwrap());
        reader.mark_unchanged();
        gauge.lost(BackendLink::Down, "closed");
        assert!(!reader.has_changed().unwrap());
        gauge.live();
        assert_eq!(*reader.borrow_and_update(), UpstreamLink::live());
    }
}
