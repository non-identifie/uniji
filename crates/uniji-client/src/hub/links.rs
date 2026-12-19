//! A relayed server as the client reads it under `sh.uniji/backends`: named by the configuration,
//! so one that never answers is listed too, with the state of this connection's link to it.

use serde_json::{Value, json};

use uniji_protocol::backend::{AdvertisedBackend, BackendChangedNotification, BackendLink};
use uniji_protocol::envelope::Envelope;
use uniji_protocol::initialize::AgentCapabilities;
use uniji_protocol::notification;
use uniji_protocol::time::now_ms;

use crate::backends::Declared;

#[derive(Debug)]
pub(super) struct RelayedBackend(AdvertisedBackend);

impl RelayedBackend {
    /// `declared`, not reached yet.
    pub(super) fn new(declared: &Declared) -> Self {
        let id = &declared.id.0;
        let mut backend = AdvertisedBackend::new(
            id,
            declared.backend.name_or(id),
            declared.backend.kind.as_str(),
        );
        backend.link = BackendLink::Reconnecting;
        backend.since = Some(now_ms());
        Self(backend)
    }

    /// Moves the link, and answers whether that changed anything.
    pub(super) fn moved(&mut self, link: BackendLink, reason: Option<String>) -> bool {
        let was = self.0.clone();
        self.0.link = link;
        self.0.reason = reason;
        self.0.since = match link {
            BackendLink::Live => None,
            _ => Some(was.since.unwrap_or_else(now_ms)),
        };
        self.0 != was
    }

    /// Keeps what the server last advertised, through a link that drops.
    pub(super) fn serves(&mut self, capabilities: AgentCapabilities) {
        self.0.capabilities = Some(Box::new(capabilities));
    }

    pub(super) fn is_live(&self) -> bool {
        self.0.link == BackendLink::Live
    }

    pub(super) fn is_down(&self) -> bool {
        self.0.link == BackendLink::Down
    }

    pub(super) fn advertised(&self) -> Value {
        json!(self.0)
    }

    pub(super) fn changed(&self) -> Envelope {
        Envelope::notification(
            notification::BACKEND_CHANGED,
            json!(BackendChangedNotification {
                backend: self.0.clone(),
            }),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn since_dates_the_drop_and_not_each_state_after_it() {
        let dropped = AdvertisedBackend {
            link: BackendLink::Restarting,
            since: Some(7),
            ..AdvertisedBackend::new("beta", "Beta", "memory")
        };
        let mut relayed = RelayedBackend(dropped);

        assert!(relayed.moved(BackendLink::Down, Some("closed".to_string())));
        assert_eq!(relayed.0.since, Some(7));
        assert!(!relayed.moved(BackendLink::Down, Some("closed".to_string())));

        assert!(relayed.moved(BackendLink::Live, None));
        assert_eq!((relayed.0.since, &relayed.0.reason), (None, &None));
        assert!(relayed.moved(BackendLink::Restarting, None));
        assert!(relayed.0.since.is_some_and(|since| since > 7));
    }
}
