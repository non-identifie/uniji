//! Whether a person is at some client.

use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use tokio::time::Instant;
use uniji_protocol::push::{ClientPresenceNotification, MAX_PRESENCE_INTERVAL};

const ACTIVE_WITHIN: Duration = Duration::from_secs(3 * 60);

#[derive(Debug, Clone, Copy)]
struct Reported {
    presence: ClientPresenceNotification,
    at: Instant,
}

impl Reported {
    fn is_present(&self, now: Instant) -> bool {
        let silent = now.saturating_duration_since(self.at);
        let idle = Duration::from_millis(self.presence.since_activity).saturating_add(silent);
        self.presence.visible && silent <= MAX_PRESENCE_INTERVAL && idle < ACTIVE_WITHIN
    }
}

#[derive(Debug, Default)]
pub(crate) struct Presence {
    next_connection: AtomicU64,
    connections: Mutex<HashMap<u64, Reported>>,
}

impl Presence {
    pub(crate) fn mint_connection(&self) -> u64 {
        self.next_connection.fetch_add(1, Ordering::Relaxed)
    }

    pub(crate) fn report(
        &self,
        connection: u64,
        presence: ClientPresenceNotification,
        at: Instant,
    ) {
        self.locked().insert(connection, Reported { presence, at });
    }

    pub(crate) fn closed(&self, connection: u64) {
        self.locked().remove(&connection);
    }

    pub(crate) fn anyone_present(&self, now: Instant) -> bool {
        self.locked()
            .values()
            .any(|reported| reported.is_present(now))
    }

    fn locked(&self) -> std::sync::MutexGuard<'_, HashMap<u64, Reported>> {
        self.connections
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reported(visible: bool, since_activity: Duration) -> (Presence, Instant) {
        let presence = Presence::default();
        let at = Instant::now();
        presence.report(
            presence.mint_connection(),
            ClientPresenceNotification {
                visible,
                since_activity: u64::try_from(since_activity.as_millis()).expect("fits"),
            },
            at,
        );
        (presence, at)
    }

    #[test]
    fn visible_with_recent_activity_is_present() {
        let (presence, at) = reported(true, Duration::from_secs(1));
        assert!(presence.anyone_present(at));
    }

    #[test]
    fn activity_past_three_minutes_is_absent() {
        let (presence, at) = reported(true, ACTIVE_WITHIN);
        assert!(!presence.anyone_present(at));
    }

    #[test]
    fn the_time_since_a_report_adds_to_the_time_it_gave() {
        let (presence, at) = reported(true, Duration::from_secs(175));
        assert!(presence.anyone_present(at + Duration::from_secs(4)));
        assert!(!presence.anyone_present(at + Duration::from_secs(5)));
    }

    #[test]
    fn a_client_silent_past_the_interval_is_absent() {
        let (presence, at) = reported(true, Duration::ZERO);
        assert!(presence.anyone_present(at + MAX_PRESENCE_INTERVAL));
        assert!(!presence.anyone_present(at + MAX_PRESENCE_INTERVAL + Duration::from_millis(1)));
    }

    #[test]
    fn a_hidden_client_is_absent() {
        let (presence, at) = reported(false, Duration::ZERO);
        assert!(!presence.anyone_present(at));
    }

    #[test]
    fn a_closed_connection_is_absent() {
        let (presence, at) = reported(true, Duration::ZERO);
        presence.closed(0);
        assert!(!presence.anyone_present(at));
    }

    #[test]
    fn a_time_past_counting_is_absent_and_not_a_panic() {
        let presence = Presence::default();
        let at = Instant::now();
        presence.report(
            0,
            ClientPresenceNotification {
                visible: true,
                since_activity: u64::MAX,
            },
            at,
        );
        assert!(!presence.anyone_present(at + Duration::from_secs(1)));
    }
}
