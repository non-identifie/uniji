//! A relayed server as the client reads it under `sh.uniji/backends`: named by the configuration,
//! so one that never answers is listed too, with the state of this connection's link to it.
//! The servers a relayed daemon lists after itself follow its entry, nested under its id.

use std::collections::HashSet;

use serde_json::{Value, json};

use uniji_protocol::backend::{AdvertisedBackend, BackendChangedNotification, BackendLink};
use uniji_protocol::envelope::Envelope;
use uniji_protocol::initialize::AgentCapabilities;
use uniji_protocol::notification;
use uniji_protocol::time::now_ms;

use crate::backends::Declared;
use crate::merge::BackendId;

use super::Relays;
use super::frames::lists_hub;
use super::names::prefixed;

#[derive(Debug)]
pub(super) struct RelayedBackend(AdvertisedBackend, Nested);

/// What a relayed server lists of itself and behind it.
#[derive(Debug, Default)]
struct Nested {
    /// The id it lists itself under.
    own: Option<String>,
    /// The id a peer nests the hub under, when not the one the hub lists.
    hub: Option<String>,
    /// The servers it lists after itself, as the client reads them.
    behind: Vec<AdvertisedBackend>,
    /// The ids of those the client's handshake listed: it ignores any other.
    told: HashSet<String>,
}

impl Relays {
    /// The id a peer relaying this hub nests it under, where the hub lists itself under another.
    #[must_use]
    pub fn nested_as(mut self, id: impl Into<String>) -> Self {
        self.nested_as = Some(id.into());
        self
    }

    /// The id given to [`Self::nested_as`].
    #[must_use]
    pub fn nested_id(&self) -> Option<&str> {
        self.nested_as.as_deref()
    }
}

impl RelayedBackend {
    /// Carries [`Relays::nested_as`].
    pub(super) fn nesting(mut self, hub: Option<&String>) -> Self {
        self.1.hub = hub.cloned();
        self
    }

    /// Whether the server, listing `listed`, already reaches the hub listing itself as `own`.
    pub(super) fn reaches_hub(&self, listed: &[AdvertisedBackend], own: &str) -> bool {
        lists_hub(listed, own, self.1.hub.as_deref().unwrap_or(own))
    }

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
        Self(backend, Nested::default())
    }

    /// Learns what the server lists under `sh.uniji/backends`, itself first, and answers a
    /// change for each server behind it that moved.
    pub(super) fn listed(&mut self, listed: &[AdvertisedBackend]) -> Vec<Envelope> {
        let Some((own, behind)) = listed.split_first() else {
            return Vec::new();
        };
        self.1.own = Some(own.id.clone());
        let behind: Vec<_> = behind.iter().map(|backend| self.nest(backend)).collect();
        let moved = behind
            .iter()
            .filter(|backend| self.1.told.contains(&backend.id))
            .filter(|backend| !self.1.behind.contains(backend))
            .map(changed)
            .collect();
        self.1.behind = behind;
        moved
    }

    /// Whether `id` names the server itself, as it lists itself; any id does until it said.
    pub(super) fn is_own(&self, id: &str) -> bool {
        self.1.own.as_deref().is_none_or(|own| own == id)
    }

    /// Takes a change the server reports of a server behind it, and answers the change to
    /// pass on; `None` for one it did not list.
    pub(super) fn moved_behind(&mut self, reported: &AdvertisedBackend) -> Option<Envelope> {
        let nested = self.nest(reported);
        let told = self.1.told.contains(&nested.id);
        let held = self.1.behind.iter_mut().find(|held| held.id == nested.id)?;
        (told && *held != nested).then(|| {
            *held = nested;
            changed(held)
        })
    }

    /// The `backend` an agent it advertises on `theirs` reads: the nested entry the client was
    /// given, else this one.
    pub(super) fn backend_of(&self, theirs: Option<&str>) -> String {
        let link = BackendId(self.0.id.clone());
        theirs
            .filter(|theirs| !self.is_own(theirs))
            .map(|theirs| prefixed(&link, theirs))
            .filter(|nested| self.1.told.contains(nested))
            .unwrap_or(link.0)
    }

    fn nest(&self, backend: &AdvertisedBackend) -> AdvertisedBackend {
        let link = BackendId(self.0.id.clone());
        let via = match &backend.via {
            Some(via) if !self.is_own(via) => prefixed(&link, via),
            _ => link.0.clone(),
        };
        AdvertisedBackend {
            id: prefixed(&link, &backend.id),
            via: Some(via),
            ..backend.clone()
        }
    }

    /// Moves the link, and answers whether that changed anything.
    pub(super) fn moved(&mut self, link: BackendLink, reason: Option<String>) -> bool {
        self.set(link, reason, false)
    }

    /// Lists the server down because it is closed, and answers whether that changed anything.
    pub(super) fn went_away(&mut self, reason: String) -> bool {
        self.set(BackendLink::Down, Some(reason), true)
    }

    fn set(&mut self, link: BackendLink, reason: Option<String>, away: bool) -> bool {
        let was = self.0.clone();
        self.0.link = link;
        self.0.away = away;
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

    /// Its entry and those of the servers behind it, for the client's handshake, which then
    /// holds them.
    pub(super) fn tell(&mut self) -> Vec<Value> {
        self.1.told = self
            .1
            .behind
            .iter()
            .map(|backend| backend.id.clone())
            .collect();
        self.advertised().collect()
    }

    /// Its entry, then those of the servers behind it.
    pub(super) fn advertised(&self) -> impl Iterator<Item = Value> + '_ {
        std::iter::once(&self.0)
            .chain(&self.1.behind)
            .map(|backend| json!(backend))
    }

    pub(super) fn changed(&self) -> Envelope {
        changed(&self.0)
    }
}

fn changed(backend: &AdvertisedBackend) -> Envelope {
    Envelope::notification(
        notification::BACKEND_CHANGED,
        json!(BackendChangedNotification {
            backend: backend.clone(),
        }),
    )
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
        let mut relayed = RelayedBackend(dropped, Nested::default());

        assert!(relayed.moved(BackendLink::Down, Some("closed".to_string())));
        assert_eq!(relayed.0.since, Some(7));
        assert!(!relayed.moved(BackendLink::Down, Some("closed".to_string())));

        assert!(relayed.moved(BackendLink::Live, None));
        assert_eq!((relayed.0.since, &relayed.0.reason), (None, &None));
        assert!(relayed.moved(BackendLink::Restarting, None));
        assert!(relayed.0.since.is_some_and(|since| since > 7));
    }

    fn desk() -> RelayedBackend {
        RelayedBackend(
            AdvertisedBackend::new("desk", "Desk", "uniji"),
            Nested::default(),
        )
    }

    fn entries(relayed: &RelayedBackend) -> Vec<(String, Option<String>)> {
        relayed
            .advertised()
            .map(|entry| {
                let entry: AdvertisedBackend = serde_json::from_value(entry).unwrap();
                (entry.id, entry.via)
            })
            .collect()
    }

    #[test]
    fn a_relayed_daemons_servers_nest_under_its_id_and_through_it() {
        let mut relayed = desk();
        let behind = AdvertisedBackend {
            via: Some("far".to_string()),
            ..AdvertisedBackend::new("bld", "Builder", "builder")
        };
        relayed.listed(&[
            AdvertisedBackend::new("far", "Uniji", "uniji"),
            AdvertisedBackend::new("far-bld", "Builder", "builder"),
            behind,
            AdvertisedBackend {
                via: Some("bld".to_string()),
                ..AdvertisedBackend::new("deep", "Deep", "uniji")
            },
        ]);

        assert_eq!(
            entries(&relayed),
            [
                ("desk".to_string(), None),
                ("desk/far-bld".to_string(), Some("desk".to_string())),
                ("desk/bld".to_string(), Some("desk".to_string())),
                ("desk/deep".to_string(), Some("desk/bld".to_string())),
            ]
        );
        assert!(relayed.is_own("far") && !relayed.is_own("bld"));
    }

    #[test]
    fn an_agent_names_a_nested_server_only_once_the_client_was_given_it() {
        let mut relayed = desk();
        relayed.listed(&[
            AdvertisedBackend::new("far", "Uniji", "uniji"),
            AdvertisedBackend::new("bld", "Builder", "builder"),
        ]);
        assert_eq!(relayed.backend_of(Some("bld")), "desk");
        relayed.tell();
        assert_eq!(relayed.backend_of(Some("bld")), "desk/bld");
        assert_eq!(relayed.backend_of(Some("far")), "desk");
        assert_eq!(relayed.backend_of(None), "desk");
    }

    #[test]
    fn a_move_behind_a_relayed_daemon_is_passed_on_once_and_only_for_a_listed_server() {
        let mut relayed = desk();
        relayed.listed(&[
            AdvertisedBackend::new("far", "Uniji", "uniji"),
            AdvertisedBackend::new("bld", "Builder", "builder"),
        ]);
        relayed.tell();
        let lost = AdvertisedBackend {
            link: BackendLink::Down,
            reason: Some("closed".to_string()),
            ..AdvertisedBackend::new("bld", "Builder", "builder")
        };

        let Some(Envelope::Notification { params, .. }) = relayed.moved_behind(&lost) else {
            panic!("the move is passed on");
        };
        let passed: BackendChangedNotification = serde_json::from_value(params.unwrap()).unwrap();
        assert_eq!(
            (passed.backend.id.as_str(), passed.backend.via.as_deref()),
            ("desk/bld", Some("desk"))
        );
        assert_eq!(passed.backend.link, BackendLink::Down);
        assert!(relayed.moved_behind(&lost).is_none(), "nothing moved again");
        let unlisted = AdvertisedBackend::new("gone", "Gone", "builder");
        assert!(relayed.moved_behind(&unlisted).is_none());
    }
}
