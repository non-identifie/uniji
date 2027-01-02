//! The servers a backend relays, each read on its own: `docs/protocol/servers.md`.

use std::borrow::Cow;
use std::collections::HashMap;

use uniji_protocol::backend::{AdvertisedBackend, BackendLink};
use uniji_protocol::initialize::{AgentCapabilities, AgentCapabilitiesExt as _};
use uniji_protocol::session::{ListSessionsResponse, SessionInfo};

use super::{Backend, BackendId, LinkState, Listing, Merge};

/// A server whose sessions are kept as last known: a backend whose link is down, or a server
/// a live backend relays and reports not `live` (`docs/protocol/servers.md`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Missing {
    /// The backend whose link is down, or that relays the server.
    pub backend: BackendId,
    /// The relayed server's name, as its entry gives it; `None` when the backend itself is down.
    pub relayed: Option<String>,
    /// The link to it.
    pub link: LinkState,
    /// It is down because it is closed, and nothing is wrong.
    pub away: bool,
    /// The agents the relayed server runs, whose sessions it holds; none for a backend.
    pub agents: Vec<String>,
}

impl Missing {
    /// What a person is shown for it.
    pub fn name(&self) -> &str {
        self.relayed.as_deref().unwrap_or(&self.backend.0)
    }
}

/// How far from `live` a link is, so the worse of two can be taken.
fn distance(link: BackendLink) -> u8 {
    match link {
        BackendLink::Live => 0,
        BackendLink::Restarting => 1,
        BackendLink::Reconnecting => 2,
        _ => 3,
    }
}

/// Which listed servers a server's sessions are reached through, read off its handshake
/// (`docs/protocol/servers.md` § Capability).
#[derive(Debug, Clone, Default)]
pub(crate) struct Reaching {
    own: Option<String>,
    relayed: Vec<AdvertisedBackend>,
    agents: HashMap<String, String>,
}

impl Reaching {
    pub(crate) fn of(capabilities: &AgentCapabilities) -> Self {
        let (relayed, agents) = relayed_by(capabilities);
        let own = capabilities.backends().into_iter().next();
        Self {
            own: own.map(|own| own.id),
            relayed,
            agents,
        }
    }

    /// The servers a session on `agent` is reached through, its own first; empty when the
    /// handshake listed none. A relayed agent not advertised is still named by its `<id>/`.
    pub(crate) fn servers(&self, agent: &str) -> Vec<String> {
        let prefixed = self.relayed.iter().find(|relayed| {
            agent
                .strip_prefix(relayed.id.as_str())
                .is_some_and(|rest| rest.starts_with('/'))
        });
        let Some(first) = self
            .agents
            .get(agent)
            .cloned()
            .or_else(|| prefixed.map(|relayed| relayed.id.clone()))
        else {
            return self.own.iter().cloned().collect();
        };
        let mut chain = vec![first];
        while let Some(via) = self
            .relayed
            .iter()
            .find(|relayed| chain.last() == Some(&relayed.id))
            .and_then(|relayed| relayed.via.clone())
            .filter(|via| !chain.contains(via))
        {
            chain.push(via);
        }
        chain
    }

    /// Whether a partial list's `partial_backends` leave a session on `agent` it left out
    /// still to arrive (`docs/protocol/session-setup.md` § Applying a result).
    pub(crate) fn may_yet_arrive(&self, agent: &str, partial_backends: Option<&[String]>) -> bool {
        let Some(named) = partial_backends else {
            return true;
        };
        let reached = self.servers(agent);
        reached.is_empty() || reached.iter().any(|server| named.contains(server))
    }
}

/// The servers a handshake's `capabilities` relay, and the agents each runs:
/// `docs/protocol/servers.md`.
pub(super) fn relayed_by(
    capabilities: &AgentCapabilities,
) -> (Vec<AdvertisedBackend>, HashMap<String, String>) {
    let relayed: Vec<AdvertisedBackend> = capabilities.backends().into_iter().skip(1).collect();
    let agents = capabilities
        .adapters()
        .into_iter()
        .filter_map(|agent| {
            let server = agent.backend?;
            relayed
                .iter()
                .any(|relayed| relayed.id == server)
                .then_some((agent.name, server))
        })
        .collect();
    (relayed, agents)
}

/// The link a client reads in a relayed server's `link`; one this build does not know is down.
fn relayed_link(relayed: &AdvertisedBackend) -> LinkState {
    let reason = relayed.reason.clone();
    match relayed.link {
        BackendLink::Live => LinkState::Live,
        BackendLink::Reconnecting => LinkState::Reconnecting { reason },
        BackendLink::Restarting => LinkState::Restarting { said: true },
        _ => LinkState::Down { reason },
    }
}

impl Backend {
    /// The relayed server running `agent`; `None` for an agent the backend runs itself.
    pub(super) fn relaying(&self, agent: &str) -> Option<&AdvertisedBackend> {
        let server = self.relayed_agents.get(agent)?;
        self.relayed.iter().find(|relayed| relayed.id == *server)
    }

    /// What the server running `agent` serves: a relayed one's entry, nothing optional where
    /// it carries none, and the connection's for the backend's own agents.
    pub(super) fn served(&self, agent: &str) -> Option<Cow<'_, AgentCapabilities>> {
        let own = &self.initialized.as_ref()?.capabilities;
        Some(match self.relaying(agent) {
            Some(relayed) => relayed
                .capabilities
                .as_deref()
                .map_or_else(|| Cow::Owned(AgentCapabilities::new()), Cow::Borrowed),
            None => Cow::Borrowed(own),
        })
    }

    /// The entry whose state `relayed` takes: the worst along its `via` chain, itself first.
    /// A chain that loops ends once it has visited every entry.
    fn standing<'a>(&'a self, relayed: &'a AdvertisedBackend) -> &'a AdvertisedBackend {
        let mut worst = relayed;
        let mut at = relayed;
        for _ in 0..self.relayed.len() {
            let Some(next) = at
                .via
                .as_ref()
                .and_then(|via| self.relayed.iter().find(|held| held.id == *via))
            else {
                break;
            };
            if distance(next.link) > distance(worst.link) {
                worst = next;
            }
            at = next;
        }
        worst
    }

    /// A row of a relayed server that is not `live` is what was last known.
    pub(super) fn last_known(&self, row: &SessionInfo) -> bool {
        self.stale
            || self
                .relaying(&row.uniji.adapter)
                .is_some_and(|relayed| self.standing(relayed).link != BackendLink::Live)
    }

    /// The backend itself while its link is down, else each server it relays that is not
    /// `live`, in its order.
    pub(super) fn missing(&self) -> Vec<Missing> {
        if self.link.is_down() {
            return vec![Missing {
                backend: self.id.clone(),
                relayed: None,
                link: self.link.clone(),
                away: false,
                agents: Vec::new(),
            }];
        }
        if self.link != LinkState::Live {
            return Vec::new();
        }
        self.relayed
            .iter()
            .filter_map(|relayed| {
                let standing = self.standing(relayed);
                (standing.link != BackendLink::Live).then(|| Missing {
                    backend: self.id.clone(),
                    relayed: Some(relayed.name.clone()),
                    link: relayed_link(standing),
                    away: standing.away,
                    agents: self
                        .relayed_agents
                        .iter()
                        .filter(|(_, server)| **server == relayed.id)
                        .map(|(agent, _)| agent.clone())
                        .collect(),
                })
            })
            .collect()
    }

    /// Replaces the entry `changed` names; one this link's handshake did not list is ignored.
    pub(super) fn backend_changed(&mut self, changed: &AdvertisedBackend) {
        if let Some(held) = self.relayed.iter_mut().find(|held| held.id == changed.id) {
            held.clone_from(changed);
        }
    }
}

/// Applies the partial list `part` to the rows `held` of the server whose handshake gave
/// `capabilities`, by the protocol's *Session setup* page, § Applying a result.
pub fn apply_partial(
    capabilities: &AgentCapabilities,
    held: &mut Vec<SessionInfo>,
    part: &ListSessionsResponse,
) {
    let partial_backends = part.list_meta().partial_backends;
    merge_part(
        &Reaching::of(capabilities),
        held,
        &part.sessions,
        partial_backends.as_deref(),
    );
}

fn merge_part(
    reaching: &Reaching,
    held: &mut Vec<SessionInfo>,
    rows: &[SessionInfo],
    partial_backends: Option<&[String]>,
) {
    held.retain(|held| {
        rows.iter().any(|row| row.id == held.id)
            || reaching.may_yet_arrive(&held.uniji.adapter, partial_backends)
    });
    for row in rows {
        match held.iter_mut().find(|held| held.id == row.id) {
            Some(held) => *held = row.clone(),
            None => held.push(row.clone()),
        }
    }
}

impl Backend {
    /// The protocol's *Session setup* page, § Applying a result: a partial one.
    pub(super) fn listed_in_part(
        &mut self,
        rows: &[SessionInfo],
        partial_backends: Option<&[String]>,
    ) {
        let reaching = self
            .initialized
            .as_ref()
            .map(|initialized| Reaching::of(&initialized.capabilities))
            .unwrap_or_default();
        merge_part(&reaching, &mut self.rows, rows, partial_backends);
        self.listing = Listing::Loaded;
        self.stale = false;
        self.whole = false;
    }
}

impl Merge {
    /// Whether `backend`'s rows are a partial list's, while the whole one is asked for once.
    pub fn is_rereading(&self, backend: &BackendId) -> bool {
        self.lock()
            .iter()
            .any(|held| held.id == *backend && held.rereading)
    }

    /// Whether `backend`'s last list was whole, so that a session it lacks is not there.
    pub fn is_whole(&self, backend: &BackendId) -> bool {
        self.lock()
            .iter()
            .any(|held| held.id == *backend && held.whole)
    }
}
