//! hydra's agents as Uniji adapters.
//! § Transports and initialization.

use std::collections::HashSet;

use serde::Deserialize;
use serde_json::Value;
use uniji_protocol::initialize::AdvertisedAgent;

const COMMAND_PREFIX: &str = "hydra:";

#[derive(Deserialize)]
struct Listed {
    agents: Vec<Agent>,
}

#[derive(Deserialize)]
struct Agent {
    id: String,
    name: Option<String>,
    installed: Installed,
    #[serde(default)]
    source: Source,
}

#[derive(Deserialize, PartialEq, Default)]
#[serde(rename_all = "lowercase")]
enum Source {
    Local,
    #[default]
    Registry,
}

#[derive(Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
enum Installed {
    Yes,
    No,
    Lazy,
}

impl Agent {
    /// hydra has no install step for a `lazy` (uvx) agent, so the remedy is to
    /// declare it in its config, where it reads as `local`.
    fn remedy(&self) -> String {
        match self.installed {
            Installed::Lazy => format!("declare {} under `agents` in hydra's config", self.id),
            Installed::Yes | Installed::No => format!("hydra-acp agent install {}", self.id),
        }
    }
}

/// hydra's agents, split by whether one is offered: an agent not advertised
/// is kept only to refuse it with its remedy.
#[derive(Clone, Default)]
pub(crate) struct Roster {
    pub advertised: Vec<AdvertisedAgent>,
    hidden: Vec<(String, String)>,
}

impl Roster {
    pub(crate) fn remedy(&self, agent_id: &str) -> Option<String> {
        self.hidden
            .iter()
            .find(|(id, _)| id == agent_id)
            .map(|(_, remedy)| remedy.clone())
    }
}

/// hydra installs an agent at its first spawn, and a registry refresh that
/// moves an agent's version prunes its install, so `no` alone hides only an
/// agent that is neither the default nor one any session runs on. Every
/// registry uvx agent reads `lazy` whatever is on disk, so `lazy` is offered
/// only when the agent was declared locally.
pub(crate) fn adapters(
    listed: Value,
    default_agent: Option<&str>,
    in_use: &HashSet<String>,
) -> serde_json::Result<Roster> {
    let Listed { agents } = serde_json::from_value(listed)?;
    let (mut runnable, hidden): (Vec<Agent>, Vec<Agent>) = agents.into_iter().partition(|agent| {
        agent.installed == Installed::Yes
            || (agent.installed == Installed::Lazy && agent.source == Source::Local)
            || Some(agent.id.as_str()) == default_agent
            || in_use.contains(&agent.id)
    });
    if let Some(at) = runnable
        .iter()
        .position(|agent| Some(agent.id.as_str()) == default_agent)
    {
        let default = runnable.remove(at);
        runnable.insert(0, default);
    }
    Ok(Roster {
        advertised: runnable
            .into_iter()
            .map(|agent| AdvertisedAgent {
                label: agent.name,
                ..AdvertisedAgent::new(&agent.id, format!("{COMMAND_PREFIX}{}", agent.id))
            })
            .collect(),
        hidden: hidden
            .into_iter()
            .map(|agent| {
                let remedy = agent.remedy();
                (agent.id, remedy)
            })
            .collect(),
    })
}
