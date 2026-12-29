//! The hooks plugins contribute: those of an installed one's `plugin.json`, and the events a
//! connected one answers.

// docs/plugin-protocol.md § `register_hooks`

use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard, PoisonError};

use uniji_config::Hook;
use uniji_daemon::extension::{Answerer, Answers, ConnectionId, ContributedHook, Peer};

use crate::commands::{RegisterError, check_plugin_name};
use crate::host::InstalledHooks;
use crate::wire::{AnsweredHook, method};

/// The most hooks one registration may carry.
pub const MAX_HOOKS: usize = 64;

#[derive(Debug)]
struct Registration {
    plugin: String,
    peer: Peer,
    hooks: Vec<Hook>,
}

/// What the connected plugins answer.
#[derive(Debug, Default)]
pub(crate) struct HookRegistry {
    registered: Mutex<BTreeMap<ConnectionId, Registration>>,
}

impl HookRegistry {
    fn registered(&self) -> MutexGuard<'_, BTreeMap<ConnectionId, Registration>> {
        self.registered
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Records `hooks` as all this connection answers, and says them back with their defaults
    /// filled in.
    pub(crate) fn register(
        &self,
        peer: &Peer,
        plugin: String,
        hooks: Vec<AnsweredHook>,
    ) -> Result<Vec<AnsweredHook>, String> {
        check_plugin_name(&plugin).map_err(|error| error.to_string())?;
        if hooks.len() > MAX_HOOKS {
            let count = hooks.len();
            return Err(format!(
                "a registration carries at most {MAX_HOOKS} hooks, not {count}"
            ));
        }
        let hooks: Vec<Hook> = hooks.into_iter().map(Hook::from).collect();
        for (index, hook) in hooks.iter().enumerate() {
            hook.check_moment()
                .map_err(|problem| format!("hooks[{index}]: {problem}"))?;
        }
        let recorded = hooks.iter().map(AnsweredHook::resolved).collect();
        let mut registered = self.registered();
        if registered
            .iter()
            .any(|(holder, held)| *holder != peer.id() && held.plugin == plugin)
        {
            return Err(RegisterError::PluginNameHeld { plugin }.to_string());
        }
        registered.insert(
            peer.id(),
            Registration {
                plugin,
                peer: peer.clone(),
                hooks,
            },
        );
        Ok(recorded)
    }

    /// Drops what a connection that ended answered, which nothing answers any more.
    pub(crate) fn unregister(&self, id: ConnectionId) {
        let Some(gone) = self.registered().remove(&id) else {
            return;
        };
        if !gone.hooks.is_empty() {
            let events: Vec<&str> = gone.hooks.iter().map(|hook| hook.event.as_str()).collect();
            tracing::warn!(
                plugin = gone.plugin,
                events = events.join(", "),
                "a plugin's connection ended, so its hooks no longer run"
            );
        }
    }

    /// Each installed plugin's in turn, its manifest's then its connection's, and last those of
    /// connections no manifest names.
    pub(crate) fn contributed(&self, installed: Vec<InstalledHooks>) -> Vec<ContributedHook> {
        let registered = self.registered();
        let mut left: Vec<&Registration> = registered.values().collect();
        let mut hooks = Vec::new();
        for plugin in installed {
            let own = plugin.hooks.into_iter();
            hooks.extend(own.map(|(entry, launch)| ContributedHook {
                entry,
                answers: Answers::Program(launch),
            }));
            left.retain(|registration| {
                let is_its = registration.plugin == plugin.name;
                if is_its {
                    hooks.extend(registration.contributed());
                }
                !is_its
            });
        }
        hooks.extend(left.into_iter().flat_map(Registration::contributed));
        hooks
    }
}

impl Registration {
    fn contributed(&self) -> impl Iterator<Item = ContributedHook> {
        self.hooks.iter().cloned().map(|entry| ContributedHook {
            entry,
            answers: Answers::Connection(Answerer {
                name: self.plugin.clone(),
                peer: self.peer.clone(),
                method: method::HOOK_EVENT,
            }),
        })
    }
}
