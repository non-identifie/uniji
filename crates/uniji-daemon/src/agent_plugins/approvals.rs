//! What a person approved of each plugin's `app.uniji` part, for one daemon. This is the only
//! place that decides whether a component may run.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use uniji_config::{Hook, Store, StoreError};

use super::Installed;
use super::launch::Launch;
use super::part::{Part, Program};

const FILE: &str = "approvals.json";
const LOCK_FILE: &str = "approvals.lock";

/// `approvals.json` in a daemon's data directory, by plugin folder.
#[derive(Debug, Clone)]
pub struct Approvals {
    store: Store<BTreeMap<String, Approval>>,
}

/// What a person was shown of one plugin and agreed to.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Approval {
    /// In milliseconds since 1970, so agreeing again to the same is a new approval.
    approved_at: u64,
    /// The `PATH` of the shell it was given in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    process: Option<Program>,
    #[serde(default)]
    hooks: Vec<Value>,
}

/// One thing a person approves by itself.
#[derive(Debug, Clone, PartialEq)]
pub struct Component {
    /// The hook it is, or `None` for the process.
    pub hook: Option<Hook>,
    /// What it runs.
    pub program: Program,
    /// Whether the person agreed to it as it is now.
    pub is_approved: bool,
}

impl Approvals {
    /// The approvals kept in a daemon's `data_dir`.
    #[must_use]
    pub fn in_dir(data_dir: &Path) -> Self {
        Self {
            store: Store::at(data_dir.join(FILE), LOCK_FILE, "approvals"),
        }
    }

    /// Every approval, by plugin folder.
    ///
    /// # Errors
    ///
    /// When the file is there and does not read.
    pub fn all(&self) -> Result<BTreeMap<String, Approval>, StoreError> {
        self.store.all()
    }

    /// Records that the person agreed to all of `plugin` as it is now, from a shell whose `PATH`
    /// is `path`.
    ///
    /// # Errors
    ///
    /// When the file cannot be read or written.
    pub fn approve(&self, plugin: &Installed, path: Option<OsString>) -> Result<(), StoreError> {
        let Some(part) = &plugin.part else {
            return Ok(());
        };
        let approval = |after: u64| Approval {
            approved_at: now_ms().max(after + 1),
            path: path.map(|path| path.to_string_lossy().into_owned()),
            process: part.process.clone(),
            hooks: part.hooks.iter().map(|one| one.written.clone()).collect(),
        };
        self.store
            .update(|all| {
                let before = all.get(&plugin.directory).map_or(0, |one| one.approved_at);
                all.insert(plugin.directory.clone(), approval(before));
                true
            })
            .map(drop)
    }

    /// Takes back what was approved of the plugin in `folder`; whether anything was.
    ///
    /// # Errors
    ///
    /// When the file cannot be read or written.
    pub fn revoke(&self, folder: &str) -> Result<bool, StoreError> {
        self.store.update(|all| all.remove(folder).is_some())
    }
}

fn now_ms() -> u64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH);
    since.map_or(0, |since| {
        u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
    })
}

impl Approval {
    /// When it was given, in milliseconds since 1970.
    #[must_use]
    pub fn approved_at(&self) -> u64 {
        self.approved_at
    }

    fn allows_process(&self, process: &Program) -> bool {
        self.process.as_ref() == Some(process)
    }

    fn allows_hook(&self, written: &Value) -> bool {
        self.hooks.contains(written)
    }
}

/// A plugin and what was approved of it, if anything was.
#[derive(Debug, Clone, Copy)]
pub struct Standing<'a> {
    /// The plugin as it was read.
    pub plugin: &'a Installed,
    /// What the person agreed to.
    pub approval: Option<&'a Approval>,
}

impl Standing<'_> {
    /// The process to keep running, when it may run.
    #[must_use]
    pub fn process(&self) -> Option<Launch> {
        let part = self.loaded()?;
        let process = part.process.as_ref()?;
        let is_approved = self.approval?.allows_process(process);
        is_approved.then(|| self.launch(process))
    }

    /// The hooks that may run, in the file's order.
    #[must_use]
    pub fn hooks(&self) -> Vec<(Hook, Launch)> {
        let (Some(part), Some(approval)) = (self.loaded(), self.approval) else {
            return Vec::new();
        };
        let hooks = part.hooks.iter();
        hooks
            .filter(|hook| approval.allows_hook(&hook.written))
            .map(|hook| (hook.entry.clone(), self.launch(&hook.program)))
            .collect()
    }

    /// All a person approves of the plugin, the process first.
    #[must_use]
    pub fn components(&self) -> Vec<Component> {
        let Some(part) = &self.plugin.part else {
            return Vec::new();
        };
        let approval = self.approval;
        let process = part.process.iter().map(|program| Component {
            hook: None,
            program: program.clone(),
            is_approved: approval.is_some_and(|one| one.allows_process(program)),
        });
        let hooks = part.hooks.iter().map(|hook| Component {
            hook: Some(hook.entry.clone()),
            program: hook.program.clone(),
            is_approved: approval.is_some_and(|one| one.allows_hook(&hook.written)),
        });
        process.chain(hooks).collect()
    }

    /// The part, unless something keeps it from running.
    fn loaded(&self) -> Option<&Part> {
        let part = self.plugin.part.as_ref();
        part.filter(|_| self.plugin.hold.is_none())
    }

    /// `program`, looked up where the approval would have it.
    #[must_use]
    pub fn launch(&self, program: &Program) -> Launch {
        Launch {
            directory: self.plugin.directory.clone(),
            program: program.clone(),
            root: self.plugin.root.clone(),
            data: self.plugin.data.clone(),
            settings: self.plugin.settings.clone(),
            approved_path: self
                .approval
                .and_then(|approval| approval.path.clone())
                .map(OsString::from),
        }
    }
}
