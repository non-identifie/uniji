//! What `--json` prints: one object per run, its schema committed under `schema/`.

use std::io::Write;

use anyhow::Result;
use schemars::JsonSchema;
use serde::Serialize;
use uniji_config::{BackendKind, UserConfig};
use uniji_daemon::agent_plugins::{
    AgentPlugin, AgentPlugins, Found, ListPluginsResponse, PluginListing,
    PluginProblem as UnreadPlugin,
};
use uniji_protocol::session::SessionInfo;

use crate::exit::ExitKind;

pub(crate) fn render(document: &impl Serialize) -> Result<String> {
    let mut text = serde_json::to_string_pretty(document)?;
    text.push('\n');
    Ok(text)
}

pub(crate) fn emit(document: &impl Serialize, out: &mut impl Write) -> Result<()> {
    out.write_all(render(document)?.as_bytes())?;
    Ok(())
}

/// The wire's rows as they are, so it carries no schema of its own.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SessionList<'a> {
    pub(crate) sessions: &'a [SessionInfo],
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) archived_left_out: Option<usize>,
}

#[derive(Serialize, JsonSchema)]
pub(crate) struct DeviceList {
    pub(crate) devices: Vec<Device>,
}

#[derive(Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Device {
    pub(crate) id: String,
    pub(crate) name: String,
    /// Unix seconds.
    pub(crate) paired_at: u64,
    /// Unix seconds; `null` for a device that never connected.
    pub(crate) last_seen: Option<u64>,
}

#[derive(Serialize, JsonSchema)]
#[serde(rename = "AgentList")]
pub(crate) struct AdapterList {
    #[serde(rename = "agents")]
    pub(crate) adapters: Vec<Adapter>,
}

#[derive(Serialize, JsonSchema)]
#[serde(rename = "Agent")]
pub(crate) struct Adapter {
    pub(crate) id: String,
    pub(crate) version: String,
    /// `null` when the registry offers no way to install it.
    pub(crate) source: Option<AdapterSource>,
    pub(crate) description: String,
    /// Declared in the configuration file.
    pub(crate) configured: bool,
}

#[derive(Clone, Copy, Serialize, JsonSchema)]
#[serde(rename = "AgentSource", rename_all = "camelCase")]
pub(crate) enum AdapterSource {
    Binary,
    Npx,
    Uvx,
}

#[derive(Serialize, JsonSchema)]
pub(crate) struct OutdatedList {
    #[serde(rename = "agents")]
    pub(crate) adapters: Vec<OutdatedAdapter>,
}

#[derive(Serialize, JsonSchema)]
#[serde(rename = "OutdatedAgent")]
pub(crate) struct OutdatedAdapter {
    pub(crate) id: String,
    pub(crate) install: AdapterInstall,
    /// The npm or Python package, when the command or the program's path names one.
    pub(crate) package: Option<String>,
    /// What the agent answered `initialize` with; `null` when it could not be read.
    pub(crate) installed: Option<String>,
    /// `null` when it could not be read.
    pub(crate) latest: Option<String>,
    /// `null` when a version is unknown, or the two do not compare.
    pub(crate) outdated: Option<bool>,
    /// The command that upgrades it; `null` when none is known.
    pub(crate) upgrade: Option<String>,
    /// Why a version or the command is missing.
    pub(crate) notes: Vec<String>,
}

#[derive(Clone, Copy, Serialize, JsonSchema)]
#[serde(rename = "AgentInstall", rename_all = "camelCase")]
pub(crate) enum AdapterInstall {
    Npx,
    Uvx,
    /// Downloaded by `uniji agent add`.
    Binary,
    /// A program the person installed.
    Own,
}

#[derive(Serialize, JsonSchema)]
#[serde(rename = "AgentHostList")]
pub(crate) struct AdapterHostList {
    pub(crate) hosts: Vec<AdapterHost>,
}

/// `name` is `<agent>.<generation>`, as `uniji agent-host stop` takes it.
#[derive(Serialize, JsonSchema)]
#[serde(
    rename = "AgentHost",
    tag = "state",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub(crate) enum AdapterHost {
    Answered {
        name: String,
        #[serde(rename = "agent")]
        adapter: String,
        generation: u64,
        pid: u32,
        attached: bool,
        /// Seconds before an orphan ends; `null` while attached or while a turn holds it.
        idle_exit_in_secs: Option<u64>,
        sessions: Vec<String>,
        /// The host's process tree; `null` when it could not be read.
        memory_kib: Option<u64>,
        /// The agent's program was replaced after the host started, so the host
        /// runs the agent as it was before.
        agent_upgraded: bool,
    },
    Silent {
        name: String,
    },
    /// A live host started on another host wire version.
    Older {
        name: String,
        pid: u32,
        memory_kib: Option<u64>,
    },
}

#[derive(Serialize, JsonSchema)]
#[serde(rename = "ServerList")]
pub(crate) struct BackendList {
    #[serde(rename = "servers")]
    pub(crate) backends: Vec<Backend>,
}

#[derive(Serialize, JsonSchema)]
#[serde(rename = "Server")]
pub(crate) struct Backend {
    pub(crate) id: String,
    pub(crate) kind: BackendKind,
    pub(crate) name: String,
    /// `null` for a server that is looked up.
    pub(crate) address: Option<String>,
    pub(crate) off: bool,
    /// The daemon connects to it and serves its sessions.
    pub(crate) relay: bool,
    /// A credential is kept; the secret itself is never printed.
    pub(crate) credential: bool,
}

#[derive(Serialize, JsonSchema)]
pub(crate) struct DiscoveredList {
    pub(crate) servers: Vec<Discovered>,
}

#[derive(Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Discovered {
    pub(crate) kind: BackendKind,
    /// What `[servers.<id>] address` would read; `null` for a server that is looked up.
    pub(crate) address: Option<String>,
    /// `null` for a server that is looked up.
    pub(crate) port: Option<u16>,
    /// The version it says it runs; `null` when it says none.
    pub(crate) version: Option<String>,
    /// The id it is declared under; `null` when it is not declared.
    pub(crate) declared_as: Option<String>,
    /// Where a credential for it sits on this machine; never its contents.
    pub(crate) credential_file: Option<String>,
}

#[derive(Serialize, JsonSchema)]
pub(crate) struct ConfigList {
    pub(crate) keys: Vec<ConfigKey>,
}

#[derive(Serialize, JsonSchema)]
pub(crate) struct ConfigKey {
    pub(crate) key: String,
    /// TOML, as `--config <key>=<value>` takes it.
    pub(crate) value: String,
    /// `file`, `environment`, `--config` or `flag`.
    pub(crate) origin: String,
}

/// The configuration's own tables and keys sit beside `file`, `present`, `unknownKeys`, `unservedServers` and `agentPlugins`.
#[derive(Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ConfigCheck<'a> {
    pub(crate) file: String,
    /// Without the file, Uniji's defaults apply.
    pub(crate) present: bool,
    #[serde(flatten)]
    pub(crate) config: &'a UserConfig,
    pub(crate) unknown_keys: Vec<String>,
    /// The `servers` ids whose kind this build does not connect to.
    pub(crate) unserved_servers: Vec<String>,
    /// `null` when `plugins.folder` is `false`.
    pub(crate) agent_plugins: Option<AgentPluginFolder>,
}

/// The plugins of the person's folder.
#[derive(Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PluginList {
    /// `null` when `plugins.folder` is `false`.
    pub(crate) folder: Option<String>,
    /// Whether a daemon said how its processes do. Without one, this is what the folder holds.
    pub(crate) from_daemon: bool,
    /// The plugins, in folder order.
    pub(crate) plugins: Vec<PluginListing>,
    /// What else is not loaded, and why, where no plugin's own state says it.
    pub(crate) problems: Vec<UnreadPlugin>,
}

impl PluginList {
    pub(crate) fn of(folder: Option<String>, from_daemon: bool, read: ListPluginsResponse) -> Self {
        Self {
            folder,
            from_daemon,
            plugins: read.plugins,
            problems: read.problems,
        }
    }
}

/// The folder of Agent Plugins, and the plugins in it that have hooks.
#[derive(Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AgentPluginFolder {
    pub(crate) folder: String,
    /// The plugins that have hooks.
    pub(crate) plugins: Vec<InstalledPlugin>,
    /// What does not run, and why.
    pub(crate) problems: Vec<PluginProblem>,
}

#[derive(Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct InstalledPlugin {
    /// Its directory in the folder.
    pub(crate) directory: String,
    pub(crate) hooks: Vec<PluginHook>,
}

#[derive(Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PluginHook {
    pub(crate) event: String,
    pub(crate) command: String,
}

#[derive(Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PluginProblem {
    /// The plugin's directory, or the folder itself.
    pub(crate) of: String,
    pub(crate) detail: String,
}

impl AgentPluginFolder {
    pub(crate) fn of(plugins: &AgentPlugins, found: &Found) -> Option<Self> {
        let installed = |plugin: &AgentPlugin| InstalledPlugin {
            directory: plugin.directory.clone(),
            hooks: plugin
                .handlers
                .iter()
                .map(|handler| PluginHook {
                    event: handler.event.to_string(),
                    command: handler.command.clone(),
                })
                .collect(),
        };
        let problems = found.problems.iter().map(|problem| PluginProblem {
            of: problem.of.clone(),
            detail: problem.detail.clone(),
        });
        Some(Self {
            folder: plugins.folder()?.display().to_string(),
            plugins: found.plugins.iter().map(installed).collect(),
            problems: problems.collect(),
        })
    }
}

#[derive(Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Pairing {
    pub(crate) link: String,
    /// The link's code is good once, for this long after it was printed.
    pub(crate) valid_for_secs: u64,
}

#[derive(Default, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Run {
    /// `null` when the run failed before a session existed.
    pub(crate) session_id: Option<String>,
    pub(crate) stop_reason: Option<String>,
    /// On a failure, what had streamed.
    pub(crate) text: String,
    pub(crate) error: Option<RunError>,
}

#[derive(Serialize, JsonSchema)]
pub(crate) struct RunError {
    pub(crate) kind: ExitKind,
    pub(crate) message: String,
}

#[derive(Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Detached {
    pub(crate) session_id: String,
}

#[derive(Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Started {
    pub(crate) session_id: String,
    /// Where the session runs: the worktree's path when one was made.
    pub(crate) cwd: Option<std::path::PathBuf>,
}

#[derive(Serialize, JsonSchema)]
pub(crate) struct StartedLater {
    pub(crate) scheduled: Scheduled,
}

/// The croniji job that starts the session; there is no session until then.
#[derive(Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Scheduled {
    /// The job, as `croniji show` takes it.
    #[serde(rename = "ref")]
    pub(crate) reference: String,
    /// RFC 3339.
    pub(crate) run_at: String,
}

#[derive(Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Forked {
    pub(crate) session_id: String,
}

/// The wire's entries as they are, so it carries no schema of its own.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Tail<'a> {
    pub(crate) session_id: &'a str,
    /// Whether the last printed turn is still in flight.
    pub(crate) running: bool,
    pub(crate) transcript: &'a [uniji_protocol::entry::TranscriptEntry],
}

/// The wire's requests as they are, so it carries no schema of its own.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PendingRequests<'a> {
    pub(crate) session_id: &'a str,
    pub(crate) pending_permissions:
        &'a [uniji_protocol::permission::PermissionRequestedNotification],
    pub(crate) pending_elicitations:
        &'a [uniji_protocol::elicitation::ElicitationRequestedNotification],
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::path::PathBuf;

    use schemars::{JsonSchema, schema_for};

    use super::*;

    fn schemas() -> Vec<(&'static str, String)> {
        fn one<T: JsonSchema>(name: &'static str) -> (&'static str, String) {
            let mut text = serde_json::to_string_pretty(&schema_for!(T)).expect("serializes");
            text.push('\n');
            (name, text)
        }
        vec![
            one::<DeviceList>("device-list"),
            one::<AdapterList>("agent-list"),
            one::<OutdatedList>("agent-outdated"),
            one::<AdapterHostList>("agent-host-list"),
            one::<PluginList>("plugin-list"),
            one::<BackendList>("server-list"),
            one::<DiscoveredList>("server-discover"),
            one::<ConfigList>("config-list"),
            one::<ConfigCheck<'static>>("config-check"),
            one::<Pairing>("pair"),
            one::<Run>("run"),
            one::<Detached>("run-detach"),
            one::<Started>("session-start"),
            one::<StartedLater>("session-start-at"),
            one::<Forked>("session-fork"),
        ]
    }

    /// `UPDATE_SCHEMA=1 cargo test -p uniji-cli document` rewrites them.
    #[test]
    fn the_committed_schemas_match_the_types() {
        let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("schema");
        let schemas = schemas();
        if std::env::var_os("UPDATE_SCHEMA").is_some() {
            std::fs::create_dir_all(&dir).expect("creates the schema directory");
            for (name, text) in &schemas {
                std::fs::write(dir.join(format!("{name}.json")), text).expect("writes");
            }
        }
        for (name, text) in &schemas {
            let path = dir.join(format!("{name}.json"));
            let committed = std::fs::read_to_string(&path)
                .unwrap_or_else(|_| panic!("{} is missing", path.display()));
            assert_eq!(
                &committed,
                text,
                "{} drifted from its type; regenerate with UPDATE_SCHEMA=1",
                path.display()
            );
        }
        let committed: BTreeSet<String> = std::fs::read_dir(&dir)
            .expect("reads the schema directory")
            .map(|entry| {
                entry
                    .expect("an entry")
                    .file_name()
                    .to_string_lossy()
                    .into_owned()
            })
            .collect();
        let generated: BTreeSet<String> = schemas
            .iter()
            .map(|(name, _)| format!("{name}.json"))
            .collect();
        assert_eq!(committed, generated, "a schema has no type behind it");
    }

    #[test]
    fn a_run_prints_null_members_rather_than_dropping_them() {
        let printed: serde_json::Value =
            serde_json::from_str(&render(&Run::default()).expect("renders")).expect("json");
        assert_eq!(
            printed,
            serde_json::json!({"sessionId": null, "stopReason": null, "text": "", "error": null})
        );
    }
}
