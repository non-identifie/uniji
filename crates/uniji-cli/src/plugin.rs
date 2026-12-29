//! `uniji plugin`: the plugins of the person's folder, and the approval of what each has the
//! daemon run.

use std::io::Write;
use std::path::Path;

use anyhow::{Result, bail};
use clap::Subcommand;
use uniji_config::{Hook, HookEvent, Instance, UserConfig};
use uniji_daemon::agent_plugins::{
    AgentPlugins, Approvals, Component, Found, Hold, Installed, LIST_PLUGINS, ListPluginsResponse,
    PluginListing, PluginState, Standing,
};

use crate::config::agent_plugins;
use crate::daemon_link::Link;
use crate::discover::{Person, Terminal};
use crate::exit::{self, ExitKind, Failure};
use crate::terminal::one_line;
use crate::{JsonArg, document};

const GRANTS: &str = "It runs as you, with no sandbox. It can read every session, send messages to them,\n\
                      start new ones and answer their permission requests. Its hooks can let a tool\n\
                      call go on without asking you. It is given the secrets among its settings.\n\
                      Plugins are experimental: nothing of them is promised between versions.\n";

const SEARCHED: &str = "A name with no folder is shown as this shell finds it. The daemon looks on its own PATH\n\
                        first, then on this shell's.\n\n";

/// The longest a daemon has to connect, before the folder is read without it.
const ANSWERS_WITHIN: std::time::Duration = std::time::Duration::from_secs(5);

#[derive(Subcommand)]
pub(crate) enum PluginAction {
    /// (experimental) Print each plugin of your folder and how it stands: whether its process
    /// runs, or what it waits for.
    List(JsonArg),
    /// (experimental) Let a plugin run its process and its own hooks, after showing what each one
    /// starts. Asks on a terminal. Nothing confines what runs, and nothing of plugins is promised
    /// between versions.
    Approve {
        /// The name of the plugin's folder, from `uniji plugin list`.
        folder: String,
        /// Approve without being asked, for a script.
        #[arg(long)]
        yes: bool,
    },
    /// (experimental) Take an approval back, which stops what runs on it.
    Revoke {
        /// The name of the plugin's folder, from `uniji plugin list`.
        folder: String,
    },
}

pub(crate) async fn run(action: PluginAction, instance: &Instance) -> Result<()> {
    match action {
        PluginAction::List(output) => {
            let plugins = agent_plugins(&UserConfig::load()?, instance);
            let listed = listed(&plugins, &instance.socket()).await?;
            let out = &mut std::io::stdout().lock();
            if output.json {
                return document::emit(&listed, out);
            }
            Ok(out.write_all(render(&listed).as_bytes())?)
        }
        PluginAction::Approve { folder, yes } => {
            let plugins = agent_plugins(&UserConfig::load()?, instance);
            let ask = |question: &str| {
                if yes {
                    print!("{question}");
                    return Ok(true);
                }
                // On the stream the prompt is on, so a redirected output cannot part the two.
                eprint!("{question}");
                if !Terminal::present() {
                    return Err(Failure::error(
                        ExitKind::RequiresAction,
                        "a person approves a plugin: run this in a terminal, or pass --yes",
                    ));
                }
                Terminal.confirm("Approve?")
            };
            approve(&plugins, &folder, ask, &mut std::io::stdout())
        }
        PluginAction::Revoke { folder } => {
            // The configuration may be broken, and a plugin must still be stopped.
            let was_approved = Approvals::in_dir(instance.data_dir()).revoke(&folder)?;
            let out = &mut std::io::stdout().lock();
            if !was_approved {
                writeln!(out, "Nothing of {folder} was approved.")?;
                return Ok(());
            }
            writeln!(
                out,
                "Revoked {folder}. A daemon that runs it stops it within five seconds."
            )?;
            Ok(())
        }
    }
}

/// The plugins as the daemon runs them, or as they are on disk when none answers for them.
async fn listed(plugins: &AgentPlugins, socket: &Path) -> Result<document::PluginList> {
    let folder = plugins.folder().map(|folder| folder.display().to_string());
    if let Some(answered) = asked(socket).await {
        return Ok(document::PluginList::of(folder, true, answered));
    }
    let found = plugins.read();
    let approvals = plugins.approvals().all()?;
    let standing = |plugin| standing(plugin, &approvals).listing(None);
    let read = ListPluginsResponse {
        plugins: found.installed.iter().map(standing).collect(),
        problems: found.unlisted(),
    };
    Ok(document::PluginList::of(folder, false, read))
}

fn standing<'a>(
    plugin: &'a Installed,
    approvals: &'a std::collections::BTreeMap<String, uniji_daemon::agent_plugins::Approval>,
) -> Standing<'a> {
    Standing {
        plugin,
        approval: approvals.get(&plugin.directory),
    }
}

async fn asked(socket: &Path) -> Option<ListPluginsResponse> {
    let asked = async {
        let link = Link::connect(socket).await.ok()?;
        let answer = link.call_method(LIST_PLUGINS, serde_json::Value::Null);
        serde_json::from_value(answer.await.ok()?).ok()
    };
    tokio::time::timeout(ANSWERS_WITHIN, asked).await.ok()?
}

fn render(listed: &document::PluginList) -> String {
    let Some(folder) = &listed.folder else {
        return "No plugin is read: `plugins.folder` is false.\n".into();
    };
    let mut lines = Vec::new();
    if listed.plugins.is_empty() && listed.problems.is_empty() {
        lines.push(format!("No plugin in {folder}."));
    }
    let width = |of: fn(&PluginListing) -> usize| listed.plugins.iter().map(of).max().unwrap_or(0);
    let names = width(|one| one.folder.chars().count());
    let versions = width(|one| one.version.as_ref().map_or(0, |own| own.chars().count()));
    for one in &listed.plugins {
        let version = one.version.as_deref().unwrap_or_default();
        let detail = one.detail.as_ref().map(|why| format!(": {why}"));
        lines.push(format!(
            "{:names$}  {version:versions$}  {}{}",
            one.folder,
            says(one.state),
            detail.unwrap_or_default()
        ));
        if !one.unapproved.is_empty() {
            lines.push(format!("  not approved: {}", one.unapproved.join(", ")));
            lines.push(format!("  run `uniji plugin approve {}`", one.folder));
        }
    }
    let problems = listed.problems.iter();
    lines.extend(problems.map(|one| format!("{}: {}", one.of, one.detail)));
    if !listed.from_daemon {
        lines.push("No daemon that runs plugins answered: this is what the folder holds.".into());
    }
    let shown = lines.iter().map(|line| format!("{}\n", one_line(line)));
    shown.collect()
}

fn says(state: PluginState) -> &'static str {
    match state {
        PluginState::Running => "running",
        PluginState::Restarting => "restarting",
        PluginState::Ended => "ended",
        PluginState::Failed => "failed",
        PluginState::NotRunning => "not running",
        PluginState::Loaded => "loaded",
        PluginState::Disabled => "disabled",
        PluginState::WaitingForApproval => "waiting for approval",
        PluginState::WaitingForSetting => "waiting for a setting",
        PluginState::OtherVersion => "made for another version of Uniji",
        PluginState::LeftOut => "left out",
        _ => "in a state this version does not know",
    }
}

fn approve(
    plugins: &AgentPlugins,
    folder: &str,
    ask: impl FnOnce(&str) -> Result<bool>,
    out: &mut impl Write,
) -> Result<()> {
    let found = plugins.read();
    let plugin = installed(&found, plugins, folder)?;
    if let Some(Hold::LeftOut(why)) = &plugin.hold {
        bail!("{folder} is left out: {why}");
    }
    let approvals = plugins.approvals();
    let given = approvals.all()?;
    let standing = standing(plugin, &given);
    let components = standing.components();
    if components.is_empty() {
        writeln!(out, "{folder} asks for nothing that needs an approval.")?;
        return Ok(());
    }
    let waiting: Vec<_> = components.iter().filter(|one| !one.is_approved).collect();
    if waiting.is_empty() {
        approvals.approve(plugin, std::env::var_os("PATH"))?;
        writeln!(out, "All of {folder} was approved already.")?;
    } else {
        if !ask(&question(&standing, &waiting))? {
            bail!("{folder} was not approved");
        }
        approvals.approve(plugin, std::env::var_os("PATH"))?;
        writeln!(out, "Approved {folder}.")?;
    }
    let then = match &plugin.hold {
        None => "A daemon that runs plugins takes it up within five seconds.".into(),
        Some(Hold::OtherVersion(range)) => {
            format!("Nothing of it runs in this version: it works with {range}.")
        }
        Some(Hold::Setting(name)) => {
            format!("Nothing of it runs until its setting `{name}` has a value.")
        }
        Some(Hold::Disabled(why) | Hold::LeftOut(why)) => format!("Nothing of it runs: {why}."),
        Some(_) => "Nothing of it runs yet: see `uniji plugin list`.".into(),
    };
    writeln!(out, "{}", one_line(&then))?;
    Ok(())
}

fn installed<'a>(found: &'a Found, plugins: &AgentPlugins, folder: &str) -> Result<&'a Installed> {
    let named = found.installed.iter().find(|one| one.directory == folder);
    named.ok_or_else(|| {
        if let Some(problem) = found.problems.iter().find(|one| one.of == folder) {
            return anyhow::anyhow!("{folder} is left out: {}", problem.detail);
        }
        let place = plugins.folder().map(|place| place.display().to_string());
        exit::no_plugin(folder, place.as_deref())
    })
}

/// What a person reads before agreeing. The words come from the plugin's manifest, so nothing in
/// them may move the terminal's cursor.
fn question(standing: &Standing<'_>, waiting: &[&Component]) -> String {
    let plugin = standing.plugin;
    let version = plugin.version.as_deref();
    let version = version.map_or_else(String::new, |version| format!(" {version}"));
    let title = format!(
        "{}{version}, in {}",
        plugin.directory,
        plugin.root.display()
    );
    let mut rows = Vec::new();
    let mut is_searched = false;
    for component in waiting {
        is_searched |= !component.program.command.contains('/');
        let when = component
            .hook
            .as_ref()
            .map_or("Keeps running".into(), moment);
        rows.push((when, component.program.to_string()));
        let found = standing.launch(&component.program).found();
        let found = found.map_or_else(
            |_| "(not found from this shell)".to_string(),
            |path| path.display().to_string(),
        );
        rows.push((String::new(), found));
    }
    let width = rows.iter().map(|(when, _)| when.chars().count()).max();
    let width = width.unwrap_or(0);
    let mut text = format!("{}\n\n", one_line(&title));
    for (when, what) in rows {
        let line = format!("  {when:width$}  {what}");
        text.push_str(&one_line(&line));
        text.push('\n');
    }
    let searched = if is_searched { SEARCHED } else { "" };
    format!("{text}\n{searched}{GRANTS}\n")
}

/// When a hook runs, in a person's words.
fn moment(hook: &Hook) -> String {
    let tool = hook.tool.as_ref().map(ToString::to_string);
    let tool = tool.map_or_else(|| "tool".to_string(), |tool| tool.replace('_', " "));
    match hook.event {
        HookEvent::DaemonStart => "When the daemon starts".into(),
        HookEvent::SessionStart => "When a session starts".into(),
        HookEvent::SessionEnd => "When a session ends".into(),
        HookEvent::UserPromptSubmit => "Before each prompt".into(),
        HookEvent::Stop => "After each turn".into(),
        HookEvent::PreArchive => "Before an archive".into(),
        HookEvent::PostArchive => "After an archive".into(),
        HookEvent::PostWorktreeCreate => "After a worktree is made".into(),
        HookEvent::PreToolUse => format!("Before each {tool} call"),
        HookEvent::PostToolUse => format!("After each {tool} call"),
        HookEvent::SessionTitle => "When a session needs a title".into(),
        event => format!("On {event}"),
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use serde_json::{Value, json};

    use super::*;
    use crate::exit::exit_kind;

    fn part() -> Value {
        json!({
            "requires": "*",
            "process": {"command": "./run", "args": ["now"]},
            "hooks": [{"event": "PostToolUse", "tool": "shell", "command": "no-such-program-here"}],
        })
    }

    struct Home(tempfile::TempDir, AgentPlugins);

    impl Home {
        fn new() -> Self {
            let dir = tempfile::tempdir().expect("a directory");
            let version = semver::Version::new(0, 3, 0);
            let plugins = AgentPlugins::at(dir.path().join("plugins"), dir.path().join("data"))
                .of_daemon(dir.path().join("daemon"), version);
            Self(dir, plugins)
        }

        fn holding(part: &Value) -> Self {
            let home = Self::new();
            home.install(part);
            home
        }

        fn install(&self, part: &Value) {
            use std::os::unix::fs::PermissionsExt as _;

            let root = self.0.path().join("plugins/notes");
            std::fs::create_dir_all(&root).expect("a folder");
            let manifest = json!({
                "$schema": "https://agent-plugins.org/schemas/1.1.0/plugin.schema.json",
                "name": "notes", "version": "1.2.0", "extensions": {"app.uniji": part},
            });
            std::fs::write(root.join("plugin.json"), manifest.to_string()).expect("writes");
            let program = root.join("run");
            std::fs::write(&program, "#!/bin/sh\n").expect("writes");
            let executable = std::fs::Permissions::from_mode(0o755);
            std::fs::set_permissions(program, executable).expect("is executable");
        }

        /// What is printed, whether it asked, and how it ended.
        fn approving(&self, folder: &str, answer: bool) -> (String, bool, Result<()>) {
            let asked = Cell::new(false);
            let shown = std::cell::RefCell::new(String::new());
            let mut out = Vec::new();
            let ask = |question: &str| {
                asked.set(true);
                shown.borrow_mut().push_str(question);
                Ok(answer)
            };
            let ended = approve(&self.1, folder, ask, &mut out);
            let printed = shown.into_inner() + &String::from_utf8(out).expect("UTF-8");
            (printed, asked.get(), ended)
        }

        async fn listed(&self) -> document::PluginList {
            let socket = self.0.path().join("no.sock");
            listed(&self.1, &socket).await.expect("is read")
        }
    }

    #[tokio::test]
    async fn what_a_plugin_would_run_is_shown_before_it_is_approved() {
        let home = Home::holding(&part());
        let (printed, asked, ended) = home.approving("notes", true);
        ended.expect("is approved");
        assert!(asked);
        for said in [
            "notes 1.2.0, in ",
            "Keeps running          ./run now\n",
            "/plugins/notes/run\n",
            "After each shell call  no-such-program-here\n",
            "(not found from this shell)",
            GRANTS,
            "Approved notes.",
        ] {
            assert!(printed.contains(said), "{said:?} in:\n{printed}");
        }
        let listed = home.listed().await;
        assert_eq!(listed.plugins[0].state, PluginState::NotRunning);
        assert!(!listed.from_daemon);
    }

    #[tokio::test]
    async fn a_no_approves_nothing() {
        let home = Home::holding(&part());
        let (_, _, ended) = home.approving("notes", false);
        assert_eq!(exit_kind(&ended.expect_err("fails")), ExitKind::Failed);
        let listed = home.listed().await;
        assert_eq!(listed.plugins[0].state, PluginState::WaitingForApproval);
        let printed = render(&listed);
        assert!(
            printed.contains("notes  1.2.0  waiting for approval\n"),
            "{printed}"
        );
        assert!(printed.contains("uniji plugin approve notes"), "{printed}");
    }

    #[test]
    fn only_what_changed_is_asked_again() {
        let home = Home::holding(&part());
        home.approving("notes", true).2.expect("is approved");
        let (printed, asked, _) = home.approving("notes", false);
        assert!(!asked);
        assert!(printed.contains("approved already"), "{printed}");

        let mut changed = part();
        changed["process"]["args"] = json!(["later"]);
        home.install(&changed);
        let (printed, asked, _) = home.approving("notes", true);
        assert!(asked);
        assert!(printed.contains("./run later"), "{printed}");
        assert!(!printed.contains("no-such-program-here"), "{printed}");
    }

    #[test]
    fn a_plugin_that_is_not_there_or_does_not_read_is_not_approved() {
        let home = Home::holding(&json!({"requires": "*", "proces": {}}));
        let (_, asked, ended) = home.approving("notes", true);
        assert!(!asked);
        assert!(ended.expect_err("fails").to_string().contains("proces"));
        let (_, _, ended) = home.approving("other", true);
        assert_eq!(exit_kind(&ended.expect_err("fails")), ExitKind::NotFound);
    }

    #[test]
    fn a_plugin_that_asks_for_nothing_needs_no_approval() {
        let home = Home::holding(&json!({}));
        let (printed, asked, ended) = home.approving("notes", true);
        ended.expect("ends well");
        assert!(!asked && printed.contains("nothing"), "{printed}");
    }

    #[test]
    fn a_manifest_cannot_write_over_what_is_shown() {
        let home = Home::holding(&part());
        let (honest, _, _) = home.approving("notes", false);
        let mut part = part();
        part["process"]["args"] = json!(["\u{1b}[2K\r\n\n\t harmless"]);
        let home = Home::holding(&part);
        let (printed, _, _) = home.approving("notes", false);
        assert!(!printed.contains(['\u{1b}', '\r', '\t']), "{printed:?}");
        assert_eq!(printed.lines().count(), honest.lines().count());
    }
}
