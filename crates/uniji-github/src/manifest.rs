//! The agent plugin folder the daemon starts the plugin from.

use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use serde_json::{Value, json};

/// The plugin's name, and its folder's.
pub(crate) const NAME: &str = "github";

const PROGRAM: &str = "uniji-github";
const VERSION: &str = env!("CARGO_PKG_VERSION");
const MANIFEST: &str = "plugin.json";
const SKILL: &str = "skills/pull-requests/SKILL.md";
const SKILL_TEXT: &str = include_str!("../plugin/skills/pull-requests/SKILL.md");

fn manifest() -> Value {
    json!({
        "$schema": "https://agent-plugins.org/schemas/1.1.0/plugin.schema.json",
        "name": NAME,
        "version": VERSION,
        "description": "Knows which session owns each pull request, and wakes it when a check \
                        fails, someone comments or it conflicts.",
        "extensions": {"app.uniji": {
            "requires": format!(">={VERSION}"),
            "process": {"command": PROGRAM, "args": ["run"]},
            "hooks": [{
                "event": "PostToolUse", "tool": "shell",
                "command": PROGRAM, "args": ["hook"],
            }],
            "settings": {
                "comment-markers": {
                    "type": "string", "multiple": true, "default": [],
                    "title": "Comment markers",
                    "description": "A comment holding one of these wakes nobody. Each message \
                                    asks the agent to put the first in what it posts.",
                },
                "ignored-statuses": {
                    "type": "string", "multiple": true, "default": [],
                    "title": "Statuses to ignore",
                    "description": "A commit status with one of these names is not read.",
                },
            },
        }},
    })
}

/// Writes the plugin's folder into `plugins`, which may be a link, and returns it.
pub(crate) fn install(plugins: &Path) -> Result<PathBuf> {
    let root = plugins.join(NAME);
    if holds_another(&root.join(MANIFEST))? {
        bail!(
            "{} holds another plugin: move it away first",
            root.display()
        );
    }
    write(&root.join(SKILL), SKILL_TEXT)?;
    write(&root.join(MANIFEST), &format!("{:#}\n", manifest()))?;
    Ok(root)
}

fn holds_another(manifest: &Path) -> Result<bool> {
    let text = match std::fs::read(manifest) {
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(false),
        read => read.with_context(|| format!("reading {}", manifest.display()))?,
    };
    let held: Value = serde_json::from_slice(&text).unwrap_or_default();
    Ok(held["extensions"]["app.uniji"]["process"]["command"] != PROGRAM)
}

/// Renamed into place, since a daemon reads the folder while this writes.
fn write(path: &Path, text: &str) -> Result<()> {
    if let Some(folder) = path.parent() {
        std::fs::create_dir_all(folder)
            .with_context(|| format!("creating {}", folder.display()))?;
    }
    let beside = path.with_extension("new");
    std::fs::write(&beside, text).with_context(|| format!("writing {}", beside.display()))?;
    std::fs::rename(&beside, path).with_context(|| format!("writing {}", path.display()))
}

#[cfg(test)]
mod tests {
    use uniji_daemon::agent_plugins::{AgentPlugins, PluginState, Standing};

    use super::*;

    #[test]
    fn the_daemon_reads_the_folder_and_asks_for_its_process_and_its_hook() {
        let dir = tempfile::tempdir().expect("a directory");
        let folder = dir.path().join("plugins");
        let root = install(&folder).expect("writes");
        assert_eq!(root, folder.join("github"));
        install(&folder).expect("writes again");

        let version = VERSION.parse().expect("a version");
        let plugins = AgentPlugins::at(folder, dir.path().join("data"))
            .of_daemon(dir.path().join("daemon"), version);
        let found = plugins.read();
        assert!(found.problems.is_empty(), "{:?}", found.problems);
        let standing = Standing {
            plugin: &found.installed[0],
            approval: None,
        };
        let listed = standing.listing(None);
        assert_eq!(listed.state, PluginState::WaitingForApproval);
        assert_eq!(listed.unapproved, ["uniji-github run", "uniji-github hook"]);
        let hook = standing.components()[1].hook.clone().expect("a hook");
        assert_eq!(hook.event, uniji_config::HookEvent::PostToolUse);
        assert_eq!(hook.tool, Some(uniji_config::ToolFilter::Shell));
        assert_eq!(
            found.installed[0].data,
            dir.path().join("daemon/plugins/github")
        );
    }

    #[test]
    fn a_linked_folder_is_written_through_and_stays_a_link() {
        let dir = tempfile::tempdir().expect("a directory");
        let kept = dir.path().join("kept elsewhere");
        std::fs::create_dir(&kept).expect("creates");
        let folder = dir.path().join("plugins");
        std::os::unix::fs::symlink(&kept, &folder).expect("links");
        install(&folder).expect("writes");
        assert!(folder.is_symlink());
        let skill = std::fs::read_to_string(kept.join("github").join(SKILL)).expect("a skill");
        assert!(skill.starts_with("---\nname: pull-requests\n"), "{skill}");
    }

    #[test]
    fn another_plugin_in_the_folder_is_left_as_it_is() {
        for held in [
            r#"{"name": "github"}"#,
            "not JSON",
            r#"{"extensions": {"app.uniji": {"process": {"command": "other"}}}}"#,
        ] {
            let dir = tempfile::tempdir().expect("a directory");
            let root = dir.path().join(NAME);
            std::fs::create_dir(&root).expect("creates");
            std::fs::write(root.join(MANIFEST), held).expect("writes");
            let refused = install(dir.path()).expect_err("refuses").to_string();
            assert!(refused.contains("holds another plugin"), "{refused}");
            let left = std::fs::read_to_string(root.join(MANIFEST)).expect("reads");
            assert_eq!(left, held);
            assert!(!root.join("skills").exists());
        }
    }
}
