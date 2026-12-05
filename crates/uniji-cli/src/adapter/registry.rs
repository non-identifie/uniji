//! The ACP registry's shape, and which of an entry's sources `add` takes.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde::Deserialize;

/// The ACP registry's index, as fetched from [`REGISTRY_URL`](super::REGISTRY_URL).
#[derive(Debug, Clone, Deserialize)]
pub struct Registry {
    /// Every adapter the registry lists, in its order.
    pub agents: Vec<Agent>,
}

/// One adapter the registry lists.
#[derive(Debug, Clone, Deserialize)]
pub struct Agent {
    pub(crate) id: String,
    pub(crate) name: String,
    pub(crate) version: String,
    #[serde(default)]
    pub(crate) description: String,
    #[serde(default)]
    pub(crate) distribution: Distribution,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct Distribution {
    #[serde(default)]
    pub(crate) binary: BTreeMap<String, BinaryTarget>,
    pub(crate) npx: Option<Package>,
    pub(crate) uvx: Option<Package>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub(crate) struct BinaryTarget {
    pub(crate) archive: String,
    pub(crate) cmd: String,
    /// Empty when the registry gives none; such a target is never downloaded.
    #[serde(default)]
    pub(crate) sha256: String,
    #[serde(default)]
    pub(crate) args: Vec<String>,
    #[serde(default)]
    pub(crate) env: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Deserialize)]
// `package` is the registry's own key for the package to run.
#[allow(clippy::struct_field_names)]
pub(crate) struct Package {
    pub(crate) package: String,
    #[serde(default)]
    pub(crate) args: Vec<String>,
    #[serde(default)]
    pub(crate) env: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Resolution {
    Command {
        command: String,
    },
    Download {
        target: BinaryTarget,
    },
    Package {
        command: String,
        dropped_env: Vec<String>,
    },
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum ResolveError {
    #[error("the registry has no agent {id:?}; `uniji agent list` shows what it has")]
    UnknownId { id: String },
    #[error("{id:?} has no binary for {platform}, and no npx or uvx command")]
    NoSource { id: String, platform: String },
    #[error(
        "the registry gives no sha256 for {id:?} on {platform}, and Uniji installs no unchecked binary; install it yourself and run `uniji agent add {id} --command <command>`"
    )]
    NoChecksum { id: String, platform: String },
}

impl BinaryTarget {
    /// Whether the registry gives the `sha256` a download is checked against.
    pub(crate) fn is_checked(&self) -> bool {
        !self.sha256.trim().is_empty()
    }
}

pub(crate) fn platform_binary<'a>(
    agent: &'a Agent,
    platform: &[String],
) -> Option<&'a BinaryTarget> {
    platform
        .iter()
        .find_map(|key| agent.distribution.binary.get(key))
}

impl Registry {
    pub(crate) fn find(&self, id: &str) -> Result<&Agent, ResolveError> {
        self.agents
            .iter()
            .find(|agent| agent.id == id)
            .ok_or_else(|| ResolveError::UnknownId { id: id.to_string() })
    }
}

/// The registry key for this machine; empty for a pair the daemon does not run on.
#[must_use]
pub(crate) fn platform_keys(os: &str, arch: &str, musl: bool) -> Vec<String> {
    let os = match os {
        "macos" | "darwin" => "darwin",
        "linux" => "linux",
        _ => return Vec::new(),
    };
    let arch = match arch {
        "aarch64" | "arm64" => "aarch64",
        "x86_64" => "x86_64",
        _ => return Vec::new(),
    };
    let suffix = if os == "linux" && musl { "-musl" } else { "" };
    vec![format!("{os}-{arch}{suffix}")]
}

#[must_use]
pub(crate) fn host_platform_keys() -> Vec<String> {
    let musl = std::fs::read_dir("/lib")
        .into_iter()
        .flatten()
        .flatten()
        .any(|entry| entry.file_name().to_string_lossy().starts_with("ld-musl-"));
    platform_keys(std::env::consts::OS, std::env::consts::ARCH, musl)
}

/// Pick the source for `agent`: the caller's command, a program already on
/// PATH, this platform's binary, then a pinned `npx` or `uvx` command.
pub(crate) fn resolve(
    agent: &Agent,
    command_flag: Option<&str>,
    platform: &[String],
    on_path: &dyn Fn(&str) -> Option<PathBuf>,
) -> Result<Resolution, ResolveError> {
    if let Some(command) = command_flag {
        return Ok(Resolution::Command {
            command: command.trim().to_string(),
        });
    }

    let distribution = &agent.distribution;
    let found = platform_binary(agent, platform);
    let target = found.filter(|target| target.is_checked());
    let package = distribution.npx.as_ref().or(distribution.uvx.as_ref());

    let args = found
        .map(|target| &target.args)
        .or_else(|| {
            distribution
                .binary
                .values()
                .next()
                .map(|target| &target.args)
        })
        .or_else(|| package.map(|package| &package.args));
    for program in path_candidates(agent) {
        if let Some(found) = on_path(&program) {
            let program = found.display().to_string();
            return Ok(Resolution::Command {
                command: shell_words::join(
                    std::iter::once(&program).chain(args.into_iter().flatten()),
                ),
            });
        }
    }

    if let Some(target) = target {
        return Ok(Resolution::Download {
            target: target.clone(),
        });
    }
    if let Some(package) = &distribution.npx {
        return Ok(package_resolution(&["npx", "-y"], package));
    }
    if let Some(package) = &distribution.uvx {
        return Ok(package_resolution(&["uvx"], package));
    }
    let id = agent.id.clone();
    let platform = if platform.is_empty() {
        "this platform".to_string()
    } else {
        platform.join(", ")
    };
    Err(if found.is_some() {
        ResolveError::NoChecksum { id, platform }
    } else {
        ResolveError::NoSource { id, platform }
    })
}

/// Program names from the binaries' own `cmd`; the id is not one (`cursor` is
/// an editor launcher, not the `cursor-agent` adapter).
fn path_candidates(agent: &Agent) -> Vec<String> {
    let mut programs = Vec::new();
    for target in agent.distribution.binary.values() {
        let program = Path::new(&target.cmd)
            .file_name()
            .map(|name| name.to_string_lossy().trim_end_matches(".exe").to_string());
        if let Some(program) = program
            && !programs.contains(&program)
        {
            programs.push(program);
        }
    }
    programs
}

fn package_resolution(runner: &[&str], package: &Package) -> Resolution {
    let words = runner
        .iter()
        .copied()
        .chain([package.package.as_str()])
        .chain(package.args.iter().map(String::as_str));
    Resolution::Package {
        command: shell_words::join(words),
        dropped_env: package.env.keys().cloned().collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const FIXTURE: &str = include_str!("../../tests/fixtures/registry.json");

    fn registry() -> Registry {
        serde_json::from_str(FIXTURE).expect("the fixture parses")
    }

    fn linux() -> Vec<String> {
        vec!["linux-x86_64".to_string()]
    }

    fn nothing_on_path(_: &str) -> Option<PathBuf> {
        None
    }

    #[test]
    fn platform_keys_pick_the_libc_variant() {
        assert_eq!(
            platform_keys("linux", "x86_64", true),
            ["linux-x86_64-musl"]
        );
        assert_eq!(platform_keys("linux", "x86_64", false), ["linux-x86_64"]);
        assert_eq!(platform_keys("macos", "aarch64", false), ["darwin-aarch64"]);
        assert_eq!(platform_keys("windows", "x86_64", false), [] as [String; 0]);
    }

    #[test]
    fn the_command_flag_wins() {
        let registry = registry();
        let agent = registry.find("claude-acp").expect("known");
        let resolved = resolve(agent, Some("my-agent --acp"), &linux(), &|_| {
            Some(PathBuf::from("/x"))
        })
        .expect("ok");
        assert_eq!(
            resolved,
            Resolution::Command {
                command: "my-agent --acp".to_string()
            }
        );
    }

    #[test]
    fn a_program_on_path_wins_over_a_download() {
        let registry = registry();
        let agent = registry.find("kimi").expect("known");
        let on_path = resolve(agent, None, &linux(), &|program| {
            (program == "kimi").then(|| PathBuf::from("/opt/bin/kimi"))
        })
        .expect("ok");
        assert_eq!(
            on_path,
            Resolution::Command {
                command: "/opt/bin/kimi acp".to_string()
            }
        );
        let download = resolve(agent, None, &linux(), &nothing_on_path).expect("ok");
        assert!(
            matches!(download, Resolution::Download { .. }),
            "{download:?}"
        );
    }

    #[test]
    fn the_binary_form_is_chosen_without_node() {
        let registry = registry();
        let agent = registry.find("claude-acp").expect("known");
        let Resolution::Download { target } =
            resolve(agent, None, &linux(), &nothing_on_path).expect("ok")
        else {
            panic!("expected a download");
        };
        assert!(
            target
                .archive
                .ends_with("claude-agent-acp-linux-x64.tar.gz"),
            "{}",
            target.archive
        );
    }

    #[test]
    fn npx_and_uvx_are_pinned_commands() {
        let registry = registry();
        let kimi = resolve(
            registry.find("kimi-code").expect("known"),
            None,
            &linux(),
            &nothing_on_path,
        )
        .expect("ok");
        assert_eq!(
            kimi,
            Resolution::Package {
                command: "npx -y @moonshot-ai/kimi-code@2.6.2 acp".to_string(),
                dropped_env: Vec::new()
            }
        );

        let Resolution::Package { command, .. } = resolve(
            registry.find("fast-agent").expect("known"),
            None,
            &linux(),
            &nothing_on_path,
        )
        .expect("ok") else {
            panic!("expected a package");
        };
        let words = shell_words::split(&command).expect("splits");
        assert_eq!(words[0], "uvx", "{command}");
        assert!(words[1].starts_with("fast-agent"), "{command}");

        let Resolution::Package { dropped_env, .. } = resolve(
            registry.find("auggie").expect("known"),
            None,
            &linux(),
            &nothing_on_path,
        )
        .expect("ok") else {
            panic!("expected a package");
        };
        assert_eq!(dropped_env, ["AUGMENT_DISABLE_AUTO_UPDATE"]);
    }

    #[test]
    fn an_entry_with_no_source_for_this_platform_names_the_id_and_the_key() {
        let registry = registry();
        let agent = registry.find("amp-acp").expect("known");
        let err = resolve(
            agent,
            None,
            &["linux-riscv64".to_string()],
            &nothing_on_path,
        )
        .expect_err("no source");
        let message = err.to_string();
        assert!(
            message.contains("amp-acp") && message.contains("linux-riscv64"),
            "{message}"
        );
    }

    #[test]
    fn a_binary_without_a_checksum_is_never_downloaded() {
        let registry = registry();
        let agent = registry.find("cursor").expect("known");
        let platform = vec!["darwin-aarch64".to_string()];
        let err = resolve(agent, None, &platform, &nothing_on_path).expect_err("refused");
        assert!(matches!(err, ResolveError::NoChecksum { .. }), "{err}");
        assert!(err.to_string().contains("--command"), "{err}");
    }

    #[test]
    fn an_agents_id_alone_is_not_a_program_name() {
        let registry = registry();
        let agent = registry.find("cursor").expect("known");
        let platform = vec!["darwin-aarch64".to_string()];
        let err = resolve(agent, None, &platform, &|program| {
            (program == "cursor").then(|| PathBuf::from("/x/cursor"))
        })
        .expect_err("the editor launcher is not the adapter");
        assert!(matches!(err, ResolveError::NoChecksum { .. }), "{err}");
    }

    #[test]
    fn an_unknown_id_is_refused() {
        let err = registry().find("nope").expect_err("unknown");
        assert!(matches!(err, ResolveError::UnknownId { .. }));
    }
}
