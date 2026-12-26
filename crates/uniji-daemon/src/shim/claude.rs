//! Claude Code's side of the shim: its settings file, its hook payloads and its answers
//! (<https://code.claude.com/docs/en/hooks>).

use std::path::Path;

use serde_json::Value;
use uniji_config::{
    FileModifyInput, FileModifyResult, FileOperation, FileReadInput, FileReadResult, HookInput,
    ProfileContent, ShellInput, ShellResult, TextContent, ToolHookInput, ToolProfile,
    WebFetchResult, WebSearchItem, WebSearchResult,
};

use super::format::{
    self, AFTER, BEFORE, Entries, PROMPT, START, mcp_result, text, web_fetch, web_search,
};
use super::{Agent, Machine, ShimFile};

/// Raised in place of `PostToolUse` when the tool failed, a command's non-zero exit included.
const FAILED: &str = "PostToolUseFailure";

const ENTRIES: Entries = Entries {
    agent: Agent::Claude,
    events: &[BEFORE, AFTER, FAILED, PROMPT, START],
    by_place: false,
};

pub(super) fn settings(machine: &Machine<'_>) -> ShimFile {
    let dir = machine.directory("CLAUDE_CONFIG_DIR", ".claude");
    ENTRIES.file(dir.join("settings.json"), machine.uniji)
}

/// Where an administrator's settings are, which stand above every other.
const MANAGED: &str = if cfg!(target_os = "macos") {
    "/Library/Application Support/ClaudeCode"
} else {
    "/etc/claude-code"
};

/// What has Claude Code run no hook of the settings file an install writes, where `options` are
/// the ones claude-agent-acp is given for a session in `cwd`.
/// <https://code.claude.com/docs/en/settings#settings-precedence>
pub(super) fn switched_off(
    machine: &Machine<'_>,
    options: &Value,
    cwd: Option<&Path>,
) -> Option<String> {
    let extra = &options["extraArgs"];
    for (variable, flag) in [
        ("CLAUDE_CODE_SIMPLE", "bare"),
        ("CLAUDE_CODE_SAFE_MODE", "safe-mode"),
    ] {
        if (machine.var)(variable).is_some_and(|set| format::is_on(&set)) {
            return Some(format!("`{variable}` is set"));
        }
        if extra.get(flag).is_some_and(|given| given != false) {
            return Some(format!("`extraArgs` in `session-meta` has `{flag}`"));
        }
    }
    let sources: Option<Vec<&str>> = match &options["settingSources"] {
        Value::Array(sources) => Some(sources.iter().filter_map(Value::as_str).collect()),
        _ => extra["setting-sources"]
            .as_str()
            .map(|sources| sources.split(',').map(str::trim).collect()),
    };
    let reads = |source| {
        sources
            .as_ref()
            .is_none_or(|sources| sources.contains(&source))
    };
    if !reads("user") {
        return Some("the setting sources in `session-meta` leave `user` out".to_string());
    }

    let managed = managed(Path::new(MANAGED));
    let only = managed
        .iter()
        .find(|(_, set)| set["allowManagedHooksOnly"] == true);
    if let Some((path, _)) = only {
        return Some(format!("{path} allows managed hooks only"));
    }
    let given = [&options["settings"], &extra["settings"]]
        .into_iter()
        .filter_map(|given| match given {
            Value::String(text) => serde_json::from_str(text)
                .ok()
                .or_else(|| parsed(&cwd.unwrap_or(Path::new("")).join(text))),
            given => Some(given.clone()),
        })
        .map(|set| ("`settings` in `session-meta`".to_string(), set));
    let project = [
        ("local", "settings.local.json"),
        ("project", "settings.json"),
    ]
    .into_iter()
    .filter(|(source, _)| reads(source))
    .filter_map(|(_, name)| Some(cwd?.join(".claude").join(name)));
    let files = project
        .chain([settings(machine).path])
        .filter_map(|path| Some((path.display().to_string(), parsed(&path)?)));
    let (by, off) = managed
        .iter()
        .cloned()
        .chain(given)
        .chain(files)
        .find_map(|(by, set)| Some((by, set["disableAllHooks"].as_bool()?)))?;
    off.then(|| format!("`disableAllHooks` is on in {by}"))
}

fn parsed(path: &Path) -> Option<Value> {
    serde_json::from_str(&std::fs::read_to_string(path).ok()?).ok()
}

/// The administrator's files, the one that wins first.
fn managed(dir: &Path) -> Vec<(String, Value)> {
    let dropped = std::fs::read_dir(dir.join("managed-settings.d"));
    let mut paths: Vec<_> = dropped
        .into_iter()
        .flatten()
        .filter_map(|entry| Some(entry.ok()?.path()))
        .filter(|path| path.extension().is_some_and(|kind| kind == "json"))
        .collect();
    paths.sort();
    paths.insert(0, dir.join("managed-settings.json"));
    let read = paths.into_iter().rev();
    read.filter_map(|path| Some((path.display().to_string(), parsed(&path)?)))
        .collect()
}

pub(super) fn read(event: &str, payload: &Value) -> Result<HookInput, String> {
    format::read(Agent::Claude, event, payload, read_call)
}

fn read_call(event: &str, payload: &Value) -> Result<ToolHookInput, String> {
    let call = format::call(Agent::Claude, payload, profile)?;
    let gave = match event {
        BEFORE => return Ok(ToolHookInput::PreToolUse(call)),
        AFTER => Ok(payload.get("tool_response").cloned().unwrap_or(Value::Null)),
        FAILED => Err(text(payload, "error").unwrap_or_default()),
        other => return Err(format!("{other} is not an event the shim carries")),
    };
    Ok(format::ran(call, &gave, ended))
}

/// The portable view of a call, by what the call does. `Monitor` runs a command as `Bash`
/// does, so a guard on shell commands sees it.
fn profile(tool: &str, input: &Value, cwd: &str) -> Option<ToolProfile> {
    let path = |key: &str| {
        let path = Path::new(cwd).join(input.get(key)?.as_str()?);
        Some(path.to_string_lossy().into_owned())
    };
    let modify = |operation| ToolProfile::FileModify {
        input: FileModifyInput {
            operations: vec![operation],
        },
        result: None,
    };
    Some(match tool {
        "Bash" | "PowerShell" | "Monitor" => ToolProfile::Shell {
            input: ShellInput {
                command: text(input, "command")?,
            },
            result: None,
        },
        "Read" => ToolProfile::FileRead {
            input: FileReadInput {
                path: path("file_path")?,
            },
            result: None,
        },
        "Edit" => modify(FileOperation::Edit {
            path: path("file_path")?,
        }),
        "NotebookEdit" => modify(FileOperation::Edit {
            path: path("notebook_path")?,
        }),
        "Write" => modify(FileOperation::Write {
            path: path("file_path")?,
        }),
        "WebFetch" => web_fetch(input)?,
        "WebSearch" => web_search(input)?,
        _ => return None,
    })
}

/// `profile` with what the call gave, or its error. It has no `result` where the profile cannot
/// say it: a command still running has no exit code, and a failed fetch no status.
fn ended(profile: ToolProfile, outcome: &Result<Value, String>) -> ToolProfile {
    match profile {
        ToolProfile::Shell { input, .. } => ToolProfile::Shell {
            input,
            result: match outcome {
                Ok(gave) => shell_result(gave),
                Err(error) => failed_shell(error),
            },
        },
        ToolProfile::FileRead { input, .. } => ToolProfile::FileRead {
            input,
            result: match outcome {
                Ok(gave) => read_content(gave).map(|content| FileReadResult::Read {
                    content: vec![content],
                }),
                Err(error) => Some(FileReadResult::Failed {
                    error: error.clone(),
                }),
            },
        },
        ToolProfile::FileModify { input, .. } => ToolProfile::FileModify {
            input,
            result: Some(FileModifyResult {
                error: match outcome {
                    Ok(gave) => text(gave, "error").filter(|error| !error.is_empty()),
                    Err(error) => Some(error.clone()),
                },
            }),
        },
        ToolProfile::WebFetch { input, .. } => ToolProfile::WebFetch {
            input,
            result: outcome.as_ref().ok().and_then(fetched),
        },
        ToolProfile::WebSearch { input, .. } => ToolProfile::WebSearch {
            input,
            result: match outcome {
                Ok(gave) => found(gave).map(|items| WebSearchResult::Found { items }),
                Err(error) => Some(WebSearchResult::Failed {
                    error: error.clone(),
                }),
            },
        },
        ToolProfile::Mcp { input, .. } => ToolProfile::Mcp {
            input,
            result: Some(mcp_result(outcome)),
        },
        other => other,
    }
}

fn fetched(gave: &Value) -> Option<WebFetchResult> {
    let status_code = u16::try_from(gave.get("code")?.as_u64()?).ok()?;
    (100..=599)
        .contains(&status_code)
        .then_some(WebFetchResult {
            status_code,
            content: vec![TextContent::Text {
                text: text(gave, "result")?,
            }],
        })
}

fn shell_result(gave: &Value) -> Option<ShellResult> {
    let stdout = text(gave, "stdout")?;
    if gave.get("backgroundTaskId").is_some() || gave["interrupted"] == true {
        return None;
    }
    let stderr = text(gave, "stderr").unwrap_or_default();
    let between = if stdout.is_empty() || stderr.is_empty() || stdout.ends_with('\n') {
        ""
    } else {
        "\n"
    };
    // Claude Code names a grep, find, diff or test that exits 1 and is no failure, without the code.
    let exit_code = i64::from(gave.get("returnCodeInterpretation").is_some());
    Some(ShellResult {
        output: format!("{stdout}{between}{stderr}"),
        exit_code,
    })
}

/// Reads `Exit code 3\n<output>`, the shape a failed command's error takes.
fn failed_shell(error: &str) -> Option<ShellResult> {
    let (code, output) = error
        .strip_prefix("Exit code ")
        .map(|rest| rest.split_once('\n').unwrap_or((rest, "")))?;
    Some(ShellResult {
        output: output.to_string(),
        exit_code: code.trim().parse().ok()?,
    })
}

fn read_content(gave: &Value) -> Option<ProfileContent> {
    let file = &gave["file"];
    let binary = |media_type: String| {
        Some(ProfileContent::Binary {
            media_type,
            data: text(file, "base64")?,
        })
    };
    match gave["type"].as_str()? {
        "text" => Some(ProfileContent::Text {
            text: text(file, "content")?,
        }),
        "image" => binary(text(file, "type")?),
        "pdf" => binary("application/pdf".to_string()),
        _ => None,
    }
}

fn found(gave: &Value) -> Option<Vec<WebSearchItem>> {
    let results = gave.get("results")?.as_array()?;
    let hits = results
        .iter()
        .filter_map(|result| result.get("content")?.as_array())
        .flatten();
    Some(
        hits.filter_map(|hit| {
            Some(WebSearchItem {
                url: text(hit, "url")?,
                title: text(hit, "title")?,
                snippet: text(hit, "snippet"),
            })
        })
        .collect(),
    )
}

#[cfg(test)]
mod tests;
