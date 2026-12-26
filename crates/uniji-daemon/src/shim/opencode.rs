//! `OpenCode`'s side of the shim: the plugin it loads from its configuration directory, which runs
//! `uniji hook` on the events it hooks, and what the two say to each other
//! (<https://opencode.ai/docs/plugins>).

use std::path::{Path, PathBuf};

use serde_json::{Map, Value};
use uniji_config::{
    FileModifyInput, FileModifyResult, FileOperation, FileReadInput, FileReadResult, HookInput,
    McpInput, ProfileContent, ShellInput, ShellResult, ToolHookInput, ToolProfile, WebSearchItem,
    WebSearchResult,
};
use uniji_protocol::daemon::{HookAnswer, HookDecision};

use super::format::{
    self, AFTER, BEFORE, PROMPT, START, absolute, mcp_result, patched, refused_for_approval,
    refused_with_input, text, web_fetch, web_search,
};
use super::{Agent, Machine, OnCalls, ShimFile};

const PLUGIN: &str = include_str!("opencode.js");
/// How the plugin's text begins, whichever `uniji` wrote it.
const OURS: &str = "// Uniji's hook for OpenCode";
/// The program the plugin's text names until an install names its own.
const PROGRAM: &str = r#""/path/to/uniji""#;
/// What comes before that name.
const NAMES: &str = "const uniji = ";
/// How the plugin takes the events on each side of a call.
const EVENTS: [&str; 2] = [r#"hook("execute.before""#, r#"hook("execute.after""#];

/// `OpenCode`'s configuration directory.
pub(super) fn directory(machine: &Machine<'_>) -> PathBuf {
    let config = machine.directory("XDG_CONFIG_HOME", ".config");
    let named = (machine.var)("OPENCODE_CONFIG_DIR").filter(|dir| !dir.is_empty());
    named.map_or_else(|| config.join("opencode"), PathBuf::from)
}

pub(super) fn plugin(machine: &Machine<'_>) -> ShimFile {
    let uniji = machine.uniji.to_string_lossy().into_owned();
    let written = PLUGIN.replacen(PROGRAM, &Value::from(uniji.as_str()).to_string(), 1);
    ShimFile {
        path: directory(machine).join("plugins/uniji.js"),
        entry: format!(
            "`{uniji} hook <event> --agent opencode` on {}",
            [BEFORE, AFTER, PROMPT, START].join(", ")
        ),
        is_approval: false,
        with: Box::new(move |held| {
            if held.trim().is_empty() || is_ours(held) {
                Ok(written.clone())
            } else {
                Err("it is a plugin Uniji did not write".to_string())
            }
        }),
        without: Box::new(|held| {
            Ok(if is_ours(held) {
                String::new()
            } else {
                held.to_string()
            })
        }),
        on_calls: Box::new(|held| Ok(on_calls(held))),
    }
}

fn on_calls(held: &str) -> Option<OnCalls> {
    let named = held.lines().find_map(|line| line.strip_prefix(NAMES))?;
    let program = serde_json::from_str(named)
        .ok()
        .filter(|_| is_ours(held) && EVENTS.iter().all(|event| held.contains(event)))?;
    Some(OnCalls {
        programs: vec![program],
        commands: Vec::new(),
    })
}

/// What has `OpenCode` drop the plugin once it found it: the last of the `plugins` entries that
/// name it, from the global configuration down to the session's own.
/// `OpenCode` 2.5.1, `packages/core/src/config/plugin/source.ts`.
pub(super) fn switched_off(machine: &Machine<'_>, cwd: Option<&Path>) -> Option<String> {
    let within = |dir: &Path| ["opencode.json", "opencode.jsonc"].map(|name| dir.join(name));
    let mut paths = within(&directory(machine)).to_vec();
    paths.extend((machine.var)("OPENCODE_CONFIG").map(PathBuf::from));
    let mut dirs: Vec<&Path> = cwd.into_iter().flat_map(Path::ancestors).collect();
    dirs.reverse();
    paths.extend(dirs.iter().flat_map(|dir| within(dir)));
    paths.extend(dirs.iter().flat_map(|dir| within(&dir.join(".opencode"))));
    let files = paths.into_iter().filter_map(|path| {
        let text = std::fs::read_to_string(&path).ok()?;
        Some((path.display().to_string(), text))
    });
    let given = (machine.var)("OPENCODE_CONFIG_CONTENT")
        .map(|text| ("`OPENCODE_CONFIG_CONTENT`".to_string(), text));
    let mut off = None;
    for (by, text) in files.chain(given) {
        let set: Value = serde_json::from_str(&without_comments(&text)).unwrap_or_default();
        for entry in set["plugins"].as_array().into_iter().flatten() {
            match entry.as_str() {
                Some("-uniji" | "-*") => off = Some(format!("{by} turns the plugin `uniji` off")),
                Some("uniji" | "*") => off = None,
                _ => {}
            }
        }
    }
    off
}

/// JSON with comments and trailing commas, as plain JSON.
fn without_comments(text: &str) -> String {
    let mut kept = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(next) = rest.chars().next() {
        let taken = if next == '"' {
            let mut is_escaped = false;
            let end = rest[1..].find(|at| {
                let closes = at == '"' && !is_escaped;
                is_escaped = at == '\\' && !is_escaped;
                closes
            });
            end.map_or(rest.len(), |end| end + 2)
        } else if rest.starts_with("//") {
            rest = rest.find('\n').map_or("", |end| &rest[end..]);
            continue;
        } else if rest.starts_with("/*") {
            rest = rest.find("*/").map_or("", |end| &rest[end + 2..]);
            continue;
        } else {
            next.len_utf8()
        };
        if matches!(next, ']' | '}') {
            let held = kept.trim_end();
            let held = held.strip_suffix(',').unwrap_or(held).len();
            kept.truncate(held);
        }
        kept.push_str(&rest[..taken]);
        rest = &rest[taken..];
    }
    kept
}

fn is_ours(held: &str) -> bool {
    held.starts_with(OURS)
}

pub(super) fn read(event: &str, payload: &Value) -> Result<HookInput, String> {
    format::read(Agent::OpenCode, event, payload, read_call)
}

fn read_call(event: &str, payload: &Value) -> Result<ToolHookInput, String> {
    let mut call = format::call(Agent::OpenCode, payload, profile)?;
    if let Some(input) = mcp(payload) {
        call.tool_profile = Some(ToolProfile::Mcp {
            input,
            result: None,
        });
    }
    match event {
        BEFORE => Ok(ToolHookInput::PreToolUse(call)),
        AFTER => {
            let gave = text(payload, "error").map_or_else(
                || Ok(payload.get("tool_response").cloned().unwrap_or(Value::Null)),
                Err,
            );
            Ok(format::ran(call, &gave, ended))
        }
        other => Err(format!("{other} is not an event the shim carries")),
    }
}

/// The server and tool the plugin found, since `OpenCode`'s own name for the call joins the two
/// with a `_` either may hold.
fn mcp(payload: &Value) -> Option<McpInput> {
    let named = payload.get("mcp")?;
    Some(McpInput {
        server: text(named, "server")?,
        name: text(named, "name")?,
        arguments: payload["tool_input"]
            .as_object()
            .cloned()
            .unwrap_or_default(),
    })
}

/// The portable view of a call, by what the call does.
fn profile(tool: &str, input: &Value, cwd: &str) -> Option<ToolProfile> {
    let path = || Some(absolute(cwd, input.get("path")?.as_str()?));
    let modify = |operations: Vec<FileOperation>| {
        (!operations.is_empty()).then_some(ToolProfile::FileModify {
            input: FileModifyInput { operations },
            result: None,
        })
    };
    Some(match tool {
        "shell" => ToolProfile::Shell {
            input: ShellInput {
                command: text(input, "command")?,
            },
            result: None,
        },
        "read" => ToolProfile::FileRead {
            input: FileReadInput { path: path()? },
            result: None,
        },
        "write" => modify(vec![FileOperation::Write { path: path()? }])?,
        "edit" => modify(vec![FileOperation::Edit { path: path()? }])?,
        "patch" => modify(patched(&text(input, "patchText")?, cwd))?,
        "webfetch" => web_fetch(input)?,
        "websearch" => web_search(input)?,
        _ => return None,
    })
}

/// `profile` with what the call gave, or its error. It has no `result` where the profile cannot
/// say it: a command still running has no exit code, and `OpenCode` gives a fetch no status.
fn ended(profile: ToolProfile, outcome: &Result<Value, String>) -> ToolProfile {
    match profile {
        ToolProfile::Shell { input, .. } => ToolProfile::Shell {
            input,
            result: outcome.as_ref().ok().and_then(|gave| {
                Some(ShellResult {
                    output: text(&gave["output"], "output")?,
                    exit_code: gave["output"]["exitCode"].as_i64()?,
                })
            }),
        },
        ToolProfile::FileRead { input, .. } => ToolProfile::FileRead {
            input,
            result: match outcome {
                Ok(gave) => read_content(&gave["output"]).map(|content| FileReadResult::Read {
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
                error: outcome.as_ref().err().cloned(),
            }),
        },
        ToolProfile::WebSearch { input, .. } => ToolProfile::WebSearch {
            input,
            result: match outcome {
                Ok(gave) => found(&gave["output"]).map(|items| WebSearchResult::Found { items }),
                Err(error) => Some(WebSearchResult::Failed {
                    error: error.clone(),
                }),
            },
        },
        ToolProfile::Mcp { input, .. } => ToolProfile::Mcp {
            input,
            result: Some(mcp_result(
                &outcome.clone().map(|gave| gave["content"].clone()),
            )),
        },
        other => other,
    }
}

fn read_content(output: &Value) -> Option<ProfileContent> {
    match output["type"].as_str()? {
        "text" => Some(ProfileContent::Text {
            text: text(output, "content")?,
        }),
        "media" => {
            let uri = output["uri"].as_str()?;
            let (_, data) = uri.strip_prefix("data:")?.split_once(";base64,")?;
            Some(ProfileContent::Binary {
                media_type: text(output, "mime")?,
                data: data.to_string(),
            })
        }
        _ => None,
    }
}

fn found(output: &Value) -> Option<Vec<WebSearchItem>> {
    let item = |page: &Value| {
        Some(WebSearchItem {
            url: text(page, "url")?,
            title: text(page, "title")?,
            snippet: text(page, "content"),
        })
    };
    Some(output.as_array()?.iter().filter_map(item).collect())
}

/// What the plugin reads: `deny` with the reason, else an `input` to put in place of the call's
/// or the prompt's own, and `context` for the model.
pub(super) fn answer(event: &str, mut answer: HookAnswer, notes: &[String]) -> Option<String> {
    if event == BEFORE {
        if answer.decision == Some(HookDecision::Ask) {
            answer = refused_for_approval(answer, "OpenCode");
        } else if let Some(input) = answer.updated_input.take_if(|input| !input.is_object()) {
            answer = refused_with_input(answer, &input);
        }
    }
    let reason = answer.reason.filter(|reason| !reason.trim().is_empty());
    let refused = matches!(event, BEFORE | PROMPT) && answer.decision == Some(HookDecision::Deny);
    let (denied, told) = match reason {
        reason if refused => (
            Some(reason.unwrap_or_else(|| "a hook refused it and gave no reason".to_string())),
            None,
        ),
        // An allowed call's reason is for nobody; a start's is what the model is to be told.
        reason => (None, reason.filter(|_| matches!(event, START | AFTER))),
    };
    let added = answer.additional_context.into_iter();
    let context: Vec<String> = told
        .into_iter()
        .chain(added)
        .chain(notes.iter().cloned())
        .collect();
    let mut said = Map::new();
    if let Some(reason) = denied {
        let whole: Vec<String> = std::iter::once(reason).chain(context).collect();
        said.insert("deny".into(), whole.join("\n\n").into());
    } else {
        if let Some(input) = answer.updated_input {
            said.insert("input".into(), input);
        }
        if !context.is_empty() {
            said.insert("context".into(), context.join("\n\n").into());
        }
    }
    (!said.is_empty()).then(|| Value::from(said).to_string())
}

#[cfg(test)]
mod tests;
