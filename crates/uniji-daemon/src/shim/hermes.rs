//! Hermes' side of the shim: the `hooks` of its `config.yaml`, the allowlist it runs one by, its
//! hook payloads and its answers
//! (<https://hermesagent.com/docs/user-guide/features/hooks>).

use std::path::{Path, PathBuf};
use std::sync::LazyLock;
use std::time::Duration;

use regex::Regex;
use serde_json::{Map, Value, json};
use uniji_config::{
    FileModifyInput, FileModifyResult, FileOperation, FileReadInput, FileReadResult, HookInput,
    PromptInput, RaisedEnvelope, SessionStartInput, ShellInput, ShellResult, StartSource, ToolCall,
    ToolCallEnded, ToolHookInput, ToolProfile, WebFetchInput, WebSearchItem, WebSearchResult,
};
use uniji_protocol::daemon::{HookAnswer, HookDecision};

use super::format::{
    self, Entries, mcp, mcp_result, needed, prompt_refusal, refused_with_input, text, web_search,
};
use super::yaml::{self, Entry, Node};
use super::{Agent, Held, Machine, OnCalls, ShimError, ShimFile, Written};

const CALL: &str = "pre_tool_call";
const ENDED: &str = "post_tool_call";
const PROMPT: &str = "pre_llm_call";
const START: &str = "on_session_start";

const ENTRIES: Entries = Entries {
    agent: Agent::Hermes,
    events: &[CALL, ENDED, START, PROMPT],
    by_place: false,
};

/// The most Hermes gives a hook, whatever its entry asks for.
const TIMEOUT_SECONDS: u32 = 300;

/// What Hermes waits for a hook in a turn unless `plugins.hook_callback_timeout` says otherwise,
/// after which it goes on without the answer of one on a prompt.
const CALLBACK_SECONDS: f64 = 30.0;

/// What the shim takes beside the hooks: its own start, and greeting a daemon.
const MARGIN_SECONDS: f64 = 5.0;

fn home_of(home: &Path, var: &dyn Fn(&str) -> Option<String>) -> PathBuf {
    let named = var("HERMES_HOME").filter(|dir| !dir.is_empty());
    named.map_or_else(|| home.join(".hermes"), PathBuf::from)
}

pub(super) fn answers_within(home: &Path, var: &dyn Fn(&str) -> Option<String>) -> Duration {
    let config = std::fs::read_to_string(home_of(home, var).join("config.yaml"));
    let set = yaml::scalar(
        &config.unwrap_or_default(),
        &["plugins", "hook_callback_timeout"],
    )
    .and_then(|text| text.parse::<f64>().ok())
    .filter(|seconds| seconds.is_finite() && *seconds >= 0.0)
    .unwrap_or(CALLBACK_SECONDS);
    let most = f64::from(TIMEOUT_SECONDS);
    // Zero has Hermes wait for as long as the hook's own entry says.
    let given = if set == 0.0 { most } else { set.min(most) };
    Duration::from_secs_f64((given - MARGIN_SECONDS).max(given / 2.0))
}

/// The allowlist first: one that cannot be read leaves the hook uninstalled rather than
/// installed and never run.
pub(super) fn files(machine: &Machine<'_>) -> Vec<ShimFile> {
    let home = home_of(machine.home, machine.var);
    let uniji = machine.uniji.to_path_buf();
    vec![
        allowlist(machine),
        ShimFile {
            path: home.join("config.yaml"),
            entry: format!(
                "`{} hook <event> --agent hermes` on {CALL}, {ENDED}, {PROMPT}",
                uniji.display()
            ),
            is_approval: false,
            with: Box::new(move |text| with(text, &uniji)),
            without: Box::new(|text| yaml::without(text, &is_ours)),
            on_calls: Box::new(on_calls),
        },
    ]
}

fn allowlist(machine: &Machine<'_>) -> ShimFile {
    let uniji = machine.uniji.to_path_buf();
    ShimFile {
        path: home_of(machine.home, machine.var).join("shell-hooks-allowlist.json"),
        entry: "Hermes' approval of Uniji's hook".to_string(),
        is_approval: true,
        with: Box::new(move |text| approved(text, &uniji)),
        without: Box::new(|text| unapproved(text, &[])),
        on_calls: Box::new(|_| Ok(None)),
    }
}

/// Takes out the approvals of a `uniji` installed before, once no entry names it.
pub(super) fn drop_stale_approvals(machine: &Machine<'_>) -> Result<Written, ShimError> {
    let wanted: Vec<_> = commands(machine.uniji).collect();
    allowlist(machine).rewritten(&|text| unapproved(text, &wanted))
}

/// Hermes ignores what `on_session_start` answers, so a start goes on the first prompt, whose
/// hooks can hand the model text.
fn hermes_event(event: &'static str) -> &'static str {
    if event == START { PROMPT } else { event }
}

/// Each command with the event of Hermes' it is on. Hermes runs one with no shell.
fn commands(uniji: &Path) -> impl Iterator<Item = (&'static str, String)> {
    ENTRIES.events.iter().map(move |event| {
        let command = ENTRIES.command(uniji, event);
        let command = shell_words::join(["/bin/sh", "-c", &command]);
        (hermes_event(event), command)
    })
}

/// The command an entry has the shell run, as an install writes it, else the entry's own.
fn inner(command: &str) -> String {
    match shell_words::split(command).unwrap_or_default().as_slice() {
        [shell, flag, inner] if shell == "/bin/sh" && flag == "-c" => inner.clone(),
        _ => command.to_string(),
    }
}

fn is_our_command(command: &str) -> bool {
    ENTRIES.is_ours(&json!({"command": inner(command)}))
}

/// The hook on every tool call. A matcher a person added leaves calls out.
fn on_calls(file: &str) -> Held {
    let held = yaml::installed(file, &is_ours)?;
    let on = |event| {
        held.iter()
            .filter(|(on, entry)| on == event && entry.get("matcher").is_none())
            .find_map(|(_, entry)| {
                let command = entry.get("command")?.text()?;
                let (program, _) = ENTRIES.raising(event, &inner(command))?;
                Some((program, command.to_string()))
            })
    };
    Ok(OnCalls::of([on(CALL), on(ENDED)]))
}

/// The home of the profile `hermes` takes: the one its command names, else `HERMES_HOME` where
/// that is a profile's, else the one `hermes profile use` left in `HERMES_HOME` or `~/.hermes`.
pub(super) fn profile_home(
    home: &Path,
    var: &dyn Fn(&str) -> Option<String>,
    words: &[String],
) -> Option<PathBuf> {
    let root = home_of(home, var);
    let is_profile = root.parent().is_some_and(|dir| dir.ends_with("profiles"));
    let flag = words.iter().enumerate().find_map(|(at, word)| {
        word.strip_prefix("--profile=").or_else(|| {
            let named = word == "-p" || word == "--profile";
            named.then(|| words.get(at + 1).map(String::as_str))?
        })
    });
    let root = match root.ancestors().nth(2) {
        Some(above) if is_profile && flag.is_some() => above.to_path_buf(),
        _ if is_profile => return Some(root),
        _ => root,
    };
    let name = flag
        .map(str::to_string)
        .or_else(|| std::fs::read_to_string(root.join("active_profile")).ok())?;
    let name = name.trim_start_matches('\u{feff}').trim().to_lowercase();
    Some(match name.as_str() {
        "" | "default" => root,
        name => root.join("profiles").join(name),
    })
}

/// Whether Hermes runs these commands around a call: each is approved, or it approves any hook.
pub(super) fn approves(
    machine: &Machine<'_>,
    words: &[String],
    commands: &[String],
) -> Result<bool, ShimError> {
    let config = home_of(machine.home, machine.var).join("config.yaml");
    let set = || {
        yaml::scalar(
            &std::fs::read_to_string(config).ok()?,
            &["hooks_auto_accept"],
        )
    };
    let is_on = |set: String| matches!(&*set.to_lowercase(), "1" | "true" | "yes" | "on");
    if words.iter().any(|word| word == "--accept-hooks")
        || (machine.var)("HERMES_ACCEPT_HOOKS").is_some_and(is_on)
        || set().is_some_and(is_on)
    {
        return Ok(true);
    }
    let file = allowlist(machine);
    let held = file.edited(&file.read()?, &|text| {
        approvals(&mut format::parse(text)?).cloned()
    })?;
    let mut pairs = [CALL, ENDED].into_iter().zip(commands.iter().cloned());
    Ok(pairs.all(|pair| held.iter().any(|approval| is_pair(approval, &pair))))
}

/// What has Hermes read no configuration at all.
pub(super) fn switched_off(machine: &Machine<'_>, words: &[String]) -> Option<String> {
    let named = ["HERMES_IGNORE_USER_CONFIG", "HERMES_SAFE_MODE"]
        .into_iter()
        .find(|name| (machine.var)(name).is_some_and(|set| format::is_on(&set)))
        .or_else(|| {
            ["--ignore-user-config", "--safe-mode"]
                .into_iter()
                .find(|flag| words.iter().any(|word| word == flag))
        })?;
    Some(format!("`{named}` has Hermes ignore its configuration"))
}

fn is_ours(entry: &Node) -> bool {
    let command = entry.get("command").and_then(Node::text);
    command.is_some_and(is_our_command)
}

fn with(file: &str, uniji: &Path) -> Result<String, String> {
    let timeout = TIMEOUT_SECONDS.to_string();
    let wanted: Vec<_> = commands(uniji).collect();
    let mut held = yaml::installed(file, &is_ours)?;
    held.sort_by_key(|(event, _)| wanted.iter().position(|(wanted, _)| wanted == event));
    let is_current = held.len() == wanted.len()
        && held
            .iter()
            .zip(&wanted)
            .all(|((on, entry), (event, command))| {
                on == event && entry.says(&[("command", command), ("timeout", &timeout)])
            });
    if is_current {
        return Ok(file.to_string());
    }
    let entries: Vec<Entry> = wanted
        .into_iter()
        .map(|(event, command)| Entry {
            event,
            members: vec![
                format!("command: {}", Value::from(command)),
                format!("timeout: {timeout}"),
            ],
        })
        .collect();
    yaml::with(file, &entries, &is_ours)
}

fn approvals(file: &mut Map<String, Value>) -> Result<&mut Vec<Value>, String> {
    file.entry("approvals")
        .or_insert_with(|| json!([]))
        .as_array_mut()
        .ok_or_else(|| "`approvals` is not a list".to_string())
}

fn approves_ours(approval: &Value) -> bool {
    approval["command"].as_str().is_some_and(is_our_command)
}

fn is_pair(approval: &Value, (event, command): &(&'static str, String)) -> bool {
    approval["event"] == *event && approval["command"] == *command
}

/// Hermes runs a hook whose event and command are both exactly those of an approval. Those of
/// another `uniji` stay, since the configuration may name it still.
fn approved(text: &str, uniji: &Path) -> Result<String, String> {
    let mut file = format::parse(text)?;
    let held = approvals(&mut file)?;
    let missing: Vec<_> = commands(uniji)
        .filter(|pair| !held.iter().any(|approval| is_pair(approval, pair)))
        .map(|(event, command)| json!({"event": event, "command": command}))
        .collect();
    if missing.is_empty() {
        return Ok(text.to_string());
    }
    held.extend(missing);
    format::print(&file, text)
}

/// The allowlist without our approvals but those of `kept`.
fn unapproved(text: &str, kept: &[(&'static str, String)]) -> Result<String, String> {
    let mut file = format::parse(text)?;
    let held = approvals(&mut file)?;
    let before = held.len();
    held.retain(|one| !approves_ours(one) || kept.iter().any(|pair| is_pair(one, pair)));
    if held.len() == before {
        return Ok(text.to_string());
    }
    format::print(&file, text)
}

pub(super) fn read(event: &str, payload: &Value) -> Result<HookInput, String> {
    Ok(match event {
        PROMPT => HookInput::Prompt(PromptInput {
            envelope: envelope(payload),
            prompt: said(&payload["extra"]["user_message"])
                .ok_or("`extra.user_message` is missing or holds no text")?,
        }),
        START => HookInput::Start(SessionStartInput {
            envelope: envelope(payload),
            source: StartSource::New,
            session: None,
        }),
        CALL => HookInput::Tool(Box::new(ToolHookInput::PreToolUse(call(payload)?))),
        ENDED => HookInput::Tool(Box::new(ToolHookInput::PostToolUse(ended(payload)?))),
        other => return Err(format!("{other} is not an event the shim carries")),
    })
}

/// A subagent's call is its parent's, which `conversation_id` names. The payload's `cwd` is
/// Hermes' own, never the session's.
fn envelope(payload: &Value) -> RaisedEnvelope {
    let named = |from: &Value, key| text(from, key).filter(|id| !id.is_empty());
    RaisedEnvelope {
        agent: Agent::Hermes.name().to_string(),
        agent_session_id: named(&payload["extra"], "conversation_id")
            .or_else(|| named(payload, "session_id")),
        ..RaisedEnvelope::default()
    }
}

/// A message's text, which Hermes holds as blocks where the prompt has an image.
fn said(message: &Value) -> Option<String> {
    let Value::Array(blocks) = message else {
        return message.as_str().map(str::to_string);
    };
    let texts: Vec<&str> = blocks
        .iter()
        .filter_map(|block| block["text"].as_str())
        .collect();
    Some(texts.join("\n\n"))
}

fn call(payload: &Value) -> Result<ToolCall, String> {
    let tool_name = needed(payload, "tool_name")?;
    let tool_input = payload.get("tool_input").cloned().unwrap_or(Value::Null);
    Ok(ToolCall {
        envelope: envelope(payload),
        tool_use_id: needed(&payload["extra"], "tool_call_id")?,
        tool_profile: mcp(&tool_name, &tool_input, None)
            .or_else(|| profile(&tool_name, &tool_input)),
        tool_name,
        tool_input,
    })
}

/// The portable view of a call, by what the call does. A relative path stays as the agent said
/// it, since the payload does not say what it is relative to.
fn profile(tool: &str, input: &Value) -> Option<ToolProfile> {
    let modify = |operations: Vec<FileOperation>| {
        (!operations.is_empty()).then_some(ToolProfile::FileModify {
            input: FileModifyInput { operations },
            result: None,
        })
    };
    let path = || text(input, "path");
    Some(match tool {
        "terminal" => ToolProfile::Shell {
            input: ShellInput {
                command: text(input, "command")?,
            },
            result: None,
        },
        "read_file" => ToolProfile::FileRead {
            input: FileReadInput { path: path()? },
            result: None,
        },
        "write_file" => modify(vec![FileOperation::Write { path: path()? }])?,
        "patch" => modify(patched(input))?,
        "web_search" => web_search(input)?,
        "web_extract" => match input["urls"].as_array()?.as_slice() {
            [Value::String(url)] => ToolProfile::WebFetch {
                input: WebFetchInput { url: url.clone() },
                result: None,
            },
            _ => return None,
        },
        _ => return None,
    })
}

/// The files a `patch` call changes; a model may leave `patch` blank beside a find-and-replace.
/// With no `mode`, Hermes up to 0.23.5 replaces in `path`, and from 0.23.6 refuses the call.
/// (Hermes' `tools/file_tools.py` up to 0.23.5, then `patch_shape`)
fn patched(input: &Value) -> Vec<FileOperation> {
    let named = text(input, "patch").map_or_else(Vec::new, |patch| v4a(&patch));
    let replaced = text(input, "path")
        .filter(|path| !path.is_empty() && (named.is_empty() || input["mode"] != "patch"));
    replaced.map_or(named, |path| vec![FileOperation::Edit { path }])
}

/// The files the headers of a V4A patch name, read as Hermes' `parse_v4a_patch` reads them.
fn v4a(patch: &str) -> Vec<FileOperation> {
    static HEADER: LazyLock<Option<Regex>> = LazyLock::new(|| {
        Regex::new(
            r"^\*\*\*\s*(?:(?<kind>Add|Update|Delete)\s+File:\s*(?<path>.+)|Move\s+File:\s*(?<from>.+?)\s*->\s*(?<to>.+))",
        )
        .ok()
    });
    let Some(header) = HEADER.as_ref() else {
        return Vec::new();
    };
    let operations = patch.lines().filter_map(|line| {
        let found = header.captures(line)?;
        let named = |name| Some(found.name(name)?.as_str().trim().to_string());
        Some(match found.name("kind").map(|kind| kind.as_str()) {
            Some("Add") => FileOperation::Write {
                path: named("path")?,
            },
            Some("Delete") => FileOperation::Delete {
                path: named("path")?,
            },
            Some(_) => FileOperation::Edit {
                path: named("path")?,
            },
            None => FileOperation::Move {
                from: named("from")?,
                to: named("to")?,
            },
        })
    });
    operations.collect()
}

/// Hermes hands a hook what the model reads: JSON as text, from most tools.
fn ended(payload: &Value) -> Result<ToolCallEnded, String> {
    let gave = payload["extra"]["result"].clone();
    let tool_result = gave
        .as_str()
        .and_then(|text| serde_json::from_str(text).ok())
        .unwrap_or(gave);
    let mut call = call(payload)?;
    call.tool_profile = call
        .tool_profile
        .map(|profile| with_result(profile, &tool_result));
    Ok(ToolCallEnded { call, tool_result })
}

/// `profile` with what the call gave, where that says it: a command gone to the background has
/// no exit code yet, a file comes with numbered lines, and a fetch without its status.
fn with_result(profile: ToolProfile, gave: &Value) -> ToolProfile {
    let error = text(gave, "error").filter(|error| !error.is_empty());
    match profile {
        ToolProfile::Shell { input, .. } => ToolProfile::Shell {
            input,
            result: gave["exit_code"]
                .as_i64()
                .filter(|_| gave.get("session_id").is_none())
                .and_then(|exit_code| {
                    let output = text(gave, "output")?;
                    Some(ShellResult { output, exit_code })
                }),
        },
        ToolProfile::FileRead { input, .. } => ToolProfile::FileRead {
            input,
            result: error.map(|error| FileReadResult::Failed { error }),
        },
        ToolProfile::FileModify { input, .. } => ToolProfile::FileModify {
            input,
            result: Some(FileModifyResult { error }),
        },
        ToolProfile::WebSearch { input, .. } => ToolProfile::WebSearch {
            input,
            result: error.map_or_else(
                || found(gave),
                |error| Some(WebSearchResult::Failed { error }),
            ),
        },
        ToolProfile::Mcp { input, .. } => ToolProfile::Mcp {
            input,
            result: Some(mcp_result(
                &error.map_or_else(|| Ok(gave.get("result").unwrap_or(gave).clone()), Err),
            )),
        },
        other => other,
    }
}

fn found(gave: &Value) -> Option<WebSearchResult> {
    let items = gave["data"]["web"].as_array()?;
    let items = items.iter().filter_map(|item| {
        Some(WebSearchItem {
            url: text(item, "url")?,
            title: text(item, "title")?,
            snippet: text(item, "description"),
        })
    });
    Some(WebSearchResult::Found {
        items: items.collect(),
    })
}

/// Whether the event is one no hook runs for: a prompt or a start of an agent Hermes started
/// itself, a start on any prompt but a session's first, or the end of a call that was refused.
pub(super) fn is_agents_own(event: &str, payload: &Value) -> bool {
    let extra = &payload["extra"];
    let started_by_hermes = matches!(extra["platform"].as_str(), Some("subagent" | "curator"));
    match event {
        PROMPT => started_by_hermes,
        START => started_by_hermes || extra["is_first_turn"] != true,
        ENDED => extra["status"] == "blocked",
        _ => false,
    }
}

/// Whether the event may be of a session an adapter runs. Hermes hands a hook the environment of
/// a gateway that any session may have started, so the payload tells and the environment does not.
pub(super) fn may_be_hosted(payload: &Value) -> bool {
    payload["extra"]["platform"] == "acp"
}

pub(super) fn answer(
    event: &str,
    payload: &Value,
    mut answer: HookAnswer,
    notes: &[String],
) -> Option<String> {
    answer.reason = answer.reason.filter(|reason| !reason.trim().is_empty());
    match event {
        CALL => call_answer(&payload["tool_input"], answer, notes),
        PROMPT => match prompt_refusal(&answer) {
            Some(reason) => Some(blocked([reason])),
            None => context(answer.additional_context, notes),
        },
        START => context(format::started(answer), notes),
        _ => None,
    }
}

/// Text for the model on this one prompt.
fn context(said: Option<String>, notes: &[String]) -> Option<String> {
    let said: Vec<String> = said.into_iter().chain(notes.iter().cloned()).collect();
    (!said.is_empty()).then(|| json!({"context": said.join("\n\n")}).to_string())
}

fn blocked(why: impl IntoIterator<Item = String>) -> String {
    let why: Vec<String> = why.into_iter().filter(|why| !why.is_empty()).collect();
    let message = if why.is_empty() {
        "a hook refused it and gave no reason".to_string()
    } else {
        why.join("\n\n")
    };
    json!({"action": "block", "message": message}).to_string()
}

/// Hermes lays a rewrite over the input the call had, so one that leaves a member out is refused
/// with the input to send, as is one on a call the person has to approve.
pub(super) fn refuses(called_with: &Value, answer: &HookAnswer) -> bool {
    let asks = answer.decision == Some(HookDecision::Ask);
    let rewrite = answer.updated_input.as_ref();
    rewrite.is_some_and(|input| asks || !replaces(input, called_with))
}

fn call_answer(called_with: &Value, mut answer: HookAnswer, notes: &[String]) -> Option<String> {
    if refuses(called_with, &answer)
        && let Some(input) = answer.updated_input.take()
    {
        answer = refused_with_input(answer, &input);
    }
    match answer.decision {
        Some(HookDecision::Allow) | None => answer
            .updated_input
            .map(|input| json!({"action": "modify", "args": input}).to_string()),
        Some(HookDecision::Ask) => {
            let message = answer
                .reason
                .unwrap_or_else(|| "a hook asks for your approval".to_string());
            Some(json!({"action": "approve", "message": message}).to_string())
        }
        Some(_) => {
            let why = answer.reason.into_iter().chain(answer.additional_context);
            Some(blocked(why.chain(notes.iter().cloned())))
        }
    }
}

fn replaces(input: &Value, called_with: &Value) -> bool {
    let Some(input) = input.as_object() else {
        return false;
    };
    let held = called_with.as_object();
    held.is_none_or(|held| held.keys().all(|key| input.contains_key(key)))
}

#[cfg(test)]
mod tests;
