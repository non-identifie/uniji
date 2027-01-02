//! Codex's side of the shim: its hooks file, the trust it asks before it runs one, its hook
//! payloads and its answers (<https://developers.openai.com/codex/hooks>).

use std::path::{Path, PathBuf};

use serde_json::{Value, json};
use uniji_config::{FileModifyResult, HookInput, ToolCallEnded, ToolHookInput, ToolProfile};
use uniji_protocol::daemon::{HookAnswer, HookDecision};

use super::app_server::{AppServer, WITHIN};
use super::format::{
    self, AFTER, BEFORE, Entries, PROMPT, START, absolute, file_modify, file_read, mcp_result,
    patched, refused_for_approval, shell, text,
};
use super::{Agent, Machine, ShimError, ShimFile, Written};

/// What `config.toml` holds, as a person is told.
const TRUST: &str = "Codex's trust in that hook";

const ENTRIES: Entries = Entries {
    agent: Agent::Codex,
    events: &[BEFORE, AFTER, PROMPT, START],
    by_place: true,
};

fn home(machine: &Machine<'_>) -> PathBuf {
    let home = machine.directory("CODEX_HOME", ".codex");
    std::path::absolute(&home).unwrap_or(home)
}

fn hooks_path(machine: &Machine<'_>) -> PathBuf {
    home(machine).join("hooks.json")
}

pub(super) fn hooks(machine: &Machine<'_>) -> ShimFile {
    ENTRIES.file(hooks_path(machine), machine.uniji)
}

/// Whether Codex runs these commands of its hooks file.
pub(super) fn trusts(machine: &Machine<'_>, commands: &[String]) -> Result<bool, ShimError> {
    let home = home(machine);
    asking(machine, |ask| {
        Ok(ours(ask, &home, commands)?.iter().all(|hook| hook.trusted))
    })
}

/// Has Codex trust the hook the files hold, by the hash it lists for it.
pub(super) fn trust(machine: &Machine<'_>) -> Result<Written, ShimError> {
    let home = home(machine);
    let changed = asking(machine, |ask| trusted(ask, &home, &commands(machine.uniji)))?;
    Ok(Written {
        path: home.join("config.toml"),
        entry: TRUST.to_string(),
        changed,
        left: None,
    })
}

/// The keys `config.toml` keeps Codex's state of our hooks under, or why Codex did not say them.
/// Codex is started only when there are any to ask about.
pub(super) fn held_trust(machine: &Machine<'_>) -> Result<Vec<String>, String> {
    let home = home(machine);
    let held = std::fs::read_to_string(home.join("hooks.json")).unwrap_or_default();
    let installed = ENTRIES.count(&held).unwrap_or_default();
    if installed == 0 {
        return Ok(Vec::new());
    }
    let stated = stated(&home)?;
    if stated.is_empty() {
        return Ok(Vec::new());
    }
    let mut listed = answered(machine, |ask| {
        let file = hooks_file(&home);
        let listing = listing(ask, &home)?;
        let hooks = listing["hooks"].as_array().into_iter().flatten();
        let ours = hooks.filter(|hook| is_from(hook, &file) && ENTRIES.is_ours(hook));
        let keys: Vec<String> = ours.filter_map(|hook| text(hook, "key")).collect();
        if keys.len() < installed {
            return Err(format!(
                "Codex does not list every hook of Uniji's; its hooks may be off \
                 (`features.hooks`){}",
                complaints(&listing)
            ));
        }
        Ok(keys)
    })?;
    listed.retain(|key| stated.contains(key));
    Ok(listed)
}

/// Takes what [`held_trust`] found out of `config.toml`, and the file with it when nothing is
/// left there.
pub(super) fn drop_trust(
    machine: &Machine<'_>,
    held: Result<Vec<String>, String>,
) -> Result<Option<Written>, ShimError> {
    if held.as_ref().is_ok_and(Vec::is_empty) {
        return Ok(None);
    }
    let home = home(machine);
    let path = home.join("config.toml");
    let dropped = held.and_then(|keys| answered(machine, |ask| dropped(ask, &home, &keys)));
    let is_empty = || std::fs::read_to_string(&path).is_ok_and(|text| text.trim().is_empty());
    if dropped.is_ok() && is_empty() {
        super::delete(&path).map_err(|source| ShimError::Io {
            path: path.clone(),
            source,
        })?;
    }
    Ok(Some(Written {
        path,
        entry: TRUST.to_string(),
        changed: dropped.is_ok(),
        left: dropped.err(),
    }))
}

fn dropped(ask: &mut Ask<'_>, home: &Path, keys: &[String]) -> Result<(), String> {
    let edits: Vec<Value> = keys
        .iter()
        .map(|key| {
            json!({
                "keyPath": state_path(key),
                "value": null,
                "mergeStrategy": "replace",
            })
        })
        .collect();
    write(ask, &edits)?;
    let stated = stated(home)?;
    if keys.iter().any(|key| stated.contains(key)) {
        return Err("Codex took the change and still holds the trust".to_string());
    }
    Ok(())
}

/// The hooks of its `hooks.json` Codex's `config.toml` holds a state of, by key.
fn stated(home: &Path) -> Result<Vec<String>, String> {
    let config = match std::fs::read_to_string(home.join("config.toml")) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        read => read.map_err(|error| format!("it cannot be read: {error}"))?,
    };
    // The parser's own words quote the line, which may set a credential.
    let config: Value = toml::from_str(&config).map_err(|_| "it is not valid TOML")?;
    let of_file = format!("{}:", hooks_file(home).display());
    let states = config["hooks"]["state"].as_object().into_iter().flatten();
    let keys = states.map(|(key, _)| key.clone());
    Ok(keys.filter(|key| key.starts_with(&of_file)).collect())
}

fn state_path(key: &str) -> String {
    format!("hooks.state.{}", Value::from(key))
}

/// What Codex's answer on that trust changes with.
pub(super) fn trust_rests_on(machine: &Machine<'_>) -> Vec<String> {
    let home = home(machine);
    let read = |name| std::fs::read_to_string(home.join(name)).unwrap_or_default();
    vec![
        home.to_string_lossy().into_owned(),
        machine.uniji.to_string_lossy().into_owned(),
        read("hooks.json"),
        read("config.toml"),
    ]
}

/// What turns Codex's hooks off outside its home, whose own `config.toml` the app server answers
/// for: `CODEX_CONFIG`, then the project's files from `cwd` up to its repository's root. Codex
/// reads those of `cwd` alone outside one, and none of a project marked untrusted (0.179.0).
pub(super) fn switched_off(machine: &Machine<'_>, cwd: Option<&Path>) -> Option<String> {
    let given = (machine.var)("CODEX_CONFIG").and_then(|set| serde_json::from_str(&set).ok());
    let given = given.map(|set: Value| ("`CODEX_CONFIG`".to_string(), set));
    let own = home(machine);
    let read = |path: &Path| -> Option<Value> {
        toml::from_str(&std::fs::read_to_string(path).ok()?).ok()
    };
    let root = cwd
        .and_then(|cwd| cwd.ancestors().find(|dir| dir.join(".git").exists()))
        .or(cwd);
    let marked = read(&own.join("config.toml")).unwrap_or_default();
    let is_untrusted = [cwd, root].into_iter().flatten().any(|dir| {
        let dir = std::fs::canonicalize(dir).unwrap_or_else(|_| dir.to_path_buf());
        marked["projects"][&*dir.to_string_lossy()]["trust_level"] == "untrusted"
    });
    let dirs = cwd.into_iter().flat_map(Path::ancestors);
    let dirs =
        dirs.take_while(|dir| !is_untrusted && root.is_some_and(|root| dir.starts_with(root)));
    let project = dirs.filter_map(|dir| {
        let path = dir.join(".codex/config.toml");
        if path.parent() == Some(own.as_path()) {
            return None;
        }
        Some((path.display().to_string(), read(&path)?))
    });
    let (by, on) = given.into_iter().chain(project).find_map(|(by, set)| {
        let on = set["features"]["hooks"]
            .as_bool()
            .or_else(|| set["features.hooks"].as_bool())?;
        Some((by, on))
    })?;
    (!on).then(|| format!("{by} turns `features.hooks` off"))
}

type Ask<'a> = dyn FnMut(&str, Value) -> Result<Value, String> + 'a;

fn asking<T>(
    machine: &Machine<'_>,
    act: impl Fn(&mut Ask<'_>) -> Result<T, String>,
) -> Result<T, ShimError> {
    answered(machine, act).map_err(|detail| ShimError::Untrusted {
        path: hooks_path(machine),
        detail,
    })
}

fn answered<T>(
    machine: &Machine<'_>,
    act: impl Fn(&mut Ask<'_>) -> Result<T, String>,
) -> Result<T, String> {
    let mut said = Vec::new();
    for program in programs(machine) {
        let done = AppServer::start(&program, &home(machine), WITHIN)
            .and_then(|mut server| act(&mut |method, params| server.ask(method, &params)));
        match done {
            Ok(done) => return Ok(done),
            // Its words may set credentials, and a client reads this.
            Err(error) => {
                let name = program.first().map(String::as_str).unwrap_or_default();
                said.push(format!("{name} ({error})"));
            }
        }
    }
    Err(if said.is_empty() {
        "there is no `codex` on PATH and no codex-acp agent declared to ask".to_string()
    } else {
        said.join("; ")
    })
}

/// Each Codex to ask, until one answers: the person's own, then the one the declared adapter
/// brings.
fn programs(machine: &Machine<'_>) -> Vec<Vec<String>> {
    let path = (machine.var)("PATH").unwrap_or_default();
    let own = crate::preflight::resolve_program_on("codex", path.as_ref())
        .map(|codex| vec![codex.to_string_lossy().into_owned()]);
    let brought = (machine.declared)(Agent::Codex)
        .and_then(|declared| shell_words::split(&declared).ok())
        .map(|mut words| {
            words.push("cli".to_string());
            words
        });
    own.into_iter().chain(brought).collect()
}

pub(super) fn commands(uniji: &Path) -> Vec<String> {
    let events = ENTRIES.events.iter();
    events.map(|event| ENTRIES.command(uniji, event)).collect()
}

struct Listed {
    key: String,
    hash: String,
    trusted: bool,
}

/// Its `hooks.json`, by the path Codex lists it under.
fn hooks_file(home: &Path) -> PathBuf {
    let home = std::fs::canonicalize(home).unwrap_or_else(|_| home.to_path_buf());
    home.join("hooks.json")
}

fn listing(ask: &mut Ask<'_>, home: &Path) -> Result<Value, String> {
    let answer = ask("hooks/list", json!({"cwds": [home]}))?;
    Ok(answer["data"][0].clone())
}

fn is_from(hook: &Value, file: &Path) -> bool {
    hook["sourcePath"].as_str().map(Path::new) == Some(file)
}

/// What a listing says went wrong, to end a message with.
fn complaints(listing: &Value) -> String {
    let said = [&listing["warnings"], &listing["errors"]];
    let said = said.map(|said| match said.as_array() {
        Some(some) if !some.is_empty() => format!("; it says {}", Value::from(some.clone())),
        _ => String::new(),
    });
    said.concat()
}

fn write(ask: &mut Ask<'_>, edits: &[Value]) -> Result<(), String> {
    let edits = json!({"edits": edits, "reloadUserConfig": true});
    ask("config/batchWrite", edits).map(drop)
}

/// The hooks Codex lists from its `hooks.json` for exactly these commands; an error when it would not run one of them
/// even trusted.
fn ours(ask: &mut Ask<'_>, home: &Path, commands: &[String]) -> Result<Vec<Listed>, String> {
    let listing = listing(ask, home)?;
    let hooks = listing["hooks"].as_array().map_or(&[][..], Vec::as_slice);
    let file = hooks_file(home);
    let mut found = Vec::new();
    for command in commands {
        let mut held = hooks
            .iter()
            .filter(|hook| is_from(hook, &file) && hook["command"] == command.as_str())
            .peekable();
        if held.peek().is_none() {
            return Err(format!(
                "Codex does not list `{command}`; its hooks may be off (`features.hooks`){}",
                complaints(&listing)
            ));
        }
        for hook in held {
            if hook["enabled"] == false {
                return Err(format!("`{command}` is turned off in Codex"));
            }
            let named =
                |key| text(hook, key).ok_or_else(|| format!("Codex lists it with no `{key}`"));
            found.push(Listed {
                key: named("key")?,
                hash: named("currentHash")?,
                trusted: matches!(hook["trustStatus"].as_str(), Some("trusted" | "managed")),
            });
        }
    }
    Ok(found)
}

/// Trusts those of ours that are not, and says whether there were any.
fn trusted(ask: &mut Ask<'_>, home: &Path, commands: &[String]) -> Result<bool, String> {
    let edits: Vec<Value> = ours(ask, home, commands)?
        .into_iter()
        .filter(|hook| !hook.trusted)
        .map(|hook| {
            json!({
                "keyPath": format!("{}.trusted_hash", state_path(&hook.key)),
                "value": hook.hash,
                "mergeStrategy": "replace",
            })
        })
        .collect();
    if edits.is_empty() {
        return Ok(false);
    }
    write(ask, &edits)?;
    if ours(ask, home, commands)?.iter().all(|hook| hook.trusted) {
        Ok(true)
    } else {
        Err("Codex took the trust and still lists the hook as untrusted".to_string())
    }
}

pub(super) fn read(event: &str, payload: &Value) -> Result<HookInput, String> {
    format::read(Agent::Codex, event, payload, read_call)
}

/// Whether the event is of a thread codex-acp keeps to itself, such as the ephemeral fork it asks
/// for a prompt suggestion. `CODEX_THREAD_ID` is set in what a session's own shell started.
pub(super) fn is_adapters_own(
    event: &str,
    payload: &Value,
    adapter: Option<Agent>,
    var: &dyn Fn(&str) -> Option<String>,
) -> bool {
    matches!(event, PROMPT | START)
        && payload["transcript_path"].is_null()
        && adapter == Some(Agent::Codex)
        && var("CODEX_THREAD_ID").is_none()
}

fn read_call(event: &str, payload: &Value) -> Result<ToolHookInput, String> {
    let mut call = format::call(Agent::Codex, payload, profile)?;
    match event {
        BEFORE => Ok(ToolHookInput::PreToolUse(call)),
        AFTER => {
            let tool_result = payload.get("tool_response").cloned().unwrap_or(Value::Null);
            call.tool_profile = call
                .tool_profile
                .map(|profile| ended(profile, &tool_result));
            Ok(ToolHookInput::PostToolUse(ToolCallEnded {
                call,
                tool_result,
            }))
        }
        other => Err(format!("{other} is not an event the shim carries")),
    }
}

/// The portable view of a call, by what the call does. Every way Codex runs a command is `Bash`.
fn profile(tool: &str, input: &Value, cwd: &str) -> Option<ToolProfile> {
    Some(match tool {
        "Bash" => shell(input)?,
        "apply_patch" => file_modify(patched(&text(input, "command")?, cwd))?,
        "view_image" => file_read(absolute(cwd, input.get("path")?.as_str()?)),
        _ => return None,
    })
}

/// `profile` with what the call gave. A command keeps no `result`: Codex hands a hook its output
/// without its exit code.
fn ended(profile: ToolProfile, gave: &Value) -> ToolProfile {
    match profile {
        ToolProfile::FileModify { input, .. } => {
            let failed = |said: &&str| {
                said.strip_prefix("Exit code: ")
                    .is_some_and(|code| !code.starts_with("0\n"))
            };
            ToolProfile::FileModify {
                input,
                result: Some(FileModifyResult {
                    error: gave.as_str().filter(failed).map(str::to_string),
                }),
            }
        }
        ToolProfile::Mcp { input, .. } => ToolProfile::Mcp {
            input,
            result: Some(mcp_result(&Ok(gave.clone()))),
        },
        other => other,
    }
}

/// Codex drops an answer it does not support and lets the event go, so none may reach it: an
/// `ask`, an `allow` with no rewrite, a rewrite with no `allow`, a refusal with no reason.
pub(super) fn answer(event: &str, mut answer: HookAnswer, notes: &[String]) -> Option<String> {
    answer.reason = answer.reason.filter(|reason| !reason.trim().is_empty());
    if event == AFTER {
        let context = [answer.reason.take(), answer.additional_context.take()];
        let context: Vec<String> = context.into_iter().flatten().collect();
        answer = HookAnswer::default();
        answer.additional_context = (!context.is_empty()).then(|| context.join("\n\n"));
    }
    if event == BEFORE {
        answer = decided(answer);
    }
    if answer.decision == Some(HookDecision::Deny) && answer.reason.is_none() {
        answer.reason = Some("a hook refused it and gave no reason".to_string());
    }
    format::answer(event, answer, notes)
}

fn decided(mut answer: HookAnswer) -> HookAnswer {
    match answer.decision {
        Some(HookDecision::Ask) => refused_for_approval(answer, "Codex"),
        Some(HookDecision::Allow) | None => {
            let rewritten = answer.updated_input.is_some();
            answer.decision = rewritten.then_some(HookDecision::Allow);
            answer
        }
        _ => answer,
    }
}

#[cfg(test)]
mod tests;
