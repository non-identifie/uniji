//! Claude Code's hook format, which other agents read too: the `hooks` of a JSON file, the
//! payload's envelope and the answers.

use std::path::{Path, PathBuf};

use serde_json::{Map, Value, json};
use uniji_config::{
    FileModifyInput, FileOperation, FileReadInput, HookInput, McpInput, PromptInput,
    RaisedEnvelope, SessionStartInput, ShellInput, StartSource, ToolCall, ToolCallEnded,
    ToolHookInput, ToolProfile, WebFetchInput, WebSearchInput,
};
use uniji_protocol::daemon::{HookAnswer, HookDecision};

use super::{Agent, Held, OnCalls, ShimFile};

pub(super) const BEFORE: &str = "PreToolUse";
pub(super) const AFTER: &str = "PostToolUse";
pub(super) const PROMPT: &str = "UserPromptSubmit";
pub(super) const START: &str = "SessionStart";

/// Every source of a `SessionStart` but `compact`, which starts no session.
const STARTS: &str = "startup|clear|resume|fork";

/// Past every deadline the shim holds itself to: an agent's own 600 seconds would cut short
/// hooks whose declared timeouts add up to more.
const TIMEOUT_SECONDS: u64 = 3600;

/// The entries an install writes under `hooks` in an agent's JSON file.
#[derive(Clone, Copy)]
pub(super) struct Entries {
    pub(super) agent: Agent,
    pub(super) events: &'static [&'static str],
    /// Whether the agent knows a hook by its place in the file, so one of a person's behind
    /// ours has to stay where it is.
    pub(super) by_place: bool,
}

impl Entries {
    pub(super) fn file(self, path: PathBuf, uniji: &Path) -> ShimFile {
        let uniji = uniji.to_path_buf();
        ShimFile {
            path,
            entry: format!(
                "`{} hook <event> --agent {}` on {}",
                uniji.display(),
                self.agent.name(),
                self.events.join(", ")
            ),
            is_approval: false,
            with: Box::new(move |text| self.with(text, &uniji)),
            without: Box::new(move |text| self.without(text)),
            on_calls: Box::new(move |text| self.on_calls(text)),
        }
    }

    /// Our hook on every tool call. A matcher a person added leaves calls out.
    fn on_calls(self, text: &str) -> Held {
        let file = parse(text)?;
        let held = self.installed(&file);
        let on = |event: &str| {
            held.iter()
                .filter(|(on, group)| {
                    *on == event && matches!(group["matcher"].as_str(), None | Some("" | "*"))
                })
                .flat_map(|(_, group)| group["hooks"].as_array().into_iter().flatten())
                .find_map(|handler| self.raising(event, handler["command"].as_str()?))
        };
        // Claude Code raises a call that failed as an event of its own, `PostToolUseFailure`.
        let of_calls = self.events.iter().copied();
        let of_calls =
            of_calls.filter(|event| event.starts_with(BEFORE) || event.starts_with(AFTER));
        Ok(OnCalls::of(of_calls.map(on)))
    }

    /// The program one of our commands runs, whatever a person put around it, and the command;
    /// none when it raises another event.
    pub(super) fn raising(self, event: &str, command: &str) -> Option<(String, String)> {
        let words = shell_words::split(command).ok()?;
        let verb = self.verb(&words)?;
        let before = &words[..verb];
        let named = before.iter().rev().find(|word| is_uniji(word));
        let program = named
            .or(before.last())
            .filter(|_| words[verb + 1] == event)?;
        Some((program.clone(), command.to_string()))
    }

    /// Where our verb is among a command's words.
    fn verb(self, words: &[String]) -> Option<usize> {
        words.windows(4).position(|run| {
            run[0] == "hook"
                && self.events.contains(&run[1].as_str())
                && run[2] == "--agent"
                && run[3] == self.agent.name()
        })
    }

    /// What ends every entry an install writes, whatever its program is called.
    fn ending(self) -> String {
        format!(" --agent {} || exit 1", self.agent.name())
    }

    /// Exit 2 would deny the event, and an older `uniji` that does not know the verb exits so.
    pub(super) fn command(self, uniji: &Path, event: &str) -> String {
        let uniji = uniji.to_string_lossy();
        let ending = self.ending();
        format!("{} hook {event}{ending}", shell_words::quote(&uniji))
    }

    /// Whether a handler is one an install wrote, or a person's edit of one that names an
    /// instance.
    pub(super) fn is_ours(self, handler: &Value) -> bool {
        let command = handler["command"].as_str().unwrap_or_default();
        let words = shell_words::split(command).unwrap_or_default();
        let Some(verb) = self.verb(&words) else {
            return false;
        };
        let as_written = verb == 1 && command.ends_with(&self.ending());
        as_written || words[..verb].iter().any(|word| is_uniji(word))
    }

    pub(super) fn with(self, text: &str, uniji: &Path) -> Result<String, String> {
        let mut file = parse(text)?;
        let wanted: Vec<(&str, Value)> = self
            .events
            .iter()
            .map(|event| {
                let handler = json!({
                    "type": "command",
                    "command": self.command(uniji, event),
                    "timeout": TIMEOUT_SECONDS,
                });
                let group = if *event == START {
                    json!({"matcher": STARTS, "hooks": [handler]})
                } else {
                    json!({"hooks": [handler]})
                };
                (*event, group)
            })
            .collect();
        let held = self.installed(&file);
        if held.len() == wanted.len() && wanted.iter().all(|group| held.contains(group)) {
            return Ok(text.to_string());
        }
        let places: Vec<Option<usize>> = wanted
            .iter()
            .map(|(event, _)| self.place(file.get("hooks").and_then(|hooks| hooks.get(*event))?))
            .collect();
        self.remove(&mut file)?;
        let hooks = file.entry("hooks").or_insert_with(|| json!({}));
        let hooks = hooks.as_object_mut().ok_or("`hooks` is not an object")?;
        for ((event, group), place) in wanted.into_iter().zip(places) {
            let groups = hooks
                .entry(event)
                .or_insert_with(|| json!([]))
                .as_array_mut()
                .ok_or_else(|| format!("`hooks.{event}` is not a list"))?;
            match place.and_then(|place| groups.get_mut(place)) {
                Some(place) => *place = group,
                None => groups.push(group),
            }
        }
        print(&file, text)
    }

    pub(super) fn without(self, text: &str) -> Result<String, String> {
        let mut file = parse(text)?;
        if self.installed(&file).is_empty() {
            return Ok(text.to_string());
        }
        self.remove(&mut file)?;
        if file.is_empty() {
            return Ok(String::new());
        }
        print(&file, text)
    }

    /// How many handlers of ours the file holds.
    pub(super) fn count(self, text: &str) -> Result<usize, String> {
        let file = parse(text)?;
        let groups = self.installed(&file).into_iter();
        let handlers = groups.filter_map(|(_, group)| group["hooks"].as_array().cloned());
        Ok(handlers.flatten().filter(|one| self.is_ours(one)).count())
    }

    /// Every group with a handler of ours, with the event it is on.
    fn installed(self, file: &Map<String, Value>) -> Vec<(&str, Value)> {
        let events = file.get("hooks").and_then(Value::as_object);
        events
            .into_iter()
            .flatten()
            .flat_map(|(event, groups)| {
                groups
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter(|group| {
                        let handlers = group["hooks"].as_array();
                        handlers.is_some_and(|all| all.iter().any(|one| self.is_ours(one)))
                    })
                    .map(|group| (event.as_str(), group.clone()))
            })
            .collect()
    }

    /// Where the first group of ours alone is, for a hook that has to stay there.
    fn place(self, groups: &Value) -> Option<usize> {
        let mut groups = groups.as_array().filter(|_| self.by_place)?.iter();
        groups.position(|group| self.is_ours_alone(group))
    }

    fn is_ours_alone(self, group: &Value) -> bool {
        group["hooks"].as_array().is_some_and(|handlers| {
            !handlers.is_empty() && handlers.iter().all(|handler| self.is_ours(handler))
        })
    }

    /// Takes our handlers out, and with them what they leave empty.
    fn remove(self, file: &mut Map<String, Value>) -> Result<(), String> {
        let Some(events) = file.get_mut("hooks").and_then(Value::as_object_mut) else {
            return Ok(());
        };
        let mut emptied = Vec::new();
        for (event, groups) in events.iter_mut() {
            let Some(groups) = groups.as_array_mut() else {
                continue;
            };
            let before = groups.len();
            let mut kept = Vec::with_capacity(before);
            for mut group in std::mem::take(groups).into_iter().rev() {
                if self.is_ours_alone(&group) {
                    if self.by_place && !kept.is_empty() {
                        kept.push(json!({"hooks": []}));
                    }
                    continue;
                }
                if let Some(handlers) = group.get_mut("hooks").and_then(Value::as_array_mut) {
                    let behind = handlers.iter().skip_while(|one| !self.is_ours(one));
                    if self.by_place && behind.into_iter().any(|one| !self.is_ours(one)) {
                        return Err(format!(
                            "a hook on `{event}` comes after Uniji's in the same group, and would \
                             lose its trust by moving up; give it a group of its own first"
                        ));
                    }
                    handlers.retain(|handler| !self.is_ours(handler));
                }
                kept.push(group);
            }
            kept.reverse();
            *groups = kept;
            if groups.is_empty() && before > 0 {
                emptied.push(event.clone());
            }
        }
        let left = events.len() - emptied.len();
        events.retain(|event, _| !emptied.contains(event));
        if left == 0 && !emptied.is_empty() {
            file.shift_remove("hooks");
        }
        Ok(())
    }
}

fn is_uniji(word: &str) -> bool {
    let name = Path::new(word).file_name();
    name.is_some_and(|name| name.to_string_lossy().starts_with("uniji"))
}

pub(super) fn parse(text: &str) -> Result<Map<String, Value>, String> {
    if text.trim().is_empty() {
        return Ok(Map::new());
    }
    serde_json::from_str(text).map_err(|error| format!("it is not a JSON object ({error})"))
}

/// As Claude Code writes its file itself: two spaces, and the last newline as it was.
pub(super) fn print(file: &Map<String, Value>, replaced: &str) -> Result<String, String> {
    let mut text = serde_json::to_string_pretty(file).map_err(|error| error.to_string())?;
    if replaced.is_empty() || replaced.ends_with('\n') {
        text.push('\n');
    }
    Ok(text)
}

/// Whether a variable's value turns on what it names.
pub(super) fn is_on(value: &str) -> bool {
    let value = value.trim().to_lowercase();
    !matches!(value.as_str(), "" | "0" | "false" | "no" | "off")
}

pub(super) fn text(from: &Value, key: &str) -> Option<String> {
    from.get(key)?.as_str().map(str::to_string)
}

pub(super) fn needed(payload: &Value, key: &str) -> Result<String, String> {
    text(payload, key).ok_or_else(|| format!("`{key}` is missing or is not text"))
}

/// The payload's `session_id` is the agent's own.
fn envelope(agent: Agent, payload: &Value) -> RaisedEnvelope {
    RaisedEnvelope {
        agent: agent.name().to_string(),
        agent_session_id: text(payload, "session_id"),
        cwd: text(payload, "cwd"),
        transcript_path: text(payload, "transcript_path"),
        ..RaisedEnvelope::default()
    }
}

/// Reads a prompt or a start, and has `read_call` read any other event.
pub(super) fn read(
    agent: Agent,
    event: &str,
    payload: &Value,
    read_call: fn(&str, &Value) -> Result<ToolHookInput, String>,
) -> Result<HookInput, String> {
    Ok(match event {
        PROMPT => HookInput::Prompt(PromptInput {
            envelope: envelope(agent, payload),
            prompt: needed(payload, "prompt")?,
        }),
        START => HookInput::Start(SessionStartInput {
            envelope: envelope(agent, payload),
            source: match needed(payload, "source")?.as_str() {
                "startup" | "clear" => StartSource::New,
                "resume" => StartSource::Resume,
                "fork" => StartSource::Fork,
                other => return Err(format!("no session starts from `{other}`")),
            },
            session: None,
        }),
        _ => HookInput::Tool(Box::new(read_call(event, payload)?)),
    })
}

/// The call a payload tells of, placed by `profile` when it is no MCP tool's.
pub(super) fn call(
    agent: Agent,
    payload: &Value,
    profile: fn(&str, &Value, &str) -> Option<ToolProfile>,
) -> Result<ToolCall, String> {
    let tool_name = needed(payload, "tool_name")?;
    let tool_input = payload.get("tool_input").cloned().unwrap_or(Value::Null);
    let envelope = envelope(agent, payload);
    let cwd = envelope.cwd.as_deref().unwrap_or("/");
    let mcp_server = payload["mcp_server"]["name"].as_str();
    let tool_profile = match mcp(&tool_name, &tool_input, mcp_server) {
        Some(profile) => Some(profile),
        None => profile(&tool_name, &tool_input, cwd),
    };
    Ok(ToolCall {
        envelope,
        tool_use_id: needed(payload, "tool_use_id")?,
        tool_profile,
        tool_name,
        tool_input,
    })
}

/// The event of a call that ran, `gave` being what it returned or the error it failed with.
pub(super) fn ran(
    mut call: ToolCall,
    gave: &Result<Value, String>,
    ended: fn(ToolProfile, &Result<Value, String>) -> ToolProfile,
) -> ToolHookInput {
    let tool_result = match gave {
        Ok(result) => result.clone(),
        Err(error) => json!({"error": error}),
    };
    call.tool_profile = call.tool_profile.map(|profile| ended(profile, gave));
    ToolHookInput::PostToolUse(ToolCallEnded { call, tool_result })
}

/// Reads `mcp__<server>__<tool>`. The payload's own `server` finds the split where its name
/// holds `__`; the name kept is the one in the tool's, as a person sees it.
pub(super) fn mcp(tool: &str, input: &Value, server: Option<&str>) -> Option<ToolProfile> {
    let rest = tool.strip_prefix("mcp__")?;
    let spelled = server.map(|name| {
        name.replace(
            |c: char| !c.is_ascii_alphanumeric() && c != '_' && c != '-',
            "_",
        )
    });
    let (server, name) = spelled
        .as_deref()
        .and_then(|server| Some((server, rest.strip_prefix(server)?.strip_prefix("__")?)))
        .or_else(|| rest.split_once("__"))?;
    Some(ToolProfile::Mcp {
        input: McpInput {
            server: server.to_string(),
            name: name.to_string(),
            arguments: input.as_object().cloned().unwrap_or_default(),
        },
        result: None,
    })
}

pub(super) fn absolute(cwd: &str, path: &str) -> String {
    Path::new(cwd).join(path).to_string_lossy().into_owned()
}

/// What an `apply_patch` text does, from its file headers. One may be indented, but not after the
/// lines of an update, where an indented line is the file's own.
pub(super) fn patched(patch: &str, cwd: &str) -> Vec<FileOperation> {
    let mut operations = Vec::new();
    let mut updated = None;
    for line in patch.lines() {
        let header = if updated.is_some() {
            line
        } else {
            line.trim_start()
        };
        let named = |kind| Some(absolute(cwd, header.strip_prefix(kind)?.trim()));
        if let Some(path) = named("*** Add File: ") {
            updated = None;
            operations.push(FileOperation::Write { path });
        } else if let Some(path) = named("*** Delete File: ") {
            updated = None;
            operations.push(FileOperation::Delete { path });
        } else if let Some(path) = named("*** Update File: ") {
            updated = Some(path.clone());
            operations.push(FileOperation::Edit { path });
        } else if let (Some(from), Some(to)) = (&updated, named("*** Move to: ")) {
            let from = from.clone();
            operations.push(FileOperation::Move { from, to });
        }
    }
    operations
}

pub(super) fn shell(input: &Value) -> Option<ToolProfile> {
    Some(ToolProfile::Shell {
        input: ShellInput {
            command: text(input, "command")?,
        },
        result: None,
    })
}

pub(super) fn file_read(path: String) -> ToolProfile {
    ToolProfile::FileRead {
        input: FileReadInput { path },
        result: None,
    }
}

/// `None` for a change that names no file.
pub(super) fn file_modify(operations: Vec<FileOperation>) -> Option<ToolProfile> {
    (!operations.is_empty()).then_some(ToolProfile::FileModify {
        input: FileModifyInput { operations },
        result: None,
    })
}

pub(super) fn web_fetch(input: &Value) -> Option<ToolProfile> {
    Some(ToolProfile::WebFetch {
        input: WebFetchInput {
            url: text(input, "url")?,
        },
        result: None,
    })
}

pub(super) fn web_search(input: &Value) -> Option<ToolProfile> {
    Some(ToolProfile::WebSearch {
        input: WebSearchInput {
            queries: vec![text(input, "query")?],
        },
        result: None,
    })
}

/// MCP's `CallToolResult`, of which an agent may hand a hook the content alone.
pub(super) fn mcp_result(outcome: &Result<Value, String>) -> Map<String, Value> {
    let said = |text: &str| json!([{"type": "text", "text": text}]);
    let result = match outcome {
        Ok(Value::Object(whole)) if whole.contains_key("content") => return whole.clone(),
        Ok(Value::Array(content)) => json!({"content": content}),
        Ok(Value::String(text)) => json!({"content": said(text)}),
        Ok(other) => json!({"content": said(&other.to_string())}),
        Err(error) => json!({"content": said(error), "isError": true}),
    };
    result.as_object().cloned().unwrap_or_default()
}

/// Turns a rewrite the agent cannot take into a deny the model can retry from.
pub(super) fn refused_with_input(mut answer: HookAnswer, input: &Value) -> HookAnswer {
    let retry = format!("call the tool with this input instead: {input}");
    answer.reason = Some(match answer.reason {
        Some(reason) => format!("{reason}\n\n{retry}"),
        None => retry,
    });
    answer.decision = Some(HookDecision::Deny);
    answer
}

/// Turns an `ask` into a deny, for an agent that cannot put a call to the person for a hook.
pub(super) fn refused_for_approval(mut answer: HookAnswer, agent: &str) -> HookAnswer {
    let approval = format!(
        "the user must approve this call, and {agent} cannot ask them for a hook: tell them \
         what you want to run"
    );
    answer.reason = Some(match answer.reason {
        Some(reason) => format!("{approval}\n\n{reason}"),
        None => approval,
    });
    match answer.updated_input.take() {
        Some(input) => refused_with_input(answer, &input),
        None => HookAnswer {
            decision: Some(HookDecision::Deny),
            ..answer
        },
    }
}

pub(super) fn answer(event: &str, answer: HookAnswer, notes: &[String]) -> Option<String> {
    match event {
        PROMPT => prompt_answer(answer, notes),
        START => context(START, started(answer), notes),
        _ => call_answer(event, answer, notes),
    }
}

/// What a start's hooks have for the model: the prompt one would start a turn with, which an
/// agent outside Uniji takes as text, and a plugin's own text.
pub(super) fn started(answer: HookAnswer) -> Option<String> {
    let said = answer.reason.into_iter().chain(answer.additional_context);
    let said: Vec<String> = said.filter(|text| !text.trim().is_empty()).collect();
    (!said.is_empty()).then(|| said.join("\n\n"))
}

fn prompt_answer(answer: HookAnswer, notes: &[String]) -> Option<String> {
    match prompt_refusal(&answer) {
        Some(reason) => Some(json!({"decision": "block", "reason": reason}).to_string()),
        None => context(PROMPT, answer.additional_context, notes),
    }
}

/// Why a prompt is refused, if it is, by an agent with no answer that replaces one: a rewritten
/// prompt is refused with the text to send.
pub(super) fn prompt_refusal(answer: &HookAnswer) -> Option<String> {
    let retry = answer.updated_input.as_ref().map(|input| {
        let text = input
            .as_str()
            .map_or_else(|| input.to_string(), str::to_string);
        format!("send this instead:\n{text}")
    });
    if retry.is_none() && answer.decision != Some(HookDecision::Deny) {
        return None;
    }
    let reason: Vec<String> = answer.reason.clone().into_iter().chain(retry).collect();
    Some(reason.join("\n\n"))
}

fn context(event: &str, said: Option<String>, notes: &[String]) -> Option<String> {
    let context: Vec<String> = said.into_iter().chain(notes.iter().cloned()).collect();
    (!context.is_empty()).then(|| {
        json!({"hookSpecificOutput": {
            "hookEventName": event, "additionalContext": context.join("\n\n"),
        }})
        .to_string()
    })
}

/// A whole answer whose `updatedInput` is not an object is dropped, its decision with it.
fn call_answer(event: &str, mut answer: HookAnswer, notes: &[String]) -> Option<String> {
    if let Some(input) = answer.updated_input.take_if(|input| !input.is_object()) {
        answer = refused_with_input(answer, &input);
    }
    let mut output = Map::new();
    if let Some(decision) = answer.decision {
        let word = match decision {
            HookDecision::Allow => "allow",
            HookDecision::Ask => "ask",
            _ => "deny",
        };
        output.insert("permissionDecision".into(), word.into());
        if let Some(reason) = answer.reason {
            output.insert("permissionDecisionReason".into(), reason.into());
        }
    }
    if let Some(input) = answer.updated_input {
        output.insert("updatedInput".into(), input);
    }
    let context: Vec<String> = answer
        .additional_context
        .into_iter()
        .chain(notes.iter().cloned())
        .collect();
    if !context.is_empty() {
        output.insert("additionalContext".into(), context.join("\n\n").into());
    }
    if output.is_empty() {
        return None;
    }
    output.insert("hookEventName".into(), event.into());
    Some(json!({"hookSpecificOutput": output}).to_string())
}
