//! The hooks of agent plugins, fed and read as
//! [Agent Plugins 1.1.0](https://github.com/agentplugins/agent-plugins-spec/blob/3d00b03/spec/1.1.0.md)
//! §7.3 has it, which is not how `[[hooks]]` are: every exit but 0 is a failure, so an exit 2
//! denies nothing, and no handler sees what another answered.

use std::path::Path;
use std::process::Output;
use std::time::Duration;

use futures::StreamExt as _;
use serde_json::{Map, Value, json};
use tokio::time::Instant;
use uniji_config::{
    FileOperation, FileReadResult, HookEvent, HookInput, ProfileContent, RaisedEnvelope, StopInput,
    ToolHookInput, ToolProfile, WebSearchResult,
};
use uniji_protocol::daemon::{HookAnswer, HookDecision, HookFailure, RunHooksResponse};

use super::answer::denied;
use super::command::{Door, Failure, output_by};
use super::requested::Caller;
use crate::agent_plugins::{AgentPlugin, Found, PluginHandler, expanded};

/// How long the plugins' handlers of one event have together. An agent may give a hook 30 s,
/// and a plugin that hangs must not cost what the person's own hooks answered.
pub(super) const TIMEOUT_SECONDS: u64 = 15;

/// What is left of a caller's wait for the answer to reach it.
const TO_ANSWER: Duration = Duration::from_secs(1);

/// How long hooks may still run for a caller that waits `until` then.
pub(super) fn left_of(until: Instant) -> Duration {
    let left = until.saturating_duration_since(Instant::now());
    left.saturating_sub(TO_ANSWER)
}

/// How many handlers of one plugin run at once. Each plugin has its own, so one that hangs keeps
/// no other from answering.
const AT_ONCE: usize = 4;

/// Runs the handlers `input` reaches and adds what they say to `ran`, which holds what the
/// person's own hooks said and is not a refusal.
pub(super) async fn requested(
    plugins: &Found,
    input: &HookInput,
    caller: Caller<'_>,
    door: Door<'_>,
    ran: &mut RunHooksResponse,
) {
    let event = input.event();
    let is_resumed = matches!(input, HookInput::Start(start) if !start.source.can_start_a_turn());
    if is_resumed || !plugins.reaches(event) {
        return;
    }
    let answers = run(
        plugins,
        event,
        input_of(input, caller.cwd),
        caller.until,
        door,
        &mut ran.failures,
    )
    .await;
    add(event, &mut ran.answer, answers);
}

/// The reasons the handlers gave to go on after `turn`, which only a turn that ended by itself
/// asks for.
pub(super) async fn stopped(
    plugins: &Found,
    turn: &StopInput,
    door: Door<'_>,
    failures: &mut Vec<HookFailure>,
) -> Option<String> {
    if turn.stop_reason != "end_turn" || !plugins.reaches(HookEvent::Stop) {
        return None;
    }
    let input = common(HookEvent::Stop, &turn.envelope.clone().into(), None).map(|mut input| {
        input.insert(
            "continuation_active".into(),
            turn.continuation_active.into(),
        );
        input
    });
    let answers = run(plugins, HookEvent::Stop, input, None, door, failures).await;
    joined(answers.into_iter().filter_map(|answer| answer.reason))
}

async fn run(
    plugins: &Found,
    event: HookEvent,
    input: Result<Map<String, Value>, String>,
    until: Option<Instant>,
    door: Door<'_>,
    failures: &mut Vec<HookFailure>,
) -> Vec<HookAnswer> {
    let input = input.map(|input| Value::Object(input).to_string());
    let own = Duration::from_secs(TIMEOUT_SECONDS);
    let left = until.map(left_of);
    let allotted = left.map_or(own, |left| left.min(own));
    let limit = Limit {
        deadline: Instant::now() + allotted,
        seconds: allotted.as_secs(),
    };
    let input = &input;
    let mut each = Vec::new();
    for plugin in &plugins.plugins {
        let mut running = Vec::new();
        for handler in plugin.handlers.iter().filter(|one| one.event == event) {
            let place = running.len();
            running.push(async move {
                let answered = match input {
                    Ok(input) => answered(plugin, handler, input, limit, door).await,
                    Err(why) => Err(Failure::Crashed(why.clone())),
                };
                (place, plugin, handler, answered)
            });
        }
        each.push(async move {
            let running = futures::stream::iter(running).buffer_unordered(AT_ONCE);
            let mut ended: Vec<_> = running.collect().await;
            ended.sort_by_key(|(place, ..)| *place);
            ended
        });
    }
    let ended = futures::future::join_all(each).await;
    let mut answers = Vec::new();
    for (_, plugin, handler, answered) in ended.into_iter().flatten() {
        match answered {
            Ok(answer) => answers.extend(answer),
            Err(failure) => {
                let hook = format!("{}: {}", plugin.directory, handler.command);
                tracing::warn!(%event, hook, "a plugin's hook {failure}");
                failures.push(HookFailure {
                    hook,
                    detail: failure.to_string(),
                });
            }
        }
    }
    answers
}

/// When the handlers of one event have to be done, and how long that gave them.
#[derive(Clone, Copy)]
struct Limit {
    deadline: Instant,
    seconds: u64,
}

async fn answered(
    plugin: &AgentPlugin,
    handler: &PluginHandler,
    input: &str,
    limit: Limit,
    door: Door<'_>,
) -> Result<Option<HookAnswer>, Failure> {
    let late = || Failure::TimedOut(limit.seconds);
    if Instant::now() >= limit.deadline {
        return Err(late());
    }
    uniji_config::create_private_dir(&plugin.data)
        .map_err(|error| Failure::Crashed(format!("no `PLUGIN_DATA` directory: {error}")))?;
    let (root, data) = (plugin.root.to_string_lossy(), plugin.data.to_string_lossy());
    let program = handler.program(&plugin.root).map_err(Failure::Crashed)?;
    let mut command = tokio::process::Command::new(program);
    command
        .args(handler.args.iter().map(|arg| expanded(arg, &root, &data)))
        .env("PLUGIN_ROOT", &plugin.root)
        .env("PLUGIN_DATA", &plugin.data)
        .current_dir(&plugin.root);
    let output = output_by(limit.deadline, handler.event, command, input, door).await?;
    read(handler.event, &output.ok_or_else(late)?)
}

/// The one object a handler may answer its event with, §7.3.4 to §7.3.8.
fn read(event: HookEvent, output: &Output) -> Result<Option<HookAnswer>, Failure> {
    if !output.status.success() {
        let said = String::from_utf8_lossy(&output.stderr);
        let how = match output.status.code() {
            Some(code) => format!("exited with {code}: {}", said.trim()),
            None => "ended by a signal".into(),
        };
        return Err(Failure::Crashed(how));
    }
    let bad = |why: String| Failure::BadOutput(why);
    let said = std::str::from_utf8(&output.stdout).map_err(|error| bad(error.to_string()))?;
    if said.trim_matches([' ', '\t', '\r', '\n']).is_empty() {
        return Ok(None);
    }
    let fields: Map<String, Value> =
        serde_json::from_str(said).map_err(|error| bad(format!("not a JSON object: {error}")))?;
    let text = |key: &str| {
        let text = fields.get(key).and_then(Value::as_str);
        text.filter(|text| !text.is_empty()).map(str::to_string)
    };
    let decision = fields.get("decision").and_then(Value::as_str);
    let answer = match (event, decision, fields.len()) {
        (HookEvent::PreToolUse, Some("allow"), 1) => Some(HookAnswer {
            decision: Some(HookDecision::Allow),
            ..HookAnswer::default()
        }),
        (HookEvent::PreToolUse | HookEvent::UserPromptSubmit, Some("deny"), 2) => {
            text("reason").map(denied)
        }
        (HookEvent::Stop, Some("continue"), 2) => text("reason").map(|reason| HookAnswer {
            decision: Some(HookDecision::Continue),
            reason: Some(reason),
            ..HookAnswer::default()
        }),
        (
            HookEvent::SessionStart | HookEvent::UserPromptSubmit | HookEvent::PostToolUse,
            None,
            1,
        ) => text("additional_context").map(|context| HookAnswer {
            additional_context: Some(context),
            ..HookAnswer::default()
        }),
        _ => None,
    };
    answer
        .map(Some)
        .ok_or_else(|| bad(format!("not an answer the standard has for {event}")))
}

/// Any `deny` stands, and drops the text the event's hooks had for a prompt that goes nowhere;
/// an `allow` never overrides what a person's hook decided.
fn add(event: HookEvent, answer: &mut HookAnswer, said: Vec<HookAnswer>) {
    let is = |one: &HookAnswer, decision| one.decision == Some(decision);
    let refusals = said.iter().filter(|one| is(one, HookDecision::Deny));
    if let Some(reason) = joined(refusals.filter_map(|one| one.reason.clone())) {
        let context = answer.additional_context.take();
        *answer = HookAnswer {
            additional_context: context.filter(|_| event != HookEvent::UserPromptSubmit),
            ..denied(reason)
        };
        return;
    }
    if answer.decision.is_none() && said.iter().any(|one| is(one, HookDecision::Allow)) {
        answer.decision = Some(HookDecision::Allow);
    }
    let held = answer.additional_context.take();
    let more = said.into_iter().filter_map(|one| one.additional_context);
    answer.additional_context = joined(held.into_iter().chain(more));
}

fn joined(texts: impl Iterator<Item = String>) -> Option<String> {
    let texts: Vec<String> = texts.collect();
    (!texts.is_empty()).then(|| texts.join("\n\n"))
}

/// What the standard has a handler read of `input`, and no member it does not define: `cwd`
/// stands for a directory the event does not name.
fn input_of(input: &HookInput, cwd: Option<&str>) -> Result<Map<String, Value>, String> {
    let event = input.event();
    match input {
        HookInput::Prompt(said) => {
            let mut fields = common(event, &said.envelope, cwd)?;
            fields.insert("prompt".into(), said.prompt.clone().into());
            Ok(fields)
        }
        HookInput::Start(start) => common(event, &start.envelope, cwd),
        HookInput::Tool(input) => tool_event(input, cwd),
        _ => Err("the event is not one of the standard's".into()),
    }
}

fn common(
    event: HookEvent,
    envelope: &RaisedEnvelope,
    cwd: Option<&str>,
) -> Result<Map<String, Value>, String> {
    let session = envelope.session_id.as_ref();
    let session = session
        .or(envelope.agent_session_id.as_ref())
        .ok_or("the event names no session, which the standard requires")?;
    let cwd = envelope
        .cwd
        .as_deref()
        .or(cwd)
        .filter(|cwd| Path::new(cwd).is_absolute())
        .ok_or("the event names no absolute directory, which the standard requires")?;
    let fields = json!({"hook_event_name": event.as_str(), "session_id": session, "cwd": cwd});
    serde_json::from_value(fields).map_err(|error| error.to_string())
}

fn tool_event(input: &ToolHookInput, cwd: Option<&str>) -> Result<Map<String, Value>, String> {
    let call = input.call();
    let mut fields = common(input.event(), &call.envelope, cwd)?;
    fields.insert("tool_use_id".into(), call.tool_use_id.clone().into());
    fields.insert("tool_name".into(), call.tool_name.clone().into());
    fields.insert("tool_input".into(), call.tool_input.clone());
    let has_run = match input {
        ToolHookInput::PostToolUse(ended) => {
            fields.insert("tool_result".into(), ended.tool_result.clone());
            true
        }
        _ => false,
    };
    if let Some(profile) = call
        .tool_profile
        .as_ref()
        .and_then(|one| profile(one, has_run))
    {
        fields.insert("tool_profile".into(), profile);
    }
    Ok(fields)
}

/// The profile where the standard's own shape can say the call, else none: after a call it
/// requires a `result`.
fn profile(profile: &ToolProfile, has_run: bool) -> Option<Value> {
    let is_absolute = |path: &String| Path::new(path).is_absolute();
    let fits = match profile {
        ToolProfile::FileRead { input, result } => {
            is_absolute(&input.path) && result.as_ref().is_none_or(is_typed)
        }
        ToolProfile::FileModify { input, .. } => {
            !input.operations.is_empty()
                && input.operations.iter().all(|operation| match operation {
                    FileOperation::Edit { path }
                    | FileOperation::Write { path }
                    | FileOperation::Delete { path } => is_absolute(path),
                    FileOperation::Move { from, to } => is_absolute(from) && is_absolute(to),
                    _ => false,
                })
        }
        ToolProfile::WebFetch { input, .. } => {
            let scheme = input.url.split_once("://").map(|(scheme, _)| scheme);
            scheme.is_some_and(|scheme| {
                ["http", "https"]
                    .iter()
                    .any(|web| scheme.eq_ignore_ascii_case(web))
            })
        }
        ToolProfile::WebSearch { input, result } => {
            !input.queries.is_empty()
                && match result {
                    Some(WebSearchResult::Found { items }) => {
                        items.iter().all(|item| !item.url.is_empty())
                    }
                    _ => true,
                }
        }
        _ => true,
    };
    let mut written = serde_json::to_value(profile).ok().filter(|_| fits)?;
    if matches!(profile, ToolProfile::Mcp { .. }) {
        written["input"].as_object_mut()?.remove("server");
    }
    (written.get("result").is_some() == has_run).then_some(written)
}

fn is_typed(read: &FileReadResult) -> bool {
    let FileReadResult::Read { content } = read else {
        return true;
    };
    content.iter().all(|one| match one {
        ProfileContent::Binary { media_type, .. } => !media_type.is_empty(),
        _ => true,
    })
}

#[cfg(test)]
mod tests;
