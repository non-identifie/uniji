//! The hooks of an event that a caller may ask for, run in the file's order and read into one
//! answer. The daemon runs them for a request or for what it saw itself, and a program with no
//! daemon to ask runs them alone.

use std::path::Path;
use std::sync::Arc;

use serde_json::Value;
use tokio::time::Instant;
use uniji_config::{Handler, Hook, HookEvent, HookInput, HookKind, OnFailure};
use uniji_protocol::daemon::{HookAnswer, HookDecision, HookFailure, RunHooksResponse};

use super::answer::{denied, read_after, read_gate, read_start};
use super::command::{Door, Ended, Failure, still_there};
use super::contributed::Step;
use super::portable;
use crate::agent_plugins::Found;
use crate::state::SharedState;

/// What the hooks of agent plugins need to know of whoever asks for an event's hooks.
#[derive(Debug, Clone, Copy, Default)]
pub struct Caller<'a> {
    /// The directory the agent itself runs in, read where the event names none.
    pub cwd: Option<&'a str>,
    /// When it stops waiting. The plugins' hooks end before it, so what a person's own hooks
    /// answered is not lost with them.
    pub until: Option<Instant>,
}

/// Runs the hooks of `declared` that `input` reaches, one after the other, as a program with no
/// daemon does: the `command` ones alone, since only a daemon runs the others. On a guard's event
/// each of those is a hook that failed; on any other it is skipped.
///
/// A guard's first `deny` or `ask` ends the run, and an `updated_input` is what the hooks after
/// it read; an `allow` given before it, for the input it replaced, stands only if the hook that
/// rewrote says `allow` too. On any other event every hook runs, and the first `continue` is
/// kept. A hook that fails has no opinion unless a guard's entry says `on-failure = "deny"`, and
/// is named among the failures either way.
///
/// The hooks of `plugins` run after them, unless one refused.
///
/// `socket` is the daemon a command finds in `UNIJI_SOCKET`, where there is one.
pub async fn run_alone(
    declared: &[Hook],
    plugins: &Found,
    input: HookInput,
    caller: Caller<'_>,
    socket: Option<&Path>,
) -> RunHooksResponse {
    let door = Door {
        socket,
        ..Door::default()
    };
    run(declared, (plugins, &[]), input, caller, door, None).await
}

/// [`run_alone`], with every handler when there is a `daemon` to run it, and after them all what
/// extensions contribute, unless a hook before them refused or asked.
pub(super) async fn run(
    declared: &[Hook],
    (plugins, contributed): (&Found, &[Step<'_>]),
    mut input: HookInput,
    caller: Caller<'_>,
    door: Door<'_>,
    daemon: Option<&Arc<SharedState>>,
) -> RunHooksResponse {
    // Chosen before any rewrite, which may drop the profile of what is still the same call.
    let reached: Vec<&Step<'_>> = contributed
        .iter()
        .filter(|step| input.reaches(&step.hook))
        .collect();
    let steps: Vec<Step<'_>> = declared
        .iter()
        .filter(|hook| input.reaches(hook))
        .map(Step::from)
        .collect();
    let mut ran = RunHooksResponse::default();
    for step in &steps {
        if take(step, &mut input, door, daemon, &mut ran).await {
            break;
        }
    }
    if ran.answer.decision != Some(HookDecision::Deny) {
        portable::requested(plugins, &input, caller, door, &mut ran).await;
    }
    if matches!(
        ran.answer.decision,
        Some(HookDecision::Deny | HookDecision::Ask)
    ) {
        return ran;
    }
    for step in reached {
        let step = step.within(caller.until);
        if take(&step, &mut input, door, daemon, &mut ran).await {
            break;
        }
    }
    ran
}

/// Runs one hook on `input`, which it may rewrite, and adds what it said to `ran`; true when it
/// ends the run.
async fn take(
    step: &Step<'_>,
    input: &mut HookInput,
    door: Door<'_>,
    daemon: Option<&Arc<SharedState>>,
    ran: &mut RunHooksResponse,
) -> bool {
    let Some(ended) = answered(step, input, door, daemon).await else {
        return false;
    };
    let answer = ended
        .and_then(|ended| read(input, ended))
        .unwrap_or_else(|failure| {
            tracing::warn!(
                event = %step.hook.event,
                hook = step.spelling(),
                session = input.session_id(),
                "a hook {failure}"
            );
            let failure = HookFailure {
                hook: step.spelling().to_string(),
                detail: failure.to_string(),
            };
            let read = match step.hook.failure() {
                OnFailure::Deny if !matches!(input, HookInput::Start(_)) => {
                    denied(format!("the hook `{}` {}", failure.hook, failure.detail))
                }
                _ => HookAnswer::default(),
            };
            ran.failures.push(failure);
            read
        });
    if let Some(rewritten) = &answer.updated_input {
        rewrite(input, rewritten);
    }
    add(&mut ran.answer, answer)
}

/// How one hook's handler ended, a `followup`'s and a side chat's said as a command's would be.
/// `None` for one that does not run here.
async fn answered(
    step: &Step<'_>,
    input: &HookInput,
    door: Door<'_>,
    daemon: Option<&Arc<SharedState>>,
) -> Option<Result<Ended, Failure>> {
    let sent = |text: String| {
        let starts = matches!(input, HookInput::Start(start) if start.source.can_start_a_turn());
        let answer = serde_json::json!({"decision": "continue", "reason": text});
        starts.then(|| Ok(Ended::Answered(answer.to_string())))
    };
    match (step.hook.handler(), daemon) {
        (None | Some(Handler::Command(_)), _) | (Some(Handler::McpTool(_)), Some(_)) => {
            let fed = match input.to_object() {
                Ok(fed) => Value::Object(fed).to_string(),
                Err(error) => return Some(Err(Failure::Crashed(error.to_string()))),
            };
            let cwd = still_there(input.cwd().map(Path::new), step.hook.event);
            Some(step.feed(&fed, cwd, door).await)
        }
        (Some(Handler::Followup(text)), Some(_)) => sent(text.to_string()),
        (Some(Handler::Skill(skill)), Some(_)) => sent(super::skill_prompt(skill)),
        (Some(Handler::SideChat(chat)), Some(state)) => {
            let source = crate::side_chat::Source::of(state, input).await;
            let reply = Box::pin(super::side_chat_reply(state, &step.hook, chat, source)).await;
            Some(reply.map(|reply| Ended::Answered(reply.trim().to_string())))
        }
        _ if input.event().kind() == HookKind::Guard => Some(Err(Failure::NoDaemon)),
        // Skipped with no daemon, which the caller says.
        _ => None,
    }
}

fn read(input: &HookInput, ended: Ended) -> Result<HookAnswer, Failure> {
    match input {
        HookInput::Tool(_) if input.event() == HookEvent::PostToolUse => read_after(ended),
        HookInput::Start(start) => {
            let answer = read_start(ended)?;
            if answer.decision.is_some() && !start.source.can_start_a_turn() {
                tracing::info!(
                    session = start.envelope.session_id,
                    "a hook's prompt is dropped: a resumed session spends no turn"
                );
                return Ok(HookAnswer::default());
            }
            Ok(answer)
        }
        _ => read_gate(input.event(), ended),
    }
}

fn rewrite(input: &mut HookInput, rewritten: &Value) {
    match input {
        HookInput::Tool(input) => input.call_mut().rewrite(rewritten.clone()),
        HookInput::Prompt(input) => {
            if let Some(text) = rewritten.as_str() {
                input.prompt = text.to_string();
            }
        }
        _ => {}
    }
}

/// Adds one hook's answer to what the ones before it said; true when it ends the run.
fn add(answer: &mut HookAnswer, next: HookAnswer) -> bool {
    if let Some(context) = next.additional_context {
        answer.additional_context = Some(match answer.additional_context.take() {
            Some(held) => format!("{held}\n\n{context}"),
            None => context,
        });
    }
    if answer.decision == Some(HookDecision::Continue) {
        if next.decision.is_some() {
            tracing::warn!("a hook's prompt is dropped: an earlier one is sent");
        }
        return false;
    }
    if next.updated_input.is_some() {
        answer.updated_input = next.updated_input;
        answer.decision = None;
        answer.reason = None;
    }
    if next.decision.is_some() {
        answer.decision = next.decision;
        answer.reason = next.reason;
    }
    match answer.decision {
        Some(HookDecision::Deny) => {
            answer.updated_input = None;
            true
        }
        Some(HookDecision::Ask) => true,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::log_capture::Captured;

    #[tokio::test]
    async fn a_hook_of_a_session_whose_directory_is_gone_runs_and_names_it() {
        let gone = tempfile::tempdir()
            .expect("a directory")
            .path()
            .join("gone");
        let hook: Hook = serde_json::from_value(json!({
            "event": "UserPromptSubmit",
            "command": "sh -c 'exit 2'",
        }))
        .expect("a hook");
        let Value::Object(input) = json!({
            "hook_event_name": "UserPromptSubmit",
            "agent": "claude",
            "session_id": "",
            "cwd": gone,
            "prompt": "go",
        }) else {
            unreachable!("an object");
        };
        let input = HookInput::read(input).expect("an event");
        let (log, _guard) = Captured::start();

        let ran = run_alone(&[hook], &Found::default(), input, Caller::default(), None).await;

        assert_eq!(ran.answer.decision, Some(HookDecision::Deny));
        let log = log.text();
        assert!(log.contains("directory is gone"), "{log}");
        assert!(log.contains(&gone.display().to_string()), "{log}");
    }

    #[tokio::test]
    async fn a_timeout_the_clock_cannot_hold_still_runs_the_hook() {
        let hook: Hook = serde_json::from_value(json!({
            "event": "UserPromptSubmit",
            "command": "sh -c 'exit 2'",
            "timeout": i64::MAX,
        }))
        .expect("a hook");
        let Value::Object(input) = json!({
            "hook_event_name": "UserPromptSubmit",
            "agent": "claude",
            "session_id": "",
            "prompt": "go",
        }) else {
            unreachable!("an object");
        };
        let input = HookInput::read(input).expect("an event");

        let ran = run_alone(&[hook], &Found::default(), input, Caller::default(), None).await;

        assert_eq!(ran.answer.decision, Some(HookDecision::Deny));
    }
}
