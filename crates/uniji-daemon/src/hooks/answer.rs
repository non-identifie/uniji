//! What a hook answered, as each event reads it: one object, whose `decision` and `reason`
//! every event reads the same way. A `reason` that is not text is bad output, except beside a
//! `deny` or an `ask`, which stand with no reason of the hook's.

use serde_json::{Map, Value};
use uniji_config::{HookEvent, HookKind};
use uniji_protocol::daemon::{HookAnswer, HookDecision};

use super::command::{Ended, Failure};

/// What an event that reads a `decision` and its `reason` alone was answered.
pub(super) enum Answer {
    Allow,
    Deny(Option<String>),
    /// The `reason`, as the hook wrote it.
    Continue(String),
}

/// `PreArchive` and `PostWorktreeCreate`: exit 2 denies with stderr as the reason.
pub(super) fn read_guard(event: HookEvent, ended: Ended) -> Result<Answer, Failure> {
    match ended {
        Ended::Denied(reason) => Ok(Answer::Deny(Some(reason))),
        Ended::Answered(stdout) => decided(&stdout, event),
    }
}

/// `Stop` answers "no opinion", or `continue` with a `reason` for the session's agent; a deny
/// has no turn end to refuse.
pub(super) fn read_turn_end(ended: Ended) -> Result<Option<String>, Failure> {
    match ended {
        Ended::Answered(stdout) => Ok(match decided(&stdout, HookEvent::Stop)? {
            Answer::Continue(text) => Some(text),
            Answer::Allow | Answer::Deny(_) => None,
        }),
        Ended::Denied(reason) => Err(Failure::BadOutput(format!(
            "exit 2 denies, which a turn end cannot take ({reason})"
        ))),
    }
}

/// A session that started has nothing to refuse, so its hook says `continue` or nothing.
pub(super) fn read_start(ended: Ended) -> Result<HookAnswer, Failure> {
    let stdout = match ended {
        Ended::Denied(reason) => {
            return Err(Failure::BadOutput(format!(
                "exit 2 denies, which a session that started cannot take ({reason})"
            )));
        }
        Ended::Answered(stdout) => stdout,
    };
    Ok(match decided(&stdout, HookEvent::SessionStart)? {
        Answer::Continue(text) => HookAnswer {
            decision: Some(HookDecision::Continue),
            reason: Some(text.trim().to_string()),
            ..HookAnswer::default()
        },
        Answer::Allow | Answer::Deny(_) => HookAnswer::default(),
    })
}

/// `PreToolUse` and `UserPromptSubmit`. A `deny` or an `ask` stands whatever else the object
/// carries: reading it as bad output would let the call or the prompt through.
pub(super) fn read_gate(event: HookEvent, ended: Ended) -> Result<HookAnswer, Failure> {
    let on_call = event == HookEvent::PreToolUse;
    let stdout = match ended {
        Ended::Denied(reason) => return Ok(denied(reason)),
        Ended::Answered(stdout) => stdout,
    };
    let fields = object(&stdout)?;
    let decision = match fields.get("decision") {
        None => None,
        Some(word) => match word.as_str() {
            Some("allow") => Some(HookDecision::Allow),
            Some("ask") if on_call => Some(HookDecision::Ask),
            Some("deny") => {
                let reason = text(&fields, "reason").ok().flatten();
                let unsaid = if on_call { "call" } else { "prompt" };
                let context = on_call.then(|| text(&fields, "additional_context").ok().flatten());
                return Ok(HookAnswer {
                    additional_context: context.flatten(),
                    ..denied(reason.unwrap_or_else(|| format!("the hook denied the {unsaid}")))
                });
            }
            _ => return Err(meaningless(word, event)),
        },
    };
    let read = || {
        only(
            &fields,
            event,
            &["decision", "reason", "updated_input", "additional_context"],
        )?;
        let updated_input = if on_call {
            fields
                .get("updated_input")
                .filter(|input| !input.is_null())
                .cloned()
        } else {
            new_prompt(&fields)?
        };
        Ok(HookAnswer {
            decision,
            reason: text(&fields, "reason")?,
            updated_input,
            additional_context: text(&fields, "additional_context")?,
        })
    };
    match read() {
        Err(_) if decision == Some(HookDecision::Ask) => Ok(HookAnswer {
            decision,
            reason: text(&fields, "reason").unwrap_or_default(),
            ..HookAnswer::default()
        }),
        read => read,
    }
}

/// `PostToolUse`: the call has run, so only context for the model is left to give.
pub(super) fn read_after(ended: Ended) -> Result<HookAnswer, Failure> {
    let stdout = match ended {
        Ended::Denied(reason) => {
            return Err(Failure::BadOutput(format!(
                "exit 2 denies, which a call that ran cannot take ({reason})"
            )));
        }
        Ended::Answered(stdout) => stdout,
    };
    let fields = object(&stdout)?;
    only(&fields, HookEvent::PostToolUse, &["additional_context"])?;
    Ok(HookAnswer {
        additional_context: text(&fields, "additional_context")?,
        ..HookAnswer::default()
    })
}

pub(super) fn denied(reason: String) -> HookAnswer {
    HookAnswer {
        decision: Some(HookDecision::Deny),
        reason: Some(reason),
        ..HookAnswer::default()
    }
}

/// `continue` is read where a turn can start, and `deny` on a guard.
fn decided(stdout: &str, event: HookEvent) -> Result<Answer, Failure> {
    let fields = object(stdout)?;
    only(&fields, event, &["decision", "reason"])?;
    let reason = text(&fields, "reason");
    let Some(word) = fields.get("decision") else {
        return reason.map(|_| Answer::Allow);
    };
    match word.as_str() {
        Some("allow") => reason.map(|_| Answer::Allow),
        Some("deny") if event.kind() == HookKind::Guard => {
            Ok(Answer::Deny(reason.unwrap_or_default()))
        }
        Some("continue") if event != HookEvent::PostWorktreeCreate => {
            reason?;
            match fields.get("reason").and_then(Value::as_str) {
                Some(written) if !written.trim().is_empty() => {
                    Ok(Answer::Continue(written.to_string()))
                }
                _ => Err(Failure::BadOutput(
                    "decision \"continue\" has no `reason` text".into(),
                )),
            }
        }
        _ => Err(meaningless(word, event)),
    }
}

/// The prompt's new text to the letter, indentation and all.
fn new_prompt(fields: &Map<String, Value>) -> Result<Option<Value>, Failure> {
    match fields.get("updated_input") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) if text.trim().is_empty() => Err(Failure::BadOutput(
            "`updated_input` is empty; a `deny` drops the prompt".into(),
        )),
        Some(text @ Value::String(_)) => Ok(Some(text.clone())),
        Some(other) => Err(Failure::BadOutput(format!(
            "`updated_input` {other} is not text"
        ))),
    }
}

fn meaningless(decision: &Value, event: HookEvent) -> Failure {
    Failure::BadOutput(format!("decision {decision} has no meaning on {event}"))
}

/// No output is no opinion, as an empty object is.
fn object(stdout: &str) -> Result<Map<String, Value>, Failure> {
    let stdout = stdout.trim();
    if stdout.is_empty() {
        return Ok(Map::new());
    }
    serde_json::from_str(stdout)
        .map_err(|err| Failure::BadOutput(format!("not a JSON object: {err}")))
}

fn only(fields: &Map<String, Value>, event: HookEvent, read: &[&str]) -> Result<(), Failure> {
    match fields.keys().find(|key| !read.contains(&key.as_str())) {
        Some(key) => Err(Failure::BadOutput(format!(
            "`{key}` is not read on {event}"
        ))),
        None => Ok(()),
    }
}

fn text(fields: &Map<String, Value>, key: &str) -> Result<Option<String>, Failure> {
    match fields.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) => {
            Ok(Some(text.trim().to_string()).filter(|text| !text.is_empty()))
        }
        Some(other) => Err(Failure::BadOutput(format!("`{key}` {other} is not text"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The decision one event took from `stdout`, or why it is bad output.
    fn read(event: HookEvent, stdout: &str) -> Result<Option<HookDecision>, Failure> {
        let ended = Ended::Answered(stdout.to_string());
        let guard = |answer| match answer {
            Answer::Allow => Some(HookDecision::Allow),
            Answer::Deny(_) => Some(HookDecision::Deny),
            Answer::Continue(_) => Some(HookDecision::Continue),
        };
        match event {
            HookEvent::PreArchive | HookEvent::PostWorktreeCreate => {
                read_guard(event, ended).map(guard)
            }
            HookEvent::Stop => {
                read_turn_end(ended).map(|text| text.map(|_| HookDecision::Continue))
            }
            HookEvent::SessionStart => read_start(ended).map(|answer| answer.decision),
            HookEvent::PostToolUse => read_after(ended).map(|answer| answer.decision),
            _ => read_gate(event, ended).map(|answer| answer.decision),
        }
    }

    const EVENTS: [HookEvent; 7] = [
        HookEvent::PreArchive,
        HookEvent::PostWorktreeCreate,
        HookEvent::Stop,
        HookEvent::SessionStart,
        HookEvent::PreToolUse,
        HookEvent::PostToolUse,
        HookEvent::UserPromptSubmit,
    ];

    #[test]
    fn a_reason_that_is_not_text_reads_the_same_on_every_event() {
        for event in EVENTS {
            for answer in [
                r#"{"reason": 5}"#,
                r#"{"decision": "allow", "reason": 5}"#,
                r#"{"decision": "continue", "reason": 5}"#,
            ] {
                assert!(read(event, answer).is_err(), "{event} {answer}");
            }
            let denied = read(event, r#"{"decision": "deny", "reason": 5}"#).ok();
            let stands = event.kind() == HookKind::Guard;
            assert_eq!(
                denied,
                stands.then_some(Some(HookDecision::Deny)),
                "{event}"
            );
        }
        let asked = read(HookEvent::PreToolUse, r#"{"decision": "ask", "reason": 5}"#);
        assert_eq!(asked.ok(), Some(Some(HookDecision::Ask)));
    }
}
