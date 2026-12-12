//! The message a skill leaves in its own session's transcript, as a no-op shell
//! call.

use std::collections::HashMap;

use serde_json::Value;

#[derive(Default)]
struct Call<'a> {
    kind: Option<&'a str>,
    command: Option<&'a str>,
    status: Option<&'a str>,
    recorded_at: u64,
}

/// When a `GET …/history/page` page last ran the archive signal. Only tool
/// calls are looked at: a prompt or a reply holding the same text is another
/// update kind.
pub(crate) fn archive_signal(page: &Value) -> Option<u64> {
    let mut calls: HashMap<&str, Call> = HashMap::new();
    for entry in page.get("entries").and_then(Value::as_array)? {
        let Some(update) = entry.pointer("/params/update") else {
            continue;
        };
        let text = |key: &str| update.get(key).and_then(Value::as_str);
        // hydra pages by `prompt_received` alone, so a page can span a turn the
        // agent opened itself (`pageBefore`, `dist/daemon.js`, hydra-acp 0.1.207).
        if text("sessionUpdate") == Some("_hydra_turn_started") {
            calls.clear();
            continue;
        }
        if !matches!(
            text("sessionUpdate"),
            Some("tool_call" | "tool_call_update")
        ) {
            continue;
        }
        let Some(id) = text("toolCallId") else {
            continue;
        };
        let call = calls.entry(id).or_default();
        call.kind = text("kind").or(call.kind);
        call.status = text("status").or(call.status);
        call.command = update
            .pointer("/rawInput/command")
            .and_then(Value::as_str)
            .or(call.command);
        call.recorded_at = entry
            .get("recordedAt")
            .and_then(Value::as_u64)
            .unwrap_or(call.recorded_at);
    }
    calls
        .values()
        .filter(|call| call.kind == Some("execute") && call.status == Some("completed"))
        .filter(|call| call.command.and_then(verb) == Some("archive"))
        .map(|call| call.recorded_at)
        .max()
}

/// Hand-matches `^: uniji-signal ([a-z-]+)(?: '(\{.*\})')?$`.
fn verb(command: &str) -> Option<&str> {
    let signal = command.strip_prefix(": uniji-signal ")?;
    let (verb, payload) = match signal.split_once(' ') {
        Some((verb, payload)) => (verb, Some(payload)),
        None => (signal, None),
    };
    let named = !verb.is_empty()
        && verb
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte == b'-');
    let well_formed = payload.is_none_or(|payload| {
        payload
            .strip_prefix("'{")
            .and_then(|rest| rest.strip_suffix("}'"))
            .is_some_and(|body| !body.contains('\n'))
    });
    (named && well_formed).then_some(verb)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    const RECORDED_AT: u64 = 1_793_866_171_445;

    fn entry(update: &Value, recorded_at: u64) -> Value {
        json!({
            "method": "session/update",
            "params": {"sessionId": "s", "update": update},
            "recordedAt": recorded_at,
            "seq": recorded_at,
        })
    }

    /// The update sequence the spike recorded, with `command` and `kind` set.
    fn page(command: &str, kind: &str) -> Value {
        json!({"hasMore": false, "entries": [
            entry(&json!({"sessionUpdate": "tool_call", "toolCallId": "t", "name": "Bash",
                "rawInput": {}, "status": "pending", "title": "Terminal", "kind": kind}), RECORDED_AT - 2),
            entry(&json!({"sessionUpdate": "tool_call_update", "toolCallId": "t",
                "rawInput": {"command": command}, "title": command}), RECORDED_AT - 1),
            entry(&json!({"sessionUpdate": "tool_call_update", "toolCallId": "t",
                "status": "completed", "rawOutput": "(Bash completed with no output)"}), RECORDED_AT),
        ]})
    }

    #[test]
    fn the_recorded_sequence_is_a_signal_stamped_when_it_completed() {
        assert_eq!(
            archive_signal(&page(": uniji-signal archive", "execute")),
            Some(RECORDED_AT)
        );
    }

    #[test]
    fn a_payload_is_allowed() {
        assert_eq!(
            archive_signal(&page(
                r#": uniji-signal archive '{"reason":"done"}'"#,
                "execute"
            )),
            Some(RECORDED_AT)
        );
        assert_eq!(
            archive_signal(&page(": uniji-signal archive '{}'", "execute")),
            Some(RECORDED_AT)
        );
    }

    #[test]
    fn a_command_that_does_not_match_in_full_is_no_signal() {
        for command in [
            ": uniji-signal archive ",
            ": uniji-signal  archive",
            ": uniji-signal archive  '{}'",
            ": uniji-signal ARCHIVE",
            ": uniji-signal ",
            ": uniji-signal archive now",
            ": uniji-signal archive {}",
            ": uniji-signal archive '{'",
            ": uniji-signal archive '{\n}'",
            ": uniji-signal archived",
            ": uniji-signal attention",
            "printf '%s\\n' ': uniji-signal archive'",
            "echo x; : uniji-signal archive",
        ] {
            assert_eq!(archive_signal(&page(command, "execute")), None, "{command}");
        }
    }

    #[test]
    fn another_tool_kind_is_no_signal() {
        assert_eq!(
            archive_signal(&page(": uniji-signal archive", "read")),
            None
        );
    }

    #[test]
    fn a_call_before_a_turn_the_agent_opened_itself_is_no_signal() {
        let mut signalled = page(": uniji-signal archive", "execute");
        let entries = signalled["entries"].as_array_mut().expect("entries");
        entries.push(entry(
            &json!({"sessionUpdate": "_hydra_turn_started", "messageId": "m"}),
            RECORDED_AT + 1,
        ));

        assert_eq!(archive_signal(&signalled), None);
    }

    #[test]
    fn a_page_without_entries_is_no_signal() {
        assert_eq!(archive_signal(&json!({})), None);
    }
}
