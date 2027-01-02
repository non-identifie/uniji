//! What one item of an Orca session's journal is in a Uniji transcript. An item is its whole
//! current state, revised in place, so each maps on its own. The Orca backend page § Transcript

use std::path::Path;

use serde_json::Value;
use uniji_protocol::entry::{Delivery, EntryBody, ErrorBody, SESSION_FAILURE, mark_delivery, v2};
use uniji_protocol::prompt::STOP_ERROR;
use uniji_server::transcript::END_TURN;

use crate::failures;
use crate::tools::{self, Call, Drawn, Plan};

/// What a journal item becomes.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Mapped {
    /// An entry, replaced in place when the item is revised.
    Entry(Box<EntryBody>),
    Call(Box<Call>),
    /// A `diff` item, and the `callId` of the call it repeats.
    Diff {
        owner: Option<String>,
        edit: Box<v2::ToolCallUpdate>,
    },
    Plan(Plan),
    /// A turn opened, under Orca's `turnId`.
    TurnRunning(String),
    /// A turn ended, with the stop reason it ends on.
    TurnEnded(String),
    /// A `status` row's words, said once and never recorded.
    Notice(Box<v2::Notice>),
    /// Nothing the transcript shows: Orca's own cards, kinds this build does not know.
    Skipped,
}

/// The entry kinds the mapping records, as the backends table reads them.
pub(crate) const ENTRY_KINDS: &[&str] = &[
    "user_message",
    "agent_message",
    "agent_thought",
    "tool_call_update",
    "terminal_update",
    "plan_update",
    "compaction_update",
    "_sh.uniji/error",
    "_sh.uniji/turn_end",
    "_sh.uniji/permission",
    "_sh.uniji/elicitation",
];

/// A sub-agent's rows share its root's journal, and are not the root's transcript.
pub(crate) fn is_root(item: &Value) -> bool {
    item.get("agentId").is_none_or(Value::is_null)
}

/// Where the item sits: creation sequence, then the write's index. A revision keeps it.
/// `agent-session-journal-position.ts`
pub(crate) fn position(item: &Value) -> (u64, u64) {
    (
        item["sequence"].as_u64().unwrap_or_default(),
        item["sequenceIndex"].as_u64().unwrap_or_default(),
    )
}

/// An `approval` or `question`, which [`crate::asks`] maps.
pub(crate) fn is_ask(item: &Value) -> bool {
    matches!(item["body"]["kind"].as_str(), Some("approval" | "question"))
}

/// What an `image-ref` block shows, which [`crate::media::Media::image`] answers.
pub(crate) type Picture<'a> = &'a dyn Fn(&Value) -> Option<v2::ContentBlock>;

pub(crate) fn map(item: &Value, picture: Picture<'_>) -> Mapped {
    let id = item["itemId"].as_str().unwrap_or_default();
    let body = &item["body"];
    match body["kind"].as_str() {
        Some("message") => message(id, body, picture),
        Some("tool-call") => tool_call(id, body),
        Some("diff") => diff(id, body),
        Some("status") => status(id, body),
        Some("turn") => turn(body),
        _ => Mapped::Skipped,
    }
}

/// A message's text and images, in the order Orca holds them.
fn content(body: &Value, picture: Picture<'_>) -> Vec<v2::ContentBlock> {
    blocks(body)
        .filter_map(|block| match block["type"].as_str() {
            Some("text") => block["text"]
                .as_str()
                .map(|text| v2::ContentBlock::from(text.to_string())),
            Some("image-ref") => picture(block),
            _ => None,
        })
        .collect()
}

/// The sub-agents a root message's blocks name, each by its id and label.
pub(crate) fn subagents(item: &Value) -> impl Iterator<Item = (String, String)> + '_ {
    blocks(&item["body"])
        .flat_map(|block| match block["type"].as_str() {
            Some("subagent") => std::slice::from_ref(block),
            Some("subagent-group") => block["agents"].as_array().map_or(&[][..], Vec::as_slice),
            _ => &[],
        })
        .filter_map(|agent| {
            let id = agent["id"].as_str()?;
            Some((id.to_string(), agent["label"].as_str()?.to_string()))
        })
}

fn blocks(body: &Value) -> impl Iterator<Item = &Value> {
    body["blocks"].as_array().into_iter().flatten()
}

/// A message's text blocks, a line apart.
pub(crate) fn prose(body: &Value) -> String {
    let texts: Vec<&str> = blocks(body)
        .filter(|block| block["type"] == "text")
        .filter_map(|block| block["text"].as_str())
        .collect();
    texts.join("\n")
}

fn message(id: &str, body: &Value, picture: Picture<'_>) -> Mapped {
    let content = content(body, picture);
    // A prompt is answered once its entry is held, so one of images alone needs an entry too.
    let pictured = body["role"] == "user" && blocks(body).any(|block| block["type"] == "image-ref");
    if content.is_empty() && !pictured {
        return Mapped::Skipped;
    }
    let entry = match body["role"].as_str() {
        Some("user") => EntryBody::UserMessage(user_message(id, body, content)),
        Some("assistant") => EntryBody::AgentMessage(v2::AgentMessage::new(id).content(content)),
        Some("reasoning") => EntryBody::AgentThought(v2::AgentThought::new(id).content(content)),
        _ => return Mapped::Skipped,
    };
    Mapped::Entry(Box::new(entry))
}

/// A person's message, or an automation's, which `origin` marks.
fn user_message(id: &str, body: &Value, mut content: Vec<v2::ContentBlock>) -> v2::UserMessage {
    let run = &body["automationRun"];
    let name = (body["origin"] == "automation-run")
        .then(|| run["automation"]["name"].as_str())
        .flatten()
        .filter(|name| !name.trim().is_empty());
    let Some(name) = name else {
        return v2::UserMessage::new(id).content(content);
    };
    // Past the saved prompt is `automationRunPrompt`'s header for the agent, then the event fenced,
    // whose facts `automationRun.event` also holds.
    if let Some(v2::ContentBlock::Text(text)) = content.first_mut()
        && let Some(units) = run["instructionsLength"].as_u64()
    {
        text.text.truncate(utf16_end(&text.text, units));
    }
    content.extend(quoted_event(&run["event"]).map(v2::ContentBlock::from));
    let name = name.to_string();
    mark_delivery(
        v2::UserMessage::new(id).content(content),
        &Delivery { name, hook: false },
    )
}

/// Who and where the event came from, then its words; `None` when the run records none of them.
fn quoted_event(event: &Value) -> Option<String> {
    let lines: Vec<String> = [
        ("From: ", "actor"),
        ("Where: ", "place"),
        ("Link: ", "url"),
        ("", "text"),
    ]
    .into_iter()
    .filter_map(|(label, field)| {
        let value = event[field].as_str().filter(|value| !value.is_empty())?;
        Some(format!("{label}{value}"))
    })
    .collect();
    (!lines.is_empty()).then(|| lines.join("\n"))
}

/// Where `units` UTF-16 code units of `text` end, as JavaScript counts them.
fn utf16_end(text: &str, units: u64) -> usize {
    let mut seen = 0;
    text.char_indices()
        .find(|(_, character)| {
            let past = seen >= units;
            seen += character.len_utf16() as u64;
            past
        })
        .map_or(text.len(), |(at, _)| at)
}

fn tool_call(id: &str, body: &Value) -> Mapped {
    match tools::draw(id, body) {
        Drawn::Call(call) => Mapped::Call(call),
        Drawn::Plan(plan) => Mapped::Plan(plan),
        Drawn::Nothing => Mapped::Skipped,
    }
}

fn diff(id: &str, body: &Value) -> Mapped {
    let Some(named) = body["path"].as_str() else {
        return Mapped::Skipped;
    };
    let mut call = v2::ToolCallUpdate::new(id.to_string())
        .kind(v2::ToolKind::Edit)
        .title(format!("Edit {named}"))
        .status(v2::ToolCallStatus::Completed);
    if let Some(patch) = body["patch"]["head"].as_str() {
        // Over several files `path` is a count, and `paths` names them.
        let path = body["paths"][0].as_str().unwrap_or(named);
        let diff = uniji_server::diff::unified_diff(Path::new(path), patch);
        call = call.content(vec![v2::ToolCallContent::from(diff)]);
    }
    Mapped::Diff {
        owner: tools::companion_owner(id),
        edit: Box::new(call),
    }
}

/// Codex's plan arrives as the frame it sent, which Orca reads as an `update_plan` call.
fn codex_plan(body: &Value) -> Option<Plan> {
    let frame = &body["providerFrame"];
    if frame["provider"] != "codex" || frame["kind"] != "notification:turn/plan/updated" {
        return None;
    }
    let payload = serde_json::from_str(frame["payload"]["head"].as_str()?).ok()?;
    tools::plan("update_plan", &payload)
}

/// The row Orca writes for a provider frame it has no words for, which its own clients hide.
/// `isWordlessProviderFrame` in `native-chat-provider-frame-summary.ts`
fn wordless(body: &Value, text: &str) -> bool {
    let frame = &body["providerFrame"];
    let (Some(provider), Some(kind)) = (frame["provider"].as_str(), frame["kind"].as_str()) else {
        return false;
    };
    ["tone", "presentation", "failure"]
        .iter()
        .all(|member| body.get(member).is_none())
        && !kind.starts_with("request:")
        && !(provider == "claude" && kind == "message:system:local_command_output")
        && text == format!("{provider} · {kind}")
}

fn status(id: &str, body: &Value) -> Mapped {
    if let Some(plan) = codex_plan(body) {
        return Mapped::Plan(plan);
    }
    let failure = body.get("failure").filter(|failure| !failure.is_null());
    let text = body["text"].as_str().filter(|text| !text.is_empty());
    // The protocol's transcript page records no failure that is only a warning, such as a retry.
    let warning = body["tone"] == "warning"
        || failure.is_some_and(|failure| failure["kind"] == "providerRetrying");
    if !warning && (failure.is_some() || body["tone"] == "error") {
        let Some(text) = text else {
            return Mapped::Skipped;
        };
        let typed = failure.map(failures::typed);
        return Mapped::Entry(Box::new(EntryBody::Error(ErrorBody {
            message: text.to_string(),
            code: typed.is_some().then(|| SESSION_FAILURE.to_string()),
            failure: typed,
        })));
    }
    if body["presentation"] == "compaction" {
        let compaction =
            v2::CompactionUpdate::new(id.to_string()).status(v2::CompactionStatus::Completed);
        return Mapped::Entry(Box::new(EntryBody::CompactionUpdate(compaction)));
    }
    let Some(text) = text.filter(|text| !wordless(body, text)) else {
        return Mapped::Skipped;
    };
    let severity = if warning {
        v2::NoticeSeverity::Warning
    } else {
        v2::NoticeSeverity::Info
    };
    Mapped::Notice(Box::new(v2::Notice::new(severity, text)))
}

fn turn(body: &Value) -> Mapped {
    let failed = body["outcome"] == "failure";
    match body["state"].as_str() {
        Some("running") => Mapped::TurnRunning(body["turnId"].as_str().unwrap_or_default().into()),
        Some("completed") if failed => Mapped::TurnEnded(STOP_ERROR.into()),
        Some("completed") => Mapped::TurnEnded(END_TURN.into()),
        Some("interrupted") => Mapped::TurnEnded("cancelled".into()),
        Some(_) => Mapped::TurnEnded(STOP_ERROR.into()),
        None => Mapped::Skipped,
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn mapped(item: &Value) -> Mapped {
        map(item, &|block| {
            crate::media::Media::default().image("s", block)
        })
    }

    fn entry(mapped: Mapped) -> EntryBody {
        match mapped {
            Mapped::Entry(body) => *body,
            other => panic!("an entry, not {other:?}"),
        }
    }

    fn item(body: &Value) -> Value {
        json!({"itemId": "i1", "revision": 1, "sequence": 4, "observedAt": 1, "body": body})
    }

    #[test]
    fn messages_map_by_role() {
        let said = |role: &str| {
            mapped(&item(&json!({"kind": "message", "role": role,
                "blocks": [{"type": "text", "text": "hi"}, {"type": "image-ref", "path": "/a.png"}]})))
        };
        assert!(
            matches!(entry(said("user")), EntryBody::UserMessage(message) if message.message_id.to_string() == "i1")
        );
        assert!(matches!(
            entry(said("assistant")),
            EntryBody::AgentMessage(_)
        ));
        assert!(matches!(
            entry(said("reasoning")),
            EntryBody::AgentThought(_)
        ));
        assert_eq!(said("tool"), Mapped::Skipped);
    }

    #[test]
    fn a_diff_is_an_edit() {
        let Mapped::Diff {
            owner: None,
            edit: call,
        } = mapped(&item(&json!({
            "kind": "diff", "path": "/r/a.txt",
            "patch": {"head": "--- a/a.txt\n+++ b/a.txt\n@@ -1 +1 @@\n-old\n+new\n",
                "byteLength": 1, "digest": "d", "truncated": false},
        })))
        else {
            panic!("an edit");
        };
        let call = serde_json::to_value(call).expect("serialises");
        assert_eq!(call["kind"], "edit");
        assert_eq!(call["content"][0]["type"], "diff");
    }

    #[test]
    fn a_failing_status_is_recorded_and_any_other_is_said() {
        assert!(matches!(
            entry(mapped(&item(&json!({"kind": "status", "text": "Rate limited", "failure": {"kind": "limit"}})))),
            EntryBody::Error(error) if error.message == "Rate limited"
        ));
        assert!(matches!(
            mapped(&item(&json!({"kind": "status", "text": "Compacted"}))),
            Mapped::Notice(notice) if notice.title == "Compacted"
        ));
    }

    #[test]
    fn a_frame_orca_has_no_words_for_is_not_shown() {
        let row = |kind: &str| {
            mapped(&item(
                &json!({"kind": "status", "text": format!("codex · {kind}"),
                "providerFrame": {"provider": "codex", "kind": kind}}),
            ))
        };
        assert_eq!(row("notification:process/exited"), Mapped::Skipped);
        assert!(matches!(row("request:item/tool/call"), Mapped::Notice(_)));
        assert!(matches!(
            mapped(&item(
                &json!({"kind": "status", "text": "Context is nearly full",
                "providerFrame": {"provider": "codex", "kind": "notification:warning"}})
            )),
            Mapped::Notice(_)
        ));
    }

    #[test]
    fn codex_plan_frames_are_plans() {
        let frame = json!({"kind": "status", "text": "Plan updated", "providerFrame": {
            "provider": "codex", "kind": "notification:turn/plan/updated", "payload": {
                "head": r#"{"plan":[{"step":"Read","status":"inProgress"}]}"#,
                "byteLength": 1, "digest": "d", "truncated": false}}});
        let Mapped::Plan(plan) = mapped(&item(&frame)) else {
            panic!("a plan");
        };
        assert_eq!(plan.plan_id, "plan");
        assert_eq!(plan.entries.len(), 1);
    }

    #[test]
    fn turns_open_and_end() {
        let turn = |state: &str, outcome: Option<&str>| {
            let mut body = json!({"kind": "turn", "turnId": "t1", "state": state});
            if let Some(outcome) = outcome {
                body["outcome"] = outcome.into();
            }
            mapped(&item(&body))
        };
        assert_eq!(turn("running", None), Mapped::TurnRunning("t1".into()));
        assert_eq!(
            turn("completed", None),
            Mapped::TurnEnded("end_turn".into())
        );
        assert_eq!(
            turn("completed", Some("failure")),
            Mapped::TurnEnded("error".into())
        );
        assert_eq!(
            turn("interrupted", None),
            Mapped::TurnEnded("cancelled".into())
        );
        assert_eq!(
            turn("unverifiable", None),
            Mapped::TurnEnded("error".into())
        );
    }

    #[test]
    fn an_unknown_kind_is_skipped() {
        assert_eq!(
            mapped(&item(&json!({"kind": "agent-handoff"}))),
            Mapped::Skipped
        );
        assert_eq!(mapped(&json!({"itemId": "x"})), Mapped::Skipped);
    }
}
