//! What a session waits on, as a person reads it, with the arguments that answer it.

use std::fmt::Write as _;

use uniji_protocol::elicitation::{
    ElicitationPropertySchema, ElicitationRequestedNotification, ElicitationSchema, RaisedMode,
    choices, format_words, free_text_for, in_order, title_and_description,
};
use uniji_protocol::entry::{EntryBody, TranscriptEntry, v2};
use uniji_protocol::permission::PermissionRequestedNotification;
use uniji_protocol::session::OpenSessionResponse;
use uniji_server::elicitation::is_secret;

use super::form::SECRET;
use crate::terminal::neutralize;

const NAMES_NOTHING: &str = "The agent asks to go on, and names nothing";

/// Everything pending, each request under its id.
pub(super) fn pending(session: &str, opened: &OpenSessionResponse) -> String {
    let permissions = opened
        .pending_permissions
        .iter()
        .map(|asked| permission(session, asked, &opened.transcript));
    let questions = opened
        .pending_elicitations
        .iter()
        .map(|asked| question(session, asked));
    let requests: Vec<String> = permissions.chain(questions).collect();
    if requests.is_empty() {
        return format!("session {} waits on nothing\n", neutralize(session));
    }
    neutralize(&requests.join("\n")).into_owned()
}

fn permission(
    session: &str,
    asked: &PermissionRequestedNotification,
    transcript: &[TranscriptEntry],
) -> String {
    let title = title(asked, transcript);
    let mut text = format!("permission {}\n", one_line(&asked.permission_id));
    line(&mut text, 1, &title);
    if let Some(description) = &asked.description {
        line(&mut text, 1, description);
    }
    match &asked.subject {
        Some(v2::RequestPermissionSubject::Command(subject)) => {
            if subject.command != title {
                line(&mut text, 1, &format!("command: {}", subject.command));
            }
            line(&mut text, 1, &format!("in: {}", subject.cwd.0.display()));
        }
        Some(v2::RequestPermissionSubject::ToolCall(subject)) => {
            let call = called(&subject.tool_call, transcript);
            for path in paths(call) {
                line(&mut text, 1, &format!("file: {path}"));
            }
            for proposed in proposals(call) {
                line(&mut text, 1, &format!("proposes:\n{proposed}"));
            }
        }
        _ => {}
    }
    for option in &asked.options {
        let id = shell_words::quote(&option.option_id.0).into_owned();
        line(&mut text, 1, &format!("--pick {id}  {}", option.name));
    }
    answers(&mut text, session, &asked.permission_id, "--pick <OPTION>");
    text
}

/// What a permission would allow: its title, else that of the call it names.
pub(super) fn title(
    asked: &PermissionRequestedNotification,
    transcript: &[TranscriptEntry],
) -> String {
    let named = match &asked.subject {
        Some(v2::RequestPermissionSubject::ToolCall(subject)) => {
            let call = called(&subject.tool_call, transcript);
            [call.title.value(), call.name.value()]
        }
        Some(v2::RequestPermissionSubject::Command(subject)) => [Some(&subject.command), None],
        _ => [None, None],
    };
    std::iter::once(&asked.title)
        .chain(named.into_iter().flatten())
        .find(|title| !title.trim().is_empty())
        .cloned()
        .unwrap_or_else(|| NAMES_NOTHING.to_string())
}

/// The call a request names, as the transcript has it: the server applies the request's own patch
/// there first, so it also holds what the request leaves out.
/// docs/protocol/permissions.md, "The subject's call".
fn called<'a>(
    asked: &'a v2::ToolCallUpdate,
    transcript: &'a [TranscriptEntry],
) -> &'a v2::ToolCallUpdate {
    transcript
        .iter()
        .rev()
        .find_map(|entry| match &entry.body {
            EntryBody::ToolCallUpdate(call) if call.tool_call_id == asked.tool_call_id => {
                Some(call)
            }
            _ => None,
        })
        .unwrap_or(asked)
}

/// What a call would do, whole: its text and patches, and with no patch the arguments it was
/// given, since its text need not say what they are.
fn proposals(call: &v2::ToolCallUpdate) -> Vec<String> {
    let mut texts = Vec::new();
    let mut patches = Vec::new();
    for content in call.content.value().into_iter().flatten() {
        match content {
            v2::ToolCallContent::Diff(diff) => {
                patches.extend(diff.patch.as_ref().map(|patch| patch.text.clone()));
            }
            v2::ToolCallContent::Content(content) => {
                if let v2::ContentBlock::Text(text) = &content.content {
                    texts.push(text.text.clone());
                }
            }
            _ => {}
        }
    }
    if patches.is_empty() {
        let arguments = call.raw_input.value();
        patches.extend(arguments.and_then(|given| serde_json::to_string_pretty(given).ok()));
    }
    texts.extend(patches);
    texts.retain(|shown| !shown.trim().is_empty());
    texts
}

/// The files a call names, each once.
fn paths(call: &v2::ToolCallUpdate) -> Vec<String> {
    use v2::DiffChangeOperation::{Add, Copy, Delete, Modify, Move};
    let changed = call
        .content
        .value()
        .into_iter()
        .flatten()
        .filter_map(|content| match content {
            v2::ToolCallContent::Diff(diff) => Some(&diff.changes),
            _ => None,
        })
        .flatten()
        .filter_map(|change| match &change.operation {
            Add(at) | Delete(at) | Modify(at) => Some(at.path.0.display().to_string()),
            Move(pair) | Copy(pair) => Some(format!(
                "{} to {}",
                pair.old_path.0.display(),
                pair.path.0.display()
            )),
            _ => None,
        });
    let located = call
        .locations
        .value()
        .into_iter()
        .flatten()
        .map(|location| location.path.0.display().to_string());
    let mut paths = Vec::new();
    for path in changed.chain(located) {
        if !paths.contains(&path) {
            paths.push(path);
        }
    }
    paths
}

fn question(session: &str, asked: &ElicitationRequestedNotification) -> String {
    let id = asked.elicitation_id.to_string();
    let mut text = format!("question {}\n", one_line(&id));
    line(&mut text, 1, &asked.message);
    if asked.mode == RaisedMode::Url {
        let url = asked.url.as_deref().unwrap_or("no address given");
        line(&mut text, 1, &format!("page to open: {url}"));
        answers(&mut text, session, &id, "--accept | --decline");
        return text;
    }
    let schema = &asked.requested_schema;
    for (key, property) in in_order(schema) {
        field(&mut text, schema, key, property);
    }
    let fields = if schema.properties.is_empty() {
        "--accept | --decline"
    } else {
        "--accept --field <FIELD=VALUE>... | --decline"
    };
    answers(&mut text, session, &id, fields);
    text
}

fn field(
    text: &mut String,
    schema: &ElicitationSchema,
    key: &str,
    property: &ElicitationPropertySchema,
) {
    let mut takes = if is_secret(schema, key) {
        vec![SECRET.to_string()]
    } else {
        takes(property)
    };
    if let Some(target) = free_text_for(property) {
        takes.push(format!("your own answer to {target}"));
    }
    let required = schema.required.as_deref().unwrap_or_default();
    if required.iter().any(|required| required == key) {
        takes.push("required".to_string());
    }
    line(
        text,
        1,
        &format!("--field {}=  {}", shell_words::quote(key), takes.join(", ")),
    );
    let (title, description) = title_and_description(property);
    let asks: Vec<&str> = [title, description]
        .into_iter()
        .flatten()
        .filter(|said| !said.trim().is_empty())
        .collect();
    if !asks.is_empty() {
        line(text, 2, &asks.join(": "));
    }
    for choice in choices(property).into_iter().flatten() {
        let mut said = format!("- {}", choice.value);
        if choice.title != choice.value {
            let _ = write!(said, "  {}", choice.title);
        }
        if let Some(description) = choice.description {
            let _ = write!(said, ": {description}");
        }
        line(text, 2, &said);
    }
}

fn takes(property: &ElicitationPropertySchema) -> Vec<String> {
    let mut takes = Vec::new();
    match property {
        ElicitationPropertySchema::String(string) => {
            let format = string.format.as_ref().and_then(format_words);
            if string.one_of.is_some() || string.enum_values.is_some() {
                takes.push("one of the values below".to_string());
                takes.extend(format.map(str::to_string));
            } else {
                takes.push(format.unwrap_or("text").to_string());
            }
            bounds(
                &mut takes,
                string.min_length,
                string.max_length,
                " characters",
            );
        }
        ElicitationPropertySchema::Number(number) => {
            takes.push("a number".to_string());
            bounds(&mut takes, number.minimum, number.maximum, "");
        }
        ElicitationPropertySchema::Integer(integer) => {
            takes.push("a whole number".to_string());
            bounds(&mut takes, integer.minimum, integer.maximum, "");
        }
        ElicitationPropertySchema::Boolean(_) => takes.push("true or false".to_string()),
        ElicitationPropertySchema::Array(multi) => {
            takes.push("any of the values below, one --field each".to_string());
            bounds(&mut takes, multi.min_items, multi.max_items, " choices");
        }
        _ => takes.push("a type this build cannot fill in".to_string()),
    }
    takes
}

fn bounds<T: std::fmt::Display>(
    takes: &mut Vec<String>,
    least: Option<T>,
    most: Option<T>,
    of: &str,
) {
    takes.extend(least.map(|least| format!("at least {least}{of}")));
    takes.extend(most.map(|most| format!("at most {most}{of}")));
}

/// The command that answers this request alone, whatever else is raised by the time it runs.
fn answers(text: &mut String, session: &str, request: &str, with: &str) {
    let session = shell_words::quote(session);
    let request = shell_words::quote(request);
    line(
        text,
        1,
        &format!("answer: uniji session answer {session} --request {request} {with} | --cancel"),
    );
}

/// Every line of `said` set in, so that no agent's text reads as a line of this listing's own.
fn line(text: &mut String, depth: usize, said: &str) {
    let indent = "  ".repeat(depth);
    let mut lines = said.trim().lines();
    let _ = writeln!(text, "{indent}{}", lines.next().unwrap_or_default());
    for more in lines {
        let _ = writeln!(text, "{indent}  | {more}");
    }
}

pub(super) fn one_line(said: &str) -> String {
    said.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn asked(call: &serde_json::Value) -> PermissionRequestedNotification {
        serde_json::from_value(json!({
            "sessionId": "s", "permissionId": "p", "title": "",
            "subject": {"type": "tool_call", "toolCall": call},
            "options": [{"optionId": "allow", "name": "Allow", "kind": "allow_once"}],
        }))
        .expect("a request")
    }

    fn called_before(call: &serde_json::Value) -> TranscriptEntry {
        let mut body = call.clone();
        body["sessionUpdate"] = json!("tool_call_update");
        serde_json::from_value(json!({
            "id": 1, "seq": 1, "createdAtMs": 0, "updatedAtMs": 0, "body": body,
        }))
        .expect("an entry")
    }

    #[test]
    fn what_a_request_leaves_out_is_read_off_the_call_it_names() {
        let transcript = [called_before(&json!({
            "toolCallId": "c", "title": "Write notes.txt", "content": [{
                "type": "diff",
                "changes": [{"operation": "modify", "path": "/w/notes.txt"}],
                "patch": {"format": "git_patch", "text": "@@ -1 +1 @@\n-old\n+new\n"},
            }],
        }))];
        let printed = permission("s", &asked(&json!({"toolCallId": "c"})), &transcript);
        assert!(
            printed.starts_with(
                "permission p\n  Write notes.txt\n  file: /w/notes.txt\n  proposes:\n    \
                 | @@ -1 +1 @@\n    | -old\n    | +new\n  --pick allow  Allow\n"
            ),
            "{printed}"
        );
    }

    #[test]
    fn a_call_with_no_patch_prints_its_arguments() {
        let call = json!({
            "toolCallId": "c", "title": "Send", "rawInput": {"to": "ops"},
            "content": [{"type": "content", "content": {"type": "text", "text": "Sends it"}}],
        });
        let printed = permission("s", &asked(&call), &[]);
        assert!(printed.contains("    | Sends it\n"), "{printed}");
        assert!(printed.contains("    |   \"to\": \"ops\"\n"), "{printed}");
    }

    #[test]
    fn a_secret_field_says_where_to_answer_it() {
        let schema: ElicitationSchema = serde_json::from_value(json!({
            "type": "object",
            "properties": {"token": {"type": "string", "_meta": {"codex": {"isSecret": true}}}},
        }))
        .expect("a form");
        let mut printed = String::new();
        field(&mut printed, &schema, "token", &schema.properties["token"]);
        assert_eq!(printed, format!("  --field token=  {SECRET}\n"));
    }

    #[test]
    fn the_typed_answer_of_a_secret_choice_says_where_to_answer_it() {
        let schema: ElicitationSchema = serde_json::from_value(json!({
            "type": "object",
            "properties": {
                "key": {"type": "string", "enum": ["none"],
                    "_meta": {"codex": {"isSecret": true}}},
                "key_note": {"type": "string",
                    "_meta": {"sh.uniji/property": {"freeTextFor": "key"}}},
            },
        }))
        .expect("a form");
        let mut printed = String::new();
        field(
            &mut printed,
            &schema,
            "key_note",
            &schema.properties["key_note"],
        );
        assert_eq!(
            printed,
            format!("  --field key_note=  {SECRET}, your own answer to key\n")
        );
    }
}
