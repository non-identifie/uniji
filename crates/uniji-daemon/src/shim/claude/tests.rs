use serde_json::json;
use uniji_protocol::daemon::HookAnswer;

use super::super::format::answer;
use super::*;
use crate::shim::testing::written;

const UNIJI: &str = "/opt/my tools/uniji";

fn installed_in(text: &str) -> String {
    ENTRIES.with(text, Path::new(UNIJI)).expect("installs")
}

fn value(text: &str) -> Value {
    serde_json::from_str(text).expect("JSON")
}

#[test]
fn the_entry_calls_uniji_on_every_tool_and_never_exits_2() {
    let settings = value(&installed_in(""));
    let entry = |event: &str| {
        json!([{"hooks": [{
            "type": "command",
            "command": format!("'{UNIJI}' hook {event} --agent claude || exit 1"),
            "timeout": 3600,
        }]}])
    };
    for event in [
        "PreToolUse",
        "PostToolUse",
        "PostToolUseFailure",
        "UserPromptSubmit",
    ] {
        assert_eq!(settings["hooks"][event], entry(event));
    }
    let mut start = entry("SessionStart");
    start[0]["matcher"] = "startup|clear|resume|fork".into();
    assert_eq!(
        settings["hooks"]["SessionStart"], start,
        "never on a compaction"
    );
}

#[test]
fn an_install_keeps_the_rest_of_the_file_in_its_order_and_an_uninstall_gives_it_back() {
    let own = "{\n  \"theme\": \"dark\",\n  \"hooks\": {\n    \"PreToolUse\": [\n      {\n        \"matcher\": \"Bash\",\n        \"hooks\": [\n          {\n            \"type\": \"command\",\n            \"command\": \"rtk hook claude\"\n          }\n        ]\n      }\n    ],\n    \"Stop\": []\n  },\n  \"model\": \"opus\",\n  \"env\": {}\n}";
    let installed = installed_in(own);

    let read = value(&installed);
    let keys: Vec<_> = read.as_object().expect("an object").keys().collect();
    assert_eq!(keys, ["theme", "hooks", "model", "env"]);
    assert_eq!(
        read["hooks"]["PreToolUse"][0]["hooks"][0]["command"],
        "rtk hook claude"
    );
    assert_eq!(
        read["hooks"]["PreToolUse"]
            .as_array()
            .expect("a list")
            .len(),
        2
    );
    assert_eq!(ENTRIES.without(&installed).expect("uninstalls"), own);
}

#[test]
fn a_hook_added_after_ours_does_not_make_it_outdated() {
    let mut settings = value(&installed_in(""));
    let groups = settings["hooks"]["PreToolUse"].as_array_mut();
    groups
        .expect("a list")
        .push(json!({"hooks": [{"type": "command", "command": "mine"}]}));
    let compact = settings.to_string();
    assert_eq!(installed_in(&compact), compact);
}

#[test]
fn an_entry_a_person_narrowed_doubled_or_moved_is_put_back_once() {
    let current = installed_in("");
    let edited = |edit: &dyn Fn(&mut Value)| {
        let mut settings = value(&current);
        edit(&mut settings["hooks"]);
        installed_in(&settings.to_string())
    };
    for repaired in [
        edited(&|hooks| hooks["PreToolUse"][0]["matcher"] = "Bash".into()),
        edited(&|hooks| {
            let again = hooks["PreToolUse"][0].clone();
            hooks["PreToolUse"]
                .as_array_mut()
                .expect("a list")
                .push(again);
        }),
        edited(&|hooks| hooks["PostToolUse"] = json!([])),
        edited(&|hooks| {
            hooks["PreToolUse"][0]["hooks"][0]["command"] =
                "/old/uniji hook PreToolUse --agent claude".into();
        }),
    ] {
        assert_eq!(value(&repaired), value(&current));
    }
}

#[test]
fn a_file_that_is_not_settings_is_refused() {
    for text in [
        "{",
        "[]",
        "{\"hooks\": []}",
        "{\"hooks\": {\"PreToolUse\": {}}}",
    ] {
        ENTRIES.with(text, Path::new(UNIJI)).expect_err(text);
    }
}

fn payload(tool: &str, input: &Value) -> Value {
    json!({
        "session_id": "0c1f", "transcript_path": "/t.jsonl", "cwd": "/work",
        "permission_mode": "default", "hook_event_name": "PreToolUse",
        "tool_name": tool, "tool_input": input, "tool_use_id": "toolu_1",
    })
}

fn event(name: &str, payload: &Value) -> Value {
    written(read(name, payload))
}

#[test]
fn a_call_reads_as_the_catalogs_event() {
    let input = json!({"command": "git status", "description": "Status"});
    assert_eq!(
        event("PreToolUse", &payload("Bash", &input)),
        json!({
            "hook_event_name": "PreToolUse", "agent": "claude", "agent_session_id": "0c1f",
            "cwd": "/work", "transcript_path": "/t.jsonl", "tool_use_id": "toolu_1",
            "tool_name": "Bash", "tool_input": input,
            "tool_profile": {"name": "shell", "input": {"command": "git status"}},
        })
    );
}

#[test]
fn each_tool_is_placed_by_what_it_does() {
    let modify = |kind: &str, path: &str| json!({"name": "file.modify", "input": {"operations": [{"kind": kind, "path": path}]}});
    for (tool, input, profile) in [
        (
            "Monitor",
            json!({"command": "tail -f x", "timeout_ms": 1}),
            json!({"name": "shell", "input": {"command": "tail -f x"}}),
        ),
        (
            "Read",
            json!({"file_path": "/a"}),
            json!({"name": "file.read", "input": {"path": "/a"}}),
        ),
        ("Edit", json!({"file_path": "b"}), modify("edit", "/work/b")),
        ("Write", json!({"file_path": "/a"}), modify("write", "/a")),
        (
            "NotebookEdit",
            json!({"notebook_path": "/n.ipynb"}),
            modify("edit", "/n.ipynb"),
        ),
        (
            "WebFetch",
            json!({"url": "https://example.com", "prompt": "p"}),
            json!({"name": "web.fetch", "input": {"url": "https://example.com"}}),
        ),
        (
            "WebSearch",
            json!({"query": "q"}),
            json!({"name": "web.search", "input": {"queries": ["q"]}}),
        ),
        (
            "mcp__github__create_issue",
            json!({"title": "t"}),
            json!({"name": "mcp", "input": {
                "server": "github", "name": "create_issue", "arguments": {"title": "t"}}}),
        ),
        ("Monitor", json!({"ws": {"url": "wss://x"}}), Value::Null),
        ("TodoWrite", json!({"todos": []}), Value::Null),
    ] {
        let read = event("PreToolUse", &payload(tool, &input));
        assert_eq!(read["tool_profile"], profile, "{tool}");
        assert_eq!(read["tool_input"], input, "{tool}");
    }
}

fn result(tool: &str, input: &Value, response: &Value) -> Value {
    let mut payload = payload(tool, input);
    payload["tool_response"] = response.clone();
    let read = event("PostToolUse", &payload);
    assert_eq!(read["tool_result"], *response, "{tool}");
    read["tool_profile"]["result"].clone()
}

#[test]
fn what_a_call_gave_is_the_profiles_result() {
    let command = json!({"command": "c"});
    let shell = |more: Value| {
        let mut response = json!({"stdout": "out", "stderr": "err", "interrupted": false});
        for (key, value) in more.as_object().expect("an object") {
            response[key] = value.clone();
        }
        result("Bash", &command, &response)
    };
    assert_eq!(
        shell(json!({})),
        json!({"output": "out\nerr", "exit_code": 0})
    );
    assert_eq!(
        shell(json!({"returnCodeInterpretation": "No matches found"}))["exit_code"],
        1
    );
    assert_eq!(shell(json!({"backgroundTaskId": "b1"})), Value::Null);
    let mut monitor = payload("Monitor", &command);
    monitor["tool_response"] = json!({"taskId": "b1"});
    assert_eq!(
        event("PostToolUse", &monitor)["tool_profile"],
        json!({"name": "shell", "input": {"command": "c"}}),
        "a call keeps its kind when its result cannot be said"
    );

    let file = json!({"file_path": "/a"});
    assert_eq!(
        result(
            "Read",
            &file,
            &json!({"type": "text", "file": {"content": "x"}})
        ),
        json!({"content": [{"type": "text", "text": "x"}]})
    );
    assert_eq!(
        result(
            "Read",
            &file,
            &json!({"type": "image", "file": {"base64": "AA==", "type": "image/png"}})
        ),
        json!({"content": [{"type": "binary", "media_type": "image/png", "data": "AA=="}]})
    );
    assert_eq!(
        result("Write", &file, &json!({"type": "create", "filePath": "/a"})),
        json!({})
    );
    assert_eq!(
        result(
            "WebFetch",
            &json!({"url": "https://example.com"}),
            &json!({"code": 404, "result": "none"})
        ),
        json!({"status_code": 404, "content": [{"type": "text", "text": "none"}]})
    );
    assert_eq!(
        result(
            "WebSearch",
            &json!({"query": "q"}),
            &json!({"results": ["said", {"tool_use_id": "s", "content": [
                {"title": "t", "url": "https://example.com", "snippet": "x"}]}]})
        ),
        json!({"items": [{"url": "https://example.com", "title": "t", "snippet": "x"}]})
    );
    assert_eq!(
        result(
            "mcp__s__t",
            &json!({}),
            &json!([{"type": "text", "text": "x"}])
        ),
        json!({"content": [{"type": "text", "text": "x"}]})
    );
}

#[test]
fn a_failed_call_is_a_post_tool_use_with_its_error() {
    let failed = |tool: &str, input: Value, error: &str| {
        let mut payload = payload(tool, &input);
        payload["error"] = error.into();
        let read = event("PostToolUseFailure", &payload);
        assert_eq!(read["hook_event_name"], "PostToolUse");
        assert_eq!(read["tool_result"], json!({"error": error}));
        read["tool_profile"]["result"].clone()
    };
    let bash = |error| failed("Bash", json!({"command": "c"}), error);
    assert_eq!(
        bash("Exit code 3\nout\nerr"),
        json!({"output": "out\nerr", "exit_code": 3})
    );
    assert_eq!(bash("Exit code 1"), json!({"output": "", "exit_code": 1}));
    assert_eq!(bash("The user interrupted it"), Value::Null);
    let file = json!({"file_path": "/a"});
    assert_eq!(
        failed("Read", file.clone(), "gone"),
        json!({"error": "gone"})
    );
    assert_eq!(failed("Edit", file, "no"), json!({"error": "no"}));
    assert_eq!(
        failed("mcp__s__t", json!({}), "no"),
        json!({"content": [{"type": "text", "text": "no"}], "isError": true})
    );
}

#[test]
fn a_prompt_and_a_start_read_as_the_catalogs_events() {
    let envelope = json!({
        "agent": "claude", "agent_session_id": "0c1f", "cwd": "/work", "transcript_path": "/t.jsonl",
    });
    let read_as = |name: &str, key: &str, sent: &str, expected: &str| {
        let payload = json!({
            "session_id": "0c1f", "transcript_path": "/t.jsonl", "cwd": "/work",
            "hook_event_name": name, key: sent,
        });
        let mut wanted = envelope.clone();
        wanted["hook_event_name"] = name.into();
        wanted[key] = expected.into();
        assert_eq!(event(name, &payload), wanted);
    };
    read_as("UserPromptSubmit", "prompt", "fix it", "fix it");
    for (source, ours) in [
        ("startup", "new"),
        ("clear", "new"),
        ("resume", "resume"),
        ("fork", "fork"),
    ] {
        read_as("SessionStart", "source", source, ours);
    }
    read("SessionStart", &json!({"source": "compact"})).expect_err("no session starts");
    read("UserPromptSubmit", &json!({})).expect_err("no prompt");
}

#[test]
fn a_payload_that_is_no_event_of_the_shims_is_refused() {
    read("Stop", &payload("Bash", &json!({}))).expect_err("not carried");
    read("PreToolUse", &json!({"tool_name": "Bash"})).expect_err("no id");
    read("PreToolUse", &json!([])).expect_err("not an object");
}

fn said(event: &str, given: &Value, notes: &[&str]) -> Value {
    let given = serde_json::from_value(given.clone()).expect("an answer");
    let notes: Vec<String> = notes.iter().map(ToString::to_string).collect();
    answer(event, given, &notes).map_or(Value::Null, |text| {
        value(&text)["hookSpecificOutput"].clone()
    })
}

#[test]
fn a_deny_reaches_claude_with_its_reason() {
    assert_eq!(
        said(
            "PreToolUse",
            &json!({"decision": "deny", "reason": "no"}),
            &[]
        ),
        json!({"hookEventName": "PreToolUse", "permissionDecision": "deny",
            "permissionDecisionReason": "no"})
    );
}

#[test]
fn a_refused_prompt_is_blocked_with_its_reason() {
    let said = |given: Value| {
        let given = serde_json::from_value(given).expect("an answer");
        let said = answer("UserPromptSubmit", given, &["a note".to_string()]);
        value(&said.expect("says something"))
    };
    assert_eq!(
        said(json!({"decision": "deny", "reason": "no"})),
        json!({"decision": "block", "reason": "no"})
    );
    assert_eq!(
        said(json!({"decision": "allow", "reason": "typo", "updated_input": "fix it"})),
        json!({"decision": "block", "reason": "typo\n\nsend this instead:\nfix it"}),
        "Claude Code cannot replace a prompt"
    );
}

#[test]
fn a_continue_on_a_start_is_context_claude_reads_first() {
    assert_eq!(
        said(
            "SessionStart",
            &json!({"decision": "continue", "reason": "read the notes"}),
            &["and that"]
        ),
        json!({"hookEventName": "SessionStart",
            "additionalContext": "read the notes\n\nand that"})
    );
    assert_eq!(answer("SessionStart", HookAnswer::default(), &[]), None);
}

#[test]
fn an_ask_reaches_claude_as_its_own_ask() {
    assert_eq!(
        said(
            "PreToolUse",
            &json!({"decision": "ask", "reason": "sure?"}),
            &[]
        ),
        json!({"hookEventName": "PreToolUse", "permissionDecision": "ask",
            "permissionDecisionReason": "sure?"})
    );
}

#[test]
fn an_updated_input_reaches_claude_and_allows_only_when_a_hook_did() {
    let rewritten = json!({"command": "rtk ls"});
    assert_eq!(
        said("PreToolUse", &json!({"updated_input": rewritten}), &[]),
        json!({"hookEventName": "PreToolUse", "updatedInput": rewritten})
    );
    assert_eq!(
        said(
            "PreToolUse",
            &json!({"decision": "allow", "updated_input": rewritten}),
            &[]
        ),
        json!({"hookEventName": "PreToolUse", "permissionDecision": "allow",
            "updatedInput": rewritten})
    );
}

#[test]
fn an_updated_input_claude_cannot_take_is_a_deny_carrying_it() {
    for decision in ["ask", "allow"] {
        assert_eq!(
            said(
                "PreToolUse",
                &json!({"decision": decision, "reason": "why", "updated_input": "rtk ls"}),
                &[]
            ),
            json!({"hookEventName": "PreToolUse", "permissionDecision": "deny",
                "permissionDecisionReason":
                    "why\n\ncall the tool with this input instead: \"rtk ls\""})
        );
    }
}

#[test]
fn an_mcp_server_with_underscores_is_split_where_the_payload_says() {
    let mut call = payload("mcp__my__server__push", &json!({}));
    assert_eq!(
        event("PreToolUse", &call)["tool_profile"]["input"]["server"],
        "my"
    );
    call["mcp_server"] = json!({"name": "my__server", "source": "user"});
    let named = event("PreToolUse", &call);
    assert_eq!(named["tool_profile"]["input"]["server"], "my__server");
    assert_eq!(named["tool_profile"]["input"]["name"], "push");
}

#[test]
fn an_entry_a_person_named_an_instance_in_is_still_ours() {
    for ours in [
        "UNIJI_INSTANCE=dev '/opt/a b/uniji' hook PreToolUse --agent claude || exit 1",
        "uniji --instance dev hook PreToolUse --agent claude",
        "/usr/local/bin/uj hook PostToolUse --agent claude || exit 1",
    ] {
        assert!(ENTRIES.is_ours(&json!({"command": ours})), "{ours}");
    }
    for theirs in [
        "uniji session list",
        "uniji hook Stop --agent claude",
        "mine hook PreToolUse --agent claude",
    ] {
        assert!(!ENTRIES.is_ours(&json!({"command": theirs})), "{theirs}");
    }
}

#[test]
fn an_additional_context_reaches_claude_on_every_event() {
    for event in [
        "PreToolUse",
        "PostToolUse",
        "PostToolUseFailure",
        "UserPromptSubmit",
    ] {
        assert_eq!(
            said(
                event,
                &json!({"additional_context": "read this"}),
                &["and that"]
            ),
            json!({"hookEventName": event, "additionalContext": "read this\n\nand that"})
        );
    }
}

#[test]
fn no_opinion_says_nothing() {
    assert_eq!(answer("PreToolUse", HookAnswer::default(), &[]), None);
}
