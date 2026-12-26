use serde_json::{Value, json};
use uniji_protocol::daemon::{HookAnswer, HookDecision};

use super::super::Agent;
use super::*;

fn read_as(event: &str, tool: &str, more: &Value) -> Value {
    let mut payload = json!({
        "session_id": "ses_1", "cwd": "/w", "tool_name": tool, "tool_use_id": "call_1",
    });
    let members = more.as_object().expect("members").clone();
    payload.as_object_mut().expect("an object").extend(members);
    let input = Agent::OpenCode.read(event, &payload).expect("reads");
    Value::from(input.to_object().expect("an object"))
}

fn said(event: &str, answer: HookAnswer, notes: &[&str]) -> Value {
    let notes: Vec<String> = notes.iter().map(ToString::to_string).collect();
    Agent::OpenCode
        .answer(event, &Value::Null, answer, &notes)
        .map_or(Value::Null, |said| {
            serde_json::from_str(&said).expect("JSON")
        })
}

fn decided(decision: HookDecision, reason: &str) -> HookAnswer {
    HookAnswer {
        decision: Some(decision),
        reason: Some(reason.to_string()),
        ..HookAnswer::default()
    }
}

#[test]
fn a_command_reads_as_a_shell_call_with_what_it_gave() {
    let input = json!({"command": "make"});
    let read = read_as(BEFORE, "shell", &json!({"tool_input": input}));
    assert_eq!(read["agent"], "opencode");
    assert_eq!(read["agent_session_id"], "ses_1");
    assert_eq!(read["tool_name"], "shell");
    assert_eq!(
        read["tool_profile"],
        json!({"name": "shell", "input": {"command": "make"}})
    );

    let gave = |code: Value| {
        let output = json!({"exitCode": code, "wallTimeSeconds": 0.1, "output": "no\n"});
        let more = json!({"tool_input": input, "tool_response": {"output": output}});
        read_as(AFTER, "shell", &more)
    };
    let failed = gave(3.into());
    assert_eq!(failed["tool_result"]["output"]["exitCode"], 3);
    assert_eq!(
        failed["tool_profile"]["result"],
        json!({"output": "no\n", "exit_code": 3})
    );
    let still_running = gave(Value::Null);
    assert_eq!(still_running["tool_profile"]["name"], "shell");
    assert_eq!(still_running["tool_profile"].get("result"), None);
}

#[test]
fn each_tool_is_placed_by_what_it_does() {
    let patch = "*** Begin Patch\n*** Add File: b\n+x\n*** Delete File: c\n*** End Patch";
    for (tool, input, profile, placed) in [
        (
            "read",
            json!({"path": "a"}),
            "file.read",
            json!({"path": "/w/a"}),
        ),
        (
            "write",
            json!({"path": "/a", "content": ""}),
            "file.modify",
            json!({"operations": [{"kind": "write", "path": "/a"}]}),
        ),
        (
            "edit",
            json!({"path": "a"}),
            "file.modify",
            json!({"operations": [{"kind": "edit", "path": "/w/a"}]}),
        ),
        (
            "patch",
            json!({"patchText": patch}),
            "file.modify",
            json!({"operations": [
                {"kind": "write", "path": "/w/b"}, {"kind": "delete", "path": "/w/c"},
            ]}),
        ),
        (
            "webfetch",
            json!({"url": "https://a.b"}),
            "web.fetch",
            json!({"url": "https://a.b"}),
        ),
        (
            "websearch",
            json!({"query": "q"}),
            "web.search",
            json!({"queries": ["q"]}),
        ),
    ] {
        let read = read_as(BEFORE, tool, &json!({"tool_input": input}));
        assert_eq!(
            read["tool_profile"],
            json!({"name": profile, "input": placed})
        );
    }
    let other = read_as(BEFORE, "execute", &json!({"tool_input": {"code": "1"}}));
    assert_eq!(other.get("tool_profile"), None);
}

#[test]
fn a_patchs_headers_may_be_indented_but_not_among_an_updated_files_lines() {
    let patch = "*** Begin Patch\n  *** Add File: a\n+x\n\t*** Delete File: b\n *** Update File: c\n\
                 *** Move to: d\n@@\n *** Delete File: kept\n-x\n+y\n*** Delete File: e\n*** End Patch";
    let read = read_as(
        BEFORE,
        "patch",
        &json!({"tool_input": {"patchText": patch}}),
    );
    assert_eq!(
        read["tool_profile"]["input"]["operations"],
        json!([
            {"kind": "write", "path": "/w/a"},
            {"kind": "delete", "path": "/w/b"},
            {"kind": "edit", "path": "/w/c"},
            {"kind": "move", "from": "/w/c", "to": "/w/d"},
            {"kind": "delete", "path": "/w/e"},
        ])
    );
}

#[test]
fn an_mcp_call_is_named_by_its_server_and_keeps_opencodes_name() {
    let more = json!({
        "tool_input": {"text": "hi"}, "mcp": {"server": "my.notes", "name": "say"},
        "tool_response": {"output": "said hi", "content": [{"type": "text", "text": "said hi"}]},
    });
    let read = read_as(AFTER, "my_notes_say", &more);
    assert_eq!(read["tool_name"], "my_notes_say");
    assert_eq!(
        read["tool_profile"],
        json!({"name": "mcp",
            "input": {"server": "my.notes", "name": "say", "arguments": {"text": "hi"}},
            "result": {"content": [{"type": "text", "text": "said hi"}]}})
    );
}

#[test]
fn a_result_is_read_where_the_profile_can_say_it() {
    let ended = |tool: &str, input: Value, gave: Value| {
        let more = json!({"tool_input": input, "tool_response": {"output": gave}});
        read_as(AFTER, tool, &more)["tool_profile"]["result"].clone()
    };
    let path = json!({"path": "a"});
    assert_eq!(
        ended(
            "read",
            path.clone(),
            json!({"type": "text", "content": "x"})
        ),
        json!({"content": [{"type": "text", "text": "x"}]})
    );
    let image = json!({"type": "media", "uri": "data:image/png;base64,AA==", "mime": "image/png"});
    assert_eq!(
        ended("read", path.clone(), image)["content"][0]["data"],
        "AA=="
    );
    assert_eq!(
        ended("read", path.clone(), json!({"type": "directory"})),
        Value::Null
    );
    let pages = json!([{"url": "https://a.b", "title": "A", "content": "c"}]);
    assert_eq!(
        ended("websearch", json!({"query": "q"}), pages),
        json!({"items": [{"url": "https://a.b", "title": "A", "snippet": "c"}]})
    );
    assert_eq!(ended("edit", path, json!("Edited a")), json!({}));

    let failed = json!({"tool_input": {"path": "a"}, "error": "File not found: a"});
    let read = read_as(AFTER, "read", &failed);
    assert_eq!(read["tool_result"], json!({"error": "File not found: a"}));
    assert_eq!(
        read["tool_profile"]["result"],
        json!({"error": "File not found: a"})
    );
}

#[test]
fn a_prompt_and_a_start_are_read() {
    let payload = json!({"session_id": "ses_1", "cwd": "/w", "prompt": "go", "source": "startup"});
    for (event, key, value) in [(PROMPT, "prompt", "go"), (START, "source", "new")] {
        let read = Agent::OpenCode.read(event, &payload).expect("reads");
        assert_eq!(read.to_object().expect("an object")[key], value);
    }
}

#[test]
fn an_ask_reaches_opencode_as_a_deny_that_says_the_call_needs_approval() {
    let answer = said(BEFORE, decided(HookDecision::Ask, "it pushes"), &[]);
    let reason = answer["deny"].as_str().expect("a deny");
    assert!(
        reason.contains("must approve this call, and OpenCode"),
        "{reason}"
    );
    assert!(reason.ends_with("it pushes"), "{reason}");
}

#[test]
fn a_deny_carries_its_context_and_always_a_reason() {
    let mut answer = decided(HookDecision::Deny, "no");
    answer.additional_context = Some("see CONTRIBUTING".to_string());
    assert_eq!(
        said(BEFORE, answer, &["the hook `x` failed"]),
        json!({"deny": "no\n\nsee CONTRIBUTING\n\nthe hook `x` failed"})
    );
    for event in [BEFORE, PROMPT] {
        assert_eq!(
            said(event, decided(HookDecision::Deny, " "), &[]),
            json!({"deny": "a hook refused it and gave no reason"})
        );
    }
}

#[test]
fn a_rewrite_and_context_go_beside_a_call_that_goes_ahead() {
    let mut answer = decided(HookDecision::Allow, "fine");
    assert_eq!(said(BEFORE, answer.clone(), &[]), Value::Null);
    answer.updated_input = Some(json!({"command": "ls"}));
    answer.additional_context = Some("compressed".to_string());
    assert_eq!(
        said(BEFORE, answer.clone(), &[]),
        json!({"input": {"command": "ls"}, "context": "compressed"})
    );
    answer.updated_input = Some(json!("ls"));
    let refused = said(BEFORE, answer, &[]);
    let reason = refused["deny"].as_str().expect("a deny");
    assert!(reason.contains("this input instead: \"ls\""), "{reason}");
}

#[test]
fn a_rewritten_prompt_and_a_start_that_continues_are_carried() {
    let rewritten = HookAnswer {
        updated_input: Some("go slowly".into()),
        ..HookAnswer::default()
    };
    assert_eq!(said(PROMPT, rewritten, &[]), json!({"input": "go slowly"}));
    let answer = HookAnswer {
        reason: Some("read the notes".to_string()),
        ..HookAnswer::default()
    };
    assert_eq!(
        said(START, answer, &[]),
        json!({"context": "read the notes"})
    );
}
