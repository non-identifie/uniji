use std::os::unix::process::ExitStatusExt as _;

use super::*;

fn event(input: &Value) -> HookInput {
    HookInput::read(input.as_object().cloned().expect("an object")).expect("an event")
}

fn call(name: &str, more: &Value) -> HookInput {
    let mut input = json!({
        "hook_event_name": name, "agent": "claude", "session_id": "claude:1",
        "agent_session_id": "own", "cwd": "/w", "transcript_path": "/t", "title": "T",
        "tool_use_id": "u", "tool_name": "Bash", "tool_input": {"command": "ls"},
    });
    if name == "PostToolUse" {
        input["tool_result"] = json!("out");
    }
    for (key, value) in more.as_object().expect("an object") {
        input[key] = value.clone();
    }
    event(&input)
}

fn fed(input: &HookInput) -> Value {
    Value::Object(input_of(input, None).expect("fed"))
}

fn profile_fed(event: &str, profile: &Value) -> Value {
    fed(&call(event, &json!({"tool_profile": profile})))["tool_profile"].take()
}

#[test]
fn a_handler_reads_the_standards_members_and_no_other() {
    assert_eq!(
        fed(&call("PreToolUse", &json!({}))),
        json!({"hook_event_name": "PreToolUse", "session_id": "claude:1", "cwd": "/w",
            "tool_use_id": "u", "tool_name": "Bash", "tool_input": {"command": "ls"}})
    );
    let start = json!({"hook_event_name": "SessionStart", "agent": "claude", "cwd": "/w",
        "agent_session_id": "own", "source": "new", "session": {"sessionId": "x"}});
    assert_eq!(
        fed(&event(&start)),
        json!({"hook_event_name": "SessionStart", "session_id": "own", "cwd": "/w"})
    );
    let prompt = json!({"hook_event_name": "UserPromptSubmit", "agent": "claude", "cwd": "/w",
        "agent_session_id": "own", "prompt": ""});
    assert_eq!(
        fed(&event(&prompt)),
        json!({"hook_event_name": "UserPromptSubmit", "session_id": "own", "cwd": "/w",
            "prompt": ""})
    );
}

#[test]
fn an_event_with_no_directory_takes_the_agents_own_and_none_is_a_failure() {
    let prompt = json!({"hook_event_name": "UserPromptSubmit", "agent": "sample",
        "agent_session_id": "own", "prompt": "hi"});
    let prompt = event(&prompt);
    let fed = input_of(&prompt, Some("/home/u")).expect("fed");
    assert_eq!(fed["cwd"], "/home/u");
    input_of(&prompt, None).expect_err("no directory");
    input_of(&prompt, Some("here")).expect_err("a relative one");
    let nameless = json!({"hook_event_name": "UserPromptSubmit", "agent": "sample",
        "cwd": "/w", "prompt": "hi"});
    input_of(&event(&nameless), None).expect_err("no session");
}

#[test]
fn a_profile_is_said_only_in_the_standards_shape() {
    let mcp = json!({"name": "mcp",
        "input": {"server": "s", "name": "t", "arguments": {"server": "kept"}}});
    assert_eq!(
        profile_fed("PreToolUse", &mcp),
        json!({"name": "mcp", "input": {"name": "t", "arguments": {"server": "kept"}}})
    );
    let shell = json!({"name": "shell", "input": {"command": "ls"}});
    assert_eq!(profile_fed("PreToolUse", &shell), shell);
    assert_eq!(profile_fed("PostToolUse", &shell), Value::Null, "no result");
    let ran = json!({"name": "shell", "input": {"command": "ls"},
        "result": {"output": "", "exit_code": 1}});
    assert_eq!(profile_fed("PostToolUse", &ran), ran);
    for kept in [
        json!({"name": "file.read", "input": {"path": "/a"}}),
        json!({"name": "web.fetch", "input": {"url": "HTTPS://a.example"}}),
        json!({"name": "web.search", "input": {"queries": ["q"]}}),
        json!({"name": "file.modify", "input": {"operations": [
            {"kind": "move", "from": "/a", "to": "/b"}]}}),
    ] {
        assert_eq!(profile_fed("PreToolUse", &kept), kept);
    }
    for dropped in [
        json!({"name": "file.read", "input": {"path": "a"}}),
        json!({"name": "web.fetch", "input": {"url": "file:///a"}}),
        json!({"name": "web.search", "input": {"queries": []}}),
        json!({"name": "file.modify", "input": {"operations": []}}),
        json!({"name": "file.modify", "input": {"operations": [
            {"kind": "move", "from": "/a", "to": "b"}]}}),
    ] {
        assert_eq!(
            profile_fed("PreToolUse", &dropped),
            Value::Null,
            "{dropped}"
        );
    }
    let found = |url: &str| {
        json!({"name": "web.search", "input": {"queries": ["q"]},
            "result": {"items": [{"url": url, "title": ""}]}})
    };
    let read = |media: &str| {
        json!({"name": "file.read", "input": {"path": "/a"},
            "result": {"content": [{"type": "binary", "media_type": media, "data": ""}]}})
    };
    for kept in [found("https://a.example"), read("image/png")] {
        assert_eq!(profile_fed("PostToolUse", &kept), kept);
    }
    for dropped in [found(""), read("")] {
        assert_eq!(profile_fed("PostToolUse", &dropped), Value::Null);
    }
}

fn exits(code: i32, stdout: &[u8]) -> Output {
    Output {
        status: std::process::ExitStatus::from_raw(code << 8),
        stdout: stdout.to_vec(),
        stderr: b"why".to_vec(),
    }
}

fn reads(event: HookEvent, answer: &Value) -> Option<HookAnswer> {
    let read = read(event, &exits(0, answer.to_string().as_bytes()));
    read.ok().map(|answer| answer.expect("an opinion"))
}

#[test]
fn each_event_takes_its_own_answers_and_no_other() {
    let allow = json!({"decision": "allow"});
    let deny = json!({"decision": "deny", "reason": "no"});
    let go_on = json!({"decision": "continue", "reason": "more"});
    let context = json!({"additional_context": "fyi"});
    for (event, taken) in [
        (HookEvent::SessionStart, vec![&context]),
        (HookEvent::UserPromptSubmit, vec![&context, &deny]),
        (HookEvent::PreToolUse, vec![&allow, &deny]),
        (HookEvent::PostToolUse, vec![&context]),
        (HookEvent::Stop, vec![&go_on]),
    ] {
        for answer in [&allow, &deny, &go_on, &context] {
            let is_read = reads(event, answer).is_some();
            assert_eq!(is_read, taken.contains(&answer), "{event} {answer}");
        }
    }
    for bad in [
        json!({}),
        json!([]),
        json!({"decision": "ask"}),
        json!({"decision": "deny"}),
        json!({"decision": "deny", "reason": ""}),
        json!({"decision": "allow", "reason": "fine"}),
        json!({"decision": "allow", "updated_input": {}}),
    ] {
        assert_eq!(reads(HookEvent::PreToolUse, &bad), None, "{bad}");
    }
    assert_eq!(
        reads(HookEvent::SessionStart, &json!({"additional_context": ""})),
        None
    );
}

#[test]
fn only_exit_0_answers_and_silence_is_no_opinion() {
    let event = HookEvent::PreToolUse;
    for silent in [&b""[..], b" \r\n\t"] {
        assert!(matches!(read(event, &exits(0, silent)), Ok(None)));
    }
    let deny = br#"{"decision": "deny", "reason": "no"}"#;
    assert!(matches!(read(event, &exits(0, deny)), Ok(Some(_))));
    for code in [1, 2, 127] {
        let failure = read(event, &exits(code, deny))
            .err()
            .map(|why| why.to_string());
        assert_eq!(failure, Some(format!("crashed: exited with {code}: why")));
    }
    assert!(read(event, &exits(0, b"{\"decision\": \"allow\xff\"}")).is_err());
    let twice = br#"{"decision": "allow"} {"decision": "allow"}"#;
    assert!(read(event, &exits(0, twice)).is_err());
}

fn said(answer: &Value) -> HookAnswer {
    serde_json::from_value(answer.clone()).expect("an answer")
}

fn added(event: HookEvent, person: &Value, plugins: &[Value]) -> Value {
    let mut answer = said(person);
    add(event, &mut answer, plugins.iter().map(said).collect());
    serde_json::to_value(answer).expect("encodes")
}

#[test]
fn a_deny_wins_and_an_allow_overrides_nothing() {
    let allow = json!({"decision": "allow"});
    let ask = json!({"decision": "ask", "reason": "sure?"});
    let deny = |why: &str| json!({"decision": "deny", "reason": why});
    let call = HookEvent::PreToolUse;
    assert_eq!(added(call, &json!({}), &[]), json!({}));
    assert_eq!(added(call, &json!({}), std::slice::from_ref(&allow)), allow);
    assert_eq!(added(call, &ask, std::slice::from_ref(&allow)), ask);
    let refused = [allow, deny("a"), deny("b")];
    assert_eq!(added(call, &ask, &refused), deny("a\n\nb"));
    let rewritten = json!({"updated_input": {"command": "rtk"}, "additional_context": "fyi"});
    assert_eq!(
        added(call, &rewritten, &refused[1..2]),
        json!({"decision": "deny", "reason": "a", "additional_context": "fyi"})
    );

    let context = |text: &str| json!({"additional_context": text});
    let prompt = HookEvent::UserPromptSubmit;
    assert_eq!(
        added(prompt, &context("mine"), &[context("a"), context("b")]),
        context("mine\n\na\n\nb")
    );
    assert_eq!(
        added(prompt, &context("mine"), &[context("a"), deny("no")]),
        deny("no"),
        "a prompt that goes nowhere takes its text with it"
    );
}
