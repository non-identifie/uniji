use super::*;
use crate::shim::testing::State;

const UNIJI: &str = "/opt/uniji";

fn value(text: &str) -> Value {
    serde_json::from_str(text).expect("JSON")
}

fn on(home: &Path) -> Machine<'_> {
    Machine {
        home,
        var: &|_| None,
        uniji: Path::new(UNIJI),
        declared: &|_| None,
    }
}

const COMMAND: &str = "/bin/sh -c '/opt/uniji hook pre_tool_call --agent hermes || exit 1'";

#[test]
fn an_install_adds_each_hook_and_an_approval_of_its_exact_pair() {
    let home = tempfile::tempdir().expect("a home");
    let machine = on(home.path());
    let written = Agent::Hermes.install(&machine).expect("installs");
    let names: Vec<_> = written
        .iter()
        .map(|file| file.path.file_name().and_then(|name| name.to_str()))
        .collect();
    assert_eq!(
        names,
        [Some("shell-hooks-allowlist.json"), Some("config.yaml")]
    );

    let config = std::fs::read_to_string(&written[1].path).expect("reads");
    let held = yaml::installed(&config, &is_ours).expect("YAML");
    let pairs: Vec<_> = held
        .iter()
        .map(|(event, entry)| {
            let command = entry.get("command").and_then(Node::text);
            (event.as_str(), command.expect("a command"))
        })
        .collect();
    assert_eq!(pairs[0], ("pre_tool_call", COMMAND));
    let events: Vec<_> = pairs.iter().map(|(event, _)| *event).collect();
    assert_eq!(
        events,
        [
            "pre_tool_call",
            "post_tool_call",
            "pre_llm_call",
            "pre_llm_call"
        ]
    );
    assert!(pairs[2].1.contains("hook on_session_start --agent"));

    let approvals = std::fs::read_to_string(&written[0].path).expect("reads");
    let approvals = value(&approvals)["approvals"].clone();
    let approved: Vec<_> = approvals
        .as_array()
        .expect("a list")
        .iter()
        .map(|one| {
            let said = |key: &str| one[key].as_str().expect("text");
            (said("event"), said("command"))
        })
        .collect();
    assert_eq!(approved, pairs);
}

#[test]
fn a_hook_hermes_has_no_approval_of_is_said_to_be_untrusted() {
    let home = tempfile::tempdir().expect("a home");
    let machine = on(home.path());
    let written = Agent::Hermes.install(&machine).expect("installs");
    let state = || Agent::Hermes.state(&machine).expect("reads");
    assert_eq!(state(), State::Current);

    let allowlist = &written[0].path;
    let whole = std::fs::read_to_string(allowlist).expect("reads");
    let mut one_short = value(&whole);
    one_short["approvals"][0]["event"] = "post_tool_call".into();
    for unapproved in [one_short.to_string(), String::new()] {
        std::fs::write(allowlist, unapproved).expect("writes");
        assert_eq!(state(), State::Untrusted);
        let again = Agent::Hermes.install(&machine).expect("approves");
        let changed: Vec<_> = again.iter().map(|file| file.changed).collect();
        assert_eq!(changed, [true, false]);
        assert_eq!(state(), State::Current);
    }

    std::fs::remove_file(&written[1].path).expect("removes");
    assert_eq!(state(), State::Missing, "an approval alone runs nothing");
}

#[test]
fn a_persons_approvals_and_what_hermes_noted_of_ours_stay() {
    let theirs = json!({"event": "pre_tool_call", "command": "mine", "approved_at": "then"});
    let file = json!({"approvals": [theirs], "other": 1}).to_string();
    let ours = approved(&file, Path::new(UNIJI)).expect("approves");
    let mut noted = value(&ours);
    assert_eq!(noted["approvals"][0], theirs);
    noted["approvals"][1]["approved_at"] = "now".into();
    let noted = noted.to_string();
    assert_eq!(approved(&noted, Path::new(UNIJI)).expect("again"), noted);

    let left = unapproved(&noted, &[]).expect("takes out");
    assert_eq!(value(&left), value(&file));

    for (held, left) in [
        ("", ""),
        ("{\"approvals\": []}", ""),
        ("{\"other\": 1}", "{\"other\": 1, \"approvals\": []}"),
    ] {
        let ours = approved(held, Path::new(UNIJI)).expect("approves");
        let taken = unapproved(&ours, &[]).expect("takes out");
        assert_eq!(taken.is_empty(), left.is_empty());
        if !left.is_empty() {
            assert_eq!(value(&taken), value(left));
        }
    }
}

#[test]
fn an_unreadable_allowlist_leaves_the_configuration_alone() {
    let home = tempfile::tempdir().expect("a home");
    let hermes = home.path().join(".hermes");
    std::fs::create_dir(&hermes).expect("creates");
    for unreadable in ["{", "{\"approvals\": {}}"] {
        std::fs::write(hermes.join("shell-hooks-allowlist.json"), unreadable).expect("writes");
        let install = Agent::Hermes.install(&on(home.path()));
        install.expect_err(unreadable);
        assert!(!hermes.join("config.yaml").exists());
    }
}

fn tool(name: &str, input: &Value, result: Option<&Value>) -> Value {
    let mut payload = json!({
        "hook_event_name": "pre_tool_call", "tool_name": name, "tool_input": input,
        "session_id": "child", "cwd": "/opt/hermes",
        "extra": {"tool_call_id": "c1", "conversation_id": "parent"},
    });
    if let Some(result) = result {
        payload["extra"]["result"] = result.to_string().into();
    }
    payload
}

fn call_read(event: &str, payload: &Value) -> Value {
    let input = read(event, payload).expect("reads");
    Value::Object(input.to_object().expect("encodes"))
}

#[test]
fn a_call_is_of_the_conversation_and_of_no_directory() {
    let input = json!({"command": "ls"});
    let gave = json!({"output": "a", "exit_code": 3, "error": null});
    let ended = call_read(ENDED, &tool("terminal", &input, Some(&gave)));
    assert_eq!(
        ended,
        json!({
            "hook_event_name": "PostToolUse", "agent": "hermes", "agent_session_id": "parent",
            "tool_use_id": "c1", "tool_name": "terminal", "tool_input": input,
            "tool_profile": {"name": "shell", "input": input,
                "result": {"output": "a", "exit_code": 3}},
            "tool_result": gave,
        })
    );
    let mut alone = tool("terminal", &input, None);
    alone["extra"]["conversation_id"] = "".into();
    assert_eq!(call_read(CALL, &alone)["agent_session_id"], "child");
}

#[test]
fn a_tool_is_placed_by_what_it_does() {
    let patch = "*** Begin Patch\n*** Update File: a\n*** Move File: a -> b\n*** Delete File: /c\n";
    for (name, input, placed) in [
        (
            "read_file",
            json!({"path": "~/a"}),
            json!({"name": "file.read", "input": {"path": "~/a"}}),
        ),
        (
            "write_file",
            json!({"path": "a", "content": ""}),
            json!({"name": "file.modify", "input": {"operations": [{"kind": "write", "path": "a"}]}}),
        ),
        (
            "patch",
            json!({"path": "/a", "old_string": "x", "new_string": "y"}),
            json!({"name": "file.modify", "input": {"operations": [{"kind": "edit", "path": "/a"}]}}),
        ),
        (
            "patch",
            json!({"patch": patch}),
            json!({"name": "file.modify", "input": {"operations": [
                {"kind": "edit", "path": "a"}, {"kind": "move", "from": "a", "to": "b"},
                {"kind": "delete", "path": "/c"}]}}),
        ),
        (
            "web_search",
            json!({"query": "q"}),
            json!({"name": "web.search", "input": {"queries": ["q"]}}),
        ),
        (
            "web_extract",
            json!({"urls": ["https://a.b"]}),
            json!({"name": "web.fetch", "input": {"url": "https://a.b"}}),
        ),
        (
            "web_extract",
            json!({"urls": ["https://a.b", "https://c.d"]}),
            Value::Null,
        ),
        (
            "mcp__github__create_issue",
            json!({"title": "t"}),
            json!({"name": "mcp", "input": {"server": "github", "name": "create_issue",
                "arguments": {"title": "t"}}}),
        ),
        ("todo", json!({}), Value::Null),
    ] {
        let read = call_read(CALL, &tool(name, &input, None));
        let found = read.get("tool_profile").cloned().unwrap_or(Value::Null);
        assert_eq!(found, placed, "{name}");
    }
}

#[test]
fn a_patch_call_names_the_files_hermes_would_change() {
    let edits = |path: &str| json!([{"kind": "edit", "path": path}]);
    let replace = |more: Value| {
        let mut input = json!({"path": "a", "old_string": "x", "new_string": "y"});
        let more = more.as_object().expect("an object").clone();
        input.as_object_mut().expect("an object").extend(more);
        input
    };
    let whole = "*** Begin Patch\n*** Update File: b\n@@\n-x\n+y\n*** End Patch";
    for (input, operations) in [
        (replace(json!({"patch": ""})), edits("a")),
        (replace(json!({"patch": " \n"})), edits("a")),
        (replace(json!({"patch": null})), edits("a")),
        (replace(json!({"patch": whole})), edits("a")),
        (
            replace(json!({"patch": whole, "mode": "replace"})),
            edits("a"),
        ),
        (
            replace(json!({"patch": whole, "mode": "patch"})),
            edits("b"),
        ),
        (json!({"patch": whole, "mode": "replace"}), edits("b")),
        (
            json!({"patch": "*** Move File: a -> b"}),
            json!([{"kind": "move", "from": "a", "to": "b"}]),
        ),
        (
            json!({"patch": "***Update  File:a\r\n@@\r\n-x\r\n+y\r\n***Add File:b\n+*** Delete File: x\n\
                             ***\tDelete File:c d\n***Move File:e->f"}),
            json!([{"kind": "edit", "path": "a"}, {"kind": "write", "path": "b"},
                {"kind": "delete", "path": "c d"}, {"kind": "move", "from": "e", "to": "f"}]),
        ),
    ] {
        let read = call_read(CALL, &tool("patch", &input, None));
        let expected = json!({"name": "file.modify", "input": {"operations": operations}});
        assert_eq!(read["tool_profile"], expected, "{input}");
    }
}

#[test]
fn a_result_is_read_where_hermes_says_it() {
    let result = |name: &str, input: Value, gave: Value| {
        let read = call_read(ENDED, &tool(name, &input, Some(&gave)));
        read["tool_profile"].get("result").cloned()
    };
    let shell = || json!({"command": "ls"});
    let background =
        json!({"output": "Background process started", "session_id": "p", "exit_code": 0});
    assert_eq!(result("terminal", shell(), background), None);
    let path = || json!({"path": "a"});
    assert_eq!(result("read_file", path(), json!({"content": "1|a"})), None);
    let failed = json!({"error": "no"});
    assert_eq!(
        result("read_file", path(), failed.clone()),
        Some(failed.clone())
    );
    assert_eq!(
        result("write_file", path(), json!({"bytes_written": 1})),
        Some(json!({}))
    );
    assert_eq!(
        result("write_file", path(), failed.clone()),
        Some(failed.clone())
    );
    let web = json!({"success": true, "data": {"web": [
        {"title": "t", "url": "u", "description": "d", "position": 1}]}});
    assert_eq!(
        result("web_search", json!({"query": "q"}), web),
        Some(json!({"items": [{"url": "u", "title": "t", "snippet": "d"}]}))
    );
    assert_eq!(
        result("mcp__a__b", json!({}), json!({"result": "said"})),
        Some(json!({"content": [{"type": "text", "text": "said"}]}))
    );
    assert_eq!(
        result("mcp__a__b", json!({}), failed),
        Some(json!({"content": [{"type": "text", "text": "no"}], "isError": true}))
    );
    let mut plain = tool("todo", &json!({}), None);
    plain["extra"]["result"] = "done".into();
    assert_eq!(call_read(ENDED, &plain)["tool_result"], "done");
}

fn prompted(extra: &Value) -> Value {
    json!({"session_id": "s1", "tool_name": null, "tool_input": null, "cwd": "/", "extra": extra})
}

#[test]
fn a_first_prompt_is_a_start_too_and_a_later_one_is_not() {
    let first = prompted(&json!({"user_message": "hi", "is_first_turn": true, "platform": "cli"}));
    assert_eq!(
        call_read(PROMPT, &first),
        json!({"hook_event_name": "UserPromptSubmit", "agent": "hermes",
            "agent_session_id": "s1", "prompt": "hi"})
    );
    assert_eq!(
        call_read(START, &first),
        json!({"hook_event_name": "SessionStart", "agent": "hermes",
            "agent_session_id": "s1", "source": "new"})
    );
    let own = |event, payload: &Value| Agent::Hermes.is_agents_own(event, payload, None, &|_| None);
    assert!(!own(PROMPT, &first) && !own(START, &first));

    let later = prompted(&json!({"is_first_turn": false, "platform": "cli",
        "user_message": [{"type": "text", "text": "see"}, {"type": "image_url"}]}));
    assert!(!own(PROMPT, &later) && own(START, &later));
    assert_eq!(call_read(PROMPT, &later)["prompt"], "see");
}

#[test]
fn what_nobody_asked_for_and_a_refused_call_raise_nothing() {
    let own = |event, extra| Agent::Hermes.is_agents_own(event, &prompted(&extra), None, &|_| None);
    for platform in ["subagent", "curator"] {
        let extra = json!({"platform": platform, "is_first_turn": true});
        assert!(own(PROMPT, extra.clone()) && own(START, extra.clone()));
        assert!(!own(CALL, extra), "a subagent's calls are guarded");
    }
    assert!(own(ENDED, json!({"status": "blocked"})));
    assert!(!own(ENDED, json!({"status": "error"})));
}

fn said(event: &str, answer: Value, notes: &[String]) -> Value {
    let payload = tool("terminal", &json!({"command": "ls", "timeout": 5}), None);
    let answer = serde_json::from_value(answer).expect("an answer");
    let printed = Agent::Hermes.answer(event, &payload, answer, notes);
    printed.map_or(Value::Null, |printed| value(&printed))
}

#[test]
fn a_call_is_blocked_rewritten_or_put_to_the_person() {
    let rewritten = json!({"command": "ls -a", "timeout": 5});
    let short = json!({"command": "ls -a"});
    let retry = |input: &Value| format!("call the tool with this input instead: {input}");
    for (answer, printed) in [
        (json!({}), Value::Null),
        (json!({"decision": "allow"}), Value::Null),
        (
            json!({"decision": "deny", "reason": "no", "additional_context": "ever"}),
            json!({"action": "block", "message": "no\n\never\n\na note"}),
        ),
        (
            json!({"decision": "ask", "reason": "sure?"}),
            json!({"action": "approve", "message": "sure?"}),
        ),
        (
            json!({"decision": "ask", "reason": " "}),
            json!({"action": "approve", "message": "a hook asks for your approval"}),
        ),
        (
            json!({"updated_input": rewritten}),
            json!({"action": "modify", "args": rewritten}),
        ),
        (
            json!({"decision": "allow", "updated_input": short}),
            json!({"action": "block", "message": format!("{}\n\na note", retry(&short))}),
        ),
        (
            json!({"decision": "ask", "reason": "sure?", "updated_input": rewritten}),
            json!({"action": "block",
                "message": format!("sure?\n\n{}\n\na note", retry(&rewritten))}),
        ),
        (
            json!({"updated_input": "ls"}),
            json!({"action": "block",
                "message": format!("{}\n\na note", retry(&json!("ls")))}),
        ),
    ] {
        assert_eq!(
            said(CALL, answer.clone(), &["a note".to_string()]),
            printed,
            "{answer}"
        );
    }
    assert_eq!(
        said(CALL, json!({"decision": "deny"}), &[])["message"],
        "a hook refused it and gave no reason"
    );
    assert_eq!(
        said(ENDED, json!({"additional_context": "c"}), &[]),
        Value::Null
    );
}

#[test]
fn a_prompt_is_blocked_or_given_context_and_a_start_gives_it() {
    let note = ["a note".to_string()];
    for (event, answer, printed) in [
        (
            PROMPT,
            json!({"decision": "allow"}),
            json!({"context": "a note"}),
        ),
        (
            PROMPT,
            json!({"additional_context": "c"}),
            json!({"context": "c\n\na note"}),
        ),
        (
            PROMPT,
            json!({"decision": "deny", "reason": "no"}),
            json!({"action": "block", "message": "no"}),
        ),
        (
            PROMPT,
            json!({"updated_input": "  so\n"}),
            json!({"action": "block", "message": "send this instead:\n  so\n"}),
        ),
        (
            START,
            json!({"decision": "continue", "reason": "read this"}),
            json!({"context": "read this\n\na note"}),
        ),
    ] {
        assert_eq!(said(event, answer.clone(), &note), printed, "{answer}");
    }
    assert_eq!(said(PROMPT, json!({}), &[]), Value::Null);
    assert_eq!(said(START, json!({}), &[]), Value::Null);
}

#[test]
fn an_approval_said_twice_is_not_two_of_those_needed() {
    let uniji = Path::new(UNIJI);
    let mut file = value(&approved("", uniji).expect("approves"));
    let first = file["approvals"][0].clone();
    let lost = std::mem::replace(&mut file["approvals"][1], first);
    let again = value(&approved(&file.to_string(), uniji).expect("approves"));
    let held = again["approvals"].as_array().expect("a list");
    assert!(held.contains(&lost), "{again}");
}

#[test]
fn a_moved_uniji_keeps_its_old_approvals_until_the_configuration_names_the_new_one() {
    let home = tempfile::tempdir().expect("a home");
    let old = on(home.path());
    let new = Machine {
        uniji: Path::new("/usr/bin/uniji"),
        ..on(home.path())
    };
    let [allowlist, config] = Agent::Hermes
        .install(&old)
        .expect("installs")
        .try_into()
        .expect("two files");
    let held = std::fs::read_to_string(&config.path).expect("reads");

    std::fs::write(&config.path, format!("{held}\t: [")).expect("writes");
    Agent::Hermes.install(&new).expect_err("not YAML");
    let approvals = std::fs::read_to_string(&allowlist.path).expect("reads");
    assert!(approvals.contains(COMMAND), "{approvals}");

    std::fs::write(&config.path, held).expect("writes");
    assert!(Agent::Hermes.install(&new).expect("installs")[0].changed);
    let approvals = std::fs::read_to_string(&allowlist.path).expect("reads");
    assert!(!approvals.contains(UNIJI), "{approvals}");
    assert_eq!(Agent::Hermes.state(&new).expect("reads"), State::Current);
}

#[test]
fn the_shim_answers_before_hermes_stops_waiting() {
    let home = tempfile::tempdir().expect("a home");
    let config = home.path().join("config.yaml");
    let var = |name: &str| (name == "HERMES_HOME").then(|| home.path().display().to_string());
    let within = || answers_within(Path::new("/nowhere"), &var).as_secs();
    assert_eq!(within(), 25);
    for (set, seconds) in [
        ("120", 115),
        ("0", 295),
        ("600", 295),
        ("4", 2),
        ("-1", 25),
        ("soon", 25),
    ] {
        let text = format!("plugins:\n  hook_callback_timeout: {set}\n");
        std::fs::write(&config, text).expect("writes");
        assert_eq!(within(), seconds, "{set}");
    }
}
