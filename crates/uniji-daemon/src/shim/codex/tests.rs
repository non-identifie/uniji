use super::*;
use crate::shim::testing::written;

const UNIJI: &str = "/opt/uniji";

fn value(text: &str) -> Value {
    serde_json::from_str(text).expect("JSON")
}

fn with(file: &Value) -> Value {
    value(
        &ENTRIES
            .with(&file.to_string(), Path::new(UNIJI))
            .expect("installs"),
    )
}

fn theirs(command: &str) -> Value {
    json!({"hooks": [{"type": "command", "command": command}]})
}

#[test]
fn the_entry_is_on_each_event_codex_has_and_leaves_a_compaction_out() {
    let hooks = with(&json!({}))["hooks"].clone();
    let events: Vec<_> = hooks.as_object().expect("an object").keys().collect();
    assert_eq!(
        events,
        [
            "PreToolUse",
            "PostToolUse",
            "UserPromptSubmit",
            "SessionStart"
        ]
    );
    assert_eq!(
        hooks["PreToolUse"],
        json!([{"hooks": [{"type": "command", "timeout": 3600,
            "command": "/opt/uniji hook PreToolUse --agent codex || exit 1"}]}])
    );
    assert_eq!(
        hooks["SessionStart"][0]["matcher"],
        "startup|clear|resume|fork"
    );
}

#[test]
fn a_persons_hook_behind_ours_keeps_the_place_its_trust_is_on() {
    let mut file = with(&json!({"hooks": {"PreToolUse": [theirs("first")]}}));
    let groups = file["hooks"]["PreToolUse"].as_array_mut();
    groups.expect("a list").push(theirs("last"));
    let place = |file: &Value| file["hooks"]["PreToolUse"][2].clone();

    let moved = ENTRIES.with(&file.to_string(), Path::new("/usr/bin/uniji"));
    let moved = value(&moved.expect("updates"));
    assert_eq!(place(&moved), theirs("last"));
    assert_eq!(with(&moved), file, "ours is back where it was");

    let without = value(&ENTRIES.without(&file.to_string()).expect("uninstalls"));
    assert_eq!(
        without,
        json!({"hooks": {"PreToolUse": [theirs("first"), {"hooks": []}, theirs("last")]}})
    );
    assert_eq!(place(&with(&without)), theirs("last"));
}

#[test]
fn an_update_runs_ours_where_it_ran_and_takes_no_empty_group_for_its_place() {
    let empty = json!({"hooks": []});
    let file = with(&json!({"hooks": {"PreToolUse": [empty, theirs("first")]}}));
    let groups = |file: &Value| file["hooks"]["PreToolUse"].clone();
    assert_eq!(groups(&file)[0], empty);
    assert_eq!(groups(&file)[1], theirs("first"));

    let moved = ENTRIES.with(&file.to_string(), Path::new("/usr/bin/uniji"));
    let moved = value(&moved.expect("updates"));
    assert_eq!(groups(&moved)[0], empty);
    assert_eq!(groups(&moved)[1], theirs("first"));
    assert!(ENTRIES.is_ours(&groups(&moved)[2]["hooks"][0]));
}

#[test]
fn a_persons_hook_after_ours_in_one_group_is_never_moved_up() {
    let mut file = with(&json!({}));
    let handlers = file["hooks"]["PreToolUse"][0]["hooks"].as_array_mut();
    let handlers = handlers.expect("a list");
    handlers.push(json!({"type": "command", "command": "mine"}));
    let shared = file.to_string();
    for edited in [
        ENTRIES.without(&shared),
        ENTRIES.with(&shared, Path::new("/usr/bin/uniji")),
    ] {
        let refused = edited.expect_err("it would move");
        assert!(refused.contains("a group of its own"), "{refused}");
    }

    let handlers = file["hooks"]["PreToolUse"][0]["hooks"].as_array_mut();
    handlers.expect("a list").reverse();
    let without = value(&ENTRIES.without(&file.to_string()).expect("uninstalls"));
    assert_eq!(without, json!({"hooks": {"PreToolUse": [theirs("mine")]}}));
}

/// A Codex that lists `hooks`, and takes a trust when `takes` says so.
fn codex(mut hooks: Value, takes: bool) -> impl FnMut(&str, Value) -> Result<Value, String> {
    move |method, params| {
        if method == "config/batchWrite" {
            assert_ne!(params["edits"], json!([]));
            for edit in params["edits"].as_array().into_iter().flatten() {
                for hook in hooks.as_array_mut().into_iter().flatten() {
                    let path = format!("hooks.state.{}.trusted_hash", hook["key"]);
                    if takes && edit["keyPath"] == path {
                        assert_eq!(edit["value"], hook["currentHash"]);
                        hook["trustStatus"] = "trusted".into();
                    }
                }
            }
            return Ok(json!({"status": "ok"}));
        }
        assert_eq!((method, &params), ("hooks/list", &json!({"cwds": ["/c"]})));
        Ok(json!({"data": [{"hooks": hooks, "warnings": ["a warning"], "errors": []}]}))
    }
}

fn listed(command: &str, trust: &str) -> Value {
    json!({
        "key": format!("/c/hooks.json:{command}:0:0"), "command": command, "source": "user",
        "sourcePath": "/c/hooks.json",
        "enabled": true, "currentHash": format!("sha256:{command}"), "trustStatus": trust,
    })
}

fn trust_in(hooks: &[Value], takes: bool) -> Result<bool, String> {
    let commands = ["ours".to_string(), "ours too".to_string()];
    trusted(&mut codex(hooks.into(), takes), Path::new("/c"), &commands)
}

#[test]
fn a_hook_is_trusted_by_the_hash_listed_and_only_when_it_is_not_yet() {
    let new = [listed("ours", "untrusted"), listed("ours too", "modified")];
    assert_eq!(trust_in(&new, true), Ok(true));
    let known = [listed("ours", "trusted"), listed("ours too", "trusted")];
    assert_eq!(trust_in(&known, true), Ok(false));
}

#[test]
fn nobody_elses_hook_is_trusted() {
    let mut elsewhere = listed("ours", "untrusted");
    elsewhere["key"] = "/c/config.toml:ours:0:0".into();
    elsewhere["sourcePath"] = "/c/config.toml".into();
    let error = trust_in(std::slice::from_ref(&elsewhere), true);
    error.expect_err("the same command in another file is not the one installed");
    let hooks = json!([
        listed("ours", "untrusted"),
        listed("ours too", "trusted"),
        listed("theirs", "untrusted"),
        elsewhere
    ]);
    let mut inner = codex(hooks, true);
    let mut asked = Vec::new();
    let mut ask = |method: &str, params: Value| {
        asked.push(params["edits"].clone());
        inner(method, params)
    };
    let commands = ["ours".to_string(), "ours too".to_string()];
    trusted(&mut ask, Path::new("/c"), &commands).expect("trusts");
    assert_eq!(asked[1].as_array().expect("the edits").len(), 1);
    assert_eq!(asked[1][0]["value"], "sha256:ours");
}

#[test]
fn a_hook_codex_would_not_run_is_said_rather_than_skipped() {
    let new = listed("ours", "untrusted");
    let known = listed("ours too", "trusted");
    let refused = trust_in(&[new.clone(), known.clone()], false).expect_err("not taken");
    assert!(refused.contains("untrusted"), "{refused}");
    let absent = trust_in(std::slice::from_ref(&known), true).expect_err("not listed");
    assert!(absent.contains("`ours`"), "{absent}");
    assert!(absent.contains("a warning"), "{absent}");
    let mut off = new;
    off["enabled"] = false.into();
    let off = trust_in(&[off, known], true).expect_err("turned off");
    assert!(off.contains("turned off"), "{off}");
}

#[test]
fn the_persons_own_codex_is_asked_before_the_adapters() {
    let bin = tempfile::tempdir().expect("a directory");
    let own = bin.path().join("codex");
    std::fs::write(&own, "").expect("writes");
    let mode = std::os::unix::fs::PermissionsExt::from_mode(0o755);
    std::fs::set_permissions(&own, mode).expect("chmod");
    let on_path = bin.path().to_string_lossy().into_owned();
    let asked = |path: &str, declared: Option<&str>| {
        programs(&Machine {
            home: Path::new("/h"),
            var: &|name| (name == "PATH").then(|| path.to_string()),
            uniji: Path::new(UNIJI),
            declared: &|_| declared.map(str::to_string),
        })
    };
    let adapter = Some("npx -y codex-acp");
    let own = vec![own.display().to_string()];
    let brought = ["npx", "-y", "codex-acp", "cli"].map(str::to_string);
    let brought = brought.to_vec();
    assert_eq!(asked(&on_path, adapter), [own, brought.clone()]);
    assert_eq!(asked("", adapter), [brought]);
    assert_eq!(asked("", None), [] as [Vec<String>; 0]);
}

fn payload(tool: &str, input: &Value) -> Value {
    json!({
        "session_id": "01a2", "turn_id": "01a3", "transcript_path": "/t.jsonl", "cwd": "/work",
        "hook_event_name": "PreToolUse", "model": "m", "permission_mode": "default",
        "tool_name": tool, "tool_input": input, "tool_use_id": "call_1",
    })
}

fn event(name: &str, payload: &Value) -> Value {
    written(read(name, payload))
}

#[test]
fn a_call_reads_as_the_catalogs_event() {
    let input = json!({"command": "git status"});
    let mut wanted = json!({
        "hook_event_name": "PreToolUse", "agent": "codex", "agent_session_id": "01a2",
        "cwd": "/work", "transcript_path": "/t.jsonl", "tool_use_id": "call_1",
        "tool_name": "Bash", "tool_input": input,
        "tool_profile": {"name": "shell", "input": {"command": "git status"}},
    });
    let mut sent = payload("Bash", &input);
    assert_eq!(event("PreToolUse", &sent), wanted);

    sent["tool_response"] = "out\n".into();
    wanted["hook_event_name"] = "PostToolUse".into();
    wanted["tool_result"] = "out\n".into();
    assert_eq!(
        event("PostToolUse", &sent),
        wanted,
        "Codex gives no exit code, so the profile says no result"
    );
    read("Stop", &sent).expect_err("not carried");
}

#[test]
fn a_patch_is_a_change_to_each_file_it_names() {
    let patch = "*** Begin Patch\n*** Add File: made.txt\n+*** Delete File: not-this\n\
                 *** Update File: /old.rs\n*** Move to: new.rs\n@@\n-a\n+b\n\
                 *** Delete File: gone\n*** End Patch";
    let mut sent = payload("apply_patch", &json!({"command": patch}));
    let read = event("PreToolUse", &sent);
    assert_eq!(
        read["tool_profile"],
        json!({"name": "file.modify", "input": {"operations": [
            {"kind": "write", "path": "/work/made.txt"},
            {"kind": "edit", "path": "/old.rs"},
            {"kind": "move", "from": "/old.rs", "to": "/work/new.rs"},
            {"kind": "delete", "path": "/work/gone"},
        ]}})
    );
    let mut result = |gave: &str| {
        sent["tool_response"] = gave.into();
        event("PostToolUse", &sent)["tool_profile"]["result"].clone()
    };
    assert_eq!(
        result("Exit code: 0\nWall time: 0.3 seconds\nOutput:\nSuccess."),
        json!({})
    );
    let failed = "Exit code: 1\nOutput:\nno such file";
    assert_eq!(result(failed), json!({"error": failed}));
}

#[test]
fn a_patch_that_names_no_file_has_no_profile() {
    let empty = payload(
        "apply_patch",
        &json!({"command": "*** Begin Patch\n*** End Patch"}),
    );
    assert_eq!(event("PreToolUse", &empty)["tool_profile"], Value::Null);
}

#[test]
fn the_other_tools_are_placed_by_what_they_do() {
    let mut mcp = payload("mcp__github__create_issue", &json!({"title": "t"}));
    mcp["tool_response"] = json!({"content": [{"type": "text", "text": "x"}], "isError": true});
    assert_eq!(
        event("PostToolUse", &mcp)["tool_profile"],
        json!({"name": "mcp",
            "input": {"server": "github", "name": "create_issue", "arguments": {"title": "t"}},
            "result": {"content": [{"type": "text", "text": "x"}], "isError": true}})
    );
    let mut image = payload("view_image", &json!({"path": "a.png"}));
    image["tool_response"] = json!([{"type": "input_image", "image_url": "data:x"}]);
    assert_eq!(
        event("PostToolUse", &image)["tool_profile"],
        json!({"name": "file.read", "input": {"path": "/work/a.png"}})
    );
    let plan = payload("update_plan", &json!({"plan": []}));
    assert_eq!(event("PreToolUse", &plan)["tool_profile"], Value::Null);
}

fn said(event: &str, given: &Value) -> Value {
    let given = serde_json::from_value(given.clone()).expect("an answer");
    answer(event, given, &[]).map_or(Value::Null, |text| {
        let mut said = value(&text);
        match said.get_mut("hookSpecificOutput") {
            Some(output) => {
                assert_eq!(output["hookEventName"], event);
                output
                    .as_object_mut()
                    .expect("an object")
                    .remove("hookEventName");
                output.take()
            }
            None => said,
        }
    })
}

#[test]
fn an_ask_is_a_deny_that_says_the_person_must_approve() {
    let asked = |given: Value| {
        let said = said("PreToolUse", &given);
        assert_eq!(said["permissionDecision"], "deny");
        assert_eq!(said["updatedInput"], Value::Null);
        let reason = said["permissionDecisionReason"].as_str().expect("a reason");
        assert!(reason.contains("must approve this call"), "{reason}");
        reason.to_string()
    };
    assert!(asked(json!({"decision": "ask", "reason": "it pushes"})).contains("it pushes"));
    asked(json!({"decision": "ask"}));
    let rewritten = json!({"decision": "ask", "updated_input": {"command": "rtk ls"}});
    assert!(asked(rewritten).contains("rtk ls"));
}

#[test]
fn a_refusal_always_has_a_reason_since_codex_passes_one_without() {
    assert_eq!(
        said("PreToolUse", &json!({"decision": "deny", "reason": "no"})),
        json!({"permissionDecision": "deny", "permissionDecisionReason": "no"})
    );
    let blank = json!({"decision": "deny", "reason": " "});
    let reason = "a hook refused it and gave no reason";
    assert_eq!(
        said("PreToolUse", &blank)["permissionDecisionReason"],
        reason
    );
    assert_eq!(
        said("UserPromptSubmit", &blank),
        json!({"decision": "block", "reason": reason})
    );
}

#[test]
fn a_rewrite_goes_with_an_allow_and_an_allow_with_nothing_else() {
    let rewritten = json!({"command": "rtk ls"});
    for given in [
        json!({"updated_input": rewritten}),
        json!({"decision": "allow", "updated_input": rewritten}),
    ] {
        assert_eq!(
            said("PreToolUse", &given),
            json!({"permissionDecision": "allow", "updatedInput": rewritten})
        );
    }
    let allowed = json!({"decision": "allow", "reason": "fine"});
    assert_eq!(said("PreToolUse", &allowed), Value::Null);
    let text = json!({"updated_input": "rtk ls"});
    assert_eq!(said("PreToolUse", &text)["permissionDecision"], "deny");
}

#[test]
fn a_context_reaches_codex_on_every_event() {
    let given = json!({"additional_context": "read this"});
    for event in ["PreToolUse", "PostToolUse", "UserPromptSubmit"] {
        assert_eq!(
            said(event, &given),
            json!({"additionalContext": "read this"})
        );
    }
    assert_eq!(
        said(
            "PreToolUse",
            &json!({"decision": "allow", "additional_context": "read this"})
        ),
        json!({"additionalContext": "read this"}),
        "Codex would drop it with an allow it does not take"
    );
    assert_eq!(
        said(
            "SessionStart",
            &json!({"decision": "continue", "reason": "read the notes"})
        ),
        json!({"additionalContext": "read the notes"})
    );
    assert_eq!(
        said(
            "PostToolUse",
            &json!({"decision": "deny", "reason": "the hook gave no answer"})
        ),
        json!({"additionalContext": "the hook gave no answer"}),
        "a call that ran has nothing to refuse"
    );
}

#[test]
fn a_thread_the_adapter_keeps_to_itself_is_told_from_one_a_person_started() {
    let own = |event: &str, transcript: Value, adapter: Option<Agent>, thread: Option<&str>| {
        let payload = json!({"transcript_path": transcript});
        let var = |name: &str| {
            thread
                .filter(|_| name == "CODEX_THREAD_ID")
                .map(str::to_string)
        };
        Agent::Codex.is_agents_own(event, &payload, adapter, &var)
    };
    let codex = Some(Agent::Codex);
    for event in [START, PROMPT] {
        assert!(own(event, Value::Null, codex, None));
        assert!(!own(event, json!("/t.jsonl"), codex, None));
        assert!(!own(event, Value::Null, None, None), "outside Uniji");
        assert!(!own(event, Value::Null, Some(Agent::Claude), None));
        assert!(!own(event, Value::Null, codex, Some("01a2")));
    }
    assert!(!own(BEFORE, Value::Null, codex, None));
}

#[test]
fn an_adapter_is_codexs_by_its_name_or_its_command() {
    let of = |id, command| Agent::of_adapter(id, command);
    assert_eq!(of("codex-acp", None), Some(Agent::Codex));
    let command = Some("npx -y codex-acp@2.17.0");
    assert_eq!(of("mine", command), Some(Agent::Codex));
    assert_eq!(of("other", Some("other acp")), None);
    assert_eq!(of("mine", None), None);
}

#[test]
fn trust_is_dropped_only_where_codex_lists_every_hook_of_ours() {
    let home = tempfile::tempdir().expect("a home");
    let codex = home.path().join(".codex");
    std::fs::create_dir(&codex).expect("creates");
    let installed = with(&json!({})).to_string();
    std::fs::write(codex.join("hooks.json"), installed).expect("writes");
    let fake = codex.join("codex");
    std::fs::write(
        &fake,
        "while read -r line; do case $line in *'\"id\"'*) id=$((id + 1)); \
         echo \"{\\\"id\\\":$id,\\\"result\\\":{}}\" ;; esac; done",
    )
    .expect("writes");
    let machine = Machine {
        home: home.path(),
        var: &|_| None,
        uniji: Path::new(UNIJI),
        declared: &|_| Some(format!("sh {}", fake.display())),
    };
    assert_eq!(held_trust(&machine), Ok(vec![]), "no state to ask about");

    let key = format!("{}:stop:0:0", hooks_file(&codex).display());
    let config = format!("[{}]\ntrusted_hash = \"1\"\n", state_path(&key));
    std::fs::write(codex.join("config.toml"), config).expect("writes");
    let why = held_trust(&machine).expect_err("none is listed");
    assert!(why.contains("does not list every hook"), "{why}");

    std::fs::write(codex.join("config.toml"), "token = secret").expect("writes");
    let why = held_trust(&machine).expect_err("unreadable");
    assert_eq!(why, "it is not valid TOML");
}
