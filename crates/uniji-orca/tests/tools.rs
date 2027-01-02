//! Tool calls as they are drawn: shell terminals, edit diffs, plans, and items sent shortened.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use serde_json::{Value, json};
use uniji_orca::testing::FakeOrca;
use uniji_protocol::event::Event;
use uniji_server::backend::Backend as _;

use crate::common::{
    bodies, call, companion_id, connected, diff, heard, message, opened, pairs, read, session_id,
    until_read,
};

async fn shown(items: Vec<Value>) -> Vec<Value> {
    let fake = FakeOrca::start().await;
    fake.journal(&session_id(), items);
    let hub = connected(&fake).await;
    bodies(&opened(&hub).await)
}

fn output(terminal: &Value) -> String {
    let data = terminal["output"]["data"].as_str().expect("output");
    String::from_utf8(STANDARD.decode(data).unwrap()).unwrap()
}

#[tokio::test]
async fn a_shell_call_shows_a_terminal_that_grows_then_exits() {
    let fake = FakeOrca::start().await;
    let ran = |state, printed| {
        call(
            "c1",
            "Bash",
            &json!({"command": "cargo test"}),
            state,
            printed,
        )
    };
    fake.journal(&session_id(), vec![ran("running", "one\n")]);
    let hub = connected(&fake).await;
    let running = opened(&hub).await;

    let [terminal, held] = bodies(&running)
        .try_into()
        .expect("a terminal and its call");
    assert_eq!(terminal["sessionUpdate"], "terminal_update");
    assert_eq!(terminal["terminalId"], "call-c1");
    assert_eq!(terminal["command"], "cargo test");
    assert_eq!(output(&terminal), "one\n");
    assert_eq!(terminal["exitStatus"], Value::Null);
    assert_eq!(held["kind"], "execute");
    assert_eq!(held["title"], "cargo test");
    assert_eq!(held["content"][0]["terminalId"], "call-c1");

    let mut events = hub.greet().await;
    let mut settled = ran("failed", "one\ntwo\n");
    settled["body"]["exitCode"] = 101.into();
    fake.write(&session_id(), vec![settled]);
    heard(&mut events, |event| {
        matches!(event, Event::TranscriptUpdate(update) if update.entry_id == running.transcript[1].id)
    })
    .await;

    let after = opened(&hub).await;
    assert_eq!(after.transcript.len(), 2);
    assert_eq!(after.transcript[0].id, running.transcript[0].id);
    let [terminal, held] = bodies(&after).try_into().expect("the same two");
    assert_eq!(output(&terminal), "one\ntwo\n");
    assert_eq!(terminal["exitStatus"]["exitCode"], 101);
    assert_eq!(held["status"], "failed");
}

#[tokio::test]
async fn only_a_shell_call_carries_the_description_in_its_input() {
    let described = |said: Value| json!({"command": "make", "description": said});
    let drawn = shown(vec![
        call("c1", "Bash", &described(json!("Build it")), "completed", ""),
        call("c2", "Bash", &described(json!(" ")), "completed", ""),
        call("c3", "Agent", &described(json!("Map it")), "completed", ""),
        call(
            "c4",
            "Bash",
            &json!({"command": "make", "command_description": "Build it"}),
            "completed",
            "",
        ),
    ])
    .await;

    let told: Vec<&Value> = drawn
        .iter()
        .filter(|body| body["sessionUpdate"] == "tool_call_update")
        .map(|body| &body["_meta"]["sh.uniji/toolCall"])
        .collect();
    assert_eq!(
        told,
        [
            &json!({"description": "Build it"}),
            &Value::Null,
            &Value::Null,
            &json!({"description": "Build it"}),
        ]
    );
}

#[tokio::test]
async fn a_completed_claude_edit_write_and_multiedit_each_carry_a_diff() {
    let edit = json!({"file_path": "/repo/a.txt", "old_string": "old", "new_string": "new"});
    let write = json!({"file_path": "/repo/b.txt", "content": "fresh\n"});
    let multi = json!({"file_path": "/repo/c.txt", "edits": [
        {"old_string": "a", "new_string": "b"}, {"old_string": "c", "new_string": "d"}]});

    let drawn = shown(vec![
        call("e1", "Edit", &edit, "completed", "updated"),
        call(
            "w1",
            "Write",
            &write,
            "completed",
            "File created successfully at: /repo/b.txt",
        ),
        call("m1", "MultiEdit", &multi, "completed", "updated"),
    ])
    .await;

    let diffs: Vec<usize> = drawn
        .iter()
        .map(|call| {
            let content = call["content"].as_array().unwrap();
            assert!(content.iter().all(|item| item["type"] == "diff"), "{call}");
            content.len()
        })
        .collect();
    assert_eq!(diffs, [1, 1, 2]);
    assert!(drawn.iter().all(|call| call["kind"] == "edit"));
    assert_eq!(drawn[0]["title"], "Edit /repo/a.txt");
    assert_eq!(drawn[1]["content"][0]["changes"][0]["operation"], "add");
}

/// An edit of `/repo/a.txt` whose result Orca resolved into `patch`.
fn patched(id: &str, input: &Value, state: &str, patch: Value) -> Value {
    let mut item = call(id, "Edit", input, state, "updated");
    item["body"]["editPatch"] = patch;
    item
}

fn two_hunks() -> Value {
    json!({"filePath": "/repo/a.txt", "hunks": [
        {"oldStart": 41, "oldLines": 3, "newStart": 41, "newLines": 3,
            "lines": [" before", "-old", "+new", " after"]},
        {"oldStart": 90, "oldLines": 0, "newStart": 90, "newLines": 0,
            "lines": ["-old", "+new", "+more", "\\ No newline at end of file"]}]})
}

#[tokio::test]
async fn an_edit_orca_resolved_is_drawn_from_its_hunks_at_the_files_lines() {
    let edit = json!({"file_path": "/repo/a.txt", "old_string": "old", "new_string": "new"});
    let multi = json!({"file_path": "/repo/a.txt", "edits": [
        {"old_string": "a", "new_string": "b"}, {"old_string": "c", "new_string": "d"}]});
    let mut pathless = two_hunks();
    pathless.as_object_mut().unwrap().remove("filePath");

    let drawn = shown(vec![
        patched("e1", &edit, "completed", two_hunks()),
        patched("m1", &multi, "completed", two_hunks()),
        patched("e2", &edit, "completed", pathless),
    ])
    .await;

    for call in &drawn {
        assert_eq!(call["content"].as_array().unwrap().len(), 1, "{call}");
        let diff = &call["content"][0];
        assert_eq!(diff["changes"][0]["operation"], "modify");
        assert_eq!(
            diff["patch"]["text"],
            "diff --git /repo/a.txt /repo/a.txt\n--- /repo/a.txt\n+++ /repo/a.txt\n\
             @@ -41,3 +41,3 @@\n before\n-old\n+new\n after\n\
             @@ -90,1 +90,2 @@\n-old\n+new\n+more\n\\ No newline at end of file\n"
        );
    }
}

#[tokio::test]
async fn a_patch_that_is_not_the_whole_edit_leaves_the_diff_to_the_call() {
    let edit = json!({"file_path": "/repo/a.txt", "old_string": "old", "new_string": "new"});
    let mut cut = two_hunks();
    cut["cut"] = json!({"added": 900, "removed": 2});
    let emptied = json!({"hunks": [], "cut": {"added": 1, "removed": 1}});

    let drawn = shown(vec![
        call("e0", "Edit", &edit, "completed", "updated"),
        patched("e1", &edit, "completed", cut),
        patched("e2", &edit, "completed", emptied),
        patched("e3", &edit, "completed", json!({"hunks": "unreadable"})),
    ])
    .await;

    assert_eq!(drawn[0]["content"][0]["type"], "diff");
    for call in &drawn[1..] {
        assert_eq!(call["content"], drawn[0]["content"]);
    }
}

#[tokio::test]
async fn a_created_file_stays_an_add_whatever_patch_it_carries() {
    let write = json!({"file_path": "/repo/a.txt", "content": "new\n"});
    let created = "File created successfully at: /repo/a.txt";
    let plain = call("w1", "Write", &write, "completed", created);
    let mut resolved = call("w2", "Write", &write, "completed", created);
    resolved["body"]["editPatch"] = json!({"hunks": [
        {"oldStart": 0, "oldLines": 0, "newStart": 1, "newLines": 1, "lines": ["+new"]}]});

    let drawn = shown(vec![plain, resolved]).await;

    assert_eq!(drawn[1]["content"][0]["changes"][0]["operation"], "add");
    assert_eq!(drawn[1]["content"], drawn[0]["content"]);
}

#[tokio::test]
async fn a_resolved_edit_and_the_diff_item_repeating_it_are_drawn_once() {
    let fake = FakeOrca::start().await;
    let running = call("e1", "Edit", &json!({}), "running", "");
    let mut repeated = diff("x");
    repeated["itemId"] = companion_id("call-e1").into();
    fake.journal(&session_id(), vec![running, repeated.clone()]);
    let hub = connected(&fake).await;
    assert_eq!(bodies(&opened(&hub).await).len(), 1);

    let mut events = hub.greet().await;
    let settled = patched("e1", &json!({}), "completed", two_hunks());
    fake.write(&session_id(), vec![settled, repeated]);
    heard(&mut events, |event| {
        matches!(event, Event::TranscriptUpdate(_))
    })
    .await;

    let drawn = bodies(&opened(&hub).await);
    assert_eq!(drawn.len(), 1);
    let content = drawn[0]["content"].as_array().unwrap();
    assert_eq!(content.len(), 1, "{content:?}");
    assert!(
        content[0]["patch"]["text"]
            .as_str()
            .unwrap()
            .contains("@@ -41,3")
    );
}

#[tokio::test]
async fn a_failed_edit_shows_its_error_whatever_patch_it_carries() {
    let edit = json!({"file_path": "/repo/a.txt", "old_string": "old", "new_string": "new"});

    let drawn = shown(vec![patched("e1", &edit, "failed", two_hunks())]).await;

    assert_eq!(drawn[0]["content"].as_array().unwrap().len(), 1);
    assert_eq!(drawn[0]["content"][0]["content"]["text"], "updated");
}

#[tokio::test]
async fn a_failed_edit_carries_its_error_and_no_diff() {
    let edit = json!({"file_path": "/repo/a.txt", "old_string": "old", "new_string": "new"});

    let drawn = shown(vec![call(
        "e1",
        "Edit",
        &edit,
        "failed",
        "String not found",
    )])
    .await;

    assert_eq!(drawn[0]["status"], "failed");
    assert_eq!(drawn[0]["content"].as_array().unwrap().len(), 1);
    assert_eq!(
        drawn[0]["content"][0]["content"]["text"],
        "String not found"
    );
}

#[tokio::test]
async fn a_call_and_the_diff_item_repeating_it_are_drawn_once() {
    let own = json!({"file_path": "/repo/a.txt", "old_string": "old", "new_string": "new"});
    let mut repeated = diff("x");
    repeated["itemId"] = companion_id("call-e1").into();
    let mut repeated_own = diff("x");
    repeated_own["itemId"] = companion_id("call-e2").into();
    let fake = FakeOrca::start().await;
    fake.journal(
        &session_id(),
        vec![
            call("e1", "Edit a.txt", &json!({}), "completed", ""),
            repeated.clone(),
            call("e2", "Edit", &own, "completed", ""),
            repeated_own,
        ],
    );
    let hub = connected(&fake).await;

    let drawn = bodies(&opened(&hub).await);

    assert_eq!(drawn.len(), 2);
    for held in &drawn {
        assert_eq!(held["content"].as_array().unwrap().len(), 1, "{held}");
        assert_eq!(held["content"][0]["type"], "diff");
    }

    let mut events = hub.greet().await;
    fake.remove(&session_id(), &[repeated["itemId"].as_str().unwrap()]);
    heard(&mut events, |event| {
        matches!(event, Event::TranscriptUpdate(_))
    })
    .await;
    assert_eq!(bodies(&opened(&hub).await)[0]["content"], json!([]));
}

#[tokio::test]
async fn a_diff_item_whose_call_is_not_held_is_its_own_edit() {
    let mut orphan = diff("x");
    orphan["itemId"] = companion_id("call-gone").into();

    let drawn = shown(vec![orphan]).await;

    assert_eq!(drawn[0]["title"], "Edit /repo/a.txt");
}

#[tokio::test]
async fn codex_revising_its_patch_call_into_a_diff_keeps_the_call() {
    let fake = FakeOrca::start().await;
    fake.journal(
        &session_id(),
        vec![call(
            "p1",
            "apply_patch",
            &json!({"changes": []}),
            "running",
            "",
        )],
    );
    let hub = connected(&fake).await;
    let before = opened(&hub).await;
    let mut events = hub.greet().await;

    fake.write(&session_id(), vec![diff("p1")]);
    heard(&mut events, |event| {
        matches!(event, Event::TranscriptUpdate(_))
    })
    .await;

    let mut again = diff("p1");
    again["body"]["path"] = "/repo/b.txt".into();
    fake.write(&session_id(), vec![again]);
    heard(&mut events, |event| {
        matches!(event, Event::TranscriptUpdate(_))
    })
    .await;

    let after = bodies(&opened(&hub).await);
    assert_eq!(after.len(), before.transcript.len());
    assert_eq!(after[0]["title"], "Edit /repo/b.txt");
    assert_eq!(after[0]["toolCallId"], "call-p1");
    assert_eq!(after[0]["status"], "completed");
    assert_eq!(after[0]["content"][0]["type"], "diff");
}

#[tokio::test]
async fn each_plan_tool_gives_the_one_plan_updated_in_place() {
    let todo = |id, status| {
        call(
            id,
            "TodoWrite",
            &json!({"todos": [{"content": "Read", "status": status, "activeForm": "Reading"}]}),
            "completed",
            "",
        )
    };
    let fake = FakeOrca::start().await;
    fake.journal(&session_id(), vec![todo("t1", "in_progress")]);
    let hub = connected(&fake).await;
    let first = opened(&hub).await;
    assert_eq!(read(&first), pairs(&[("plan_update", "")]));
    let mut events = hub.greet().await;

    fake.write(&session_id(), vec![todo("t2", "completed")]);
    heard(&mut events, |event| {
        matches!(event, Event::TranscriptUpdate(_))
    })
    .await;

    let second = opened(&hub).await;
    assert_eq!(second.transcript.len(), 1);
    assert_eq!(second.transcript[0].id, first.transcript[0].id);
    let plan = &bodies(&second)[0]["plan"];
    assert_eq!(plan["entries"][0]["status"], "completed");

    for (name, input) in [
        (
            "update_plan",
            json!({"plan": [{"step": "Build", "status": "inProgress"}]}),
        ),
        (
            "update_steps",
            json!({"steps": [{"title": "Ship", "status": "done"}]}),
        ),
    ] {
        let drawn = shown(vec![call("p1", name, &input, "completed", "")]).await;
        assert_eq!(drawn[0]["sessionUpdate"], "plan_update", "{name}");
        assert_eq!(drawn[0]["plan"]["entries"].as_array().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn a_running_plan_call_without_its_list_draws_nothing() {
    let drawn = shown(vec![call("t1", "TodoWrite", &json!({}), "running", "")]).await;

    assert_eq!(drawn, Vec::<Value>::new());
}

#[tokio::test]
async fn a_removed_plan_call_gives_the_plan_back_then_takes_it_away() {
    let todo = |id, step| {
        call(
            id,
            "TodoWrite",
            &json!({"todos": [{"content": step, "status": "pending"}]}),
            "completed",
            "",
        )
    };
    let fake = FakeOrca::start().await;
    fake.journal(
        &session_id(),
        vec![
            message("u1", "user", "Go"),
            todo("t1", "One"),
            todo("t2", "Two"),
        ],
    );
    let hub = connected(&fake).await;
    opened(&hub).await;
    let mut events = hub.greet().await;

    fake.remove(&session_id(), &["t2"]);
    heard(&mut events, |event| {
        matches!(event, Event::TranscriptUpdate(_))
    })
    .await;
    assert_eq!(
        bodies(&opened(&hub).await)[1]["plan"]["entries"][0]["content"],
        "One"
    );

    fake.remove(&session_id(), &["t1"]);
    until_read(&hub, &[("user_message", "Go")]).await;
}

#[tokio::test]
async fn a_settled_item_sent_shortened_is_read_whole() {
    let input = json!({"command": "seq 9"});
    let cut = |id, state| {
        let mut item = call(id, "Bash", &input, state, "1\n");
        item["shortened"] = true.into();
        item
    };
    let fake = FakeOrca::start().await;
    fake.whole_item(call("c1", "Bash", &input, "completed", "1\n2\n3\n"));
    fake.whole_item(call("c3", "Bash", &input, "running", "not read"));
    fake.journal(
        &session_id(),
        vec![
            cut("c1", "completed"),
            cut("c2", "completed"),
            cut("c3", "running"),
        ],
    );
    let hub = connected(&fake).await;

    let drawn = bodies(&opened(&hub).await);

    let printed: Vec<String> = drawn.iter().step_by(2).map(output).collect();
    assert_eq!(printed, ["1\n2\n3\n", "1\n", "1\n"]);
    let read: Vec<Value> = fake
        .requests("agentSession.item")
        .iter()
        .map(|params| params["itemId"].clone())
        .collect();
    assert_eq!(read, [json!("c1"), json!("c2")]);
}
