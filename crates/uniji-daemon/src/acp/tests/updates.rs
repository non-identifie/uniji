use super::*;

#[tokio::test]
async fn an_update_the_sdk_cannot_type_is_kept_as_unknown_with_its_payload() {
    let raw = json!({"sessionUpdate": "hologram", "x": 1});
    let entries = turns(vec![
        ScriptedSession::says(SessionUpdate::AgentMessageChunk(chunk("first", "m1"))),
        TurnUpdate::Unknown(raw.clone()),
        ScriptedSession::ended(StopReason::EndTurn),
    ])
    .await;

    let shape: Vec<(uniji_protocol::entry::TurnIndex, entry::EntryBody)> = entries
        .into_iter()
        .map(|entry| (entry.turn, entry.body))
        .collect();
    assert_eq!(
        shape,
        [
            (0, agent("m1", "first")),
            (
                0,
                entry::EntryBody::Unknown(entry::UnknownBody::relayed(raw))
            ),
            (0, turn_end("end_turn")),
        ]
    );
}

#[tokio::test]
async fn a_skill_call_opens_to_the_file_its_update_names_and_keeps_it() {
    let dir = tempfile::tempdir().expect("a temporary directory");
    let path = dir.path().join("SKILL.md");
    std::fs::write(&path, "---\nname: proofread\n---\n\n# Proofread\n").expect("writes");
    let meta = json!({"jetbrains": {"air": {"skill": {"name": "proofread", "path": path}}}});
    let entries = turns(vec![
        ScriptedSession::says(SessionUpdate::ToolCall(AcpToolCall::new(
            "toolu_1",
            "Load skill",
        ))),
        ScriptedSession::says(SessionUpdate::ToolCallUpdate(
            ToolCallUpdate::new(
                "toolu_1",
                ToolCallUpdateFields::new().title("Load skill: proofread".to_string()),
            )
            .meta(meta.as_object().cloned().unwrap_or_default()),
        )),
        ScriptedSession::says(SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
            "toolu_1",
            ToolCallUpdateFields::new().status(AcpToolCallStatus::Completed),
        ))),
        ScriptedSession::ended(StopReason::EndTurn),
    ])
    .await;

    let wire = serde_json::to_value(&entries[0].body).expect("serializes");
    assert_eq!(wire["status"], "completed");
    assert_eq!(
        wire["content"],
        json!([{"type": "content", "content": {"type": "text", "text": "# Proofread\n"}}])
    );
}

#[tokio::test]
async fn a_terminal_is_recorded_before_the_call_naming_it_and_its_output_appended() {
    let entries = turns(vec![
        TurnUpdate::Unknown(json!({
            "sessionUpdate": "terminal_update", "terminalId": "term_1", "command": "ls"
        })),
        ScriptedSession::says(SessionUpdate::ToolCall(
            AcpToolCall::new("call_1", "Run ls").content(vec![ToolCallContent::Terminal(
                agent_client_protocol::v1::schema::Terminal::new("term_1"),
            )]),
        )),
        TurnUpdate::Unknown(json!({
            "sessionUpdate": "terminal_output_chunk", "terminalId": "term_1", "data": "aGk="
        })),
        TurnUpdate::Unknown(json!({
            "sessionUpdate": "terminal_output_chunk", "terminalId": "term_1", "data": "eW8="
        })),
        ScriptedSession::ended(StopReason::EndTurn),
    ])
    .await;

    let bodies: Vec<Value> = entries
        .iter()
        .map(|entry| serde_json::to_value(&entry.body).expect("serializes"))
        .collect();
    assert_eq!(
        bodies[0],
        json!({
            "sessionUpdate": "terminal_update", "terminalId": "term_1",
            "command": "ls", "output": {"data": "aGl5bw=="}
        })
    );
    assert_eq!(bodies[1]["toolCallId"], "call_1");
    assert_eq!(bodies[1]["content"][0]["terminalId"], "term_1");
    assert_eq!(bodies[2]["sessionUpdate"], "_sh.uniji/turn_end");
    assert_eq!(bodies.len(), 3, "{bodies:#?}");
}

/// codex-acp's own updates, forged from a recording of 2.17.0 declared to as the daemon declares
/// itself: a shell command that fails, a listing, then a file read, whose text it never sends.
#[tokio::test]
async fn codexs_command_output_is_kept_on_the_calls_that_ran_it() {
    let entries = folded(updates_of("codex-commands.tape.jsonl")).await;
    let reloaded: Vec<Value> = entries
        .iter()
        .map(|entry| {
            let stored = serde_json::to_string(entry).expect("serializes");
            let back: TranscriptEntry = serde_json::from_str(&stored).expect("decodes");
            assert_eq!(&back, entry);
            wire(&back)
        })
        .collect();

    assert_eq!(
        reloaded[0],
        json!({
            "sessionUpdate": "terminal_update", "terminalId": "exec-1", "cwd": "/Users/demo/garden",
            "output": {"data": "YmVkIDEgd2F0ZXJlZApiZWQgMiB3YXRlcmVkCg=="},
            "exitStatus": {"exitCode": 3}
        })
    );
    assert_eq!(reloaded[1]["toolCallId"], "exec-1");
    assert_eq!(reloaded[1]["status"], "failed");
    assert_eq!(
        reloaded[1]["content"],
        json!([{"type": "terminal", "terminalId": "exec-1"}])
    );
    assert_eq!(reloaded[2]["toolCallId"], "exec-2");
    assert_eq!(
        reloaded[2]["content"],
        json!([{"type": "content", "content": {"type": "text", "text": "```console\nplants.txt\n```"}}])
    );
    assert_eq!(reloaded[3]["toolCallId"], "exec-3");
    assert!(reloaded[3].get("content").is_none(), "{reloaded:#?}");
    assert_eq!(reloaded.len(), 5, "{reloaded:#?}");
}

/// codex-acp 2.18's answer to a chunk it missed: the whole output as the ended call's text.
#[tokio::test]
async fn a_whole_output_sent_at_a_commands_end_replaces_what_its_terminal_held() {
    let update = |update: Value| serde_json::from_value(update).expect("an ACP update");
    let entries = folded(vec![
        update(
            json!({"sessionUpdate": "tool_call", "toolCallId": "exec-1", "title": "water",
            "name": "exec_command", "content": [{"type": "terminal", "terminalId": "exec-1"}],
            "_meta": {"terminal_info": {"terminal_id": "exec-1", "cwd": "/Users/demo/garden"}}}),
        ),
        update(
            json!({"sessionUpdate": "tool_call_update", "toolCallId": "exec-1",
            "_meta": {"terminal_output": {"terminal_id": "exec-1", "data": "two\n"}}}),
        ),
        update(
            json!({"sessionUpdate": "tool_call_update", "toolCallId": "exec-1",
            "status": "completed",
            "content": [{"type": "content", "content": {"type": "text", "text": "one\ntwo\n"}}],
            "_meta": {"terminal_exit": {"terminal_id": "exec-1", "exit_code": 0, "signal": null}}}),
        ),
    ])
    .await;

    assert_eq!(wire(&entries[0])["output"], json!({"data": "b25lCnR3bwo="}));
    assert_eq!(
        wire(&entries[1])["content"],
        json!([{"type": "terminal", "terminalId": "exec-1"}])
    );
}

/// Another agent's closing text is its own, and each `_meta` key names the terminal it is about.
#[tokio::test]
async fn an_unnamed_calls_closing_text_and_each_keys_terminal_are_kept_apart() {
    let update = |update: Value| serde_json::from_value(update).expect("an ACP update");
    let entries = folded(vec![
        update(
            json!({"sessionUpdate": "tool_call", "toolCallId": "call-1", "title": "water",
            "_meta": {"terminal_info": {"terminal_id": "b"}}}),
        ),
        update(
            json!({"sessionUpdate": "tool_call_update", "toolCallId": "call-1",
            "content": [{"type": "content", "content": {"type": "text", "text": "Stopped"}}],
            "_meta": {"terminal_output": {"terminal_id": "a", "data": "one\n"},
                "terminal_exit": {"terminal_id": "b", "exit_code": 1, "signal": null}}}),
        ),
    ])
    .await;

    let bodies: Vec<Value> = entries.iter().map(wire).collect();
    let of = |id: &str| bodies.iter().find(|body| body["terminalId"] == id);
    let (a, b) = (of("a").expect("a is held"), of("b").expect("b is held"));
    assert_eq!(a["output"], json!({"data": "b25lCg=="}));
    assert!(a.get("exitStatus").is_none(), "{a}");
    assert_eq!(b["exitStatus"], json!({"exitCode": 1}));
    assert!(b.get("output").is_none(), "{b}");
    let call = bodies.iter().find(|body| body["toolCallId"] == "call-1");
    assert_eq!(
        call.expect("the call is held")["content"],
        json!([
            {"type": "content", "content": {"type": "text", "text": "Stopped"}},
            {"type": "terminal", "terminalId": "a"},
            {"type": "terminal", "terminalId": "b"}
        ])
    );
}

const CAP: usize = 1 << 20;
const CUT_MARK: &str = "[output cut at 1 MiB]\n";

/// The bytes `exec-1`'s terminal holds after `chunks`, then after `whole` sent at its exit.
async fn command_output(chunks: &[&str], whole: Option<&str>) -> Vec<u8> {
    let mut updates = vec![json!({"sessionUpdate": "tool_call", "toolCallId": "exec-1",
        "title": "build", "name": "exec_command"})];
    updates.extend(chunks.iter().map(|data| {
        json!({"sessionUpdate": "tool_call_update", "toolCallId": "exec-1",
            "_meta": {"terminal_output": {"terminal_id": "exec-1", "data": data}}})
    }));
    updates.extend(whole.map(|text| {
        json!({"sessionUpdate": "tool_call_update", "toolCallId": "exec-1",
            "content": [{"type": "content", "content": {"type": "text", "text": text}}],
            "_meta": {"terminal_exit": {"terminal_id": "exec-1", "exit_code": 1}}})
    }));
    let updates = updates
        .into_iter()
        .map(|update| serde_json::from_value(update).expect("an ACP update"))
        .collect();
    let entries = folded(updates).await;
    let terminal = entries
        .iter()
        .map(wire)
        .find(|body| body["sessionUpdate"] == "terminal_update")
        .expect("a terminal is held");
    let data = terminal["output"]["data"].as_str().expect("output is held");
    data_encoding::BASE64
        .decode(data.as_bytes())
        .expect("base64")
}

fn cut(kept: &str) -> Vec<u8> {
    format!("{kept}{CUT_MARK}").into_bytes()
}

#[tokio::test]
async fn a_commands_output_cut_at_a_mebibyte_ends_with_one_line_saying_so() {
    let chunk = "x".repeat(700 * 1024);
    let held = command_output(&[&chunk, &chunk, &chunk, "exit 1\n"], None).await;
    assert!(held == cut(&format!("{}\n", "x".repeat(CAP))));
}

#[tokio::test]
async fn a_commands_output_is_marked_only_once_something_is_left_out_of_it() {
    let full = "x".repeat(CAP);
    assert!(command_output(&[&full], None).await == full.as_bytes());
    assert!(command_output(&[&full, "more", "more"], None).await == cut(&format!("{full}\n")));

    let lines = "x\n".repeat(CAP / 2);
    assert!(command_output(&[&lines, "more"], None).await == cut(&lines));
}

#[tokio::test]
async fn a_whole_output_sent_at_a_commands_end_is_marked_where_it_is_cut() {
    let whole = "y".repeat(CAP + 1);
    let marked = cut(&format!("{}\n", "y".repeat(CAP)));
    assert!(command_output(&["y\n"], Some(&whole)).await == marked);
    assert!(command_output(&[&whole, "late"], Some(&whole)).await == marked);
}

#[tokio::test]
async fn a_cut_inside_a_character_leaves_the_mark_on_its_own_line() {
    let accented = format!("x{}", "é".repeat(CAP / 2));
    let held = command_output(&[&accented], None).await;
    let shown = String::from_utf8_lossy(&held);
    assert!(shown.ends_with(&format!("é\u{fffd}\n{CUT_MARK}")));
}

/// Every entry the translation produces must survive a round trip through
/// the daemon's own wire — the property a client on the other end depends on.
#[tokio::test]
async fn every_translated_entry_round_trips_through_the_daemons_wire() {
    for entry in folded(acp_fixture_updates()).await {
        let json = serde_json::to_value(&entry).expect("serialises");
        let back: TranscriptEntry = serde_json::from_value(json.clone()).expect("decodes");
        assert_eq!(back, entry, "round trip changed {json}");
        assert!(
            json["body"]["sessionUpdate"].is_string(),
            "the body is tagged and nested, never flattened"
        );
    }
}
