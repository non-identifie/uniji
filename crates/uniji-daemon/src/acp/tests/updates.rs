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
