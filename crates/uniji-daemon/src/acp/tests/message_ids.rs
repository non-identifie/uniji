use super::*;

#[tokio::test]
async fn an_id_resumed_in_the_same_turn_appends_to_its_first_entry() {
    let entries = folded(vec![
        SessionUpdate::AgentMessageChunk(chunk("Hel", "m1")),
        SessionUpdate::ToolCall(AcpToolCall::new("call_1", "Read src/lib.rs")),
        SessionUpdate::AgentMessageChunk(chunk("Other.", "m2")),
        SessionUpdate::AgentMessageChunk(chunk("lo", "m1")),
    ])
    .await;

    assert_eq!(entries.len(), 3, "{entries:?}");
    assert_eq!(entries[0].body, agent_chunks("m1", &["Hel", "lo"]));
    assert_eq!(entries[2].body, agent("m2", "Other."));
}

#[tokio::test]
async fn chunks_minting_a_fresh_id_each_fold_into_one_entry_per_run() {
    let entries = folded(vec![
        SessionUpdate::AgentMessageChunk(chunk("I'll", "m_a")),
        SessionUpdate::AgentMessageChunk(chunk(" check", "m_b")),
        SessionUpdate::ToolCall(AcpToolCall::new("call_1", "Read src/lib.rs")),
        SessionUpdate::AgentThoughtChunk(chunk("The", "t_a")),
        SessionUpdate::AgentThoughtChunk(chunk(" user", "t_b")),
        SessionUpdate::AgentMessageChunk(chunk("I'm", "m_c")),
        SessionUpdate::AgentMessageChunk(chunk(" **Auto**", "m_d")),
    ])
    .await;

    let bodies: Vec<entry::EntryBody> = entries.into_iter().map(|e| e.body).collect();
    assert_eq!(bodies.len(), 4, "{bodies:?}");
    assert_eq!(bodies[0], agent_chunks("m_a", &["I'll", " check"]));
    assert_eq!(bodies[2], thought_chunks("t_a", &["The", " user"]));
    assert_eq!(bodies[3], agent_chunks("m_c", &["I'm", " **Auto**"]));
}

#[tokio::test]
async fn an_id_reused_in_a_later_turn_gets_a_minted_id() {
    let entries = turns(vec![
        ScriptedSession::says(SessionUpdate::AgentMessageChunk(chunk("first", "m1"))),
        ScriptedSession::ended(StopReason::EndTurn),
        ScriptedSession::says(SessionUpdate::AgentThoughtChunk(chunk("hmm", "m1"))),
        ScriptedSession::says(SessionUpdate::AgentMessageChunk(chunk("sec", "m1"))),
        ScriptedSession::says(SessionUpdate::AgentMessageChunk(chunk("ond", "m1"))),
        ScriptedSession::ended(StopReason::EndTurn),
    ])
    .await;

    let bodies: Vec<entry::EntryBody> = entries.into_iter().map(|e| e.body).collect();
    assert_eq!(
        bodies,
        [
            agent("m1", "first"),
            turn_end("end_turn"),
            thought("m1", "hmm"),
            agent_chunks("msg-4", &["sec", "ond"]),
            turn_end("end_turn"),
        ]
    );
}

#[tokio::test]
async fn a_message_and_a_thought_sharing_an_id_keep_it() {
    let entries = folded(vec![
        SessionUpdate::AgentMessageChunk(chunk("said", "m1")),
        SessionUpdate::AgentThoughtChunk(chunk("hmm", "m1")),
    ])
    .await;

    let bodies: Vec<entry::EntryBody> = entries.into_iter().map(|e| e.body).collect();
    assert_eq!(bodies, [agent("m1", "said"), thought("m1", "hmm")]);
}

#[tokio::test]
async fn a_call_updated_in_a_later_turn_stays_one_entry() {
    let entries = turns(vec![
        ScriptedSession::says(SessionUpdate::ToolCall(
            AcpToolCall::new("call_1", "Run the tests").status(AcpToolCallStatus::InProgress),
        )),
        ScriptedSession::ended(StopReason::EndTurn),
        ScriptedSession::says(SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
            "call_1",
            ToolCallUpdateFields::new().status(AcpToolCallStatus::Completed),
        ))),
        ScriptedSession::ended(StopReason::EndTurn),
    ])
    .await;

    let calls: Vec<(uniji_protocol::entry::TurnIndex, Value)> = entries
        .iter()
        .filter(|entry| is_call(entry))
        .map(|entry| (entry.turn, wire(entry)))
        .collect();
    assert_eq!(
        calls,
        [(
            0,
            json!({"sessionUpdate": "tool_call_update", "toolCallId": "call_1",
                   "title": "Run the tests", "kind": "other", "status": "completed"})
        )]
    );
}

#[tokio::test]
async fn a_plan_revised_in_a_later_turn_patches_the_same_entry() {
    let plan = |status| {
        ScriptedSession::says(SessionUpdate::Plan(AcpPlan::new(vec![AcpPlanEntry::new(
            "read the fold",
            PlanEntryPriority::High,
            status,
        )])))
    };
    let entries = turns(vec![
        plan(PlanEntryStatus::Pending),
        ScriptedSession::ended(StopReason::EndTurn),
        plan(PlanEntryStatus::Completed),
        ScriptedSession::ended(StopReason::EndTurn),
    ])
    .await;

    let plans: Vec<Value> = entries
        .iter()
        .filter(|entry| matches!(entry.body, entry::EntryBody::PlanUpdate(_)))
        .map(|entry| wire(entry)["plan"].clone())
        .collect();
    assert_eq!(
        plans,
        [json!({"type": "items", "planId": "plan-1", "entries": [
            {"content": "read the fold", "priority": "high", "status": "completed"}
        ]})]
    );
}

#[tokio::test]
async fn a_removed_plan_is_patched_empty_then_removed_live_and_replays_without_the_removal() {
    let dir = tempfile::tempdir().expect("a temporary directory");
    let (state, mut events) = crate::testing::harness_at(
        dir.path().to_path_buf(),
        vec![("stub".to_string(), failing_runner())],
    );
    let session_id = "stub:plan-removed";
    let transcript = Arc::new(Transcript::held(Vec::new()));
    let sink = DaemonSink {
        session_id,
        transcript: &transcript,
        state: &state,
    };
    let mut turn = TurnState::default();
    for update in [
        json!({"sessionUpdate": "plan_update",
               "plan": {"type": "markdown", "planId": "p1", "content": "# Plan"}}),
        json!({"sessionUpdate": "plan_removed", "planId": "p1"}),
        json!({"sessionUpdate": "plan_removed", "planId": "unseen"}),
    ] {
        let update: SessionUpdate = serde_json::from_value(update).expect("an ACP update");
        handle_update(&sink, update.into(), &mut turn).await;
    }
    let mut live = Vec::new();
    while let Ok(sequenced) = events.try_recv() {
        live.push(sequenced);
    }

    let [announced, emptied, removed] = live.as_slice() else {
        panic!("expected three events, got {live:#?}");
    };
    assert!(matches!(announced.event, Event::TranscriptEntry(_)));
    assert!(matches!(
        &emptied.event,
        Event::TranscriptUpdate(patch)
            if patch.body.0.get("plan") == Some(&json!({"type": "items", "planId": "p1", "entries": []}))
    ));
    assert_eq!(
        removed.event,
        Event::PlanRemoved(entry::PlanRemovedNotification {
            session_id: session_id.to_string(),
            removed: v2::PlanRemoved::new("p1"),
        })
    );
    assert_eq!(removed.seq, None, "live only: no `sh.uniji/seq`");

    let file = std::fs::read_to_string(
        state
            .sessions_dir
            .join(crate::session_file::transcript_file_name(session_id)),
    )
    .expect("the session's records");
    let replayed: Vec<(Option<uniji_protocol::sequence::Seq>, Event)> =
        crate::session_file::replay_file(session_id, &file)
            .into_iter()
            .map(|replayed| (Some(replayed.seq), replayed.event))
            .collect();
    let sequenced: Vec<(Option<uniji_protocol::sequence::Seq>, Event)> = live
        .iter()
        .filter(|sequenced| sequenced.seq.is_some())
        .map(|sequenced| (sequenced.seq, sequenced.event.clone()))
        .collect();
    assert_eq!(
        sequenced.len(),
        2,
        "the plan's entry and its patch are records"
    );
    assert_eq!(
        replayed, sequenced,
        "a replay is the live stream's records: the emptied plan, and no `plan_removed`"
    );
}
