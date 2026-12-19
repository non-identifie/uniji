use super::*;

#[test]
fn a_prompt_title_is_its_first_non_empty_line_within_the_limit() {
    assert_eq!(
        prompt_title(&blocks(&["", " \n  fix it \nmore"]), None).as_deref(),
        Some("fix it")
    );
    assert_eq!(prompt_title(&blocks(&["  \n"]), None), None);

    let long = "word ".repeat(40);
    let title = prompt_title(&blocks(&[&long]), None).expect("a title");
    assert_eq!(title.chars().count(), PROMPT_TITLE_LIMIT);
    assert!(title.ends_with("word…"));
}

/// Unanswered, the turn would still read as held by the agent while its failure is
/// recorded, and an exit report arriving then would end it a second time.
#[tokio::test(start_paused = true)]
async fn a_turn_whose_exit_report_never_came_is_answered() {
    let (state, _events) = harness(vec![("stub".to_string(), failing_runner())]);
    let transcript = Arc::new(Transcript::held(Vec::new()));
    let hung_up = agent_client_protocol::Error::internal_error()
        .data(json!({"reason": agent_client_protocol::INCOMING_TRANSPORT_CLOSED_REASON}));
    let mut session = HungUp(Some(TurnUpdate::Failed(hung_up)));
    let gate = Answering::default();

    let ended = run_turn(
        &DaemonSink {
            session_id: "stub:hung-up",
            transcript: &transcript,
            state: &state,
        },
        &mut session,
        &[v2::ContentBlock::from("hi")],
        &mut no_steers(),
        &mut OwnTurns::default(),
        &gate,
        state.shutdown.admitting(),
    )
    .await;

    assert!(ended.is_err());
    assert!(gate.0.load(Ordering::SeqCst), "the turn was never answered");
}

#[tokio::test]
async fn a_handed_over_turn_end_does_not_end_a_prompted_turn() {
    let (state, _events) = harness(vec![("stub".to_string(), failing_runner())]);
    let transcript = Arc::new(Transcript::held(Vec::new()));
    let mut session = ScriptedSession::new(vec![
        TurnUpdate::HandedOver(Ok(StopReason::EndTurn)),
        ScriptedSession::ended(StopReason::Cancelled),
    ]);
    let ended = run_turn(
        &DaemonSink {
            session_id: "stub:steered",
            transcript: &transcript,
            state: &state,
        },
        &mut session,
        &[v2::ContentBlock::from("cut in")],
        &mut no_steers(),
        &mut OwnTurns::default(),
        &Ungated,
        state.shutdown.admitting(),
    )
    .await
    .expect("the scripted turn runs to its end");
    assert_eq!(ended, StopReason::Cancelled);
}

/// The turn's end is history, not just live state: it is recorded as an
/// entry from the same arm that broadcasts the turn's end, so a reloaded
/// client groups a restored transcript into the turns a live one saw.
///
#[tokio::test]
async fn a_turn_records_its_end_as_the_last_entry_of_the_turn_it_ends() {
    let (state, _events) = harness(vec![("stub".to_string(), failing_runner())]);
    let session_id = "stub:turns";
    let transcript = Arc::new(Transcript::held(Vec::new()));
    let mut session = ScriptedSession::new(vec![
        ScriptedSession::says(SessionUpdate::AgentMessageChunk(chunk("first", "m1"))),
        ScriptedSession::ended(StopReason::EndTurn),
        ScriptedSession::says(SessionUpdate::AgentMessageChunk(chunk("second", "m2"))),
        ScriptedSession::ended(StopReason::Cancelled),
    ]);

    for prompt in ["hi", "again"] {
        let reason = run_turn(
            &DaemonSink {
                session_id,
                transcript: &transcript,
                state: &state,
            },
            &mut session,
            &[v2::ContentBlock::from(prompt)],
            &mut no_steers(),
            &mut OwnTurns::default(),
            &Ungated,
            state.shutdown.admitting(),
        )
        .await
        .expect("the scripted turn runs to its end");
        crate::turn_end::record_ending(
            &state,
            session_id,
            &transcript,
            &crate::turn_end::Ending::Stopped(reason),
        )
        .await;
    }

    let entries = transcript.lock().await.clone();
    let shape: Vec<(uniji_protocol::entry::TurnIndex, entry::EntryBody)> = entries
        .iter()
        .map(|entry| (entry.turn, entry.body.clone()))
        .collect();

    assert_eq!(
        shape,
        vec![
            (0, agent("m1", "first")),
            (0, turn_end("end_turn")),
            (1, agent("m2", "second")),
            (1, turn_end("cancelled")),
        ],
        "each turn's end closes the turn it ended, and carries that turn's own stop reason"
    );
}

/// The reason is history too: recorded in the turn it ended, ahead of
/// that turn's end.
#[tokio::test]
async fn a_failed_turn_records_an_error_before_its_end() {
    let (state, _events) = harness(vec![("stub".to_string(), failing_runner())]);
    let session_id = "stub:failed";
    let transcript = Arc::new(Transcript::held(Vec::new()));
    let mut session = ScriptedSession::new(vec![
        ScriptedSession::says(SessionUpdate::AgentMessageChunk(chunk("trying", "m1"))),
        TurnUpdate::Failed(agent_client_protocol::Error::internal_error()),
    ]);
    let failed = run_turn(
        &DaemonSink {
            session_id,
            transcript: &transcript,
            state: &state,
        },
        &mut session,
        &[v2::ContentBlock::from("hi")],
        &mut no_steers(),
        &mut OwnTurns::default(),
        &Ungated,
        state.shutdown.admitting(),
    )
    .await
    .expect_err("the scripted turn fails");

    crate::turn_end::record_ending(
        &state,
        session_id,
        &transcript,
        &crate::turn_end::Ending::Failed(failed.clone()),
    )
    .await;

    let entries = transcript.lock().await.clone();
    let shape: Vec<(uniji_protocol::entry::TurnIndex, Value)> = entries
        .iter()
        .map(|entry| (entry.turn, wire(entry)))
        .collect();
    assert_eq!(
        shape,
        [
            (
                0,
                serde_json::to_value(agent("m1", "trying")).expect("serialises")
            ),
            (
                0,
                json!({
                    "sessionUpdate": "_sh.uniji/error",
                    "message": failed.to_string(),
                    "code": "-32603",
                })
            ),
            (
                0,
                json!({"sessionUpdate": "_sh.uniji/turn_end", "stopReason": "error"})
            ),
        ]
    );
}

/// The updates a real `claude-agent-acp` sent after answering the prompt:
/// the wake its background command raised when it exited.
fn recorded_wake_updates() -> Vec<SessionUpdate> {
    let raw = std::fs::read_to_string(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/acp/background-wake.tape.jsonl"),
    )
    .expect("the fixture is checked in");
    let lines: Vec<Value> = raw
        .lines()
        .skip(1)
        .map(|line| serde_json::from_str(line).expect("a tape line is JSON"))
        .collect();
    let answered = lines
        .iter()
        .position(|line| {
            line["kind"] == "response" && line["payload"]["result"]["stopReason"].is_string()
        })
        .expect("the tape answers its prompt");
    lines[answered + 1..]
        .iter()
        .filter(|line| line["method"] == "session/update")
        .map(|line| {
            serde_json::from_value::<SessionNotification>(line["payload"]["params"].clone())
                .expect("the SDK decodes the recorded update")
                .update
        })
        .collect()
}

#[test]
fn a_recorded_wake_ends_on_its_last_usage_update_and_no_earlier() {
    let ends: Vec<(String, bool)> = recorded_wake_updates()
        .iter()
        .map(|update| (update_variant(update), ends_unprompted_turn(update)))
        .collect();

    assert_eq!(
        ends,
        [
            ("usage_update".to_string(), false),
            ("agent_message_chunk".to_string(), false),
            ("usage_update".to_string(), true),
        ]
    );
}
