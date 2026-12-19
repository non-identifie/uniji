use super::*;

/// The interleaving the whole widening is for: a tool call between an agent
/// message and its continuation must not capture the continuation.
#[tokio::test]
async fn a_tool_call_between_chunks_does_not_capture_the_continuation() {
    let entries = folded(vec![
        SessionUpdate::AgentMessageChunk(chunk("Reading ", "m1")),
        SessionUpdate::ToolCall(AcpToolCall::new("call_1", "Read src/lib.rs")),
        SessionUpdate::AgentMessageChunk(chunk("the file now.", "m1")),
    ])
    .await;

    assert_eq!(
        entries.len(),
        2,
        "the message is one entry, the call another"
    );
    assert_eq!(
        entries[0].body,
        agent_chunks("m1", &["Reading ", "the file now."])
    );
    assert!(is_call(&entries[1]));
}

/// A v1 chunk's own id names its message; one without gets one minted from
/// the entry it opened.
#[tokio::test]
async fn idless_chunks_get_a_minted_message_id() {
    let entries = folded(vec![
        SessionUpdate::AgentMessageChunk(idless("Hello")),
        SessionUpdate::ToolCall(AcpToolCall::new("call_1", "Read src/lib.rs")),
        SessionUpdate::AgentThoughtChunk(idless("hmm")),
        SessionUpdate::AgentMessageChunk(chunk("Bye", "m7")),
    ])
    .await;

    let ids: Vec<Option<String>> = entries
        .iter()
        .map(|entry| entry.body.acp_id().map(|(_, id)| id))
        .collect();
    assert_eq!(
        ids,
        [
            Some("msg-1".to_string()),
            Some("call_1".to_string()),
            Some("msg-3".to_string()),
            Some("m7".to_string()),
        ]
    );
}

/// The fold keeps text, links and text resources; an image it is handed unlinked is dropped.
#[tokio::test]
async fn a_chunk_keeps_its_link_and_drops_its_image() {
    let link = ContentBlock::ResourceLink(agent_client_protocol::v1::schema::ResourceLink::new(
        "a.png",
        "file:///tmp/a.png",
    ));
    let image = ContentBlock::Image(agent_client_protocol::v1::schema::ImageContent::new(
        "AAAA",
        "image/png",
    ));
    let entries = folded(vec![
        SessionUpdate::AgentMessageChunk(chunk("see ", "m1")),
        SessionUpdate::AgentMessageChunk(ContentChunk::new(image).message_id("m1")),
        SessionUpdate::AgentMessageChunk(ContentChunk::new(link).message_id("m1")),
    ])
    .await;

    assert_eq!(entries.len(), 1, "{entries:?}");
    assert_eq!(
        wire(&entries[0])["content"],
        json!([
            {"type": "text", "text": "see "},
            {"type": "resource_link", "name": "a.png", "uri": "file:///tmp/a.png"}
        ])
    );
}

#[tokio::test]
async fn a_chunk_keeps_a_text_resource_and_drops_an_unlinked_blob() {
    let resource = |contents: serde_json::Value| -> ContentBlock {
        serde_json::from_value(json!({"type": "resource", "resource": contents}))
            .expect("a resource block")
    };
    let text = json!({"uri": "file:///t/a.rs", "text": "fn main() {}"});
    let entries = folded(vec![
        SessionUpdate::AgentMessageChunk(
            ContentChunk::new(resource(text.clone())).message_id("m1"),
        ),
        SessionUpdate::AgentMessageChunk(
            ContentChunk::new(resource(json!({"uri": "file:///t/a.pdf", "blob": "AAAA"})))
                .message_id("m1"),
        ),
    ])
    .await;

    assert_eq!(entries.len(), 1, "{entries:?}");
    assert_eq!(
        wire(&entries[0])["content"],
        json!([{"type": "resource", "resource": text}])
    );
}

#[tokio::test]
async fn chunks_without_a_message_id_fold_into_one_message() {
    let entries = folded(vec![
        SessionUpdate::AgentMessageChunk(idless("Here is ")),
        SessionUpdate::AgentMessageChunk(idless("**bold** and\n\n")),
        SessionUpdate::AgentMessageChunk(idless("```ts\nconst x = 1;\n```\n")),
    ])
    .await;

    assert_eq!(
        entries.len(),
        1,
        "one message, not one per chunk; got {entries:?}"
    );
    assert_eq!(
        entries[0].body,
        agent_chunks(
            "msg-1",
            &["Here is ", "**bold** and\n\n", "```ts\nconst x = 1;\n```\n"]
        ),
        "the chunks are blocks of one entry, not one entry per chunk"
    );
}

#[tokio::test]
async fn thought_chunks_without_a_message_id_fold_into_one_thought() {
    let entries = folded(vec![
        SessionUpdate::AgentThoughtChunk(idless("weighing ")),
        SessionUpdate::AgentThoughtChunk(idless("the options")),
    ])
    .await;

    assert_eq!(entries.len(), 1);
    assert_eq!(
        entries[0].body,
        thought_chunks("msg-1", &["weighing ", "the options"])
    );
}

/// The counterpart of `a_tool_call_between_chunks_does_not_capture_the_continuation`:
/// same script, no ids, opposite outcome.
#[tokio::test]
async fn a_tool_call_ends_a_run_that_has_no_id_to_resume() {
    let entries = folded(vec![
        SessionUpdate::AgentMessageChunk(idless("Reading the file.")),
        SessionUpdate::ToolCall(AcpToolCall::new("call_1", "Read src/lib.rs")),
        SessionUpdate::AgentMessageChunk(idless("It defines one function.")),
    ])
    .await;

    assert!(
        entries.len() == 3
            && entries[0].body == agent("msg-1", "Reading the file.")
            && is_call(&entries[1])
            && entries[2].body == agent("msg-3", "It defines one function."),
        "prose either side of a call reads as two blocks, in arrival order; got {entries:?}"
    );
}

/// The rule is "anything outside the two streams", not a list of one.
#[tokio::test]
async fn a_plan_ends_a_run_that_has_no_id_to_resume() {
    let entries = folded(vec![
        SessionUpdate::AgentMessageChunk(idless("Planning.")),
        SessionUpdate::Plan(AcpPlan::new(vec![])),
        SessionUpdate::AgentMessageChunk(idless("Done planning.")),
    ])
    .await;

    assert_eq!(entries.len(), 3, "got {entries:?}");
    assert!(matches!(entries[1].body, entry::EntryBody::PlanUpdate(_)));
}

/// Driven through `run_turn` because the fold fixture cannot reach a
/// turn's end.
#[tokio::test]
async fn a_turn_end_closes_a_run_that_has_no_id() {
    let (state, _events) = harness(vec![("stub".to_string(), failing_runner())]);
    let session_id = "stub:idless-turns";
    let transcript = Arc::new(Transcript::held(Vec::new()));
    let mut session = ScriptedSession::new(vec![
        ScriptedSession::says(SessionUpdate::AgentMessageChunk(idless("first"))),
        ScriptedSession::ended(StopReason::EndTurn),
        ScriptedSession::says(SessionUpdate::AgentMessageChunk(idless("second"))),
        ScriptedSession::ended(StopReason::EndTurn),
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

    let messages: Vec<String> = transcript
        .lock()
        .await
        .iter()
        .filter_map(said)
        .map(|(_, text)| text)
        .collect();

    assert_eq!(
        messages,
        vec!["first".to_string(), "second".to_string()],
        "two turns are two messages, never one entry spanning both"
    );
}

/// Reasoning is tracked apart from the message, so a thought landing
/// mid-message ends neither.
#[tokio::test]
async fn a_thought_between_chunks_does_not_end_the_message() {
    let entries = folded(vec![
        SessionUpdate::AgentMessageChunk(chunk("Reading ", "m1")),
        SessionUpdate::AgentThoughtChunk(chunk("hmm, ", "t1")),
        SessionUpdate::AgentMessageChunk(chunk("the file now.", "m1")),
        SessionUpdate::AgentThoughtChunk(chunk("that reads fine.", "t1")),
    ])
    .await;

    assert_eq!(entries.len(), 2);
    assert_eq!(
        entries[0].body,
        agent_chunks("m1", &["Reading ", "the file now."])
    );
    assert_eq!(
        entries[1].body,
        thought_chunks("t1", &["hmm, ", "that reads fine."])
    );
}

/// The same with no ids: neither stream interposes on the other, so the
/// fallback survives the interleaving the id-carrying path does.
#[tokio::test]
async fn an_idless_thought_between_idless_chunks_ends_neither() {
    let entries = folded(vec![
        SessionUpdate::AgentMessageChunk(idless("Reading ")),
        SessionUpdate::AgentThoughtChunk(idless("hmm, ")),
        SessionUpdate::AgentMessageChunk(idless("the file now.")),
        SessionUpdate::AgentThoughtChunk(idless("that reads fine.")),
    ])
    .await;

    assert_eq!(entries.len(), 2, "got {entries:?}");
    assert_eq!(
        entries[0].body,
        agent_chunks("msg-1", &["Reading ", "the file now."])
    );
    assert_eq!(
        entries[1].body,
        thought_chunks("msg-2", &["hmm, ", "that reads fine."])
    );
}

/// A user message chunk before any agent output is an adapter echoing back
/// the prompt its turn already recorded, so translating it here would put
/// the same prompt in the transcript twice. It takes the warn-once path
/// instead — audible, but never a second entry.
#[tokio::test]
async fn an_echoed_user_message_chunk_is_audible_but_records_nothing() {
    let update = SessionUpdate::UserMessageChunk(chunk("hi", "u1"));
    assert_eq!(
        update_variant(&update),
        "user_message_chunk",
        "the drop is named on the warn path, not silent"
    );

    let entries = folded(vec![update]).await;
    assert!(
        entries.is_empty(),
        "the turn taking a prompt is the daemon's only writer of user prompts; got {entries:?}"
    );
}

/// After agent output, a user message is one the agent relays — a replayed
/// session's next prompt — so it is recorded inside the running turn, its
/// chunks streaming into one entry, and the reasoning after it opens a
/// fresh thought rather than continuing the one above it.
#[tokio::test]
async fn a_user_message_after_agent_output_is_recorded_in_the_turn() {
    let entries = folded(vec![
        SessionUpdate::AgentThoughtChunk(idless("t")),
        SessionUpdate::AgentMessageChunk(idless("a")),
        SessionUpdate::UserMessageChunk(idless("second")),
        SessionUpdate::UserMessageChunk(idless(" prompt")),
        SessionUpdate::AgentThoughtChunk(idless("u")),
        SessionUpdate::AgentMessageChunk(idless("b")),
    ])
    .await;

    assert!(entries.iter().all(|e| e.turn == 0), "{entries:?}");
    let bodies: Vec<entry::EntryBody> = entries.into_iter().map(|e| e.body).collect();
    assert_eq!(
        bodies,
        [
            thought("msg-1", "t"),
            agent("msg-2", "a"),
            user_chunks("msg-3", &["second", " prompt"]),
            thought("msg-4", "u"),
            agent("msg-5", "b"),
        ]
    );
}
